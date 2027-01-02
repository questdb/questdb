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

import io.questdb.griffin.batch.expr.ExpressionShares;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.cairo.AbstractPartitionFrameCursorFactory;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.NoRandomAccessRecordCursor;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.engine.functions.table.WaitWalFunction;
import io.questdb.griffin.engine.lv.LiveViewRouting;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.IntObjHashMap;
import io.questdb.std.MemoryTracker;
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
    private final CursorContext context;
    // the drivers each parallel segment of the execution runs, see ExecutionScope#getDriverCount
    private final int driverCount;
    // what EXPLAIN samples the adaptive indexes of the plan on in this execution, or null for a plan without any
    private final @Nullable ExplainSampling explainSampling;
    private final BatchOpen.Step beginOpenStep = this::beginOpen;
    private final BatchOpen.Step finishOpenStep = this::finishOpen;
    private final @Nullable TableScan frameScan;
    private final Frames frames = new Frames();
    // whether expressions were lowered under the default system clock, see SqlExecutionContext#isSystemClock
    private final boolean isSystemClock;
    private final ExecutionMemory memory;
    private final ResultBatch.Output output;
    private final BatchPipeline pipeline;
    // The failure the open execution reported to its consumer: every later pull reports it again.
    private final AsyncQueryErrorState reportedFailure = new AsyncQueryErrorState();
    private final BatchOpen reusableOpen = new BatchOpen();
    private final ObjList<DriverSegment> segments = new ObjList<>();
    private final @Nullable ExpressionShares shares;
    private RowView cursor;
    // sticky: whether any release/cleanup of this execution failed, preventing future pool reuse
    private boolean hasCleanupFailure;
    // sticky: whether a driver or open met a defect of the engine, which the consumer of a LIMIT may not
    private boolean hasDefect;
    // the open of the execution while it is pending at a wait, which the cursor's consumer resumes
    private @Nullable BatchOpen pendingOpen;
    // the pool of the prepared plan, which takes the execution back when its consumer closes it
    private @Nullable BatchExecutionPool<BatchExecution> pool;
    private ObjList<AbstractPartitionFrameCursorFactory.Snapshot> snapshots;
    private ObjList<WaitWalFunction.Target> walTargets;

    /**
     * Takes {@code output}, what a consumer reads of the rows of {@code pipeline}. {@code driverCount}: the drivers each
     * parallel segment of {@code pipeline} runs. {@code frameScan}: the scan whose page frames hold the rows of the
     * execution, or null. {@code shares}: what the programs of the pipeline share, null when none does. {@code analysis}:
     * what the execution measures as EXPLAIN ANALYZE runs it, see {@link #analyze}, or null. {@code memory}: that of the
     * native objects which stay from one cursor to the next.
     */
    public BatchExecution(BatchPipeline pipeline, int driverCount, @Nullable TableScan frameScan, ResultBatch.Output output, @Nullable ExplainSampling explainSampling,
                          @Nullable ExpressionShares shares, @Nullable PlanAnalysis analysis, ExecutionMemory memory) {
        this(pipeline, driverCount, frameScan, output, explainSampling, shares, analysis, memory, true);
    }

    public BatchExecution(BatchPipeline pipeline, int driverCount, @Nullable TableScan frameScan, ResultBatch.Output output, @Nullable ExplainSampling explainSampling,
                          @Nullable ExpressionShares shares, @Nullable PlanAnalysis analysis, ExecutionMemory memory, boolean isSystemClock) {
        assert output.pipeline == pipeline;
        this.pipeline = pipeline;
        this.driverCount = driverCount;
        this.isSystemClock = isSystemClock;
        // one of the drivers is that of the query's own thread
        this.context = new CursorContext(driverCount - 1, analysis);
        this.frameScan = frameScan;
        this.output = output;
        this.explainSampling = explainSampling;
        this.shares = shares;
        this.memory = memory;
        // a single frame that the consumer reads goes past the stages that an analysis measures
        if (analysis == null && pipeline.source instanceof DriverSegment segment) {
            segment.allowSingleFrame(pipeline.operators);
        }
    }

    @Override
    public void close() {
        Throwable failure = Misc.freeBestEffort(null, output);
        failure = Misc.freeBestEffort(failure, pipeline);
        failure = Misc.freeBestEffort(failure, context);
        failure = Misc.freeBestEffort(failure, memory);
        CairoException.rethrowCleanupFailure(releaseSnapshots(failure));
    }

    /**
     * Runs the query for EXPLAIN ANALYZE, whose {@code analysis} the execution was built to fill in: reads its rows, of
     * {@code metadata}, to their end as a client does, and drops them. A projection that computes the values of a row as
     * a client reads it computes them here, and a value that fails fails the run, as it fails its reader. The caller
     * waits in place for the whole run.
     */
    void analyze(
            PlanAnalysis analysis,
            RecordMetadata metadata,
            SqlExecutionContext executionContext,
            @Nullable MemoryTracker trackerOverride
    ) throws SqlException {
        final MemoryTracker activeTracker = trackerOverride != null ? trackerOverride : executionContext.getMemoryTracker();
        analysis.setMemoryTracker(activeTracker);
        final TaskWait.Sink sink = TaskWait.enter(null);
        final long start = System.nanoTime();
        // what no step below claims is work of the top one
        final int caller = analysis.enter(0);
        try {
            try (RecordCursor rows = openCursor(executionContext, trackerOverride); ResultReader reader = new ResultReader(analysis, metadata, context.getMemoryTracker())) {
                final RowView view = (RowView) rows;
                view.resumeOpenInPlace();
                analysis.sampleMemory();
                while (view.advanceResult(reader, Long.MAX_VALUE)) {
                    reader.read();
                    analysis.sampleMemory();
                }
                analysis.sampleMemory();
            }
        } finally {
            analysis.leave(caller);
            TaskWait.enter(sink);
        }
        analysis.awaitStopped();
        analysis.setTotalNanos(Math.max(0L, System.nanoTime() - start));
    }

    /**
     * The drivers each parallel segment of the execution runs, which an execution for another context may not match,
     * see {@link BatchRuntime#executionDriverCount}.
     */
    int getDriverCount() {
        return driverCount;
    }

    long getIdleMemoryBytes() {
        return memory.getIdleBytes();
    }

    /**
     * Whether this execution lowered clock-reading expressions for the default system clock.
     */
    boolean isSystemClock() {
        return isSystemClock;
    }

    public @Nullable ExplainSampling getExplainSampling() {
        return explainSampling;
    }

    @TestOnly
    BatchOpen getReusableOpenForTesting() {
        return reusableOpen;
    }

    BatchPipeline getPipeline() {
        return pipeline;
    }

    @TestOnly
    public @Nullable DriverSegment getSegmentForTesting(int index) {
        if (index >= 0 && index < segments.size()) {
            return segments.getQuick(index);
        }
        return index == 0 && pipeline.source instanceof DriverSegment segment ? segment : null;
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
     * Whether no consumer has the cursor or the frames of the execution open.
     */
    boolean isIdle() {
        return (cursor == null || cursor.executionContext == null) && !frames.isOpen;
    }

    /**
     * Opens the execution for a cursor of the query whose tracker and circuit breaker {@code executionContext} holds,
     * under the execution's own context, see {@link #open}.
     */
    RecordCursor openCursor(SqlExecutionContext executionContext) throws SqlException {
        return openCursor(executionContext, null);
    }

    RecordCursor openCursor(SqlExecutionContext executionContext, @Nullable MemoryTracker trackerOverride) throws SqlException {
        context.of(executionContext, trackerOverride);
        return open(context, new RowView());
    }

    static boolean isCursorInlineReady(@Nullable RecordCursor cursor) {
        return cursor instanceof ResultBatch.Source source && source.isInlineReady();
    }

    /**
     * Opens the frames of the execution's frame scan, apart from its pipeline, under the execution's own context, see
     * {@link Frames}.
     */
    Frames openFrames(SqlExecutionContext executionContext) throws SqlException {
        assert frameScan != null;
        context.of(executionContext);
        try {
            frameScan.openFrames(context);
        } catch (Throwable th) {
            if (DriverSegment.isDefect(th)) {
                hasDefect = true;
            }
            if (th.getSuppressed().length > 0) {
                hasCleanupFailure = true;
            }
            Throwable cleanup;
            try {
                cleanup = releaseFrameScan(null);
            } catch (Throwable releaseTh) {
                hasCleanupFailure = true;
                cleanup = releaseTh;
            }
            if (cleanup != null) {
                hasCleanupFailure = true;
                Misc.foldCleanupFailure(th, cleanup);
            }
            throw th;
        }
        frames.isOpen = true;
        return frames;
    }

    /**
     * Releases the snapshots of the tables the execution reads; returns {@code failure} with the cleanup failures
     * folded in.
     */
    @Nullable Throwable releaseSnapshots(@Nullable Throwable failure) {
        final Throwable cleanup = Misc.freeObjListAndKeepObjectsBestEffort(null, snapshots);
        if (cleanup != null) {
            hasCleanupFailure = true;
            return Misc.foldCleanupFailure(failure, cleanup);
        }
        return failure;
    }

    /**
     * Ends the hold of the consumer that closed the execution's cursor or frames, or whose open of them failed: the
     * execution lets go of the consumer's context, and the pool of a prepared plan takes it back. Returns
     * {@code cleanup} with the failure of a discard folded in.
     */
    @Nullable Throwable returnToPlan(boolean isFailed, @Nullable Throwable cleanup) {
        context.clear();
        return pool != null ? pool.release(this, isFailed || hasDefect || hasCleanupFailure, cleanup) : cleanup;
    }

    void setPool(BatchExecutionPool<BatchExecution> pool) {
        this.pool = pool;
        memory.setNext();
    }

    public void setWalTargets(ObjList<WaitWalFunction.Target> targets) {
        walTargets = targets;
    }

    /**
     * Gives the scans of the tables that several scans of the execution read, or that a scan reads under a snapshot,
     * one snapshot per table.
     */
    public void shareTableSnapshots(ObjList<AbstractPartitionFrameCursorFactory> scans) {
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

    private void beginOpen(BatchOpen open) throws SqlException {
        pipeline.beginOpen(open);
        open.then(finishOpenStep);
    }

    /**
     * The last step of the open: the output's, see {@link ResultBatch.Output#open}.
     */
    private void finishOpen(BatchOpen open) throws SqlException {
        output.open(open.getExecutionContext());
        final PlanAnalysis metrics = PlanAnalysis.metricsOf(open.getExecutionContext());
        if (metrics != null) {
            if (segments.size() > 0) {
                metrics.addMetric(PlanAnalysis.Metric.SEGMENTS, segments.size());
                for (int i = 0, n = segments.size(); i < n; i++) {
                    final DriverSegment segment = segments.getQuick(i);
                    metrics.maxMetric(PlanAnalysis.Metric.DRIVERS, segment.getDriverCount());
                }
            } else if (pipeline.source instanceof DriverSegment segment) {
                metrics.addMetric(PlanAnalysis.Metric.SEGMENTS, 1);
                metrics.maxMetric(PlanAnalysis.Metric.DRIVERS, segment.getDriverCount());
            }
        }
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
            memory.begin(executionContext.getMemoryTracker());
            context.setExecutionMemory(memory);
            if (walTargets != null && !context.isCursorRewind()) {
                for (int i = 0; i < walTargets.size(); i++) {
                    walTargets.getQuick(i).reset();
                }
            }
            final BatchOpen open = reusableOpen.reset(executionContext, segments);
            // only the waiting steps of the open suspend, under the open; the rest of it waits in place
            try {
                open.begin(beginOpenStep);
            } catch (Throwable th) {
                final Throwable openCleanup = Misc.freeBestEffort(null, open);
                if (openCleanup != null) {
                    hasCleanupFailure = true;
                    Misc.foldCleanupFailure(th, openCleanup);
                }
                throw th;
            }
            if (open.isPending()) {
                pendingOpen = open;
            } else {
                pendingOpen = null;
                open.close();
                context.setRewinding(false);
            }
            view.of(executionContext);
            return view;
        } catch (Throwable th) {
            if (DriverSegment.isDefect(th)) {
                hasDefect = true;
            }
            if (th.getSuppressed().length > 0) {
                hasCleanupFailure = true;
            }
            Throwable cleanup;
            try {
                cleanup = release(true);
            } catch (Throwable releaseTh) {
                hasCleanupFailure = true;
                cleanup = releaseTh;
            }
            if (cleanup != null) {
                hasCleanupFailure = true;
                Misc.foldCleanupFailure(th, cleanup);
            }
            throw th;
        }
    }

    @TestOnly
    public boolean hasFailedForTesting() {
        return hasFailed();
    }

    @TestOnly
    public void markDefectForTesting() {
        hasDefect = true;
    }

    /**
     * Whether no other execution may go on with the objects of this one.
     */
    boolean isInlineEligible() {
        return pipeline.isInlineEligible();
    }

    boolean isInlineReady() {
        return pendingOpen == null && pipeline.isInlineReady();
    }

    boolean hasFailed() {
        return hasDefect || hasCleanupFailure;
    }

    private @Nullable Throwable release(boolean isFailed) {
        return release(isFailed, true);
    }

    private @Nullable Throwable release(boolean isFailed, boolean isReleaseSnapshots) {
        final BatchOpen open = pendingOpen;
        pendingOpen = null;
        context.setRewinding(false);
        Throwable cleanup = output.release(Misc.freeBestEffort(null, open));
        cursor.endBatch();
        // a segment opens before those that read it, whose drivers may run it, and those of one may run the stages of others:
        // no driver runs once the first of them lets go of what it reads
        for (int i = segments.size() - 1; i >= 0; i--) {
            cleanup = segments.getQuick(i).stopAndWait(cleanup);
            hasDefect |= segments.getQuick(i).hasDefect();
        }
        segments.clear();
        cleanup = pipeline.release(cleanup);
        cleanup = shares != null ? shares.release(cleanup) : cleanup;
        context.setExecutionMemory(null);
        if (cleanup != null) {
            hasCleanupFailure = true;
        }
        cleanup = memory.end(isFailed || hasFailed() || reportedFailure.hasError(), cleanup);
        if (isReleaseSnapshots) {
            cleanup = releaseSnapshots(cleanup);
        }
        if (cleanup != null) {
            hasCleanupFailure = true;
        }
        return cleanup;
    }

    private @Nullable Throwable releaseFrameScan(@Nullable Throwable failure) {
        assert frameScan != null;
        Throwable cleanup = null;
        try {
            frameScan.release();
        } catch (Throwable th) {
            cleanup = th;
        }
        // the bounds of its intervals may read values that the execution shares
        cleanup = shares != null ? shares.release(cleanup) : cleanup;
        cleanup = releaseSnapshots(cleanup);
        if (cleanup != null) {
            hasCleanupFailure = true;
            return Misc.foldCleanupFailure(failure, cleanup);
        }
        return failure;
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
                Throwable cleanup;
                try {
                    cleanup = releaseFrameScan(null);
                } catch (Throwable th) {
                    hasCleanupFailure = true;
                    cleanup = th;
                }
                CairoException.rethrowCleanupFailure(returnToPlan(hasFailed(), cleanup));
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

    /**
     * The client of {@link #analyze}: reads the batches of the result.
     */
    private static final class ResultReader implements Consumer<BatchView>, QuietCloseable {
        private final PlanAnalysis analysis;
        // the values of a batch whose projection computes them as they are read
        private final BatchView computed;
        private final BatchCopier copier;
        private BatchView batch;

        private ResultReader(PlanAnalysis analysis, RecordMetadata metadata, @Nullable MemoryTracker tracker) {
            this.analysis = analysis;
            this.copier = BatchCopier.forExecution(metadata);
            this.computed = BatchView.ofBatches(metadata.getColumnCount());
            computed.open(tracker);
        }

        @Override
        public void accept(BatchView batch) {
            this.batch = batch;
        }

        @Override
        public void close() {
            Misc.free(computed);
        }

        private void read() {
            if (batch.deferredProjection != null) {
                final int caller = analysis.enter(batch.deferredProjection);
                try {
                    copier.clear(computed);
                    copier.append(batch, 0, batch.getRowCount(), computed);
                } finally {
                    analysis.leave(caller);
                }
                batch = computed;
            }
            if (batch.hasRowErrors()) {
                for (int row = 0, n = batch.getRowCount(); row < n; row++) {
                    for (int i = 0, k = batch.getColumnCount(); i < k; i++) {
                        final long error = batch.getColumn(i).errorAddress(row);
                        if (error != 0) {
                            throw NativeExpressions.cellError(error);
                        }
                    }
                }
            }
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
                    cleanup = release(false);
                } catch (Throwable th) {
                    hasCleanupFailure = true;
                    cleanup = th;
                }
                CairoException.rethrowCleanupFailure(returnToPlan(hasFailed(), cleanup));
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
        public @Nullable MemoryTracker getMemoryTracker() {
            return executionContext != null ? executionContext.getMemoryTracker() : null;
        }

        @Override
        public int getScanDirection() {
            resumeOpenInPlace();
            return pipeline.getScanDirection();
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
                output.moveTo(++row);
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
        public ResultBatch.Status pollResult(ResultBatch sink, long rows, @Nullable TaskWait.Sink waitSink) {
            return poll(sink, rows, waitSink);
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
            return poll(sink, 0, waitSink);
        }

        @Override
        public long size() {
            checkOpen();
            resumeOpenInPlace();
            return pipeline.reportedSize();
        }

        /**
         * Executes the query again over the cursor's pinned table snapshots, drawing the random values of the first pass.
         */
        @Override
        public void toTop() {
            checkOpen();
            try {
                final Throwable cleanup = release(false, false);
                if (cleanup != null) {
                    CairoException.rethrowCleanupFailure(releaseSnapshots(cleanup));
                }
                final PlanAnalysis metrics = context.getMetrics();
                if (metrics != null && !metrics.isFullAnalysis()) {
                    metrics.resetMetrics();
                }
                context.rewindRandom();
                context.setRewinding(true);
                open(executionContext, this);
            } catch (Throwable th) {
                context.setRewinding(false);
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

        @Override
        public boolean isInlineReady() {
            return executionContext != null && BatchExecution.this.isInlineReady();
        }

        /**
         * Records {@code th}, a failure of the open execution, which every later pull reports again, and returns it as
         * the consumer receives it, a SqlException as a CairoException; throws an Error after recording it.
         */
        private RuntimeException fail(Throwable th) {
            lastRow = -1;
            if (DriverSegment.isDefect(th)) {
                hasDefect = true;
            }
            final Throwable failure = th instanceof SqlException e ? openFailure(e) : th;
            reportedFailure.setError(failure);
            if (failure instanceof Error error) {
                throw error;
            }
            return (RuntimeException) failure;
        }

        /**
         * Resumes a pending open first, outside {@code waitSink}, so that only the open's waiting steps pass their
         * waits to the consumer, then advances the execution under it, for a consumer that still reads {@code rows} rows,
         * see {@link #advanceResult}, or for 0 not at all.
         */
        private ResultBatch.Status poll(ResultBatch sink, long rows, @Nullable TaskWait.Sink waitSink) {
            checkOpen();
            isConsumerWaiting = false;
            if (reportedFailure.hasError()) {
                return sink.failed(reportedFailure.buildException());
            }
            try {
                resumeOpen(waitSink);
                sink.onOpenSettled();
                if (rows == 0) {
                    return ResultBatch.Status.READY;
                }
                final boolean hasBatch;
                if (waitSink == null) {
                    hasBatch = advanceResult(sink, rows);
                } else {
                    final TaskWait.Sink previous = TaskWait.enter(waitSink);
                    try {
                        hasBatch = advanceResult(sink, rows);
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
                        open.close();
                        context.setRewinding(false);
                    }
                }
            }
        }

        /**
         * Completes a pending open in place, for a reader of the cursor that cannot park on its waits; fails as the
         * cursor did when it did, since the execution has let go of what the reader asks for.
         */
        private void resumeOpenInPlace() {
            if (reportedFailure.hasError()) {
                reportedFailure.throwError();
            }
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
            isConsumerWaiting = false;
            endBatch();
        }
    }
}
