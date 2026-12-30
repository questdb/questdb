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

import io.questdb.griffin.batch.plan.BatchExplain;
import io.questdb.griffin.batch.plan.BatchJsonExplain;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalPlan;
import io.questdb.griffin.batch.plan.SubqueryPlan;
import io.questdb.griffin.batch.scan.BatchScanProvider;
import io.questdb.griffin.batch.scan.MorselScan;
import io.questdb.griffin.batch.scan.ReadPathPolicy;
import io.questdb.griffin.batch.scan.ScanInput;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.cairo.AbstractPartitionFrameCursorFactory;
import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.PreparedBatchPlan;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.griffin.engine.functions.table.WaitWalFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.io.Closeable;

/**
 * A batch plan: what all its executions share, its physical plan, metadata, explain tree and the facts of its result.
 * Each cursor, each open of its frames and each EXPLAIN that samples indexes takes a {@link BatchExecution}. A plan that
 * is not prepared serves the one execution its compilation built; a prepared plan takes its executions from its pool,
 * whose first execution is that one, and which builds each other execution from the {@link PhysicalPlan}.
 */
public final class BatchRecordCursorFactory extends AbstractRecordCursorFactory {
    // the execution the compilation of the plan built
    public final BatchExecution firstExecution;
    // the tree EXPLAIN shows of a factory without a physical plan, or null, see #getExplainRoot
    private final @Nullable ExplainNode explainRoot;
    private final boolean hasExternalDataSource;
    private final boolean hasFrameRows;
    private final boolean hasNonNullTimestamp;
    private final boolean hasTableScanTimestamp;
    // whether tiny bounded executions of this factory may run inline on the caller's network thread
    private final boolean isInlineEligible;
    // the factory closes the plan; the plan of a sub-query belongs to its parent's plan, see SubqueryPlan
    private final boolean isPlanOwned;
    private final ObjList<String> notes;
    // the frame column of each output column, when the pipeline's output is a projection of the frames of a scan
    private final @Nullable IntList projectionColumns;
    // the physical plan, null for a factory over a source without a physical plan
    private final @Nullable PhysicalPlan plan;
    private final int scanDirection;
    private final @Nullable TableToken updateTable;
    private @Nullable BatchExecutionPool<BatchExecution> executions;
    // the execution the latest open of a cursor took, which the test hooks read
    private volatile BatchExecution openedExecution;
    // sticky demotion once an execution proves non-inline-ready (e.g. table grew, converted to Parquet, or bind-arg grew)
    private volatile boolean isInlineDemoted;
    private PreparedBatchPlan preparedPlan;
    private ObjList<AbstractPartitionFrameCursorFactory> tableReferences;

    /**
     * The factory of {@code plan}, which takes the plan and {@code firstExecution}, the execution of the plan that the
     * session compiling it instantiated.
     */
    public BatchRecordCursorFactory(RecordMetadata metadata, PhysicalPlan plan, BatchExecution firstExecution, ObjList<String> notes, int scanDirection,
                                    @Nullable TableToken updateTable, boolean hasExternalDataSource, boolean hasTableScanTimestamp, boolean hasNonNullTimestamp) {
        this(metadata, plan, firstExecution, null, notes, scanDirection, updateTable, hasExternalDataSource, hasTableScanTimestamp, hasNonNullTimestamp, true);
    }

    /**
     * A factory that serves the one execution of {@code pipeline}, the pipeline of a source without a physical plan.
     * {@code frameScan}: the scan of the pipeline whose page frames hold the rows of the factory, as a legacy factory that
     * serves page frames holds them, or null.
     */
    public BatchRecordCursorFactory(RecordMetadata metadata, BatchPipeline pipeline, ExplainNode explainRoot, int scanDirection, @Nullable TableScan frameScan,
                                    boolean hasExternalDataSource, boolean hasTableScanTimestamp, boolean hasNonNullTimestamp) {
        this(metadata, null, new BatchExecution(pipeline, 1, frameScan, new SelectOutput(pipeline), null, null, null, new ExecutionMemory(null)), explainRoot,
                new ObjList<>(), scanDirection, null, hasExternalDataSource, hasTableScanTimestamp, hasNonNullTimestamp, false);
        assert frameScan == null || frameScan == pipeline.getFrameScan();
    }

    /**
     * The factory of a sub-query over {@code execution}, an execution of {@code plan}, which belongs to the plan of the
     * sub-query's parent, see {@link SubqueryPlan#instantiate}. Takes the execution, also on failure.
     */
    public static BatchRecordCursorFactory ofSubquery(RecordMetadata metadata, PhysicalPlan plan, BatchExecution execution, ObjList<String> notes,
                                                      int scanDirection, boolean hasExternalDataSource, boolean hasTableScanTimestamp, boolean hasNonNullTimestamp) {
        try {
            return new BatchRecordCursorFactory(metadata, plan, execution, null, notes, scanDirection, null, hasExternalDataSource, hasTableScanTimestamp, hasNonNullTimestamp, false);
        } catch (Throwable th) {
            Misc.free(execution, th);
            throw th;
        }
    }

    private BatchRecordCursorFactory(RecordMetadata metadata, @Nullable PhysicalPlan plan, BatchExecution firstExecution, @Nullable ExplainNode explainRoot,
                                     ObjList<String> notes, int scanDirection, @Nullable TableToken updateTable, boolean hasExternalDataSource,
                                     boolean hasTableScanTimestamp, boolean hasNonNullTimestamp, boolean isPlanOwned) {
        super(metadata);
        this.isPlanOwned = isPlanOwned;
        final BatchPipeline pipeline = firstExecution.getPipeline();
        this.plan = plan;
        this.firstExecution = firstExecution;
        this.explainRoot = explainRoot;
        this.hasExternalDataSource = hasExternalDataSource;
        this.hasFrameRows = firstExecution.hasFrameRows();
        this.hasNonNullTimestamp = hasNonNullTimestamp;
        this.hasTableScanTimestamp = hasTableScanTimestamp;
        this.notes = notes;
        this.scanDirection = scanDirection == SCAN_DIRECTION_OTHER ? pipeline.getScanDirection() : scanDirection;
        this.updateTable = updateTable;
        this.openedExecution = firstExecution;
        this.isInlineEligible = updateTable == null
                && !hasExternalDataSource
                && (plan == null || !plan.hasSubqueries())
                && firstExecution.isInlineEligible();
        if (updateTable == null && pipeline.getFrameScan() != null) {
            final int n = metadata.getColumnCount();
            projectionColumns = new IntList(n);
            for (int i = 0; i < n; i++) {
                projectionColumns.add(pipeline.getFrameColumnIndex(i));
            }
        } else {
            projectionColumns = null;
        }
    }

    @TestOnly
    public void explain(BatchExplain output, SqlExecutionContext context) throws SqlException {
        explain(output, null, null, false, context);
    }

    /**
     * Renders the plan under {@code statement}, the operation of the statement on {@code table} that consumes the plan's
     * rows, see {@link BatchExplain#statement}, or alone when {@code statement} is null. {@code isAnalyze}: runs the plan
     * and renders what the run measured, see {@link PlanAnalysis}.
     */
    public void explain(BatchExplain output, @Nullable String statement, @Nullable String table, boolean isAnalyze, SqlExecutionContext context)
            throws SqlException {
        output.render(explain(statement, table, isAnalyze, context), notes);
    }

    /**
     * Renders the plan as structured JSON for {@code EXPLAIN (FORMAT JSON)} and {@code EXPLAIN (ANALYZE, FORMAT JSON)}.
     */
    public void explain(BatchJsonExplain output, @Nullable String statement, @Nullable String table, boolean isAnalyze, SqlExecutionContext context)
            throws SqlException {
        output.render(explain(statement, table, isAnalyze, context), notes);
    }

    /**
     * The cursor argument of a call over a table function, whose factory the batch engine reads through a batch
     * source, see {@link CursorBatchSource#of}; any other cursor argument is returned as it is.
     */
    public static Function cursorArgument(Function function, BoundExpression expression, SqlExecutionContext context) throws SqlException {
        if (!(expression instanceof FunctionExpression call) || !(function instanceof CursorFunction cursor)
                || cursor.getRecordCursorFactory() instanceof BatchRecordCursorFactory) {
            return function;
        }
        final RecordCursorFactory factory = cursor.swapRecordCursorFactory(null);
        Closeable owned = factory;
        try {
            final RecordMetadata metadata = CursorBatchSource.metadataOf(factory, context);
            final int direction = factory.getScanDirection();
            final boolean external = factory.usesExternalDataSource();
            final boolean hasTableScanTimestamp = factory.hasTableScanTimestamp();
            final boolean hasNonNullTimestamp = factory.hasNonNullTimestamp();
            final BatchSource source;
            final MorselScan scan;
            if (factory instanceof BatchScanProvider provider) {
                final CairoConfiguration configuration = context.getCairoEngine().getConfiguration();
                if (configuration.resolveBatchReadMode().isExplicit() && provider.supportsExplicitIo()) {
                    final ReadPathPolicy policy = new ReadPathPolicy(configuration, false, false, null);
                    final ReadPathPolicy.ReadPath readPath = policy.ofFunctionScan(true, null, null, call.getName());
                    scan = provider.newExplicitScan(readPath, configuration, metadata, null);
                } else {
                    scan = provider.newScan(metadata, null);
                }
                owned = scan;
                final ObjList<ObjList<BatchOperator>> stages = new ObjList<>(1);
                stages.add(new ObjList<>());
                source = new DriverSegment(configuration, new SegmentRows(new ScanInput(configuration, scan), stages,
                        ChainTraits.ofOperators(stages.getQuick(0), 0), new SegmentSpec(), null), metadata, BatchDelivery.RESULT, false);
            } else {
                final IntList indexes = new IntList(metadata.getColumnCount());
                for (int i = 0; i < metadata.getColumnCount(); i++) {
                    indexes.add(i);
                }
                scan = null;
                source = CursorBatchSource.of(factory, indexes);
            }
            owned = source;
            final BatchPipeline pipeline = BatchPipeline.of(source, new ObjList<>(), null);
            owned = pipeline;
            final BatchRecordCursorFactory batch = new BatchRecordCursorFactory(metadata, pipeline, new ExplainNode(call.getName()).output(metadata),
                    direction, scan != null ? scan.getFrameScan() : null, external, hasTableScanTimestamp, hasNonNullTimestamp);
            cursor.swapRecordCursorFactory(batch);
            return cursor;
        } catch (Throwable th) {
            Misc.free(owned, th);
            throw th;
        }
    }

    /**
     * Whether {@code factory} is a batch plan structurally eligible to run tiny bounded executions inline on a
     * network thread without handing off to the query host.
     */
    public static boolean isInlineEligible(@Nullable RecordCursorFactory factory) {
        RecordCursorFactory current = factory;
        while (current != null && !(current instanceof BatchRecordCursorFactory)) {
            final RecordCursorFactory next = current.getBaseFactory();
            if (next == current) {
                break;
            }
            current = next;
        }
        return current instanceof BatchRecordCursorFactory batch && batch.isInlineEligible && !batch.isInlineDemoted;
    }

    /**
     * Whether {@code cursor} is an open batch cursor proven tiny and single-driver at open time, safe to drain
     * inline on the network thread with zero query-host handovers.
     */
    public static boolean isCursorInlineReady(@Nullable RecordCursor cursor) {
        return BatchExecution.isCursorInlineReady(cursor);
    }

    /**
     * Resolves the scan direction of an open {@code cursor} for a factory whose plan-time direction is
     * {@link #SCAN_DIRECTION_OTHER} (for example, {@code generate_series} with a bind-variable step), without reading
     * shared mutable state on the factory across connections.
     */
    public static int getScanDirection(RecordCursorFactory factory, @Nullable RecordCursor cursor) {
        final int direction = factory.getScanDirection();
        if (direction == SCAN_DIRECTION_OTHER && cursor instanceof ResultBatch.Source source) {
            return source.getScanDirection();
        }
        return direction;
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        final BatchExecution execution = acquire(executionContext);
        openedExecution = execution;
        try {
            final RecordCursor cursor = execution.openCursor(executionContext);
            if (isInlineEligible && !isInlineDemoted && PlanAnalysis.of(executionContext) == null && !execution.isInlineReady()) {
                isInlineDemoted = true;
            }
            return cursor;
        } catch (Throwable th) {
            returnFailedOpen(execution, th);
            throw th;
        }
    }

    public ExplainNode getExplainRoot() {
        return plan != null ? plan.getExplainRoot() : explainRoot;
    }

    @TestOnly
    public BatchExecution getOpenedExecutionForTesting() {
        return openedExecution;
    }

    @TestOnly
    public @Nullable PhysicalPlan getPlan() {
        return plan;
    }

    public ObjList<String> getNotes() {
        return notes;
    }

    /**
     * The column of the frames that holds output column {@code index} when the rows of the plan are a projection of the
     * frames of a scan, see {@link ResultBatch#getProjectionScan()}, or -1.
     */
    public int getProjectionColumn(int index) {
        return projectionColumns == null ? -1 : projectionColumns.getQuick(index);
    }

    @Override
    public int getScanDirection() {
        return scanDirection;
    }

    /**
     * Whether the page frames of one scan hold the rows of the plan, which {@link #openFrames} serves.
     */
    public boolean hasFrameRows() {
        return hasFrameRows;
    }

    @Override
    public boolean hasNonNullTimestamp() {
        return hasNonNullTimestamp;
    }

    @Override
    public boolean hasTableScanTimestamp() {
        return hasTableScanTimestamp;
    }

    /**
     * Whether the scans of the execution of the latest cursor open read the frames of a live view's in-memory tier.
     */
    @TestOnly
    public boolean hasOpenLiveViewFrames() {
        return openedExecution.hasOpenLiveViewFrames();
    }

    /**
     * Opens the page frames that hold the rows of the plan, see {@link #hasFrameRows()}, in an execution of their own,
     * which the caller holds until it closes them.
     */
    public BatchExecution.Frames openFrames(SqlExecutionContext executionContext) throws SqlException {
        assert hasFrameRows;
        final BatchExecution execution = acquire(executionContext);
        try {
            return execution.openFrames(executionContext);
        } catch (Throwable th) {
            returnFailedOpen(execution, th);
            throw th;
        }
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    public void setPreparedPlan(PreparedBatchPlan prepared) {
        assert executions == null && plan != null;
        preparedPlan = prepared;
        final PhysicalPlan physicalPlan = plan;
        final int maxIdle = Math.max(8, Math.min(32, Math.max(1, firstExecution.getDriverCount()) * 2));
        final BatchExecutionPool<BatchExecution> pool = new BatchExecutionPool<>(firstExecution, maxIdle, BatchExecutionPool.DEFAULT_MAX_IDLE_BYTES) {
            @Override
            protected void discard(BatchExecution execution) {
                execution.close();
            }

            @Override
            protected long idleBytes(BatchExecution execution) {
                return execution.getIdleMemoryBytes();
            }

            @Override
            protected boolean isFit(BatchExecution execution, SqlExecutionContext context) {
                return execution.getDriverCount() == BatchRuntime.executionDriverCount(context, physicalPlan.getWorkerLimit())
                        && execution.isSystemClock() == context.isSystemClock();
            }

            @Override
            protected BatchExecution newExecution(SqlExecutionContext context) throws SqlException {
                final BatchExecution execution = prepared.newExecution(physicalPlan, context, null);
                // the physical plan chose how each scan reads as it was planned, for every execution
                assert execution.hasFrameRows() == hasFrameRows : "execution reads the table other than the plan's first";
                execution.setPool(this);
                return execution;
            }
        };
        firstExecution.setPool(pool);
        executions = pool;
    }

    @Override
    public boolean supportsConcurrentExecutions() {
        return executions != null;
    }

    @Override
    public boolean supportsUpdateRowId(TableToken tableToken) {
        return updateTable != null && updateTable.equals(tableToken);
    }

    @Override
    public void toPlan(PlanSink sink) {
        getExplainRoot().toPlan(sink);
    }

    @Override
    public boolean usesExternalDataSource() {
        return hasExternalDataSource;
    }

    public void validateTableReferences(SqlExecutionContext executionContext) {
        if (tableReferences != null) {
            for (int i = 0, n = tableReferences.size(); i < n; i++) {
                tableReferences.getQuick(i).validateTableReference(executionContext);
            }
        }
    }

    @Override
    protected void _close() {
        Throwable failure = null;
        try {
            if (executions != null) {
                executions.close();
            } else {
                firstExecution.close();
            }
        } catch (Throwable th) {
            failure = th;
        }
        CairoException.rethrowCleanupFailure(isPlanOwned ? Misc.freeBestEffort(failure, plan) : failure);
    }

    public void setWalTargets(ObjList<WaitWalFunction.Target> targets) {
        firstExecution.setWalTargets(targets);
    }

    /**
     * {@code scans}: the scans of the generation, whose tables and versions the plan checks, and whose tables its first
     * execution reads under shared snapshots.
     */
    public void shareTableSnapshots(ObjList<AbstractPartitionFrameCursorFactory> scans) {
        tableReferences = scans;
        firstExecution.shareTableSnapshots(scans);
    }

    /**
     * Returns an execution whose open failed with {@code th}: a failed open has released what it opened, as a close
     * does.
     */
    private static void returnFailedOpen(BatchExecution execution, Throwable th) {
        final Throwable cleanup = execution.returnToPlan(execution.hasFailed() || DriverSegment.isDefect(th), null);
        if (cleanup != null) {
            Misc.foldCleanupFailure(th, cleanup);
        }
    }

    /**
     * The execution an open takes: the plan's one execution, or an idle one of a prepared plan's pool, which generates
     * a new one when none is idle.
     */
    private BatchExecution acquire(SqlExecutionContext executionContext) throws SqlException {
        if (executions == null) {
            if (!firstExecution.isIdle()) {
                throw new IllegalStateException("the execution is open");
            }
            return firstExecution;
        }
        preparedPlan.validateParameters(executionContext);
        return executions.acquire(executionContext);
    }

    /**
     * Runs the plan in an execution of its own, which measures the run, and returns a copy of the explain tree with what
     * it measured.
     */
    private ExplainNode analyze(SqlExecutionContext context) throws SqlException {
        assert plan != null;
        validateTableReferences(context);
        preparedPlan.validateParameters(context);
        final PlanAnalysis analysis = new PlanAnalysis(plan.getExplainRoot());
        final MemoryTracker ownedTracker = context.getMemoryTracker() == null
                ? context.getCairoEngine().getMemoryTrackerProvider().acquire(context.getSecurityContext(), 0, MemoryTrackerWorkload.QUERY)
                : null;
        Throwable failure = null;
        try {
            final BatchExecution execution = preparedPlan.newExecution(plan, context, analysis);
            try {
                execution.analyze(analysis, getMetadata(), context, ownedTracker);
            } catch (Throwable th) {
                failure = th;
                throw th;
            } finally {
                final Throwable cleanup = Misc.freeBestEffort(failure, execution);
                if (failure == null) {
                    CairoException.rethrowCleanupFailure(cleanup);
                }
            }
            analysis.awaitStopped();
            final ExplainNode measured = plan.getExplainRoot().copyForAnalysis(analysis);
            analysis.writeTo(measured);
            return measured;
        } catch (Throwable th) {
            if (failure == null) {
                failure = th;
            }
            throw th;
        } finally {
            analysis.awaitStopped();
            analysis.clearMemoryTracker();
            final Throwable trackerCleanup = Misc.freeBestEffort(failure, ownedTracker);
            if (failure == null) {
                CairoException.rethrowCleanupFailure(trackerCleanup);
            }
        }
    }

    private ExplainNode explain(@Nullable String statement, @Nullable String table, boolean isAnalyze, SqlExecutionContext context) throws SqlException {
        final ExplainNode plan = isAnalyze ? analyze(context) : explain(context);
        return statement != null ? new ExplainNode(statement).table(table).child(plan) : plan;
    }

    private ExplainNode explain(SqlExecutionContext context) throws SqlException {
        validateTableReferences(context);
        final ExplainNode root = getExplainRoot();
        if (!root.hasAdaptiveIndex()) {
            return root;
        }
        final BatchExecution execution = acquire(context);
        Throwable failure = null;
        try {
            return root.sampleIndexes(context, execution.getExplainSampling());
        } catch (Throwable th) {
            failure = th;
            throw th;
        } finally {
            final Throwable cleanup = execution.returnToPlan(execution.hasFailed(), execution.releaseSnapshots(failure));
            if (failure == null) {
                CairoException.rethrowCleanupFailure(cleanup);
            }
        }
    }
}
