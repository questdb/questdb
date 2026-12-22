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
import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.JsonPlanSink;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.PreparedBatchPlan;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.griffin.engine.functions.table.WaitWalFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.io.Closeable;

/**
 * A batch plan: what all its executions share, its descriptors, metadata, explain tree and the facts of its result.
 * Each cursor, each open of its frames and each EXPLAIN that samples indexes takes a {@link BatchExecution}. A plan that
 * is not prepared serves the one execution its generation built; a prepared plan takes its executions from its pool,
 * whose first execution is that one, and which builds each other execution from the plan's descriptors, see
 * {@link BatchPlan}.
 */
public final class BatchRecordCursorFactory extends AbstractRecordCursorFactory {
    // the execution the generation of the plan built
    final BatchExecution firstExecution;
    private final ExplainNode explainRoot;
    private final boolean hasCompiledFilter;
    private final boolean hasExternalDataSource;
    private final boolean hasFrameRows;
    // the factory closes the plan; the plan of a sub-query belongs to its parent's plan, see SubqueryPlan
    private final boolean isPlanOwned;
    private final ObjList<String> notes;
    // the frame column of each output column, when the pipeline's output is a projection of the frames of a scan
    private final @Nullable IntList projectionColumns;
    // the descriptors of the plan, null for a factory over a source that no generation describes
    private final @Nullable BatchPlan plan;
    private final int scanDirection;
    private final @Nullable TableToken updateTable;
    private @Nullable BatchExecutionPool<BatchExecution> executions;
    // the execution the latest open of a cursor took, which the test hooks read
    private volatile BatchExecution openedExecution;
    private PreparedBatchPlan preparedPlan;
    private ObjList<AbstractPartitionFrameCursorFactory> tableReferences;

    /**
     * The factory of {@code plan}, which takes the plan and {@code firstExecution}, the execution of the plan that the
     * session compiling it instantiated.
     */
    BatchRecordCursorFactory(RecordMetadata metadata, BatchPlan plan, BatchExecution firstExecution, ObjList<String> notes, int scanDirection,
                             @Nullable TableToken updateTable, boolean hasExternalDataSource, boolean hasCompiledFilter) {
        this(metadata, plan, firstExecution, plan.getExplainRoot(), notes, scanDirection, updateTable, hasExternalDataSource, hasCompiledFilter, true);
    }

    /**
     * A factory that serves the one execution of {@code pipeline}, the pipeline of a source that no generation describes.
     * {@code frameScan}: the scan of the pipeline whose page frames hold the rows of the factory, as a legacy factory that
     * serves page frames holds them, or null.
     */
    BatchRecordCursorFactory(RecordMetadata metadata, BatchPipeline pipeline, ExplainNode explainRoot, int scanDirection, @Nullable TableScan frameScan,
                             boolean hasExternalDataSource) {
        this(metadata, null, new BatchExecution(pipeline, 1, frameScan, new SelectOutput(pipeline),
                        new ExplainSampling(explainRoot, new ObjList<>(), new ObjList<>(), new ObjList<>(), new ObjList<>())), explainRoot,
                new ObjList<>(), scanDirection, null, hasExternalDataSource, false, false);
        assert frameScan == null || frameScan == pipeline.getFrameScan();
    }

    /**
     * The factory of a sub-query over {@code execution}, an execution of {@code plan}, which belongs to the plan of the
     * sub-query's parent, see {@link SubqueryPlan#instantiate}. Takes the execution, also on failure.
     */
    static BatchRecordCursorFactory ofSubquery(RecordMetadata metadata, BatchPlan plan, BatchExecution execution, ObjList<String> notes,
                                               int scanDirection, boolean hasExternalDataSource, boolean hasCompiledFilter) {
        try {
            return new BatchRecordCursorFactory(metadata, plan, execution, plan.getExplainRoot(), notes, scanDirection, null, hasExternalDataSource,
                    hasCompiledFilter, false);
        } catch (Throwable th) {
            Misc.free(execution, th);
            throw th;
        }
    }

    private BatchRecordCursorFactory(RecordMetadata metadata, @Nullable BatchPlan plan, BatchExecution firstExecution, ExplainNode explainRoot,
                                     ObjList<String> notes, int scanDirection, @Nullable TableToken updateTable, boolean hasExternalDataSource,
                                     boolean hasCompiledFilter, boolean isPlanOwned) {
        super(metadata);
        this.isPlanOwned = isPlanOwned;
        final BatchPipeline pipeline = firstExecution.getPipeline();
        this.plan = plan;
        this.firstExecution = firstExecution;
        this.explainRoot = explainRoot;
        this.hasCompiledFilter = hasCompiledFilter;
        this.hasExternalDataSource = hasExternalDataSource;
        this.hasFrameRows = firstExecution.hasFrameRows();
        this.notes = notes;
        this.scanDirection = scanDirection == SCAN_DIRECTION_OTHER ? pipeline.getScanDirection() : scanDirection;
        this.updateTable = updateTable;
        this.openedExecution = firstExecution;
        if (pipeline.getFrameScan() != null) {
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
        explain(output, null, null, context);
    }

    /**
     * Renders the plan under {@code statement}, the operation of the statement on {@code table} that consumes the plan's
     * rows, see {@link BatchExplain#statement}, or alone when {@code statement} is null.
     */
    public void explain(BatchExplain output, @Nullable String statement, @Nullable String table, SqlExecutionContext context) throws SqlException {
        output.render(explain(statement, table, context), notes);
    }

    /**
     * Prints the plan in JSON as {@link #explain(BatchExplain, String, String, SqlExecutionContext)} renders it.
     */
    public void explain(JsonPlanSink output, @Nullable String statement, @Nullable String table, SqlExecutionContext context) throws SqlException {
        output.of(this, explain(statement, table, context), context);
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
            final BatchSource source;
            final TableScan scan;
            if (factory instanceof BatchScanProvider provider) {
                scan = provider.newScan(metadata, null);
                owned = scan;
                final ObjList<ObjList<BatchOperator>> stages = new ObjList<>(1);
                stages.add(new ObjList<>());
                source = new DriverSegment(context.getCairoEngine().getConfiguration(), scan, metadata, stages, ChainTraits.ofOperators(stages.getQuick(0), 0),
                        null, BatchRuntime.BATCH_ROW_COUNT, BatchDelivery.RESULT, false, new SegmentSpec());
            } else {
                final IntList indexes = new IntList(metadata.getColumnCount());
                for (int i = 0; i < metadata.getColumnCount(); i++) {
                    indexes.add(i);
                }
                scan = null;
                source = CursorBatchSource.of(factory, indexes);
            }
            owned = source;
            final BatchPipeline pipeline = BatchPipeline.of(source, new ObjList<>());
            owned = pipeline;
            final BatchRecordCursorFactory batch = new BatchRecordCursorFactory(metadata, pipeline, new ExplainNode(call.getName()).output(metadata),
                    direction, scan, external);
            cursor.swapRecordCursorFactory(batch);
            return cursor;
        } catch (Throwable th) {
            Misc.free(owned, th);
            throw th;
        }
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        final BatchExecution execution = acquire(executionContext);
        openedExecution = execution;
        try {
            return execution.openCursor(executionContext);
        } catch (Throwable th) {
            returnFailedOpen(execution, th);
            throw th;
        }
    }

    public ExplainNode getExplainRoot() {
        return explainRoot;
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

    /**
     * Adds the evidence of the ordered gathers and the scans of the execution of the latest cursor open to
     * {@code sink}: a prepared plan's later opens take other executions, such as after its first execution failed, see
     * {@link BatchExecutionPool}.
     */
    @TestOnly
    public void readExchangeEvidence(ExchangeEvidence sink) {
        openedExecution.readExchangeEvidence(sink);
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    public void setPreparedPlan(PreparedBatchPlan prepared) {
        assert executions == null && plan != null;
        preparedPlan = prepared;
        final BatchPlan descriptors = plan;
        final BatchExecutionPool<BatchExecution> pool = new BatchExecutionPool<>(firstExecution) {
            @Override
            protected void discard(BatchExecution execution) {
                execution.close();
            }

            @Override
            protected boolean isFit(BatchExecution execution, SqlExecutionContext context) {
                return execution.getDriverCount() == BatchRuntime.executionDriverCount(context);
            }

            @Override
            protected BatchExecution newExecution(SqlExecutionContext context) throws SqlException {
                final BatchExecution execution = prepared.newExecution(descriptors, context);
                // the descriptors chose how each scan reads as the plan was described, for every execution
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
        explainRoot.toPlan(sink);
    }

    @Override
    public boolean usesCompiledFilter() {
        return hasCompiledFilter;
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
        failure = Misc.freeBestEffort(failure, preparedPlan);
        CairoException.rethrowCleanupFailure(isPlanOwned ? Misc.freeBestEffort(failure, plan) : failure);
    }

    void setWalTargets(ObjList<WaitWalFunction.Target> targets) {
        firstExecution.setWalTargets(targets);
    }

    /**
     * {@code scans}: the scans of the generation, whose tables and versions the plan checks, and whose tables its first
     * execution reads under shared snapshots.
     */
    void shareTableSnapshots(ObjList<AbstractPartitionFrameCursorFactory> scans) {
        tableReferences = scans;
        firstExecution.shareTableSnapshots(scans);
    }

    /**
     * Returns an execution whose open failed with {@code th}: a failed open has released what it opened, as a close
     * does.
     */
    private static void returnFailedOpen(BatchExecution execution, Throwable th) {
        final Throwable cleanup = execution.returnToPlan(false, null);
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
            return firstExecution;
        }
        preparedPlan.validateParameters(executionContext);
        return executions.acquire(executionContext);
    }

    private ExplainNode explain(@Nullable String statement, @Nullable String table, SqlExecutionContext context) throws SqlException {
        final ExplainNode plan = explain(context);
        return statement != null ? new ExplainNode(statement).table(table).child(plan) : plan;
    }

    private ExplainNode explain(SqlExecutionContext context) throws SqlException {
        validateTableReferences(context);
        if (!explainRoot.hasAdaptiveIndex()) {
            return explainRoot;
        }
        final BatchExecution execution = acquire(context);
        Throwable failure = null;
        try {
            return execution.getExplainSampling().sampleIndexes(context);
        } catch (Throwable th) {
            failure = th;
            throw th;
        } finally {
            final Throwable cleanup = execution.returnToPlan(false, execution.releaseSnapshots(failure));
            if (failure == null) {
                CairoException.rethrowCleanupFailure(cleanup);
            }
        }
    }
}
