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


package io.questdb.griffin.batch.plan;

import io.questdb.griffin.batch.ExplainSampling;
import io.questdb.griffin.batch.SelectOutput;
import io.questdb.griffin.batch.UpdateOutput;
import io.questdb.griffin.batch.BatchExecution;
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.batch.expr.ExpressionPlanData;
import io.questdb.griffin.batch.scan.PhysicalScan;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.cairo.CairoException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * What a generation describes of a batch plan: the physical nodes of its root pipeline, the plans of the sub-queries its
 * expressions read, the explain tree its executions sample and the facts of their result. An execution is an
 * instantiation of the physical nodes in an {@link ExecutionScope}; the generation instantiates the first one in the
 * session that compiles the plan, which publishes the plan, and every later execution instantiates the physical nodes
 * too, each sub-query of it from the sub-query's plan: a scan builds the runtime intervals of each execution from its
 * physical node, see {@link PhysicalScan#frames}, so no execution generates the plan again.
 * <p>
 * The physical plan is immutable once published, so executions instantiate it concurrently,
 * under no lock; the calls its nodes' expressions resolve are caches that any build fills, see
 * {@link ExpressionPlanData}. Each instantiation holds a
 * reference on the physical nodes, and the plan holds one until it closes; the last one released frees them, so a close
 * never frees what an instantiation in progress reads.
 */
public final class PhysicalPlan implements QuietCloseable {
    private final ObjList<Handle<TableScan>> adaptiveIndexes;
    private final AtomicBoolean isClosed = new AtomicBoolean();
    // the page frames of a scan may hold the rows of the plan: the frame scan of an execution's pipeline then serves them
    private final boolean isFrameCapable;
    private final PhysicalPipeline pipeline;
    // the plan's own reference on its physical nodes until it closes, and one for each instantiation in progress
    private final AtomicInteger references = new AtomicInteger(1);
    // Direct sub-queries with an adaptive index in their own plan or a nested plan.
    private final ObjList<Handle<BatchExecution>> sampledSubqueries = new ObjList<>(0);
    private final ObjList<SubqueryPlan> subqueryPlans;
    private final int workerLimit;
    // the assignments of an UPDATE, or null
    private final @Nullable UpdateAssignments assignments;
    // the tree EXPLAIN shows, or null before the first EXPLAIN of the plan, see #getExplainRoot
    private volatile @Nullable ExplainNode explainRoot;

    /**
     * Takes {@code pipeline} and {@code subqueryPlans}, the plans of the sub-queries the generation of the plan
     * generated, and {@code adaptiveIndexes}, the handles of the adaptive scans the segment planner registered.
     * {@code assignments}: the assignments of an UPDATE, or null. {@code workerLimit}: the most workers that help an
     * execution, see {@link BatchRuntime#executionDriverCount(SqlExecutionContext, int)}.
     */
    PhysicalPlan(PhysicalPipeline pipeline, boolean isFrameCapable, @Nullable UpdateAssignments assignments,
                 ObjList<Handle<TableScan>> adaptiveIndexes, ObjList<SubqueryPlan> subqueryPlans, int workerLimit) {
        this.adaptiveIndexes = adaptiveIndexes;
        this.pipeline = pipeline;
        this.isFrameCapable = isFrameCapable;
        this.assignments = assignments;
        this.subqueryPlans = subqueryPlans;
        this.workerLimit = workerLimit;
        for (int i = 0, n = subqueryPlans.size(); i < n; i++) {
            final SubqueryPlan subquery = subqueryPlans.getQuick(i);
            final PhysicalPlan child = subquery.getPlan();
            if (child.adaptiveIndexes.size() > 0 || child.sampledSubqueries.size() > 0) {
                sampledSubqueries.add(subquery.getSampledExecution());
            }
        }
    }

    /**
     * Frees the physical nodes now, or by the last instantiation in progress on another thread as it ends; an instantiation
     * that starts after the close fails.
     */
    @Override
    public void close() {
        if (isClosed.compareAndSet(false, true)) {
            CairoException.rethrowCleanupFailure(release(null));
        }
    }

    /**
     * The tree EXPLAIN shows, a view of the physical nodes, the assignments of an UPDATE over the root pipeline. The first
     * EXPLAIN makes it, and a query that nobody explains never does.
     */
    public ExplainNode getExplainRoot() {
        ExplainNode root = explainRoot;
        if (root == null) {
            if (isClosed.get() || !retain()) {
                throw new IllegalStateException("query plan is closed");
            }
            try {
                synchronized (this) {
                    root = explainRoot;
                    if (root == null) {
                        final ExplainNode rows = pipeline.explain();
                        explainRoot = root = assignments != null ? assignments.explainOver(rows, null) : rows;
                    }
                }
            } catch (Throwable th) {
                release(th);
                throw th;
            }
            CairoException.rethrowCleanupFailure(release(null));
        }
        return root;
    }

    @TestOnly
    PhysicalPipeline getPipeline() {
        return pipeline;
    }

    ObjList<SubqueryPlan> getSubqueryPlans() {
        return subqueryPlans;
    }

    public boolean hasSubqueries() {
        return subqueryPlans.size() > 0;
    }

    public int getWorkerLimit() {
        return workerLimit;
    }

    /**
     * Builds an execution of the plan, which owns everything it builds: once for a plan that is not reusable. The
     * instantiation holds a reference on the physical nodes until it ends. Every execution, the first included, builds from
     * the physical nodes alone, which no instantiation writes, so executions build on any number of threads at once.
     */
    BatchExecution instantiate(ExecutionScope scope) throws SqlException {
        if (isClosed.get() || !retain()) {
            throw new IllegalStateException("query plan is closed");
        }
        final BatchExecution execution;
        try {
            execution = build(scope);
        } catch (Throwable th) {
            release(th);
            throw th;
        }
        final Throwable cleanup = release(null);
        if (cleanup != null) {
            Misc.free(execution, cleanup);
            CairoException.rethrowCleanupFailure(cleanup);
        }
        return execution;
    }

    private BatchExecution build(ExecutionScope scope) throws SqlException {
        final BatchPipeline instance = pipeline.instantiate(scope);
        UpdateAssignments.Values values = null;
        try {
            if (assignments != null) {
                values = assignments.instantiate(scope);
            }
            final ResultBatch.Output output = values != null ? new UpdateOutput(instance, values.functions()) : new SelectOutput(instance);
            return new BatchExecution(instance, scope.getDriverCount(), isFrameCapable ? instance.getFrameScan() : null, output,
                    sampling(scope), scope.getShares(), scope.getAnalysis(), scope.getMemory(),
                    scope.getExecutionContext().isSystemClock());
        } catch (Throwable th) {
            Misc.free(values, th);
            Misc.free(instance, th);
            throw th;
        }
    }

    /**
     * What EXPLAIN samples the adaptive indexes of the plan on in the execution of {@code scope}, or null for a plan
     * without any.
     */
    private @Nullable ExplainSampling sampling(ExecutionScope scope) {
        if (adaptiveIndexes.size() == 0 && sampledSubqueries.size() == 0) {
            return null;
        }
        final ObjList<TableScan> scans = new ObjList<>(adaptiveIndexes.size());
        for (int i = 0, n = adaptiveIndexes.size(); i < n; i++) {
            scans.add(scope.get(adaptiveIndexes.getQuick(i)));
        }
        // an execution of fewer drivers than the description counted reads fewer copies of a driver's sub-query
        final ObjList<Handle<BatchExecution>> sampled = new ObjList<>(sampledSubqueries.size());
        final ObjList<BatchExecution> subqueries = new ObjList<>(sampledSubqueries.size());
        for (int i = 0, n = sampledSubqueries.size(); i < n; i++) {
            final BatchExecution subquery = scope.find(sampledSubqueries.getQuick(i));
            if (subquery != null) {
                sampled.add(sampledSubqueries.getQuick(i));
                subqueries.add(subquery);
            }
        }
        return new ExplainSampling(adaptiveIndexes, scans, sampled, subqueries);
    }

    /**
     * Ends a hold on the physical nodes; the last one frees them. Returns {@code failure} with a cleanup failure folded in.
     */
    private @Nullable Throwable release(@Nullable Throwable failure) {
        if (references.decrementAndGet() > 0) {
            return failure;
        }
        failure = Misc.freeObjListBestEffort(failure, subqueryPlans);
        failure = Misc.freeBestEffort(failure, assignments);
        return Misc.freeBestEffort(failure, pipeline);
    }

    /**
     * Takes a hold on the physical nodes for an instantiation, unless the last hold has freed them.
     */
    private boolean retain() {
        for (int count = references.get(); count > 0; count = references.get()) {
            if (references.compareAndSet(count, count + 1)) {
                return true;
            }
        }
        return false;
    }
}
