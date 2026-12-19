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
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * What a generation describes of a batch plan: the descriptors of its root pipeline, the plans of the sub-queries its
 * expressions read, the explain tree its executions sample and the facts of their result. An execution is an
 * instantiation of the descriptors in an {@link ExecutionScope}; the generation instantiates the first one in the
 * session that compiles the plan, which publishes the plan. A reusable plan, {@link #isReusable()}, instantiates each
 * later execution too, each sub-query of it from the sub-query's plan; a plan whose generation read a scan whose
 * runtime intervals build once, see {@link ScanDescriptor#buildsEachExecution}, or whose sub-queries' plans are not
 * reusable, serves its first execution only, and the prepared plan generates every later one again.
 * <p>
 * The description is immutable once the generation published the plan, as are the overloads its descriptors recorded,
 * see {@link ExpressionPlanData}, so executions instantiate it concurrently, under no lock. Each instantiation holds a
 * reference on the descriptors, and the plan holds one until it closes; the last one released frees them, so a close
 * never frees what an instantiation in progress reads.
 */
public final class BatchPlan implements QuietCloseable {
    private final ObjList<Handle<TableScan>> adaptiveIndexes;
    private final ExplainNode explainRoot;
    private final AtomicBoolean isClosed = new AtomicBoolean();
    // the page frames of a scan may hold the rows of the plan: the frame scan of an execution's pipeline then serves them
    private final boolean isFrameCapable;
    private final boolean isReusable;
    private final PipelineDescriptor pipeline;
    // the plan's own reference on its descriptors until it closes, and one for each instantiation in progress
    private final AtomicInteger references = new AtomicInteger(1);
    // Direct sub-queries with an adaptive index in their own plan or a nested plan.
    private final ObjList<Handle<BatchExecution>> sampledSubqueries = new ObjList<>();
    private final ObjList<SubqueryPlan> subqueryPlans;
    // the assignments of an UPDATE, or null
    private final @Nullable UpdateAssignments assignments;
    // the generation instantiated the plan's first execution, see #instantiate
    private boolean isPublished;

    /**
     * Takes {@code pipeline} and {@code subqueryPlans}, the plans of the sub-queries the generation of the plan
     * generated, and {@code adaptiveIndexes}, the handles of the adaptive scans the segment planner registered.
     * {@code assignments}: the assignments of an UPDATE, or null. {@code isReusable}: every scan the
     * generation read builds for each execution.
     */
    BatchPlan(PipelineDescriptor pipeline, ExplainNode explainRoot, boolean isFrameCapable, @Nullable UpdateAssignments assignments,
              ObjList<Handle<TableScan>> adaptiveIndexes, ObjList<SubqueryPlan> subqueryPlans, boolean isReusable) {
        this.adaptiveIndexes = adaptiveIndexes;
        this.pipeline = pipeline;
        this.explainRoot = explainRoot;
        this.isFrameCapable = isFrameCapable;
        this.assignments = assignments;
        this.subqueryPlans = subqueryPlans;
        for (int i = 0, n = subqueryPlans.size(); i < n; i++) {
            final SubqueryPlan subquery = subqueryPlans.getQuick(i);
            final BatchPlan child = subquery.getPlan();
            isReusable &= child.isReusable();
            if (child.adaptiveIndexes.size() > 0 || child.sampledSubqueries.size() > 0) {
                sampledSubqueries.add(subquery.getSampledExecution());
            }
        }
        this.isReusable = isReusable;
    }

    /**
     * Releases the plan's reference on what the descriptors still own: all of it before the first execution took it,
     * and the native code of the plan's compiled filters, which executions hold references of their own on. The
     * descriptors are freed now, or by the last instantiation in progress on another thread as it ends; an
     * instantiation that starts after the close fails.
     */
    @Override
    public void close() {
        if (isClosed.compareAndSet(false, true)) {
            CairoException.rethrowCleanupFailure(release(null));
        }
    }

    /**
     * Whether each later execution of the plan instantiates its descriptors, rather than generating the plan again.
     */
    public boolean isReusable() {
        return isReusable;
    }

    ExplainNode getExplainRoot() {
        return explainRoot;
    }

    ObjList<SubqueryPlan> getSubqueryPlans() {
        return subqueryPlans;
    }

    /**
     * Builds an execution of the plan, which owns everything it builds: once for a plan that is not reusable. The
     * instantiation holds a reference on the descriptors until it ends. The first one, which the generation runs in the
     * scope it described the plan in, takes every object the description built and publishes the plan.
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
        if (isPublished) {
            assert scope.hasPublishedPlanData() : "an execution built a descriptor its plan's generation did not build";
        } else {
            isPublished = true;
            final boolean hasTakenAll = scope.publish();
            assert hasTakenAll : "the first execution left an object its description built";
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
            final ResultBatch.Output output = values != null ? new UpdateOutput(instance, values.functions()) : new SelectOutput(instance);
            return new BatchExecution(instance, scope.getDriverCount(), isFrameCapable ? instance.getFrameScan() : null, output,
                    new ExplainSampling(explainRoot, adaptiveIndexes, scans, sampled, subqueries));
        } catch (Throwable th) {
            Misc.free(values, th);
            Misc.free(instance, th);
            throw th;
        }
    }

    /**
     * Ends a hold on the descriptors; the last one frees them. Returns {@code failure} with a cleanup failure folded in.
     */
    private @Nullable Throwable release(@Nullable Throwable failure) {
        if (references.decrementAndGet() > 0) {
            return failure;
        }
        failure = Misc.freeObjListBestEffort(failure, subqueryPlans);
        return Misc.freeBestEffort(failure, pipeline);
    }

    /**
     * Takes a hold on the descriptors for an instantiation, unless the last hold has freed them.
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
