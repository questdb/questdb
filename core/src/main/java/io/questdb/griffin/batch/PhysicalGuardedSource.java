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

import io.questdb.griffin.batch.expr.NativeExpressionLowering;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalSource;
import io.questdb.griffin.batch.plan.PipelineGraph;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

/**
 * The description of a single-driver {@link GuardedSource} for a {@code GuardedReadPlan}.
 */
public final class PhysicalGuardedSource extends PhysicalSource<BatchSource> {
    private final PhysicalSource<?> filtered;
    private final BoundExpression guard;
    private final boolean isGuardWaiting;
    private final PhysicalSource<?> unfiltered;

    public PhysicalGuardedSource(PhysicalSource<?> filtered, PhysicalSource<?> unfiltered, BoundExpression guard) throws SqlException {
        try {
            NativeExpressionLowering.checkBatchRoutes(guard);
        } catch (Throwable th) {
            Misc.free(filtered, th);
            Misc.free(unfiltered, th);
            throw th;
        }
        this.filtered = filtered;
        this.unfiltered = unfiltered;
        this.guard = guard;
        this.isGuardWaiting = BatchOpen.canSuspend(guard, null);
    }

    @Override
    public void addTo(PipelineGraph graph, int reader) {
        graph.addOptional(filtered, reader);
        graph.addOptional(unfiltered, reader);
    }

    @Override
    protected GuardedSource build(ExecutionScope scope, int driver) throws SqlException {
        final BatchSource first = filtered.instantiate(scope);
        BatchSource second = null;
        Function guardFn = null;
        try {
            second = unfiltered.instantiate(scope);
            guardFn = scope.getFunctionInstantiator().instantiateBatchExpression(
                    guard, new OutputSchema(), null, scope.getExecutionContext(), isGuardWaiting ? new ObjList<>() : null);
            return new GuardedSource(first, second, guardFn, isGuardWaiting);
        } catch (Throwable th) {
            Misc.free(guardFn, th);
            Misc.free(second, th);
            Misc.free(first, th);
            throw th;
        }
    }

    @Override
    public ExplainNode explain() {
        return explainOver(filtered.explain(), unfiltered.explain(), 1);
    }

    @Override
    protected void freeOwned() {
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeBestEffort(null, filtered), unfiltered));
    }

    @Override
    public boolean hasDeferredProjection() {
        return filtered.hasDeferredProjection() || unfiltered.hasDeferredProjection();
    }
}
