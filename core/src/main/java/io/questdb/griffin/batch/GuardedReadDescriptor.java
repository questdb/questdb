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
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Misc;

/**
 * The description of a {@link GuardedReadSource}, of a {@code GuardedReadPlan}: its two inputs and the guard that chooses
 * between them. Each execution builds both inputs, of which it opens one.
 */
final class GuardedReadDescriptor extends SourceDescriptor<BatchSource> {
    private final OutputSchema emptySchema;
    private final PipelineDescriptor filtered;
    private final BoundExpression guard;
    private final boolean isGuardWaiting;
    private final PipelineDescriptor open;

    /**
     * The read of {@code filtered} or {@code open}, which it takes, by the value of {@code guard}, which reads no row.
     */
    GuardedReadDescriptor(PipelineDescriptor filtered, PipelineDescriptor open, BoundExpression guard, OutputSchema emptySchema) {
        this.filtered = filtered;
        this.open = open;
        this.guard = guard;
        this.isGuardWaiting = BatchOpen.canSuspend(guard, null);
        this.emptySchema = emptySchema;
    }

    @Override
    public void close() {
        final Throwable failure = Misc.freeBestEffort(null, filtered);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, open));
    }

    @Override
    BatchSource build(ExecutionScope scope, int driver) throws SqlException {
        BatchPipeline filteredPipeline = null;
        BatchPipeline openPipeline = null;
        Function guardFunction = null;
        try {
            filteredPipeline = filtered.instantiate(scope);
            openPipeline = open.instantiate(scope);
            guardFunction = scope.getFunctionInstantiator().instantiate(guard, emptySchema, scope.getExecutionContext());
            return new GuardedReadSource(filteredPipeline, openPipeline, guardFunction, isGuardWaiting);
        } catch (Throwable th) {
            Misc.free(guardFunction, th);
            Misc.free(openPipeline, th);
            Misc.free(filteredPipeline, th);
            throw th;
        }
    }

    /**
     * What EXPLAIN shows of the read: its labels over the filtered input, then the open one.
     */
    @Override
    ExplainNode explain() {
        return explainOver(filtered.explain(), open.explain());
    }

    @Override
    boolean hasDeferredProjection() {
        return filtered.hasDeferredProjection() || open.hasDeferredProjection();
    }
}
