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

package io.questdb.griffin.batch.join;

import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalPipeline;
import io.questdb.griffin.batch.plan.PhysicalSource;
import io.questdb.griffin.batch.plan.PipelineGraph;
import io.questdb.cairo.CairoException;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;

/**
 * Physical plan node for {@link AdaptiveAsofSource}: holds both the parallel {@code ORDERED_BUILD}
 * pipeline and the 1-driver streaming {@link BatchAsofSweep} fallback pipeline so each execution
 * chooses cleanly at open time without re-planning.
 */
public final class PhysicalAdaptiveAsofSource extends PhysicalSource<BatchSource> {
    private final long estimatedRightRowBytes;
    private final PhysicalPipeline fallback;
    private final boolean isSingleStreamOrderedRight;
    private final PhysicalPipeline primary;

    public PhysicalAdaptiveAsofSource(
            PhysicalPipeline primary,
            PhysicalPipeline fallback,
            long estimatedRightRowBytes,
            boolean isSingleStreamOrderedRight
    ) {
        assert fallback.getSource() instanceof PhysicalAsofSweep;
        this.primary = primary;
        this.fallback = fallback;
        this.estimatedRightRowBytes = estimatedRightRowBytes;
        this.isSingleStreamOrderedRight = isSingleStreamOrderedRight;
    }

    @Override
    public void addTo(PipelineGraph graph, int reader) {
        graph.addOptional(primary, reader);
        graph.addOptional(fallback, reader);
    }

    @Override
    protected AdaptiveAsofSource build(ExecutionScope scope, int driver) throws SqlException {
        final BatchPipeline first = primary.instantiate(scope);
        BatchPipeline second = null;
        try {
            second = fallback.instantiate(scope);
            final BatchAsofSweep sweep = (BatchAsofSweep) second.source;
            return new AdaptiveAsofSource(first, second, sweep, estimatedRightRowBytes, isSingleStreamOrderedRight);
        } catch (Throwable th) {
            Misc.free(second, th);
            Misc.free(first, th);
            throw th;
        }
    }

    @Override
    public ExplainNode explain() {
        return explainOver(primary.explain(), null);
    }

    @Override
    protected void freeOwned() {
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeBestEffort(null, primary), fallback));
    }

    @Override
    public boolean hasDeferredProjection() {
        return primary.hasDeferredProjection() || fallback.hasDeferredProjection();
    }
}
