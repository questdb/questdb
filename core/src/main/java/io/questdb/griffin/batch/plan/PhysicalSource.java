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

import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.scan.PhysicalScanInput;
import org.jetbrains.annotations.Nullable;

/**
 * What a plan describes of a source: what the planners read before any execution builds it, and how an execution
 * builds it, see {@link PhysicalNode}.
 */
public abstract class PhysicalSource<S extends BatchSource> extends PhysicalNode<S> {

    /**
     * Adds the pipelines that compute what the source reads to {@code graph}, where pipeline {@code reader} reads the
     * source: none unless a subclass overrides it.
     */
    public void addTo(PipelineGraph graph, int reader) {
    }

    /**
     * What EXPLAIN shows of the source: its labels over the trees of its inputs, see {@link #explainOver}; a source
     * without inputs shows its labels alone.
     */
    public ExplainNode explain() {
        return explainOver(null, null);
    }

    /**
     * As {@link BatchSource#hasDeferredProjection()}, for the source the physical node builds.
     */
    public boolean hasDeferredProjection() {
        return false;
    }

    /**
     * The scan whose rows, in its order, are those of the source and keep the ids that it gives them on request, see
     * {@link PhysicalScanInput#trackFrameRows}, or null for a source of other rows.
     */
    public @Nullable PhysicalScanInput rowIdScan() {
        return null;
    }

    @Override
    protected boolean describes(S source) {
        return source.hasDeferredProjection() == hasDeferredProjection();
    }
}
