/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

package io.questdb.griffin.batch.agg;

import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalSegment;
import io.questdb.griffin.batch.plan.PhysicalSegmentInput;
import io.questdb.griffin.batch.plan.PipelineGraph;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;

/**
 * The description of a {@link RoundsInput}: the output of the kernel of {@code spec} over the segment whose drivers
 * produce its rows. EXPLAIN shows its stage over the rows it reads. Owns the segment.
 */
public final class PhysicalRoundsInput extends PhysicalSegmentInput {
    private final PhysicalSegment segment;
    private final RoundsSpec spec;

    /**
     * Takes {@code segment}.
     */
    public PhysicalRoundsInput(PhysicalSegment segment, RoundsSpec spec) {
        this.segment = segment;
        this.spec = spec;
    }

    @Override
    public void addTo(PipelineGraph graph, int reader, boolean isCollected) {
        segment.addTo(graph, reader);
    }

    @Override
    protected SegmentInput build(ExecutionScope scope, int driver) throws SqlException {
        final DriverSegment rows = segment.instantiate(scope);
        try {
            // after the segment, whose stages hold the buckets of a SAMPLE BY that fills itself
            return new RoundsInput(rows, spec.newKernel(rows, scope), rows.getDriverCount());
        } catch (Throwable th) {
            Misc.free(rows, th);
            throw th;
        }
    }

    @Override
    public ExplainNode explain() {
        return explainOver(segment.explain(), null);
    }

    @Override
    protected void freeOwned() {
        Misc.free(segment);
    }
}
