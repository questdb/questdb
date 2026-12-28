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


package io.questdb.griffin.batch.agg;

import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalSegment;
import io.questdb.griffin.batch.plan.PhysicalSegmentInput;
import io.questdb.griffin.batch.plan.PipelineGraph;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;

/**
 * The description of the groups that the drivers of a segment read, see {@link HashGroupsInput}: the segment whose drivers
 * find them, and the groups. EXPLAIN shows the GROUP BY over what those drivers do for it. Owns the operators.
 */
public final class PhysicalHashGroupsInput extends PhysicalSegmentInput {
    private final PhysicalHashGroups groups;
    private final PhysicalSegment segment;

    /**
     * Takes {@code segment} and {@code groups}.
     */
    public PhysicalHashGroupsInput(PhysicalSegment segment, PhysicalHashGroups groups) {
        this.segment = segment;
        this.groups = groups;
    }

    @Override
    public void addTo(PipelineGraph graph, int reader, boolean isCollected) {
        segment.addTo(graph, reader);
    }

    @Override
    protected SegmentInput build(ExecutionScope scope, int driver) throws SqlException {
        final DriverSegment rows = segment.instantiate(scope);
        try {
            return new HashGroupsInput(rows, (HashGroups) groups.newInstance(scope, driver));
        } catch (Throwable th) {
            Misc.free(rows, th);
            throw th;
        }
    }

    @Override
    public ExplainNode explain() {
        return explainOver(groups.explainInDrivers(segment.explain()), null);
    }

    @Override
    protected void freeOwned() {
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeBestEffort(null, groups), segment));
    }

    /**
     * The columns of the groups.
     */
    public RecordMetadata getMetadata() {
        return groups.getSpec().getMetadata();
    }
}
