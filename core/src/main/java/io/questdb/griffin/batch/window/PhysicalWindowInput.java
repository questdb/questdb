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

package io.questdb.griffin.batch.window;

import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalSegment;
import io.questdb.griffin.batch.plan.PhysicalSegmentInput;
import io.questdb.griffin.batch.plan.PipelineGraph;
import io.questdb.griffin.batch.scan.LateReadRows;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;

/**
 * The description of the rows of a window that the drivers of the segment above it read, see {@link WindowInput}: the
 * segment whose drivers keep the rows, and the calls that they compute. Owns the physical segment.
 */
public final class PhysicalWindowInput extends PhysicalSegmentInput {
    private final PhysicalSegment segment;
    private final WindowStep step;

    /**
     * Takes {@code segment}.
     */
    public PhysicalWindowInput(PhysicalSegment segment, WindowStep step) {
        this.segment = segment;
        this.step = step;
        joinNext();
    }

    @Override
    public void addTo(PipelineGraph graph, int reader, boolean isCollected) {
        segment.addTo(graph, reader);
    }

    @Override
    protected SegmentInput build(ExecutionScope scope, int driver) throws SqlException {
        final DriverSegment rows = segment.instantiate(scope);
        NativeWindowSpec lowering = null;
        StoredWindow window = null;
        try {
            final LateReadRows late = step.buildLateReadRows(scope, rows);
            lowering = step.build(scope);
            window = new StoredWindow(step, lowering, late, scope.getDriverCount(), scope.getMemory());
            lowering = null;
            return new WindowInput(rows, step, window);
        } catch (Throwable th) {
            Misc.free(window, th);
            Misc.free(lowering, th);
            Misc.free(rows, th);
            throw th;
        }
    }

    @Override
    public boolean countsRows() {
        return !step.isTextLimit() && segment.countsRows();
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
