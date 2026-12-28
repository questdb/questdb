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

import io.questdb.griffin.batch.plan.PhysicalSegmentInput;
import io.questdb.griffin.batch.plan.PhysicalSegmentRows;
import io.questdb.griffin.batch.plan.PipelineGraph;
import io.questdb.griffin.batch.scan.ReadPathPolicy;
import io.questdb.cairo.CairoException;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;

/**
 * The description of an {@link EitherInput}: each execution builds both rows, of which it chooses. Owns the descriptions
 * of both.
 */
public abstract class PhysicalEitherInput extends PhysicalSegmentInput {
    protected final PhysicalSegmentRows first;
    protected final PhysicalSegmentRows second;

    /**
     * Takes both, which as many drivers put out.
     */
    public PhysicalEitherInput(PhysicalSegmentRows first, PhysicalSegmentRows second) {
        this.first = first;
        this.second = second;
    }

    @Override
    public abstract void addTo(PipelineGraph graph, int reader, boolean isCollected);

    @Override
    protected final SegmentInput build(ExecutionScope scope, int driver) throws SqlException {
        SegmentRows firstRows = null;
        SegmentRows secondRows = null;
        try {
            firstRows = first.build(scope, new SegmentSpec());
            secondRows = second.build(scope, new SegmentSpec());
            return build(scope, firstRows, secondRows);
        } catch (Throwable th) {
            Misc.free(secondRows, th);
            Misc.free(firstRows, th);
            throw th;
        }
    }

    /**
     * Builds the input of the execution of {@code scope} over the rows, which it takes unless this fails.
     */
    protected abstract SegmentInput build(ExecutionScope scope, SegmentRows first, SegmentRows second) throws SqlException;

    @Override
    protected final void freeOwned() {
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeBestEffort(null, first), second));
    }

    @Override
    public final void requireFrames(ReadPathPolicy.Reason reason) {
        first.getInput().requireFrames(reason);
        second.getInput().requireFrames(reason);
    }
}
