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

import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.griffin.batch.plan.PhysicalPipeline;
import io.questdb.griffin.batch.plan.PipelineGraph;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;

/**
 * The description of a {@link BatchMarkoutJoin} over the rows of its master: the offsets it merges and
 * the columns it reads.
 */
public final class PhysicalMarkoutJoin extends PhysicalOperator<BatchOperator> {
    private final SweepSide left;
    private final SweepSide right;
    private final PhysicalPipeline slave;

    /**
     * The join of the rows of {@code left} by their time with those of {@code slave}, of {@code right}, by their offset, a
     * LONG. Takes {@code slave}.
     */
    public PhysicalMarkoutJoin(PhysicalPipeline slave, SweepSide left, SweepSide right) {
        super(BatchMarkoutJoin.TRAITS);
        this.slave = slave;
        this.left = left;
        this.right = right;
    }

    @Override
    public void addTo(PipelineGraph graph, int reader) {
        slave.addTo(graph, reader);
    }

    /**
     * What EXPLAIN shows of the join: its labels over {@code input}, the master, then the slave.
     */
    @Override
    public ExplainNode explain(ExplainNode input, int workers) {
        return explainOver(input, slave.explain(), workers);
    }

    @Override
    protected void freeOwned() {
        Misc.free(slave);
    }

    @Override
    protected BatchMarkoutJoin build(ExecutionScope scope, int driver) throws SqlException {
        final BatchPipeline offsets = slave.instantiate(scope);
        try {
            return new BatchMarkoutJoin(offsets, new NativeSweep(left, right, JoinKeyColumns.NONE, scope.getDriverMemory(), false, true, false), scope.getDriverMemory());
        } catch (Throwable th) {
            Misc.free(offsets, th);
            throw th;
        }
    }
}
