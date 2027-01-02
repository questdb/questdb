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
 * The description of a {@link BatchAsofSweep}: its inputs, its keys and what else it matches by.
 */
public final class PhysicalAsofSweep extends PhysicalSource<BatchSource> {
    private final AsofSide asof;
    private final boolean isSlaveObserved;
    private final JoinKeyColumns keys;
    private final SweepSide left;
    private final PhysicalPipeline master;
    private final SweepSide right;
    private final PhysicalPipeline slave;

    /**
     * The sweep by {@code keys} over the rows of {@code master}, those of {@code left}, which {@code asof} describes, and
     * of {@code slave}, those of {@code right}. Takes the inputs.
     */
    public PhysicalAsofSweep(PhysicalPipeline master, PhysicalPipeline slave, SweepSide left, SweepSide right, JoinKeyColumns keys, AsofSide asof,
                             boolean isSlaveObserved) {
        this.master = master;
        this.slave = slave;
        this.left = left;
        this.right = right;
        this.keys = keys;
        this.asof = asof;
        this.isSlaveObserved = isSlaveObserved;
    }

    @Override
    public void addTo(PipelineGraph graph, int reader) {
        master.addTo(graph, reader);
        slave.addTo(graph, reader);
    }

    /**
     * What EXPLAIN shows of the join: its labels over the master, then the slave.
     */
    @Override
    public ExplainNode explain() {
        return explainOver(master.explain(), slave.explain());
    }

    @Override
    protected void freeOwned() {
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeBestEffort(null, master), slave));
    }

    @Override
    protected BatchAsofSweep build(ExecutionScope scope, int driver) throws SqlException {
        final BatchPipeline masterInput = master.instantiate(scope);
        BatchPipeline slaveInput = null;
        try {
            slaveInput = slave.instantiate(scope);
            return new BatchAsofSweep(masterInput, slaveInput, new NativeSweep(left, right, keys, scope.getDriverMemory(), false, true, true), asof, left.outputColumns(), isSlaveObserved);
        } catch (Throwable th) {
            Misc.free(slaveInput, th);
            Misc.free(masterInput, th);
            throw th;
        }
    }
}
