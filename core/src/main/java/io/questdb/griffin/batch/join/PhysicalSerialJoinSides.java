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

import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalPipeline;
import io.questdb.griffin.batch.plan.PhysicalSource;
import io.questdb.griffin.batch.plan.PipelineGraph;
import io.questdb.cairo.CairoException;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;

/**
 * The description of single-driver {@link SerialJoinSides}, exposing the probed and built {@link PhysicalSource}s
 * directly without fan-out or driver segment wrapping.
 */
public final class PhysicalSerialJoinSides extends PhysicalSource<BatchSource> {
    private final Built built = new Built();
    private final Handle<SerialJoinSides> handle = new Handle<>("serial join sides");
    private final boolean isExplainMasterBuilt;
    private final PhysicalPipeline master;
    private final PhysicalPipeline slave;

    public PhysicalSerialJoinSides(PhysicalPipeline master, PhysicalPipeline slave) {
        this(master, slave, false);
    }

    public PhysicalSerialJoinSides(PhysicalPipeline master, PhysicalPipeline slave, boolean isExplainMasterBuilt) {
        this.master = master;
        this.slave = slave;
        this.isExplainMasterBuilt = isExplainMasterBuilt;
        joinNext();
    }

    @Override
    public void addTo(PipelineGraph graph, int reader) {
        master.addTo(graph, reader);
        slave.addTo(graph, reader);
    }

    @Override
    protected BatchSource build(ExecutionScope scope, int driver) throws SqlException {
        final BatchPipeline left = master.instantiate(scope);
        BatchPipeline right = null;
        try {
            right = slave.instantiate(scope);
            final SerialJoinSides sides = new SerialJoinSides(left, right);
            scope.put(handle, sides);
            return sides.probed();
        } catch (Throwable th) {
            Misc.free(right, th);
            Misc.free(left, th);
            throw th;
        }
    }

    public PhysicalSource<BatchSource> built() {
        return built;
    }

    @Override
    public ExplainNode explain() {
        return explainOver((isExplainMasterBuilt ? slave : master).explain(), null);
    }

    @Override
    protected void freeOwned() {
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeBestEffort(null, master), slave));
    }

    public Handle<SerialJoinSides> getHandle() {
        return handle;
    }

    @Override
    public boolean hasDeferredProjection() {
        return master.hasDeferredProjection() || slave.hasDeferredProjection();
    }

    private final class Built extends PhysicalSource<BatchSource> {
        private Built() {
            joinNext();
        }

        @Override
        public void addTo(PipelineGraph graph, int reader) {
            // the probed pipeline adds both sides
        }

        @Override
        protected BatchSource build(ExecutionScope scope, int driver) {
            return scope.get(handle).built();
        }

        @Override
        public ExplainNode explain() {
            return explainOver((isExplainMasterBuilt ? master : slave).explain(), null);
        }

        @Override
        public boolean hasDeferredProjection() {
            return PhysicalSerialJoinSides.this.hasDeferredProjection();
        }
    }
}
