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


import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.PhysicalEitherInput;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.SegmentRows;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalSegmentInput;
import io.questdb.griffin.batch.plan.PhysicalSegmentRows;
import io.questdb.griffin.batch.plan.PipelineGraph;
/**
 * The description of the {@link JoinSides} of a join step of which each execution builds the smaller side: the input of the
 * segment that probes, which holds the rows of both, and the input of the segment that builds, see {@link #built()}. Both
 * work for the join: the step of an input counts the rows of that input, whichever segment reads it.
 */
public final class PhysicalJoinSides extends PhysicalEitherInput {
    private final Built built = new Built();
    private final Handle<JoinSides> handle = new Handle<>("join sides");
    private final boolean isExplainMasterBuilt;

    /**
     * Takes {@code master} and {@code slave}, which as many drivers put out.
     */
    public PhysicalJoinSides(PhysicalSegmentRows master, PhysicalSegmentRows slave) {
        this(master, slave, false);
    }

    public PhysicalJoinSides(PhysicalSegmentRows master, PhysicalSegmentRows slave, boolean isExplainMasterBuilt) {
        super(master, slave);
        this.isExplainMasterBuilt = isExplainMasterBuilt;
        joinNext();
    }

    /**
     * Either segment may read either side, so each waits for what both need.
     */
    @Override
    public void addTo(PipelineGraph graph, int reader, boolean isCollected) {
        first.addTo(graph, reader, false);
        second.addTo(graph, reader, false);
    }

    @Override
    protected SegmentInput build(ExecutionScope scope, SegmentRows master, SegmentRows slave) {
        final JoinSides sides = new JoinSides(master, slave);
        scope.put(handle, sides);
        return sides.probed();
    }

    /**
     * The input of the segment that builds, whose execution the scope has once it has that of the segment that probes.
     */
    public PhysicalSegmentInput built() {
        return built;
    }

    /**
     * EXPLAIN shows the master under the probe and the slave under the build.
     */
    @Override
    public ExplainNode explain() {
        return explainOver((isExplainMasterBuilt ? second : first).explain(), null);
    }

    public Handle<JoinSides> getHandle() {
        return handle;
    }

    private final class Built extends PhysicalSegmentInput {

        private Built() {
            joinNext();
        }

        @Override
        public void addTo(PipelineGraph graph, int reader, boolean isCollected) {
            // the segment that probes, which waits for the one that builds, adds what both read
        }

        @Override
        protected SegmentInput build(ExecutionScope scope, int driver) {
            return scope.get(handle).built();
        }

        @Override
        public ExplainNode explain() {
            return explainOver((isExplainMasterBuilt ? first : second).explain(), null);
        }
    }
}
