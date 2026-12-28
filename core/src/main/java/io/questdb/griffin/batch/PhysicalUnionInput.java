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

import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalSegmentInput;
import io.questdb.griffin.batch.plan.PhysicalSegmentRows;
import io.questdb.griffin.batch.plan.PipelineGraph;
import io.questdb.griffin.batch.scan.ReadPathPolicy;
import io.questdb.cairo.CairoException;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

/**
 * The description of the rows of a UNION ALL that the drivers of one segment read branch by branch, see
 * {@link UnionInput}. EXPLAIN shows the set operations as the plan nests them, while the drivers read the branches of a
 * UNION ALL below this one, which nothing but this one reads, as branches of their own. Owns the branches.
 */
public final class PhysicalUnionInput extends PhysicalSegmentInput {
    private final ObjList<PhysicalSegmentRows> branches = new ObjList<>(2);
    private final int drivers;

    /**
     * The rows of {@code first}, then those of {@code second}, on {@code drivers} drivers. Takes both.
     */
    public PhysicalUnionInput(PhysicalSegmentRows first, PhysicalSegmentRows second, int drivers) {
        this.drivers = drivers;
        branches.add(first);
        branches.add(second);
    }

    @Override
    public void addTo(PipelineGraph graph, int reader, boolean isCollected) {
        for (int i = 0, n = branches.size(); i < n; i++) {
            branches.getQuick(i).addTo(graph, reader, false);
        }
    }

    private void buildBranches(ExecutionScope scope, ObjList<SegmentRows> built) throws SqlException {
        for (int i = 0, n = branches.size(); i < n; i++) {
            final PhysicalSegmentRows branch = branches.getQuick(i);
            if (branch.isBare() && branch.getInput() instanceof PhysicalUnionInput nested) {
                nested.buildBranches(scope, built);
            } else {
                built.add(branch.build(scope, new SegmentSpec()));
            }
        }
    }

    @Override
    protected SegmentInput build(ExecutionScope scope, int driver) throws SqlException {
        final ObjList<SegmentRows> built = new ObjList<>(branches.size());
        try {
            buildBranches(scope, built);
            return new UnionInput(built);
        } catch (Throwable th) {
            Misc.freeObjList(built, th);
            throw th;
        }
    }

    @Override
    public boolean countsRows() {
        for (int i = 0, n = branches.size(); i < n; i++) {
            if (!branches.getQuick(i).countsRows()) {
                return false;
            }
        }
        return true;
    }

    @Override
    public ExplainNode explain() {
        final ObjList<ExplainNode> inputs = new ObjList<>(branches.size());
        for (int i = 0, n = branches.size(); i < n; i++) {
            inputs.add(branches.getQuick(i).explain());
        }
        return explainOver(inputs, drivers);
    }

    /**
     * The drivers claim the morsels of a branch after those of the branches before it.
     */
    @Override
    public boolean fixMorsels() {
        for (int i = 0, n = branches.size(); i < n; i++) {
            if (!branches.getQuick(i).getInput().fixMorsels()) {
                return false;
            }
        }
        return true;
    }

    @Override
    protected void freeOwned() {
        CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(null, branches));
    }

    @Override
    public void requireFrames(ReadPathPolicy.Reason reason) {
        for (int i = 0, n = branches.size(); i < n; i++) {
            branches.getQuick(i).getInput().requireFrames(reason);
        }
    }
}
