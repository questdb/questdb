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
import io.questdb.griffin.batch.plan.PhysicalPipeline;
import io.questdb.griffin.batch.plan.PhysicalSource;
import io.questdb.griffin.batch.plan.PipelineGraph;
import io.questdb.cairo.CairoException;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The physical node of a {@link BatchUnionAllSource}: the pipelines of its branches, which each execution builds in
 * order. A branch that is a pipeline without stages over a concatenation contributes the branches of that
 * concatenation, so consecutive UNION ALL branches are one list of branches, decided once, as the plan is built.
 * Owns the physical pipelines of the branches.
 */
public final class PhysicalConcat extends PhysicalSource<BatchUnionAllSource> {
    private @Nullable ObjList<PhysicalPipeline> branches;
    // what EXPLAIN shows under the concatenation: its branches, and in place of the branches of each concatenation it
    // took over, that concatenation, which shows them as the plan's set operations nest
    private final ObjList<PhysicalSource<?>> shownInputs = new ObjList<>(2);

    private PhysicalConcat(ObjList<PhysicalPipeline> branches) {
        this.branches = branches;
    }

    /**
     * The concatenation of {@code first} and {@code second}, which takes both once it returns.
     */
    public static PhysicalConcat of(PhysicalPipeline first, PhysicalPipeline second) {
        if (first.getBareSource() instanceof PhysicalConcat nested) {
            // Reuse the left concatenation's branch list in place so N-way left-deep UNION ALL flattens in O(N).
            nested.checkDescribing();
            final ObjList<PhysicalPipeline> stolen = nested.branches;
            final PhysicalConcat concat = new PhysicalConcat(stolen);
            nested.branches = null;
            try {
                concat.shownInputs.add(nested);
                Misc.free(first);
                concat.addBranch(second);
            } catch (Throwable th) {
                Misc.free(concat, th);
                throw th;
            }
            return concat;
        }
        final PhysicalConcat concat = new PhysicalConcat(new ObjList<>(1 + branchCount(second)));
        concat.addBranch(first);
        concat.addBranch(second);
        return concat;
    }

    /**
     * The branches {@code branch} contributes to a concatenation over it.
     */
    private static int branchCount(PhysicalPipeline branch) {
        return branch.getBareSource() instanceof PhysicalConcat nested ? nested.branches.size() : 1;
    }

    @Override
    public void addTo(PipelineGraph graph, int reader) {
        for (int i = 0, n = branches.size(); i < n; i++) {
            branches.getQuick(i).addTo(graph, reader);
        }
    }

    @Override
    protected void freeOwned() {
        if (branches != null) {
            final Throwable failure = Misc.freeObjListBestEffort(null, branches);
            branches.clear();
            CairoException.rethrowCleanupFailure(failure);
        }
    }

    /**
     * What EXPLAIN shows of the concatenation: its labels over its inputs as the set operations of the plan nest them,
     * see {@link #addBranch}.
     */
    @Override
    public ExplainNode explain() {
        final ObjList<ExplainNode> inputs = new ObjList<>(shownInputs.size());
        for (int i = 0, n = shownInputs.size(); i < n; i++) {
            inputs.add(shownInputs.getQuick(i).explain());
        }
        return explainOver(inputs, 0);
    }

    @Override
    public boolean hasDeferredProjection() {
        for (int i = 0, n = branches.size(); i < n; i++) {
            if (branches.getQuick(i).hasDeferredProjection()) {
                return true;
            }
        }
        return false;
    }

    @Override
    protected BatchUnionAllSource build(ExecutionScope scope, int driver) throws SqlException {
        final ObjList<BatchSource> sources = new ObjList<>(branches.size());
        try {
            for (int i = 0, n = branches.size(); i < n; i++) {
                sources.add(branches.getQuick(i).instantiate(scope));
            }
            return new BatchUnionAllSource(sources);
        } catch (Throwable th) {
            Misc.freeObjList(sources, th);
            throw th;
        }
    }

    /**
     * Adds {@code branch} to the branches, or the branches of the concatenation it is, freeing the pipeline and the
     * concatenation, which no longer own a branch. EXPLAIN shows the nested concatenation as the plan's set
     * operation it represents, over the branches it contributed.
     */
    private void addBranch(PhysicalPipeline branch) {
        if (branch.getBareSource() instanceof PhysicalConcat nested) {
            nested.checkDescribing();
            branches.addAll(nested.branches);
            nested.branches.clear();
            shownInputs.add(nested);
            Misc.free(branch);
        } else {
            branches.add(branch);
            shownInputs.add(branch);
        }
    }
}
