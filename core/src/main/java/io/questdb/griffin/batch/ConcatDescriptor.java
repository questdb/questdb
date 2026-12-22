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

import io.questdb.cairo.CairoException;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

/**
 * The description of a {@link BatchUnionAllSource}: the pipelines of its branches, which each execution builds in
 * order. A branch that is a pipeline without stages over a concatenation contributes the branches of that
 * concatenation, so consecutive UNION ALL branches are one list of branches, decided once, as the plan is described.
 * Owns the descriptors of the branches.
 */
final class ConcatDescriptor extends SourceDescriptor<BatchUnionAllSource> {
    private final ObjList<PipelineDescriptor> branches;
    // what EXPLAIN shows under the concatenation: its branches, and in place of the branches of each concatenation it
    // took over, that concatenation, which shows them as the plan's set operations nest
    private final ObjList<SourceDescriptor<?>> shownInputs = new ObjList<>(2);

    private ConcatDescriptor(ObjList<PipelineDescriptor> branches) {
        this.branches = branches;
    }

    /**
     * The concatenation of {@code first} and {@code second}, which takes both once it returns.
     */
    static ConcatDescriptor of(PipelineDescriptor first, PipelineDescriptor second) {
        final ConcatDescriptor concat = new ConcatDescriptor(new ObjList<>(branchCount(first) + branchCount(second)));
        // the list has room for every branch, so adding them allocates nothing that can fail
        concat.addBranch(first);
        concat.addBranch(second);
        return concat;
    }

    /**
     * The branches {@code branch} contributes to a concatenation over it.
     */
    private static int branchCount(PipelineDescriptor branch) {
        return branch.getBareSource() instanceof ConcatDescriptor nested ? nested.branches.size() : 1;
    }

    @Override
    public void close() {
        final Throwable failure = Misc.freeObjListBestEffort(null, branches);
        branches.clear();
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * What EXPLAIN shows of the concatenation: its labels over its inputs as the set operations of the plan nest them,
     * see {@link #addBranch}.
     */
    @Override
    ExplainNode explain() {
        final ObjList<ExplainNode> inputs = new ObjList<>(shownInputs.size());
        for (int i = 0, n = shownInputs.size(); i < n; i++) {
            inputs.add(shownInputs.getQuick(i).explain());
        }
        return explainOver(inputs, 0);
    }

    @Override
    boolean hasDeferredProjection() {
        for (int i = 0, n = branches.size(); i < n; i++) {
            if (branches.getQuick(i).hasDeferredProjection()) {
                return true;
            }
        }
        return false;
    }

    @Override
    BatchUnionAllSource build(ExecutionScope scope, int driver) throws SqlException {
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
     * operation it describes, over the branches it contributed.
     */
    private void addBranch(PipelineDescriptor branch) {
        if (branch.getBareSource() instanceof ConcatDescriptor nested) {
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
