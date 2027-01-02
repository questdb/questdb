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


package io.questdb.griffin.batch.sort;

import io.questdb.griffin.batch.BatchCopier;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalPipeline;
import io.questdb.griffin.batch.plan.PhysicalSource;
import io.questdb.griffin.batch.plan.PipelineGraph;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

/**
 * The physical source for a {@link BatchMerge} of branches in the order of the timestamp column at {@code timestampIndex}:
 * their pipelines, which each execution builds in order, and the copier of the merged rows, which every execution
 * shares. A branch that is a merge in the same order contributes the branches of that merge, see {@link #isMergeOf},
 * so a merge of merges is one merge of all their branches, decided once, as the plan is built. Owns the
 * physical pipelines of the branches.
 */
public final class PhysicalMerge extends PhysicalSource<BatchSource> {
    private final ObjList<PhysicalPipeline> branches;
    private final BatchCopier copier;
    private final boolean isAscending;
    private final RecordMetadata metadata;
    private final int timestampIndex;

    private PhysicalMerge(RecordMetadata metadata, ObjList<PhysicalPipeline> branches, int timestampIndex, boolean isAscending)
            throws SqlException {
        this.copier = BatchCopier.forExecution(metadata);
        this.branches = branches;
        this.metadata = metadata;
        this.timestampIndex = timestampIndex;
        this.isAscending = isAscending;
    }

    /**
     * Whether {@code branch} is a merge in the same order, whose branches the merge over it takes.
     */
    static boolean isMergeOf(PhysicalPipeline branch, int timestampIndex, boolean isAscending) {
        return branch.getBareSource() instanceof PhysicalMerge merge && merge.timestampIndex == timestampIndex && merge.isAscending == isAscending;
    }

    /**
     * The merge of {@code first} and {@code second}, rows of {@code metadata}, which takes both once it returns. Checks
     * that the merge can copy rows of {@code metadata} as the plan is built, which leaves both to the caller when it
     * fails.
     */
    public static PhysicalMerge of(RecordMetadata metadata, PhysicalPipeline first, PhysicalPipeline second, int timestampIndex, boolean isAscending)
            throws SqlException {
        final int branchCount = branchCount(first, timestampIndex, isAscending) + branchCount(second, timestampIndex, isAscending);
        final PhysicalMerge merge = new PhysicalMerge(metadata, new ObjList<>(branchCount), timestampIndex, isAscending);
        // the list has room for every branch, so adding them allocates nothing that can fail
        merge.addBranch(first);
        merge.addBranch(second);
        return merge;
    }

    /**
     * The branches {@code branch} contributes to a merge over it in the order of the timestamp column at
     * {@code timestampIndex}.
     */
    private static int branchCount(PhysicalPipeline branch, int timestampIndex, boolean isAscending) {
        return isMergeOf(branch, timestampIndex, isAscending) ? ((PhysicalMerge) branch.getBareSource()).branches.size() : 1;
    }

    /**
     * What EXPLAIN shows of the merge: its labels over its branches, the branches of each merge it took over included.
     */
    @Override
    public ExplainNode explain() {
        final ObjList<ExplainNode> inputs = new ObjList<>(branches.size());
        for (int i = 0, n = branches.size(); i < n; i++) {
            inputs.add(branches.getQuick(i).explain());
        }
        return explainOver(inputs, 0);
    }

    @Override
    public void addTo(PipelineGraph graph, int reader) {
        for (int i = 0, n = branches.size(); i < n; i++) {
            branches.getQuick(i).addTo(graph, reader);
        }
    }

    @Override
    protected void freeOwned() {
        final Throwable failure = Misc.freeObjListBestEffort(null, branches);
        branches.clear();
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    protected BatchSource build(ExecutionScope scope, int driver) throws SqlException {
        final ObjList<BatchSource> sources = new ObjList<>(branches.size());
        try {
            for (int i = 0, n = branches.size(); i < n; i++) {
                sources.add(branches.getQuick(i).instantiate(scope));
            }
            return new BatchMerge(metadata, copier, sources, timestampIndex, isAscending, scope.getMemory());
        } catch (Throwable th) {
            Misc.freeObjList(sources, th);
            throw th;
        }
    }

    /**
     * Adds {@code branch} to the branches, or the branches of the merge in the same order it is, freeing the pipeline
     * and the merge, which no longer own a branch.
     */
    private void addBranch(PhysicalPipeline branch) {
        if (isMergeOf(branch, timestampIndex, isAscending)) {
            final PhysicalMerge nested = (PhysicalMerge) branch.getBareSource();
            branches.addAll(nested.branches);
            nested.branches.clear();
            Misc.free(branch);
        } else {
            branches.add(branch);
        }
    }
}
