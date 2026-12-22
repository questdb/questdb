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
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The description of a {@link HashJoinStep}, a hash join step that owns its master: the descriptor of the master and of
 * the step's build, see {@link HashBuildDescriptor}, and the facts of the step. Each execution builds the master, then
 * the build over it, which it puts in its scope for the step's probes, then the step. An OUTER CROSS join sets the gate
 * of the master side of the RIGHT or FULL join under it, which the gate's filter in that join's master builds, see
 * {@link RowsGateDescriptor}.
 */
final class HashJoinDescriptor extends SourceDescriptor<HashJoinStep> {
    private final HashBuildDescriptor build;
    private final BuildSide buildSide;
    private final @Nullable Handle<HashJoinStep.BuildRowsGate> gate;
    private final boolean hasResidual;
    private final JoinKind kind;
    private final PipelineDescriptor master;
    // the label that shows the build of the master's rows over the master, or null
    private @Nullable ExplainNode masterBuildNode;

    /**
     * The step of {@code build} over the rows of {@code master}, of a join of {@code kind} that builds the input
     * {@code buildSide} names. {@code gate}: the gate of the master side of the RIGHT or FULL join under an OUTER CROSS
     * join, which its master builds, null for another kind. Takes the descriptors of the master and the build.
     */
    HashJoinDescriptor(PipelineDescriptor master, HashBuildDescriptor build, JoinKind kind, BuildSide buildSide, boolean hasResidual,
                       @Nullable Handle<HashJoinStep.BuildRowsGate> gate) {
        assert (gate != null) == (kind == JoinKind.OUTER_CROSS);
        this.master = master;
        this.build = build;
        this.kind = kind;
        this.buildSide = buildSide;
        this.hasResidual = hasResidual;
        this.gate = gate;
    }

    /**
     * What EXPLAIN shows of the step: its labels over the master, then the build.
     */
    @Override
    ExplainNode explain() {
        final ExplainNode masterNode = master.explain();
        return explainOver(masterBuildNode != null ? masterBuildNode.copyLabel().child(masterNode) : masterNode, build.explain());
    }

    /**
     * Shows in EXPLAIN the build of the master's rows as {@code label}, over the master.
     */
    void showMasterBuild(ExplainNode label) {
        masterBuildNode = label;
    }

    @Override
    public void close() {
        final Throwable failure = Misc.freeBestEffort(null, master);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, build));
    }

    @Override
    HashJoinStep build(ExecutionScope scope, int driver) throws SqlException {
        final BatchPipeline masterInput = master.instantiate(scope);
        HashBuild hashBuild = null;
        try {
            hashBuild = build.newBuild(scope, masterInput);
            return new HashJoinStep(masterInput, hashBuild, kind, buildSide, hasResidual, gate != null ? scope.get(gate) : null);
        } catch (Throwable th) {
            Misc.free(hashBuild, th);
            Misc.free(masterInput, th);
            throw th;
        }
    }
}
