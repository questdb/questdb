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
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.expr.BatchPredicate;
import io.questdb.griffin.batch.expr.NativeExecutionLowering;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.griffin.batch.plan.PipelineGraph;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The description of the {@link JoinProbe} of each driver of a join step.
 */
public final class PhysicalJoinProbe extends PhysicalOperator<BatchOperator> {
    private final PhysicalJoinBuild build;
    private final Handle<JoinProbe> handle = new Handle<>("join probe");
    private final boolean isBuildOwned;
    // the RIGHT or FULL step that no row passes while the build is empty, or null
    private @Nullable PhysicalJoinProbe gated;
    private boolean isGated;

    /**
     * A probe of {@code build}, which EXPLAIN shows under it. With {@code isBuildOwned}, for a step on one driver that its
     * consumer runs, the probe completes the build, see {@link JoinProbe}, and the node takes that of the build.
     */
    public PhysicalJoinProbe(PhysicalJoinBuild build, boolean isBuildOwned) {
        super(JoinProbe.traits(canReadAhead(build), isBuildOwned));
        this.build = build;
        this.isBuildOwned = isBuildOwned;
    }

    private static boolean canReadAhead(PhysicalJoinBuild build) {
        final JoinSpec spec = build.getSpec();
        if (spec.getPairs() != null) {
            return false;
        }
        return !spec.keepsProbeRows() && !spec.returnsBuildRows();
    }

    @Override
    public void addTo(PipelineGraph graph, int reader) {
        if (isBuildOwned) {
            build.addTo(graph, reader);
        }
    }

    @Override
    protected JoinProbe build(ExecutionScope scope, int driver) throws SqlException {
        final JoinBuild rows = isBuildOwned ? build.instantiate(scope) : scope.get(build.getHandle());
        BatchPredicate residual = null;
        JoinProbe probe = null;
        try {
            final PairColumns pairs = build.getSpec().getPairs();
            if (pairs != null) {
                final boolean isByRow = SqlExecutionRequirements.isObserved(pairs.getResidual())
                        || NativeExecutionLowering.hasCustomClockCall(pairs.getResidual(), scope.getExecutionContext());
                residual = BatchPredicate.of(
                        pairs.getResidual(),
                        pairs.getSchema(),
                        pairs.getMetadata(),
                        scope,
                        isByRow
                );
            }
            probe = new JoinProbe(rows, isBuildOwned, residual, traits(), scope.getDriverMemory());
            if (isGated) {
                scope.put(handle, probe);
            }
            if (gated != null) {
                scope.get(gated.handle).setGate(rows);
            }
            final PlanAnalysis analysis = scope.getAnalysis();
            final ObjList<RuntimeFilter> buildFilters = rows.getRuntimeFilters();
            if (analysis != null && buildFilters != null && build.getStep() == null) {
                for (int i = 0, n = buildFilters.size(); i < n; i++) {
                    analysis.addRuntimeFilterBuildStats(this, buildFilters.getQuick(i));
                }
            }
            return probe;
        } catch (Throwable th) {
            if (probe != null) {
                Misc.free(probe, th);
            } else {
                Misc.free(residual, th);
                if (isBuildOwned) {
                    Misc.free(rows, th);
                }
            }
            throw th;
        }
    }

    /**
     * What EXPLAIN shows of the probe: its labels over {@code input}, then the build.
     */
    @Override
    public ExplainNode explain(ExplainNode input, int workers) {
        return explainOver(input, build.explain(), workers);
    }

    @Override
    protected void freeOwned() {
        if (isBuildOwned) {
            Misc.free(build);
        }
    }

    /**
     * No row passes the step of {@code earlier}, a stage of the same pipeline, while the build of this one is empty.
     */
    public void gate(PhysicalJoinProbe earlier) {
        checkDescribing();
        assert isBuildOwned && earlier.isBuildOwned;
        gated = earlier;
        earlier.isGated = true;
    }
}
