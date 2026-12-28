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
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.SegmentScheduler;
import io.questdb.griffin.batch.SegmentSpec;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalNode;
import io.questdb.griffin.batch.plan.PhysicalPipeline;
import io.questdb.griffin.batch.plan.PipelineGraph;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.plan.RuntimeFilterSpec;
import io.questdb.griffin.batch.plan.Subplan;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The description of the {@link JoinBuild} of a join step, which the drivers that put out the rows of its side fill where
 * the plan has several, and which an execution puts in its scope for the probes of the step.
 */
public final class PhysicalJoinBuild extends PhysicalNode<JoinBuild> {
    private final Handle<JoinBuild> handle = new Handle<>("join build");
    private final PhysicalPipeline input;
    private final boolean isDefaultMasterBuilt;
    private final boolean isGate;
    private final boolean isMasterBuildUnfiltered;
    private final boolean isSlaveBuildUnfiltered;
    private final @Nullable Handle<DriverSegment> segment;
    private final @Nullable Handle<? extends SideChoice> sides;
    private final ObjList<JoinSpec> specs;
    // runtime filters produced by this join build, or null when none are planned
    private final @Nullable ObjList<RuntimeFilterSpec> runtimeFilters;
    // a GROUP BY that may read the rows by their numbers, or null
    private @Nullable BuildRowNumbers numbers;

    public PhysicalJoinBuild(Subplan input, @Nullable Handle<? extends SideChoice> sides, ObjList<JoinSpec> specs, boolean isGate) {
        this(input, sides, specs, isGate, null);
    }

    /**
     * The build of the rows of {@code input} for the join of {@code specs}, or of the side that {@code sides} gives it,
     * unless null, for the first or the second of them, see {@link JoinBuild}. {@code isGate}: the build is that of an
     * OUTER CROSS step, and no row passes the RIGHT or FULL step whose marks it reads while the build is empty, see
     * {@link io.questdb.griffin.plan.logical.JoinKind#OUTER_CROSS}. Takes {@code input}.
     */
    public PhysicalJoinBuild(
            Subplan input,
            @Nullable Handle<? extends SideChoice> sides,
            ObjList<JoinSpec> specs,
            boolean isGate,
            @Nullable ObjList<RuntimeFilterSpec> runtimeFilters
    ) {
        this(input, sides, specs, isGate, runtimeFilters, specs.getQuick(0).isMasterBuilt());
    }

    public PhysicalJoinBuild(
            Subplan input,
            @Nullable Handle<? extends SideChoice> sides,
            ObjList<JoinSpec> specs,
            boolean isGate,
            @Nullable ObjList<RuntimeFilterSpec> runtimeFilters,
            boolean isDefaultMasterBuilt
    ) {
        this(input, sides, specs, isGate, runtimeFilters, isDefaultMasterBuilt, false, false);
    }

    public PhysicalJoinBuild(
            Subplan input,
            @Nullable Handle<? extends SideChoice> sides,
            ObjList<JoinSpec> specs,
            boolean isGate,
            @Nullable ObjList<RuntimeFilterSpec> runtimeFilters,
            boolean isDefaultMasterBuilt,
            boolean isMasterBuildUnfiltered,
            boolean isSlaveBuildUnfiltered
    ) {
        this.input = input.pipeline();
        this.segment = input.localBuild() != null ? input.localBuild().getHandle() : null;
        this.sides = sides;
        this.specs = specs;
        this.isDefaultMasterBuilt = isDefaultMasterBuilt;
        this.isGate = isGate;
        this.isMasterBuildUnfiltered = isMasterBuildUnfiltered;
        this.isSlaveBuildUnfiltered = isSlaveBuildUnfiltered;
        this.runtimeFilters = runtimeFilters;
        joinNext();
    }

    @Override
    protected JoinBuild build(ExecutionScope scope, int driver) throws SqlException {
        final BatchPipeline rows = input.instantiate(scope);
        ObjList<RuntimeFilter> filters = null;
        if (runtimeFilters != null && runtimeFilters.size() > 0) {
            final int n = runtimeFilters.size();
            filters = new ObjList<>(n);
            final ExecutionMemory sharedMemory = scope.getMemory();
            for (int i = 0; i < n; i++) {
                final RuntimeFilterSpec spec = runtimeFilters.getQuick(i);
                filters.add(scope.shared(spec.getHandle(), () -> new RuntimeFilter(spec, sharedMemory)));
            }
        }
        final JoinBuild build;
        try {
            build = new JoinBuild(rows, segment != null ? scope.get(segment) : null, sides != null ? scope.get(sides) : null, specs, isGate,
                    filters, scope.getMemory(), isDefaultMasterBuilt, isMasterBuildUnfiltered, isSlaveBuildUnfiltered);
        } catch (Throwable th) {
            Misc.free(rows, th);
            throw th;
        }
        try {
            if (numbers != null && numbers.isTaken() && numbers.getBuilds().size() > 1) {
                build.joinNumbered(scope.shared(numbers.getHandle(), NumberedBuilds::new));
            }
            scope.put(handle, build);
            final PlanAnalysis analysis = scope.getAnalysis();
            if (analysis != null && filters != null && getStep() != null) {
                for (int i = 0, n = filters.size(); i < n; i++) {
                    analysis.addRuntimeFilterBuildStats(this, filters.getQuick(i));
                }
            }
        } catch (Throwable th) {
            Misc.free(build, th);
            throw th;
        }
        return build;
    }

    /**
     * Adds the pipelines that fill the build to {@code graph}, where pipeline {@code reader} reads the build.
     */
    public void addTo(PipelineGraph graph, int reader) {
        if (runtimeFilters == null || sides != null) {
            input.addTo(graph, reader);
            return;
        }
        final int buildPipeline = graph.add(reader);
        input.addTo(graph, buildPipeline);
        for (int i = 0, n = runtimeFilters.size(); i < n; i++) {
            final RuntimeFilterSpec spec = runtimeFilters.getQuick(i);
            if (spec.getCondition() == io.questdb.griffin.optimiser.RuntimeFilterCatalog.Condition.ALWAYS) {
                graph.recordRuntimeFilterProducer(spec, buildPipeline);
            }
        }
    }

    /**
     * What EXPLAIN shows of the build: its label over the rows it collects, or those rows alone where each execution
     * chooses the side it builds.
     */
    ExplainNode explain() {
        final ExplainNode built = input.explain();
        if (sides != null && getStep() == null) {
            return explainOver(built, null);
        }
        if (segment != null) {
            built.joinSegment();
        }
        return explainOver(built, null).startSegment();
    }

    @Override
    protected void freeOwned() {
        Misc.free(input);
    }

    /**
     * The handle under which the execution finds the build.
     */
    Handle<JoinBuild> getHandle() {
        return handle;
    }

    /**
     * What the build stores and the probes put out, whichever side an execution builds.
     */
    public JoinSpec getSpec() {
        return specs.getQuick(0);
    }

    public boolean isGate() {
        return isGate;
    }

    /**
     * Whether several drivers collect the rows.
     */
    public boolean isParallel() {
        return segment != null;
    }

    /**
     * Whether the step may return rows of the build by themselves, see {@link JoinSpec#returnsBuildRows}: whichever side
     * an execution builds.
     */
    public boolean returnsBuildRows() {
        return specs.getQuick(0).returnsBuildRows() || specs.getLast().returnsBuildRows();
    }

    /**
     * A GROUP BY may read the rows by {@code numbers}, those of this build among them.
     */
    void setNumbers(BuildRowNumbers numbers) {
        checkDescribing();
        this.numbers = numbers;
    }

    public void addUnmatchedRows(ExecutionScope scope, SegmentSpec spec, int entryStage, int step) {
        spec.addLateRows(new UnmatchedRows(scope.get(handle), entryStage, scope.getMemory()), entryStage, step);
    }

    public void attachCartesianSize(ExecutionScope scope, SegmentSpec spec, SegmentInput input) {
        final JoinBuild build = scope.get(handle);
        final JoinSpec join = getSpec();
        // a COUNT takes the largest LONG for any larger size
        spec.calculateSize(isDirectCount -> JoinProbe.cartesianSize(input.calculateSize(), build.calculateSize(), join.keepsProbeRows(),
                join.returnsBuildRows(), isDirectCount ? Long.MAX_VALUE : -1));
    }

    public void schedule(ExecutionScope scope, SegmentScheduler scheduler, int step, int endStep) {
        scheduler.add(scope.get(handle), step, endStep);
    }

    public interface SideChoice {
        boolean isMasterBuilt();
    }
}
