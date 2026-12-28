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

package io.questdb.griffin.batch.plan;

import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.PhysicalGate;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.SegmentPreparation;
import io.questdb.griffin.batch.SegmentScheduler;
import io.questdb.griffin.batch.SegmentSpec;
import io.questdb.griffin.batch.join.PhysicalJoinBuild;
import io.questdb.griffin.batch.join.PhysicalTimeBuild;
import io.questdb.cairo.CairoException;
import io.questdb.griffin.SqlException;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * What the start of a segment completes before its drivers read a row, see {@link SegmentPreparation}: the gates that let
 * the rows of a stage pass or none, and the builds that the join steps among the stages read; and the steps that return
 * rows of their build by themselves, which the drivers read once they read every row before them, see
 * {@code UnmatchedRows}. Owns the physical nodes.
 */
public final class PhysicalPreparations implements QuietCloseable {
    private static final boolean[] KEYED_FIRST = {true, false};
    private final ObjList<PhysicalJoinBuild> builds = new ObjList<>(0);
    // by build: the last step that no row passes while the build lets none pass, which is its own but for a gate
    private final IntList endSteps = new IntList(0);
    // by build: the stage after the probe, which the rows enter that the step returns by themselves
    private final IntList entryStages = new IntList(0);
    // in the order of the stages
    private final ObjList<PhysicalGate> gates = new ObjList<>(0);
    // by gate: the number of stages before it
    private final IntList gateStages = new IntList(0);
    // by gate: the last join step before it, or -1
    private final IntList gateSteps = new IntList(0);
    // by build, in step order
    private final IntList steps = new IntList(0);
    // those of the steps that join by time, in step order
    private final ObjList<PhysicalTimeBuild> timeBuilds = new ObjList<>(0);
    private final IntList timeSteps = new IntList(0);
    // the build of the only step, a cartesian product whose rows the segment counts with those of its input, or null
    private @Nullable PhysicalJoinBuild countedBuild;

    @Override
    public void close() {
        Throwable failure = Misc.freeObjListBestEffort(null, gates);
        failure = Misc.freeObjListBestEffort(failure, builds);
        CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(failure, timeBuilds));
    }

    /**
     * Adds {@code build}, the build of step {@code step}, which it takes. No row passes step {@code endStep} while the
     * build lets none pass, and the rows of the build that the step returns by themselves enter the stages of the drivers
     * at {@code entryStage}.
     */
    void addBuild(int step, PhysicalJoinBuild build, int endStep, int entryStage) {
        builds.add(build);
        steps.add(step);
        endSteps.add(endStep);
        entryStages.add(entryStage);
    }

    /**
     * Adds {@code build}, the build of step {@code step}, which joins rows by time, and takes it.
     */
    void addBuild(int step, PhysicalTimeBuild build) {
        timeBuilds.add(build);
        timeSteps.add(step);
    }

    /**
     * Adds {@code gate}, which the rows pass behind join step {@code step}, or the input for -1, and the first
     * {@code stage} stages of the drivers, and takes it.
     */
    void addGate(PhysicalGate gate, int step, int stage) {
        gates.add(gate);
        gateSteps.add(step);
        gateStages.add(stage);
    }

    /**
     * Adds the pipelines that fill the builds to {@code graph}, where the drivers of pipeline {@code reader} read the
     * builds.
     */
    void addTo(PipelineGraph graph, int reader) {
        for (int i = 0, n = builds.size(); i < n; i++) {
            builds.getQuick(i).addTo(graph, reader);
        }
        for (int i = 0, n = timeBuilds.size(); i < n; i++) {
            timeBuilds.getQuick(i).addTo(graph, reader);
        }
    }

    /**
     * Builds the preparations of the execution of {@code scope}, which {@code spec}, the spec of the segment, owns, and has
     * the start of the segment, which reads {@code input}, complete them.
     */
    void build(ExecutionScope scope, SegmentInput input, SegmentSpec spec) throws SqlException {
        // a closed gate ends the rows before anything reads an input, and the last one those of every step before it
        for (int i = gates.size() - 1; i >= 0; i--) {
            gates.getQuick(i).addTo(scope, spec, gateSteps.getQuick(i));
        }
        final int n = builds.size();
        for (int i = 0; i < n; i++) {
            spec.own(builds.getQuick(i).instantiate(scope));
        }
        final int timeCount = timeBuilds.size();
        for (int i = 0; i < timeCount; i++) {
            spec.own(timeBuilds.getQuick(i).instantiate(scope));
        }
        final SegmentScheduler scheduler = spec.getScheduler();
        // an empty build of a step with keys often ends the rows before a step without keys reads its input
        for (boolean isKeyed : KEYED_FIRST) {
            for (int i = n - 1; i >= 0; i--) {
                if (builds.getQuick(i).getSpec().isKeyed() == isKeyed) {
                    builds.getQuick(i).schedule(scope, scheduler, steps.getQuick(i), endSteps.getQuick(i));
                }
            }
        }
        // these never end the rows, so nothing collects them once another build did
        for (int i = timeCount - 1; i >= 0; i--) {
            timeBuilds.getQuick(i).schedule(scope, scheduler, timeSteps.getQuick(i));
        }
        for (int i = 0; i < n; i++) {
            if (builds.getQuick(i).returnsBuildRows()) {
                final int entryStage = entryStages.getQuick(i);
                builds.getQuick(i).addUnmatchedRows(scope, spec, entryStage, steps.getQuick(i));
            }
        }
        if (countedBuild != null) {
            countedBuild.attachCartesianSize(scope, spec, input);
        }
    }

    /**
     * Whether the segment counts its rows from those of its input and of a build, see {@link #countProduct}.
     */
    boolean countsProduct() {
        return countedBuild != null;
    }

    /**
     * The rows of the segment are the product of those of its input and of {@code build}, which it counts them from, or
     * not when that is null.
     */
    void countProduct(@Nullable PhysicalJoinBuild build) {
        countedBuild = build;
    }

    boolean isEmpty() {
        return gates.size() == 0 && builds.size() == 0 && timeBuilds.size() == 0;
    }

    /**
     * What EXPLAIN shows of the gates behind the first {@code stage} stages, which {@code drivers} drivers run, over
     * {@code node}, the tree of those.
     */
    ExplainNode explainGates(ExplainNode node, int stage, int drivers) {
        for (int i = 0, n = gates.size(); i < n; i++) {
            if (gateStages.getQuick(i) == stage) {
                node = gates.getQuick(i).explainOver(node, null, drivers).keepRows();
            }
        }
        return node;
    }

    /**
     * Whether a gate can wait for WAL progress, so that an open segment does not know whether its rows pass.
     */
    boolean hasWaitingGate() {
        for (int i = 0, n = gates.size(); i < n; i++) {
            if (gates.getQuick(i).waitsForWal()) {
                return true;
            }
        }
        return false;
    }
}
