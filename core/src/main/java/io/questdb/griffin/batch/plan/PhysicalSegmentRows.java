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

import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.ChainTraits;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.PhysicalGuardedInput;
import io.questdb.griffin.batch.PhysicalUnionInput;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.SegmentRows;
import io.questdb.griffin.batch.SegmentSpec;
import io.questdb.griffin.batch.join.PhysicalJoinSides;
import io.questdb.griffin.batch.scan.PhysicalScanInput;
import io.questdb.griffin.batch.sort.PhysicalParallelMerge;
import io.questdb.griffin.batch.window.PhysicalAdaptiveWindowInput;
import io.questdb.cairo.CairoException;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.TestOnly;

/**
 * The description of the rows that drivers put out, see {@link SegmentRows}: what the drivers read, the stages each
 * driver runs over it, and what completes before they do, see {@link PhysicalPreparations}. Each execution builds the
 * input, then the preparations, then the stages of each of its drivers, as many as the execution
 * runs when the rows are parallel, and one otherwise. A segment delivers the rows, see {@link PhysicalSegment}, a
 * UNION ALL reads them as those of a branch, see {@link PhysicalUnionInput}, or an execution chooses between them and
 * others, see {@link PhysicalGuardedInput} and {@link PhysicalJoinSides}. Owns the physical nodes.
 */
public final class PhysicalSegmentRows implements QuietCloseable {
    // the drivers the plan describes the rows on, which EXPLAIN shows the stages on
    private final int drivers;
    private final PhysicalSegmentInput input;
    private final PhysicalPreparations preparations;
    private final ObjList<PhysicalOperator<?>> stages;
    // what the stages of a driver declare together
    private ChainTraits traits;

    /**
     * The rows of {@code input} through {@code stages}, on one driver or on those of an execution when {@code drivers} is
     * more than one. {@code preparations}: the gates between the stages and the builds that their join steps read. Takes
     * the physical nodes.
     */
    PhysicalSegmentRows(PhysicalSegmentInput input, PhysicalPreparations preparations, ObjList<PhysicalOperator<?>> stages, int drivers) {
        this.input = input;
        this.preparations = preparations;
        this.stages = stages;
        this.drivers = drivers;
        this.traits = ChainTraits.ofPhysical(stages);
        input.feed(stages);
    }

    /**
     * The stages of each of {@code driverCount} drivers of the execution of {@code scope}, which {@code stages}
     * describe, for a segment to take; the caller owns them. The execution builds them driver by driver, unless a test
     * reverses the order, see {@link BatchTestHooks#setLaneOrderReversed}.
     */
    @TestOnly
    ObjList<PhysicalOperator<?>> getStages() {
        return stages;
    }

    private static ObjList<ObjList<BatchOperator>> instantiateDrivers(ExecutionScope scope, ObjList<PhysicalOperator<?>> stages, int driverCount)
            throws SqlException {
        final ObjList<ObjList<BatchOperator>> drivers = new ObjList<>(driverCount);
        final int stageCount = stages.size();
        for (int driver = 0; driver < driverCount; driver++) {
            drivers.add(new ObjList<>(stageCount));
        }
        try {
            if (scope.getExecutionContext().getCairoEngine().getBatchTestHooks().isLaneOrderReversed()) {
                for (int i = 0; i < stageCount; i++) {
                    for (int driver = driverCount - 1; driver >= 0; driver--) {
                        drivers.getQuick(driver).add(stages.getQuick(i).instantiate(scope, driver));
                    }
                }
            } else {
                for (int driver = 0; driver < driverCount; driver++) {
                    final ObjList<BatchOperator> operators = drivers.getQuick(driver);
                    for (int i = 0; i < stageCount; i++) {
                        operators.add(stages.getQuick(i).instantiate(scope, driver));
                    }
                }
            }
            return drivers;
        } catch (Throwable th) {
            BatchRuntime.freeDriverOperators(drivers, th);
            throw th;
        }
    }

    /**
     * Whether the rows of {@code input} through stages of {@code traits} are rows of a scan that no index selects, in the
     * order of the scan.
     */
    static boolean canReadLate(PhysicalSegmentInput input, ChainTraits traits) {
        return input instanceof PhysicalScanInput scan && !scan.isIndexed() && traits.isStream();
    }

    /**
     * Whether the rows of the inputs, which an execution tells without reading them, tell the count of those of
     * {@code input} through {@code preparations} and stages of {@code traits}: of those of an input through stages that keep
     * each of them, which all pass the gates or none does, or of those of a join of a scan and a build, see
     * {@link PhysicalPreparations#countProduct}.
     */
    public static boolean countsRows(PhysicalSegmentInput input, PhysicalPreparations preparations, ChainTraits traits) {
        return preparations.countsProduct() || input.countsRows() && traits.isRowPreserving() && !preparations.hasWaitingGate();
    }

    @Override
    public void close() {
        Throwable failure = Misc.freeObjListBestEffort(null, stages);
        failure = Misc.freeBestEffort(failure, preparations);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, input));
    }

    /**
     * Adds {@code stage}, which the drivers run after all others, and takes it.
     */
    void addLast(PhysicalOperator<?> stage) {
        stages.add(stage);
        traits = ChainTraits.ofPhysical(stages);
    }

    /**
     * Adds the pipelines that compute what the drivers read and wait for to {@code graph}, where the drivers run
     * {@code pipeline}. {@code isCollected}: they keep the rows that they put out.
     */
    public void addTo(PipelineGraph graph, int pipeline, boolean isCollected) {
        input.addTo(graph, pipeline, isCollected && !keepsBatches());
        preparations.addTo(graph, pipeline);
        for (int i = 0, n = stages.size(); i < n; i++) {
            stages.getQuick(i).addTo(graph, pipeline);
        }
    }

    /**
     * Builds the rows of the execution of {@code scope}, which the caller owns. {@code spec}: what the consumer of the
     * rows asks of them, to which the build adds what they prepare and hold. Takes {@code spec}, on success or failure.
     */
    public SegmentRows build(ExecutionScope scope, SegmentSpec spec) throws SqlException {
        SegmentInput rows = null;
        ObjList<ObjList<BatchOperator>> operators = null;
        try {
            rows = input.instantiate(scope);
            preparations.build(scope, rows, spec);
            for (int i = 0, n = stages.size(); i < n; i++) {
                stages.getQuick(i).buildShared(scope, spec, i);
            }
            operators = instantiateDrivers(scope, stages, drivers > 1 ? scope.getDriverCount() : 1);
            return new SegmentRows(rows, operators, traits, spec, scope.getMemory());
        } catch (Throwable th) {
            if (operators != null) {
                BatchRuntime.freeDriverOperators(operators, th);
            }
            Misc.free(spec, th);
            Misc.free(rows, th);
            throw th;
        }
    }

    /**
     * Whether an execution tells the number of rows without reading them, see
     * {@link #countsRows(PhysicalSegmentInput, PhysicalPreparations, ChainTraits)}.
     */
    public boolean countsRows() {
        return countsRows(input, preparations, traits);
    }

    /**
     * What EXPLAIN shows of the rows: their input, then the stages of the drivers and the gates between them in order, on
     * the rows' drivers.
     */
    public ExplainNode explain() {
        ExplainNode node = preparations.explainGates(input.explain(), 0, drivers);
        for (int i = 0, n = stages.size(); i < n; i++) {
            node = preparations.explainGates(stages.getQuick(i).explain(node, drivers), i + 1, drivers);
        }
        if (input instanceof PhysicalAdaptiveWindowInput adaptive) {
            adaptive.attachStep();
        }
        return node;
    }

    int getDrivers() {
        return drivers;
    }

    public PhysicalSegmentInput getInput() {
        return input;
    }

    ChainTraits getTraits() {
        return traits;
    }

    /**
     * Whether the rows are those of a scan that no index selects, every one of them in the order of the scan, or, as the
     * open rows tell, none, in columns that the scan reads.
     */
    boolean isScanProjection() {
        return (input instanceof PhysicalScanInput scan && !scan.isIndexed()
                || input instanceof PhysicalParallelMerge merge && merge.isRowPreserving())
                && traits.isProjection()
                && !preparations.hasWaitingGate();
    }

    /**
     * Whether the rows are those of the input as they are, without a stage or a gate.
     */
    public boolean isBare() {
        return stages.size() == 0 && preparations.isEmpty();
    }

    /**
     * Whether a stage keeps batches of the input or frames that it looks up, see {@link PhysicalOperator#keepsBatches()}.
     */
    private boolean keepsBatches() {
        for (int i = 0, n = stages.size(); i < n; i++) {
            if (stages.getQuick(i).keepsBatches()) {
                return true;
            }
        }
        return false;
    }
}
