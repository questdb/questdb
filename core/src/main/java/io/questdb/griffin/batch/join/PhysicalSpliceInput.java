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

import io.questdb.griffin.batch.BatchDelivery;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferPool;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.SegmentRows;
import io.questdb.griffin.batch.SegmentSpec;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalNode;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.griffin.batch.plan.PhysicalPipeline;
import io.questdb.griffin.batch.plan.PhysicalSegmentInput;
import io.questdb.griffin.batch.plan.PhysicalSegmentRows;
import io.questdb.griffin.batch.plan.PipelineGraph;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The description of a {@link SpliceInput}: each side is either a {@link TableSide} (sliced directly from a
 * {@link FrameTable} with zero materialization) or a {@link BuildSide} (materialized in parallel into a
 * {@code SpliceStore} or streamed directly on 1 driver under tight memory / single-worker fallback). Owns both sides.
 */
public final class PhysicalSpliceInput extends PhysicalSegmentInput {
    private final int drivers;
    private final boolean isOrdered;
    private final JoinKeyColumns keys;
    private final Side left;
    private final Side right;
    private boolean isFixed;

    /**
     * The splice of {@code left} and {@code right} by {@code keys} on {@code drivers} drivers. {@code isOrdered}: the consumer
     * wants the rows in the order of time. Takes both sides.
     */
    public PhysicalSpliceInput(Side left, Side right, JoinKeyColumns keys, boolean isOrdered, int drivers) {
        this.left = left;
        this.right = right;
        this.keys = keys;
        this.isOrdered = isOrdered;
        this.drivers = drivers;
    }

    @Override
    public void addTo(PipelineGraph graph, int reader, boolean isCollected) {
        left.addTo(graph, reader);
        right.addTo(graph, reader);
    }

    @Override
    protected SegmentInput build(ExecutionScope scope, int driver) throws SqlException {
        final int driverCount = scope.getDriverCount();
        SpliceInput.SpliceBuild leftBuild = null;
        SpliceInput.SpliceBuild rightBuild = null;
        FrameTable leftTable = null;
        FrameTable rightTable = null;
        final ObjList<SpliceInput.Reader> readers = new ObjList<>(driverCount);
        try {
            if (left instanceof BuildSide bs) {
                leftBuild = bs.instantiate(scope);
            }
            if (right instanceof BuildSide bs) {
                rightBuild = bs.instantiate(scope);
            }
            for (int i = 0; i < driverCount; i++) {
                final int outer = scope.enterDriver(i);
                try {
                    readers.add(newReader(scope, leftBuild, rightBuild));
                } finally {
                    scope.enterDriver(outer);
                }
            }
            leftTable = left instanceof TableSide ts ? ts.table.getFrames(scope) : null;
            rightTable = right instanceof TableSide ts ? ts.table.getFrames(scope) : null;
            return new SpliceInput(
                    readers,
                    leftTable,
                    leftBuild,
                    left.sweep(),
                    rightTable,
                    rightBuild,
                    right.sweep(),
                    isOrdered,
                    isFixed,
                    scope.getMemory()
            );
        } catch (Throwable th) {
            Misc.freeObjList(readers, th);
            Misc.free(rightTable, th);
            Misc.free(leftTable, th);
            Misc.free(rightBuild, th);
            Misc.free(leftBuild, th);
            throw th;
        }
    }

    /**
     * What EXPLAIN shows of the join: its labels over the tables and/or Splice Build sides.
     */
    @Override
    public ExplainNode explain() {
        return explainOver(left.explain(drivers), right.explain(drivers));
    }

    /**
     * The ranges are the same for any number of drivers, and the morsels have their rows in one order.
     */
    @Override
    public boolean fixMorsels() {
        isFixed = true;
        return true;
    }

    @Override
    protected void freeOwned() {
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeBestEffort(null, left), right));
    }

    private SpliceInput.Reader newReader(
            ExecutionScope scope,
            @Nullable SpliceInput.SpliceBuild leftBuild,
            @Nullable SpliceInput.SpliceBuild rightBuild
    ) throws SqlException {
        TableRows masterRows = null;
        TableRows slaveRows = null;
        NativeSweep sweep = null;
        BufferPool pool = null;
        BatchView output = null;
        SpliceDriver driver = null;
        try {
            final BatchPipeline masterPipeline;
            final boolean ownsMaster;
            if (left instanceof TableSide ts) {
                masterRows = ts.newRows(scope);
                masterPipeline = masterRows.getPipeline();
                ownsMaster = true;
            } else {
                assert leftBuild != null;
                // Pass streamPipeline to every reader so multi-phase segments (RIGHT/FULL JOIN) and UNION ALL
                // branches can run streaming fallback on whichever driver claims phase 0 (serialized via isSolo).
                masterPipeline = leftBuild.getStreamPipeline();
                ownsMaster = false;
            }

            final BatchPipeline slavePipeline;
            final boolean ownsSlave;
            if (right instanceof TableSide ts) {
                slaveRows = ts.newRows(scope);
                slavePipeline = slaveRows.getPipeline();
                ownsSlave = true;
            } else {
                assert rightBuild != null;
                slavePipeline = rightBuild.getStreamPipeline();
                ownsSlave = false;
            }

            sweep = new NativeSweep(left.sweep(), right.sweep(), keys, scope.getDriverMemory(), true, true, false);
            pool = new BufferPool();
            output = new BatchView(sweep.getOutputColumnCount(), BatchRuntime.BATCH_ROW_COUNT, pool);
            final TableRows masterRef = masterRows;
            final TableRows slaveRef = slaveRows;
            driver = new SpliceDriver(
                    masterPipeline,
                    ownsMaster,
                    slavePipeline,
                    ownsSlave,
                    sweep,
                    output,
                    scope.getDriverMemory()
            );
            masterRows = null;
            slaveRows = null;
            sweep = null;
            output = null;
            final SpliceInput.Reader reader = new SpliceInput.Reader(driver, masterRef, slaveRef, pool);
            driver = null;
            return reader;
        } catch (Throwable th) {
            Misc.free(driver, th);
            Misc.free(output, th);
            Misc.free(sweep, th);
            Misc.free(slaveRows, th);
            Misc.free(masterRows, th);
            if (pool != null) {
                pool.release(th);
            }
            throw th;
        }
    }

    public sealed interface Side extends QuietCloseable permits TableSide, BuildSide {
        public void addTo(PipelineGraph graph, int reader);

        public ExplainNode explain(int drivers);

        SweepSide sweep();
    }

    /**
     * A side reading a table directly in place through {@code stages}, its filter and projection. Owns the table and stages.
     */
    public record TableSide(TimeSide.Table table, ObjList<PhysicalOperator<?>> stages,
                            SweepSide sweep) implements Side {

        @Override
        public void addTo(PipelineGraph graph, int reader) {
        }

        @Override
        public void close() {
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeObjListBestEffort(null, stages), table));
        }

        @Override
        public ExplainNode explain(int drivers) {
            ExplainNode node = table.explain(drivers);
            for (int i = 0, n = stages.size(); i < n; i++) {
                node = stages.getQuick(i).explain(node, drivers);
            }
            return node;
        }

        /**
         * The rows for a driver of the execution of {@code scope}, which the caller owns.
         */
        TableRows newRows(ExecutionScope scope) throws SqlException {
            final ObjList<BatchOperator> operators = new ObjList<>(stages.size());
            try {
                for (int i = 0, n = stages.size(); i < n; i++) {
                    operators.add(stages.getQuick(i).instantiate(scope));
                }
                return table.newRows(scope, operators);
            } catch (Throwable th) {
                Misc.freeObjList(operators, th);
                throw th;
            }
        }
    }

    /**
     * A non-table timestamp-ordered side (subquery, CTE, {@code UNION ALL}, {@code SAMPLE BY}, or prior join step)
     * materialized into a {@code SpliceStore} when running in parallel or streamed directly on 1 driver when falling back.
     * Extends {@link PhysicalNode} so {@link PlanAnalysis} attributes {@code Splice Build} work and rows directly.
     */
    public static final class BuildSide extends PhysicalNode<SpliceInput.SpliceBuild> implements Side {
        private final CairoConfiguration configuration;
        private final IntList keyColumns;
        private final RecordMetadata metadata;
        private final @Nullable PhysicalPipeline serialPipeline;
        private final SweepSide sweep;
        private final @Nullable PhysicalSegmentRows upstream;

        private BuildSide(
                CairoConfiguration configuration,
                @Nullable PhysicalSegmentRows upstream,
                @Nullable PhysicalPipeline serialPipeline,
                RecordMetadata metadata,
                OutputSchema output,
                SweepSide sweep,
                IntList keyColumns,
                int buildDrivers,
                String label
        ) {
            this.configuration = configuration;
            this.upstream = upstream;
            this.serialPipeline = serialPipeline;
            this.metadata = metadata;
            this.sweep = sweep;
            this.keyColumns = keyColumns;
            show(new ExplainNode(label).workers(upstream != null ? buildDrivers : 1).output(output));
        }

        public static BuildSide ofParallel(
                CairoConfiguration configuration,
                PhysicalSegmentRows upstream,
                RecordMetadata metadata,
                OutputSchema output,
                SweepSide sweep,
                IntList keyColumns,
                int buildDrivers
        ) {
            return ofParallel(configuration, upstream, metadata, output, sweep, keyColumns, buildDrivers, "Splice Build");
        }

        public static BuildSide ofParallel(
                CairoConfiguration configuration,
                PhysicalSegmentRows upstream,
                RecordMetadata metadata,
                OutputSchema output,
                SweepSide sweep,
                IntList keyColumns,
                int buildDrivers,
                String label
        ) {
            return new BuildSide(configuration, upstream, null, metadata, output, sweep, keyColumns, buildDrivers, label);
        }

        public static BuildSide ofSerial(
                CairoConfiguration configuration,
                PhysicalPipeline serialPipeline,
                RecordMetadata metadata,
                OutputSchema output,
                SweepSide sweep,
                IntList keyColumns
        ) {
            return ofSerial(configuration, serialPipeline, metadata, output, sweep, keyColumns, "Splice Build");
        }

        public static BuildSide ofSerial(
                CairoConfiguration configuration,
                PhysicalPipeline serialPipeline,
                RecordMetadata metadata,
                OutputSchema output,
                SweepSide sweep,
                IntList keyColumns,
                String label
        ) {
            return new BuildSide(configuration, null, serialPipeline, metadata, output, sweep, keyColumns, 1, label);
        }

        @Override
        public void addTo(PipelineGraph graph, int reader) {
            if (upstream != null) {
                // isCollected == false keeps shared CTEs compatible with open-time streaming fallback.
                upstream.addTo(graph, graph.add(reader), false);
            } else {
                assert serialPipeline != null;
                serialPipeline.addTo(graph, reader);
            }
        }

        @Override
        public ExplainNode explain(int drivers) {
            final ExplainNode child = upstream != null ? upstream.explain() : serialPipeline.explain();
            if (upstream != null) {
                child.joinSegment();
            }
            return explainOver(child, null).startSegment();
        }

        @Override
        public SweepSide sweep() {
            return sweep;
        }

        @Override
        protected SpliceInput.SpliceBuild build(ExecutionScope scope, int driver) throws SqlException {
            if (upstream != null) {
                SegmentRows rows = null;
                DriverSegment segment = null;
                try {
                    rows = upstream.build(scope, new SegmentSpec());
                    segment = new DriverSegment(configuration, rows, metadata, BatchDelivery.LOCAL_SINKS, true);
                    rows = null; // owned by `segment`
                    return SpliceInput.SpliceBuild.ofParallel(segment, metadata, sweep, keyColumns, scope.getMemory());
                } catch (Throwable th) {
                    Misc.free(segment, th);
                    Misc.free(rows, th);
                    throw th;
                }
            }
            assert serialPipeline != null;
            final BatchPipeline pipeline = serialPipeline.instantiate(scope);
            try {
                return SpliceInput.SpliceBuild.ofSerial(pipeline, metadata, sweep, keyColumns, scope.getMemory());
            } catch (Throwable th) {
                Misc.free(pipeline, th);
                throw th;
            }
        }

        @Override
        protected void freeOwned() {
            if (upstream != null) {
                Misc.free(upstream);
            } else {
                Misc.free(serialPipeline);
            }
        }
    }
}
