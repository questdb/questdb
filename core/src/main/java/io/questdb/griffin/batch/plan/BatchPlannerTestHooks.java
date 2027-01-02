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

import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.expr.PhysicalProjection;
import io.questdb.griffin.batch.scan.MorselScan;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.std.LongList;
import io.questdb.std.ObjIntHashMap;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * Narrow package-scoped hooks exposing package-private planner helpers and toggles to tests.
 */
@TestOnly
public final class BatchPlannerTestHooks {
    private static volatile boolean isHorizonAggFusionDisabled;

    private BatchPlannerTestHooks() {
    }

    @TestOnly
    public static void buildLiveViewStages(
            BatchPlanGenerator generator,
            ExecutionScope scope,
            ObjList<PhysicalOperator<?>> stages,
            int drivers
    ) throws SqlException {
        final LiveViewStages liveViewStages = new LiveViewStages(generator);
        generator.state.begin(scope);
        generator.state.plan(Parallelism.of(scope.getExecutionContext(), drivers), null, null);
        try {
            liveViewStages.instances(stages, drivers);
        } finally {
            generator.state.end();
        }
    }

    @TestOnly
    public static boolean canFail(ScanPlan scan, BoundExpression expr) {
        return BatchFallibility.canFail(scan, expr);
    }

    @TestOnly
    public static void collectOperators(PhysicalPipeline pipeline, ObjList<PhysicalOperator<?>> out) {
        final PhysicalSource<?> source = pipeline.getSource();
        if (source instanceof PhysicalSegment segment) {
            final ObjList<PhysicalOperator<?>> stages = segment.getRows().getStages();
            for (int i = 0, n = stages.size(); i < n; i++) {
                out.add(stages.getQuick(i));
            }
        } else if (source instanceof PhysicalPipeline nested) {
            collectOperators(nested, out);
        }
        final ObjList<PhysicalOperator<?>> ops = pipeline.getOperators();
        for (int i = 0, n = ops.size(); i < n; i++) {
            out.add(ops.getQuick(i));
        }
    }

    /**
     * The names of the columns that the projections of {@code factory}'s plan compute and may hand on as compact 64-bit
     * decimals, in the order of the operators, separated by commas.
     */
    @TestOnly
    public static String compactColumns(RecordCursorFactory factory) {
        RecordCursorFactory current = factory;
        while (current != null && !(current instanceof BatchRecordCursorFactory)) {
            current = current.getBaseFactory();
        }
        if (!(current instanceof BatchRecordCursorFactory batch) || batch.getPlan() == null) {
            throw new AssertionError("expected BatchRecordCursorFactory with PhysicalPlan");
        }
        final ObjList<PhysicalOperator<?>> operators = new ObjList<>();
        collectOperators(batch.getPlan().getPipeline(), operators);
        final StringSink names = new StringSink();
        for (int i = 0, n = operators.size(); i < n; i++) {
            if (operators.getQuick(i) instanceof PhysicalProjection projection) {
                final RecordMetadata metadata = projection.getMetadata();
                for (int column = 0, m = metadata.getColumnCount(); column < m; column++) {
                    if (projection.isCompact(column)) {
                        names.put(names.length() > 0 ? "," : "").put(metadata.getColumnName(column));
                    }
                }
            }
        }
        return names.toString();
    }

    @TestOnly
    public static void compileLiveViewOutput(
            BatchPlanGenerator generator,
            ExecutionScope scope,
            ProjectPlan project,
            RecordMetadata baseMeta
    ) throws SqlException {
        final LiveViewStages liveViewStages = new LiveViewStages(generator);
        generator.state.begin(scope);
        generator.state.plan(Parallelism.of(scope.getExecutionContext(), 1), null, null);
        try {
            liveViewStages.compileOutput(project, baseMeta, null);
        } finally {
            generator.state.end();
        }
    }

    @TestOnly
    public static long countPrunedPartitions(TableReader reader, @Nullable LongList intervals) {
        return MorselScan.countPrunedPartitions(reader, intervals);
    }

    @TestOnly
    public static ExplainNode describeLatestBy(BatchPlanGenerator generator, LatestByPlan latest) {
        return generator.explainer.describe(latest);
    }

    @TestOnly
    public static void joinNext(PhysicalOperator<?> op) {
        op.joinNext();
    }

    @TestOnly
    public static DriverRowsAccess newDriverRows(
            BatchPlanGenerator generator,
            PhysicalSegmentInput input,
            LogicalPlan plan,
            RecordMetadata metadata,
            int drivers,
            @Nullable String orderNote
    ) {
        final DriverRows rows = new DriverRows(generator, input, plan, metadata, drivers, orderNote);
        return new DriverRowsAccess() {
            @Override
            public void addStage(PhysicalOperator<?> stage) {
                rows.getStages().add(stage);
            }

            @Override
            public void close() {
                rows.close();
            }

            @Override
            public PhysicalSource<?> gather() {
                return rows.gather();
            }

            @Override
            public PhysicalSegmentRows takeRows() {
                return rows.takeRows();
            }
        };
    }

    @TestOnly
    public static QuietCloseable newUpdateAssignments(ProjectPlan project, RecordMetadata meta) throws SqlException {
        return new UpdateAssignments(project, meta);
    }

    @TestOnly
    public static PhysicalPipeline pipelineOf(PhysicalSource<?> source, ObjList<PhysicalOperator<?>> stages) {
        return PhysicalPipeline.of(source, stages);
    }

    @TestOnly
    public static @Nullable String planDeliveryConsumer(LogicalPlan root, LogicalPlan target) {
        final DeliveryPlanning planning = new DeliveryPlanning();
        planning.plan(root, new ObjIntHashMap<>());
        return planning.of(target).consumer();
    }

    @TestOnly
    public static PhysicalPipeline planPipeline(BatchRecordCursorFactory batch) {
        return batch.getPlan().getPipeline();
    }

    @TestOnly
    public static boolean planSerialHashAggregate(
            BatchPlanGenerator generator,
            AggregatePlan plan,
            RecordMetadata base,
            ExecutionScope scope,
            ObjList<PhysicalOperator<?>> operators
    ) throws SqlException {
        generator.state.begin(scope);
        try {
            generator.deliveries.plan(plan, new ObjIntHashMap<>());
            final boolean isSortNeeded = generator.aggregates.needsSort(plan, false);
            generator.aggregates.aggregate(plan, base, operators);
            return isSortNeeded;
        } finally {
            generator.state.end();
        }
    }

    /**
     * Disables or re-enables fused HORIZON JOIN + GROUP BY planning for oracle parity tests.
     */
    @TestOnly
    public static void setHorizonAggFusionDisabled(boolean isDisabled) {
        isHorizonAggFusionDisabled = isDisabled;
    }

    @TestOnly
    public static void workFor(PhysicalNode<?> node, ExplainNode step) {
        node.workFor(step);
    }

    @TestOnly
    static boolean isHorizonAggFusionDisabled() {
        return isHorizonAggFusionDisabled;
    }

    @TestOnly
    public interface DriverRowsAccess extends QuietCloseable {
        void addStage(PhysicalOperator<?> stage);

        PhysicalSource<?> gather();

        PhysicalSegmentRows takeRows();
    }
}
