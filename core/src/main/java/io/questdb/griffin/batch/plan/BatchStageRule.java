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

import io.questdb.griffin.batch.BatchDelivery;
import io.questdb.griffin.batch.sort.PhysicalLimit;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.UnaryPlan;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import java.util.function.BiFunction;

/**
 * How a single-input logical stage lowers, renders, and consumes its input. The rule belongs to the plan type.
 * Execution-specific choices such as aggregate fusion and bounded sorting still use the facts of the input.
 */
class BatchStageRule<P extends UnaryPlan> {
    private static final BatchStageRule<AggregatePlan> AGGREGATE = new BatchStageRule<>(
            AggregatePlan.class, (generator, plan, _, _, metadata, stages, _) ->
                    generator.aggregates.aggregate(plan, metadata, stages),
            BatchPlanExplainer::describe, (planning, aggregate, _) -> planning.requireAggregate(aggregate)
    );
    private static final BatchStageRule<DistinctPlan> DISTINCT = new BatchStageRule<>(
            DistinctPlan.class, (generator, plan, _, _, metadata, stages, _) -> generator.aggregates.distinct(plan, metadata, stages),
            BatchPlanExplainer::describe, (planning, plan, delivery) -> plan.getAlgorithm() == DistinctPlan.Algorithm.HASH
                    ? planning.requireInput(plan, delivery.under(null, delivery.isLimited()))
                    : planning.requireOrdered(plan, "Distinct", null, delivery.isLimited())
    );
    private static final BatchStageRule<FillPlan> FILL = new BatchStageRule<>(
            FillPlan.class, (generator, plan, _, _, metadata, stages, _) -> generator.aggregates.fill(plan, metadata, stages),
            BatchPlanExplainer::describe, (planning, plan, delivery) -> planning.requireOrdered(plan, "Fill", null, delivery.isLimited())
    );
    private static final BatchStageRule<FilterPlan> FILTER = new BatchStageRule<>(
            FilterPlan.class, (generator, plan, scan, _, metadata, stages, _) -> {
                if (!BatchOperatorLowering.isScanResidual(plan, scan)) {
                    stages.add(generator.describeFilter(plan.getPredicate(), plan.getAlgorithm(), plan.getChild().getOutput(), metadata));
                }
                return metadata;
            }, BatchPlanExplainer::describe, DeliveryPlanning::requireInput
    ) {
        @Override
        boolean demandTransparent(FilterPlan filter) {
            return true;
        }

        @Override
        boolean driverStage(FilterPlan filter) {
            return !PlanRules.isGate(filter.getAlgorithm()) && !PlanRules.isSerial(filter.getPredicate());
        }

        @Override
        Getters getters(FilterPlan filter) {
            return Getters.INPUT;
        }

        @Override
        boolean unstable(FilterPlan filter) {
            return PlanRules.predicateScan(filter) == null && filter.getPredicate().isVolatile();
        }
    };
    private static final BatchStageRule<LatestByPlan> LATEST_BY = new BatchStageRule<>(
            LatestByPlan.class, (_, _, _, _, _, _, _) -> {
                throw new AssertionError("a LATEST ON runs in rounds, see BatchPlanGenerator");
            }, BatchPlanExplainer::describe, (planning, plan, _) -> planning.requireOrdered(plan, "Latest By", null)
    );
    private static final BatchStageRule<LimitPlan> LIMIT = new BatchStageRule<>(
            LimitPlan.class, (generator, plan, _, segment, metadata, stages, _) -> {
                if (!BatchOperatorLowering.isSortLimit(plan)) {
                    stages.add(generator.lowering.limit(plan, segment, metadata, stages));
                }
                return metadata;
            }, BatchPlanExplainer::describe, DeliveryPlanning::requireLimit
    ) {
        @Override
        boolean demandTransparent(LimitPlan limit) {
            return BatchOperatorLowering.isSortLimit(limit) || PhysicalLimit.TRAITS.isDemandTransparent();
        }

        @Override
        Getters getters(LimitPlan limit) {
            return BatchOperatorLowering.isSortLimit(limit) ? Getters.STABLE : Getters.INPUT;
        }
    };
    private static final BatchStageRule<ProjectPlan> PROJECT = new BatchStageRule<>(
            ProjectPlan.class, (generator, plan, _, _, metadata, stages, _) ->
                    BatchOperatorLowering.isElided(plan, metadata) || generator.lowering.isSortPayload(plan)
                            ? metadata : generator.lowering.project(plan, metadata, stages),
            BatchPlanExplainer::describe, DeliveryPlanning::requireInput
    ) {
        @Override
        boolean demandTransparent(ProjectPlan project) {
            return true;
        }

        @Override
        boolean driverStage(ProjectPlan project) {
            return PlanRules.runsInDrivers(project, false);
        }

        @Override
        Getters getters(ProjectPlan project) {
            return PlanRules.hasLiveGetter(project) ? Getters.LIVE : Getters.INPUT;
        }

        @Override
        boolean unstable(ProjectPlan project) {
            return PlanRules.firstUnstable(project.getExpressions()) != null;
        }
    };
    private static final BatchStageRule<SampleByPlan> SAMPLE_BY = new BatchStageRule<>(
            SampleByPlan.class, (generator, plan, _, _, metadata, stages, _) ->
                    generator.aggregates.sampleBy(plan, metadata, stages),
            BatchPlanExplainer::describe, (planning, plan, delivery) -> planning.requireOrdered(plan, "Sample By", null, delivery.isLimited())
    );
    private static final BatchStageRule<SortPlan> SORT = new BatchStageRule<>(
            SortPlan.class, (generator, plan, _, segment, metadata, stages, _) ->
                    generator.lowering.sort(plan, segment, metadata, stages),
            BatchPlanExplainer::describe, DeliveryPlanning::requireSort
    ) {
        @Override
        boolean demandTransparent(SortPlan sort) {
            return !sort.requiresSort();
        }

        @Override
        boolean driverStage(SortPlan sort) {
            return !sort.requiresSort();
        }
    };
    private static final BatchStageRule<WindowPlan> WINDOW = new BatchStageRule<>(
            WindowPlan.class, (generator, plan, _, segment, metadata, stages, _) ->
                    generator.lowering.window(plan, metadata, stages, segment),
            BatchPlanExplainer::describe, (planning, plan, delivery) -> {
                final boolean streamed = BatchOperatorLowering.isStreamed(plan);
                return planning.requireOrdered(plan, "Window", streamed ? delivery.limit() : null, streamed && delivery.isLimited());
            }
    ) {
        @Override
        boolean demandTransparent(WindowPlan window) {
            return BatchOperatorLowering.isStreamed(window);
        }
    };
    private final BiFunction<BatchPlanExplainer, P, ExplainNode> explain;
    private final InputDelivery<P> input;
    private final Lower<P> lower;
    private final Class<P> type;

    private BatchStageRule(Class<P> type, Lower<P> lower, BiFunction<BatchPlanExplainer, P, ExplainNode> explain, InputDelivery<P> input) {
        this.type = type;
        this.lower = lower;
        this.explain = explain;
        this.input = input;
    }

    static BatchStageRule<?> of(UnaryPlan stage) {
        return switch (stage) {
            case AggregatePlan _ -> AGGREGATE;
            case DistinctPlan _ -> DISTINCT;
            case FillPlan _ -> FILL;
            case FilterPlan _ -> FILTER;
            case LatestByPlan _ -> LATEST_BY;
            case LimitPlan _ -> LIMIT;
            case ProjectPlan _ -> PROJECT;
            case SampleByPlan _ -> SAMPLE_BY;
            case SortPlan _ -> SORT;
            case WindowPlan _ -> WINDOW;
        };
    }

    boolean canRunOnDriver(UnaryPlan stage) {
        return driverStage(type.cast(stage));
    }

    /** Whether lowering this stage preserves its consumer's row demand, including when it emits no operator. */
    boolean demandTransparent(P stage) {
        return false;
    }

    boolean driverStage(P stage) {
        return false;
    }

    Getters getters(P stage) {
        return Getters.STABLE;
    }

    ExplainNode explain(BatchPlanExplainer explainer, UnaryPlan stage) {
        return explain.apply(explainer, type.cast(stage));
    }

    boolean isUnstable(UnaryPlan stage) {
        return unstable(type.cast(stage));
    }

    RecordMetadata lower(BatchPlanGenerator generator, UnaryPlan stage, @Nullable ScanPlan scan, @Nullable PhysicalSegment segment,
                         RecordMetadata metadata, ObjList<PhysicalOperator<?>> operators, @Nullable StageChoice choice) throws SqlException {
        return lower.build(generator, type.cast(stage), scan, segment, metadata, operators, choice);
    }

    boolean passesDemand(UnaryPlan stage) {
        return demandTransparent(type.cast(stage));
    }

    Getters resultGetters(UnaryPlan stage) {
        return getters(type.cast(stage));
    }

    DeliveryPlanning.OutputOrder require(DeliveryPlanning planning, UnaryPlan stage, BatchDelivery delivery) {
        return input.require(planning, type.cast(stage), delivery);
    }

    boolean unstable(P stage) {
        return false;
    }

    enum Getters {
        // The stage materializes its values, forwards the input getters, or computes a value at getter time.
        STABLE, INPUT, LIVE
    }

    @FunctionalInterface
    private interface InputDelivery<P> {
        DeliveryPlanning.OutputOrder require(DeliveryPlanning planning, P stage, BatchDelivery delivery);
    }

    @FunctionalInterface
    private interface Lower<P> {
        RecordMetadata build(BatchPlanGenerator generator, P stage, @Nullable ScanPlan scan, @Nullable PhysicalSegment segment,
                             RecordMetadata metadata, ObjList<PhysicalOperator<?>> operators, @Nullable StageChoice choice) throws SqlException;
    }
}
