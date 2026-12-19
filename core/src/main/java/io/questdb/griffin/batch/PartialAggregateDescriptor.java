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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The description of the {@link BatchPartialAggregate} of each driver of a parallel aggregate over rows of
 * {@code base}: the plan, an {@link AggregatePlan} or the {@link SampleByPlan} whose drivers aggregate by bucket, and
 * the overloads the build of the plan's first execution selects. The partial of each driver joins the list the
 * execution holds under {@code partials}, which the merging aggregate reads: by driver, see
 * {@link ExecutionScope#shareByDriver}, or, for the lanes of the branches of a set operation, which several segments
 * run, in the order the execution builds them. A partial that a planner builds once, for a consumer that the plan
 * does not describe yet, joins none.
 */
final class PartialAggregateDescriptor extends OperatorDescriptor<BatchPartialAggregate> {
    private final RecordMetadata base;
    private final CairoConfiguration configuration;
    private final boolean isBranchLane;
    private final boolean isEmittingKeys;
    // the partial keeps the states of each morsel apart, see BatchPartialAggregate
    private final boolean isMorselMerged;
    private final boolean isSharded;
    private final @Nullable Handle<ObjList<BatchPartialAggregate>> partials;
    private final GroupingPlan plan;

    /**
     * {@code isEmittingKeys} and {@code isSharded}: see {@link BatchPartialAggregate}. {@code isBranchLane}: the partial
     * is a lane of a branch of a set operation, whose list collects the lanes of every branch.
     */
    PartialAggregateDescriptor(CairoConfiguration configuration, AggregatePlan plan, RecordMetadata base, @Nullable Handle<ObjList<BatchPartialAggregate>> partials,
                               boolean isEmittingKeys, boolean isSharded, boolean isBranchLane) {
        this(configuration, (GroupingPlan) plan, base, partials, isEmittingKeys, isSharded, isBranchLane);
    }

    /**
     * The partial of a driver of a SAMPLE BY, whose rows a {@link SampleByBucketDescriptor} buckets: it passes the rows
     * of its new groups on, for the merge to keep the buckets in the order of their first rows.
     */
    PartialAggregateDescriptor(CairoConfiguration configuration, SampleByPlan plan, RecordMetadata base, Handle<ObjList<BatchPartialAggregate>> partials) {
        this(configuration, (GroupingPlan) plan, base, partials, true, false, false);
    }

    private PartialAggregateDescriptor(CairoConfiguration configuration, GroupingPlan plan, RecordMetadata base,
                                       @Nullable Handle<ObjList<BatchPartialAggregate>> partials, boolean isEmittingKeys, boolean isSharded,
                                       boolean isBranchLane) {
        super(BatchTraits.BLOCKING);
        assert !BatchAggregatePlanner.readsSubquery(plan) : "the partial state of a driver reads a sub-query";
        assert !isBranchLane || partials != null;
        this.configuration = configuration;
        this.plan = plan;
        this.base = base;
        this.partials = partials;
        this.isEmittingKeys = isEmittingKeys;
        this.isSharded = isSharded;
        this.isBranchLane = isBranchLane;
        // the morsels of the drivers of one scan have ordinals of one sequence, which the lanes of several branches do not
        this.isMorselMerged = !isBranchLane && plan instanceof AggregatePlan aggregate && BatchAggregatePlanner.mergesByMorsel(aggregate);
    }

    /**
     * The partial state of a driver of an aggregate of {@code plan} over rows of {@code base}, which the caller owns, or
     * of a partition of its groups. {@code isMorselMerged}: see {@link BatchPartialAggregate}.
     */
    static BatchPartialAggregate newPartial(CairoConfiguration configuration, AggregatePlan plan, RecordMetadata base, boolean isEmittingKeys,
                                            boolean isSharded, boolean isMorselMerged, @Nullable PartitionAggregateDescriptor partition, ExecutionScope scope) throws SqlException {
        if (BatchAggregateCompiler.isRouted(plan.getAggregates())) {
            return newKernelPartial(configuration, plan, base, isEmittingKeys, isSharded, isMorselMerged, partition, scope);
        }
        assert !isMorselMerged : "a partial state per morsel holds the states of kernels";
        final AggregateDescriptor.Assembly assembly = AggregateDescriptor.Assembly.of(plan, partition == null ? base : partition.argumentInput, true, false, partition, scope);
        AggregateState state = null;
        try {
            final boolean isOrdered = plan.getStreamKeyIndex() >= 0 && (isEmittingKeys || partition != null);
            state = assembly.newState(configuration, scope, base, null, partition == null && LogicalPlans.hasTableOrderAggregate(plan.getAggregates()), isOrdered);
            return new BatchPartialAggregate(state, assembly.columns, base.getColumnCount(), configuration, assembly.keyTypes, assembly.valueTypes,
                    isEmittingKeys, isSharded, false);
        } catch (Throwable th) {
            Misc.free(state, th);
            assembly.free(th);
            throw th;
        }
    }

    /**
     * The partial state of a driver of an aggregate of {@code plan}, whose calls their kernels evaluate, over rows of
     * {@code base}, which the caller owns.
     */
    private static BatchPartialAggregate newKernelPartial(CairoConfiguration configuration, AggregatePlan plan, RecordMetadata base,
                                                          boolean isEmittingKeys, boolean isSharded, boolean isMorselMerged, @Nullable PartitionAggregateDescriptor partition, ExecutionScope scope)
            throws SqlException {
        final AggregateDescriptor.KernelAssembly assembly = AggregateDescriptor.KernelAssembly.of(configuration, plan, partition == null ? base : partition.argumentInput, true,
                partition == null && BatchAggregateCompiler.comparesRowOrder(plan.getAggregates()), false, partition, scope);
        AggregateState state = null;
        try {
            final boolean isOrdered = plan.getStreamKeyIndex() >= 0 && (isEmittingKeys || partition != null);
            state = assembly.newState(configuration, scope, base, null, isOrdered);
            return new BatchPartialAggregate(state, assembly.columns, base.getColumnCount(), configuration, assembly.keyTypes, assembly.valueTypes,
                    isEmittingKeys, isSharded, isMorselMerged);
        } catch (Throwable th) {
            if (state != null) {
                Misc.free(state, th);
                assembly.freeColumns(th);
            } else {
                assembly.free(th);
            }
            throw th;
        }
    }

    @Override
    BatchPartialAggregate build(ExecutionScope scope, int driver) throws SqlException {
        final BatchPartialAggregate partial = plan instanceof SampleByPlan sample ? SampleByAggregateDescriptor.newPartial(configuration, sample, base, scope)
                : newPartial(configuration, (AggregatePlan) plan, base, isEmittingKeys, isSharded, isMorselMerged, null, scope);
        if (partials != null) {
            try {
                if (isBranchLane) {
                    scope.shared(partials, ObjList::new).add(partial);
                } else {
                    scope.shareByDriver(partials, driver, partial);
                }
            } catch (Throwable th) {
                Misc.free(partial, th);
                throw th;
            }
        }
        return partial;
    }
}
