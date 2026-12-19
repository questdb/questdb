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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Builds the partition workers for an ordered keyed aggregate. Batch kernels update the final result's stable slots.
 * An aggregate with legacy calls or row-wise waits builds partial states whose keys the final aggregate registers.
 * Each execution binds only its own workers to its final result.
 */
final class PartitionAggregateDescriptor extends OperatorDescriptor<BatchOperator> {
    final RecordMetadata argumentInput;
    final boolean usesSlots;
    private final RecordMetadata base;
    private final CairoConfiguration configuration;
    private final int partitionCount;
    private final Handle<BatchPartitionAggregate> partitions = new Handle<>("group partitions");
    private final AggregatePlan plan;
    private final Handle<BatchSlotAggregate> slotUpdates = new Handle<>("partition slot updates");

    PartitionAggregateDescriptor(CairoConfiguration configuration, AggregatePlan plan, RecordMetadata argumentInput, RecordMetadata base, int partitionCount) {
        super(BatchTraits.BLOCKING);
        assert !BatchAggregatePlanner.readsSubquery(plan) : "a partition of the groups reads a sub-query";
        this.configuration = configuration;
        this.plan = plan;
        usesSlots = BatchAggregateCompiler.isRouted(plan.getAggregates()) && !BatchAggregateCompiler.readsRowByRow(plan);
        this.argumentInput = argumentInput;
        this.base = base;
        this.partitionCount = partitionCount;
    }

    /**
     * Appends each computed key as a physical column. The original input columns keep their indexes and symbol
     * bindings, so aggregate arguments still see their input and all consumers of a key read the same stored value.
     */
    static @Nullable ProjectPlan keyProjection(AggregatePlan plan) {
        ProjectPlan projection = null;
        final OutputSchema input = plan.getChild().getOutput();
        int nextId = 0;
        for (int i = 0, n = plan.getGroupingExpressions().size(); i < n; i++) {
            final BoundExpression key = plan.getGroupingExpressions().getQuick(i);
            if (!LogicalPlans.isColumnKey(plan, key)) {
                if (projection == null) {
                    projection = new ProjectPlan().of(plan.getChild(), plan.getPosition());
                    projection.getOutput().copyFrom(input);
                    for (int c = 0, k = input.getColumnCount(); c < k; c++) {
                        final int id = input.getColumnId(c);
                        projection.getExpressions().add(new ColumnExpression().of(id, input.getColumnType(c), plan.getPosition()));
                        nextId = Math.max(nextId, id + 1);
                    }
                }
                projection.getExpressions().add(key);
                final String name = BatchAggregatePlanner.hiddenName(projection.getOutput(), "$partition_key");
                projection.getOutput().add(nextId++, name, key.getDataType(), false);
            }
        }
        return projection;
    }

    /**
     * The physical column holding a computed key, or null for an ordinary aggregate argument.
     */
    @Nullable Function projectedKey(BoundExpression expression) throws SqlException {
        int index = base.getColumnCount();
        for (int i = plan.getGroupingExpressions().size() - 1; i >= 0; i--) {
            final BoundExpression key = plan.getGroupingExpressions().getQuick(i);
            if (!LogicalPlans.isColumnKey(plan, key)) {
                --index;
                if (key == expression) {
                    return FunctionResolver.createColumn(expression.getPosition(), index, base);
                }
            }
        }
        return null;
    }

    GroupFinalizer finalizer(ExecutionScope scope, AggregateState target) {
        if (usesSlots) {
            scope.get(slotUpdates).bind(target.useSlots(partitionCount));
            return GroupFinalizer.NONE;
        }
        return new GroupFinalizer.Partitions(scope.get(partitions));
    }

    /** The already materialized timestamp and its companion key, when together they identify a group. */
    private @Nullable BatchSlotAggregate.TimestampRuns timestampRuns() {
        final ObjList<BoundExpression> keys = plan.getGroupingExpressions();
        if (keys.size() == 0 || keys.size() > 2) {
            return null;
        }
        int integer = -1;
        int timestamp = -1;
        for (int i = 0; i < keys.size(); i++) {
            final BoundExpression key = keys.getQuick(i);
            if (key instanceof ColumnExpression column && !column.isCast() && key.getDataType() == ColumnType.INT) {
                if (integer >= 0) {
                    return null;
                }
                integer = plan.getChild().getOutput().getColumnIndexById(column.getColumnId());
            } else if (!LogicalPlans.isColumnKey(plan, key) && ColumnType.isTimestamp(key.getDataType()) && timestamp < 0) {
                // keyProjection appends the sole computed key after the original input columns.
                timestamp = base.getColumnCount() - 1;
            } else {
                return null;
            }
        }
        return timestamp >= 0 ? new BatchSlotAggregate.TimestampRuns(timestamp, integer) : null;
    }

    @Override
    BatchOperator build(ExecutionScope scope, int driver) throws SqlException {
        if (usesSlots) {
            final ObjList<AggregateKernelSet> workers = new ObjList<>(partitionCount);
            BatchSlotAggregate updates = null;
            try {
                for (int i = 0; i < partitionCount; i++) {
                    workers.add(new AggregateKernelSet(configuration, plan, argumentInput, scope.getFunctionInstantiator(), scope.getExecutionContext(),
                            true, false, null));
                }
                updates = new BatchSlotAggregate(base, workers, BatchAggregatePlanner.hasDirectAggregateArguments(plan), timestampRuns());
                scope.put(slotUpdates, updates);
                return updates;
            } catch (Throwable th) {
                if (updates == null) {
                    Misc.freeObjList(workers, th);
                } else {
                    Misc.free(updates, th);
                }
                throw th;
            }
        }
        final ObjList<BatchPartialAggregate> partials = new ObjList<>(partitionCount);
        BatchPartitionAggregate partition = null;
        try {
            for (int i = 0; i < partitionCount; i++) {
                // the tasks of the partitions update the partials' states, which run no batch of their own
                partials.add(PartialAggregateDescriptor.newPartial(configuration, plan, base, false, false, false, this, scope));
            }
            final ObjList<BoundExpression> keys = plan.getGroupingExpressions();
            final int singleKeyColumn;
            if (keys.size() == 1 && keys.getQuick(0) instanceof ColumnExpression column) {
                singleKeyColumn = plan.getChild().getOutput().getColumnIndexById(column.getColumnId());
            } else if (keys.size() == 1) {
                singleKeyColumn = base.getColumnCount() - 1;
            } else {
                singleKeyColumn = -1;
            }
            partition = new BatchPartitionAggregate(base, singleKeyColumn, partials);
            scope.put(partitions, partition);
            return partition;
        } catch (Throwable th) {
            if (partition != null) {
                Misc.free(partition, th);
            } else {
                Misc.freeObjList(partials, th);
            }
            throw th;
        }
    }
}
