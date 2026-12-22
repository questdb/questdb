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
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Builds the partition workers for an ordered keyed aggregate. Batch kernels update the final result's stable slots.
 * An aggregate with legacy calls or row-wise waits builds partial states whose keys the final aggregate registers.
 * Each execution binds only its own workers to its final result.
 */
final class PartitionAggregateDescriptor extends OperatorDescriptor<BatchOperator> {
    final boolean usesSlots;
    private final CairoConfiguration configuration;
    private final int partitionCount;
    private final Handle<BatchPartitionAggregate> partitions = new Handle<>("group partitions");
    private final AggregatePlan plan;
    private final AggregateRows rows;
    private final Handle<BatchSlotAggregate> slotUpdates = new Handle<>("partition slot updates");

    PartitionAggregateDescriptor(CairoConfiguration configuration, AggregatePlan plan, AggregateRows rows, int partitionCount) {
        super(BatchTraits.BLOCKING);
        assert !BatchAggregatePlanner.readsSubquery(plan) : "a partition of the groups reads a sub-query";
        this.configuration = configuration;
        this.plan = plan;
        usesSlots = BatchAggregateCompiler.isRouted(plan.getAggregates()) && !BatchAggregateCompiler.readsRowByRow(plan);
        this.rows = rows;
        this.partitionCount = partitionCount;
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
            } else if (rows.getKeyColumn(i) >= 0 && ColumnType.isTimestamp(key.getDataType()) && timestamp < 0) {
                timestamp = rows.getKeyColumn(i);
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
                    workers.add(new AggregateKernelSet(configuration, plan, rows.input, scope.getFunctionInstantiator(), scope.getExecutionContext(),
                            true, false, null));
                }
                updates = new BatchSlotAggregate(rows.metadata, workers, BatchAggregatePlanner.hasDirectAggregateArguments(plan), timestampRuns());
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
                partials.add(PartialAggregateDescriptor.newPartial(configuration, plan, rows, false, false, false, this, scope));
            }
            final ObjList<BoundExpression> keys = plan.getGroupingExpressions();
            final int singleKeyColumn;
            if (keys.size() == 1 && keys.getQuick(0) instanceof ColumnExpression column) {
                singleKeyColumn = plan.getChild().getOutput().getColumnIndexById(column.getColumnId());
            } else {
                singleKeyColumn = keys.size() == 1 ? rows.getKeyColumn(0) : -1;
            }
            partition = new BatchPartitionAggregate(rows.metadata, singleKeyColumn, partials);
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
