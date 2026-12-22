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
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The description of the {@link BatchAggregate} of an {@link AggregatePlan}: the plan, the input it reads, and the
 * aggregate's output metadata and traits, which the descriptor lays out from the plan as the planner constructs it.
 * Each execution builds the functions, the kernels and the state of its aggregate. The
 * aggregate merges the partial states of its input's drivers, which it finds in the scope of its execution by
 * {@code partials} or {@code partitions}, or reads its input through the order-sensitive chain that {@code lazy}
 * describes, which it owns, or aggregates its input rows. Grouping sets aggregate in one pass, a map per set.
 */
final class AggregateDescriptor extends OperatorDescriptor<BatchAggregate> {
    private final @Nullable RecordMetadata base;
    private final CairoConfiguration configuration;
    private final boolean isOrderPreserved;
    private final @Nullable LazyProjectionDescriptor lazy;
    private final @Nullable Handle<ObjList<BatchPartialAggregate>> partials;
    private final @Nullable PartitionAggregateDescriptor partitions;
    // the aggregate counts the rows of its single group and reads no column, see BatchAggregateCompiler#isRowCountOnly
    private final boolean isRowCountOnly;
    // The aggregate and its partial or partitioned states use the same implementation.
    private final boolean isRouted;
    private final RecordMetadata metadata;
    private final AggregatePlan plan;
    // the input column whose symbol table each output column keeps, or -1
    private final IntList symbolColumnIndexes;

    private AggregateDescriptor(CairoConfiguration configuration, AggregatePlan plan, @Nullable RecordMetadata base, @Nullable LazyProjectionDescriptor lazy,
                                @Nullable Handle<ObjList<BatchPartialAggregate>> partials, boolean isOrderPreserved,
                                @Nullable PartitionAggregateDescriptor partitions) {
        // an aggregate of the row count alone ends early, reading no row of an input that reports its size
        super(BatchAggregateCompiler.isRowCountOnly(plan) ? BatchAggregate.ROW_COUNT_TRAITS : BatchTraits.BLOCKING);
        assert (base == null) != (lazy == null);
        this.configuration = configuration;
        this.plan = plan;
        this.base = base;
        this.lazy = lazy;
        this.partials = partials;
        this.isOrderPreserved = isOrderPreserved;
        this.partitions = partitions;
        this.isRouted = BatchAggregateCompiler.isRouted(plan.getAggregates());
        this.isRowCountOnly = BatchAggregateCompiler.isRowCountOnly(plan);
        this.symbolColumnIndexes = new IntList(plan.getOutput().getColumnCount());
        this.metadata = layOut(lazy != null ? lazy.getMetadata() : base, symbolColumnIndexes);
    }

    /**
     * The aggregate of the rows of {@code base}.
     */
    static AggregateDescriptor of(CairoConfiguration configuration, AggregatePlan plan, RecordMetadata base) {
        return new AggregateDescriptor(configuration, plan, base, null, null, false, null);
    }

    /**
     * The aggregate that reads the rows of its input through {@code lazy}, which it takes; the chain has no grouping
     * sets above it.
     */
    static AggregateDescriptor ofLazy(CairoConfiguration configuration, AggregatePlan plan, LazyProjectionDescriptor lazy) {
        return new AggregateDescriptor(configuration, plan, null, lazy, null, false, null);
    }

    /**
     * The aggregate that merges the partial states of the drivers of its input, rows of {@code base}, which the
     * execution holds under {@code partials}, keeping the groups in the order of their first rows with
     * {@code isOrderPreserved}. It reads the first rows of the groups the drivers found, for their keys alone, so it
     * computes no argument.
     */
    static AggregateDescriptor merging(CairoConfiguration configuration, AggregatePlan plan, RecordMetadata base,
                                       Handle<ObjList<BatchPartialAggregate>> partials, boolean isOrderPreserved) {
        return new AggregateDescriptor(configuration, plan, base, null, partials, isOrderPreserved, null);
    }

    /**
     * The aggregate that finalizes the group partitions the execution holds under {@code partitions}.
     */
    static AggregateDescriptor mergingPartitions(CairoConfiguration configuration, AggregatePlan plan, RecordMetadata base,
                                                 PartitionAggregateDescriptor partitions) {
        return new AggregateDescriptor(configuration, plan, base, null, null, true, partitions);
    }

    /**
     * Tells the compile observer of the execution of {@code scope} of the {@code calls} aggregate calls that a build
     * evaluates through their legacy functions, see {@link BatchTestHooks.CompileObserver#onLegacyAggregate}.
     */
    static void observeLegacyCalls(ExecutionScope scope, int calls) {
        final BatchTestHooks.CompileObserver observer = scope.getFunctionInstantiator().getEngine().getBatchTestHooks().getCompileObserver();
        if (observer != null) {
            for (int i = 0; i < calls; i++) {
                observer.onLegacyAggregate();
            }
        }
    }

    @Override
    public void close() {
        Misc.free(lazy);
    }

    RecordMetadata getMetadata() {
        return metadata;
    }

    /**
     * For each grouping set of the aggregate, the input columns of the keys it rolls up, which the binder admits only
     * as column keys.
     */
    private static ObjList<IntList> nulledColumns(AggregatePlan plan) {
        final ObjList<IntList> sets = plan.getGroupingSets();
        final ObjList<BoundExpression> keys = plan.getGroupingExpressions();
        final OutputSchema input = plan.getChild().getOutput();
        final ObjList<IntList> nulledColumns = new ObjList<>(sets.size());
        for (int s = 0, n = sets.size(); s < n; s++) {
            final IntList nulled = new IntList();
            for (int k = 0, m = keys.size(); k < m; k++) {
                if (!sets.getQuick(s).contains(k)) {
                    assert LogicalPlans.isColumnKey(plan, keys.getQuick(k));
                    nulled.add(input.getColumnIndexById(((ColumnExpression) keys.getQuick(k)).getColumnId()));
                }
            }
            nulledColumns.add(nulled);
        }
        return nulledColumns;
    }

    @Override
    BatchAggregate build(ExecutionScope scope, int driver) throws SqlException {
        // a merge of partial states or of the partitions of the groups computes no argument
        final boolean isMerging = partials != null || partitions != null;
        final RecordMetadata input = lazy != null ? lazy.getMetadata() : base;
        AggregateAssembly assembly = null;
        GroupFinalizer finalizer = null;
        AggregateInput rows = null;
        try {
            boolean isOpenWaiting = false;
            if (lazy != null) {
                final BatchLazyProjection projection = lazy.newInstance(scope, driver);
                rows = new AggregateInput.Lazy(projection);
                // a fused aggregate opens its order-sensitive chain
                isOpenWaiting = projection.waitsAtOpen() || BatchAggregatePlanner.waitsAtOpen(plan);
            }
            assembly = AggregateAssembly.of(configuration, plan, partitions == null ? input : partitions.argumentInput, !isMerging, false, lazy != null,
                    partitions, scope);
            assert isComputedAsLaidOut(assembly.columns) : "aggregate built other columns than it declares";
            final AggregateState state = assembly.newState(scope, input, plan.hasGroupingSets() ? nulledColumns(plan) : null,
                    plan.getStreamKeyIndex() >= 0 && (partials == null || isOrderPreserved));
            if (isMerging) {
                finalizer = finalizer(scope, state);
                rows = new AggregateInput.MergeKeys();
            } else {
                finalizer = GroupFinalizer.NONE;
                if (rows == null) {
                    rows = new AggregateInput.Plain();
                    isOpenWaiting = state.hasSavedArguments() && BatchAggregatePlanner.waitsAtOpen(plan);
                }
            }
            return new BatchAggregate(metadata, assembly.columns, symbolColumnIndexes, state, rows, finalizer, isOpenWaiting, null, isRowCountOnly);
        } catch (Throwable th) {
            Misc.free(finalizer, th);
            if (assembly != null) {
                assembly.free(th);
            }
            Misc.free(rows, th);
            throw th;
        }
    }

    /**
     * What gives the groups of {@code state}, the state of an aggregate that merges, their values: the partial states of
     * the drivers of its input, or the partitions of its groups.
     */
    private GroupFinalizer finalizer(ExecutionScope scope, AggregateState state) {
        if (partitions != null) {
            return partitions.finalizer(scope, state);
        }
        final ObjList<BatchPartialAggregate> driverPartials = scope.get(partials);
        return state.isGlobal() ? new GroupFinalizer.Partials(driverPartials)
                : new GroupFinalizer.ShardedMerge(driverPartials, isOrderPreserved, scope.getDriverCount());
    }

    /**
     * The input column that the first argument of {@code call} reads as it is, or -1 for a call over a computed value.
     */
    private int argumentColumn(FunctionExpression call) {
        return call.getArgumentCount() > 0 && call.argumentAt(0) instanceof ColumnExpression column && !column.isCast()
                ? plan.getChild().getOutput().getColumnIndexById(column.getColumnId()) : -1;
    }

    /**
     * Whether {@code columns}, the output functions a build made, compute the columns the descriptor lays out: a
     * function for each key, and for each aggregate unless kernels evaluate the aggregates; the function of a computed
     * key or of an aggregate reports the static symbol table and the fields its column declares.
     */
    private boolean isComputedAsLaidOut(ObjList<Function> columns) {
        final ObjList<BoundExpression> keys = plan.getGroupingExpressions();
        final int keyCount = keys.size();
        if (columns.size() != metadata.getColumnCount()) {
            return false;
        }
        for (int i = 0, n = columns.size(); i < n; i++) {
            final Function function = columns.getQuick(i);
            if (function == null) {
                if (i < keyCount || !isRouted) {
                    return false;
                }
            } else if (i >= keyCount && isRouted
                    || !(i < keyCount && keys.getQuick(i) instanceof ColumnExpression) && !PlanMetadata.isComputedAs(metadata, i, function)) {
                return false;
            }
        }
        return true;
    }

    /**
     * The output metadata of the aggregate over rows of {@code input}, and in {@code symbolColumns} the input column
     * whose symbol table each output column keeps, or -1. A column key keeps the metadata of its input column under the
     * output's name. The output keeps the keys of a SYMBOL aggregate, which resolves them itself, as legacy's output
     * does: a dictionary resolves every key it hands out, whether or not it prefers its keys to its text. A computed key
     * holds its text, see GroupByUtils.createColumnFunction, and the function of a computed column reports the static
     * symbol table the plan records for it. A kernel's SYMBOL result keeps the keys of its argument, which the input
     * column's dictionary resolves, or the computed argument's dictionary, which is not static.
     */
    private RecordMetadata layOut(RecordMetadata input, IntList symbolColumns) {
        final ObjList<BoundExpression> keys = plan.getGroupingExpressions();
        final OutputSchema inputSchema = plan.getChild().getOutput();
        final OutputSchema output = plan.getOutput();
        final int keyCount = keys.size();
        final GenericRecordMetadata laidOut = new GenericRecordMetadata();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            final String name = Chars.toString(LogicalPlans.outputColumnName(plan, i));
            final int type = output.getColumnType(i);
            if (i < keyCount && keys.getQuick(i) instanceof ColumnExpression column) {
                final int index = inputSchema.getColumnIndexById(column.getColumnId());
                laidOut.add(Chars.equals(name, input.getColumnName(index)) ? input.getColumnMetadata(index)
                        : new TableColumnMetadata(name, type, input.getColumnIndexType(index), input.getIndexValueBlockCapacity(index),
                        input.isSymbolTableStatic(index), input.getMetadata(index)));
                symbolColumns.add(ColumnType.isSymbol(type) ? index : -1);
            } else if (i >= keyCount && isRouted) {
                final int symbolColumn = ColumnType.isSymbol(type) ? argumentColumn(plan.getAggregates().getQuick(i - keyCount)) : -1;
                laidOut.add(new TableColumnMetadata(name, type, IndexType.NONE, 0, symbolColumn >= 0 && input.isSymbolTableStatic(symbolColumn), null));
                symbolColumns.add(symbolColumn);
            } else {
                laidOut.add(new TableColumnMetadata(name, type, IndexType.NONE, 0, output.isSymbolTableStatic(i),
                        PlanMetadata.computedFields(type, output, i)));
                symbolColumns.add(-1);
            }
        }
        laidOut.setTimestampIndex(PhysicalProperties.timestampIndex(plan));
        return laidOut;
    }
}
