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

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.codegen.AggregateFactoryGenerator;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.groupby.GroupingFunction;
import io.questdb.griffin.engine.functions.memoization.MemoizerFunction;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The description of the {@link BatchAggregate} of an {@link AggregatePlan}: the plan, the input it reads, and what the
 * build of the plan's first execution found out as the plan was described, the aggregate's output metadata and the
 * overloads its kernels select. Each execution builds the functions, the kernels and the state of its aggregate. The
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
    private final AggregatePlan plan;
    // The aggregate and its partial or partitioned states use the same implementation.
    private final boolean isRouted;
    private RecordMetadata metadata;
    private IntList symbolColumnIndexes;

    private AggregateDescriptor(CairoConfiguration configuration, AggregatePlan plan, @Nullable RecordMetadata base, @Nullable LazyProjectionDescriptor lazy,
                                @Nullable Handle<ObjList<BatchPartialAggregate>> partials, boolean isOrderPreserved,
                                @Nullable PartitionAggregateDescriptor partitions) {
        // the first build learns whether the aggregate reads the row count alone, which ends it early
        super(null);
        assert (base == null) != (lazy == null);
        this.configuration = configuration;
        this.plan = plan;
        this.base = base;
        this.lazy = lazy;
        this.partials = partials;
        this.isOrderPreserved = isOrderPreserved;
        this.partitions = partitions;
        this.isRouted = BatchAggregateCompiler.isRouted(plan.getAggregates());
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

    private static Function recordFunction(BoundExpression expression, OutputSchema schema, RecordMetadata input, FunctionInstantiator instantiator,
                                           SqlExecutionContext context, @Nullable ObjList<MemoizerFunction> saved,
                                           @Nullable PartitionAggregateDescriptor partition) throws SqlException {
        if (partition != null) {
            final Function column = partition.projectedKey(expression);
            if (column != null) {
                return column;
            }
        }
        return BatchExpression.recordFunction(expression, schema, input, instantiator, context, saved);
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

    /**
     * The build that describes the plan lays out the output metadata.
     */
    @Override
    BatchAggregate build(ExecutionScope scope, int driver) throws SqlException {
        return isRouted ? buildKernels(scope, driver) : buildFunctions(scope, driver);
    }

    /**
     * The aggregate that evaluates its calls through legacy's functions.
     */
    private BatchAggregate buildFunctions(ExecutionScope scope, int driver) throws SqlException {
        BatchLazyProjection projection = null;
        AggregateInput rows = null;
        GroupFinalizer finalizer = null;
        Assembly assembly = null;
        AggregateState state = null;
        try {
            if (lazy != null) {
                projection = lazy.newInstance(scope, driver);
                rows = new AggregateInput.Lazy(projection);
            }
            final RecordMetadata input = lazy != null ? lazy.getMetadata() : base;
            final boolean isMerging = partials != null || partitions != null;
            assembly = Assembly.of(plan, partitions == null ? input : partitions.argumentInput, !isMerging, lazy != null, partitions, scope);
            final ObjList<IntList> nulledColumns = plan.hasGroupingSets() ? nulledColumns(plan) : null;
            if (!isDescribed()) {
                layOutMetadata(input, assembly.columns);
            }
            final boolean isOrdered = plan.getStreamKeyIndex() >= 0 && (partials == null || isOrderPreserved);
            state = assembly.newState(configuration, scope, input, nulledColumns, false, isOrdered);
            final boolean isOpenWaiting;
            if (isMerging) {
                finalizer = finalizer(scope, state);
                rows = new AggregateInput.MergeKeys();
                isOpenWaiting = false;
            } else if (projection == null) {
                rows = new AggregateInput.Plain();
                finalizer = GroupFinalizer.NONE;
                isOpenWaiting = assembly.saved != null && BatchAggregatePlanner.waitsAtOpen(plan);
            } else {
                // a fused aggregate opens its order-sensitive chain
                finalizer = GroupFinalizer.NONE;
                isOpenWaiting = projection.waitsAtOpen() || BatchAggregatePlanner.waitsAtOpen(plan);
            }
            return new BatchAggregate(metadata, assembly.columns, symbolColumnIndexes, state, rows, finalizer, isOpenWaiting, null);
        } catch (Throwable th) {
            Misc.free(finalizer, th);
            Misc.free(state, th);
            if (assembly != null) {
                assembly.free(th);
            }
            Misc.free(rows, th);
            throw th;
        }
    }

    /**
     * The aggregate that evaluates its calls through their kernels; a merge of partial states or of the partitions of the
     * groups computes no argument.
     */
    private BatchAggregate buildKernels(ExecutionScope scope, int driver) throws SqlException {
        final boolean isMerging = partials != null || partitions != null;
        BatchLazyProjection projection = null;
        KernelAssembly assembly = null;
        AggregateState state = null;
        GroupFinalizer finalizer = null;
        AggregateInput rows = null;
        try {
            if (lazy != null) {
                projection = lazy.newInstance(scope, driver);
                rows = new AggregateInput.Lazy(projection);
            }
            final RecordMetadata input = lazy != null ? lazy.getMetadata() : base;
            assembly = KernelAssembly.of(configuration, plan, partitions == null ? input : partitions.argumentInput, !isMerging, false, lazy != null, partitions, scope);
            if (!isDescribed()) {
                layOutMetadata(input, assembly.columns);
            }
            final boolean isOrdered = plan.getStreamKeyIndex() >= 0 && (partials == null || isOrderPreserved);
            state = assembly.newState(configuration, scope, input, plan.hasGroupingSets() ? nulledColumns(plan) : null, isOrdered);
            final boolean isOpenWaiting;
            if (isMerging) {
                finalizer = finalizer(scope, state);
                rows = new AggregateInput.MergeKeys();
                isOpenWaiting = false;
            } else if (projection == null) {
                finalizer = GroupFinalizer.NONE;
                rows = new AggregateInput.Plain();
                isOpenWaiting = state.hasSavedArguments() && BatchAggregatePlanner.waitsAtOpen(plan);
            } else {
                // a fused aggregate opens its order-sensitive chain
                finalizer = GroupFinalizer.NONE;
                isOpenWaiting = projection.waitsAtOpen() || BatchAggregatePlanner.waitsAtOpen(plan);
            }
            return new BatchAggregate(metadata, assembly.columns, symbolColumnIndexes, state, rows, finalizer, isOpenWaiting, null);
        } catch (Throwable th) {
            Misc.free(finalizer, th);
            Misc.free(rows, th);
            if (state != null) {
                Misc.free(state, th);
                assembly.freeColumns(th);
            } else if (assembly != null) {
                assembly.free(th);
            }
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

    private void layOutMetadata(RecordMetadata input, ObjList<Function> columns) {
        final ObjList<BoundExpression> keys = plan.getGroupingExpressions();
        final OutputSchema inputSchema = plan.getChild().getOutput();
        final OutputSchema output = plan.getOutput();
        final int keyCount = keys.size();
        final int columnCount = output.getColumnCount();
        final GenericRecordMetadata laidOut = new GenericRecordMetadata();
        final IntList symbolColumns = new IntList(columnCount);
        for (int i = 0; i < columnCount; i++) {
            final String name = Chars.toString(LogicalPlans.outputColumnName(plan, i));
            final int type = output.getColumnType(i);
            if (i < keyCount && keys.getQuick(i) instanceof ColumnExpression column) {
                final int index = inputSchema.getColumnIndexById(column.getColumnId());
                laidOut.add(Chars.equals(name, input.getColumnName(index)) ? input.getColumnMetadata(index)
                        : new TableColumnMetadata(name, type, input.getColumnIndexType(index), input.getIndexValueBlockCapacity(index),
                        input.isSymbolTableStatic(index), input.getMetadata(index)));
                symbolColumns.add(ColumnType.isSymbol(type) ? index : -1);
                continue;
            }
            // an aggregate that a kernel evaluates has no function; its result's type has no metadata of its own
            final Function function = columns.getQuick(i);
            // The output keeps the keys of a SYMBOL aggregate, which resolves them itself, as legacy's output does: a
            // dictionary resolves every key it hands out, whether or not it prefers its keys to its text. A computed
            // key holds its text, see GroupByUtils.createColumnFunction. A kernel's SYMBOL result keeps the keys of
            // its argument, which the input column's dictionary resolves, or the computed argument's dictionary.
            final int symbolColumn = function == null && ColumnType.isSymbol(type) ? argumentColumn(plan.getAggregates().getQuick(i - keyCount)) : -1;
            final SymbolFunction symbol = function instanceof SymbolFunction f ? f : null;
            laidOut.add(new TableColumnMetadata(name, type, IndexType.NONE, 0,
                    symbolColumn >= 0 ? input.isSymbolTableStatic(symbolColumn) : symbol != null && symbol.isSymbolTableStatic(),
                    function != null ? function.getMetadata() : null));
            symbolColumns.add(symbolColumn);
        }
        laidOut.setTimestampIndex(PhysicalProperties.timestampIndex(plan));
        metadata = laidOut;
        symbolColumnIndexes = symbolColumns;
    }

    /**
     * The kernels of one build of an aggregate of an {@link AggregatePlan} over rows of an input, see
     * {@link AggregateKernelSet}, and the layout of its key map, whose values hold the kernels' states of the groups:
     * the keys as legacy lays them out, and an output function of each key, which the aggregate's operator takes with
     * the functions of the computed keys, while the state takes the kernels.
     */
    static final class KernelAssembly {
        final ObjList<Function> columns = new ObjList<>();
        final ListColumnFilter keyColumns = new ListColumnFilter();
        final ObjList<Function> keyFunctions = new ObjList<>();
        final ArrayColumnTypes keyTypes = new ArrayColumnTypes();
        final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
        private AggregateKernelSet kernels;
        // the tokens of the rows are the ids the rows carry, see AggregateKernelSet
        private boolean useRowIds;

        /**
         * Builds the kernels and the keys of {@code plan} over rows of {@code input}, which the caller frees with
         * {@link #free} unless a state took them; {@code computesArguments}: the aggregate computes the arguments of
         * its rows, which a merge of partial states does not. {@code useRowIds}: see {@link AggregateKernelSet}.
         * {@code isOverLazyChain}: the aggregate reads the rows through a lazy chain. Such an aggregate, and one whose
         * keys or arguments a batch cannot compute ahead, see {@link BatchAggregateCompiler#readsRowByRow}, computes its
         * keys and arguments for one row at a time, memoized, see {@link AggregateRowUpdate}.
         */
        static KernelAssembly of(CairoConfiguration configuration, AggregatePlan plan, RecordMetadata input, boolean computesArguments,
                                 boolean useRowIds, boolean isOverLazyChain, @Nullable PartitionAggregateDescriptor partition, ExecutionScope scope) throws SqlException {
            final KernelAssembly assembly = new KernelAssembly();
            final FunctionInstantiator instantiator = scope.getFunctionInstantiator();
            final SqlExecutionContext context = scope.getExecutionContext();
            final OutputSchema schema = plan.getChild().getOutput();
            final ObjList<MemoizerFunction> saved = computesArguments && (isOverLazyChain || BatchAggregateCompiler.readsRowByRow(plan)) ? new ObjList<>() : null;
            assembly.useRowIds = useRowIds;
            try {
                assembly.kernels = new AggregateKernelSet(configuration, plan, input, instantiator, context, computesArguments, useRowIds, saved);
                // the keys follow the values in the map, as legacy lays its map out
                if (partition != null && partition.usesSlots) {
                    // The map record exposes the slot id followed by the keys. Its implementation is still
                    // selected from the equivalent serial aggregate's value size, see GroupStore.createMap.
                    assembly.valueTypes.add(ColumnType.LONG);
                } else {
                    assembly.kernels.layOutValues(assembly.valueTypes);
                }
                // a computed key reads its value through the batch kernels of its expression, as the keys of legacy's functions do
                AggregateFactoryGenerator.layOutKeys(plan, schema, input, instantiator, context, assembly.keyFunctions, assembly.columns, assembly.keyTypes,
                        assembly.valueTypes, assembly.keyColumns, new IntList(plan.getGroupingExpressions().size()), null,
                        expression -> recordFunction(expression, schema, input, instantiator, context, saved, partition));
                return assembly;
            } catch (Throwable th) {
                assembly.free(th);
                throw th;
            }
        }

        /**
         * Frees the kernels and the functions after a failure, before a state took the kernels.
         */
        void free(Throwable th) {
            Misc.free(kernels, th);
            freeColumns(th);
        }

        /**
         * Frees the functions after a failure, before an operator took them.
         */
        void freeColumns(Throwable th) {
            Misc.freeObjList(columns, th);
            Misc.freeObjList(keyFunctions, th);
        }

        /**
         * The state of the aggregation over rows of {@code input}, which takes the kernels; {@code nulledColumns}: the
         * columns each grouping set rolls up, or null.
         */
        AggregateState newState(CairoConfiguration configuration, ExecutionScope scope, RecordMetadata input, @Nullable ObjList<IntList> nulledColumns) {
            return newState(configuration, scope, input, nulledColumns, false);
        }

        AggregateState newState(CairoConfiguration configuration, ExecutionScope scope, RecordMetadata input, @Nullable ObjList<IntList> nulledColumns,
                                boolean isOrdered) {
            final BytecodeAssembler asm = scope.getAssembler();
            final GroupStore groups = nulledColumns != null
                    ? new GroupStore.GroupingSetGroups(configuration, asm, input, keyColumns, keyTypes, valueTypes, keyFunctions, nulledColumns, kernels)
                    : GroupStore.ofKernels(configuration, asm, input, keyColumns, keyTypes, valueTypes, keyFunctions, kernels, isOrdered);
            return new AggregateState(groups, kernels, keyFunctions, useRowIds);
        }
    }

    /**
     * The functions of one build of an aggregate of an {@link AggregatePlan} over rows of an input, and the layout of
     * its map, as legacy lays them out: the aggregates, the computed keys and the output functions, of which the
     * aggregate's operator takes the output functions and the computed keys, and the state borrows the aggregates.
     * The arguments that wait for WAL progress are memoized into {@code saved}, which the state repeats the call a
     * wait interrupts with.
     */
    static final class Assembly {
        final ObjList<Function> columns;
        final ObjList<GroupByFunction> functions;
        final ObjList<Function> keyFunctions = new ObjList<>();
        final ListColumnFilter keyColumns = new ListColumnFilter();
        final ArrayColumnTypes keyTypes = new ArrayColumnTypes();
        final @Nullable ObjList<MemoizerFunction> saved;
        final ArrayColumnTypes valueTypes = new ArrayColumnTypes();

        private @Nullable ObjList<GroupingFunction> groupingFunctions;

        private Assembly(AggregatePlan plan, boolean isSaving) {
            this.functions = new ObjList<>(plan.getAggregates().size());
            this.columns = new ObjList<>(plan.getOutput().getColumnCount());
            this.saved = isSaving ? new ObjList<>() : null;
        }

        /**
         * Builds the functions of {@code plan} over rows of {@code input}, which the caller frees with {@link #free}
         * unless an operator took them. {@code computesArguments}: the aggregate computes the arguments of its rows,
         * which a merge of partial states does not. {@code isOverLazyChain}: the aggregate reads the rows through a
         * lazy chain, whose values can wait in any call that reads them.
         */
        static Assembly of(AggregatePlan plan, RecordMetadata input, boolean computesArguments, boolean isOverLazyChain, @Nullable PartitionAggregateDescriptor partition, ExecutionScope scope)
                throws SqlException {
            final ObjList<FunctionExpression> calls = plan.getAggregates();
            final int keyCount = plan.getGroupingExpressions().size();
            final Assembly assembly = new Assembly(plan, computesArguments && (isOverLazyChain || BatchAggregatePlanner.waitsForWal(plan)));
            final FunctionInstantiator instantiator = scope.getFunctionInstantiator();
            final SqlExecutionContext context = scope.getExecutionContext();
            final OutputSchema schema = plan.getChild().getOutput();
            final ObjList<MemoizerFunction> saved = assembly.saved;
            observeLegacyCalls(scope, calls.size());
            try {
                AggregateFactoryGenerator.assemble(plan, schema, input, instantiator, context, assembly.functions, assembly.keyFunctions,
                        assembly.columns, assembly.keyTypes, assembly.valueTypes, assembly.keyColumns, new IntList(keyCount), saved,
                        expression -> recordFunction(expression, schema, input, instantiator, context, saved, partition));
                if (saved != null) {
                    AggregateFunctions.requireRestartable(calls, assembly.functions, isOverLazyChain);
                }
                if (plan.hasGroupingSets()) {
                    assembly.groupingFunctions = AggregateFunctions.GroupingSets.prepare(plan, assembly.functions);
                }
                return assembly;
            } catch (Throwable th) {
                assembly.free(th);
                throw th;
            }
        }

        /**
         * Frees the functions after a failure, before an operator took them.
         */
        void free(Throwable th) {
            Misc.freeObjList(columns, th);
            Misc.freeObjList(keyFunctions, th);
        }

        /**
         * The state of the aggregation over rows of {@code input}, which borrows the functions; {@code nulledColumns}:
         * the columns each grouping set rolls up, or null. {@code useScanOrder}: see {@link AggregateState}.
         */
        AggregateState newState(CairoConfiguration configuration, ExecutionScope scope, RecordMetadata input, @Nullable ObjList<IntList> nulledColumns,
                                boolean useScanOrder) {
            return newState(configuration, scope, input, nulledColumns, useScanOrder, false);
        }

        AggregateState newState(CairoConfiguration configuration, ExecutionScope scope, RecordMetadata input, @Nullable ObjList<IntList> nulledColumns,
                                boolean useScanOrder, boolean isOrdered) {
            final BytecodeAssembler asm = scope.getAssembler();
            final GroupStore groups = nulledColumns != null
                    ? new AggregateFunctions.GroupingSets(configuration, asm, input, keyColumns, keyTypes, valueTypes, keyFunctions, nulledColumns, groupingFunctions)
                    : GroupStore.of(configuration, asm, input, keyColumns, keyTypes, valueTypes, keyFunctions, isOrdered);
            return new AggregateState(configuration, asm, groups, functions, keyFunctions, useScanOrder, saved);
        }
    }
}
