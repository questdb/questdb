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
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.codegen.AggregateFactoryGenerator;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.groupby.GroupingFunction;
import io.questdb.griffin.engine.functions.memoization.MemoizerFunction;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.std.BitSet;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * What one build of an aggregate, or of the partial state of a driver, makes of its {@link GroupingPlan} over rows of an
 * input: the calls, as their kernels or as legacy's functions, see {@link BatchAggregateCompiler#isRouted}, the keys,
 * the output function of each column, and the layout of the map of the groups, the states of the calls and then the keys,
 * as legacy lays them out. A SAMPLE BY groups by the bucket of each row too, which follows the columns of its input and
 * is the last key. The build makes the state of the aggregation from it, see {@link #newState}, and hands the output and
 * the key functions to the operator, or frees all of it on a failure, see {@link #free}.
 */
abstract class AggregateAssembly {
    final ObjList<Function> columns;
    final ArrayColumnTypes keyTypes = new ArrayColumnTypes();
    final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
    final CairoConfiguration configuration;
    final ListColumnFilter keyColumns = new ListColumnFilter();
    final ObjList<Function> keyFunctions = new ObjList<>();
    // the memoized keys and arguments of an aggregation that computes them for one row at a time, or null
    final @Nullable ObjList<MemoizerFunction> saved;
    private @Nullable AggregateState state;

    private AggregateAssembly(CairoConfiguration configuration, GroupingPlan plan, boolean isSaving) {
        this.configuration = configuration;
        this.columns = new ObjList<>(plan.getOutput().getColumnCount());
        this.saved = isSaving ? new ObjList<>() : null;
    }

    /**
     * Builds the calls and the keys of {@code plan} over rows of {@code input}, which the caller frees with
     * {@link #free} unless an operator took them. {@code computesArguments}: the aggregate computes the arguments of its
     * rows, which a merge of partial states does not. {@code isScanOrdered}: the aggregate is the partial state of a
     * driver, whose rows an order-sensitive call compares by the row ids they carry, their places in the scan, rather
     * than by their places in the input. {@code isOverLazyChain}: the aggregate reads the rows through a lazy chain,
     * whose values can wait in any call that reads them.
     */
    static AggregateAssembly of(CairoConfiguration configuration, GroupingPlan plan, RecordMetadata input, boolean computesArguments,
                                boolean isScanOrdered, boolean isOverLazyChain, @Nullable PartitionAggregateDescriptor partition, ExecutionScope scope)
            throws SqlException {
        final AggregateAssembly assembly = BatchAggregateCompiler.isRouted(plan.getAggregates())
                ? new Kernels(configuration, plan, computesArguments, isScanOrdered, isOverLazyChain)
                : new Functions(configuration, plan, computesArguments, isScanOrdered, isOverLazyChain);
        try {
            assembly.build(plan, input, partition, scope);
            if (plan instanceof SampleByPlan sample) {
                assembly.keyColumns.add(input.getColumnCount() + 1);
                assembly.keyTypes.add(input.getColumnType(SampleByAggregateDescriptor.timestampIndex(sample, input)));
            }
            return assembly;
        } catch (Throwable th) {
            assembly.free(th);
            throw th;
        }
    }

    /**
     * Frees what the build made after a failure, before an operator took it.
     */
    final void free(Throwable th) {
        if (state != null) {
            Misc.free(state, th);
        } else {
            freeCalls(th);
        }
        Misc.freeObjList(columns, th);
        Misc.freeObjList(keyFunctions, th);
    }

    /**
     * Whether the calls compute the aggregates of {@code plan} as {@code metadata} declares them after its
     * {@code keyCount} keys.
     */
    abstract boolean isComputedAs(RecordMetadata metadata, GroupingPlan plan, int keyCount);

    /**
     * The state of a SAMPLE BY over rows of {@code bucketed}, whose groups come out in the order of their first rows.
     * {@code isStreaming}: the aggregate reads the rows bucket by bucket, so without other keys it keeps the state of the
     * current bucket alone.
     */
    final AggregateState newBucketState(ExecutionScope scope, RecordMetadata bucketed, boolean isStreaming) {
        return state = newState(isStreaming && keyTypes.getColumnCount() == 1 ? newBucketGroups(scope, bucketed) : newGroups(scope, bucketed, true), scope);
    }

    /**
     * The values a linear fill interpolates between, which start at output column {@code firstColumn}.
     * {@code multiValueAggregates}: the calls that interpolate through values other than their results;
     * {@code unsupportedFunction}: the first call that cannot interpolate, which the fill names as it fails, or null.
     */
    abstract BatchInterpolation newInterpolation(int firstColumn, BitSet multiValueAggregates, @Nullable String unsupportedFunction);

    /**
     * The state of the aggregation over rows of {@code input}, which the build frees with the assembly.
     * {@code nulledColumns}: the columns each grouping set rolls up, or null. {@code isOrdered}: the groups come out in
     * the order of their first rows.
     */
    final AggregateState newState(ExecutionScope scope, RecordMetadata input, @Nullable ObjList<IntList> nulledColumns, boolean isOrdered) {
        return state = newState(nulledColumns != null ? newGroupingSets(scope, input, nulledColumns) : newGroups(scope, input, isOrdered), scope);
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

    abstract void build(GroupingPlan plan, RecordMetadata input, @Nullable PartitionAggregateDescriptor partition, ExecutionScope scope) throws SqlException;

    /**
     * Frees what the calls hold that neither the output functions nor a state took.
     */
    abstract void freeCalls(Throwable th);

    /**
     * Lays out the keys of {@code plan} behind the states of its calls and builds the function of each. The batch kernels
     * of its expression compute a key, see {@link BatchExpression#recordFunction}. {@code memoized}: the memoizers that
     * the computed keys join, or null.
     */
    final void layOutKeys(GroupingPlan plan, RecordMetadata input, @Nullable PartitionAggregateDescriptor partition, ExecutionScope scope,
                          @Nullable ObjList<MemoizerFunction> memoized) throws SqlException {
        final OutputSchema schema = plan.getChild().getOutput();
        final FunctionInstantiator instantiator = scope.getFunctionInstantiator();
        final SqlExecutionContext context = scope.getExecutionContext();
        AggregateFactoryGenerator.layOutKeys(plan, schema, input, instantiator, context, keyFunctions, columns, keyTypes, valueTypes, keyColumns,
                new IntList(plan.getGroupingExpressions().size()), memoized,
                expression -> recordFunction(expression, schema, input, instantiator, context, saved, partition));
    }

    /**
     * The group of the current bucket of a SAMPLE BY without other keys, which reads its rows bucket by bucket.
     */
    abstract GroupStore newBucketGroups(ExecutionScope scope, RecordMetadata bucketed);

    abstract GroupStore newGroupingSets(ExecutionScope scope, RecordMetadata input, ObjList<IntList> nulledColumns);

    abstract GroupStore newGroups(ExecutionScope scope, RecordMetadata input, boolean isOrdered);

    abstract AggregateState newState(GroupStore groups, ExecutionScope scope);

    /**
     * The calls as legacy's functions, which are the output functions of their columns too, and which the state borrows.
     * The arguments that wait for WAL progress are memoized, for the state to repeat the call a wait interrupts with.
     */
    private static final class Functions extends AggregateAssembly {
        private final ObjList<GroupByFunction> functions;
        private final boolean isOverLazyChain;
        private final boolean isScanOrdered;
        private @Nullable ObjList<GroupingFunction> groupingFunctions;

        private Functions(CairoConfiguration configuration, GroupingPlan plan, boolean computesArguments, boolean isScanOrdered, boolean isOverLazyChain) {
            super(configuration, plan, computesArguments && (isOverLazyChain || BatchAggregatePlanner.waitsForWal(plan)));
            this.functions = new ObjList<>(plan.getAggregates().size());
            this.isScanOrdered = isScanOrdered && LogicalPlans.hasTableOrderAggregate(plan.getAggregates());
            this.isOverLazyChain = isOverLazyChain;
        }

        @Override
        void build(GroupingPlan plan, RecordMetadata input, @Nullable PartitionAggregateDescriptor partition, ExecutionScope scope) throws SqlException {
            final ObjList<FunctionExpression> calls = plan.getAggregates();
            final OutputSchema schema = plan.getChild().getOutput();
            final FunctionInstantiator instantiator = scope.getFunctionInstantiator();
            final SqlExecutionContext context = scope.getExecutionContext();
            AggregateDescriptor.observeLegacyCalls(scope, calls.size());
            // a SAMPLE BY computes the arguments of a call row by row
            AggregateFactoryGenerator.instantiateAggregates(plan, schema, input, instantiator, context, functions, columns, valueTypes, saved,
                    plan instanceof SampleByPlan ? null : expression -> recordFunction(expression, schema, input, instantiator, context, saved, partition));
            layOutKeys(plan, input, partition, scope, saved);
            if (saved != null) {
                AggregateFunctions.requireRestartable(calls, functions, isOverLazyChain);
            }
            if (plan instanceof AggregatePlan aggregate && aggregate.hasGroupingSets()) {
                groupingFunctions = AggregateFunctions.GroupingSets.prepare(aggregate, functions);
            }
        }

        @Override
        void freeCalls(Throwable th) {
            // the output functions hold them
        }

        @Override
        boolean isComputedAs(RecordMetadata metadata, GroupingPlan plan, int keyCount) {
            final ObjList<FunctionExpression> calls = plan.getAggregates();
            for (int i = 0, n = functions.size(); i < n; i++) {
                final GroupByFunction function = functions.getQuick(i);
                // a function keeps a scalar state where the plan says it does, see BoundExpression#SCALAR_STATE
                if (!PlanMetadata.isComputedAs(metadata, keyCount + i, function)
                        || function.isScalar() != ((calls.getQuick(i).getFunctionFlags() & BoundExpression.SCALAR_STATE) != 0)) {
                    return false;
                }
            }
            return functions.size() == calls.size();
        }

        @Override
        GroupStore newBucketGroups(ExecutionScope scope, RecordMetadata bucketed) {
            return newGroups(scope, bucketed, true);
        }

        @Override
        GroupStore newGroupingSets(ExecutionScope scope, RecordMetadata input, ObjList<IntList> nulledColumns) {
            return new AggregateFunctions.GroupingSets(configuration, scope.getAssembler(), input, keyColumns, keyTypes, valueTypes, keyFunctions,
                    nulledColumns, groupingFunctions);
        }

        @Override
        GroupStore newGroups(ExecutionScope scope, RecordMetadata input, boolean isOrdered) {
            return GroupStore.of(configuration, scope.getAssembler(), input, keyColumns, keyTypes, valueTypes, keyFunctions, isOrdered);
        }

        @Override
        BatchInterpolation newInterpolation(int firstColumn, BitSet multiValueAggregates, @Nullable String unsupportedFunction) {
            return new BatchInterpolation.OfFunctions(firstColumn, functions, valueTypes);
        }

        @Override
        AggregateState newState(GroupStore groups, ExecutionScope scope) {
            return new AggregateState(configuration, scope.getAssembler(), groups, functions, keyFunctions, isScanOrdered, saved);
        }
    }

    /**
     * The calls as their kernels, see {@link AggregateKernelSet}, which the state takes. An aggregate over a lazy chain,
     * and one whose keys or arguments a batch cannot compute ahead, see {@link BatchAggregateCompiler#readsRowByRow},
     * computes its keys and arguments for one row at a time, memoized, see {@link AggregateRowUpdate}.
     */
    private static final class Kernels extends AggregateAssembly {
        private final boolean computesArguments;
        private final boolean isScanOrdered;
        private AggregateKernelSet kernels;

        private Kernels(CairoConfiguration configuration, GroupingPlan plan, boolean computesArguments, boolean isScanOrdered, boolean isOverLazyChain) {
            super(configuration, plan, computesArguments && (isOverLazyChain || BatchAggregateCompiler.readsRowByRow(plan)));
            this.computesArguments = computesArguments;
            this.isScanOrdered = isScanOrdered && BatchAggregateCompiler.comparesRowOrder(plan.getAggregates());
        }

        @Override
        void build(GroupingPlan plan, RecordMetadata input, @Nullable PartitionAggregateDescriptor partition, ExecutionScope scope) throws SqlException {
            kernels = new AggregateKernelSet(configuration, plan, input, scope.getFunctionInstantiator(), scope.getExecutionContext(), computesArguments,
                    isScanOrdered, saved);
            if (partition != null && partition.usesSlots) {
                // The map record exposes the slot id followed by the keys. Its implementation is still
                // selected from the equivalent serial aggregate's value size, see GroupStore.createMap.
                valueTypes.add(ColumnType.LONG);
            } else {
                kernels.layOutValues(valueTypes);
            }
            layOutKeys(plan, input, partition, scope, null);
        }

        @Override
        void freeCalls(Throwable th) {
            Misc.free(kernels, th);
        }

        @Override
        boolean isComputedAs(RecordMetadata metadata, GroupingPlan plan, int keyCount) {
            // a kernel writes the type its call declares
            return true;
        }

        @Override
        GroupStore newBucketGroups(ExecutionScope scope, RecordMetadata bucketed) {
            return new GroupStore.KernelBucketGroups(valueTypes, kernels, bucketed.getColumnCount() - 1);
        }

        @Override
        GroupStore newGroupingSets(ExecutionScope scope, RecordMetadata input, ObjList<IntList> nulledColumns) {
            return new GroupStore.GroupingSetGroups(configuration, scope.getAssembler(), input, keyColumns, keyTypes, valueTypes, keyFunctions,
                    nulledColumns, kernels);
        }

        @Override
        GroupStore newGroups(ExecutionScope scope, RecordMetadata input, boolean isOrdered) {
            return GroupStore.ofKernels(configuration, scope.getAssembler(), input, keyColumns, keyTypes, valueTypes, keyFunctions, kernels, isOrdered);
        }

        @Override
        BatchInterpolation newInterpolation(int firstColumn, BitSet multiValueAggregates, @Nullable String unsupportedFunction) {
            return new BatchInterpolation.OfKernels(firstColumn, kernels, multiValueAggregates, unsupportedFunction);
        }

        @Override
        AggregateState newState(GroupStore groups, ExecutionScope scope) {
            return new AggregateState(groups, kernels, keyFunctions, isScanOrdered);
        }
    }
}
