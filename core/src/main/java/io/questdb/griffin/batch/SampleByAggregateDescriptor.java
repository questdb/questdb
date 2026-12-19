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
import io.questdb.griffin.SqlException;
import io.questdb.griffin.codegen.AggregateFactoryGenerator;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.memoization.MemoizerFunction;
import io.questdb.griffin.engine.groupby.GroupByUtils;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.std.BitSet;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The description of the {@link BatchAggregate} of a SAMPLE BY, by bucket and keys, over rows of {@code base} with
 * their buckets, which a {@link SampleByBucketDescriptor} appends: the plan, and what the build of the plan's first
 * execution found out as the plan was described, the output metadata, which aggregates the fill interpolates through
 * more than their results, and the overloads the build selects. Its groups come out in the order of their first rows,
 * so buckets ascend and the keys of a bucket follow their first rows in it, which is legacy's order. The aggregate
 * merges the buckets of the partial states the execution holds under {@code partials}, or aggregates its input, and
 * restarts its aggregates at every bucket. It runs on kernels when every call has one, see {@link #isRouted}, and
 * through legacy's functions otherwise. A linear fill interpolates between the values of the groups, which the
 * aggregate appends to the interpolation the execution holds under {@link #getInterpolation()}.
 */
final class SampleByAggregateDescriptor extends OperatorDescriptor<BatchAggregate> {
    private final RecordMetadata base;
    private final GenericRecordMetadata bucketed;
    private final CairoConfiguration configuration;
    private final Handle<BatchInterpolation> interpolation = new Handle<>("sample by interpolation");
    // the aggregation runs on kernels, see isRouted
    private final boolean isRouted;
    // the fill reads each row's bucket, which the output may leave out
    private final boolean isTimestampHidden;
    private final @Nullable Handle<ObjList<BatchPartialAggregate>> partials;
    private final boolean streamsPartialStates;
    private final SampleByPlan plan;
    private final int timestampIndex;
    private final int timestampType;
    private @Nullable String unsupportedInterpolationFunction;
    private boolean hasInterpolation;
    private RecordMetadata metadata;
    private BitSet multiValueAggregates;
    private IntList symbolColumnIndexes;

    /**
     * {@code partials}: the partial states of the drivers of the input, whose buckets the aggregate merges, or null.
     */
    SampleByAggregateDescriptor(CairoConfiguration configuration, SampleByPlan plan, RecordMetadata base,
                                @Nullable Handle<ObjList<BatchPartialAggregate>> partials) {
        super(BatchTraits.BLOCKING);
        this.configuration = configuration;
        this.plan = plan;
        this.base = base;
        this.partials = partials;
        this.streamsPartialStates = partials != null && BatchAggregatePlanner.streamsSampleStates(plan);
        this.isRouted = BatchAggregateCompiler.isRouted(plan.getAggregates());
        this.timestampIndex = timestampIndex(plan, base);
        this.timestampType = base.getColumnType(timestampIndex);
        this.bucketed = bucketed(base, timestampType);
        boolean hasTimestampKey = false;
        for (int i = 0, n = plan.getGroupingExpressions().size(); i < n; i++) {
            hasTimestampKey |= keyIndex(plan, i) == timestampIndex;
        }
        // reading first and last values through the index of one key fills nothing
        this.isTimestampHidden = !plan.isFillNone() && !hasTimestampKey;
    }

    /**
     * The rows of {@code base} with the bucket of each, which follows their columns.
     */
    static GenericRecordMetadata bucketed(RecordMetadata base, int timestampType) {
        final GenericRecordMetadata bucketed = GenericRecordMetadata.copyOfNew(base);
        String bucketName = "bucket";
        for (int i = 1; base.getColumnIndexQuiet(bucketName) >= 0; i++) {
            bucketName = "bucket" + i;
        }
        bucketed.add(new TableColumnMetadata(bucketName, timestampType));
        return bucketed;
    }

    /**
     * The partial state of a driver of a SAMPLE BY of {@code plan} over rows of {@code base}, whose buckets a
     * {@link SampleByBucketDescriptor} appends, which the caller owns: it passes the rows of its new groups on, for the
     * merge to keep the buckets in the order of their first rows.
     */
    static BatchPartialAggregate newPartial(CairoConfiguration configuration, SampleByPlan plan, RecordMetadata base, ExecutionScope scope)
            throws SqlException {
        final int timestampType = base.getColumnType(timestampIndex(plan, base));
        final GenericRecordMetadata bucketed = bucketed(base, timestampType);
        if (BatchAggregateCompiler.isRouted(plan.getAggregates())) {
            // the partial states compare the tokens of their rows by the rows' places in the scan, and keep their groups in
            // ordered maps, as the merge does, whose groups take their values from them
            final KernelAssembly assembly = KernelAssembly.of(configuration, plan, base, timestampType, true,
                    BatchAggregateCompiler.comparesRowOrder(plan.getAggregates()), scope);
            AggregateState state = null;
            try {
                state = assembly.newState(configuration, scope, bucketed, false);
                return new BatchPartialAggregate(state, assembly.records, bucketed.getColumnCount(), configuration, assembly.keyTypes, assembly.valueTypes,
                        true, false, false, BatchAggregatePlanner.streamsSampleStates(plan));
            } catch (Throwable th) {
                assembly.free(state, th);
                throw th;
            }
        }
        final Assembly assembly = Assembly.of(plan, base, timestampType, true, scope);
        AggregateState state = null;
        try {
            state = assembly.newState(configuration, scope, bucketed, LogicalPlans.hasTableOrderAggregate(plan.getAggregates()));
            return new BatchPartialAggregate(state, assembly.records, bucketed.getColumnCount(), configuration, assembly.keyTypes, assembly.valueTypes,
                    true, false, false);
        } catch (Throwable th) {
            Misc.free(state, th);
            Misc.freeObjList(assembly.records, th);
            throw th;
        }
    }

    /**
     * The column of {@code base} that holds the timestamp the SAMPLE BY buckets.
     */
    static int timestampIndex(SampleByPlan plan, RecordMetadata base) {
        return plan.isTimestampRequired() ? base.getTimestampIndex() : plan.getChild().getOutput().getColumnIndexById(plan.getTimestampColumnId());
    }

    /**
     * The interpolation the aggregate fills for a linear fill, under which the execution holds it, or null when the
     * aggregate keeps none: it has no linear fill, or every aggregate interpolates its result. Known once described.
     */
    @Nullable Handle<BatchInterpolation> getInterpolation() {
        return hasInterpolation ? interpolation : null;
    }

    /**
     * The output keys, including the hidden timestamp a fill reads; known once described.
     */
    int getKeyCount() {
        return plan.getGroupingExpressions().size() + (isTimestampHidden ? 1 : 0);
    }

    RecordMetadata getMetadata() {
        return metadata;
    }

    /**
     * The aggregates that a linear fill interpolates through more than their results, as legacy's functions that hold
     * more than one value; known once described.
     */
    BitSet getMultiValueAggregates() {
        return multiValueAggregates;
    }

    boolean isTimestampHidden() {
        return isTimestampHidden;
    }

    /**
     * The build that describes the plan records its output metadata and what later builds and the fill over it read.
     */
    @Override
    BatchAggregate build(ExecutionScope scope, int driver) throws SqlException {
        return isRouted ? buildKernels(scope) : buildFunctions(scope);
    }

    /**
     * The input column of key {@code key} of {@code plan}: the binder admits column keys only.
     */
    private static int keyIndex(SampleByPlan plan, int key) {
        return plan.getChild().getOutput().getColumnIndexById(((ColumnExpression) plan.getGroupingExpressions().getQuick(key)).getColumnId());
    }

    /**
     * The aggregate that evaluates its calls through legacy's functions.
     */
    private BatchAggregate buildFunctions(ExecutionScope scope) throws SqlException {
        Assembly assembly = null;
        AggregateState state = null;
        BatchInterpolation values = null;
        AggregateInput rows = null;
        GroupFinalizer finalizer = null;
        try {
            assembly = Assembly.of(plan, base, timestampType, false, scope);
            readBuckets(assembly.records, assembly.valueTypes.getColumnCount() + assembly.keyTypes.getColumnCount());
            if (!isDescribed()) {
                layOutMetadata(assembly);
            }
            state = assembly.newState(configuration, scope, bucketed, false);
            if (hasInterpolation) {
                // the fill opens and frees the interpolation's memory, which holds none before it opens
                values = assembly.newInterpolation(getKeyCount());
                scope.put(interpolation, values);
            }
            rows = newInput();
            finalizer = newFinalizer(scope);
            return new BatchAggregate(metadata, assembly.records, symbolColumnIndexes, state, rows, finalizer,
                    assembly.saved != null && BatchAggregatePlanner.waitsAtOpen(plan), values);
        } catch (Throwable th) {
            Misc.free(finalizer, th);
            Misc.free(rows, th);
            Misc.free(values, th);
            Misc.free(state, th);
            if (assembly != null) {
                Misc.freeObjList(assembly.records, th);
            }
            throw th;
        }
    }

    /**
     * The aggregate that evaluates its calls through their kernels; a merge of partial states computes no argument.
     */
    private BatchAggregate buildKernels(ExecutionScope scope) throws SqlException {
        KernelAssembly assembly = null;
        AggregateState state = null;
        BatchInterpolation values = null;
        AggregateInput rows = null;
        GroupFinalizer finalizer = null;
        try {
            assembly = KernelAssembly.of(configuration, plan, base, timestampType, partials == null, false, scope);
            readBuckets(assembly.records, assembly.valueTypes.getColumnCount() + assembly.keyTypes.getColumnCount());
            if (!isDescribed()) {
                layOutMetadata(null);
            }
            state = assembly.newState(configuration, scope, bucketed, partials == null || streamsPartialStates);
            if (hasInterpolation) {
                // the fill opens and frees the interpolation's memory, which holds none before it opens
                values = new BatchInterpolation.OfKernels(getKeyCount(), assembly.kernels, multiValueAggregates, unsupportedInterpolationFunction);
                scope.put(interpolation, values);
            }
            rows = newInput();
            finalizer = newFinalizer(scope);
            return new BatchAggregate(metadata, assembly.records, symbolColumnIndexes, state, rows, finalizer,
                    state.hasSavedArguments() && BatchAggregatePlanner.waitsAtOpen(plan), values);
        } catch (Throwable th) {
            Misc.free(finalizer, th);
            Misc.free(rows, th);
            Misc.free(values, th);
            if (assembly != null) {
                assembly.free(state, th);
            }
            throw th;
        }
    }

    /**
     * The input column that the first argument of {@code call} reads as it is, or -1 for a call over a computed value.
     */
    private int argumentColumn(FunctionExpression call) {
        return call.getArgumentCount() > 0 && call.argumentAt(0) instanceof ColumnExpression column && !column.isCast()
                ? plan.getChild().getOutput().getColumnIndexById(column.getColumnId()) : -1;
    }

    /**
     * Lays out the output metadata of the keys and of the aggregates, which {@code assembly} evaluates, or kernels when
     * null: a SYMBOL result of a kernel keeps the keys of its argument, which the input column's dictionary resolves,
     * or the computed argument's dictionary.
     */
    private void layOutMetadata(@Nullable Assembly assembly) {
        final ObjList<BoundExpression> keys = plan.getGroupingExpressions();
        final ObjList<FunctionExpression> calls = plan.getAggregates();
        final OutputSchema output = plan.getOutput();
        final int keyCount = keys.size();
        final GenericRecordMetadata laidOut = new GenericRecordMetadata();
        final IntList symbolColumns = new IntList(output.getColumnCount());
        for (int i = 0; i < keyCount; i++) {
            final int index = keyIndex(plan, i);
            final int type = base.getColumnType(index);
            if (index == timestampIndex) {
                laidOut.setTimestampIndex(i);
            }
            laidOut.add(new TableColumnMetadata(Chars.toString(output.getColumnName(i)), type, base.getColumnIndexType(index),
                    base.getIndexValueBlockCapacity(index), base.isSymbolTableStatic(index), base.getMetadata(index)));
            symbolColumns.add(ColumnType.isSymbol(type) ? index : -1);
        }
        if (isTimestampHidden) {
            laidOut.add(new TableColumnMetadata(BatchAggregatePlanner.hiddenName(output, base.getColumnName(timestampIndex)), timestampType));
            laidOut.setTimestampIndex(keyCount);
            symbolColumns.add(-1);
        }
        final BitSet multiValue = new BitSet();
        boolean hasMultiValue = false;
        for (int i = 0, n = calls.size(); i < n; i++) {
            final String name = Chars.toString(output.getColumnName(keyCount + i));
            final boolean isMultiValue;
            if (assembly != null) {
                isMultiValue = assembly.addColumnMetadata(laidOut, name, i);
                symbolColumns.add(-1);
            } else {
                final FunctionExpression call = calls.getQuick(i);
                final int type = call.getDataType();
                final int symbolColumn = ColumnType.isSymbol(type) ? argumentColumn(call) : -1;
                laidOut.add(new TableColumnMetadata(name, type, IndexType.NONE, 0, symbolColumn >= 0 && base.isSymbolTableStatic(symbolColumn), null));
                symbolColumns.add(symbolColumn);
                isMultiValue = BatchAggregateCompiler.interpolation(call) != BatchAggregateCompiler.Interpolation.RESULT;
                if (unsupportedInterpolationFunction == null) {
                    unsupportedInterpolationFunction = call.getUnsupportedInterpolationFunction();
                }
            }
            if (isMultiValue) {
                multiValue.set(i);
                hasMultiValue = true;
            }
        }
        metadata = laidOut;
        symbolColumnIndexes = symbolColumns;
        multiValueAggregates = multiValue;
        hasInterpolation = plan.isLinearFill() && hasMultiValue;
    }

    /**
     * What gives the groups their values once the input is consumed: the merge of the partial states, or nothing.
     */
    private GroupFinalizer newFinalizer(ExecutionScope scope) {
        return partials != null && !streamsPartialStates ? new GroupFinalizer.Partials(scope.get(partials)) : GroupFinalizer.NONE;
    }

    /**
     * How the aggregate reads its input: the first rows of the groups of the partial states, or its rows bucket by
     * bucket.
     */
    private AggregateInput newInput() {
        return partials != null && !streamsPartialStates ? new AggregateInput.MergeKeys()
                : new AggregateInput.Bucketed(base.getColumnCount(), streamsPartialStates);
    }

    /**
     * Makes the output functions of the timestamp key, and of the hidden timestamp a fill reads, read the bucket, at map
     * slot {@code bucketSlot}, in {@code records}.
     */
    private void readBuckets(ObjList<Function> records, int bucketSlot) {
        for (int i = 0, n = plan.getGroupingExpressions().size(); i < n; i++) {
            if (keyIndex(plan, i) == timestampIndex) {
                records.setQuick(i, GroupByUtils.createColumnFunction(null, bucketSlot, timestampType, -1));
            }
        }
        if (isTimestampHidden) {
            records.insert(plan.getGroupingExpressions().size(), 1, GroupByUtils.createColumnFunction(null, bucketSlot, timestampType, -1));
        }
    }

    /**
     * The functions of one build of an aggregate of a SAMPLE BY over rows of an input, and the layout of its map by
     * keys and bucket, as legacy lays them out: the aggregates and the output functions, which the aggregate's operator
     * takes, and of which the state borrows the aggregates. A serial aggregate memoizes the arguments that wait for WAL
     * progress into {@code saved}, which the state repeats the call a wait interrupts with, as the bucketed loop
     * resumes it.
     */
    static final class Assembly {
        private final ObjList<GroupByFunction> functions;
        final ListColumnFilter keyColumns = new ListColumnFilter();
        final ArrayColumnTypes keyTypes = new ArrayColumnTypes();
        final ObjList<Function> records;
        final @Nullable ObjList<MemoizerFunction> saved;
        final ArrayColumnTypes valueTypes = new ArrayColumnTypes();

        private Assembly(SampleByPlan plan, boolean isSaving) {
            this.functions = new ObjList<>(plan.getAggregates().size());
            this.records = new ObjList<>(plan.getOutput().getColumnCount());
            this.saved = isSaving ? new ObjList<>() : null;
        }

        /**
         * Builds the functions of {@code plan} over rows of {@code base}, whose buckets of type {@code timestampType}
         * follow their columns, which the caller frees with the records unless an operator took them.
         * {@code isPartial}: the aggregate is the partial state of a driver, which runs no wait.
         */
        static Assembly of(SampleByPlan plan, RecordMetadata base, int timestampType, boolean isPartial, ExecutionScope scope) throws SqlException {
            final ObjList<FunctionExpression> calls = plan.getAggregates();
            final int keyCount = plan.getGroupingExpressions().size();
            final Assembly assembly = new Assembly(plan, !isPartial && BatchAggregatePlanner.waitsForWal(plan));
            final OutputSchema input = plan.getChild().getOutput();
            AggregateDescriptor.observeLegacyCalls(scope, calls.size());
            try {
                AggregateFactoryGenerator.instantiateAggregates(plan, input, base, scope.getFunctionInstantiator(), scope.getExecutionContext(),
                        assembly.functions, assembly.records, assembly.valueTypes, assembly.saved, null);
                if (assembly.saved != null) {
                    AggregateFunctions.requireRestartable(calls, assembly.functions, false);
                }
                AggregateFactoryGenerator.layOutColumnKeys(plan, input, base, assembly.records, assembly.keyTypes, assembly.valueTypes,
                        assembly.keyColumns, new IntList(keyCount));
                assembly.keyColumns.add(base.getColumnCount() + 1);
                assembly.keyTypes.add(timestampType);
                return assembly;
            } catch (Throwable th) {
                Misc.freeObjList(assembly.records, th);
                throw th;
            }
        }

        /** Adds the function's result column and returns whether a linear fill interpolates its state. */
        boolean addColumnMetadata(GenericRecordMetadata metadata, String name, int index) {
            final GroupByFunction function = functions.getQuick(index);
            metadata.add(new TableColumnMetadata(name, function.getType(), IndexType.NONE, 0,
                    function instanceof SymbolFunction symbol && symbol.isSymbolTableStatic(), function.getMetadata()));
            return !function.isScalar();
        }

        BatchInterpolation newInterpolation(int firstColumn) {
            return new BatchInterpolation.OfFunctions(firstColumn, functions, valueTypes);
        }

        /**
         * The state of the aggregation over rows of {@code bucketed}, which borrows the functions: its groups come out
         * in the order of their first rows. {@code useScanOrder}: see {@link AggregateState}.
         */
        AggregateState newState(CairoConfiguration configuration, ExecutionScope scope, RecordMetadata bucketed, boolean useScanOrder) {
            final BytecodeAssembler asm = scope.getAssembler();
            final ObjList<Function> keyFunctions = new ObjList<>();
            return new AggregateState(configuration, asm, GroupStore.of(configuration, asm, bucketed, keyColumns, keyTypes, valueTypes, keyFunctions, true),
                    functions, keyFunctions, useScanOrder, saved);
        }
    }

    /**
     * The kernels of one build of an aggregate of a SAMPLE BY over rows of an input, see {@link AggregateKernelSet},
     * and the layout of its map by keys and bucket, whose values hold the kernels' states of the groups, the keys after
     * them, as legacy lays its map out: the output function of each key, which the aggregate's operator takes, while
     * the state takes the kernels. An aggregation whose arguments a batch cannot compute ahead, see
     * {@link BatchAggregateCompiler#readsRowByRow}, computes them for one row at a time, see {@link AggregateRowUpdate}.
     */
    static final class KernelAssembly {
        final ListColumnFilter keyColumns = new ListColumnFilter();
        final ArrayColumnTypes keyTypes = new ArrayColumnTypes();
        final ObjList<Function> records;
        final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
        private final boolean useRowIds;
        private AggregateKernelSet kernels;

        private KernelAssembly(SampleByPlan plan, boolean useRowIds) {
            this.records = new ObjList<>(plan.getOutput().getColumnCount());
            this.useRowIds = useRowIds;
        }

        /**
         * Builds the kernels and the keys of {@code plan} over rows of {@code base}, whose buckets of type
         * {@code timestampType} follow their columns, which the caller frees with {@link #free} unless a state and an
         * operator took them. {@code computesArguments}: the aggregate computes the arguments of its rows, which a
         * merge of partial states does not; {@code useRowIds}: see {@link AggregateKernelSet}.
         */
        static KernelAssembly of(CairoConfiguration configuration, SampleByPlan plan, RecordMetadata base, int timestampType, boolean computesArguments,
                                 boolean useRowIds, ExecutionScope scope) throws SqlException {
            final KernelAssembly assembly = new KernelAssembly(plan, useRowIds);
            final ObjList<MemoizerFunction> saved = computesArguments && BatchAggregateCompiler.readsRowByRow(plan) ? new ObjList<>() : null;
            try {
                assembly.kernels = new AggregateKernelSet(configuration, plan, base, scope.getFunctionInstantiator(), scope.getExecutionContext(),
                        computesArguments, useRowIds, saved);
                // the keys follow the values in the map, as legacy lays its map out
                assembly.kernels.layOutValues(assembly.valueTypes);
                assembly.records.setPos(plan.getOutput().getColumnCount());
                AggregateFactoryGenerator.layOutColumnKeys(plan, plan.getChild().getOutput(), base, assembly.records, assembly.keyTypes,
                        assembly.valueTypes, assembly.keyColumns, new IntList(plan.getGroupingExpressions().size()));
                assembly.keyColumns.add(base.getColumnCount() + 1);
                assembly.keyTypes.add(timestampType);
                return assembly;
            } catch (Throwable th) {
                assembly.free(null, th);
                throw th;
            }
        }

        /**
         * Frees what the build holds after a failure: {@code state}, which took the kernels, or the kernels, and the
         * output functions, which no operator took.
         */
        void free(@Nullable AggregateState state, Throwable th) {
            if (state != null) {
                Misc.free(state, th);
            } else {
                Misc.free(kernels, th);
            }
            Misc.freeObjList(records, th);
        }

        /**
         * The state takes the kernels and emits groups in first-row order. The last key is the bucket
         * timestamp. With no other keys, a streaming aggregate only needs its current bucket.
         */
        AggregateState newState(CairoConfiguration configuration, ExecutionScope scope, RecordMetadata bucketed, boolean streamsBuckets) {
            final ObjList<Function> keyFunctions = new ObjList<>();
            final GroupStore groups = streamsBuckets && keyTypes.getColumnCount() == 1
                    ? new GroupStore.KernelBucketGroups(valueTypes, kernels, bucketed.getColumnCount() - 1)
                    : GroupStore.ofKernels(configuration, scope.getAssembler(), bucketed, keyColumns, keyTypes, valueTypes, keyFunctions, kernels, true);
            return new AggregateState(groups, kernels, keyFunctions, useRowIds);
        }
    }
}
