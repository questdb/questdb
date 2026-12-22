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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.NullIncludingSymbolTable;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.WindowLowering;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.constants.SymbolConstant;
import io.questdb.griffin.engine.functions.window.LeadLagSymbolFunctionFactoryHelper;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByAllocatorFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

/**
 * The kernels of the calls of a window whose every call has one, see {@link BatchWindowCompiler#isRouted}, through
 * their life in each execution, with what they read: the partitions of each PARTITION BY the calls share, the
 * arguments a batch computes before the kernels run, row-dependent offset defaults and captured values, and for a streamed window the
 * state records of the partitions, which the kernels update batch by batch. A materialized window's
 * {@link WindowEvaluator} runs the kernels over the partitions of the rows it retains.
 */
final class WindowKernels extends WindowCalls {
    private static final int KEY_CACHE_ROWS = 64;
    // the arguments of a call that its kernel reads values of
    static final int ARGUMENTS = 2;
    // the arguments of the calls, ARGUMENTS slots per call, see #slot
    private final @Nullable AggregateArguments arguments;
    private final IntList argumentTypes;
    private final WindowKernel.Batch batch = new WindowKernel.Batch();
    // the PARTITION BY of each call
    private final IntList callSpecs;
    // A lone unpartitioned all-row capture reads the delivered input without constructing one-row slices.
    private final @Nullable WindowValueKernels.RunningValue singleWideCapture;
    private final ObjList<WindowRowValue> rowValues;
    // the input column whose value each argument slot reads, which a materialized window reads in place, or -1
    private final IntList directColumns;
    // Only the contributor of a group reads its arguments and owns its state.
    private final @Nullable WindowAccumulatorGroup[] groups;
    // the arena of the rings of the partitions and of the state records of a streamed window
    private final GroupByAllocator heap;
    // A materialized group of one-pass calls can stream its sorted rows together.
    private final boolean preparesRetainedInputs;
    private final boolean materializesVolatileKeysByRow;
    final @Nullable IntList copiedInputColumns;
    private final boolean readsWholeKeyWithValue;
    private final boolean readsWholeValuesBeforeKey;
    final int wholeInputKeyCall;
    final boolean mixedPairReadsKeyAfterValues;
    final int independentWholeCount;
    private final boolean streamsSortedCalls;
    private final LongList outputs;
    // A borrowed row for passes whose getters can observe earlier calls.
    private final @Nullable BatchView orderedRow;
    private final ObjList<Pass> passes = new ObjList<>();
    private final ObjList<WindowKernel> kernels;
    // the directory of each PARTITION BY, null without one
    private final ObjList<WindowPartitionKeys> keys;
    // the row at which each call's kernel stopped streaming, whose error the kernel raises, or -1
    private final IntList kernelFailureRows;
    private final IntList keyFailureRows;
    private final ObjList<RuntimeException> keyFailures;
    // the state offset of each call in the records of its partitions
    private final IntList offsets;
    // the ORDER BY keys whose peers each call reads on the materialized path, one object for calls of the same keys
    private final ObjList<WindowPeerKeys> peerKeys;
    // the record of the rows of a batch whose partitions the directories look up
    private final BatchRecord record = new BatchRecord();
    // the bytes of the state record of a partition of each PARTITION BY of a streamed window, which the heap holds
    private final IntList recordSizes;
    // the symbol table each SYMBOL result resolves its keys through in the open execution, see #resultSymbolTable
    private final ObjList<SymbolTable> resultSymbolTables;
    // the record of each row of a batch, for each PARTITION BY
    private final ObjList<DirectLongList> rowStates;
    // the input column whose symbol table each SYMBOL result takes, or -1
    private final IntList symbolColumns;
    // the table of its column that the open execution took for each SYMBOL result, which the release frees
    private final ObjList<SymbolTable> symbolTables;
    // -1 for other result types, 0 for an unpadded SYMBOL, 1 when missing neighbors add NULL
    private final IntList symbolPaddings;
    // the designated timestamps of a batch, when a call's frame counts time
    private final DirectLongList timestamps;
    // the record of a PARTITION BY of no keys, its partition the whole input
    private final LongList unpartitioned;
    private final int timestampIndex;
    // the first row of the batch whose argument fails, or -1
    private int argumentFailureRow;
    private int argumentFailureSlot;
    private boolean isOpen;

    /**
     * The kernels of the calls of {@code plan}, which it owns once called.
     */
    WindowKernels(CairoConfiguration configuration, WindowPlan plan, OutputSchema schema, @Nullable PreEvaluation stage, @Nullable ProjectPlan projection, RecordMetadata base,
                  RecordMetadata metadata, IntList sources,
                  @Nullable IntList callOrders, ObjList<IntList> orderKeys, ObjList<WindowKernel> kernels, ExecutionScope scope)
            throws SqlException {
        super(metadata, sources, kernels.size(), callOrders, orderKeys);
        this.kernels = kernels;
        final boolean isStreamed = callOrders == null;
        this.groups = WindowAccumulatorGroup.compile(plan, kernels, true);
        final ObjList<FunctionExpression> calls = plan.getFunctions();
        final int callCount = calls.size();
        argumentTypes = new IntList(ARGUMENTS * callCount);
        callSpecs = new IntList(callCount);
        directColumns = new IntList(ARGUMENTS * callCount);
        offsets = new IntList(callCount);
        outputs = new LongList(callCount);
        outputs.setPos(callCount);
        symbolColumns = new IntList(callCount);
        symbolPaddings = new IntList(callCount);
        resultSymbolTables = new ObjList<>(callCount);
        symbolTables = new ObjList<>(callCount);
        rowValues = new ObjList<>(callCount);
        peerKeys = new ObjList<>(callCount);
        keys = new ObjList<>();
        kernelFailureRows = new IntList(callCount);
        kernelFailureRows.setAll(callCount, -1);
        keyFailureRows = new IntList();
        keyFailures = new ObjList<>();
        recordSizes = new IntList();
        rowStates = new ObjList<>();
        unpartitioned = new LongList();
        final IntList strides = new IntList();
        final ObjList<ObjList<BoundExpression>> specKeys = new ObjList<>();
        final IntList volatileKeySpecs = new IntList();
        final ObjList<BoundExpression> argumentExpressions = new ObjList<>(ARGUMENTS * callCount);
        boolean readsTimestamps = false;
        AggregateArguments arguments = null;
        try {
            boolean hasCapture = false;
            final boolean readsWaitingArguments = stage == null && BatchOperatorLowering.windowWaits(plan);
            readsWholeKeyWithValue = !isStreamed && BatchWindowCompiler.readsWholeKeyWithValue(plan);
            readsWholeValuesBeforeKey = readsWholeKeyWithValue && BatchWindowCompiler.readsFiniteValuesBeforeKey(calls.getQuick(0));
            wholeInputKeyCall = isStreamed ? -1 : BatchWindowCompiler.wholeInputKeyCall(plan);
            final WindowLowering.Family firstFamily = calls.getQuick(0).getOverload().getWindowLowering();
            if (plan.getAlgorithm() == WindowPlan.Algorithm.CACHED && (wholeInputKeyCall >= 0 || readsWaitingArguments && BatchWindowCompiler.canResumeSlidingMax(plan)
                    || readsWholeValuesBeforeKey && getOrder(0) >= 0
                    || readsWholeKeyWithValue && (accumulatesWholeDecimalWithKey()
                    || firstFamily == WindowLowering.Family.COUNT || firstFamily == WindowLowering.Family.LAST_VALUE))) {
                copiedInputColumns = new IntList();
                LogicalPlans.windowRecordSources(plan, projection, base.getColumnCount(), copiedInputColumns, new IntList(), null);
            } else {
                copiedInputColumns = null;
            }
            mixedPairReadsKeyAfterValues = wholeInputKeyCall >= 0
                    && BatchWindowCompiler.readsFiniteValuesBeforeKey(calls.getQuick(wholeInputKeyCall));
            boolean hasOrderedInputs = readsWaitingArguments || readsWholeKeyWithValue || wholeInputKeyCall >= 0;
            boolean hasOrderedDecimalReduction = false;
            boolean directReductions = true;
            boolean needsBackwardPass = false;
            boolean canStreamCaptures = true;
            boolean canStreamSorted = !isStreamed;
            for (int i = 0; i < callCount; i++) {
                final FunctionExpression call = calls.getQuick(i);
                final WindowSpec spec = plan.getSpecs().getQuick(i);
                final WindowKernel kernel = kernels.getQuick(i);
                final boolean preparedCapture = stage != null && kernel instanceof WindowValueKernels.RunningValue
                        && stage.isPreEvaluated(call.argumentAt(0));
                final WindowRowValue rowValue;
                if (accumulatesWholeDecimalWithKey() && !(call.argumentAt(0) instanceof ColumnExpression column && !column.isCast())) {
                    rowValue = WindowRowValue.decimalInput(call.argumentAt(0), schema, base, scope);
                } else {
                    rowValue = preparedCapture ? null : WindowRowValue.of(call, kernel, plan, schema, base, scope);
                }
                rowValues.add(rowValue);
                directReductions &= rowValue == null && kernel.reductionSize() > 0;
                final boolean readsOnCapture = rowValue != null && rowValue.isCapture();
                hasCapture |= readsOnCapture;
                if (canStreamSorted) {
                    canStreamSorted = BatchWindowCompiler.canStreamInWindowOrder(call, spec);
                    canStreamCaptures &= canStreamSorted && !kernel.isBackward() && !kernel.readsPeers()
                            && (call.getFunctionFlags() & BoundExpression.MULTI_PASS) == 0;
                }
                needsBackwardPass |= !isStreamed && kernel.isBackward() && getOrder(i) == FORWARD;
                final ObjList<BoundExpression> partitionBy = BatchWindowCompiler.partitionInputs(call, spec);
                if (partitionBy.size() == 0 && kernel instanceof WindowOffsetKernels.Offset offset && offset.offset > 0
                        && call.getArgumentCount() == 3) {
                    final int type = call.getDataType();
                    offset.readsDefaultFirst = observableOffsetInput(plan, call.argumentAt(0), type)
                            && observableOffsetInput(plan, call.argumentAt(2), type);
                    hasOrderedInputs |= offset.readsDefaultFirst;
                }
                hasOrderedInputs |= PlanRules.firstUnstable(call.getArguments()) != null || PlanRules.firstUnstable(partitionBy) != null;
                if (!isStreamed && kernel instanceof WindowDecimalKernels.Accumulate decimal
                        && (decimal.shape == WindowFrameKernels.WHOLE || decimal.shape == WindowFrameKernels.FOLLOWING)) {
                    // An accumulator may overflow before a later operand is read, even with deterministic inputs.
                    hasOrderedDecimalReduction |= callCount > 1 || BatchFallibility.canFail(plan.getChild(), call.argumentAt(0));
                }
                boolean retainedVolatileKey = false;
                for (int k = 0; !isStreamed && k < partitionBy.size() && !retainedVolatileKey; k++) {
                    retainedVolatileKey = BatchWindowCompiler.materializesVolatileWholeKey(call, spec, partitionBy.getQuick(k));
                }
                int specIndex = 0;
                for (int n = specKeys.size(); specIndex < n; specIndex++) {
                    final ObjList<BoundExpression> previous = specKeys.getQuick(specIndex);
                    if (isSameKeys(previous, partitionBy) || retainedVolatileKey && volatileKeySpecs.contains(specIndex)
                            && samePartitionSource(previous, partitionBy)) {
                        break;
                    }
                }
                if (specIndex == specKeys.size()) {
                    if (retainedVolatileKey) {
                        volatileKeySpecs.add(specIndex);
                    }
                    specKeys.add(partitionBy);
                    keyFailureRows.add(-1);
                    keyFailures.add(null);
                    strides.add(0);
                }
                callSpecs.add(specIndex);
                final WindowAccumulatorGroup group = getGroup(i);
                final boolean projects = group != null && group.getContributorCall() != i;
                final boolean skipsValue = kernel instanceof WindowValueKernels.Value value && value.skipsValue;
                if (projects) {
                    // Only the contributor initializes and updates a state. Its SELECT item may follow this one.
                    offsets.add(0);
                } else {
                    offsets.add(strides.getQuick(specIndex));
                    strides.setQuick(specIndex, strides.getQuick(specIndex) + kernel.stateSize());
                }
                for (int a = 0; a < ARGUMENTS; a++) {
                    final int argumentType = projects || readsOnCapture || skipsValue ? ColumnType.UNDEFINED : BatchWindowCompiler.argumentType(call, a);
                    argumentTypes.add(argumentType);
                    BoundExpression argument = argumentType != ColumnType.UNDEFINED ? call.argumentAt(BatchWindowCompiler.argumentPosition(call, a)) : null;
                    if (stage != null && argument != null) {
                        argument = stage.windowArgument(argument, schema);
                    }
                    argumentExpressions.add(argument);
                    // a value of variable size reaches the kernel as its entry, see AggregateArguments
                    directColumns.add(argument instanceof ColumnExpression column && !column.isCast() && !ColumnType.isVarSize(argumentType)
                            && ColumnType.tagOf(column.getDataType()) == ColumnType.tagOf(argumentType) ? schema.getColumnIndexById(column.getColumnId()) : -1);
                    directReductions &= argumentType == ColumnType.UNDEFINED || directColumns.getLast() >= 0;
                }
                final boolean isSymbol = ColumnType.isSymbol(call.getDataType());
                symbolColumns.add(isSymbol ? directColumns.getQuick(slot(i, 0)) : -1);
                symbolPaddings.add(isSymbol ? (BatchWindowCompiler.offset(call, schema, base, scope) > 0 ? 1 : 0) : -1);
                readsTimestamps |= kernel.readsTimestamps();
                peerKeys.add(kernel.readsPeers() && callOrders != null ? peerKeys(BatchWindowCompiler.orderColumns(spec, schema), base) : null);
            }
            for (int s = 0, m = specKeys.size(); s < m; s++) {
                ObjList<BoundExpression> partitionBy = specKeys.getQuick(s);
                if (stage != null) {
                    partitionBy = new ObjList<>(partitionBy.size());
                    for (int k = 0, n = specKeys.getQuick(s).size(); k < n; k++) {
                        partitionBy.add(stage.windowArgument(specKeys.getQuick(s).getQuick(k), schema));
                    }
                }
                keys.add(WindowPartitionKeys.of(configuration, scope, partitionBy, hasOrderedInputs, schema, base));
            }
            for (int i = 0, n = argumentTypes.size(); i < n; i++) {
                if (argumentTypes.getQuick(i) != ColumnType.UNDEFINED) {
                    arguments = new AggregateArguments(argumentExpressions, argumentTypes, hasOrderedInputs, schema, base, scope.getFunctionInstantiator(),
                            scope.getExecutionContext());
                    break;
                }
            }
            this.arguments = arguments;
            singleWideCapture = isStreamed && readsWaitingArguments && callCount == 1
                    && kernels.getQuick(0) instanceof WindowValueKernels.RunningValue capture && capture.readsEveryInput
                    && rowValues.getQuick(0) != null && keys.getQuick(0) == null ? capture : null;
            this.materializesVolatileKeysByRow = volatileKeySpecs.size() > 1;
            independentWholeCount = wholeInputKeyCall >= 0 && materializesVolatileKeysByRow ? 1 - wholeInputKeyCall : -1;
            this.timestampIndex = readsTimestamps ? base.getTimestampIndex() : -1;
            heap = GroupByAllocatorFactory.createAllocator(configuration, false);
            streamsSortedCalls = canStreamSorted && (hasOrderedInputs || canStreamCaptures && hasCapture && callCount > 1);
            // Whole reductions over stored, non-failing operands can consume the recorded row memberships directly.
            final boolean reducesStoredInputs = wholeInputKeyCall < 0 && directReductions && volatileKeySpecs.size() > 0
                    && BatchWindowCompiler.canMaterializeBeforeWindowInputs(plan);
            preparesRetainedInputs = !isStreamed && !streamsSortedCalls && !reducesStoredInputs
                    && (hasOrderedInputs || hasCapture || hasOrderedDecimalReduction) && BatchWindowCompiler.canPrepareRetainedInputs(plan);
            orderedRow = hasOrderedInputs && (isStreamed || streamsSortedCalls) ? new BatchView(base.getColumnCount(), 1) : null;
            if (isStreamed || streamsSortedCalls || preparesRetainedInputs) {
                for (int p = 0, n = isStreamed ? 1 : orderKeys.size() + 1; p < n; p++) {
                    passes.add(new Pass(p + FORWARD));
                }
                // Cached windows evaluate delivered backward calls after their comparator passes.
                if (needsBackwardPass) {
                    passes.add(new Pass(BACKWARD));
                }
                final int gatheredSlot = !isStreamed && readsWaitingArguments ? BatchWindowCompiler.sortedSlidingDoubleSlot(plan) : -1;
                for (int i = 0; i < callCount; i++) {
                    final int order = isStreamed ? FORWARD : getOrder(i);
                    final Pass pass = needsBackwardPass && order == FORWARD && kernels.getQuick(i).isBackward()
                            ? passes.getLast() : passes.getQuick(order - FORWARD);
                    addCall(pass, i);
                    pass.gatheredDoubleSlot = gatheredSlot;
                    if (!preparesRetainedInputs && pass.steps == null && hasOrderedInputs && (readsWaitingArguments || kernels.getQuick(i) instanceof WindowOffsetKernels.Offset offset && offset.readsDefaultFirst
                            || PlanRules.firstUnstable(calls.getQuick(i).getArguments()) != null
                            || PlanRules.firstUnstable(BatchWindowCompiler.partitionInputs(calls.getQuick(i), plan.getSpecs().getQuick(i))) != null)) {
                        pass.steps = new ObjList<>();
                    }
                }
                for (int p = 0; p < passes.size(); p++) {
                    final Pass pass = passes.getQuick(p);
                    if (preparesRetainedInputs && pass.gatheredDoubleSlot >= 0) {
                        pass.canBatchArguments = true;
                    } else if (preparesRetainedInputs && pass.slots.size() == 1 && pass.slots.getQuick(0) >= 0) {
                        final int slot = pass.slots.getQuick(0);
                        final BoundExpression argument = argumentExpressions.getQuick(slot);
                        pass.canBatchArguments = readsWholeKeyWithValue ? BatchWindowCompiler.canBatchCheckedCount(plan, argument)
                                : wholeInputKeyCall < 0 && !SqlExecutionRequirements.requiresLiveWalProgress(argument)
                                && !BatchFallibility.canFail(plan.getChild(), argument)
                                && (argument.getDataType() == argumentTypes.getQuick(slot) || BatchFallibility.convertsWithoutFailure(argument.getDataType()));
                    }
                    if (pass.steps != null) {
                        final IntList seenKeys = new IntList();
                        for (int c = 0; c < pass.calls.size(); c++) {
                            final int call = pass.calls.getQuick(c);
                            final Pass step = new Pass(pass.order);
                            addCall(step, call);
                            final int spec = callSpecs.getQuick(call);
                            // Only direct columns and the empty key share a spec. A computed key has its own lookup.
                            if (seenKeys.contains(spec)) {
                                step.specs.clear();
                            } else {
                                seenKeys.add(spec);
                            }
                            step.outputWidth = WindowValues.widthOf(calls.getQuick(call).getDataType());
                            pass.steps.add(step);
                        }
                    }
                }
                if ((streamsSortedCalls || preparesRetainedInputs) && orderKeys.size() > 1) {
                    // A cached window visits its comparator groups in map order after its forward input pass.
                    // Independent groups can both fail. Their relative order on LEGACY also depends on its projected
                    // column positions and compiler map capacity. Each pass must report its own first failing row.
                    final ObjObjHashMap<IntList, Pass> sorted = new ObjObjHashMap<>();
                    for (int i = 0, n = orderKeys.size(); i < n; i++) {
                        sorted.put(orderKeys.getQuick(i), passes.getQuick(i + 1));
                    }
                    int next = 1;
                    for (ObjObjHashMap.Entry<IntList, Pass> entry : sorted) {
                        passes.setQuick(next++, entry.value);
                    }
                }
            }
            if (isStreamed || streamsSortedCalls) {
                for (int s = 0, n = keys.size(); s < n; s++) {
                    recordSizes.add(Math.max(strides.getQuick(s), Long.BYTES));
                    rowStates.add(new DirectLongList(BatchRuntime.BATCH_ROW_COUNT, MemoryTag.NATIVE_GROUP_BY_FUNCTION, true));
                    unpartitioned.add(0);
                }
                timestamps = new DirectLongList(BatchRuntime.BATCH_ROW_COUNT, MemoryTag.NATIVE_DEFAULT, true);
            } else {
                timestamps = null;
            }
        } catch (Throwable th) {
            Misc.free(arguments, th);
            freeParts(th);
            throw th;
        }
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, arguments);
        CairoException.rethrowCleanupFailure(freeParts(failure));
    }

    @Override
    @Nullable SymbolTable getResultSymbolTable(int index) {
        return resultSymbolTables.getQuiet(index);
    }

    @Override
    boolean isResultSymbolTableStatic(int index, RecordMetadata base) {
        final int column = symbolColumns.getQuick(index);
        return column >= 0 ? base.isSymbolTableStatic(column) : computedSymbols(index) instanceof SymbolFunction symbols && symbols.isSymbolTableStatic();
    }

    @Override
    SymbolTable newResultSymbolTable(int index) {
        return resultSymbolTable(index, newArgumentSymbolTable(index), true);
    }

    @Override
    void open(SymbolTableSource input, SqlExecutionContext executionContext, SqlExecutionCircuitBreaker circuitBreaker) throws SqlException {
        isOpen = true;
        this.input = input;
        if (arguments != null) {
            arguments.open(input, executionContext);
        }
        for (int s = 0, n = keys.size(); s < n; s++) {
            final WindowPartitionKeys partitions = keys.getQuick(s);
            if (partitions != null) {
                partitions.open(input, executionContext);
            }
        }
        for (int i = 0, n = rowValues.size(); i < n; i++) {
            final WindowRowValue rowValue = rowValues.getQuick(i);
            if (rowValue != null) {
                rowValue.open(input, executionContext, timestamps != null);
            }
        }
        for (int i = 0, n = symbolColumns.size(); i < n; i++) {
            if (symbolPaddings.getQuick(i) >= 0) {
                // the result resolves its keys through a table of its own, as legacy's function does, so a reader of
                // the column or of another call over it does not overwrite the value it returned
                final SymbolTable table = newArgumentSymbolTable(i);
                symbolTables.extendAndSet(i, table);
                resultSymbolTables.extendAndSet(i, resultSymbolTable(i, table, false));
            }
        }
        heap.setMemoryTracker(executionContext.getMemoryTracker());
        heap.reopen();
        for (int i = 0, n = kernels.size(); i < n; i++) {
            kernels.getQuick(i).open(executionContext);
        }
        if (timestamps != null) {
            timestamps.setMemoryTracker(executionContext.getMemoryTracker());
            timestamps.reopen();
            for (int s = 0, n = recordSizes.size(); s < n; s++) {
                final DirectLongList states = rowStates.getQuick(s);
                states.setMemoryTracker(executionContext.getMemoryTracker());
                states.reopen();
                unpartitioned.setQuick(s, keys.getQuick(s) == null ? newPartition(s) : 0);
            }
        }
    }

    @Override
    @Nullable Throwable release(@Nullable Throwable failure) {
        if (!isOpen) {
            return failure;
        }
        isOpen = false;
        for (int i = 0; i < passes.size(); i++) {
            passes.getQuick(i).waitingRow = -1;
        }
        if (arguments != null) {
            failure = arguments.release(failure);
        }
        for (int s = 0, n = keys.size(); s < n; s++) {
            final WindowPartitionKeys partitions = keys.getQuick(s);
            if (partitions != null) {
                failure = partitions.release(failure);
            }
            keyFailureRows.setQuick(s, -1);
            keyFailures.setQuick(s, null);
        }
        kernelFailureRows.setAll(kernels.size(), -1);
        if (orderedRow != null) {
            failure = orderedRow.release(failure);
        }
        for (int i = 0, n = rowValues.size(); i < n; i++) {
            final WindowRowValue rowValue = rowValues.getQuick(i);
            if (rowValue != null) {
                failure = rowValue.release(failure);
            }
        }
        for (int i = 0, n = symbolTables.size(); i < n; i++) {
            failure = Misc.freeIfCloseableBestEffort(failure, symbolTables.getQuick(i));
        }
        symbolTables.clear();
        resultSymbolTables.clear();
        for (int i = 0, n = kernels.size(); i < n; i++) {
            kernels.getQuick(i).release();
        }
        failure = Misc.freeBestEffort(failure, heap);
        if (timestamps != null) {
            failure = Misc.freeBestEffort(failure, timestamps);
            failure = Misc.freeObjListAndKeepObjectsBestEffort(failure, rowStates);
        }
        record.of(null);
        input = null;
        return failure;
    }

    @Nullable AggregateArguments getArguments() {
        return arguments;
    }

    /**
     * The physical type of argument {@code index} of call {@code call} that its kernel reads, or
     * {@link ColumnType#UNDEFINED} where it reads none.
     */
    int getArgumentType(int call, int index) {
        return argumentTypes.getQuick(slot(call, index));
    }

    @Nullable WindowRowValue getRowValue(int call) {
        return rowValues.getQuick(call);
    }

    /**
     * The input column whose values argument {@code index} of call {@code call} reads as they are, or -1 where it reads
     * computed values.
     */
    int getDirectColumn(int call, int index) {
        return directColumns.getQuick(slot(call, index));
    }

    /**
     * The arena of the rings of the partitions a materialized window streams through a kernel, see
     * {@link WindowKernel#streamsSorted}, which the evaluator clears after each call.
     */
    GroupByAllocator getHeap() {
        return heap;
    }

    /**
     * The ORDER BY keys whose peers call {@code call} reads on the materialized path, see
     * {@link WindowKernel#readsPeers()}: the same object for calls of the same keys.
     */
    @Nullable WindowPeerKeys getPeerKeys(int call) {
        return peerKeys.getQuick(call);
    }

    WindowKernel getKernel(int call) {
        return kernels.getQuick(call);
    }

    @Nullable WindowPartitionKeys getKeys(int spec) {
        return keys.getQuick(spec);
    }

    @Nullable
    WindowAccumulatorGroup getGroup(int call) {
        return groups == null ? null : groups[call];
    }

    int getSpec(int call) {
        return callSpecs.getQuick(call);
    }

    int getSpecCount() {
        return keys.size();
    }

    /**
     * The input column of the designated timestamp a call's frame counts time by, or -1.
     */
    int getTimestampIndex() {
        return timestampIndex;
    }

    /**
     * Raises the error of row {@code row}, at which {@link #stream} stopped short of the batch's rows: of a partition
     * key, of an argument, or of a call's default or result in the order of the calls.
     */
    void raise(Pass pass, int row) {
        if (pass.steps != null) {
            pass = pass.steps.getQuick(pass.failedStep);
            row = 0;
        }
        final int argumentCall = argumentFailureRow == row ? argumentFailureSlot / ARGUMENTS : -1;
        for (int c = 0, n = pass.calls.size(); c < n; c++) {
            final int i = pass.calls.getQuick(c);
            final int spec = callSpecs.getQuick(i);
            if (keyFailureRows.getQuick(spec) == row) {
                final RuntimeException failure = keyFailures.getQuick(spec);
                keyFailureRows.setQuick(spec, -1);
                keyFailures.setQuick(spec, null);
                throw failure;
            }
            if (i == argumentCall) {
                throw arguments.failure(argumentFailureSlot, row);
            }
            final WindowRowValue rowValue = rowValues.getQuick(i);
            if (rowValue != null) {
                rowValue.raise(row);
            }
            if (kernelFailureRows.getQuick(i) == row) {
                kernelFailureRows.setQuick(i, -1);
                kernels.getQuick(i).raise();
            }
        }
        throw new AssertionError("no partition key, argument, default or result fails at row " + row);
    }

    ObjList<Pass> getPasses() {
        return passes;
    }

    /** A bounded following aggregate reads its input again when it evaluates a shorter trailing frame. */
    boolean replaysFollowingInput(int call) {
        final WindowKernel kernel = kernels.getQuick(call);
        return preparesRetainedInputs && (kernel instanceof WindowFrameKernels.Frame frame && frame.shape == WindowFrameKernels.FOLLOWING
                || kernel instanceof WindowValueKernels.Value value && value.replaysFollowingRows());
    }

    /** These one-pass calls produce their result while sibling retained frames read their arguments. */
    boolean producesInInputPass(int call) {
        if (!preparesRetainedInputs) {
            return false;
        }
        final WindowKernel kernel = kernels.getQuick(call);
        return kernel instanceof WindowOffsetKernels.Lag || kernel instanceof WindowOffsetKernels.Lead
                || kernel instanceof WindowValueKernels.RunningValue
                || kernel instanceof WindowDecimalKernels.Accumulate decimal
                && decimal.shape != WindowFrameKernels.FOLLOWING && decimal.shape != WindowFrameKernels.EMPTY;
    }

    boolean capturesLastInResultColumn() {
        return readsWholeKeyWithValue && getRowValue(0) != null
                && getKernel(0) instanceof WindowValueKernels.RunningValue capture
                && capture.isBackward() && !capture.fillsPartition;
    }

    boolean accumulatesWholeDecimalWithKey() {
        return readsWholeKeyWithValue && getKernel(0) instanceof WindowDecimalKernels.Accumulate decimal
                && decimal.shape == WindowFrameKernels.WHOLE;
    }

    boolean readsWholeKeyWithValue() {
        return readsWholeKeyWithValue;
    }

    boolean readsWholeValuesBeforeKey() {
        return readsWholeValuesBeforeKey;
    }

    boolean materializesVolatileKeysByRow() {
        return materializesVolatileKeysByRow;
    }

    boolean preparesRetainedInputs() {
        return preparesRetainedInputs;
    }

    boolean streamsSortedCalls() {
        return streamsSortedCalls;
    }

    void setOutput(int call, long address) {
        outputs.setQuick(call, address);
    }

    /**
     * Streams the rows of {@code input}: looks up the partition of each row, computes the arguments, updates the
     * partitions through the kernels and writes each call's results to its output. Returns the
     * rows the window completed, short of the batch's rows when a row's partition key, argument, default or result
     * fails, see {@link #raise}.
     */
    int stream(Pass pass, BatchView input, int lo, int count) {
        final int retainedLo = batch.retained != null ? batch.retainedLo : 0;
        if (pass.steps == null || pass.gatheredDoubleSlot >= 0 && !input.hasRowErrors()) {
            assert lo == 0 && count == input.getRowCount();
            return streamColumns(pass, input);
        }
        if (singleWideCapture != null) {
            final WindowRowValue value = rowValues.getQuick(0);
            final long state = unpartitioned.getQuick(0) + offsets.getQuick(0);
            final long output = outputs.getQuick(0);
            int row = Math.max(0, pass.waitingRow);
            if (lo == 0 && pass.waitingRow < 0) {
                value.of(input);
            }
            pass.waitingRow = -1;
            argumentFailureRow = -1;
            try {
                for (; row < count; row++) {
                    if (!singleWideCapture.captureRow(value, lo + row, state, output + ((long) row << singleWideCapture.shift))) {
                        kernelFailureRows.setQuick(0, 0);
                        return row;
                    }
                }
            } catch (QueryPendingException wait) {
                pass.waitingRow = row;
                throw wait;
            }
            return count;
        }
        assert orderedRow != null;
        record.of(orderedRow);
        batch.input = orderedRow;
        batch.heap = heap;
        final int suspendedRow = pass.waitingRow;
        int step = suspendedRow < 0 ? 0 : pass.waitingStep;
        boolean partitionReady = suspendedRow >= 0 && pass.waitingWithPartition;
        pass.waitingRow = -1;
        try {
            for (int row = Math.max(0, suspendedRow); row < count; row++) {
                batch.retainedLo = retainedLo + row;
                if (row != suspendedRow) {
                    if (lo == 0 && row == 0) {
                        orderedRow.slice(input, 0, 1);
                    } else {
                        orderedRow.advanceSlice(1);
                    }
                }
                try {
                    for (int n = pass.steps.size(); step < n; step++) {
                        final Pass current = pass.steps.getQuick(step);
                        argumentFailureRow = -1;
                        if (!partitionReady) {
                            partitionReady = current.specs.size() == 0 || lookUp(current.specs.getQuick(0), orderedRow, 1) > 0;
                        }
                        if (!partitionReady || !streamStep(current, orderedRow)) {
                            pass.failedStep = step;
                            return row;
                        }
                        partitionReady = false;
                    }
                } catch (QueryPendingException pending) {
                    pass.waitingRow = row;
                    pass.waitingStep = step;
                    pass.waitingWithPartition = partitionReady;
                    throw pending;
                }
                step = 0;
                if (row + 1 == count) {
                    break;
                }
                // A shared accumulator may publish a later SELECT item. Advance all destinations after the row.
                for (int c = 0, n = pass.calls.size(); c < n; c++) {
                    final int call = pass.calls.getQuick(c);
                    outputs.setQuick(call, outputs.getQuick(call) + pass.steps.getQuick(c).outputWidth);
                }
            }
            return count;
        } finally {
            batch.input = null;
        }
    }

    int streamRetained(Pass pass, BatchView input, WindowEvaluator retained, long ordinals, int lo) {
        batch.retained = retained;
        batch.retainedOrdinals = ordinals;
        batch.retainedLo = lo;
        try {
            return stream(pass, input, 0, input.getRowCount());
        } finally {
            batch.retained = null;
        }
    }

    private static boolean observableOffsetInput(WindowPlan plan, BoundExpression value, int type) {
        final int source = value.getDataType();
        return value.isVolatile() || BatchFallibility.canFail(plan.getChild(), value)
                || source != type && source != ColumnType.NULL && !BatchFallibility.convertsWithoutFailure(source);
    }

    private void addCall(Pass pass, int call) {
        pass.calls.add(call);
        final int key = callSpecs.getQuick(call);
        if (!pass.specs.contains(key)) {
            pass.specs.add(key);
        }
        if (replaysFollowingInput(call)) {
            if (pass.followingCalls == null) {
                pass.followingCalls = new IntList();
            }
            pass.followingCalls.add(call);
            return;
        }
        for (int a = 0; a < ARGUMENTS; a++) {
            final int slot = slot(call, a);
            if (argumentTypes.getQuick(slot) != ColumnType.UNDEFINED) {
                pass.slots.add(slot);
            }
        }
        if (producesInInputPass(call) || (call == wholeInputKeyCall || call == independentWholeCount)
                && argumentTypes.getQuick(slot(call, 0)) == ColumnType.UNDEFINED) {
            // A call can produce a result or acquire its partition here, even without a value argument.
            pass.slots.add(-call - 1);
        }
    }

    private int streamCall(int i, BatchView input, int count, boolean defaultPrepared) {
        batch.defaultPrepared = defaultPrepared;
        final WindowAccumulatorGroup group = getGroup(i);
        if (group != null && group.getContributorCall() != i) {
            return count;
        }
        final WindowRowValue rowValue = rowValues.getQuick(i);
        if (rowValue != null) {
            rowValue.of(input);
        }
        batch.count = count;
        batch.states = rowStates.getQuick(callSpecs.getQuick(i)).getAddress();
        batch.offset = offsets.getQuick(i);
        batch.values = arguments != null ? arguments.values(slot(i, 0), 0) : 0;
        batch.secondValues = arguments != null ? arguments.values(slot(i, 1), 0) : 0;
        batch.rowValue = rowValue;
        final long output = outputs.getQuick(i);
        final int completed;
        if (group == null) {
            completed = kernels.getQuick(i).stream(batch, output);
        } else {
            for (int p = 0, m = group.getProjectionCount(); p < m; p++) {
                group.setProjectionAddress(p, outputs.getQuick(group.getProjectionCall(p)));
            }
            completed = group.stream(batch, output, 0);
        }
        if (completed < count) {
            kernelFailureRows.setQuick(i, completed);
        }
        return completed;
    }

    /** One call on the current row of a pass that consumes observable operands in SELECT order. */
    private boolean streamStep(Pass step, BatchView row) {
        final int call = step.calls.getQuick(0);
        final WindowKernel kernel = kernels.getQuick(call);
        final boolean defaultFirst = kernel instanceof WindowOffsetKernels.Offset offset && offset.readsDefaultFirst;
        if (defaultFirst) {
            final long state = unpartitioned.getQuick(callSpecs.getQuick(call)) + offsets.getQuick(call);
            if (!((WindowOffsetKernels.Offset) kernel).prepareDefault(rowValues.getQuick(call), row, state, outputs.getQuick(call))) {
                return false;
            }
        }
        for (int a = 0, n = step.slots.size(); a < n; a++) {
            final int slot = step.slots.getQuick(a);
            if (arguments.prepareWindowSlot(slot, row, 1) == 0) {
                argumentFailureSlot = slot;
                argumentFailureRow = 0;
                return false;
            }
        }
        batch.timestamps = timestampIndex >= 0 ? timestamps(row, 1) : 0;
        final boolean completed = streamCall(call, row, 1, defaultFirst) == 1;
        final WindowRowValue rowValue = rowValues.getQuick(call);
        return (rowValue == null || rowValue.resolve() != 0) && completed;
    }

    private int streamColumns(Pass pass, BatchView input) {
        final int count = input.getRowCount();
        int stop = count;
        record.of(input);
        for (int s = 0, n = pass.specs.size(); s < n; s++) {
            stop = Math.min(stop, lookUp(pass.specs.getQuick(s), input, stop < count ? stop + 1 : count));
        }
        final int argumentRows = stop < count ? stop + 1 : count;
        int prepared = argumentRows;
        argumentFailureSlot = -1;
        for (int a = 0, n = pass.slots.size(); a < n; a++) {
            final int slot = pass.slots.getQuick(a);
            final int ready = slot == pass.gatheredDoubleSlot ? arguments.prepareWaitingDoubles(slot, input, argumentRows)
                    : arguments.prepareWindowSlot(slot, input, argumentRows);
            if (ready < prepared) {
                prepared = ready;
                argumentFailureSlot = slot;
            }
        }
        argumentFailureRow = argumentFailureSlot >= 0 ? prepared : -1;
        final int prefix = Math.min(stop, prepared);
        // Earlier SELECT items still read the row on which a later call's key or argument failed.
        final int firstFailure = prefix < count ? firstInputFailure(pass, prefix) : 0;
        stop = prefix;
        batch.input = input;
        batch.heap = heap;
        batch.timestamps = timestampIndex >= 0 ? timestamps(input, firstFailure > 0 ? prefix + 1 : prefix) : 0;
        for (int c = 0, n = pass.calls.size(); c < n; c++) {
            final int i = pass.calls.getQuick(c);
            stop = Math.min(stop, streamCall(i, input, c < firstFailure ? prefix + 1 : prefix, false));
        }
        for (int c = 0, n = pass.calls.size(); c < n; c++) {
            final WindowRowValue rowValue = rowValues.getQuick(pass.calls.getQuick(c));
            if (rowValue != null) {
                stop = Math.min(stop, rowValue.resolve());
            }
        }
        batch.input = null;
        return stop;
    }

    /**
     * The slot of argument {@code index} of call {@code call} among the arguments of the calls.
     */
    static int slot(int call, int index) {
        return ARGUMENTS * call + index;
    }

    /** Bound copies of a named partition refer to the same SQL key occurrence. */
    static boolean samePartitionSource(ObjList<BoundExpression> a, ObjList<BoundExpression> b) {
        if (a.size() != b.size()) {
            return false;
        }
        for (int i = 0; i < a.size(); i++) {
            final BoundExpression x = a.getQuick(i);
            final BoundExpression y = b.getQuick(i);
            if (x != y && (x.getPosition() < 0 || x.getPosition() != y.getPosition() || !LogicalPlans.isSameExpression(x, y))) {
                return false;
            }
        }
        return true;
    }

    static boolean isSameKeys(ObjList<BoundExpression> a, ObjList<BoundExpression> b) {
        if (a.size() != b.size()) {
            return false;
        }
        for (int i = 0, n = a.size(); i < n; i++) {
            if (!(a.getQuick(i) instanceof ColumnExpression x && b.getQuick(i) instanceof ColumnExpression y
                    && !x.isCast() && !y.isCast() && x.getColumnId() == y.getColumnId())) {
                return false;
            }
        }
        return true;
    }

    private SymbolTable argumentSymbolTable(int index) {
        final int column = symbolColumns.getQuick(index);
        return column >= 0 ? input.getSymbolTable(column) : computedSymbols(index);
    }

    private SymbolTable computedSymbols(int index) {
        assert arguments != null;
        final SymbolTable symbols = arguments.symbols(slot(index, 0));
        return symbols != null ? symbols : SymbolConstant.NULL;
    }

    private @Nullable SymbolTable newArgumentSymbolTable(int index) {
        final int column = symbolColumns.getQuick(index);
        return column >= 0 ? input.newSymbolTable(column) : NativeSymbolTable.newView(computedSymbols(index));
    }

    /**
     * The table of the SYMBOL result of call {@code index} over {@code table}, a new table of the call's column, as
     * legacy's lag() and lead() hand it out: a static table with NULL among its values where missing neighbors add it,
     * which owns {@code table} when {@code isOwned}, or, where the column hands out no table of its own, one that copies
     * the values the column's shared table resolves.
     */
    private SymbolTable resultSymbolTable(int index, @Nullable SymbolTable table, boolean isOwned) {
        if (table == null) {
            return new LeadLagSymbolFunctionFactoryHelper.CopyingSymbolTable(argumentSymbolTable(index));
        }
        if (symbolPaddings.getQuick(index) == 1 && table instanceof StaticSymbolTable staticTable && getMetadata().isSymbolTableStatic(columnOf(index))) {
            return new NullIncludingSymbolTable(staticTable, isOwned);
        }
        return table;
    }

    private WindowPeerKeys peerKeys(IntList columns, RecordMetadata base) {
        for (int i = 0, n = peerKeys.size(); i < n; i++) {
            final WindowPeerKeys keys = peerKeys.getQuick(i);
            if (keys != null && keys.getColumns().equals(columns)) {
                return keys;
            }
        }
        // a materialized window compares its keys as legacy's compiled comparator does
        return new WindowPeerKeys(columns, base, false);
    }

    private int firstInputFailure(Pass pass, int row) {
        final int argumentCall = argumentFailureRow == row ? argumentFailureSlot / ARGUMENTS : -1;
        for (int c = 0, n = pass.calls.size(); c < n; c++) {
            final int i = pass.calls.getQuick(c);
            if (i == argumentCall || keyFailureRows.getQuick(callSpecs.getQuick(i)) == row) {
                return c;
            }
        }
        throw new AssertionError("no input fails at row " + row);
    }

    private @Nullable Throwable freeParts(@Nullable Throwable failure) {
        failure = Misc.freeObjListBestEffort(failure, kernels);
        failure = Misc.freeObjListBestEffort(failure, keys);
        failure = Misc.freeObjListBestEffort(failure, rowValues);
        failure = Misc.freeObjListBestEffort(failure, rowStates);
        failure = Misc.freeBestEffort(failure, heap);
        failure = Misc.freeBestEffort(failure, timestamps);
        failure = Misc.freeBestEffort(failure, orderedRow);
        return Misc.freeBestEffort(failure, record);
    }

    /**
     * Lists the state record of the partition of each row before {@code stop} of the batch for PARTITION BY
     * {@code spec}, creating the partitions that start in it, and returns the first row whose key fails, or
     * {@code stop}.
     */
    private int lookUp(int spec, BatchView input, int stop) {
        final DirectLongList states = rowStates.getQuick(spec);
        states.clear();
        states.ensureCapacity(stop);
        states.setPos(stop);
        final long addresses = states.getAddress();
        final WindowPartitionKeys partitions = keys.getQuick(spec);
        if (partitions == null) {
            final long state = unpartitioned.getQuick(spec);
            for (int row = 0; row < stop; row++) {
                Unsafe.putLong(addresses + ((long) row << 3), state);
            }
            return stop;
        }
        if (partitions.computesBatches()) {
            partitions.prepare(input, stop);
        }
        int row = 0;
        try {
            final long column = stop >= KEY_CACHE_ROWS ? partitions.contiguousKey(input) : 0;
            if (column != 0) {
                // This scratch is already open. Any frame timestamps are gathered after all its keys are resolved.
                final long cache = timestamps.getAddress();
                Vect.memset(cache, KEY_CACHE_ROWS * Integer.BYTES, 0);
                final int shift = partitions.keyShift();
                int misses = 0;
                for (; row < stop; row++) {
                    final long key = fixedKey(column, shift, row);
                    final long bucket = cache + (((key ^ (key >>> 32)) & (KEY_CACHE_ROWS - 1)) << 2);
                    final int prior = Unsafe.getInt(bucket) - 1;
                    if (prior >= 0 && key == fixedKey(column, shift, prior)) {
                        Unsafe.putLong(addresses + ((long) row << 3), Unsafe.getLong(addresses + ((long) prior << 3)));
                    } else {
                        Unsafe.putLong(addresses + ((long) row << 3), partitionState(spec, partitions, row));
                        Unsafe.putInt(bucket, row + 1);
                        if (++misses == KEY_CACHE_ROWS && row < 2 * KEY_CACHE_ROWS) {
                            row++;
                            break;
                        }
                    }
                }
            }
            for (; row < stop; row++) {
                Unsafe.putLong(addresses + ((long) row << 3), partitionState(spec, partitions, row));
            }
        } catch (RuntimeException e) {
            BatchOperator.checkRowError(e);
            keyFailureRows.setQuick(spec, row);
            keyFailures.setQuick(spec, e);
        }
        return row;
    }

    private static long fixedKey(long column, int shift, int row) {
        return shift == 2 ? Unsafe.getInt(column + ((long) row << 2)) : Unsafe.getLong(column + ((long) row << 3));
    }

    private long partitionState(int spec, WindowPartitionKeys partitions, int row) {
        record.setRow(row);
        final MapValue value = partitions.computesBatches() ? partitions.valueAt(row) : partitions.valueOf(record);
        if (value.isNew()) {
            final long state = newPartition(spec);
            value.putLong(0, state);
            return state;
        }
        return value.getLong(0);
    }

    /**
     * A new partition's state record for PARTITION BY {@code spec}, each call's state in it initialized.
     */
    private long newPartition(int spec) {
        final long state = heap.malloc(recordSizes.getQuick(spec));
        for (int i = 0, n = kernels.size(); i < n; i++) {
            final WindowKernel kernel = kernels.getQuick(i);
            final WindowAccumulatorGroup group = getGroup(i);
            if (callSpecs.getQuick(i) == spec && kernel.stateSize() > 0 && (group == null || group.getContributorCall() == i)) {
                kernel.initialize(state + offsets.getQuick(i));
            }
        }
        return state;
    }

    /**
     * The designated timestamps of the rows before {@code stop} of {@code input}, dense.
     */
    private long timestamps(BatchView input, int stop) {
        final ColumnView view = input.getColumn(timestampIndex);
        final long contiguous = view.contiguousAddress(3);
        if (contiguous != 0) {
            return contiguous;
        }
        timestamps.clear();
        timestamps.ensureCapacity(stop);
        timestamps.setPos(stop);
        final long data = view.getDataAddress();
        for (int row = 0; row < stop; row++) {
            Unsafe.putLong(timestamps.getAddress() + ((long) row << 3), Unsafe.getLong(data + (view.mappedRow(row) << 3)));
        }
        return timestamps.getAddress();
    }
    /** Calls that see the same rows in the same order and the inputs they read during that pass. */
    static final class Pass {
        final IntList calls = new IntList();
        final int order;
        final IntList slots = new IntList();
        private final IntList specs = new IntList();
        boolean canBatchArguments;
        int gatheredDoubleSlot = -1;
        @Nullable IntList followingCalls;
        private @Nullable ObjList<Pass> steps;
        private int failedStep;
        private int outputWidth;
        // A pending streaming call owns the partially written batch and its current row.
        int waitingRow = -1;
        private int waitingStep;
        // A value can suspend after the row's volatile partition has already been acquired.
        private boolean waitingWithPartition;

        boolean readsVolatile() {
            return steps != null;
        }

        private Pass(int order) {
            this.order = order;
        }
    }

}
