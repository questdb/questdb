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

package io.questdb.griffin.batch.window;

import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.agg.AggregateArguments;
import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.EntityColumnFilter;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.lv.BatchLiveViewWindowFactory;
import io.questdb.cairo.lv.LiveViewCheckpointRingStateSink;
import io.questdb.cairo.lv.LiveViewCheckpointRingStateSource;
import io.questdb.cairo.lv.LiveViewStatePageReader;
import io.questdb.cairo.lv.LiveViewStatePageWriter;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.WindowLowering;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.BitSet;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

/**
 * The kernels of the calls of a live view's window, which refresh the view in place of legacy's window functions when
 * every call has a kernel and a checkpoint codec, see {@link #isRouted}. The kernels hold no partition state: the
 * view's stage keeps the state of each call's partitions across its refreshes, in records the checkpoint framework
 * reads through the call's codec, and hands the kernels the state of each row it folds.
 * <p>
 * Each call keys its partitions as legacy's function of the call keys them in a live view, SYMBOL keys by their text,
 * since the dictionary of a WAL commit is local to it, so the keys a checkpoint holds encode to the same bytes on both
 * engines.
 */
public final class LiveViewWindowKernels implements QuietCloseable {
    private final WindowKernel.Batch batch = new WindowKernel.Batch();
    private final ObjList<LiveViewKernelCheckpoint> checkpoints;
    private final ObjList<WindowRowValue> rowValues;
    private final BatchView inputSlice;
    private final ObjList<WindowKernel> kernels;
    // the PARTITION BY functions of each call until its state takes them, see #takeKeyFunctions; null without PARTITION BY
    private final ObjList<ObjList<Function>> keyFunctions;
    private final ObjList<RecordSink> keySinks;
    private final ObjList<ColumnTypes> keyTypes;
    // the designated timestamps of the batch's rows, when they are not contiguous in its column
    private final DirectLongList timestamps = new DirectLongList(BatchRuntime.BATCH_ROW_COUNT, MemoryTag.NATIVE_DEFAULT, true);
    // the arguments of the calls, BatchWindowCompiler.ARGUMENTS slots per call, null when no call reads one
    private AggregateArguments arguments;
    private @Nullable ObjList<WindowAccumulatorGroup> groups;
    // the designated timestamp of the batch's first row, a long each, or 0 when no call reads timestamps
    private long timestampsAddress;
    private @Nullable MemoryTracker timestampTracker;
    // the input column of the designated timestamp, when a call reads timestamps, else -1
    private int timestampIndex = -1;

    private LiveViewWindowKernels(int callCount, int inputColumns) {
        inputSlice = new BatchView(inputColumns);
        checkpoints = new ObjList<>(callCount);
        rowValues = new ObjList<>(callCount);
        kernels = new ObjList<>(callCount);
        keyFunctions = new ObjList<>(callCount);
        keySinks = new ObjList<>(callCount);
        keyTypes = new ObjList<>(callCount);
    }

    /**
     * Whether a live view's call of {@code family} refreshes on its kernel, whose state a checkpoint codec writes as
     * legacy's function writes it; a call of another family keeps the view on legacy's functions.
     */
    public static boolean isCheckpointed(WindowLowering.Family family) {
        return layoutOf(family, true) != null;
    }

    /**
     * Whether the live view of window {@code plan}, over rows of {@code input}, refreshes on kernels: every call has a
     * kernel and a checkpoint codec for its frame, no value a call reads is random or waits for a WAL commit, and a rank
     * over rows its input delivers in the window's order keeps the keys of its partition's last row, so they have a
     * fixed-width representation, as an indexed SYMBOL has with its static dictionary.
     */
    public static boolean isRouted(WindowPlan plan, RecordMetadata input, BatchLiveViewWindowFactory stage) {
        for (int i = 0, n = plan.getFunctions().size(); i < n; i++) {
            final FunctionExpression call = plan.getFunctions().getQuick(i);
            final WindowSpec spec = plan.getSpecs().getQuick(i);
            final Layout layout = layoutOf(call, spec, input);
            if (layout == null || !canReplay(spec.getPartitionBy())
                    || layout == Layout.RANK && spec.isOrderDelivered() && !BatchWindowCompiler.canStorePeerKeys(spec, plan.getChild().getOutput())) {
                return false;
            }
            for (int a = 0, m = call.getArgumentCount(); a < m; a++) {
                if (!canReplay(call.argumentAt(a))) {
                    return false;
                }
            }
            if (layout == Layout.LAG && call.getArgumentCount() > 2) {
                final BoundExpression rowValue = call.argumentAt(2);
                // Each projection handles its own run. An observable default must run at its legacy row.
                if (rowValue.isVolatile()) {
                    return false;
                }
            }
            if ((layout == Layout.FIRST || layout == Layout.NTH || layout == Layout.VALUE_ROWS || layout == Layout.VALUE_RANGE)
                    && call.argumentAt(0).isVolatile()) {
                return false;
            }
            final WindowFunction binding = stage.getCallBinding(i);
            if (layout == Layout.CURRENT_VALUE ? !binding.isCheckpointStateless() : !binding.supportsCheckpointState()) {
                return false;
            }
        }
        return true;
    }

    @Override
    public void close() {
        Misc.freeObjList(kernels);
        Misc.freeObjList(rowValues);
        for (int i = 0, n = keyFunctions.size(); i < n; i++) {
            Misc.freeObjList(keyFunctions.getQuick(i));
        }
        keyFunctions.clear();
        Misc.free(inputSlice);
        arguments = Misc.free(arguments);
        Misc.free(timestamps);
    }

    /**
     * Copies a survivor's fixed state and any ring it owns before the old arena is reclaimed.
     */
    public void copyState(int call, long source, long target, GroupByAllocator heap) {
        Vect.memcpy(target, source, getStateSize(call));
        checkpoints.getQuick(call).relocate(source, target, heap);
    }

    /**
     * Writes the state of a partition of call {@code call} at {@code state} as legacy's function of the call writes it.
     */
    public void freeze(int call, LiveViewStatePageWriter sink, long state) {
        checkpoints.getQuick(call).freeze(sink, state);
    }

    public void freezeRing(int call, LiveViewCheckpointRingStateSink sink, long state) {
        ((LiveViewKernelCheckpoint.Ring) checkpoints.getQuick(call)).freezeRing(sink, state);
    }

    public boolean hasRingCheckpoint(int call) {
        return checkpoints.getQuick(call) instanceof LiveViewKernelCheckpoint.Ring;
    }

    public int getCallCount() {
        return kernels.size();
    }

    /**
     * The checkpoint state format version of call {@code call}, legacy's version of the function of the call.
     */
    public int getFormatVersion(int call) {
        return checkpoints.getQuick(call).formatVersion();
    }

    /**
     * The sink that writes the key of a row's partition of call {@code call}, its SYMBOL keys as text, or null without
     * PARTITION BY.
     */
    public @Nullable RecordSink getKeySink(int call) {
        return keySinks.getQuick(call);
    }

    /**
     * The types of the keys of the partitions of call {@code call}, STRING for a SYMBOL key, or null without PARTITION BY.
     */
    public @Nullable ColumnTypes getKeyTypes(int call) {
        return keyTypes.getQuick(call);
    }

    public @Nullable WindowAccumulatorGroup getGroup(int call) {
        return groups == null ? null : groups.getQuick(call);
    }

    /**
     * The bytes of the state of a partition of call {@code call}, 8-byte aligned.
     */
    public int getStateSize(int call) {
        return kernels.getQuick(call).stateSize();
    }

    /**
     * Whether a row with a NULL argument can leave its key absent from the partition map.
     */
    public boolean hasSparsePartitions(int call) {
        return checkpoints.getQuick(call) instanceof LiveViewKernelCheckpointExtremum extremum && extremum.hasSparsePartitions();
    }

    /**
     * Whether an anchor reset materializes an absent partition with its NULL sentinel even on a NULL row.
     */
    public boolean isPartitionCreatedOnReset(int call) {
        return checkpoints.getQuick(call) instanceof LiveViewKernelCheckpointExtremum extremum && extremum.isPartitionCreatedOnReset();
    }

    /**
     * Writes the state of a partition of call {@code call} that no row reached at {@code state}.
     */
    public void initialize(int call, long state) {
        checkpoints.getQuick(call).initialize(kernels.getQuick(call), state);
    }

    /**
     * Whether legacy's function of call {@code call} keeps a dirty set, see {@link LiveViewKernelCheckpoint#isDirtyTracked}.
     */
    public boolean isDirtyTracked(int call) {
        return checkpoints.getQuick(call).isDirtyTracked();
    }

    /**
     * Opens the kernels and the arguments for an opening of the view's stage over the batches of {@code symbols}, see
     * {@link WindowKernel#open}.
     */
    public void open(SymbolTableSource symbols, SqlExecutionContext executionContext) throws SqlException {
        if (arguments != null) {
            arguments.open(symbols, executionContext);
        }
        if (timestampIndex >= 0) {
            final MemoryTracker nextTracker = executionContext.getMemoryTracker();
            if (timestampTracker != nextTracker) {
                timestamps.close();
                timestampTracker = nextTracker;
            }
            timestamps.setMemoryTracker(nextTracker);
            timestamps.reopen();
        }
        for (int i = 0, n = kernels.size(); i < n; i++) {
            kernels.getQuick(i).open(executionContext);
            final WindowRowValue rowValue = rowValues.getQuick(i);
            if (rowValue != null) {
                rowValue.open(symbols, executionContext, rowValue.isFallibleDefault());
            }
        }
    }

    /**
     * Prepares the arguments and designated timestamps for {@code rowCount} rows starting at {@code rowLo}.
     * Returns the number of rows ready to fold. If an argument failed, {@link #raise} reports its error.
     */
    public int prepare(BatchView input, int rowLo, int rowCount) {
        if (rowLo > 0) {
            inputSlice.slice(input, rowLo, rowCount);
            input = inputSlice;
        }
        batch.input = input;
        final int stop = arguments != null ? arguments.prepareRows(input, rowCount) : rowCount;
        if (timestampIndex >= 0) {
            final ColumnView column = input.getColumn(timestampIndex);
            if (column.getLayout() == ColumnView.LAYOUT_UNREAD) {
                throw ColumnView.unreadColumnError();
            }
            timestampsAddress = column.contiguousAddress(3);
            if (timestampsAddress == 0) {
                timestamps.clear();
                // Earlier calls can still read the row on which a sibling's argument failed.
                final int rows = stop < rowCount ? stop + 1 : stop;
                timestamps.ensureCapacity(rows);
                timestamps.setPos(rows);
                timestampsAddress = timestamps.getAddress();
                final long data = column.getDataAddress();
                for (int row = 0; row < rows; row++) {
                    Unsafe.putLong(timestampsAddress + ((long) row << 3), Unsafe.getLong(data + (column.mappedRow(row) << 3)));
                }
            }
        }
        return stop;
    }

    /**
     * The first call whose prepared argument failed at the given row.
     */
    public int firstArgumentFailure(int row) {
        return arguments.firstFailure(row) / BatchWindowCompiler.ARGUMENTS;
    }

    /**
     * Raises the failure of the argument at row {@code row}, see {@link #prepare}.
     */
    public void raise(int row) {
        assert arguments != null;
        arguments.raise(row);
    }

    /**
     * Whether the binding reads its partition key before the current row's value.
     */
    public boolean readsKeyBeforeValue(int call) {
        final WindowKernel kernel = kernels.getQuick(call);
        return kernel instanceof WindowValueKernels.Value
                || kernel instanceof WindowLagKernel
                || kernel instanceof WindowLagKernel.FixedRing
                || kernel instanceof WindowFrameKernels.Extremum
                || kernel instanceof WindowFrameKernels.LiveViewRowsExtremum
                || kernel instanceof WindowDecimalKernels.Accumulate
                || kernel instanceof WindowFrameKernels.Accumulate accumulate && accumulate.readsKeyBeforeValue();
    }

    /**
     * Raises the error at the first uncompleted row of the call's last stream.
     */
    public void raiseKernelFailure(int call) {
        final WindowRowValue rowValue = rowValues.getQuick(call);
        if (rowValue != null && rowValue.isFallibleDefault()) {
            rowValue.raise();
        }
        kernels.getQuick(call).raise();
    }

    /**
     * Frees what the kernels and the arguments keep between the openings of the view's stage, see
     * {@link WindowKernel#release}; the state of the partitions is the stage's, which keeps it.
     */
    public Throwable release(Throwable failure) {
        return release(failure, false);
    }

    public Throwable release(Throwable failure, boolean retainScratch) {
        for (int i = 0, n = kernels.size(); i < n; i++) {
            kernels.getQuick(i).release();
            final WindowRowValue rowValue = rowValues.getQuick(i);
            if (rowValue != null) {
                failure = rowValue.release(failure);
            }
        }
        if (arguments != null) {
            failure = arguments.release(failure, retainScratch);
        }
        batch.input = null;
        batch.heap = null;
        batch.rowValue = null;
        failure = inputSlice.release(retainScratch, failure);
        if (!retainScratch) {
            failure = Misc.freeBestEffort(failure, timestamps);
            timestampTracker = null;
        }
        return failure;
    }

    /**
     * Resets the state of a partition of call {@code call} at {@code state} as legacy's function of the call resets it
     * when the anchor of the partition's key changes.
     */
    public void reset(int call, long state) {
        checkpoints.getQuick(call).reset(state);
    }

    /**
     * Reads a state page of call {@code call}, which legacy's function of the call or {@link #freeze} wrote, into the
     * state at {@code state}, and returns the offset after the page's bytes.
     */
    public long restore(int call, LiveViewStatePageReader source, long offset, long state, GroupByAllocator heap) {
        return checkpoints.getQuick(call).restore(source, offset, state, heap);
    }

    public void restoreRing(int call, LiveViewCheckpointRingStateSource source, long state, GroupByAllocator heap) {
        ((LiveViewKernelCheckpoint.Ring) checkpoints.getQuick(call)).restoreRing(source, state, heap);
    }

    /**
     * LAG's legacy partition map keeps expired keys and resets them when their anchor is seen again.
     */
    public boolean retainsExpiredPartitions(int call) {
        return checkpoints.getQuick(call) instanceof LiveViewKernelCheckpointLag;
    }

    /**
     * Folds {@code count} rows from row {@code inputRow} of the prepared batch on, in order, into the partitions of call
     * {@code call}: the address of the state of each row's partition is at {@code states}, a long each, and the call's
     * result of each row goes to {@code output}, one fixed-width value each. Returns the number of rows completed.
     */
    public int stream(int call, int inputRow, int count, long states, long output, int projectionLo, @Nullable GroupByAllocator heap) {
        batch.count = count;
        batch.rowValue = rowValues.getQuick(call);
        if (batch.rowValue != null) {
            batch.rowValue.of(batch.input);
        }
        batch.heap = heap;
        batch.inputLo = inputRow;
        batch.states = states;
        batch.values = arguments != null ? arguments.values(slot(call, 0), inputRow) : 0;
        batch.secondValues = arguments != null ? arguments.values(slot(call, 1), inputRow) : 0;
        batch.timestamps = timestampIndex >= 0 ? timestampsAddress + ((long) inputRow << 3) : 0;
        final WindowKernel kernel = kernels.getQuick(call);
        final WindowAccumulatorGroup group = getGroup(call);
        final int completed = group == null ? kernel.stream(batch, output) : group.stream(batch, output, projectionLo);
        if (batch.rowValue != null && batch.rowValue.isFallibleDefault()) {
            return Math.min(completed, batch.rowValue.resolve() - inputRow);
        }
        return completed;
    }

    /**
     * Writes the result if legacy leaves this partition absent after this row.
     */
    public boolean writeAbsentPartition(int call, int row, long output) {
        return ((LiveViewKernelCheckpointExtremum) checkpoints.getQuick(call)).writeAbsentPartition(arguments, slot(call, 0), row, output);
    }

    /**
     * Hands the PARTITION BY functions of call {@code call} to the owner of its state, which frees them; null without
     * PARTITION BY.
     */
    public @Nullable ObjList<Function> takeKeyFunctions(int call) {
        final ObjList<Function> functions = keyFunctions.getQuick(call);
        keyFunctions.setQuick(call, null);
        return functions;
    }

    /**
     * The kernels of the calls of {@code plan}, a window {@link #isRouted} accepts, over the rows of {@code input}.
     */
    public static LiveViewWindowKernels compile(CairoConfiguration configuration, WindowPlan plan, RecordMetadata input, ExecutionScope scope)
            throws SqlException {
        final OutputSchema schema = plan.getChild().getOutput();
        final ObjList<FunctionExpression> calls = plan.getFunctions();
        final LiveViewWindowKernels kernels = new LiveViewWindowKernels(calls.size(), input.getColumnCount());
        final ObjList<BoundExpression> argumentExpressions = new ObjList<>(BatchWindowCompiler.ARGUMENTS * calls.size());
        final IntList argumentTypes = new IntList(BatchWindowCompiler.ARGUMENTS * calls.size());
        boolean hasArguments = false;
        try {
            for (int i = 0, n = calls.size(); i < n; i++) {
                final FunctionExpression call = calls.getQuick(i);
                final WindowSpec spec = plan.getSpecs().getQuick(i);
                final WindowKernel kernel = kernelOf(call, spec, schema, input, scope);
                kernels.kernels.add(kernel);
                final Layout layout = layoutOf(call, spec, input);
                assert layout != null;
                kernels.checkpoints.add(layout == Layout.CURRENT_VALUE ? null : layout.checkpoint(kernel));
                final WindowRowValue rowValue = WindowRowValue.of(call, kernel, plan, schema, input, scope);
                kernels.rowValues.add(rowValue);
                if (kernel.readsTimestamps()) {
                    kernels.timestampIndex = input.getTimestampIndex();
                }
                for (int a = 0; a < BatchWindowCompiler.ARGUMENTS; a++) {
                    final int type = rowValue != null && rowValue.isCapture() ? ColumnType.UNDEFINED : BatchWindowCompiler.argumentType(call, a);
                    argumentTypes.add(type);
                    argumentExpressions.add(type != ColumnType.UNDEFINED ? call.argumentAt(BatchWindowCompiler.argumentPosition(call, a)) : null);
                    hasArguments |= type != ColumnType.UNDEFINED;
                }
                final ObjList<BoundExpression> partitionBy = spec.getPartitionBy();
                if (layout == Layout.CURRENT_VALUE || partitionBy.size() == 0) {
                    kernels.keyFunctions.add(null);
                    kernels.keyTypes.add(null);
                    kernels.keySinks.add(null);
                    continue;
                }
                final ObjList<Function> functions = new ObjList<>(partitionBy.size());
                kernels.keyFunctions.add(functions);
                final ArrayColumnTypes types = new ArrayColumnTypes();
                final BitSet symbolsAsText = new BitSet();
                for (int k = 0, m = partitionBy.size(); k < m; k++) {
                    final Function function = scope.getFunctionInstantiator().instantiateBatchExpression(partitionBy.getQuick(k), schema, input, scope.getExecutionContext(), null);
                    functions.add(function);
                    if (ColumnType.isSymbol(function.getType())) {
                        symbolsAsText.set(k);
                        types.add(ColumnType.STRING);
                    } else {
                        types.add(function.getType());
                    }
                }
                final EntityColumnFilter columns = new EntityColumnFilter();
                columns.of(functions.size());
                kernels.keyTypes.add(types);
                kernels.keySinks.add(RecordSinkFactory.getInstance(configuration, scope.getAssembler(), types, columns, symbolsAsText));
            }
            // Every projection keeps its codec and logical root. Projections of a shared arithmetic state serialize
            // identical scalar words (or, for a bounded sum, identical ring slots) under their own identities.
            // Each live-view root must restore the complete shared state from its own payload.
            kernels.groups = WindowAccumulatorGroup.compile(plan, kernels.kernels);
            if (kernels.groups != null) {
                for (int i = 0; i < calls.size(); i++) {
                    final WindowAccumulatorGroup group = kernels.groups.getQuick(i);
                    if (group != null && group.getContributorCall() != i) {
                        for (int a = 0; a < BatchWindowCompiler.ARGUMENTS; a++) {
                            final int slot = slot(i, a);
                            argumentExpressions.setQuick(slot, null);
                            argumentTypes.setQuick(slot, ColumnType.UNDEFINED);
                        }
                    }
                }
            }
            if (hasArguments) {
                kernels.arguments = new AggregateArguments(argumentExpressions, argumentTypes, false, schema, input, scope.getFunctionInstantiator(),
                        scope.getExecutionContext());
            }
            return kernels;
        } catch (Throwable th) {
            Misc.free(kernels, th);
            throw th;
        }
    }

    private static boolean canReplay(BoundExpression value) {
        return (value.getFunctionFlags() & BoundExpression.RANDOM) == 0 && !SqlExecutionRequirements.requiresLiveWalProgress(value);
    }

    private static boolean canReplay(ObjList<BoundExpression> values) {
        for (int i = 0, n = values.size(); i < n; i++) {
            if (!canReplay(values.getQuick(i))) {
                return false;
            }
        }
        return true;
    }

    // The legacy DOUBLE MAX deque compares signed zeros when inserting but equates them when evicting.
    // Magnitudes and integer columns widened to DOUBLE can only supply +0.0.
    private static boolean hasCanonicalDoubleZero(BoundExpression arg) {
        if (!(arg instanceof FunctionExpression function) || function.getDataType() != ColumnType.DOUBLE) {
            return false;
        }
        return switch (function.getOverload().getScalarLowering()) {
            case ABS_DOUBLE -> true;
            case CAST -> function.argumentAt(0) instanceof ColumnExpression column && switch (column.getDataType()) {
                case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG -> true;
                default -> false;
            };
            case null, default -> false;
        };
    }

    /**
     * The kernel of {@code call}, of a family with a checkpoint layout, in the window of {@code spec} over rows of
     * {@code base}, which {@code schema} describes.
     */
    private static WindowKernel kernelOf(FunctionExpression call, WindowSpec spec, OutputSchema schema, RecordMetadata base, ExecutionScope scope)
            throws SqlException {
        final WindowLowering.Family family = call.getOverload().getWindowLowering();
        assert family != null : call.getSignature();
        final LongList parameters = BatchWindowCompiler.nativeParameters(call, spec, schema, base, scope);
        final WindowFrame frame = WindowFrame.of(spec, base.getTimestampType());
        final int type = call.getDataType();
        final boolean isPartitioned = spec.getPartitionBy().size() > 0;
        return switch (family) {
            case AVG -> BatchWindowCompiler.isDecimal(call)
                    ? WindowDecimalKernels.accumulate(call.getArgumentCount() > 1 ? WindowDecimalKernels.AVG_RESCALE : WindowDecimalKernels.AVG,
                    BatchWindowCompiler.argumentType(call, 0), type, frame, call.argumentAt(0).getPosition())
                    : WindowFrameKernels.aggregate(WindowFrameKernels.AVG, ColumnType.DOUBLE, frame, isPartitioned);
            case CORR -> WindowFrameKernels.aggregate(WindowFrameKernels.CORR, ColumnType.DOUBLE, frame, isPartitioned);
            case COUNT ->
                    WindowFrameKernels.aggregate(WindowFrameKernels.COUNT, BatchWindowCompiler.argumentType(call, 0), frame, isPartitioned);
            case COVAR_POP ->
                    WindowFrameKernels.aggregate(WindowFrameKernels.COVAR_POP, ColumnType.DOUBLE, frame, isPartitioned);
            case COVAR_SAMP ->
                    WindowFrameKernels.aggregate(WindowFrameKernels.COVAR_SAMP, ColumnType.DOUBLE, frame, isPartitioned);
            case DENSE_RANK, RANK ->
                    new WindowRankingKernels.Rank(family == WindowLowering.Family.DENSE_RANK, spec.getOrderByColumnIds().size() == 0 ? null
                            // legacy's unpartitioned streamed rank compares the bytes of the keys, its partitioned one compiles a comparator
                            : new WindowPeerKeys(BatchWindowCompiler.orderColumns(spec, schema), base, !isPartitioned));
            case EMA, VWEMA ->
                    new WindowEmaKernel(family == WindowLowering.Family.VWEMA, Double.longBitsToDouble(parameters.getQuick(0)), parameters.getQuick(1));
            case FIRST_VALUE -> WindowValueKernels.of(WindowValueKernels.FIRST, type, frame, 0, isPartitioned);
            case KSUM -> WindowFrameKernels.aggregate(WindowFrameKernels.KSUM, ColumnType.DOUBLE, frame, isPartitioned);
            case LAG -> WindowLagKernel.forLiveView(type, parameters.getQuick(0), spec.isIgnoreNulls());
            case LAST_VALUE -> WindowValueKernels.of(WindowValueKernels.LAST, type, frame, 0, isPartitioned);
            case MAX, MIN -> frame.isBoundedPrecedingRows()
                    ? WindowFrameKernels.liveViewRowsExtremum(family == WindowLowering.Family.MAX, type, frame)
                    : WindowFrameKernels.extremum(family == WindowLowering.Family.MAX, type, frame);
            case NTH_VALUE ->
                    WindowValueKernels.of(WindowValueKernels.NTH, type, frame, parameters.getQuick(0), isPartitioned);
            case ROW_NUMBER -> new WindowRankingKernels.RowNumber();
            case STDDEV_POP ->
                    WindowFrameKernels.aggregate(WindowFrameKernels.STDDEV_POP, ColumnType.DOUBLE, frame, isPartitioned);
            case STDDEV_SAMP ->
                    WindowFrameKernels.aggregate(WindowFrameKernels.STDDEV_SAMP, ColumnType.DOUBLE, frame, isPartitioned);
            case SUM -> BatchWindowCompiler.isDecimal(call)
                    ? WindowDecimalKernels.accumulate(WindowDecimalKernels.SUM, BatchWindowCompiler.argumentType(call, 0), type, frame, call.argumentAt(0).getPosition())
                    : WindowFrameKernels.aggregate(WindowFrameKernels.SUM, ColumnType.DOUBLE, frame, isPartitioned);
            case VAR_POP ->
                    WindowFrameKernels.aggregate(WindowFrameKernels.VAR_POP, ColumnType.DOUBLE, frame, isPartitioned);
            case VAR_SAMP ->
                    WindowFrameKernels.aggregate(WindowFrameKernels.VAR_SAMP, ColumnType.DOUBLE, frame, isPartitioned);
            case CADENCE, CUME_DIST, LEAD, LTTB, M4, MINMAX, MULTI_PERCENTILE_CONT, MULTI_PERCENTILE_DISC, NTILE,
                 PERCENTILE_CONT,
                 PERCENTILE_DISC, PERCENT_RANK, SDT, UNIFORM ->
                    throw new AssertionError("no checkpoint layout of " + call.getSignature());
        };
    }

    /**
     * Returns the legacy checkpoint layout for this call and frame, or null when the view needs its bound function.
     */
    private static @Nullable Layout layoutOf(FunctionExpression call, WindowSpec spec, RecordMetadata input) {
        final WindowLowering.Family family = call.getOverload().getWindowLowering();
        if (family == null) {
            return null;
        }
        final int argType = call.getArgumentCount() > 0 ? call.getOverload().getArgType(0) : ColumnType.UNDEFINED;
        final WindowFrame frame = WindowFrame.of(spec, input.getTimestampType());
        if (family == WindowLowering.Family.MAX || family == WindowLowering.Family.MIN) {
            final boolean isSupportedType = argType == ColumnType.LONG || argType == ColumnType.DATE
                    || argType == ColumnType.TIMESTAMP || argType == ColumnType.DECIMAL
                    || argType == ColumnType.DOUBLE;
            if (!isSupportedType) {
                return null;
            }
            if (frame.isBoundedPrecedingRange()) {
                if (argType == ColumnType.DOUBLE && family == WindowLowering.Family.MAX && !hasCanonicalDoubleZero(call.argumentAt(0))) {
                    return Layout.RANGE_DOUBLE_MAX;
                }
                return Layout.RANGE_EXTREMUM;
            }
            if (frame.isBoundedPrecedingRows() && !frame.isAnchored && frame.lo >= -Integer.MAX_VALUE) {
                return Layout.ROWS_EXTREMUM;
            }
            return frame.lo == Long.MIN_VALUE && frame.hi == 0 ? Layout.EXTREMUM : null;
        }
        if (family == WindowLowering.Family.LAG && !hasLagCheckpoint(call)) {
            return null;
        }
        if (family == WindowLowering.Family.FIRST_VALUE || family == WindowLowering.Family.NTH_VALUE || family == WindowLowering.Family.LAST_VALUE) {
            if (family == WindowLowering.Family.LAST_VALUE && WindowValueKernels.isCurrentLastValue(frame)) {
                return Layout.CURRENT_VALUE;
            }
            final int tag = ColumnType.tagOf(call.argumentAt(0).getDataType());
            final boolean compatibleValue = switch (argType) {
                case ColumnType.DATE, ColumnType.TIMESTAMP -> tag == argType;
                case ColumnType.DOUBLE ->
                        tag == ColumnType.DOUBLE || tag == ColumnType.FLOAT || tag == ColumnType.STRING || tag == ColumnType.VARCHAR;
                case ColumnType.LONG ->
                        tag == ColumnType.LONG || tag == ColumnType.INT || tag == ColumnType.SHORT || tag == ColumnType.BYTE || tag == ColumnType.CHAR;
                case ColumnType.DECIMAL -> ColumnType.isDecimalType(tag);
                default -> false;
            };
            if (!compatibleValue) {
                return null;
            }
            if (family != WindowLowering.Family.LAST_VALUE && WindowValueKernels.isRunningValue(frame)) {
                return family == WindowLowering.Family.FIRST_VALUE ? Layout.FIRST : Layout.NTH;
            }
            if (frame.isPrecedingRange() && (!frame.isIgnoreNulls || family != WindowLowering.Family.NTH_VALUE)) {
                return Layout.VALUE_RANGE;
            }
            if (frame.isAnchored) {
                return null;
            }
            if (family == WindowLowering.Family.LAST_VALUE && !frame.isIgnoreNulls) {
                return WindowValueKernels.isDelayedLastValue(frame) ? Layout.VALUE_ROWS : null;
            }
            return frame.isBoundedPrecedingRows() && frame.lo >= -Integer.MAX_VALUE ? Layout.VALUE_ROWS : null;
        }
        final boolean decimalAggregate = argType == ColumnType.DECIMAL && (family == WindowLowering.Family.SUM || family == WindowLowering.Family.AVG)
                && ColumnType.isDecimalType(ColumnType.tagOf(call.argumentAt(0).getDataType()));
        if (frame.isPrecedingRows() && !frame.isAnchored) {
            // These ROWS bindings retain partitions across a frontier sweep.
            if (family == WindowLowering.Family.COUNT && call.getArgumentCount() == 0) {
                return Layout.ROWS_COUNT_STAR;
            }
            final long ringBound = frame.lo != Long.MIN_VALUE ? frame.lo : frame.hi;
            if (ringBound >= -Integer.MAX_VALUE) {
                if (family == WindowLowering.Family.COUNT) {
                    return Layout.ROWS_RING;
                }
                if ((family == WindowLowering.Family.SUM || family == WindowLowering.Family.AVG || family == WindowLowering.Family.KSUM) && argType == ColumnType.DOUBLE) {
                    return Layout.ROWS_RING;
                }
                if (decimalAggregate) {
                    return Layout.ROWS_DECIMAL;
                }
            }
        }
        if (frame.isPrecedingRange()) {
            if (family == WindowLowering.Family.COUNT) {
                return Layout.RANGE_COUNT;
            }
            if ((family == WindowLowering.Family.SUM || family == WindowLowering.Family.AVG) && argType == ColumnType.DOUBLE) {
                return Layout.RANGE_SUM;
            }
            if (decimalAggregate) {
                return Layout.RANGE_DECIMAL;
            }
        }
        if (argType == ColumnType.DECIMAL && (family == WindowLowering.Family.SUM || family == WindowLowering.Family.AVG)) {
            return frame.lo == Long.MIN_VALUE && frame.hi == 0 ? Layout.DECIMAL_SUM : null;
        }
        return layoutOf(family, frame.lo == Long.MIN_VALUE && frame.hi == 0);
    }

    private static boolean hasLagCheckpoint(FunctionExpression call) {
        if (call.getArgumentCount() > 1) {
            if (!(call.argumentAt(1) instanceof ConstantExpression offset)) {
                return false;
            }
            final long lagOffset = offset.getLong();
            if (lagOffset < 1 || lagOffset > Integer.MAX_VALUE) {
                return false;
            }
        }
        // Matches every BaseLagOverPartitionFunction type that supports checkpoint state.
        return switch (ColumnType.tagOf(call.getDataType())) {
            case ColumnType.LONG, ColumnType.DOUBLE, ColumnType.DATE, ColumnType.TIMESTAMP,
                 ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32, ColumnType.DECIMAL64 -> true;
            default -> false;
        };
    }

    /**
     * The checkpoint layout for {@code family}, see {@link #layoutOf(FunctionExpression,
     * WindowSpec, RecordMetadata)}; {@code isRunning}: the frame starts at the partition's first row and ends at the
     * current one. The frame aggregates keep legacy's field order except for covariances, which keep the
     * means first; a moving average keeps its value, then the volume-weighted denominator, the flag that a row set them
     * and the previous row's timestamp.
     */
    private static @Nullable Layout layoutOf(WindowLowering.Family family, boolean isRunning) {
        return switch (family) {
            case DENSE_RANK, RANK -> Layout.RANK;
            case FIRST_VALUE -> Layout.FIRST;
            case NTH_VALUE -> Layout.NTH;
            case LAST_VALUE -> Layout.CURRENT_VALUE;
            case ROW_NUMBER -> Layout.ROW_NUMBER;
            case LAG -> Layout.LAG;
            case MAX, MIN -> isRunning ? Layout.EXTREMUM : null;
            case COUNT -> isRunning ? Layout.COUNT : null;
            case AVG, SUM -> isRunning ? Layout.SUM : null;
            case KSUM, STDDEV_POP, STDDEV_SAMP, VAR_POP, VAR_SAMP -> isRunning ? Layout.MOMENTS : null;
            case CORR, COVAR_POP, COVAR_SAMP -> isRunning ? Layout.BIVARIATE : null;
            case EMA -> Layout.EMA;
            case VWEMA -> Layout.VWEMA;
            case CADENCE, CUME_DIST, LEAD, LTTB, M4, MINMAX,
                 MULTI_PERCENTILE_CONT, MULTI_PERCENTILE_DISC, NTILE, PERCENTILE_CONT, PERCENTILE_DISC,
                 PERCENT_RANK, SDT, UNIFORM -> null;
        };
    }

    private static int slot(int call, int index) {
        return BatchWindowCompiler.ARGUMENTS * call + index;
    }

    private enum Layout {
        ROW_NUMBER(false, 0),
        COUNT(true, 0),
        SUM(true, 0, 1),
        DECIMAL_SUM(true),
        MOMENTS(true, 0, 1, 2),
        BIVARIATE(false, 0, 2, 1, 3, 4, 5),
        EMA(true, 0, 3, 2),
        VWEMA(true, 0, 1, 3, 2),
        RANK(false),
        ROWS_RING(false),
        ROWS_DECIMAL(false),
        ROWS_EXTREMUM(false),
        ROWS_COUNT_STAR(false, 0),
        RANGE_COUNT(true),
        RANGE_SUM(true),
        RANGE_DECIMAL(true),
        RANGE_EXTREMUM(true),
        RANGE_DOUBLE_MAX(true),
        LAG(false),
        VALUE_ROWS(false),
        VALUE_RANGE(true),
        CURRENT_VALUE(false),
        FIRST(true),
        NTH(true),
        EXTREMUM(true);

        private final boolean tracksDirtyPartitions;
        private final int[] words;

        Layout(boolean tracksDirtyPartitions, int... words) {
            this.tracksDirtyPartitions = tracksDirtyPartitions;
            this.words = words;
        }

        LiveViewKernelCheckpoint checkpoint(WindowKernel kernel) {
            if (this == ROWS_DECIMAL) {
                return new LiveViewKernelCheckpointRows((WindowDecimalKernels.Accumulate) kernel);
            }
            if (this == ROWS_RING) {
                return new LiveViewKernelCheckpointRows((WindowFrameKernels.Accumulate) kernel);
            }
            if (this == ROWS_EXTREMUM) {
                return new LiveViewKernelCheckpointRowsExtremum((WindowFrameKernels.LiveViewRowsExtremum) kernel);
            }
            if (this == RANGE_EXTREMUM || this == RANGE_DOUBLE_MAX) {
                return new LiveViewKernelCheckpointRangeExtremum((WindowFrameKernels.Extremum) kernel, this == RANGE_DOUBLE_MAX);
            }
            if (this == VALUE_RANGE) {
                return new LiveViewKernelCheckpointRange.Positional((WindowValueKernels.Value) kernel);
            }
            if (this == RANGE_DECIMAL) {
                return new LiveViewKernelCheckpointRange.Aggregate((WindowDecimalKernels.Accumulate) kernel);
            }
            if (this == RANGE_COUNT || this == RANGE_SUM) {
                return new LiveViewKernelCheckpointRange.Aggregate((WindowFrameKernels.Accumulate) kernel, this == RANGE_SUM);
            }
            if (this == VALUE_ROWS) {
                return new LiveViewKernelCheckpointValueRows(kernel);
            }
            if (this == LAG) {
                return new LiveViewKernelCheckpointLag((WindowLagKernel.FixedRing) kernel);
            }
            if (this == DECIMAL_SUM) {
                return new LiveViewKernelCheckpointDecimal((WindowDecimalKernels.Accumulate) kernel);
            }
            if (this == FIRST) {
                return new LiveViewKernelCheckpointFirst((WindowValueKernels.RunningValue) kernel);
            }
            if (this == NTH) {
                return new LiveViewKernelCheckpointNth((WindowValueKernels.RunningValue) kernel);
            }
            if (this == EXTREMUM) {
                return new LiveViewKernelCheckpointExtremum((WindowFrameKernels.Extremum) kernel);
            }
            if (this == RANK) {
                return new LiveViewKernelCheckpointRank((WindowRankingKernels.Rank) kernel);
            }
            return new LiveViewKernelCheckpointWords(kernel, tracksDirtyPartitions, words);
        }
    }
}
