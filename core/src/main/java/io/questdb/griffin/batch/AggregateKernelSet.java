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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.map.MapRecord;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.map.MapValueMergeFunction;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.AggregateKernels;
import io.questdb.griffin.engine.functions.memoization.MemoizerFunction;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

/**
 * The kernels of the aggregate calls of one aggregation and the states of a group: each kernel's state at its offset,
 * packed one after another as legacy packs the values of its functions, and every store keeps them in the group's
 * value, see {@link #stateOf}. The set owns the heap of the groups' variable-size states, the arguments of its calls
 * and the scratch of a batch, and updates the groups of a batch's rows once the store has looked up the group of each
 * row and the arguments are computed, so no update of a batch waits. It merges groups of two maps of a store, as
 * legacy's updater merges map values.
 * <p>
 * A batch's update and a merge read the states at the addresses the store listed while it looked the groups up, which
 * a map that grows since moves; the store looks those groups up again before, see {@link GroupStore.KeyedGroups}.
 * <p>
 * An update fails at the first row whose failed input a kernel reads, in row order and, at a row, in call order, as
 * legacy's functions read their arguments row by row: the rows before it update their groups. A failed value that no
 * kernel reads, of an argument that its kernel reads at some rows only, fails nothing, see
 * {@link AggregateKernel#isDemanded}. A kernel whose first argument is computed for the rows its demand pass lists,
 * see {@link AggregateArguments#isDemandPass}, updates the groups of a batch by its pass before the other kernels do.
 * An aggregation whose arguments are computed for one row at a time updates its groups row by row instead, see
 * {@link AggregateRowUpdate}.
 */
final class AggregateKernelSet implements QuietCloseable, MapValueMergeFunction {
    // the rows of a block of a reduce of recurrent kernels, see AggregateKernel.isRecurrent: few enough that the
    // processor holds the loops of several kernels in flight
    private static final int RECURRENCE_BLOCK_ROWS = 16;
    private static final int FILTER_SCRATCH_SIZE = BatchRuntime.BATCH_ROW_COUNT * (Long.BYTES + Integer.BYTES);
    // the rows of the slices of a batch whose arguments the kernels compute at a time, see getSliceRows
    private final EmittedBatches argumentBatches = new EmittedBatches();
    private final @Nullable AggregateArguments arguments;
    // The byte recording that a FILTER accepted a row of the group, or -1 for an unfiltered call.
    private final @Nullable IntList filterOffsets;
    private final DirectIntList firstRows;
    // an argument computes text or arrays, which size the slices of a batch, see getSliceRows
    private final boolean hasVariableSizeArguments;
    private final StateHeap heap;
    private final ObjList<AggregateKernel> kernels;
    private final int mapValueSize;
    // A merge reads no input arguments. A folded SYMBOL keeps the same key and text in every worker.
    private final @Nullable SymbolTable[] mergeResultSymbols;
    // the states of the groups whose merge waits for a batch, see mergeLater, and the map rows of their sources
    private final DirectLongList mergeDestinations = new DirectLongList(0, MemoryTag.NATIVE_GROUP_BY_FUNCTION, true);
    private final DirectLongList mergeSourceRows = new DirectLongList(0, MemoryTag.NATIVE_GROUP_BY_FUNCTION, true);
    private final DirectLongList mergeSources = new DirectLongList(0, MemoryTag.NATIVE_GROUP_BY_FUNCTION, true);
    private final IntList offsets = new IntList();
    // the kernels that reduce a block of rows in turn, see reduceRows, and their inputs of the prepared batch
    private final IntList recurrentKernels = new IntList();
    private final LongList recurrentValues = new LongList();
    private final @Nullable AggregateRowUpdate rowUpdate;
    private final DirectLongList rowStates;
    // the set as a writer of batches, of the computed text and arrays of its slices, in the budget of an open execution
    // under a memory limit: the sets of the drivers of a parallel aggregation share the batches' part of the limit
    private final QueryBudget.Handle sliceWriter = new QueryBudget.Handle(QueryBudget.Kind.BATCH_WRITERS);
    private final int scratchSize;
    private final int stateSize;
    private final boolean updatesBooleansInOrder;
    // the row of the earliest failed input a kernel reads that an update found since the batch was prepared, and its
    // failure, which raise() raises, or null; kept as found, as the demand pass of the next grouping set computes the
    // inputs it lists again
    private int failedRow;
    private RuntimeException failure;
    private boolean hasRowCount;
    private boolean updatesExisting;
    // the ordinal of the grouping set whose groups the store looks up, an INT, which a kernel that reads no argument reads
    private long groupingSet;
    // The destination address for each row of a filtered call followed by the indices that first matched their group.
    private long filterScratch;
    private long scratch;
    // A reusable slice of the physical input, including the bucket column a SAMPLE BY appends.
    private @Nullable BatchView slice;
    private MemoryTracker tracker;

    /**
     * The kernels of the aggregate calls of {@code plan} over rows of {@code input}, which the plan's input describes;
     * the caller frees them with {@link #close()}. {@code computesArguments}: the aggregation computes the arguments of
     * its rows, which a merge of partial states, which reads no argument, does not. {@code useRowIds}: the tokens of the rows, which kernels that
     * keep a value by its place compare, are the ids the rows carry, see {@link BatchView#getRowId}, as the partial
     * states of a parallel aggregation compare them; otherwise their places in the aggregation's input. {@code saved}:
     * the memoizers of the computed keys, which the memoizers of the arguments join, of an aggregation that computes its
     * arguments for one row at a time, see {@link AggregateRowUpdate}, or null.
     */
    AggregateKernelSet(CairoConfiguration configuration, GroupingPlan plan, RecordMetadata input, FunctionInstantiator instantiator,
                       SqlExecutionContext context, boolean computesArguments, boolean useRowIds, @Nullable ObjList<MemoizerFunction> saved)
            throws SqlException {
        this(configuration, plan.getAggregates(), plan, plan.getChild().getOutput(), input, instantiator, context, computesArguments, useRowIds, saved);
    }

    /**
     * The kernels of the aggregate calls of a WINDOW JOIN step, {@code calls}, over rows of {@code input}, which
     * {@code schema} describes, the joined rows of a window; the caller frees them with {@link #close()}. With {@code saved}, they
     * compute the arguments for each joined row as they update it. Otherwise a batch computes its arguments ahead.
     */
    AggregateKernelSet(CairoConfiguration configuration, ObjList<FunctionExpression> calls, OutputSchema schema, RecordMetadata input,
                       FunctionInstantiator instantiator, SqlExecutionContext context, @Nullable ObjList<MemoizerFunction> saved) throws SqlException {
        this(configuration, calls, null, schema, input, instantiator, context, true, false, saved);
    }

    private AggregateKernelSet(CairoConfiguration configuration, ObjList<FunctionExpression> calls, @Nullable GroupingPlan plan, OutputSchema schema,
                               RecordMetadata input, FunctionInstantiator instantiator, SqlExecutionContext context, boolean computesArguments,
                               boolean useRowIds, @Nullable ObjList<MemoizerFunction> saved) throws SqlException {
        // A keyless merger only emits its single result. The partials do all row updates.
        final int scratchRows = !computesArguments && plan instanceof AggregatePlan aggregate && aggregate.isSingleGroup()
                ? 1 : BatchRuntime.BATCH_ROW_COUNT;
        firstRows = new DirectIntList(scratchRows, MemoryTag.NATIVE_GROUP_BY_FUNCTION, true);
        rowStates = new DirectLongList(scratchRows, MemoryTag.NATIVE_GROUP_BY_FUNCTION, true);
        updatesBooleansInOrder = computesArguments && saved == null && plan != null && BatchAggregateCompiler.updatesBooleansInOrder(plan);
        kernels = new ObjList<>(calls.size());
        heap = new StateHeap(configuration);
        int stateSize = 0;
        int mapValueSize = 0;
        IntList filterOffsets = null;
        SymbolTable[] mergeResultSymbols = null;
        ObjList<FunctionExpression> physicalCalls = calls;
        AggregateArguments arguments = null;
        try {
            for (int i = 0, n = calls.size(); i < n; i++) {
                final FunctionExpression call = calls.getQuick(i);
                final FunctionExpression base = call.withoutAggregateFilters();
                FunctionExpression physical = base;
                if (base != call && AggregateFilters.canMask(call, plan)) {
                    final ExpressionPlanData planData = instantiator.getBatchPlanData();
                    // the node keeps the call, so that every build evaluates the same expression
                    physical = planData != null ? planData.maskedCall(call, base) : AggregateFilters.masked(call, base);
                    if (physicalCalls == calls) {
                        physicalCalls = new ObjList<>(calls);
                    }
                    physicalCalls.setQuick(i, physical);
                }
                final AggregateKernel kernel = BatchAggregateCompiler.compile(physical, plan, schema, input, instantiator, context, heap);
                // a kernel finishes its groups into the output buffer of its call
                assert ColumnType.tagOf(kernel.resultType()) == ColumnType.tagOf(call.getDataType()) : call.getSignature();
                kernels.add(kernel);
                if (!computesArguments && ColumnType.isSymbol(call.getDataType()) && base.getArgumentCount() > 0
                        && base.argumentAt(0) instanceof ConstantExpression constant && ColumnType.isSymbol(constant.getDataType())) {
                    if (mergeResultSymbols == null) {
                        mergeResultSymbols = new SymbolTable[calls.size()];
                    }
                    mergeResultSymbols[i] = (SymbolTable) FunctionInstantiator.constantFunction(constant);
                }
                if (kernel.isRecurrent()) {
                    recurrentKernels.add(i);
                    recurrentValues.add(0);
                }
                offsets.add(stateSize);
                stateSize += kernel.stateSize();
                mapValueSize += kernel.mapValueSize() + call.getArgumentCount() - base.getArgumentCount();
                if (base != call && physical == base) {
                    if (filterOffsets == null) {
                        filterOffsets = new IntList(calls.size());
                        filterOffsets.setAll(calls.size(), -1);
                    }
                    filterOffsets.setQuick(i, stateSize++);
                }
            }
            this.filterOffsets = filterOffsets;
            this.mapValueSize = mapValueSize;
            this.stateSize = stateSize;
            this.scratchSize = updatesBooleansInOrder ? Math.max(2 * Long.BYTES, stateSize) : stateSize;
            arguments = computesArguments && saved == null
                    ? new AggregateArguments(physicalCalls, kernels, filterOffsets, useRowIds, updatesBooleansInOrder, schema, input, instantiator, context) : null;
            this.rowUpdate = computesArguments && saved != null
                    ? new AggregateRowUpdate(physicalCalls, kernels, offsets, filterOffsets, schema, input, instantiator, context, saved) : null;
        } catch (Throwable th) {
            Misc.free(arguments, th);
            Misc.freeObjListIfCloseable(kernels, th);
            Misc.free(heap, th);
            throw th;
        }
        this.arguments = arguments;
        this.mergeResultSymbols = mergeResultSymbols;
        this.hasVariableSizeArguments = arguments != null && arguments.hasComputedVariableSize();
    }

    /**
     * Appends the rows before {@code stop} that created their groups in the current batch to {@code rows}.
     */
    void appendFirstRows(DirectIntList rows, int stop) {
        for (int i = 0, n = (int) firstRows.size(); i < n && firstRows.get(i) < stop; i++) {
            rows.add(firstRows.get(i));
        }
    }

    void appendSlot(long address, boolean isNew) {
        if (isNew) {
            firstRows.add((int) rowStates.size());
        }
        rowStates.add(address);
    }

    /**
     * Starts a batch of {@code rowCount} rows, whose groups the store looks up, see {@link #setGroup}.
     */
    void beginBatch(int rowCount) {
        rowStates.clear();
        rowStates.ensureCapacity(rowCount);
        rowStates.setPos(rowCount);
        firstRows.clear();
    }

    /**
     * Lends zeroed row-index scratch until the first new group in this batch. Only the store's lookup of existing
     * groups may use it. Appending a first row takes the scratch back.
     */
    long borrowEmptyFirstRows(int count) {
        assert firstRows.size() == 0 && count <= firstRows.getCapacity();
        Vect.memset(firstRows.getAddress(), (long) count * Integer.BYTES, 0);
        return firstRows.getAddress();
    }

    /**
     * The distinct values the kernels added to the sets of their groups since the set was built, see
     * {@link AggregateKernel#cardinality()}.
     */
    long cardinality() {
        long cardinality = 0;
        for (int i = 0, n = kernels.size(); i < n; i++) {
            cardinality += kernels.getQuick(i).cardinality();
        }
        return cardinality;
    }

    @Override
    public void close() {
        Throwable failure = Misc.freeBestEffort(null, arguments);
        failure = Misc.freeBestEffort(failure, rowUpdate);
        failure = Misc.freeObjListIfCloseableBestEffort(failure, kernels);
        Misc.free(heap);
        Misc.free(firstRows);
        Misc.free(rowStates);
        Misc.free(mergeDestinations);
        Misc.free(mergeSourceRows);
        Misc.free(mergeSources);
        Misc.free(slice);
        freeScratch();
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Writes the empty state of every kernel into the states at {@code states}, a group that no row reached.
     */
    void empty(long states) {
        for (int i = 0, n = kernels.size(); i < n; i++) {
            kernels.getQuick(i).empty(states + offsets.getQuick(i));
            if (filterOffsets != null && filterOffsets.getQuick(i) >= 0) {
                Unsafe.putByte(states + filterOffsets.getQuick(i), (byte) 0);
            }
        }
    }

    /**
     * Appends the results of the {@code count} groups whose states {@link #rowStates()} lists to the buffers of the
     * aggregate columns, which start at {@code firstColumn}.
     */
    void finish(int count, ObjList<ColumnBuffer> buffers, int firstColumn) {
        final long states = rowStates.getAddress();
        for (int i = 0, n = kernels.size(); i < n; i++) {
            kernels.getQuick(i).finish(states, offsets.getQuick(i), count, buffers.getQuick(firstColumn + i));
        }
    }

    /**
     * The bytes of the legacy functions' map values, by which the map of the groups picks the implementation legacy's
     * map has, so that the groups come out in legacy's order, see {@link AggregateKernel#mapValueSize()}.
     */
    int getMapValueSize() {
        return mapValueSize;
    }

    /**
     * The dictionary of the argument whose SYMBOL keys call {@code index} returns. A column borrows its table at
     * open, while a computed argument owns its symbol function from compilation.
     */
    SymbolTable getResultSymbols(int index) {
        assert ColumnType.isSymbol(kernels.getQuick(index).resultType());
        final SymbolTable symbols = symbols(index);
        assert symbols != null : "the result needs its input symbol dictionary";
        return symbols;
    }

    /**
     * The kernel of call {@code index}.
     */
    AggregateKernel getKernel(int index) {
        return kernels.getQuick(index);
    }

    /**
     * The offset of the state of call {@code index} among the states of a group.
     */
    int getOffset(int index) {
        return offsets.getQuick(index);
    }

    /**
     * The map rows of the sources of the pending merges, see {@link #mergeLater}.
     */
    DirectLongList getPendingMergeSources() {
        return mergeSourceRows;
    }

    /**
     * The rows of the next slice of a batch whose arguments the kernels compute at once, see {@link #slice}: as many as
     * fit the share of a batch of the query's memory limit at the bytes the computed text and arrays of a row of the
     * last slice took, as an operator sizes the batches it emits, see {@link EmittedBatches}, or the plan's batch row
     * count where no argument computes text or arrays, whose other buffers hold a batch from the open on.
     */
    int getSliceRows() {
        return argumentBatches.getRows();
    }

    /**
     * The bytes of a group's states, which the group's map value holds.
     */
    int getStateSize() {
        return stateSize;
    }

    /** The update whose partially applied row a window resumes after a wait, or null for batch arguments. */
    @Nullable AggregateRowUpdate getRowUpdate() {
        return rowUpdate;
    }

    /** The worker can update a whole partition selection without slicing its arguments or growing a state heap. */
    boolean canBufferWithLimit() {
        return !hasVariableSizeArguments && !heap.isUsed();
    }

    /**
     * Whether the aggregation computes its arguments for one row at a time, see {@link AggregateRowUpdate}.
     */
    boolean isRowByRow() {
        return rowUpdate != null;
    }

    /**
     * Lays out the value of a map whose values hold the states of the groups: columns of {@link #getStateSize()} bytes,
     * whose number depends on that size alone.
     */
    void layOutValues(ArrayColumnTypes valueTypes) {
        assert valueTypes.getColumnCount() == 0;
        for (int i = 0, n = stateSize >> 3; i < n; i++) {
            valueTypes.add(ColumnType.LONG);
        }
        if ((stateSize & 4) != 0) {
            valueTypes.add(ColumnType.INT);
        }
        if ((stateSize & 2) != 0) {
            valueTypes.add(ColumnType.SHORT);
        }
        if ((stateSize & 1) != 0) {
            valueTypes.add(ColumnType.BYTE);
        }
        assert ColumnTypes.sizeInBytes(valueTypes) == stateSize;
    }

    int size() {
        return kernels.size();
    }

    /**
     * Whether every kernel counts the rows of its group without reading them, so that an input of known size need not
     * be read.
     */
    boolean isRowCountOnly() {
        if (filterOffsets != null) {
            return false;
        }
        for (int i = 0, n = kernels.size(); i < n; i++) {
            if (kernels.getQuick(i).argumentType() != ColumnType.UNDEFINED) {
                return false;
            }
        }
        return kernels.size() > 0;
    }

    /**
     * Adds {@code rows} rows to the group whose states are at {@code states}, a group that no row reached, without
     * reading them, see {@link #isRowCountOnly()}.
     */
    void addRows(long states, long rows) {
        empty(states);
        for (int i = 0, n = kernels.size(); i < n; i++) {
            kernels.getQuick(i).addRows(states + offsets.getQuick(i), rows);
        }
    }

    @Override
    public void merge(MapValue destValue, MapValue srcValue) {
        merge(stateOf(destValue), stateOf(srcValue));
    }

    /**
     * Merges the states of the pending groups, see {@link #mergeLater}, a loop per kernel.
     */
    void flushMerges() {
        final int count = (int) mergeDestinations.size();
        if (count > 0) {
            for (int i = 0, n = kernels.size(); i < n; i++) {
                final AggregateKernel kernel = kernels.getQuick(i);
                final int offset = offsets.getQuick(i);
                if (filterOffsets == null || filterOffsets.getQuick(i) < 0) {
                    kernel.merge(mergeDestinations.getAddress(), mergeSources.getAddress(), offset, count);
                } else {
                    mergeFiltered(kernel, offset, filterOffsets.getQuick(i), count);
                }
            }
            mergeDestinations.clear();
            mergeSourceRows.clear();
            mergeSources.clear();
        }
    }

    /** Merges runs of source groups in which the predicate accepted at least one row. */
    private void mergeFiltered(AggregateKernel kernel, int offset, int flagOffset, int count) {
        int start = 0;
        for (int row = 0; row < count; row++) {
            if (Unsafe.getByte(mergeSources.get(row) + flagOffset) != 0) {
                Unsafe.putByte(mergeDestinations.get(row) + flagOffset, (byte) 1);
            } else {
                if (start < row) {
                    kernel.merge(mergeDestinations.getAddress() + ((long) start << 3), mergeSources.getAddress() + ((long) start << 3), offset, row - start);
                }
                start = row + 1;
            }
        }
        if (start < count) {
            kernel.merge(mergeDestinations.getAddress() + ((long) start << 3), mergeSources.getAddress() + ((long) start << 3), offset, count - start);
        }
    }

    /**
     * Merges the states at {@code source} into the states of the same group at {@code destination}.
     */
    void merge(long destination, long source) {
        assert mergeDestinations.size() == 0 : "a merge of one group runs apart from the pending merges";
        mergeLater(destination, source, 0, 1);
        flushMerges();
    }

    /**
     * Records that the kernels updated the groups of the {@code rowCount} rows of a slice, whose computed text and arrays
     * size the slices after it, see {@link #getSliceRows}.
     */
    void measureSlice(int rowCount) {
        if (hasVariableSizeArguments) {
            argumentBatches.measure(rowCount, arguments.getComputedVariableBytes(), 0);
        }
    }

    /**
     * Merges the states at {@code source}, of the group at map row {@code sourceRow} of a map the merge reads, into the
     * states of the same group at {@code destination} with the next batch of merges, which {@link #flushMerges}
     * completes; a batch merges distinct destinations. Returns whether the batch is full.
     */
    boolean mergeLater(long destination, long source, long sourceRow, int batchRows) {
        if (mergeDestinations.getCapacity() < batchRows) {
            // The number of source groups bounds the number of matches. Grow once for a full batch, or to the
            // next power of two for a small shard. The destination list records the capacity all three acquired.
            final int capacity = Numbers.ceilPow2(batchRows);
            mergeSourceRows.setCapacity(capacity);
            mergeSources.setCapacity(capacity);
            mergeDestinations.setCapacity(capacity);
        }
        mergeDestinations.add(destination);
        mergeSources.add(source);
        mergeSourceRows.add(sourceRow);
        return mergeDestinations.size() == BatchRuntime.BATCH_ROW_COUNT;
    }

    void open(SymbolTableSource symbols, SqlExecutionContext context) throws SqlException {
        open(symbols, context, true);
    }

    /** The worker reserves indexes when it appends its first rows. The nonnumeric slot finalizer reserves only output. */
    void openForSlotSelections(SymbolTableSource symbols, SqlExecutionContext context) throws SqlException {
        open(symbols, context, false);
    }

    private void open(SymbolTableSource symbols, SqlExecutionContext context, boolean reserveBatchIndexes) throws SqlException {
        tracker = context.getMemoryTracker();
        firstRows.setMemoryTracker(tracker);
        rowStates.setMemoryTracker(tracker);
        if (reserveBatchIndexes) {
            firstRows.reopen();
            rowStates.reopen();
        } else {
            // DirectLongList doubles its capacity on append. Seed the first address of a partition.
            rowStates.ensureCapacity(1);
        }
        // only the set that merges the states of others into its own allocates the lists of the pending merges
        mergeDestinations.setMemoryTracker(tracker);
        mergeSourceRows.setMemoryTracker(tracker);
        mergeSources.setMemoryTracker(tracker);
        // an open that a wait interrupted runs again, keeping what it allocated; a set of no kernels reads no scratch,
        // and malloc(0) counts an allocation that free() does not
        if (scratch == 0 && stateSize > 0) {
            scratch = Unsafe.malloc(scratchSize, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
            if (updatesBooleansInOrder) {
                // One BOOLEAN each update writes, followed by row zero for first().
                Unsafe.putLong(scratch + Long.BYTES, 0);
            }
        }
        if (filterScratch == 0 && arguments != null && filterOffsets != null) {
            filterScratch = Unsafe.malloc(FILTER_SCRATCH_SIZE, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
        }
        if (groupingSet == 0) {
            groupingSet = Unsafe.malloc(Integer.BYTES, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
        }
        Unsafe.putInt(groupingSet, 0);
        heap.open(tracker);
        if (arguments != null) {
            arguments.open(symbols, context);
        }
        if (rowUpdate != null) {
            rowUpdate.open(symbols, context);
        }
        for (int i = 0, n = kernels.size(); i < n; i++) {
            kernels.getQuick(i).open(symbols(i), context);
        }
        if (hasVariableSizeArguments && sliceWriter.getBudget() == null && tracker != null && tracker.hasLimit()) {
            final QueryBudget budget = tracker.getBudget();
            budget.register(sliceWriter.withWriters(1));
            budget.startWriting(sliceWriter);
        }
        argumentBatches.open(tracker, hasVariableSizeArguments ? -1 : 0);
    }

    /**
     * Computes the inputs of the rows {@code [0, rowCount)} of {@code input}, whose first row is the row {@code rowIdLo}
     * of the aggregation's input, see {@link AggregateArguments#prepare}.
     */
    void prepare(BatchView input, long rowIdLo, int rowCount) {
        assert arguments != null : "a merge of partial states computes no argument";
        failure = null;
        failedRow = Integer.MAX_VALUE;
        arguments.prepare(input, rowIdLo, rowCount);
    }

    /** Column of a plain SUM(DOUBLE) whose complete state fits in the directory value. */
    int singleSumColumn() {
        return size() == 1 && getKernel(0) == AggregateKernels.SumDouble && filterOffsets == null && arguments != null
                ? arguments.singleDoubleColumn() : -1;
    }

    void bindSelectedColumns() {
        assert arguments != null;
        arguments.bindSelectedColumns();
        for (int i = 0, n = kernels.size(); i < n; i++) {
            final AggregateKernel kernel = kernels.getQuick(i);
            if (!(kernel instanceof AggregateKernels) || kernel.isUpdateFallible() || kernel.readsOrder()
                    || kernel.hasDemandPass() || !isUpdatedByRows(i)) {
                return;
            }
            hasRowCount |= kernel == AggregateKernels.CountStar;
        }
        updatesExisting = true;
    }

    boolean canUpdateExisting(BatchView input) {
        return updatesExisting && arguments.canSelect(input);
    }

    /** One input index, state address and possible first-row index, plus the fixed arguments this worker gathers. */
    long selectionRowBytes() {
        assert arguments != null;
        return 2L * Integer.BYTES + Long.BYTES + arguments.selectedColumnBytes();
    }

    boolean hasRowCount() {
        return updatesExisting && hasRowCount;
    }

    boolean prepareSelected(BatchView input, BatchMapping rows) {
        if (arguments != null && arguments.canSelect(input)) {
            arguments.prepareSelected(input, rows.getAddress(), 0, (int) rows.size());
            failure = null;
            failedRow = Integer.MAX_VALUE;
            return true;
        }
        return false;
    }

    /**
     * Raises the failure an update of the prepared batch stopped at: the failed input a kernel reads at the earliest
     * row.
     */
    void raise() {
        assert failure != null;
        throw failure;
    }

    /**
     * Adds the rows {@code [0, rowCount)} of the prepared batch to the group whose states are at {@code states}, which a
     * row of an earlier batch started unless {@code isNew}, and returns the row an input failed at, see the class, or
     * {@code rowCount}.
     */
    int reduce(long states, boolean isNew, int rowCount) {
        if (updatesBooleansInOrder) {
            return updateOrderedBooleans(states, isNew, rowCount);
        }
        if (hasDemandPass()) {
            rowStates.clear();
            rowStates.ensureCapacity(rowCount);
            rowStates.setPos(rowCount);
            Vect.setMemoryLong(rowStates.getAddress(), states, rowCount);
            firstRows.clear();
            if (isNew && rowCount > 0) {
                firstRows.add(0);
            }
            updateByDemand(rowCount);
        }
        boolean isStarted = !isNew;
        for (int from = 0; ; ) {
            final int stop = Math.min(errorRow(), rowCount);
            if (from < stop) {
                reduceRows(states, isStarted, from, stop);
                isStarted = true;
            }
            if (stop == rowCount || isFailureRead(isStarted ? states : 0, stop)) {
                return stop;
            }
            reduceRows(states, isStarted, stop, stop + 1);
            isStarted = true;
            skipUnread(stop);
            from = stop + 1;
        }
    }

    /**
     * Frees the variable-size states of groups that their owner dropped. WINDOW JOIN keeps its argument functions
     * positioned across windows, while SAMPLE BY also rewinds them for the next bucket.
     */
    void clearStates() {
        heap.clear();
        for (int i = 0, n = kernels.size(); i < n; i++) {
            kernels.getQuick(i).clearHeap();
        }
    }

    void restart() {
        clearStates();
        if (rowUpdate != null) {
            rowUpdate.toTop();
        }
    }

    void releaseSelectionIndexes() {
        firstRows.close();
        rowStates.close();
    }

    Throwable release(Throwable failure) {
        final QueryBudget budget = sliceWriter.getBudget();
        if (budget != null) {
            budget.unregister(sliceWriter);
        }
        if (arguments != null) {
            failure = arguments.release(failure);
        }
        if (rowUpdate != null) {
            failure = rowUpdate.release(failure);
        }
        failure = Misc.freeBestEffort(failure, heap);
        firstRows.close();
        rowStates.close();
        mergeDestinations.close();
        mergeSourceRows.close();
        mergeSources.close();
        freeScratch();
        return failure;
    }

    /**
     * Forgets an update by row that a wait interrupted, as an execution ends, see {@link #updateRow}.
     */
    void resetRow() {
        assert rowUpdate != null;
        rowUpdate.reset();
    }

    /**
     * Makes the inputs of the prepared batch fail again at their first rows, for an update of the groups of another
     * grouping set.
     */
    void rewind() {
        assert arguments != null;
        arguments.rewind();
    }

    /**
     * The states of each group that {@link #finish} finishes, which the store lists.
     */
    DirectLongList rowStates() {
        return rowStates;
    }

    /**
     * Makes the updates that follow update the groups of grouping set {@code set}, see {@link AggregateKernel}.
     */
    void selectGroupingSet(int set) {
        Unsafe.putInt(groupingSet, set);
    }

    /**
     * Updates an existing input-order span with dense, error-free arguments. A repeated key vector has exactly the
     * same COUNT(*) contributions in every copy. Apply them together on the final copy. Every other kernel reads
     * every input batch in its original order.
     */
    void updateExisting(BatchView input, long indexes, int delta, long states, int count, int countCopies) {
        arguments.prepareSelected(input, indexes, delta, count);
        for (int i = 0, n = kernels.size(); i < n; i++) {
            final AggregateKernel kernel = kernels.getQuick(i);
            final int offset = offsets.getQuick(i);
            if (kernel == AggregateKernels.CountStar && countCopies != 1) {
                if (countCopies > 0) {
                    for (int row = 0; row < count; row++) {
                        kernel.addRows(Unsafe.getLong(states + ((long) row << 3)) + offset, countCopies);
                    }
                }
            } else {
                kernel.next(states, offset, values(i, 0), count);
            }
        }
    }

    /**
     * Records that row {@code row} of the current batch belongs to the group of {@code value}, whose map value holds
     * its states; a new group starts at the row. The address holds until the map grows, see {@link #setStates}.
     */
    void setGroup(int row, MapValue value) {
        setSlot(row, stateOf(value), value.isNew());
    }

    void setSlot(int row, long address, boolean isNew) {
        if (isNew) {
            firstRows.add(row);
        }
        rowStates.set(row, address);
    }

    /**
     * Gives the pending merge {@code index}, see {@link #mergeLater}, the destination states of its group at
     * {@code destination}, where they moved.
     */
    void setPendingMergeDestination(int index, long destination) {
        mergeDestinations.set(index, destination);
    }

    /**
     * Records that row {@code row} of the current batch, whose group {@link #setGroup} recorded, finds the group's
     * states at {@code value} now: its map grew and moved its values.
     */
    void setStates(int row, MapValue value) {
        assert !value.isNew() : "a row's key finds the group it found before";
        Unsafe.putLong(rowStates.getAddress() + ((long) row << 3), stateOf(value));
    }

    /**
     * The rows {@code [rowLo, rowLo + rowCount)} of {@code input}, the rows of a slice, as a view of the set's own, or
     * {@code input} where they are all its rows.
     */
    BatchView slice(BatchView input, int rowLo, int rowCount) {
        if (rowLo == 0 && rowCount == input.getRowCount()) {
            return input;
        }
        if (slice == null) {
            slice = new BatchView(input.getColumnCount());
        }
        slice.slice(input, rowLo, rowCount);
        return slice;
    }

    /**
     * The address of the states of the group of value {@code value}, of the columns {@link #layOutValues} laid out,
     * which hold until its map grows; a set of no kernels keeps no state, and its values no column.
     */
    long stateOf(MapValue value) {
        return stateSize > 0 ? value.getAddress(0) : 0;
    }

    long stateOfGroup(Record group) {
        return stateOf(group instanceof MapRecord record ? record.getValue() : (MapValue) group);
    }

    /**
     * Updates the groups of the rows {@code [0, count)} of the prepared batch, whose states {@link #setGroup} listed,
     * and returns the row an input failed at, see the class, or {@code count}: a row that created its group starts it,
     * and adds no value again, as the kernels read the scratch states for it.
     */
    int update(int count) {
        if (updatesBooleansInOrder) {
            return updateOrderedBooleans(0, false, count);
        }
        if (hasDemandPass()) {
            updateByDemand(count);
        }
        int firstRow = 0;
        for (int from = 0; ; ) {
            final int stop = Math.min(errorRow(), count);
            firstRow = updateRows(firstRow, from, stop);
            if (stop == count) {
                return count;
            }
            final boolean isStarting = firstRow < firstRows.size() && firstRows.get(firstRow) == stop;
            if (isFailureRead(isStarting ? 0 : Unsafe.getLong(rowStates.getAddress() + ((long) stop << 3)), stop)) {
                return stop;
            }
            firstRow = updateRows(firstRow, stop, stop + 1);
            skipUnread(stop);
            from = stop + 1;
        }
    }

    /**
     * Adds the row {@code record} reads, of token {@code token}, to the group whose states are at {@code states}, which
     * the row starts when {@code isNew}, computing the arguments for the row, see {@link AggregateRowUpdate}.
     */
    void updateRow(long states, Record record, long token, boolean isNew) {
        assert rowUpdate != null;
        rowUpdate.update(states, record, token, isNew, groupingSet);
    }

    /**
     * The first row at which an input of the prepared batch fails, at or past the rows the kernels updated.
     */
    private int errorRow() {
        int row = Integer.MAX_VALUE;
        if (arguments != null) {
            for (int i = 0, n = kernels.size(); i < n; i++) {
                row = Math.min(row, arguments.errorRow(i));
            }
        }
        return row;
    }

    /**
     * Whether a call's first argument is computed for the rows its kernel's demand pass lists, see
     * {@link AggregateArguments#isDemandPass}.
     */
    private boolean hasDemandPass() {
        if (arguments != null) {
            for (int i = 0, n = kernels.size(); i < n; i++) {
                if (arguments.isDemandPass(i)) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Whether a kernel reads a failed input of row {@code row}, whose group's states are at {@code states}, or which
     * starts its group when {@code states} is 0: the first call in call order whose input fails at the row and whose
     * kernel reads it there, which raise() raises unless an update found an earlier failure.
     */
    private boolean isFailureRead(long states, int row) {
        for (int i = 0, n = kernels.size(); i < n; i++) {
            if (arguments.errorRow(i) == row && (!arguments.isUnreadable(i, row)
                    || kernels.getQuick(i).isDemanded(states == 0 ? 0 : states + offsets.getQuick(i), values(i, 0), row))) {
                if (row < failedRow) {
                    failure = arguments.failure(i, row);
                    failedRow = row;
                }
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the update of the groups by kernel {@code index} reads the rows by the batch's row loops: every kernel but
     * one that updates by its demand pass.
     */
    private boolean isUpdatedByRows(int index) {
        return (filterOffsets == null || filterOffsets.getQuick(index) < 0) && (arguments == null || !arguments.isDemandPass(index));
    }

    /**
     * Adds the rows {@code [from, to)} of the prepared batch to the group whose states are at {@code states}, starting
     * the group at row {@code from} unless {@code isStarted}.
     */
    private void reduceRows(long states, boolean isStarted, int from, int to) {
        int lo = from;
        if (!isStarted) {
            rowStates.clear();
            rowStates.ensureCapacity(from + 1);
            rowStates.setPos(from + 1);
            rowStates.set(from, states);
            firstRows.clear();
            firstRows.add(from);
            for (int i = 0, n = kernels.size(); i < n; i++) {
                if (isUpdatedByRows(i)) {
                    kernels.getQuick(i).first(rowStates.getAddress(), offsets.getQuick(i), values(i, 0), firstRows.getAddress(), 1);
                }
            }
            lo++;
        }
        final int recurrentCount = recurrentKernels.size();
        for (int i = 0, n = kernels.size(); i < n; i++) {
            final AggregateKernel kernel = kernels.getQuick(i);
            if (filterScratch != 0 && filterOffsets.getQuick(i) >= 0) {
                updateFiltered(i, states, 0, isStarted ? 0 : 1, from, to);
            } else if (isUpdatedByRows(i) && (recurrentCount < 2 || !kernel.isRecurrent())) {
                kernel.reduce(states + offsets.getQuick(i), values(i, 0), kernel.isStartedEmpty() ? from : lo, to);
            }
        }
        if (recurrentCount > 1) {
            // a kernel adds its rows in order, so a split into blocks changes no bit of its state
            for (int j = 0; j < recurrentCount; j++) {
                recurrentValues.setQuick(j, values(recurrentKernels.getQuick(j), 0));
            }
            for (int blockLo = lo; blockLo < to; blockLo += RECURRENCE_BLOCK_ROWS) {
                final int blockHi = Math.min(to, blockLo + RECURRENCE_BLOCK_ROWS);
                for (int j = 0; j < recurrentCount; j++) {
                    final int i = recurrentKernels.getQuick(j);
                    kernels.getQuick(i).reduce(states + offsets.getQuick(i), recurrentValues.getQuick(j), blockLo, blockHi);
                }
            }
        }
    }

    /**
     * Reads the inputs that fail at row {@code row}, values that no kernel reads, on past it.
     */
    private void skipUnread(int row) {
        for (int i = 0, n = kernels.size(); i < n; i++) {
            if (arguments.errorRow(i) == row) {
                arguments.skip(i, row);
            }
        }
    }

    /**
     * Updates the groups of the rows {@code [0, count)} of the prepared batch, whose states {@link #rowStates} lists and
     * of which {@link #firstRows} start their groups, by the kernels that update by their demand passes: each lists the
     * rows whose value it reads, the value is computed for them, and the kernel writes the values of the rows before
     * the first whose value fails, which then fails the update at that row, see {@link #errorRow}.
     */
    private void updateByDemand(int count) {
        int firstCount = (int) firstRows.size();
        while (firstCount > 0 && firstRows.get(firstCount - 1) >= count) {
            firstCount--;
        }
        final long states = rowStates.getAddress();
        for (int i = 0, n = kernels.size(); i < n; i++) {
            if (arguments.isDemandPass(i)) {
                final AggregateKernel kernel = kernels.getQuick(i);
                final long rows = arguments.demandedRows(i);
                final int demanded = kernel.demand(states, offsets.getQuick(i), values(i, 0), firstRows.getAddress(), firstCount, count, rows);
                final int applied = arguments.computeDemanded(i, demanded);
                kernel.apply(states, offsets.getQuick(i), arguments.demandedValues(i), rows, applied);
            }
        }
    }

    /**
     * Runs a fixed-width kernel on the dense batch. Rejected rows update scratch. The first accepted row of a group
     * starts its state, even when the group began in an earlier batch. With a nonzero singleState all rows reduce into
     * one group, otherwise rowStates points to the group for each row.
     */
    private void updateFiltered(int call, long singleState, int firstRow, int end, int from, int to) {
        assert filterOffsets != null && arguments != null;
        final AggregateKernel kernel = kernels.getQuick(call);
        assert !kernel.isStartedEmpty() && !kernel.isUpdateFallible();
        final int flag = filterOffsets.getQuick(call);
        final int offset = offsets.getQuick(call);
        for (int i = firstRow; i < end; i++) {
            final long state = singleState != 0 ? singleState : rowStates.get(firstRows.get(i));
            kernel.empty(state + offset);
            Unsafe.putByte(state + flag, (byte) 0);
        }
        final long predicate = arguments.predicate(call) + from;
        final long first = filterScratch + (long) BatchRuntime.BATCH_ROW_COUNT * Long.BYTES;
        final int count = to - from;
        int firstCount = 0;
        for (int row = 0; row < count; row++) {
            long destination = scratch;
            if (Unsafe.getByte(predicate + row) != 0) {
                destination = singleState != 0 ? singleState : rowStates.get(from + row);
                if (Unsafe.getByte(destination + flag) == 0) {
                    Unsafe.putByte(destination + flag, (byte) 1);
                    Unsafe.putInt(first + (long) firstCount++ * Integer.BYTES, row);
                }
            }
            Unsafe.putLong(filterScratch + (long) row * Long.BYTES, destination);
        }
        kernel.empty(scratch + offset);
        final long inputs = values(call, from);
        kernel.first(filterScratch, offset, inputs, first, firstCount);
        for (int i = 0; i < firstCount; i++) {
            Unsafe.putLong(filterScratch + (long) Unsafe.getInt(first + (long) i * Integer.BYTES) * Long.BYTES, scratch);
        }
        kernel.next(filterScratch, offset, inputs, count);
    }

    /** Applies the boolean calls in SQL row and call order, evaluating a value when its group still needs it. */
    private int updateOrderedBooleans(long singleState, boolean isNew, int count) {
        assert arguments != null;
        final long value = scratch + Long.BYTES;
        final long firstRow = value + Integer.BYTES;
        int row = 0;
        try {
            int first = 0;
            final int firstCount = singleState == 0 ? (int) firstRows.size() : 0;
            int nextFirst = first < firstCount ? firstRows.get(first++) : count;
            for (; row < count; row++) {
                final long state;
                final boolean starts;
                if (singleState != 0) {
                    state = singleState;
                    starts = isNew && row == 0;
                } else {
                    state = rowStates.get(row);
                    starts = row == nextFirst;
                    if (starts) {
                        nextFirst = first < firstCount ? firstRows.get(first++) : count;
                    }
                }
                if (starts) {
                    Unsafe.putLong(scratch, state);
                }
                for (int i = 0, n = kernels.size(); i < n; i++) {
                    final AggregateKernel kernel = kernels.getQuick(i);
                    final int offset = offsets.getQuick(i);
                    if (starts || kernel.isDemanded(state + offset, 0, 0)) {
                        Unsafe.putByte(value, (byte) (arguments.booleanAt(i, row) ? 1 : 0));
                    }
                    if (starts) {
                        kernel.first(scratch, offset, value, firstRow, 1);
                    } else {
                        kernel.reduce(state + offset, value, 0, 1);
                    }
                }
            }
        } catch (RuntimeException e) {
            BatchOperator.checkRowError(e);
            failure = e;
            failedRow = row;
        }
        return row;
    }

    /**
     * Updates the groups of the rows {@code [from, to)} of the prepared batch: starts the groups of the rows among them
     * that {@code firstRows} lists from {@code firstRow} on, then adds every row; returns the index of the first listed
     * row past them.
     */
    private int updateRows(int firstRow, int from, int to) {
        if (from == to) {
            return firstRow;
        }
        int end = firstRow;
        for (int n = (int) firstRows.size(); end < n && firstRows.get(end) < to; end++) {
            // the listed rows ascend
        }
        final long states = rowStates.getAddress();
        final long rows = firstRows.getAddress() + ((long) firstRow << 2);
        final long rangeStates = states + ((long) from << 3);
        for (int i = 0, n = kernels.size(); i < n; i++) {
            if (filterScratch != 0 && filterOffsets.getQuick(i) >= 0) {
                updateFiltered(i, 0, firstRow, end, from, to);
            } else if (isUpdatedByRows(i)) {
                final AggregateKernel kernel = kernels.getQuick(i);
                kernel.first(states, offsets.getQuick(i), values(i, 0), rows, end - firstRow);
                if (kernel.isStartedEmpty()) {
                    // the kernel adds the rows that started their groups as any other, before they turn to the scratch
                    kernel.next(rangeStates, offsets.getQuick(i), values(i, from), to - from);
                }
            }
        }
        for (int i = firstRow; i < end; i++) {
            Unsafe.putLong(states + ((long) firstRows.get(i) << 3), scratch);
        }
        for (int i = 0, n = kernels.size(); i < n; i++) {
            final AggregateKernel kernel = kernels.getQuick(i);
            if (isUpdatedByRows(i) && !kernel.isStartedEmpty()) {
                if (kernel.isUpdateFallible()) {
                    nextExceptFirstRows(kernel, i, firstRow, end, from, to);
                } else if (kernel == AggregateKernels.AvgDouble && to - from >= 8
                        && rowStates.get(to - 1) == rowStates.get(to - 2)) {
                    // Calendar workers supply long consecutive runs of the same group in their selected input.
                    final int offset = offsets.getQuick(i);
                    final long input = values(i, 0);
                    for (int row = from; row < to; ) {
                        final long state = rowStates.get(row);
                        final int lo = row++;
                        while (row < to && rowStates.get(row) == state) {
                            row++;
                        }
                        kernel.reduce(state + offset, input, lo, row);
                    }
                } else {
                    kernel.next(rangeStates, offsets.getQuick(i), values(i, from), to - from);
                }
            }
        }
        return end;
    }

    /**
     * Adds the rows {@code [from, to)} but those that started their groups, which {@code firstRows} lists from
     * {@code firstRow} to {@code end}, to their groups through {@code kernel}, call {@code index}, whose addition can
     * fail: the scratch states would take the values of every row that started a group, whose sum can fail where no
     * group's does.
     */
    private void nextExceptFirstRows(AggregateKernel kernel, int index, int firstRow, int end, int from, int to) {
        final long states = rowStates.getAddress();
        int lo = from;
        for (int i = firstRow; i <= end; i++) {
            final int hi = i < end ? firstRows.get(i) : to;
            if (hi > lo) {
                kernel.next(states + ((long) lo << 3), offsets.getQuick(index), values(index, lo), hi - lo);
            }
            lo = hi + 1;
        }
    }

    /**
     * The dictionary of the keys of the SYMBOL argument of call {@code call} in an open execution, null for an argument
     * of another type. A merge can resolve a constant result with its immutable dictionary.
     */
    private @Nullable SymbolTable symbols(int call) {
        if (arguments != null) {
            return arguments.symbols(call);
        }
        if (rowUpdate != null) {
            return rowUpdate.symbols(call);
        }
        return mergeResultSymbols != null ? mergeResultSymbols[call] : null;
    }

    /**
     * The inputs of call {@code index} of the prepared batch from row {@code rowLo} on, see {@link AggregateKernel}: a
     * kernel that reads no argument reads the ordinal of the grouping set; a merge of partial states computes no
     * argument.
     */
    private long values(int index, int rowLo) {
        if (kernels.getQuick(index).argumentCount() == 0) {
            return groupingSet;
        }
        return arguments != null ? arguments.values(index, rowLo) : 0;
    }

    private void freeScratch() {
        if (filterScratch != 0) {
            filterScratch = Unsafe.free(filterScratch, FILTER_SCRATCH_SIZE, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
        }
        if (scratch != 0) {
            scratch = Unsafe.free(scratch, scratchSize, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
        }
        if (groupingSet != 0) {
            groupingSet = Unsafe.free(groupingSet, Integer.BYTES, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
        }
    }
}
