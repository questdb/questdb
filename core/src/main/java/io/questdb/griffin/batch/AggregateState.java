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
import io.questdb.cairo.ColumnFilter;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapRecord;
import io.questdb.cairo.map.MapRecordCursor;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.map.MapValueMergeFunction;
import io.questdb.cairo.map.Unordered4Map;
import io.questdb.cairo.map.Unordered4MapCursor;
import io.questdb.cairo.map.Unordered8MapCursor;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.AggregateKernels;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.columns.IntColumn;
import io.questdb.griffin.engine.functions.columns.LongColumn;
import io.questdb.griffin.engine.functions.memoization.MemoizerFunction;
import io.questdb.griffin.engine.groupby.GroupByUtils;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

/**
 * The groups of one aggregation and their aggregate states, which one driver fills and which merges into another
 * state of the same aggregation. Its {@link GroupStore} holds the groups: the single group without keys, which exists
 * even without input rows, a map by key, or a map per grouping set. The states are either the map values of legacy's
 * functions, which update them row by row, or the states of the kernels of an {@link AggregateKernelSet}, which
 * update a batch at once, or row by row when the aggregation computes its arguments for one row at a time; an
 * aggregation whose every call has a kernel runs on kernels, see {@link BatchAggregateCompiler#isRouted}.
 */
public final class AggregateState implements QuietCloseable {
    private final @Nullable AggregateFunctions functions;
    private final GroupStore groups;
    private final @Nullable AggregateKernelSet kernels;
    private final ObjList<Function> keyFunctions;
    private final BatchRecord record = new BatchRecord();
    private final @Nullable SavedArguments saved;
    private final boolean useScanOrder;
    private @Nullable ContiguousArguments contiguous;
    private int initializedKeys;
    // the first row and the rows of the slice of a batch whose update by kernels a wait interrupted, or -1, see
    // aggregateSlices
    private int sliceLo = -1;
    private int sliceRows;
    private @Nullable GroupSlots slots;

    /**
     * Borrows the functions. {@code keyColumns} and {@code keyTypes} lay out the map key, column keys first, then the
     * values of {@code keyFunctions}; no key columns make the state keyless.
     */
    public AggregateState(
            CairoConfiguration configuration,
            BytecodeAssembler asm,
            RecordMetadata inputMetadata,
            ColumnFilter keyColumns,
            ArrayColumnTypes keyTypes,
            ArrayColumnTypes valueTypes,
            ObjList<GroupByFunction> functions,
            ObjList<Function> keyFunctions
    ) {
        this(configuration, asm, GroupStore.of(configuration, asm, inputMetadata, keyColumns, keyTypes, valueTypes, keyFunctions, false), functions,
                keyFunctions, false, null);
    }

    /**
     * Takes {@code groups} and borrows the functions. {@code useScanOrder}: the row ids that order-sensitive aggregates
     * such as {@code first} compare are the rows' places in the table scan. {@code savedArguments}: the memoized
     * arguments that wait for WAL progress, with which the state repeats the update a wait interrupts, or null.
     */
    AggregateState(CairoConfiguration configuration, BytecodeAssembler asm, GroupStore groups, ObjList<GroupByFunction> functions,
                   ObjList<Function> keyFunctions, boolean useScanOrder, @Nullable ObjList<MemoizerFunction> savedArguments) {
        this.groups = groups;
        this.kernels = null;
        this.keyFunctions = keyFunctions;
        this.useScanOrder = useScanOrder;
        this.saved = savedArguments != null ? new SavedArguments(new AggregateUpdate(functions, savedArguments)) : null;
        try {
            this.functions = new AggregateFunctions(configuration, asm, functions);
        } catch (Throwable th) {
            Misc.free(groups, th);
            record.close();
            throw th;
        }
    }

    /**
     * Takes {@code groups}, a store of {@code kernels}, see {@link GroupStore#ofKernels}, and {@code kernels}, and
     * borrows the functions of the computed keys. A state whose kernels compute their arguments for one row at a time,
     * see {@link AggregateKernelSet#isRowByRow}, updates its groups row by row, resuming the call a wait interrupts;
     * {@code useScanOrder}: then the tokens of its rows are the ids the rows carry, see {@link #rowId}.
     */
    AggregateState(GroupStore groups, AggregateKernelSet kernels, ObjList<Function> keyFunctions, boolean useScanOrder) {
        this.groups = groups;
        this.kernels = kernels;
        this.keyFunctions = keyFunctions;
        this.functions = null;
        this.saved = kernels.isRowByRow() ? new SavedArguments(null) : null;
        this.useScanOrder = useScanOrder;
    }

    /**
     * Adds the rows of {@code input} to their groups; {@code rowIdLo} orders the first row against the rows of every
     * other call and every other state, as order-sensitive aggregates such as {@code first} compare it.
     */
    public void aggregate(BatchView input, long rowIdLo) {
        if (saved != null) {
            saved.aggregate(input, rowIdLo, 0, input.getRowCount(), null, null);
        } else if (contiguous == null || !contiguous.bind(input)) {
            aggregate(input, 0, input.getRowCount(), rowIdLo);
        } else {
            functions.aggregateBatch(global().value, contiguous.addresses, input.getRowCount(), rowIdLo);
        }
    }

    /**
     * Adds the rows {@code [rowLo, rowHi)} of {@code input} to their groups; {@code rowIdLo} is the row id of the
     * input's first row.
     */
    public void aggregate(BatchView input, int rowLo, int rowHi, long rowIdLo) {
        aggregate(input, rowLo, rowHi, rowIdLo, null);
    }

    /**
     * Adds the rows of {@code input} that {@code lazy} keeps to their groups, reading them through {@code lazy}, which
     * computes a value of its order-sensitive projection when a key or an aggregate first reads it, as legacy does.
     * The state saves its arguments: a wait in the chain or in an argument resumes where it stopped.
     */
    public void aggregate(BatchView input, BatchLazyProjection lazy, long rowIdLo) {
        assert saved != null;
        saved.aggregate(input, rowIdLo, 0, input.getRowCount(), null, lazy);
    }

    /**
     * Aggregates {@code rowCount} rows into the group of a freshly opened state that {@link #isRowCountOnly()},
     * without reading them.
     */
    public void aggregateRows(long rowCount) {
        assert isRowCountOnly();
        if (kernels != null) {
            ((GroupStore.KernelGlobalGroups) groups).aggregateRows(rowCount);
        } else {
            functions.aggregateRows(global().value, rowCount, isCountOnly());
        }
    }

    /**
     * Drops the groups of a finished bucket and restarts its aggregates, as legacy's SAMPLE BY cursors restart them for
     * every bucket: an argument such as a sequence starts again, and the per-group memory of the dropped groups serves
     * the next groups, or, for kernels, returns to the tracker.
     */
    public void clearGroups() {
        groups.clearBucket();
        if (kernels != null) {
            kernels.restart();
        } else {
            GroupByUtils.toTop(functions.getFunctions());
        }
    }

    @Override
    public void close() {
        Throwable failure = null;
        try {
            release();
        } catch (Throwable th) {
            failure = th;
        }
        failure = Misc.freeBestEffort(failure, groups);
        failure = Misc.freeBestEffort(failure, kernels);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, record));
    }

    public ObjList<GroupByFunction> getFunctions() {
        assert functions != null : "a state of kernels has no legacy function";
        return functions.getFunctions();
    }

    public long getGroupCount() {
        return groups.getGroupCount();
    }

    public ObjList<Function> getKeyFunctions() {
        return keyFunctions;
    }

    /**
     * The dictionary of the keys of the SYMBOL result of aggregate {@code index} of an open state of kernels, see
     * {@link AggregateKernelSet#getResultSymbols}.
     */
    SymbolTable getResultSymbols(int index) {
        assert kernels != null : "a function of legacy's resolves its own keys";
        return kernels.getResultSymbols(index);
    }

    /**
     * Whether the state reads no column of its rows: it has no keys, and every function aggregates a batch of rows
     * from their count alone.
     */
    public boolean isRowCountOnly() {
        if (!isGlobal()) {
            return false;
        }
        if (kernels != null) {
            return kernels.isRowCountOnly();
        }
        final ObjList<GroupByFunction> functions = this.functions.getFunctions();
        for (int i = 0, n = functions.size(); i < n; i++) {
            final GroupByFunction function = functions.getQuick(i);
            if (!function.supportsBatchComputation() || function.getComputeBatchArg() != null) {
                return false;
            }
        }
        return true;
    }

    /**
     * Merges the groups of {@code that}, a state of the same aggregation over other rows, into this state. Merged
     * values may keep pointing into the allocator of {@code that}, which must stay open until this state is released.
     */
    public void merge(AggregateState that) {
        groups.merge(that.groups, this);
    }

    /**
     * Advances to the next group and returns the record the output functions read it through. Call it once per
     * group after {@link #toFirstGroup()}.
     */
    public Record nextGroup() {
        return groups.nextGroup();
    }

    public void open(SymbolTableSource input, SqlExecutionContext executionContext) throws SqlException {
        open(input, executionContext, true);
    }

    public void release() {
        CairoException.rethrowCleanupFailure(release(null));
    }

    /**
     * Ends aggregation and positions before the first group: see {@link #nextGroup()}.
     */
    public void toFirstGroup() {
        groups.toFirstGroup(this);
    }

    void aggregate(BatchView input, int rowLo, int rowHi, long rowIdLo, @Nullable DirectIntList newKeys) {
        if (saved != null) {
            saved.aggregate(input, rowIdLo, rowLo, rowHi, newKeys, null);
            return;
        }
        if (kernels != null) {
            aggregateSlices(input, rowLo, rowHi, rowIdLo, newKeys, null);
            return;
        }
        record.of(input);
        groups.aggregate(this, input, rowLo, rowHi, rowIdLo, newKeys);
    }

    /**
     * Adds the rows of {@code input} to their groups, resuming the call a wait interrupted; a call that starts clears
     * {@code newKeys} first.
     */
    void aggregateSaved(BatchView input, long rowIdLo, DirectIntList newKeys) {
        assert saved != null;
        if (!saved.isStarted) {
            newKeys.clear();
        }
        saved.aggregate(input, rowIdLo, 0, input.getRowCount(), newKeys, null);
    }

    void aggregateSharded(BatchView input, BatchPartialAggregate partial, DirectIntList newKeys) {
        if (kernels != null) {
            aggregateSlices(input, 0, input.getRowCount(), 0, newKeys, partial);
            return;
        }
        record.of(input);
        keyed().aggregateSharded(this, input, partial, newKeys);
    }

    void closePartialMap() {
        keyed().closeMap();
    }

    /**
     * Installs the paged state read by the final result and updated by the partition workers.
     */
    GroupSlots useSlots(int partitionCount) {
        assert kernels != null && slots == null;
        return slots = keyed().slots(partitionCount, kernels.getStateSize());
    }

    long hashKey(Record row) {
        return keyed().hashKey(row);
    }

    /** The index of the first key column in a keyed map record, following its values. */
    int getKeyOffset() {
        return keyed().getKeyOffset();
    }

    /** The source-ordered directory whose sole value is an eight-byte row count. */
    @Nullable Unordered4Map rowCountDirectory() {
        return kernels != null && kernels.size() == 1 && kernels.getKernel(0) == AggregateKernels.CountStar
                && groups instanceof GroupStore.KeyedGroups keyed ? keyed.intDirectory() : null;
    }

    /**
     * The row of its input at which the latest call that added a batch of rows to the groups of a keyed state failed,
     * at a row whose key or input failed.
     */
    int getFailedRow() {
        return saved != null ? saved.row : Math.max(0, sliceLo) + keyed().getFailedRow();
    }

    BatchRecord getRecord() {
        return record;
    }

    /**
     * Adds the rows of {@code input} to their groups, the row of each group a row creates joining {@code newKeys}, and
     * returns the values the functions' per-group sets took, which legacy's sharding trigger counts with the groups.
     */
    long aggregateCounting(BatchView input, DirectIntList newKeys) {
        if (kernels != null) {
            final long cardinality = kernels.cardinality();
            aggregate(input, 0, input.getRowCount(), 0, newKeys);
            return kernels.cardinality() - cardinality;
        }
        final ObjList<GroupByFunction> functions = this.functions.getFunctions();
        for (int i = 0, n = functions.size(); i < n; i++) {
            functions.getQuick(i).resetStats();
        }
        aggregate(input, 0, input.getRowCount(), 0, newKeys);
        long cardinality = 0;
        for (int i = 0, n = functions.size(); i < n; i++) {
            cardinality += functions.getQuick(i).getCardinalityStat();
        }
        return cardinality;
    }

    /**
     * Appends the next {@code count} groups to {@code buffers}, a buffer per output column, the values of the first
     * {@code keyCount} through {@code columns}; {@code interpolation}, see {@link BatchAggregate}, takes each group. A
     * value that fails becomes the error of the rows from its group on, see {@link BatchOperator#deferRowError}, and
     * the groups before it are emitted. Returns the groups emitted.
     */
    int emit(int count, ObjList<ColumnBuffer> buffers, ObjList<Function> columns, int keyCount, @Nullable BatchInterpolation interpolation,
             AsyncQueryErrorState error) {
        int completed = 0;
        if (kernels != null) {
            if (count >= 64 && slots == null && interpolation == null && keyCount == 1 && columns.size() == 2
                    && columns.getQuick(0) instanceof IntColumn key && rowCountDirectory() != null && key.getColumnIndex() == getKeyOffset()) {
                final Unordered4MapCursor cursor = keyed().intOutputCursor();
                if (cursor != null) {
                    cursor.copyIntLong(buffers.getQuick(0).appendFixedRows(count), buffers.getQuick(1).appendFixedRows(count), count);
                    return count;
                }
            }
            if (count > 0 && slots != null && slots.holdsSums() && interpolation == null && keyCount == 1 && columns.size() == 2
                    && columns.getQuick(0) instanceof LongColumn key && key.getColumnIndex() == getKeyOffset()) {
                final Unordered8MapCursor cursor = keyed().longOutputCursor();
                if (cursor != null) {
                    final long sums = buffers.getQuick(1).appendFixedRows(count);
                    cursor.copyLongLong(buffers.getQuick(0).appendFixedRows(count), sums, count);
                    GroupSlots.finishSums(sums, count);
                    return count;
                }
            }
            final boolean releasePages = slots != null && interpolation == null && slots.canReleaseOutputPages();
            final DirectLongList states = kernels.rowStates();
            states.clear();
            states.ensureCapacity(count);
            for (; completed < count; completed++) {
                final Record group = groups.nextGroup();
                for (int i = 0; i < keyCount; i++) {
                    buffers.getQuick(i).appendValue(columns.getQuick(i), group, completed);
                }
                if (interpolation != null) {
                    interpolation.append(group);
                }
                if (slots == null || slots.holdsSums()) {
                    states.add(kernels.stateOfGroup(group));
                } else {
                    final long slot = group.getLong(0);
                    states.add(releasePages ? slots.outputAddress(slot) : slots.addressOf(slot));
                }
            }
            kernels.finish(count, buffers, keyCount);
            if (releasePages) {
                slots.releaseOutputPages();
            }
            return completed;
        }
        final int columnCount = columns.size();
        try {
            for (; completed < count; completed++) {
                final Record group = groups.nextGroup();
                if (interpolation != null) {
                    interpolation.append(group);
                }
                // legacy computes a value when a consumer reads it, so a value that fails, such as a sum past its
                // precision, fails the row of its group when that column of the row is read
                for (int i = 0; i < columnCount; i++) {
                    buffers.getQuick(i).appendValue(columns.getQuick(i), group, completed);
                }
            }
        } catch (RuntimeException e) {
            BatchOperator.deferRowError(error, completed, e);
        }
        return completed;
    }

    /**
     * The aggregates of the state.
     */
    int getAggregateCount() {
        return kernels != null ? kernels.size() : functions.getFunctions().size();
    }

    /**
     * What merges the value of a group of another state of the same aggregation into the value of the same group.
     */
    MapValueMergeFunction getMerger() {
        return kernels != null ? kernels : functions.getMerger();
    }

    AggregateFunctions getFunctionUpdates() {
        assert functions != null;
        return functions;
    }

    /**
     * A map for the groups of this state that a hash shard takes, of the class of the state's own map, whose records
     * copy into it.
     */
    Map newShard(CairoConfiguration configuration, ColumnTypes keyTypes, ColumnTypes valueTypes) {
        return keyed().orderedDirectory() != null
                ? MapFactory.createOrderedMap(configuration, keyTypes, valueTypes, false)
                : GroupStore.createMap(configuration, keyTypes, valueTypes, kernels);
    }

    /**
     * Gives {@code value}, the value of a new group that no row reached yet, the empty value of every aggregate.
     */
    void initializeEmpty(MapValue value) {
        if (kernels != null) {
            kernels.empty(kernels.stateOf(value));
        } else {
            functions.updateEmpty(value);
        }
    }

    MapRecordCursor groupCursor() {
        return keyed().groupCursor();
    }

    boolean hasSavedArguments() {
        return saved != null;
    }

    /**
     * Whether every function's value is the number of rows of the single group, see {@link GroupByFunction#isRowCount()}.
     */
    boolean isCountOnly() {
        if (kernels != null) {
            return isGlobal() && kernels.isRowCountOnly();
        }
        final ObjList<GroupByFunction> functions = this.functions.getFunctions();
        if (!isGlobal() || functions.size() == 0) {
            return false;
        }
        for (int i = 0, n = functions.size(); i < n; i++) {
            if (!functions.getQuick(i).isRowCount()) {
                return false;
            }
        }
        return true;
    }

    boolean isGlobal() {
        return groups instanceof GroupStore.GlobalGroups || groups instanceof GroupStore.KernelGlobalGroups;
    }

    /**
     * Merges the states at {@code states}, of the single group of a state of the same aggregation of kernels over other
     * rows, which rows reached, into the group of this state, see {@link #takeGroupStates}.
     */
    void mergeGroupStates(long states) {
        ((GroupStore.KernelGlobalGroups) groups).mergeStates(states);
    }

    /**
     * Merges the states copied into the last column of the input. The ordered consumer only passes rows of its current bucket.
     */
    void mergeSampleStates(BatchView input, int lo, int hi, int column) {
        final ColumnView states = input.getColumn(column);
        record.of(input);
        for (int row = lo; row < hi; row++) {
            record.setRow(row);
            final MapValue group = groups.group(0, record);
            final long target = kernels.stateOf(group);
            final long source = states.variableAddress(row) + Long.BYTES;
            if (group.isNew()) {
                Vect.memcpy(target, source, kernels.getStateSize());
                group.setNew(false);
            } else {
                kernels.merge(target, source);
            }
        }
    }

    /**
     * Copies this batch's pointer-free kernel states before releasing its groups. The worker registered keys in the
     * insertion order of its map, so the states follow the selected first rows passed to the consumer.
     */
    void publishSampleStates(BatchView output, int column) {
        assert output.getRowCount() == groups.getGroupCount();
        final ColumnBuffer states = output.getBuffer(column, ColumnType.BINARY, output.getRowCount());
        states.clear();
        final MapRecordCursor cursor = groupCursor();
        final MapRecord group = cursor.getRecord();
        while (cursor.hasNext()) {
            states.appendBinary(kernels.stateOf(group.getValue()), kernels.getStateSize());
        }
        states.publish(output.getColumn(column), null);
        groups.clearBucket();
    }

    /**
     * Merges the groups of {@code that}, a state of the same aggregation over other rows, into this state; a group new
     * to this state takes the value of {@code that}.
     */
    void mergePartial(AggregateState that, SqlExecutionCircuitBreaker circuitBreaker) {
        groups.mergePartial(that.groups, this, circuitBreaker);
    }

    void mergeShard(Map destination, Map source, SqlExecutionCircuitBreaker breaker) {
        GroupStore.KeyedGroups.mergeShard(destination, source, getMerger(), breaker);
    }

    MapRecordCursor newGroupCursor() {
        return keyed().newGroupCursor();
    }

    void open(SymbolTableSource input, SqlExecutionContext executionContext, boolean preserveOrder) throws SqlException {
        if (kernels != null) {
            final MemoryTracker tracker = executionContext.getMemoryTracker();
            if (slots != null && !slots.hasNumericKey() && tracker != null && tracker.hasLimit()) {
                kernels.openForSlotSelections(input, executionContext);
            } else {
                kernels.open(input, executionContext);
            }
        }
        groups.open(executionContext.getMemoryTracker());
        if (slots != null) {
            slots.open(executionContext.getMemoryTracker(), kernels.rowStates());
        }
        if (functions != null) {
            functions.open(input, executionContext);
        }
        for (int i = 0, n = keyFunctions.size(); i < n; i++) {
            initializedKeys = i + 1;
            keyFunctions.getQuick(i).init(input, executionContext);
        }
        contiguous = functions != null && isGlobal() && !useScanOrder && saved == null
                ? ContiguousArguments.prepare(functions.getFunctions(), contiguous, preserveOrder) : null;
    }

    /**
     * Gives the groups of {@code destination} at {@code rows} the values of the same groups in this state, which
     * aggregated every row of them, see {@link GroupStore.KeyedGroups#publishGroups(MapRecordCursor, DirectLongList)}.
     */
    void publishGroups(MapRecordCursor destination, DirectLongList rows) {
        keyed().publishGroups(destination, rows);
    }

    /**
     * Gives every group of this state, which {@link #registerKeys} registered, the value of the same group in
     * {@code source}, which aggregated every row of them.
     */
    void publishGroups(AggregateState source, SqlExecutionCircuitBreaker circuitBreaker) {
        keyed().publishGroups(source.keyed(), circuitBreaker);
    }

    void registerKeys(BatchView input) {
        groups.registerKeys(this, input);
    }

    Throwable release(Throwable failure) {
        if (saved != null) {
            saved.reset();
        }
        sliceLo = -1;
        failure = Misc.freeBestEffort(failure, slots);
        failure = groups.release(failure);
        failure = kernels != null ? kernels.release(failure) : functions.release(failure);
        failure = Function.cursorClosed(failure, keyFunctions, initializedKeys);
        initializedKeys = 0;
        return failure;
    }

    /**
     * Transfers the single group's states for {@code ordinal} to {@code sink}, restarting the group for the next
     * morsel. A morsel of the unbroken prefix can merge into its initial state in scan order.
     */
    int takeGroupStates(DirectLongList sink, int ordinal, boolean extendsPrefix) {
        return ((GroupStore.KernelGlobalGroups) groups).takeStates(sink, ordinal, extendsPrefix);
    }

    long rowId(BatchView input, long base, int row) {
        return useScanOrder ? input.getRowId(row) : base + row;
    }

    void useMergedShards(ObjList<Map> shards) {
        keyed().useMergedShards(shards);
    }

    /**
     * Adds the rows {@code [rowLo, rowHi)} of {@code input}, whose first row is the row {@code rowIdLo} of the
     * aggregation's input, to their groups through the kernels, in the hash shards of {@code partial} when not null:
     * in slices of the rows whose arguments the kernels compute at once, see {@link AggregateKernelSet#getSliceRows}.
     * The rows of a slice that created groups join {@code newKeys} at their places in {@code input}. A wait resumes
     * at the slice it interrupted, the slices before it updated.
     */
    private void aggregateSlices(BatchView input, int rowLo, int rowHi, long rowIdLo, @Nullable DirectIntList newKeys,
                                 @Nullable BatchPartialAggregate partial) {
        assert kernels != null;
        int lo = sliceLo >= 0 ? sliceLo : rowLo;
        do {
            final int rows = sliceLo >= 0 ? sliceRows : Math.min(kernels.getSliceRows(), rowHi - lo);
            sliceLo = lo;
            sliceRows = rows;
            final BatchView slice = kernels.slice(input, lo, rows);
            final long keyCount = newKeys != null ? newKeys.size() : 0;
            record.of(slice);
            if (partial != null) {
                keyed().aggregateSharded(this, slice, partial, newKeys);
            } else {
                groups.aggregate(this, slice, 0, rows, rowIdLo + lo, newKeys);
            }
            sliceLo = -1;
            if (newKeys != null && lo > 0) {
                for (long i = keyCount, n = newKeys.size(); i < n; i++) {
                    newKeys.set(i, newKeys.get(i) + lo);
                }
            }
            if (rows > 0) {
                kernels.measureSlice(rows);
            }
            lo += rows;
        } while (lo < rowHi);
    }

    private GroupStore.GlobalGroups global() {
        return (GroupStore.GlobalGroups) groups;
    }

    private GroupStore.KeyedGroups keyed() {
        return (GroupStore.KeyedGroups) groups;
    }

    private static final class ContiguousArguments {
        private final long[] addresses;
        private final int[] columns;
        private final int[] shifts;

        private ContiguousArguments(int count) {
            addresses = new long[count];
            columns = new int[count];
            shifts = new int[count];
        }

        // Resolve direct arguments after init so an execution can select its own argument and type.
        private static @Nullable ContiguousArguments prepare(ObjList<GroupByFunction> functions, @Nullable ContiguousArguments args, boolean preserveOrder) {
            for (int i = 0, n = functions.size(); i < n; i++) {
                final GroupByFunction function = functions.getQuick(i);
                if ((preserveOrder && !(function instanceof GroupByFunction.OrderedBatch)) || !function.supportsBatchComputation()) {
                    return null;
                }
                final Function arg = function.getComputeBatchArg();
                int column = -1;
                int shift = 0;
                if (arg != null) {
                    final int type = function.getComputeBatchArgType();
                    column = GroupByUtils.directArgColumnIndex(arg, type);
                    if (column < 0) {
                        return null;
                    }
                    shift = ColumnType.pow2SizeOf(type);
                }
                if (args == null) {
                    args = new ContiguousArguments(n);
                }
                args.columns[i] = column;
                args.shifts[i] = shift;
                args.addresses[i] = 0;
            }
            return args;
        }

        private boolean bind(BatchView input) {
            for (int i = 0; i < columns.length; i++) {
                if (columns[i] >= 0) {
                    addresses[i] = input.getColumn(columns[i]).contiguousAddress(shifts[i]);
                    if (addresses[i] == 0) {
                        return false;
                    }
                }
            }
            return true;
        }
    }

    // A map value remains valid until the serial owner advances to the next group.
    private final class SavedArguments {
        private final @Nullable AggregateUpdate update;
        // whether the lazy chain kept the row the call resumes at
        private boolean isRowKept;
        // whether a call that a wait interrupted resumes at row, set and function
        private boolean isStarted;
        private int row;
        private int set;
        private MapValue target;

        SavedArguments(@Nullable AggregateUpdate update) {
            this.update = update;
        }

        /**
         * Adds the rows {@code [rowLo, rowHi)} of {@code input} to their groups, reading them through {@code lazy} when
         * not null, and resumes at the call a wait interrupted when the same rows come again.
         */
        void aggregate(BatchView input, long rowIdLo, int rowLo, int rowHi, @Nullable DirectIntList newKeys, @Nullable BatchLazyProjection lazy) {
            final Record rowRecord;
            if (lazy == null) {
                record.of(input);
                rowRecord = record;
            } else {
                rowRecord = lazy.getRecord();
            }
            final int setCount = groups.getSetCount();
            if (!isStarted) {
                row = rowLo;
                isStarted = true;
                if (lazy != null) {
                    lazy.of(input);
                }
            }
            assert rowLo <= row && row <= rowHi;
            for (; row < rowHi; row++) {
                if (lazy == null) {
                    record.setRow(row);
                } else if (!isRowKept) {
                    // a wait in a filter of the chain resumes the filters of the row
                    if (!lazy.toRow(row)) {
                        continue;
                    }
                    isRowKept = true;
                }
                for (; set < setCount; set++) {
                    if (target == null) {
                        target = groups.group(set, rowRecord);
                        if (newKeys != null && target.isNew()) {
                            newKeys.add(row);
                        }
                    }
                    final long rowId = rowId(input, rowIdLo, row);
                    if (update == null) {
                        kernels.selectGroupingSet(set);
                        kernels.updateRow(kernels.stateOf(target), rowRecord, rowId, target.isNew());
                    } else {
                        update.updateGroup(target, rowRecord, rowId);
                    }
                    target.setNew(false);
                    target = null;
                }
                set = 0;
                isRowKept = false;
            }
            isStarted = false;
        }

        void reset() {
            target = null;
            row = set = 0;
            isRowKept = isStarted = false;
            if (update == null) {
                kernels.resetRow();
            } else {
                update.reset();
            }
        }
    }
}
