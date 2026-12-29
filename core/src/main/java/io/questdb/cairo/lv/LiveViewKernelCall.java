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

package io.questdb.cairo.lv;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.OrderedMap;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapRecord;
import io.questdb.cairo.map.MapRecordCursor;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.cairo.sql.WindowSPI;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchRecord;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.window.LiveViewWindowKernels;
import io.questdb.griffin.engine.functions.window.BasePartitionedWindowFunction;
import io.questdb.griffin.engine.functions.window.LiveViewWindowFunctionPlan;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByAllocatorFactory;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The window state of a call of a live view that refreshes on kernels, see {@link LiveViewWindowKernels}, behind the
 * window function contract through which the view's checkpoints, anchor dispatch, repairs and frontier sweep read and
 * change window state. The kernel keeps the state of each partition in a record of the call's arena, which never moves;
 * a map keyed as legacy's function of the call keys its partitions holds the address of each partition's record, and a
 * call without PARTITION BY keeps one record. The call's codec writes and reads the state as legacy's function does, so
 * a checkpoint restores on either engine. The state belongs to the view across its refreshes, as legacy's functions do,
 * and is bounded by the partitions the map holds: the frontier sweep that drops partitions moves the records of the
 * others to a new arena and frees the old one.
 * <p>
 * The view's stage folds the rows of a batch through the kernel, see {@link #fold}. A checkpoint boundary that freezes
 * the state between two rows of a batch, and the frontier sweep, first have the stage fold the rows before that row,
 * see {@link BatchLiveViewWindow#foldPending}. The anchor dispatch resets only the partition of the row it dispatches,
 * before the row folds: the call records the reset and applies it as the fold reaches the row.
 * <p>
 * The compiler supplies the checkpoint identity, key layout and result type. A binding can transfer its EXPLAIN
 * expressions and, when its value slots match the kernel's, its empty partition map. The call keeps the dirty set of
 * partitions the anchor dispatch saw since the last seal, with the partitions the frontier sweep drops marked in it,
 * where legacy's function keeps one, see {@link LiveViewWindowKernels#isDirtyTracked}, so that a seal writes those
 * partitions only; a reset leaves no tombstone, since the anchor dispatch revives the partition it resets on the same
 * row.
 */
final class LiveViewKernelCall extends BasePartitionedWindowFunction {
    private static final int STATE_VALUE_INDEX = 0;
    // the marker of a partition the frontier sweep dropped, in the dirty set's value
    private static final int TOMBSTONE_VALUE_INDEX = 1;
    private final int call;
    private final CairoConfiguration configuration;
    private final @Nullable LiveViewWindowFunctionPlan windowPlan;
    private final boolean hasSparsePartitions;
    private final boolean isDirtyTracked;
    private final boolean isPartitionCreatedOnReset;
    private final LiveViewWindowKernels kernels;
    private final String name;
    // Other window families still render their SQL plan through the compiled function.
    private final @Nullable WindowFunction planBinding;
    // the rows of the stage's batch whose partitions the anchor dispatch reset before they fold, ascending
    private final IntList resetRows = new IntList(BatchRuntime.BATCH_ROW_COUNT);
    // log2 of the bytes of a result
    private final int resultShift;
    private final BatchRecord rows = new BatchRecord();
    // Both projections expose this call's map and arena. Each retains its own checkpoint identity and dirty set.
    private final LiveViewKernelCall stateOwner;
    private final int resultType;
    private final int ringScalarWords;
    private final int ringValueKind;
    private final int stateFixedLength;
    private final int stateSize;
    private final BatchLiveViewWindow window;
    // the arena the frontier sweep moves the records of the partitions it keeps to, see #retainPartitions
    private GroupByAllocator compactionStates;
    // the rows of the last fold whose partition the call found, which may have changed the state
    private int foldedRows;
    private RuntimeException keyFailure;
    // the first of resetRows that no fold applied yet
    private int resetRowsLo;
    // the state record of a call without PARTITION BY, 0 while it holds none
    private long scalarState;
    // the arena of the state records
    private GroupByAllocator states;

    /**
     * Takes the call's PARTITION BY functions from the kernels and its checkpoint metadata from the compiler.
     */
    LiveViewKernelCall(CairoConfiguration configuration, WindowFunction binding, LiveViewWindowKernels kernels, int call, int resultType,
                       BatchLiveViewWindow window, @Nullable LiveViewKernelCall owner) {
        super(
                owner == null ? initialPartitionMap(configuration, binding, kernels.getKeyTypes(call), LONG_WITH_TOMBSTONE) : null,
                new VirtualRecord(keyFunctions(kernels, call)),
                kernels.getKeySink(call),
                null
        );
        this.configuration = configuration;
        this.planBinding = binding instanceof LiveViewWindowFunctionPlan.Binding ? null : binding;
        this.name = binding.getName();
        this.resultType = resultType;
        this.ringScalarWords = binding.checkpointRingScalarWords();
        this.ringValueKind = binding.checkpointRingValueKind();
        this.stateFixedLength = binding.checkpointStateFixedLength();
        this.kernels = kernels;
        this.call = call;
        this.window = window;
        this.stateSize = kernels.getStateSize(call);
        this.resultShift = ColumnType.pow2SizeOf(resultType);
        this.stateOwner = owner == null ? this : owner;
        this.states = owner == null ? GroupByAllocatorFactory.createAllocator(configuration, false) : null;
        this.hasSparsePartitions = kernels.hasSparsePartitions(call);
        this.isPartitionCreatedOnReset = kernels.isPartitionCreatedOnReset(call);
        this.isDirtyTracked = kernels.isDirtyTracked(call) && !kernels.hasRingCheckpoint(call);
        assert binding.checkpointStateFormatVersion() == kernels.getFormatVersion(call);
        assert resultType == binding.getType();
        assert isSameTypes(binding.getCheckpointKeyColumnTypes(), kernels.getKeyTypes(call));
        setCheckpointCompilerMetadata(binding.checkpointFunctionIdentity(), binding.checkpointDependency());
        if (binding instanceof LiveViewWindowFunctionPlan.Binding compiled) {
            if (owner == null) {
                map = compiled.takePartitionMap();
                final ColumnTypes keys = kernels.getKeyTypes(call);
                if (map == null && keys != null) {
                    // Preserve the scalar map's partition order when replacing its value slots with a native state pointer.
                    map = newPartitionMap(configuration, binding.getPartitionMap(), keys, LONG_WITH_TOMBSTONE, false);
                }
            }
            windowPlan = compiled.takeWindowPlan(partitionByRecord.getFunctions());
        } else {
            windowPlan = null;
        }
        if (stateOwner.map != null) {
            tombstoneValueIndex = TOMBSTONE_VALUE_INDEX;
        }
    }

    @Override
    public int checkpointRingScalarWords() {
        return ringScalarWords;
    }

    @Override
    public int checkpointRingValueKind() {
        return ringValueKind;
    }

    @Override
    public int checkpointStateFixedLength() {
        return stateFixedLength;
    }

    @Override
    public int checkpointStateFormatVersion() {
        return kernels.getFormatVersion(call);
    }

    @Override
    public void close() {
        super.close();
        scalarState = 0;
        Misc.free(states);
        Misc.free(compactionStates);
        Misc.free(planBinding);
        Misc.free(windowPlan);
    }

    @Override
    public void freezeCheckpointRingState(LiveViewCheckpointRingStateSink sink, MapValue value) {
        window.foldPending();
        kernels.freezeRing(call, sink, value.getLong(STATE_VALUE_INDEX));
    }

    @Override
    public void freezeCheckpointState(LiveViewStatePageWriter sink, @Nullable MapValue value) {
        window.foldPending();
        kernels.freeze(call, sink, value == null ? stateOwner.scalarState : value.getLong(STATE_VALUE_INDEX));
    }

    @Override
    public ColumnTypes getCheckpointKeyColumnTypes() {
        return kernels.getKeyTypes(call);
    }

    @Override
    public int getCheckpointKeyStartIndex() {
        return LONG_WITH_TOMBSTONE.getColumnCount();
    }

    @Override
    public String getName() {
        return name;
    }

    @Override
    public Map getPartitionMap() {
        window.foldPending();
        return stateOwner.map;
    }

    @Override
    public int getPassCount() {
        return ZERO_PASS;
    }

    @Override
    public int getType() {
        return resultType;
    }

    @Override
    public boolean isCheckpointDirtyTracked() {
        return isDirtyTracked;
    }

    boolean hasSharedStateOwner() {
        return stateOwner != this;
    }

    /**
     * Adds the partition of {@code record} to the dirty set on its first cadence touch, where legacy's function keeps
     * one; a reset leaves no tombstone to revive.
     */
    @Override
    public void markPartitionAlive(Record record, boolean isFirstCadenceTouch) {
        if (isFirstCadenceTouch && isDirtyTracked) {
            markCheckpointPartitionDirty(record);
        }
    }

    @Override
    public void onCheckpointRestoreBegin() {
        super.onCheckpointRestoreBegin();
        if (stateOwner != this && stateOwner.map != null) {
            // The reader restores every logical root independently. Both roots describe the same physical state,
            // and each restore starts with an empty map so the reader can check its own keys for duplicates.
            stateOwner.map.reopen();
            stateOwner.map.clear();
        }
        stateOwner.clearStates();
    }

    @Override
    public void pass1(Record record, long recordOffset, WindowSPI spi) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void reopen() {
        super.reopen();
        if (stateOwner != this) {
            return;
        }
        states.reopen();
        if (map == null && scalarState == 0) {
            clearStates();
        }
    }

    @Override
    public void reset() {
        super.reset();
        scalarState = 0;
        Misc.free(states);
        compactionStates = Misc.free(compactionStates);
    }

    /**
     * Records that the partition of the row the anchor dispatch dispatches, {@code record}, resets before the row folds,
     * see {@link #fold}; a call without PARTITION BY resets nothing, as legacy's does not.
     */
    @Override
    public void resetPartition(Record record) {
        if (map != null) {
            resetRows.add(window.getDispatchedRow());
        }
    }

    @Override
    public void restoreCheckpointRingState(LiveViewCheckpointRingStateSource source, MapValue value) {
        final GroupByAllocator heap = stateOwner.states;
        final long state = heap.malloc(stateSize);
        kernels.restoreRing(call, source, state, heap);
        value.putLong(STATE_VALUE_INDEX, state);
        value.putByte(TOMBSTONE_VALUE_INDEX, (byte) 0);
    }

    /**
     * Restores a partition's state into a new record. A failure leaves the partition's entry without a record, and the
     * view then clears its state before it folds a row, as a failed restore always does.
     */
    @Override
    public long restoreCheckpointState(LiveViewStatePageReader source, long offset, @Nullable MapValue value) {
        if (value == null) {
            return kernels.restore(call, source, offset, stateOwner.scalarState, stateOwner.states);
        }
        final long state = stateOwner.states.malloc(stateSize);
        final long end = kernels.restore(call, source, offset, state, stateOwner.states);
        value.putLong(STATE_VALUE_INDEX, state);
        value.putByte(TOMBSTONE_VALUE_INDEX, (byte) 0);
        return end;
    }

    /**
     * For a call that prunes its map, keeps the partitions of {@code survivingKeys} and moves their records to the other
     * arena and frees the records of the partitions it dropped with the old one. A failure leaves every entry naming a
     * record of one of the two arenas, which both stay until the next sweep or clear frees what nothing names. The rows
     * that wait for the fold fold first, so that the partitions they create enter the rebuilt map in the order legacy's
     * does, and the seals list the partitions in legacy's order.
     */
    @Override
    public void retainPartitions(Map survivingKeys, RecordSink survivingKeySink, boolean hasRecordedCheckpointRemovals) {
        window.foldPending();
        if (stateOwner != this || kernels.retainsExpiredPartitions(call)) {
            // The anchor sweeps a shared map through its contributor. LAG keeps its entire map across the sweep.
            if (!hasRecordedCheckpointRemovals) {
                checkpointBaselineGeneration = Numbers.LONG_NULL;
                isCheckpointFullScanRequired = true;
            }
            return;
        }
        super.retainPartitions(survivingKeys, survivingKeySink, hasRecordedCheckpointRemovals);
        if (map == null) {
            return;
        }
        if (compactionStates == null) {
            compactionStates = GroupByAllocatorFactory.createAllocator(configuration, false);
            compactionStates.setMemoryTracker(memoryTracker);
        }
        compactionStates.reopen();
        final MapRecordCursor cursor = map.getCursor();
        final MapRecord record = map.getRecord();
        while (cursor.hasNext()) {
            final MapValue value = record.getValue();
            final long state = compactionStates.malloc(stateSize);
            kernels.copyState(call, value.getLong(STATE_VALUE_INDEX), state, compactionStates);
            value.putLong(STATE_VALUE_INDEX, state);
        }
        final GroupByAllocator dropped = states;
        states = compactionStates;
        compactionStates = dropped;
        dropped.clear();
    }

    @Override
    public void setMemoryTracker(@Nullable MemoryTracker tracker) {
        super.setMemoryTracker(tracker);
        if (states != null) {
            states.setMemoryTracker(tracker);
        }
        if (compactionStates != null) {
            compactionStates.setMemoryTracker(tracker);
        }
    }

    @Override
    public boolean supportsCheckpointRingState() {
        return kernels.hasRingCheckpoint(call);
    }

    @Override
    public boolean supportsCheckpointState() {
        return true;
    }

    @Override
    public void toPlan(PlanSink sink) {
        if (planBinding != null) {
            planBinding.toPlan(sink);
        } else {
            windowPlan.toPlan(sink);
        }
    }

    /**
     * Called after this call replaces the compiled function in the factory's owning columns.
     */
    void releaseCompilerBinding(WindowFunction binding) {
        if (binding != planBinding) {
            Misc.free(binding);
        }
    }

    @Override
    public void toTop() {
        super.toTop();
        if (stateOwner == this) {
            clearStates();
        }
    }

    private static @Nullable Map initialPartitionMap(CairoConfiguration configuration, WindowFunction binding, @Nullable ColumnTypes keys, ColumnTypes values) {
        if (keys == null || binding instanceof LiveViewWindowFunctionPlan.Binding) {
            return null;
        }
        return newPartitionMap(configuration, binding.getPartitionMap(), keys, values, true);
    }

    private static ObjList<Function> keyFunctions(LiveViewWindowKernels kernels, int call) {
        final ObjList<Function> functions = kernels.takeKeyFunctions(call);
        return functions == null ? new ObjList<>() : functions;
    }

    private static Map newPartitionMap(CairoConfiguration configuration, @Nullable Map prototype, ColumnTypes keys, ColumnTypes values, boolean openOnInit) {
        // A checkpoint enumerates the partitions in map order, including after a frontier sweep.
        return prototype instanceof OrderedMap
                ? MapFactory.createOrderedMap(configuration, keys, values, openOnInit)
                : MapFactory.createUnorderedMap(configuration, keys, values, 0, false, openOnInit);
    }

    private static boolean isSameTypes(@Nullable ColumnTypes a, @Nullable ColumnTypes b) {
        if (a == null || b == null) {
            return a == b;
        }
        if (a.getColumnCount() != b.getColumnCount()) {
            return false;
        }
        for (int i = 0, n = a.getColumnCount(); i < n; i++) {
            if (a.getColumnType(i) != b.getColumnType(i)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Frees the records of the partitions, which the map no longer holds, or initializes the record of a call without
     * PARTITION BY, which takes it at its first open.
     */
    private void clearStates() {
        states.reopen();
        if (map != null) {
            states.clear();
            if (compactionStates != null) {
                compactionStates.clear();
            }
            return;
        }
        if (scalarState == 0) {
            scalarState = states.malloc(stateSize);
        }
        kernels.initialize(call, scalarState);
    }

    private MapKey partitionKeyAt(int row) {
        rows.setRow(row);
        partitionByRecord.of(rows);
        final MapKey key = map.withKey();
        key.put(partitionByRecord, partitionBySink);
        return key;
    }

    private int stream(int inputLo, int lo, int hi, long rowStates, long output) {
        final long offset = (long) lo << resultShift;
        return lo + kernels.stream(call, inputLo + lo, hi - lo, rowStates + ((long) lo << 3), output + offset, lo, states);
    }

    /**
     * Releases pending resets and any saved key error when the stage finishes or abandons a batch.
     */
    void clearPending() {
        keyFailure = null;
        resetRows.clear();
        resetRowsLo = 0;
    }

    /**
     * Folds rows {@code [firstRow, firstRow + count)} of the stage's batch, rows {@code [lo, lo + count)} of
     * {@code input}, in order, into the partitions of the call, and writes the call's result of each at {@code output};
     * {@code rowStates} has room for the state address of each row. A row whose partition the anchor dispatch reset
     * resets the partition's state after the rows before it fold; the reset of a partition the row creates leaves the
     * state the partition starts with. Returns the number of rows completed before the first kernel error.
     */
    int fold(BatchView input, int lo, int firstRow, int count, long rowStates, long output) {
        foldedRows = 0;
        if (map == null) {
            for (int i = 0; i < count; i++) {
                Unsafe.putLong(rowStates + ((long) i << 3), scalarState);
            }
            foldedRows = count;
            return stream(firstRow, 0, count, rowStates, output);
        }
        rows.of(input);
        int runLo = 0;
        for (int i = 0; i < count; i++) {
            final MapKey key;
            try {
                key = partitionKeyAt(lo + i);
            } catch (RuntimeException failure) {
                BatchOperator.checkRowError(failure);
                // A pending result of this call, or a later projection, may fail on an earlier row.
                final int completed = i == runLo ? i : stream(firstRow, runLo, i, rowStates, output);
                if (completed == i) {
                    keyFailure = failure;
                }
                return completed;
            }
            final MapValue found = key.findValue();
            final boolean reset = resetRowsLo < resetRows.size() && resetRows.getQuick(resetRowsLo) == firstRow + i;
            if (reset) {
                resetRowsLo++;
            }
            final long state;
            if (found == null) {
                if (hasSparsePartitions && !(reset && isPartitionCreatedOnReset)
                        && kernels.writeAbsentPartition(call, firstRow + i, output + ((long) i << resultShift))) {
                    // The anchor dispatch already included this key in its dirty set, in input order.
                    // A delta seal must remove a previously evicted key or skip a key that never had state.
                    // If a later row creates its state, the seal writes that live value.
                    markCheckpointPartitionEvicted(partitionByRecord, partitionBySink);
                    if (i > runLo) {
                        final int stop = stream(firstRow, runLo, i, rowStates, output);
                        if (stop < i) {
                            return stop;
                        }
                    }
                    runLo = i + 1;
                    foldedRows = i + 1;
                    continue;
                }
                // the record first, so that a failure to allocate it leaves the map without the partition
                state = states.malloc(stateSize);
                kernels.initialize(call, state);
                final MapValue value = key.createValue();
                value.putLong(STATE_VALUE_INDEX, state);
                value.putByte(TOMBSTONE_VALUE_INDEX, (byte) 0);
            } else {
                state = found.getLong(STATE_VALUE_INDEX);
            }
            if (reset && found != null) {
                final int stop = stream(firstRow, runLo, i, rowStates, output);
                if (stop < i) {
                    return stop;
                }
                runLo = i;
                kernels.reset(call, state);
            }
            Unsafe.putLong(rowStates + ((long) i << 3), state);
            foldedRows = i + 1;
        }
        final int completed = stream(firstRow, runLo, count, rowStates, output);
        if (resetRowsLo == resetRows.size()) {
            clearPending();
        }
        return completed;
    }

    /**
     * Evaluates the failed input row's own key before its value, when its bound function does.
     */
    void readKeyBeforeArgumentFailure(BatchView input, int row) {
        if (map != null && kernels.readsKeyBeforeValue(call)) {
            rows.of(input);
            partitionKeyAt(row);
        }
    }

    void raiseKeyFailure() {
        if (keyFailure != null) {
            final RuntimeException failure = keyFailure;
            keyFailure = null;
            throw failure;
        }
    }

    /**
     * Whether the last {@link #fold} found the partition of a row, after which the call's state may have changed.
     */
    boolean hasFolded() {
        return foldedRows > 0;
    }

    @Override
    protected Map newCompactionScratch() {
        // Shared projections still track dirty keys for their own checkpoint roots.
        final Map partitionMap = stateOwner.map;
        return partitionMap == null ? null : newPartitionMap(configuration, partitionMap, getCheckpointKeyColumnTypes(), LONG_WITH_TOMBSTONE, true);
    }
}
