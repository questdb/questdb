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
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.RecordSinkSPI;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapRecord;
import io.questdb.cairo.map.MapRecordCursor;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.map.OrderedMap;
import io.questdb.cairo.map.Unordered4Map;
import io.questdb.cairo.map.Unordered4MapCursor;
import io.questdb.cairo.map.Unordered8MapCursor;
import io.questdb.cairo.map.MapValueMergeFunction;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.batch.kernel.AggregateKernels;
import io.questdb.griffin.engine.groupby.FlyweightPackedMapValue;
import io.questdb.griffin.engine.groupby.NullingRecord;
import io.questdb.griffin.engine.groupby.SimpleMapValue;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

/**
 * Where the groups of an {@link AggregateState} live, which its descriptor chooses: the single group of an aggregation
 * without keys ({@link GlobalGroups}), a map by key ({@link KeyedGroups}) or a map per grouping set
 * ({@link GroupingSetGroups}). A store finds the group of a row, adds rows to their groups through the state's updater,
 * merges the groups of another store of the same aggregation, and hands its groups out one by one.
 */
abstract class GroupStore implements QuietCloseable {

    /**
     * The groups of an aggregation keyed by {@code keyColumns} and the values of {@code keyFunctions}, laid out by
     * {@code keyTypes}, or the single group when there are no keys. {@code isOrdered}: the groups come out in the order
     * of their first rows, whatever the key.
     */
    static GroupStore of(CairoConfiguration configuration, BytecodeAssembler asm, RecordMetadata inputMetadata, ColumnFilter keyColumns,
                         ArrayColumnTypes keyTypes, ArrayColumnTypes valueTypes, ObjList<Function> keyFunctions, boolean isOrdered) {
        return keyTypes.getColumnCount() > 0
                ? new KeyedGroups(configuration, asm, inputMetadata, keyColumns, keyTypes, valueTypes, keyFunctions, isOrdered, null)
                : new GlobalGroups(valueTypes);
    }

    /**
     * The groups of an aggregation whose calls {@code kernels} evaluate, keyed as {@link #of} keys them, or the single
     * group when there are no keys. A map's value holds the kernels' states of its group, see
     * {@link AggregateKernelSet#layOutValues}, so the map is the one legacy's functions get and the groups come out in
     * legacy's order; {@code isOrdered}: see {@link #of}.
     */
    static GroupStore ofKernels(CairoConfiguration configuration, BytecodeAssembler asm, RecordMetadata inputMetadata, ColumnFilter keyColumns,
                                ArrayColumnTypes keyTypes, ArrayColumnTypes valueTypes, ObjList<Function> keyFunctions, AggregateKernelSet kernels,
                                boolean isOrdered) {
        return keyTypes.getColumnCount() > 0
                ? new KeyedGroups(configuration, asm, inputMetadata, keyColumns, keyTypes, valueTypes, keyFunctions, isOrdered, kernels)
                : new KernelGlobalGroups(valueTypes, kernels);
    }

    /**
     * Creates the map of the groups of an aggregation keyed by {@code keyTypes} whose values are {@code valueTypes}: the
     * values of legacy's functions, the kernels' states or the ids of their stable slots. With {@code kernels}, the
     * implementation is chosen from the equivalent serial aggregate, see {@link AggregateKernelSet#getMapValueSize}.
     */
    static Map createMap(CairoConfiguration configuration, ColumnTypes keyTypes, ColumnTypes valueTypes, @Nullable AggregateKernelSet kernels) {
        if (kernels == null) {
            return MapFactory.createUnorderedMap(configuration, keyTypes, valueTypes, true, false);
        }
        return MapFactory.createUnorderedMap(configuration, keyTypes, valueTypes, kernels.getMapValueSize(), true, false);
    }

    /**
     * A token of the places of the values of {@code map}, which changes when the map moves a value: an unordered map
     * moves its entries as it rehashes, an OrderedMap as its key heap grows, and both grow their capacities then. A
     * look-up copies its key into the map first, which grows an OrderedMap's heap when the key does not fit after the
     * last value, even a key the map holds, so the groups that a batch looks up again after the map grew are looked up
     * again until the token holds; each growth at least doubles the heap, after which every key the map holds fits.
     */
    private static long layoutOf(@Nullable Map map) {
        return map != null && map.isOpen() ? map.getKeyCapacity() + map.getKeyMemorySize() : 0;
    }

    /**
     * Adds the rows {@code [rowLo, rowHi)} of {@code input}, which the state's record reads, to their groups; the row
     * of each group a row creates joins {@code newKeys} when not null. {@code rowIdLo}: the row id of the input's first
     * row.
     */
    abstract void aggregate(AggregateState state, BatchView input, int rowLo, int rowHi, long rowIdLo, @Nullable DirectIntList newKeys);

    void clearBucket() {
        throw new AssertionError("only bucketed input resets groups");
    }

    abstract long getGroupCount();

    /**
     * The grouping sets, each of which gives every row a group.
     */
    abstract int getSetCount();

    /**
     * The value of the group of {@code row} in grouping set {@code set}, which a new group creates; it stays valid
     * until the owner looks up another group.
     */
    abstract MapValue group(int set, Record row);

    /**
     * Merges the groups of {@code that}, a store of the same aggregation over other rows. Merged values may keep
     * pointing into the allocator of the state of {@code that}, which must stay open until this store is released.
     */
    abstract void merge(GroupStore that, AggregateState state);

    /**
     * Merges the groups of {@code that}, the store of a partial state of the same aggregation, checking
     * {@code circuitBreaker} as a large merge goes on.
     */
    void mergePartial(GroupStore that, AggregateState state, SqlExecutionCircuitBreaker circuitBreaker) {
        merge(that, state);
    }

    /**
     * The record of the next group, which the output functions read; call it once per group after
     * {@link #toFirstGroup}. A group of a store of kernels holds their states as its value, see
     * {@link AggregateKernelSet#stateOf}: a map record's value, or the value itself of the single group of a keyless
     * store.
     */
    abstract Record nextGroup();

    abstract void open(MemoryTracker memoryTracker);

    /**
     * Registers the groups of the rows of {@code input}, which a merge of partial states then gives their values. A
     * store without keys has its group from the start, and grouping sets never merge partial states: neither has
     * anything to register.
     */
    void registerKeys(AggregateState state, BatchView input) {
    }

    /**
     * Drops the groups of an execution; the store opens again for the next one.
     */
    abstract @Nullable Throwable release(@Nullable Throwable failure);

    /**
     * Ends aggregation and positions before the first group: see {@link #nextGroup()}.
     */
    abstract void toFirstGroup(AggregateState state);

    /**
     * The single group of an aggregation without keys, which exists even without input rows.
     */
    static final class GlobalGroups extends GroupStore {
        final SimpleMapValue value;

        private GlobalGroups(ArrayColumnTypes valueTypes) {
            // malloc(0) counts an allocation that free() does not
            value = new SimpleMapValue(Math.max(valueTypes.getColumnCount(), 1));
        }

        @Override
        public void close() {
            Misc.free(value);
        }

        @Override
        void aggregate(AggregateState state, BatchView input, int rowLo, int rowHi, long rowIdLo, @Nullable DirectIntList newKeys) {
            state.getFunctionUpdates().aggregateGlobal(value, state, input, rowLo, rowHi, rowIdLo);
        }

        @Override
        long getGroupCount() {
            return 1;
        }

        @Override
        int getSetCount() {
            return 1;
        }

        @Override
        MapValue group(int set, Record row) {
            return value;
        }

        @Override
        void merge(GroupStore that, AggregateState state) {
            final SimpleMapValue other = ((GlobalGroups) that).value;
            if (other.isNew()) {
                return;
            }
            if (value.isNew()) {
                value.copy(other);
                value.setNew(false);
            } else {
                state.getFunctionUpdates().mergeGlobal(value, other, state.isCountOnly());
            }
        }

        @Override
        Record nextGroup() {
            return value;
        }

        @Override
        void open(MemoryTracker memoryTracker) {
            value.setNew(true);
        }

        @Override
        @Nullable Throwable release(@Nullable Throwable failure) {
            return failure;
        }

        @Override
        void toFirstGroup(AggregateState state) {
            if (value.isNew()) {
                state.initializeEmpty(value);
            }
        }
    }

    /**
     * A single slot of kernel state. The global aggregate keeps it for the execution and a keyless SAMPLE BY
     * reuses it for each contiguous run of one bucket.
     */
    private abstract static class KernelSingleGroup extends GroupStore {
        final AggregateKernelSet kernels;
        final FlyweightPackedMapValue value;
        private final DirectLongList slot;

        KernelSingleGroup(ArrayColumnTypes valueTypes, AggregateKernelSet kernels) {
            this.kernels = kernels;
            value = new FlyweightPackedMapValue(valueTypes);
            slot = new DirectLongList((value.getSizeInBytes() + Long.BYTES - 1) / Long.BYTES, MemoryTag.NATIVE_GROUP_BY_FUNCTION, true);
        }

        @Override
        public void close() {
            slot.close();
            value.of(0, 0, true);
        }

        @Override
        void aggregate(AggregateState state, BatchView input, int rowLo, int rowHi, long rowIdLo, @Nullable DirectIntList newKeys) {
            assert rowLo == 0 && rowHi == input.getRowCount();
            kernels.prepare(input, rowIdLo, rowHi);
            final int stop = kernels.reduce(value.getValueAddress(), value.isNew(), rowHi);
            if (stop > 0) {
                value.setNew(false);
            }
            if (stop < rowHi) {
                kernels.raise();
            }
        }

        @Override
        int getSetCount() {
            return 1;
        }

        @Override
        MapValue group(int set, Record row) {
            return value;
        }

        @Override
        Record nextGroup() {
            return value;
        }

        @Override
        void open(MemoryTracker memoryTracker) {
            slot.setMemoryTracker(memoryTracker);
            slot.reopen();
            value.of(0, slot.getAddress(), true);
        }

        @Override
        @Nullable Throwable release(@Nullable Throwable failure) {
            close();
            return failure;
        }
    }

    /** The single group of a global aggregate exists even when it receives no rows. */
    static final class KernelGlobalGroups extends KernelSingleGroup {
        private KernelGlobalGroups(ArrayColumnTypes valueTypes, AggregateKernelSet kernels) {
            super(valueTypes, kernels);
        }

        /**
         * Adds {@code rowCount} rows to the group of an open store, without reading them, through kernels that count rows
         * alone.
         */
        void aggregateRows(long rowCount) {
            assert value.isNew() && kernels.isRowCountOnly();
            kernels.addRows(value.getValueAddress(), rowCount);
            value.setNew(false);
        }

        @Override
        long getGroupCount() {
            return 1;
        }

        @Override
        void merge(GroupStore that, AggregateState state) {
            final KernelGlobalGroups other = (KernelGlobalGroups) that;
            if (!other.value.isNew()) {
                mergeStates(other.value.getValueAddress());
            }
        }

        /**
         * Merges the states at {@code source}, states of the group that rows reached, into the group's states.
         */
        void mergeStates(long source) {
            if (value.isNew()) {
                Vect.memcpy(value.getValueAddress(), source, kernels.getStateSize());
                value.setNew(false);
            } else {
                kernels.merge(value.getValueAddress(), source);
            }
        }

        /**
         * Saves the group with its ordinal when rows reached it, then restarts the group. Consecutive morsels from the
         * start of the scan can fold into one saved record in their original merge order. Returns the longs in one state.
         */
        int takeStates(DirectLongList sink, int ordinal, boolean extendsPrefix) {
            final int words = (kernels.getStateSize() + Long.BYTES - 1) >>> 3;
            if (!value.isNew()) {
                if (extendsPrefix && sink.size() > 0) {
                    // The first word is the ordinal. This prefix is the first state the final merge will consume.
                    kernels.merge(sink.getAddress() + Long.BYTES, value.getValueAddress());
                } else {
                    sink.add(ordinal);
                    sink.ensureCapacity(words);
                    final long pos = sink.size();
                    Vect.memcpy(sink.getAddress() + (pos << 3), value.getValueAddress(), kernels.getStateSize());
                    sink.setPos(pos + words);
                }
                value.setNew(true);
            }
            return words;
        }

        @Override
        void toFirstGroup(AggregateState state) {
            if (value.isNew()) {
                kernels.empty(value.getValueAddress());
            }
        }
    }

    /** The one active bucket of a serial keyless SAMPLE BY, whose timestamp follows its aggregate state. */
    static final class KernelBucketGroups extends KernelSingleGroup {
        private final int bucketColumn;
        private final int bucketSlot;

        KernelBucketGroups(ArrayColumnTypes valueTypes, AggregateKernelSet kernels, int bucketColumn) {
            super(new ArrayColumnTypes().addAll(valueTypes).add(ColumnType.LONG), kernels);
            this.bucketSlot = valueTypes.getColumnCount();
            this.bucketColumn = bucketColumn;
        }

        @Override
        void aggregate(AggregateState state, BatchView input, int rowLo, int rowHi, long rowIdLo, @Nullable DirectIntList newKeys) {
            if (value.isNew() && rowLo < rowHi) {
                final BatchRecord record = state.getRecord();
                record.setRow(rowLo);
                value.putTimestamp(bucketSlot, record.getTimestamp(bucketColumn));
            }
            super.aggregate(state, input, rowLo, rowHi, rowIdLo, newKeys);
        }

        @Override
        void clearBucket() {
            value.setNew(true);
        }

        @Override
        long getGroupCount() {
            return value.isNew() ? 0 : 1;
        }

        @Override
        MapValue group(int set, Record row) {
            if (value.isNew()) {
                value.putTimestamp(bucketSlot, row.getTimestamp(bucketColumn));
            }
            return value;
        }

        @Override
        void merge(GroupStore that, AggregateState state) {
            throw new AssertionError("a streaming bucket has no partial states");
        }

        @Override
        void toFirstGroup(AggregateState state) {
        }
    }

    /**
     * The groups of an aggregation with grouping sets, a map per set: each row joins one group of every set, and the
     * groups come out set by set, as legacy emits them. A set's key reads the input columns of the keys it rolls up as
     * NULL, while computed keys and aggregates read the row as it is. A set that rolls up every key has its group even
     * without input rows. Each set keeps the order of its own map.
     */
    static class GroupingSetGroups extends MapGroups {
        private final IntList emptySets = new IntList();
        private final @Nullable RecordSink functionSink;
        private final ObjList<NullingRecord> keyRecords = new ObjList<>();
        private final RecordSink sink;
        // the first failure of a key at the earliest row, of the first set at that row, that row and that set, and the
        // earliest row and its first set at which a kernel reads a failed input, see aggregate
        private int inputFailureRow;
        private int inputFailureSet;
        private @Nullable RuntimeException keyFailure;
        private int keyFailureRow;
        private int keyFailureSet;
        // the layout of the map of the set a batch looks up, as the batch started on the set, see resolveKeys, and the set
        // whose groups a batch that a wait interrupted looks up next, with its rows looked up so far
        private long resolvedLayout;
        private int resolvedRows;
        private int resolvedSet;

        /**
         * {@code nulledColumns} makes one grouping set of each entry, the input columns whose keys it rolls up.
         */
        GroupingSetGroups(CairoConfiguration configuration, BytecodeAssembler asm, RecordMetadata inputMetadata, ColumnFilter keyColumns,
                          ArrayColumnTypes keyTypes, ArrayColumnTypes valueTypes, ObjList<Function> keyFunctions, ObjList<IntList> nulledColumns,
                          @Nullable AggregateKernelSet kernels) {
            super(nulledColumns.size(), kernels);
            this.sink = RecordSinkFactory.getInstance(configuration, asm, inputMetadata, keyColumns);
            this.functionSink = keyFunctions.size() > 0
                    ? RecordSinkFactory.getInstance(configuration, asm, inputMetadata, new ListColumnFilter(), keyFunctions, null) : null;
            for (int i = 0, n = nulledColumns.size(); i < n; i++) {
                final NullingRecord keyRecord = new NullingRecord();
                keyRecord.setNulledColumns(nulledColumns.getQuick(i));
                keyRecords.add(keyRecord);
                if (nulledColumns.getQuick(i).size() == keyTypes.getColumnCount()) {
                    emptySets.add(i);
                }
                maps.add(createMap(configuration, keyTypes, valueTypes, kernels));
            }
        }

        @Override
        MapValue group(int set, Record row) {
            final MapKey key = maps.getQuick(set).withKey();
            copyKey(set, row, key);
            if (functionSink != null) {
                functionSink.copy(row, key);
            }
            return key.createValue();
        }

        void initializeEmpty(AggregateState state, int set, MapValue value, Record row) {
            state.initializeEmpty(value);
        }

        @Override
        @Nullable Throwable release(@Nullable Throwable failure) {
            // an execution that ends while a batch waits leaves no batch to resume to the next one
            resolvedSet = 0;
            resolvedRows = 0;
            return super.release(failure);
        }

        @Override
        void toFirstGroup(AggregateState state) {
            final BatchRecord record = state.getRecord();
            for (int i = 0, n = emptySets.size(); i < n; i++) {
                final int set = emptySets.getQuick(i);
                final Map map = maps.getQuick(set);
                if (map.size() == 0) {
                    final MapKey key = map.withKey();
                    copyKey(set, record, key);
                    final MapValue mapValue = key.createValue();
                    initializeEmpty(state, set, mapValue, record);
                }
            }
            super.toFirstGroup(state);
        }

        /**
         * Adds the rows of {@code input} to their groups of every set through the kernels: computes the inputs of the
         * rows, then, set by set, looks up each row's group and updates the set's groups. A row whose key or input fails
         * fails the batch with the failure legacy raises first, which updates a row's groups set by set, each set's
         * key, then the arguments its groups read: of the failures at the earliest row, the key's or the input's of the
         * first set, a set's key before its input. A wait resumes at the set and the row whose key waited, the sets
         * before it updated.
         */
        @Override
        void aggregate(AggregateState state, BatchView input, int rowLo, int rowHi, long rowIdLo, @Nullable DirectIntList newKeys) {
            assert kernels != null && rowLo == 0 && rowHi == input.getRowCount();
            final int rowCount = input.getRowCount();
            if (resolvedSet == 0 && resolvedRows == 0) {
                kernels.prepare(input, rowIdLo, rowCount);
                keyFailure = null;
                keyFailureRow = inputFailureRow = rowCount;
            }
            for (int n = maps.size(); resolvedSet < n; resolvedSet++) {
                // no row past the earliest failure so far matters
                final int keyStop = resolveKeys(state, input, Math.min(Math.min(keyFailureRow, inputFailureRow) + 1, rowCount));
                kernels.rewind();
                kernels.selectGroupingSet(resolvedSet);
                final int inputStop = kernels.update(keyStop);
                if (inputStop < inputFailureRow) {
                    inputFailureRow = inputStop;
                    inputFailureSet = resolvedSet;
                }
                resolvedRows = 0;
            }
            resolvedSet = 0;
            if (keyFailure != null && (keyFailureRow < inputFailureRow || keyFailureRow == inputFailureRow && keyFailureSet <= inputFailureSet)) {
                throw keyFailure;
            }
            if (inputFailureRow < rowCount) {
                kernels.raise();
            }
        }

        private void copyKey(int set, Record row, MapKey key) {
            final NullingRecord keyRecord = keyRecords.getQuick(set);
            keyRecord.of(row);
            sink.copy(keyRecord, key);
        }

        /**
         * Looks up the groups of the rows {@code [0, stop)} in the set {@link #resolvedSet} and returns the row whose key
         * fails, or {@code stop}; the failure at the earliest row, of the first set at that row, becomes
         * {@link #keyFailure}.
         */
        private int resolveKeys(AggregateState state, BatchView input, int stop) {
            final Map map = maps.getQuick(resolvedSet);
            if (resolvedRows == 0) {
                kernels.beginBatch(input.getRowCount());
                resolvedLayout = layoutOf(map);
            }
            final BatchRecord record = state.getRecord();
            int row = resolvedRows;
            try {
                for (; row < stop; row++) {
                    record.setRow(row);
                    kernels.setGroup(row, group(resolvedSet, record));
                }
            } catch (RuntimeException e) {
                resolvedRows = row;
                BatchOperator.checkRowError(e);
                if (row < keyFailureRow) {
                    keyFailure = e;
                    keyFailureRow = row;
                    keyFailureSet = resolvedSet;
                }
            }
            resolvedRows = row;
            long layout = resolvedLayout;
            while (layoutOf(map) != layout) {
                // the map grew as it took the groups of the rows, or as it looked them up again, and moved the states
                // the rows found
                layout = layoutOf(map);
                for (int r = 0; r < row; r++) {
                    record.setRow(r);
                    kernels.setStates(r, group(resolvedSet, record));
                }
            }
            return row;
        }
    }

    private record TimestampKeySink(int column) implements RecordSink {
        @Override
        public void copy(Record record, RecordSinkSPI sink) {
            sink.putTimestamp(record.getTimestamp(column));
        }

        @Override
        public int getDirectColumnIndex() {
            return column;
        }

        @Override
        public void setFunctions(ObjList<Function> keyFunctions) {
            assert keyFunctions == null || keyFunctions.size() == 0;
        }
    }

    /**
     * The groups of a keyed aggregation in one map. Every multi-column key of an ordered store gets an ordered map, so
     * the groups of a keyed SAMPLE BY come out in the order of their first rows, which a stable sort by bucket turns
     * into legacy's order. After a sharded merge, the groups come out of the merged shards instead.
     */
    static final class KeyedGroups extends MapGroups {
        // A small map can have the same keys throughout a scan batch. Cache a prior input row for each hash bucket.
        private static final int KEY_CACHE_SHIFT = 8;
        private static final int KEY_CACHE_ROWS = 1 << KEY_CACHE_SHIFT;
        private final int directKeyType;
        private final int keyOffset;
        private final Map map;
        private final RecordSink sink;
        // the input column of a TIMESTAMP key, alone or after an INT key of timestampIntColumn, or -1
        private final int timestampColumn;
        private final int timestampIntColumn;
        private final boolean tracksIntCountRange;
        // the row of the batch whose key or input failed the latest update that failed, see getFailedRow
        private int failedRow;
        // the layout of the maps a batch looks its groups up in, as the batch started, see aggregateKernels
        private long resolvedLayout;
        // the rows of a batch that a wait interrupted whose groups the store looked up
        private int resolvedRows;
        // Bounds of all keys seen by the ordered gather during this execution.
        private int registeredHi = Integer.MIN_VALUE;
        private int registeredLo = Integer.MAX_VALUE;

        private KeyedGroups(CairoConfiguration configuration, BytecodeAssembler asm, RecordMetadata inputMetadata, ColumnFilter keyColumns,
                            ArrayColumnTypes keyTypes, ArrayColumnTypes valueTypes, ObjList<Function> keyFunctions, boolean isOrdered,
                            @Nullable AggregateKernelSet kernels) {
            super(1, kernels);
            this.keyOffset = valueTypes.getColumnCount();
            // A keyless SAMPLE BY keeps its current bucket in a slot, but parallel partials keep a map of
            // timestamps. Its single fixed key needs no generated copier in either execution.
            this.sink = isOrdered && keyFunctions.size() == 0 && keyColumns.getColumnCount() == 1
                    && keyColumns.getColumnIndex(0) > 0 && ColumnType.isTimestamp(keyTypes.getColumnType(0))
                    ? new TimestampKeySink(keyColumns.getColumnIndexFactored(0))
                    : RecordSinkFactory.getInstance(configuration, asm, inputMetadata, keyColumns, keyFunctions, null);
            final int columns = keyColumns.getColumnCount();
            this.timestampIntColumn = kernels != null && columns == 2 && keyFunctions.size() == 0
                    && keyColumns.getColumnIndex(0) > 0 && keyTypes.getColumnType(0) == ColumnType.INT
                    && inputMetadata.getColumnType(keyColumns.getColumnIndexFactored(0)) == ColumnType.INT
                    && ColumnType.isTimestamp(keyTypes.getColumnType(1)) ? keyColumns.getColumnIndexFactored(0) : -1;
            this.timestampColumn = kernels != null && keyFunctions.size() == 0
                    && (timestampIntColumn >= 0 || columns == 1 && ColumnType.isTimestamp(keyTypes.getColumnType(0)))
                    ? keyColumns.getColumnIndexFactored(columns - 1) : -1;
            final int column = sink.getDirectColumnIndex();
            final int keyType = column >= 0 && keyTypes.getColumnType(0) == inputMetadata.getColumnType(column)
                    ? keyTypes.getColumnType(0) : ColumnType.UNDEFINED;
            // A direct SYMBOL key is stored by its integer code and the output keeps its column's dictionary.
            directKeyType = keyType == ColumnType.SYMBOL ? ColumnType.INT : keyType;
            this.map = isOrdered ? MapFactory.createOrderedMap(configuration, keyTypes, valueTypes, false)
                    : createMap(configuration, keyTypes, valueTypes, kernels);
            // Other four-byte keys retain their own dictionary or type semantics.
            tracksIntCountRange = keyType == ColumnType.INT && map instanceof Unordered4Map
                    && kernels != null && kernels.size() == 1 && kernels.getKernel(0) == AggregateKernels.CountStar;
            maps.add(map);
        }

        /**
         * Merges the groups of map {@code source} into map {@code destination} of the same aggregation; a group new to
         * {@code destination} takes the value of {@code source}.
         */
        static void mergeShard(Map destination, Map source, MapValueMergeFunction merger, SqlExecutionCircuitBreaker circuitBreaker) {
            final MapRecordCursor cursor = source.getCursor();
            final MapRecord record = cursor.getRecord();
            // kernels merge the groups' states in batches, legacy's functions one group at a time
            final AggregateKernelSet kernels = merger instanceof AggregateKernelSet set ? set : null;
            long layout = layoutOf(destination);
            final int batchRows = (int) Math.min(source.size(), BatchRuntime.BATCH_ROW_COUNT);
            int count = 0;
            while (cursor.hasNext()) {
                if ((count++ & 255) == 0) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }
                final MapKey key = destination.withKey();
                record.copyToKey(key);
                final MapValue value = key.createValue(record.keyHashCode());
                if (value.isNew()) {
                    record.copyValue(value);
                } else if (kernels == null) {
                    merger.merge(value, record.getValue());
                } else if (kernels.mergeLater(kernels.stateOf(value), kernels.stateOf(record.getValue()), record.getRowId(), batchRows)) {
                    layout = flushMerges(destination, cursor, kernels, layout);
                }
            }
            if (kernels != null) {
                flushMerges(destination, cursor, kernels, layout);
            }
        }

        /**
         * Merges the pending merges of {@code kernels} into {@code destination}, whose values were at {@code layout}
         * when the merges began, see {@link GroupStore#layoutOf}: a destination that grew since moved the
         * groups, which their sources, the rows of {@code sources}, look up again. Returns the layout the next merges
         * begin at.
         */
        private static long flushMerges(Map destination, MapRecordCursor sources, AggregateKernelSet kernels, long layout) {
            while (layoutOf(destination) != layout) {
                // the destination grew as it took the groups of the merges, or as it looked them up again, and moved
                // the states the merges found
                layout = layoutOf(destination);
                final DirectLongList sourceRows = kernels.getPendingMergeSources();
                final MapRecord source = sources.getRecordB();
                for (int i = 0, n = (int) sourceRows.size(); i < n; i++) {
                    sources.recordAt(source, sourceRows.get(i));
                    final MapKey key = destination.withKey();
                    source.copyToKey(key);
                    final MapValue value = key.findValue();
                    assert value != null : "a merged group stays in the destination";
                    kernels.setPendingMergeDestination(i, kernels.stateOf(value));
                }
            }
            kernels.flushMerges();
            return layoutOf(destination);
        }

        /**
         * Gives {@code group} the value of the same group in {@code source}.
         */
        private static void publishGroup(MapRecord group, Map source) {
            final MapKey key = source.withKey();
            group.copyToKey(key);
            final MapValue value = key.findValue();
            assert value != null;
            final MapRecord record = source.getRecord();
            record.of(value.getStartAddress());
            record.copyValue(group.getValue());
        }

        @Override
        void aggregate(AggregateState state, BatchView input, int rowLo, int rowHi, long rowIdLo, @Nullable DirectIntList newKeys) {
            if (kernels != null) {
                assert rowLo == 0 && rowHi == input.getRowCount();
                if (newKeys == null && tracksIntCountRange && kernels.isRowCountOnly() && countDirect(input)) {
                    return;
                }
                aggregateKernels(state, input, rowIdLo, newKeys, null);
                return;
            }
            state.getFunctionUpdates().aggregate(this, state, input, rowLo, rowHi, rowIdLo, newKeys);
        }

        /**
         * Adds the rows of a partial state to the hash shards of their groups, using the row ids the rows carry.
         */
        void aggregateSharded(AggregateState state, BatchView input, BatchPartialAggregate partial, DirectIntList newKeys) {
            if (directKeyType == ColumnType.INT && state.rowCountDirectory() != null
                    && partial.countDense(input.getColumn(sink.getDirectColumnIndex()), input.getRowCount(), newKeys)) {
                return;
            }
            if (kernels != null) {
                aggregateKernels(state, input, 0, newKeys, partial);
                return;
            }
            state.getFunctionUpdates().aggregateSharded(this, state, input, partial, newKeys);
        }

        /**
         * Drops the groups and restarts the cursor, for the next bucket of a streaming SAMPLE BY.
         */
        @Override
        void clearBucket() {
            cursor = null;
            map.clear();
        }

        void closeMap() {
            map.close();
        }

        /**
         * The row of the batch at which the latest update of a batch that failed at a row failed, see {@link #aggregate}.
         */
        int getFailedRow() {
            return failedRow;
        }

        void setFailedRow(int row) {
            failedRow = row;
        }

        int getKeyOffset() {
            return keyOffset;
        }

        MapRecordCursor groupCursor() {
            return map.getCursor();
        }

        @Nullable Unordered4MapCursor intOutputCursor() {
            return resultMaps == maps && cursor instanceof Unordered4MapCursor ints ? ints : null;
        }

        @Nullable Unordered8MapCursor longOutputCursor() {
            return resultMaps == maps && cursor instanceof Unordered8MapCursor longs ? longs : null;
        }

        @Nullable Unordered4Map intDirectory() {
            return map instanceof Unordered4Map ints ? ints : null;
        }

        @Nullable OrderedMap orderedDirectory() {
            return map instanceof OrderedMap ordered ? ordered : null;
        }

        GroupSlots slots(int partitions, int stateSize) {
            return new GroupSlots(partitions, stateSize, this, sink.getDirectColumnIndex(), directKeyType);
        }

        MapKey keyOf(long value) {
            assert directKeyType == ColumnType.INT || directKeyType == ColumnType.LONG;
            final MapKey key = map.withKey();
            if (directKeyType == ColumnType.INT) {
                key.putInt((int) value);
            } else {
                key.putLong(value);
            }
            return key;
        }

        MapKey keyOf(Record row) {
            final MapKey key = map.withKey();
            sink.copy(row, key);
            return key;
        }

        long hashKey(Record row) {
            final MapKey key = keyOf(row);
            key.commit();
            return key.hash();
        }

        @Override
        MapValue group(int set, Record row) {
            final MapKey key = map.withKey();
            sink.copy(row, key);
            return key.createValue();
        }

        @Override
        void mergePartial(GroupStore that, AggregateState state, SqlExecutionCircuitBreaker circuitBreaker) {
            mergeShard(map, ((KeyedGroups) that).map, state.getMerger(), circuitBreaker);
        }

        MapRecordCursor newGroupCursor() {
            return map.newCursor();
        }

        /**
         * Gives the groups of {@code destination} at {@code rows} the values of the same groups in this store, which
         * aggregated every row of them. {@link #registerKeys} left them the empty value, which merge() would keep for
         * an aggregate whose empty value is no neutral element, such as bit_and() of a BYTE.
         */
        void publishGroups(MapRecordCursor destination, DirectLongList rows) {
            final MapRecord record = destination.getRecord();
            for (int i = 0, n = (int) rows.size(); i < n; i++) {
                destination.recordAt(record, rows.get(i));
                publishGroup(record, map);
            }
        }

        /**
         * Gives every group of this store, which {@link #registerKeys} registered, the value of the same group in
         * {@code source}, which aggregated every row of them.
         */
        void publishGroups(KeyedGroups source, SqlExecutionCircuitBreaker circuitBreaker) {
            final MapRecordCursor cursor = map.getCursor();
            final MapRecord record = cursor.getRecord();
            int count = 0;
            while (cursor.hasNext()) {
                if ((count++ & 255) == 0) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }
                publishGroup(record, source.map);
            }
        }

        @Override
        @Nullable Throwable release(@Nullable Throwable failure) {
            // an execution that ends while a batch waits leaves no batch to resume to the next one
            resolvedRows = 0;
            registeredHi = Integer.MIN_VALUE;
            registeredLo = Integer.MAX_VALUE;
            return super.release(failure);
        }

        // The gather supplies first occurrences in scan order, preserving the serial map's insertion and resize order.
        @Override
        void registerKeys(AggregateState state, BatchView input) {
            if (tracksIntCountRange) {
                if (containsRegisteredKeys(input)) {
                    return;
                }
                final ColumnView column = input.getColumn(sink.getDirectColumnIndex());
                final long indexes = column.getIndexAddress();
                final long data = intColumnAddress(column, indexes);
                // The partials publish their counts only after this gather has registered every group.
                if (data != 0 && kernels.isRowCountOnly() && ((Unordered4Map) map).tryRegisterIntCountKeys(data, indexes, input.getRowCount())) {
                    return;
                }
            }
            final long base = probeCountBatch(input);
            if (base != 0) {
                final long packed = kernels.rowStates().getAddress();
                for (int row = 0, n = input.getRowCount(); row < n; row++) {
                    final long entry = Unsafe.getLong(packed + ((long) row << 3));
                    if (Map.isNewBatchEntry(entry)) {
                        kernels.empty(base + Map.decodeBatchOffset(entry));
                    }
                }
                return;
            }
            final BatchRecord record = state.getRecord();
            record.of(input);
            for (int row = 0, n = input.getRowCount(); row < n; row++) {
                record.setRow(row);
                final MapKey key = map.withKey();
                sink.copy(record, key);
                final MapValue value = key.createValue();
                if (value.isNew()) {
                    if (kernels != null) {
                        // the merge gives the group the states of the partial state that holds it, see publishGroups
                        kernels.empty(kernels.stateOf(value));
                    } else {
                        state.initializeEmpty(value);
                    }
                }
            }
        }

        private boolean countDirect(BatchView input) {
            final int rows = input.getRowCount();
            if (rows < KEY_CACHE_ROWS || map.size() <= KEY_CACHE_ROWS) {
                return false;
            }
            final ColumnView column = input.getColumn(sink.getDirectColumnIndex());
            final long indexes = column.getIndexAddress();
            final long data = intColumnAddress(column, indexes);
            return data != 0 && ((Unordered4Map) map).tryCountIntBatch(data, indexes, rows);
        }

        private boolean containsRegisteredKeys(BatchView input) {
            // A range wider than any possible directory cannot be complete. This also covers an unreadable batch.
            if ((long) registeredHi - registeredLo >= Integer.MAX_VALUE) {
                return false;
            }
            final ColumnView column = input.getColumn(sink.getDirectColumnIndex());
            final long indexes = column.getIndexAddress();
            final long data = intColumnAddress(column, indexes);
            if (data == 0) {
                registeredLo = Integer.MIN_VALUE;
                registeredHi = Integer.MAX_VALUE;
                return false;
            }
            int lo = Integer.MAX_VALUE;
            int hi = Integer.MIN_VALUE;
            for (int i = 0, n = input.getRowCount(); i < n; i++) {
                final int row = indexes == 0 ? i : Unsafe.getInt(indexes + ((long) i << 2));
                final int key = Unsafe.getInt(data + ((long) row << 2));
                lo = Math.min(lo, key);
                hi = Math.max(hi, key);
            }
            // Once every distinct signed key between the endpoints is present, any subset is already registered.
            if (lo >= registeredLo && hi <= registeredHi && (long) registeredHi - registeredLo + 1 == map.size()) {
                return true;
            }
            registeredLo = Math.min(lo, registeredLo);
            registeredHi = Math.max(hi, registeredHi);
            return false;
        }

        /**
         * The layout of the values of the store's map, or of the hash shards of {@code partial} when not null, see
         * {@link GroupStore#layoutOf}: a sum of capacities that each only grow.
         */
        private long layout(@Nullable BatchPartialAggregate partial) {
            if (partial == null) {
                return layoutOf(map);
            }
            long layout = 0;
            for (int i = 0; i < BatchGroupMerge.SHARD_COUNT; i++) {
                layout += layoutOf(partial.shard(i));
            }
            return layout;
        }

        /**
         * The value of the group of {@code record}'s key in the hash shard of {@code partial} that the key's hash names,
         * which a new group creates.
         */
        MapValue shardGroup(BatchPartialAggregate partial, Record record) {
            final Map first = partial.openShard(0);
            final MapKey lookup = first.withKey();
            sink.copy(record, lookup);
            return createShardValue(partial, first, lookup);
        }

        private static MapValue createShardValue(BatchPartialAggregate partial, Map first, MapKey lookup) {
            lookup.commit();
            final long hash = lookup.hash();
            final Map shard = partial.openShard(hash);
            final MapKey key;
            if (shard == first) {
                key = lookup;
            } else {
                key = shard.withKey();
                key.copyFrom(lookup);
            }
            return key.createValue(hash);
        }

        /**
         * Hands the groups out of {@code shards}, the maps a sharded merge merged this store's groups into.
         */
        void useMergedShards(ObjList<Map> shards) {
            resultMaps = shards;
        }

        /**
         * Adds the rows of {@code input}, whose first row is the row {@code rowIdLo} of the aggregation's input, to their
         * groups through the kernels, in the hash shards of {@code partial} when not null: looks up the group of every
         * row, computes the inputs, then updates the groups. A row whose key or input fails fails the batch after the
         * rows before it update their groups, the key's error first, as legacy reads a row's key before its arguments.
         * A wait resumes at the row whose key waited, or computes the inputs again, the groups looked up kept. The rows
         * that created groups join {@code newKeys} when the batch is done. A map that grows as it takes the groups of the
         * batch moves the values the rows before found, which those rows then look up again: the maps grow as legacy's
         * do, and so lay the groups out in legacy's order.
         */
        private long probeCountBatch(BatchView input) {
            if (kernels == null || kernels.size() != 1 || kernels.getKernel(0) != AggregateKernels.CountStar
                    || directKeyType != ColumnType.INT || !(map instanceof Unordered4Map ints)
                    || map.size() <= KEY_CACHE_ROWS || input.getRowCount() > kernels.rowStates().getCapacity()) {
                return 0;
            }
            final ColumnView column = input.getColumn(sink.getDirectColumnIndex());
            final long indexes = column.getIndexAddress();
            final long data = intColumnAddress(column, indexes);
            return data != 0 ? ints.tryProbeIntBatch(data, indexes, input.getRowCount(), kernels.rowStates().getAddress()) : 0;
        }

        private static long intColumnAddress(ColumnView column, long indexes) {
            return indexes == 0 ? column.contiguousAddress(2)
                    : column.getLayout() == ColumnView.LAYOUT_FIXED && !column.hasRowErrors() ? column.getDataAddress() : 0;
        }

        private static long numericKey(long column, boolean intKey, int row) {
            return intKey ? Unsafe.getInt(column + ((long) row << 2)) : Unsafe.getLong(column + ((long) row << 3));
        }

        private void aggregateKernels(AggregateState state, BatchView input, long rowIdLo, @Nullable DirectIntList newKeys,
                                      @Nullable BatchPartialAggregate partial) {
            final int rowCount = input.getRowCount();
            if (resolvedRows == 0) {
                kernels.beginBatch(rowCount);
                resolvedLayout = layout(partial);
            }
            final BatchRecord record = state.getRecord();
            RuntimeException keyFailure = null;
            int row = resolvedRows;
            final long timestamps = timestampColumn >= 0 ? input.getColumn(timestampColumn).contiguousAddress(3) : 0;
            try {
                if (partial == null && row == 0 && rowCount >= KEY_CACHE_ROWS) {
                    final long base = probeCountBatch(input);
                    if (base != 0) {
                        final long packed = kernels.rowStates().getAddress();
                        for (; row < rowCount; row++) {
                            final long entry = Unsafe.getLong(packed + ((long) row << 3));
                            kernels.setSlot(row, base + Map.decodeBatchOffset(entry), Map.isNewBatchEntry(entry));
                        }
                    }
                }
                if (row == 0 && rowCount >= KEY_CACHE_ROWS && (directKeyType == ColumnType.INT || directKeyType == ColumnType.LONG)
                        && hasFewGroups(partial)) {
                    final boolean intKey = directKeyType == ColumnType.INT;
                    final long column = input.getColumn(sink.getDirectColumnIndex()).contiguousAddress(intKey ? 2 : 3);
                    if (column != 0) {
                        row = resolveExistingGroups(column, intKey, rowCount, partial, record);
                    }
                }
                if (row == 0 && rowCount >= KEY_CACHE_ROWS && partial == null && map instanceof OrderedMap ordered
                        && map.size() > KEY_CACHE_ROWS && kernels.getStateSize() > 0
                        && (directKeyType == ColumnType.INT || directKeyType == ColumnType.LONG)) {
                    final boolean intKey = directKeyType == ColumnType.INT;
                    final long column = input.getColumn(sink.getDirectColumnIndex()).contiguousAddress(intKey ? 2 : 3);
                    if (column != 0) {
                        row = resolveOrderedGroupRun(ordered, column, intKey, rowCount);
                    }
                }
                if (timestampIntColumn >= 0 && row == 0 && rowCount >= KEY_CACHE_ROWS) {
                    final long ints = input.getColumn(timestampIntColumn).contiguousAddress(2);
                    if (ints != 0 && timestamps != 0) {
                        final long cache = kernels.borrowEmptyFirstRows(KEY_CACHE_ROWS);
                        final DirectLongList states = kernels.rowStates();
                        int runStart = 0;
                        long previousTimestamp = 0;
                        for (; row < rowCount; row++) {
                            final int number = Unsafe.getInt(ints + ((long) row << 2));
                            final long timestamp = Unsafe.getLong(timestamps + ((long) row << 3));
                            if (timestamp != previousTimestamp) {
                                runStart = row;
                                previousTimestamp = timestamp;
                            }
                            final int hash = number ^ (number >>> KEY_CACHE_SHIFT);
                            final long bucket = cache + ((long) (hash & (KEY_CACHE_ROWS - 1)) << 2);
                            final int prior = Unsafe.getInt(bucket) - 1;
                            if (prior >= runStart && Unsafe.getInt(ints + ((long) prior << 2)) == number) {
                                states.set(row, states.get(prior));
                            } else {
                                final Map directory = partial == null ? map : partial.openShard(0);
                                final MapKey key = directory.withKey();
                                key.putInt(number);
                                key.putTimestamp(timestamp);
                                final MapValue value = partial == null ? key.createValue() : createShardValue(partial, directory, key);
                                kernels.setGroup(row, value);
                                if (value.isNew()) {
                                    // The first new group takes back the scratch holding the cached row positions.
                                    row++;
                                    break;
                                }
                                Unsafe.putInt(bucket, row + 1);
                            }
                        }
                    }
                }
                if (timestampColumn < 0 || timestampIntColumn >= 0) {
                    for (; row < rowCount; row++) {
                        record.setRow(row);
                        kernels.setGroup(row, partial == null ? group(0, record) : shardGroup(partial, record));
                    }
                } else {
                    final int first = row;
                    long previousTimestamp = 0;
                    long previousState = 0;
                    for (; row < rowCount; row++) {
                        record.setRow(row);
                        final long timestamp = timestamps != 0 ? Unsafe.getLong(timestamps + ((long) row << 3)) : record.getTimestamp(timestampColumn);
                        // Adjacent equal keys use the same state. Only a different key can grow the map and move it.
                        if (row > first && timestamp == previousTimestamp) {
                            kernels.setSlot(row, previousState, false);
                        } else {
                            final Map directory = partial == null ? map : partial.openShard(0);
                            final MapKey key = directory.withKey();
                            key.putTimestamp(timestamp);
                            final MapValue value = partial == null ? key.createValue() : createShardValue(partial, directory, key);
                            previousTimestamp = timestamp;
                            previousState = kernels.stateOf(value);
                            kernels.setSlot(row, previousState, value.isNew());
                        }
                    }
                }
            } catch (RuntimeException e) {
                resolvedRows = row;
                BatchOperator.checkRowError(e);
                keyFailure = e;
            }
            resolvedRows = row;
            long layout = resolvedLayout;
            while (layout(partial) != layout) {
                // the maps grew as they took the groups of the rows, or as they looked them up again, and moved the
                // states the rows found
                layout = layout(partial);
                for (int r = 0; r < row; r++) {
                    record.setRow(r);
                    kernels.setStates(r, partial == null ? group(0, record) : shardGroup(partial, record));
                }
            }
            kernels.prepare(input, rowIdLo, row);
            resolvedRows = 0;
            final int stop = kernels.update(row);
            if (newKeys != null) {
                kernels.appendFirstRows(newKeys, stop);
            }
            failedRow = stop;
            if (stop < row) {
                kernels.raise();
            }
            if (keyFailure != null) {
                throw keyFailure;
            }
        }

        /**
         * Finds a group without opening a shard or inserting the key. The ordinary row lookup owns the first new key.
         */
        private @Nullable MapValue findShardGroup(BatchPartialAggregate partial, BatchRecord record) {
            final Map first = partial.shard(0);
            if (first == null || !first.isOpen()) {
                return null;
            }
            final MapKey lookup = first.withKey();
            sink.copy(record, lookup);
            lookup.commit();
            final Map shard = partial.shard(BatchKeyPartitions.partitionOf(lookup.hash(), BatchGroupMerge.SHARD_COUNT));
            if (shard == first) {
                return lookup.findValue();
            }
            if (shard == null || !shard.isOpen()) {
                return null;
            }
            final MapKey key = shard.withKey();
            key.copyFrom(lookup);
            return key.findValue();
        }

        /**
         * An ordered map appends fixed-width entries in first-key order. Repeated input can follow these entries;
         * the first mismatch returns to normal lookup, which owns every insert and may grow the heap.
         */
        private int resolveOrderedGroupRun(OrderedMap ordered, long column, boolean intKey, int rowCount) {
            final MapValue first = keyOf(numericKey(column, intKey, 0)).findValue();
            if (first == null) {
                return 0;
            }
            final long end = ordered.getAppendOffset();
            final long used = ordered.getUsedHeapSize();
            final long stride = used / ordered.size();
            final long keyWidth = intKey ? Integer.BYTES : Long.BYTES;
            final DirectLongList states = kernels.rowStates();
            long entry = first.getStartAddress();
            for (int row = 0; row < rowCount; row++) {
                if ((intKey ? Unsafe.getInt(entry) : Unsafe.getLong(entry)) != numericKey(column, intKey, row)) {
                    return row;
                }
                states.set(row, entry + keyWidth);
                entry += stride;
                if (entry == end) {
                    entry = end - used;
                }
            }
            return rowCount;
        }

        private boolean hasFewGroups(@Nullable BatchPartialAggregate partial) {
            if (partial == null) {
                return map.size() > 0 && map.size() <= KEY_CACHE_ROWS;
            }
            long count = 0;
            for (int i = 0; i < BatchGroupMerge.SHARD_COUNT; i++) {
                final Map shard = partial.shard(i);
                if (shard != null && (count += shard.size()) > KEY_CACHE_ROWS) {
                    return false;
                }
            }
            return count > 0;
        }

        /**
         * Resolves a prefix of existing groups before the first new key. A collision compares the actual input keys.
         * The cache holds only row indexes within this batch. The normal layout check refreshes the states if the map
         * moves while finding a key here or while inserting a later one.
         */
        private int resolveExistingGroups(long column, boolean intKey, int rowCount, @Nullable BatchPartialAggregate partial, BatchRecord record) {
            final long cache = kernels.borrowEmptyFirstRows(KEY_CACHE_ROWS);
            final DirectLongList states = kernels.rowStates();
            for (int row = 0; row < rowCount; row++) {
                final long value = numericKey(column, intKey, row);
                final int hash = (int) (value ^ (value >>> 32));
                final long bucket = cache + ((long) ((hash ^ (hash >>> KEY_CACHE_SHIFT)) & (KEY_CACHE_ROWS - 1)) << 2);
                final int prior = Unsafe.getInt(bucket) - 1;
                if (prior >= 0 && value == numericKey(column, intKey, prior)) {
                    states.set(row, states.get(prior));
                } else {
                    final MapValue found;
                    if (partial == null) {
                        found = keyOf(value).findValue();
                    } else {
                        record.setRow(row);
                        found = findShardGroup(partial, record);
                    }
                    if (found == null) {
                        return row;
                    }
                    states.set(row, kernels.stateOf(found));
                    Unsafe.putInt(bucket, row + 1);
                }
            }
            return rowCount;
        }
    }

    /**
     * The groups of a store in maps, which come out map by map.
     */
    private abstract static class MapGroups extends GroupStore {
        // the kernels of a store whose map values hold the groups' states, null for legacy's functions
        final @Nullable AggregateKernelSet kernels;
        final ObjList<Map> maps;
        MapRecordCursor cursor;
        // the maps the groups come out of
        ObjList<Map> resultMaps;
        private int mapIndex;

        private MapGroups(int mapCount, @Nullable AggregateKernelSet kernels) {
            this.kernels = kernels;
            maps = new ObjList<>(mapCount);
            resultMaps = maps;
        }

        @Override
        public void close() {
            CairoException.rethrowCleanupFailure(release(null));
        }

        @Override
        long getGroupCount() {
            long count = 0;
            for (int i = 0, n = resultMaps.size(); i < n; i++) {
                count += resultMaps.getQuick(i).size();
            }
            return count;
        }

        @Override
        int getSetCount() {
            return maps.size();
        }

        @Override
        void merge(GroupStore that, AggregateState state) {
            final ObjList<Map> others = ((MapGroups) that).maps;
            for (int i = 0, n = maps.size(); i < n; i++) {
                maps.getQuick(i).merge(others.getQuick(i), state.getMerger());
            }
        }

        @Override
        Record nextGroup() {
            while (!cursor.hasNext()) {
                cursor = resultMaps.getQuick(++mapIndex).getCursor();
            }
            return cursor.getRecord();
        }

        @Override
        void open(MemoryTracker memoryTracker) {
            for (int i = 0, n = maps.size(); i < n; i++) {
                final Map map = maps.getQuick(i);
                map.setMemoryTracker(memoryTracker);
                map.reopen();
            }
        }

        @Override
        @Nullable Throwable release(@Nullable Throwable failure) {
            cursor = null;
            resultMaps = maps;
            return Misc.freeObjListAndKeepObjectsBestEffort(failure, maps);
        }

        @Override
        void toFirstGroup(AggregateState state) {
            mapIndex = 0;
            cursor = resultMaps.size() == 0 ? null : resultMaps.getQuick(0).getCursor();
        }
    }
}
