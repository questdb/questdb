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
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapRecord;
import io.questdb.cairo.map.MapRecordCursor;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.DirectLongList;
import io.questdb.std.Hash;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

import java.util.function.LongSupplier;

/**
 * The partial state of one driver of a parallel aggregate, which a merging {@link BatchAggregate} or a
 * {@link BatchPartitionAggregate} merges. A keyed partial passes the input rows of its new groups on, with
 * {@code isEmittingKeys}, so that the merge registers the groups in the order of their first rows; otherwise its
 * segment delivers to local sinks, and it passes no row on. A partial without keys whose merge depends on the order of
 * the partial states uses morsel scan order, see {@link BatchAggregatePlanner#mergesByMorsel}. Consecutive morsels from
 * the start of the scan can merge immediately in this same order. The final merge consumes the remaining states by ordinal.
 */
final class BatchPartialAggregate implements BatchOperator {
    private final int columnCount;
    private final CairoConfiguration configuration;
    private final boolean isEmittingKeys;
    // A SAMPLE worker sends its pointer-free states with each ordered batch, then drops the groups.
    private final boolean outputsStates;
    private final ColumnTypes keyTypes;
    // the states of the morsels the partial aggregated, each the morsel's ordinal and then its states, see endMorsel;
    // null for a partial whose drivers' states merge in any order
    private final @Nullable DirectLongList morselStates;
    // the hash shards a group merge reads, see BatchGroupMerge, or 0 when no group merge reads the partial
    private final int shardCount;
    private final ColumnTypes valueTypes;
    private final ObjList<Map> shards = new ObjList<>();
    // Blocks of consecutive signed keys belong to disjoint merge tasks.
    private static final int COUNT_BLOCK = 256;
    private static final int COUNT_ALIGNMENT = COUNT_BLOCK * BatchGroupMerge.SHARD_COUNT;
    private long countAddress;
    private long countBase;
    private long countSize;
    private int peakCount;
    private int rowsUntilCountCheck;
    private boolean split;
    // the values the functions' per-group sets took, which legacy's sharding trigger also counts
    private long functionCardinality;
    private MemoryTracker tracker;
    private SqlExecutionCircuitBreaker breaker;
    private final ObjList<Function> columns;
    private final LongList mappingKeys = new LongList();
    private final AggregateState state;
    private SymbolTableSource input;
    private boolean isStateOpen;
    // the ordinal of the morsel the driver reads, and the next state of morselStates a merge reads
    private int morselOrdinal;
    private long morselRead;
    // the longs of an entry of morselStates
    private int morselStride;
    // The driver's next ordinal in the unbroken prefix from the start of the scan. Negative after its first gap.
    private int nextPrefixOrdinal;
    private LongSupplier rowCountSource;

    /**
     * Takes the state, its functions and {@code columns}. {@code isSharded}: a group merge reads the partial, which
     * splits its groups into the merge's hash shards once they pass the sharding threshold. {@code isMorselMerged}: the
     * partial keeps the states of each morsel of a state without keys apart, see the class.
     */
    BatchPartialAggregate(AggregateState state, ObjList<Function> columns, int columnCount, CairoConfiguration configuration,
                          ColumnTypes keyTypes, ColumnTypes valueTypes, boolean isEmittingKeys, boolean isSharded, boolean isMorselMerged) {
        this(state, columns, columnCount, configuration, keyTypes, valueTypes, isEmittingKeys, isSharded, isMorselMerged, false);
    }

    BatchPartialAggregate(AggregateState state, ObjList<Function> columns, int columnCount, CairoConfiguration configuration,
                          ColumnTypes keyTypes, ColumnTypes valueTypes, boolean isEmittingKeys, boolean isSharded, boolean isMorselMerged, boolean outputsStates) {
        assert !isMorselMerged || state.isGlobal();
        this.outputsStates = outputsStates;
        this.configuration = configuration;
        this.keyTypes = keyTypes;
        this.valueTypes = valueTypes;
        this.state = state;
        this.columns = columns;
        this.columnCount = columnCount;
        this.isEmittingKeys = isEmittingKeys;
        this.shardCount = isSharded ? BatchGroupMerge.SHARD_COUNT : 0;
        this.morselStates = isMorselMerged ? new DirectLongList(16, MemoryTag.NATIVE_GROUP_BY_FUNCTION, true) : null;
    }

    /**
     * Merges the open partials into {@code target}, those of a keyed state into the partial of the most groups first. A
     * target that registered the keys of the partials in first-occurrence order holds its groups with the empty value,
     * which merge() would keep for an aggregate whose empty value is no neutral element: the partial gives them their
     * values. Any other keyed target hands out the groups of the partial, which stays open until the release.
     */
    static void mergeInto(ObjList<BatchPartialAggregate> partials, AggregateState target, SqlExecutionCircuitBreaker circuitBreaker) {
        if (partials.size() > 0 && partials.getQuick(0).morselStates != null) {
            mergeMorsels(partials, target, circuitBreaker);
            return;
        }
        final BatchPartialAggregate largest = target.isGlobal() ? null : largestOf(partials);
        final AggregateState merged = largest == null ? target : largest.state;
        for (int i = 0, n = partials.size(); i < n; i++) {
            final BatchPartialAggregate partial = partials.getQuick(i);
            if (!partial.isStateOpen || partial == largest) {
                continue;
            }
            if (partial.rowCountSource != null) {
                partial.state.aggregateRows(partial.rowCountSource.getAsLong());
            }
            merged.mergePartial(partial.state, circuitBreaker);
            partial.releaseMergedMaps();
        }
        if (largest == null) {
            return;
        }
        if (largest.isEmittingKeys) {
            target.publishGroups(merged, circuitBreaker);
            largest.releaseMergedMaps();
        } else {
            target.useGroups(merged);
        }
    }

    /** The keyed partial that holds the most groups, or null when no driver opened its partial. */
    private static @Nullable BatchPartialAggregate largestOf(ObjList<BatchPartialAggregate> partials) {
        BatchPartialAggregate largest = null;
        for (int i = 0, n = partials.size(); i < n; i++) {
            final BatchPartialAggregate partial = partials.getQuick(i);
            if (partial.isStateOpen && (largest == null || partial.state.getGroupCount() > largest.state.getGroupCount())) {
                largest = partial;
            }
        }
        return largest;
    }

    /**
     * Merges the states of the morsels of the open partials into {@code target} in the scan order of the morsels: each
     * partial holds the states of its morsels in the order its driver claimed them, so the merge takes the state of the
     * least ordinal among the partials' next states each time.
     */
    private static void mergeMorsels(ObjList<BatchPartialAggregate> partials, AggregateState target, SqlExecutionCircuitBreaker circuitBreaker) {
        for (int i = 0, n = partials.size(); i < n; i++) {
            partials.getQuick(i).morselRead = 0;
        }
        for (int merged = 0; ; merged++) {
            if ((merged & 255) == 0) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            BatchPartialAggregate next = null;
            for (int i = 0, n = partials.size(); i < n; i++) {
                final BatchPartialAggregate partial = partials.getQuick(i);
                if (partial.isStateOpen && partial.morselRead < partial.morselStates.size()
                        && (next == null || partial.morselStates.get(partial.morselRead) < next.morselStates.get(next.morselRead))) {
                    next = partial;
                }
            }
            if (next == null) {
                return;
            }
            target.mergeGroupStates(next.morselStates.getAddress() + ((next.morselRead + 1) << 3));
            next.morselRead += next.morselStride;
        }
    }

    @Override
    public void close() {
        clearDenseCounts();
        Throwable failure = Misc.freeBestEffort(null, morselStates);
        failure = Misc.freeObjListBestEffort(failure, shards);
        shards.clear();
        failure = Misc.freeBestEffort(failure, state);
        failure = Misc.freeObjListBestEffort(failure, columns);
        columns.clear();
        failure = Misc.freeObjListBestEffort(failure, state.getKeyFunctions());
        state.getKeyFunctions().clear();
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        if (state.isGlobal()) {
            state.aggregate(input, 0);
            output.setRowCount(0);
            return Progress.NEED_INPUT;
        }
        if (state.hasSavedArguments()) {
            final BatchMapping newKeys = output.getIntList(0);
            state.aggregateSaved(input, 0, newKeys);
            outputKeys(input, newKeys, output);
            return Progress.NEED_INPUT;
        }
        final BatchMapping newKeys = output.getIntList(0);
        newKeys.clear();
        if (split) {
            state.aggregateSharded(input, this, newKeys);
        } else {
            functionCardinality += state.aggregateCounting(input, newKeys);
            if (shardCount > 0 && BatchGroupMerge.isOverShardingThreshold(state.getGroupCount(), functionCardinality,
                    configuration.getGroupByShardingThreshold())) {
                split(breaker);
            }
        }
        outputKeys(input, newKeys, output);
        return Progress.NEED_INPUT;
    }

    private void outputKeys(BatchView input, BatchMapping newKeys, BatchView output) {
        if (isEmittingKeys) {
            if (newKeys.size() > 0 && newKeys.size() == input.getRowCount() && hasEveryRow(newKeys)) {
                output.passRows(input);
                for (int i = 0; i < columnCount; i++) {
                    final ColumnView column = output.getColumn(i);
                    column.copyFrom(input.getColumn(i));
                    if (column.getLayout() == ColumnView.LAYOUT_ABSENT) {
                        column.mapIdentity(0);
                    }
                }
            } else {
                BatchFilter.select(input, newKeys, output, mappingKeys, columnCount);
            }
            if (outputsStates) {
                state.publishSampleStates(output, columnCount);
            }
        } else {
            output.setRowCount(0);
        }
    }

    private static boolean hasEveryRow(BatchMapping selection) {
        for (int i = 0, n = (int) selection.size(); i < n; i++) {
            if (selection.get(i) != i) {
                return false;
            }
        }
        return true;
    }

    /** Counts a compact range by direct integer index once its existing hash groups justify the storage. */
    boolean countDense(ColumnView keys, int rows) {
        if (isEmittingKeys || rows < 64 || keyTypes.getColumnType(0) != ColumnType.INT
                || peakCount > 0xffff - rows || keys.hasRowErrors() || keys.getLayout() != ColumnView.LAYOUT_FIXED) {
            return false;
        }
        final long indexes = keys.getIndexAddress();
        final long data = indexes == 0 ? keys.contiguousAddress(2) : keys.getDataAddress();
        if (data == 0) {
            return false;
        }
        if (countAddress == 0 && (rowsUntilCountCheck -= rows) > 0) {
            return false;
        }
        int min = Integer.MAX_VALUE;
        int max = Integer.MIN_VALUE;
        for (int i = 0; i < rows; i++) {
            int key = intKey(data, indexes, i);
            min = Math.min(min, key);
            max = Math.max(max, key);
        }
        if (countAddress == 0) {
            rowsUntilCountCheck = Math.max(rows, 8192);
            final long base = (long) min & -COUNT_ALIGNMENT;
            final long size = ((long) max | (COUNT_ALIGNMENT - 1)) + 1 - base;
            long keySlots = 0;
            for (int i = 0; i < shards.size(); i++) {
                Map shard = shards.getQuick(i);
                if (shard != null && shard.isOpen()) {
                    keySlots += shard.getKeyCapacity();
                }
            }
            final long bytes = size * Short.BYTES;
            if (bytes > keySlots * (Integer.BYTES + Long.BYTES)
                    || tracker != null && tracker.getEffectiveLimit() > 0 && bytes * 2 > tracker.getAvailableBytes()) {
                return false;
            }
            try {
                countAddress = Unsafe.malloc(bytes, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
            } catch (CairoException e) {
                if (tracker == null || !tracker.hasLimit() || !e.isOutOfMemory()) {
                    throw e;
                }
                return false;
            }
            countBase = base;
            countSize = size;
            Vect.memset(countAddress, bytes, 0);
            if (!takeShardCounts()) {
                clearDenseCounts();
                rowsUntilCountCheck = Integer.MAX_VALUE;
                return false;
            }
            if (peakCount > 0xffff - rows) {
                return false;
            }
        } else if (min < countBase || (long) max - countBase >= countSize) {
            return false;
        }
        int peak = peakCount;
        for (int i = 0; i < rows; i++) {
            final long address = countAddress + (((long) intKey(data, indexes, i) - countBase) << 1);
            final int count = Short.toUnsignedInt(Unsafe.getShort(address)) + 1;
            Unsafe.putShort(address, (short) count);
            peak = Math.max(peak, count);
        }
        peakCount = peak;
        return true;
    }

    private boolean takeShardCounts() {
        int scanned = 0;
        for (int i = 0; i < shards.size(); i++) {
            final Map shard = shards.getQuick(i);
            if (shard != null && shard.isOpen()) {
                final MapRecordCursor cursor = shard.getCursor();
                final MapRecord record = cursor.getRecord();
                while (cursor.hasNext()) {
                    if ((scanned++ & 255) == 0) {
                        breaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    }
                    final long index = (long) record.getInt(state.getKeyOffset()) - countBase;
                    final long count = record.getLong(0);
                    if (index < 0 || index >= countSize || count <= 0 || count > 0xffff) {
                        return false;
                    }
                    Unsafe.putShort(countAddress + (index << 1), (short) count);
                    peakCount = Math.max(peakCount, (int) count);
                }
            }
        }
        for (int i = 0; i < shards.size(); i++) {
            Misc.free(shards.getQuick(i));
        }
        return true;
    }

    private static int intKey(long data, long indexes, int row) {
        return Unsafe.getInt(data + ((indexes == 0 ? row : (long) Unsafe.getInt(indexes + ((long) row << 2))) << 2));
    }

    /**
     * Adds the counts that the open {@code partials} keep by key, see {@link #countDense}, up into {@code target}: those
     * of the blocks of keys of merge task {@code task}. A range starts at a multiple of the blocks of all the tasks, so
     * a block lies in a range as a whole, and the first partial whose range holds it adds the counts of all.
     */
    static void mergeDenseCounts(ObjList<BatchPartialAggregate> partials, int task, Map target, SqlExecutionCircuitBreaker circuitBreaker) {
        for (int i = 0, n = partials.size(); i < n; i++) {
            final BatchPartialAggregate first = partials.getQuick(i);
            for (long offset = (long) task * COUNT_BLOCK; offset < first.countSize; offset += COUNT_ALIGNMENT) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                final long block = first.countBase + offset;
                boolean isMerged = false;
                for (int k = 0; k < i && !isMerged; k++) {
                    isMerged = partials.getQuick(k).hasDenseCount(block);
                }
                for (long value = block; !isMerged && value < block + COUNT_BLOCK; value++) {
                    long count = 0;
                    for (int k = i; k < n; k++) {
                        count += partials.getQuick(k).denseCount(value);
                    }
                    if (count > 0) {
                        final MapKey key = target.withKey();
                        key.putInt((int) value);
                        key.createValue().putLong(0, count);
                    }
                }
            }
        }
    }

    private long denseCount(long key) {
        return hasDenseCount(key) ? Short.toUnsignedInt(Unsafe.getShort(countAddress + ((key - countBase) << 1))) : 0;
    }

    private boolean hasDenseCount(long key) {
        return key >= countBase && key - countBase < countSize;
    }

    boolean hasDenseCounts() {
        return countAddress != 0;
    }

    /** Whether the partial keeps groups by hash, beside those it counts by key. */
    boolean hasHashedGroups() {
        for (int i = 0, n = shards.size(); i < n; i++) {
            final Map shard = shards.getQuick(i);
            if (shard != null && shard.isOpen() && shard.size() > 0) {
                return true;
            }
        }
        return !split && state.getGroupCount() > 0;
    }

    long unmergedGroupCount() {
        if (!isStateOpen) {
            return 0;
        }
        return split ? Integer.MAX_VALUE : state.getGroupCount();
    }

    long functionCardinality() {
        return isStateOpen ? functionCardinality : 0;
    }

    /**
     * Saves the completed morsel in scan order and starts a fresh group for the next morsel. Only the driver that
     * has claimed every ordinal from zero can immediately consume another morsel into the leading record.
     */
    @Override
    public Progress endMorsel(BatchView output) {
        if (morselStates != null) {
            final boolean extendsPrefix = morselOrdinal == nextPrefixOrdinal;
            morselStride = 1 + state.takeGroupStates(morselStates, morselOrdinal, extendsPrefix);
            nextPrefixOrdinal = extendsPrefix ? morselOrdinal + 1 : -1;
        }
        output.setRowCount(0);
        return Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return outputsStates ? columnCount + 1 : columnCount;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return input.getSymbolTable(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return input.newSymbolTable(columnIndex);
    }

    AggregateState getState() {
        return state;
    }

    boolean isOpen() {
        return isStateOpen;
    }

    Map shard(int index) {
        return shards.getQuiet(index);
    }

    Map openShard(int index) {
        Map shard = shards.getQuiet(index);
        if (shard == null) {
            shard = state.newShard(configuration, keyTypes, valueTypes);
            shards.extendAndSet(index, shard);
        }
        if (!shard.isOpen()) {
            shard.setMemoryTracker(tracker);
            shard.reopen();
        }
        return shard;
    }

    Map openShard(long hash) {
        return openShard(BatchKeyPartitions.partitionOf(hash, shardCount));
    }

    /**
     * Moves the groups that the hash shards do not hold yet into them: those of the state's own map, or those the
     * partial counts by key.
     */
    void split(SqlExecutionCircuitBreaker breaker) {
        if (!isStateOpen) {
            return;
        }
        if (split) {
            hashDenseCounts(breaker);
            return;
        }
        // room for as many groups again, which the rows or the partials to come bring, spares the shards their first growths
        final long shardGroups = 2 * state.getGroupCount() / shardCount;
        for (int i = 0; i < shardCount; i++) {
            openShard(i).reserveCapacity(shardGroups);
        }
        final MapRecordCursor cursor = state.groupCursor();
        final MapRecord record = cursor.getRecord();
        int scanned = 0;
        while (cursor.hasNext()) {
            if ((scanned++ & 255) == 0) {
                breaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            final long hash = record.keyHashCode();
            final MapKey key = openShard(hash).withKey();
            record.copyToKey(key);
            record.copyValue(key.createValue(hash));
        }
        state.closePartialMap();
        split = true;
    }

    private void hashDenseCounts(SqlExecutionCircuitBreaker breaker) {
        for (long i = 0; i < countSize; i++) {
            if ((i & 255) == 0) {
                breaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            final int count = Short.toUnsignedInt(Unsafe.getShort(countAddress + (i << 1)));
            if (count > 0) {
                final int value = (int) (countBase + i);
                final long hash = Hash.hashInt64(value);
                final MapKey key = openShard(hash).withKey();
                key.putInt(value);
                final MapValue group = key.createValue(hash);
                group.putLong(0, group.isNew() ? count : group.getLong(0) + count);
            }
        }
        clearDenseCounts();
    }

    void setRowCountSource(LongSupplier source) {
        assert state.isRowCountOnly();
        rowCountSource = source;
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen batchOpen) throws SqlException {
        final SqlExecutionContext executionContext = batchOpen.getExecutionContext();
        this.input = input;
        tracker = executionContext.getMemoryTracker();
        breaker = executionContext.getCircuitBreaker();
        isStateOpen = true;
        functionCardinality = 0;
        if (morselStates != null) {
            nextPrefixOrdinal = 0;
            morselStates.setMemoryTracker(tracker);
            morselStates.reopen();
            morselStates.clear();
        }
        state.open(input, executionContext, false);
    }

    @Override
    public void openMorsel(int ordinal) {
        morselOrdinal = ordinal;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        input = null;
        breaker = null;
        if (isStateOpen) {
            isStateOpen = false;
            split = false;
            failure = releaseShards(failure);
            failure = Misc.freeBestEffort(failure, morselStates);
            failure = state.release(failure);
        }
        return failure;
    }

    void releaseMergedMaps() {
        if (isStateOpen && !state.isGlobal()) {
            state.closePartialMap();
            CairoException.rethrowCleanupFailure(releaseShards(null));
        }
    }

    void clearDenseCounts() {
        if (countAddress != 0) {
            countAddress = Unsafe.free(countAddress, countSize * Short.BYTES, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
        }
        countSize = 0;
        peakCount = 0;
        rowsUntilCountCheck = 0;
    }

    private @Nullable Throwable releaseShards(@Nullable Throwable failure) {
        clearDenseCounts();
        return Misc.freeObjListAndKeepObjectsBestEffort(failure, shards);
    }
}
