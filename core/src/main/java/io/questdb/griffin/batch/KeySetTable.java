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
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.map.OrderedMap;
import io.questdb.cairo.vm.MemoryCARWImpl;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeKeySet;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The key table of the hash build of a SEMI or ANTI join step with keys, a key set of qdbr's key-set kernel, see
 * {@link NativeKeySet}, of the content the planner chose, see {@link KeySetBuild}: the distinct keys of the build rows,
 * a summary of one build column per key, or every build row's key and reference. Each lane of the build collects the
 * keys of its rows on its own; when the build input is sealed, tasks finalize the set's partitions in parallel, after
 * which the probes of every driver look up whole batches at once, each through a {@link Probe} of its own. The set
 * lives for one execution: opening creates it, releasing destroys it and its lanes.
 */
final class KeySetTable implements QuietCloseable {
    private static final long BUFFER_PAGE_SIZE = 64 * 1024;
    // the build rows of an input that cannot tell them, for which the set partitions as for the fewest keys it
    // partitions at all, so that its finalize spreads over every lane
    private static final long UNKNOWN_BUILD_KEYS = 65_536;
    private final KeySetBuild content;
    private final int keyKind;
    // the key layout the record sinks encode keys in, which holds no key
    private final OrderedMap layout;
    private final DirectLongList laneAddresses = new DirectLongList(0, MemoryTag.NATIVE_JOIN_MAP, true);
    private final BatchPartitionTasks tasks;
    // the bytes of a key, 0 for keys of variable width or wider than the kernel's fixed keys
    private final int width;
    private SqlExecutionContext context;
    private boolean isFinalizing;
    // the set of the execution, 0 when none is open
    private long keySet;
    private int partitionCount;

    /**
     * A set of {@code content} over keys of {@code keyTypes}; {@code maxPartitions}: the drivers of the step, which bound
     * the tasks that finalize the set.
     */
    KeySetTable(CairoConfiguration configuration, ArrayColumnTypes keyTypes, KeySetBuild content, int maxPartitions) {
        long bytes = 0;
        for (int i = 0, n = keyTypes.getColumnCount(); i < n && bytes >= 0; i++) {
            final int type = keyTypes.getColumnType(i);
            bytes = ColumnType.isVarSize(type) || ColumnType.sizeOf(type) < 0 ? -1 : bytes + ColumnType.sizeOf(type);
        }
        this.content = content;
        this.width = bytes > 0 && bytes <= NativeKeySet.MAX_KEY_WIDTH ? (int) bytes : 0;
        this.keyKind = keyTypes.getColumnCount() == 1 && isIntegerKey(keyTypes.getColumnType(0)) ? NativeKeySet.KEY_KIND_INTEGER
                : NativeKeySet.KEY_KIND_BYTES;
        this.layout = new OrderedMap(configuration.getSqlSmallMapPageSize(), keyTypes, new ArrayColumnTypes(), configuration.getSqlSmallMapKeyCapacity(),
                configuration.getSqlFastMapLoadFactor(), configuration.getSqlMapMaxResizes(), false);
        this.tasks = new BatchPartitionTasks(maxPartitions, this::finalizePartition);
    }

    /**
     * Whether a column of {@code type} holds each value as the key bytes the record sink of a key of its own type
     * copies, which a key batch then reads in place, see {@link NativeKeyBatch}: an integer of 1, 2, 4 or 8 bytes.
     */
    static boolean isIntegerKey(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.CHAR, ColumnType.INT, ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP,
                 ColumnType.IPv4 -> true;
            default -> false;
        };
    }

    /**
     * The reference a ROWS set keeps of row {@code row} of morsel {@code ordinal} of the build, which the build turns
     * into the row's build ordinal once it numbered its rows, see {@link HashBuild#buildOrdinal}.
     */
    static long rowReference(int ordinal, int row) {
        return Numbers.encodeLowHighInts(row, ordinal);
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, laneAddresses);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, layout));
    }

    /**
     * The bytes the set and its lanes take at most for {@code rows} build rows that {@code laneCount} lanes collect, -1
     * when a key's size is not fixed, see {@link NativeKeySet#maxBuildBytes}.
     */
    long estimateBytes(long rows, int laneCount) {
        if (width == 0) {
            return -1;
        }
        final int kernelContent = switch (content.getContent()) {
            case KEYS -> NativeKeySet.CONTENT_KEYS;
            case ROWS -> NativeKeySet.CONTENT_ROWS;
            case SUMMARY -> NativeKeySet.CONTENT_SUMMARY;
        };
        return NativeKeySet.maxBuildBytes(kernelContent, width, rows, laneCount);
    }

    /**
     * Whether the set keeps keys or their summaries alone, so a probe row's key decides it, and the build keeps no row.
     */
    boolean isCounting() {
        return content.isCounting();
    }

    /**
     * The key collector of one lane of the build, whose keys {@code sink} encodes from the build input's batches, where
     * column {@code directColumn} holds the key bytes, or -1.
     */
    Lane newLane(RecordSink sink, int directColumn) {
        final NativeKeyBatch keys = newKeyBatch(sink, directColumn);
        try {
            return new Lane(keys);
        } catch (Throwable th) {
            Misc.free(keys, th);
            throw th;
        }
    }

    /**
     * The probe of one driver, whose keys {@code sink} encodes from the probing input's batches, where column
     * {@code directColumn} holds the key bytes, or -1.
     */
    Probe newProbe(RecordSink sink, int directColumn) {
        final NativeKeyBatch keys = newKeyBatch(sink, directColumn);
        try {
            return new Probe(keys);
        } catch (Throwable th) {
            Misc.free(keys, th);
            throw th;
        }
    }

    /**
     * Creates the set of the execution of {@code context} for {@code maxRows} build rows, -1 when the build cannot tell
     * them, that {@code laneCount} lanes collect.
     */
    void open(SqlExecutionContext context, long maxRows, int laneCount) {
        assert keySet == 0;
        this.context = context;
        final MemoryTracker tracker = context.getMemoryTracker();
        final long allocator = Unsafe.getNativeAllocator(MemoryTag.NATIVE_JOIN_MAP, tracker);
        laneAddresses.setMemoryTracker(tracker);
        tasks.open(context);
        isFinalizing = false;
        partitionCount = 0;
        final long rows = maxRows >= 0 ? maxRows : UNKNOWN_BUILD_KEYS;
        keySet = switch (content.getContent()) {
            case KEYS -> NativeKeySet.create(allocator, width, keyKind, rows, laneCount, tracker);
            case ROWS -> NativeKeySet.createRows(allocator, width, keyKind, rows, laneCount, tracker);
            case SUMMARY -> NativeKeySet.createSummary(allocator, width, keyKind, rows, laneCount, content.getKernelOperator(),
                    content.getValueWidth(), content.hasValueNull(), tracker);
        };
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        // the tasks that finalize read the lanes and the set until they return
        tasks.release();
        if (keySet != 0) {
            NativeKeySet.destroy(keySet);
            keySet = 0;
        }
        failure = Misc.freeBestEffort(failure, laneAddresses);
        isFinalizing = false;
        context = null;
        return failure;
    }

    /**
     * Inserts on the caller one partition that the runtime runs on no fiber for now; false when none is.
     */
    boolean runStalledInsert() {
        return tasks.runStalled();
    }

    /**
     * Finalizes the set from the keys {@code lanes}, the opened lanes of the build in lane order, collected from
     * {@code rowCount} rows, a task apiece for the set's partitions, and then frees the lanes. An owner with a task
     * wait saves its state and releases its connection's slot until the group completes, see
     * {@link BatchPartitionTasks#start(int, int)}; it calls the method again when it runs again.
     */
    void seal(ObjList<Lane> lanes, int rowCount) {
        if (!isFinalizing) {
            context.getCircuitBreaker().statefulThrowExceptionIfTrippedTimeThrottled();
            laneAddresses.clear();
            laneAddresses.ensureCapacity(lanes.size());
            for (int i = 0, n = lanes.size(); i < n; i++) {
                laneAddresses.add(lanes.getQuick(i).lane);
            }
            partitionCount = NativeKeySet.partitionCount(keySet);
            isFinalizing = true;
            // a partition takes about a key's width, its payload and a directory slot per row it holds
            final long payloadBytes = content.getContent() == KeySetBuild.Content.ROWS ? Long.BYTES
                    : content.getContent() == KeySetBuild.Content.SUMMARY ? content.getValueWidth() : 0;
            final long partitionBytes = (long) rowCount * ((width > 0 ? width : Long.BYTES) + 2 * Long.BYTES + payloadBytes) / partitionCount;
            tasks.start(partitionCount, tasks.taskCount(partitionCount, partitionBytes));
        } else {
            tasks.await();
        }
        isFinalizing = false;
        for (int i = 0, n = lanes.size(); i < n; i++) {
            lanes.getQuick(i).destroyLane();
        }
    }

    /**
     * Stops the finalize of a build the execution no longer reads; the release waits for its tasks.
     */
    void stop() {
        tasks.stop();
    }

    private void finalizePartition(int partition, int task) {
        if (tasks.isStopping()) {
            return;
        }
        tasks.breaker(task).statefulThrowExceptionIfTrippedTimeThrottled();
        NativeKeySet.finalizePartition(keySet, partition, laneAddresses.getAddress(), (int) laneAddresses.size(), context.getMemoryTracker());
    }

    private NativeKeyBatch newKeyBatch(RecordSink sink, int directColumn) {
        return new NativeKeyBatch(layout, width, sink, width > 0 ? directColumn : -1);
    }

    /**
     * The keys one lane of the build collects, with the payload of the set's content, which one thread at a time
     * appends.
     */
    final class Lane implements QuietCloseable {
        private final NativeKeyBatch keys;
        // the references of the rows of a batch of a ROWS set, or null, and their key batch
        private final @Nullable DirectLongList references;
        private final @Nullable KeyBatchDescriptor referenceBatch;
        // the values of the rows of a batch of a SUMMARY set, or null
        private final @Nullable ColumnValues values;
        // the lane of the execution's set, 0 when none is open
        private long lane;
        private @Nullable MemoryTracker tracker;

        private Lane(NativeKeyBatch keys) {
            this.keys = keys;
            final boolean isRows = content.getContent() == KeySetBuild.Content.ROWS;
            this.references = isRows ? new DirectLongList(0, MemoryTag.NATIVE_JOIN_MAP, true) : null;
            this.referenceBatch = isRows ? new KeyBatchDescriptor() : null;
            this.values = content.getContent() == KeySetBuild.Content.SUMMARY ? new ColumnValues(content.getBuildValueColumn()) : null;
        }

        @Override
        public void close() {
            Throwable failure = release(null);
            failure = Misc.freeBestEffort(failure, references);
            failure = Misc.freeBestEffort(failure, referenceBatch);
            failure = Misc.freeBestEffort(failure, values);
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, keys));
        }

        /**
         * Collects the keys of the rows of {@code input}, the rows of morsel {@code ordinal} from its row
         * {@code firstRow} on, which the reference of a row of a ROWS set encodes, see {@link #rowReference}.
         */
        void collect(BatchView input, int ordinal, int firstRow) {
            final int count = input.getRowCount();
            if (count == 0) {
                return;
            }
            final long keyBatch = keys.encode(input);
            switch (content.getContent()) {
                case KEYS -> NativeKeySet.collect(lane, keyBatch, tracker);
                case ROWS -> {
                    assert references != null && referenceBatch != null;
                    references.clear();
                    references.ensureCapacity(count);
                    for (int i = 0; i < count; i++) {
                        references.add(rowReference(ordinal, firstRow + i));
                    }
                    referenceBatch.ofRows(references.getAddress(), 0, count, Long.BYTES);
                    NativeKeySet.collectPayload(lane, keyBatch, referenceBatch.getAddress(), tracker);
                }
                case SUMMARY -> {
                    assert values != null;
                    NativeKeySet.collectPayload(lane, keyBatch, values.of(input), tracker);
                }
            }
        }

        void open(@Nullable MemoryTracker tracker) {
            assert lane == 0 && keySet != 0;
            this.tracker = tracker;
            keys.open(tracker);
            if (references != null) {
                references.setMemoryTracker(tracker);
            }
            if (values != null) {
                values.open(tracker);
            }
            lane = NativeKeySet.createLane(keySet, tracker);
        }

        @Nullable Throwable release(@Nullable Throwable failure) {
            destroyLane();
            tracker = null;
            failure = Misc.freeBestEffort(failure, references);
            if (values != null) {
                failure = values.release(failure);
            }
            return keys.release(failure);
        }

        private void destroyLane() {
            if (lane != 0) {
                NativeKeySet.destroyLane(lane);
                lane = 0;
            }
        }
    }

    /**
     * The lookups of one driver's probe in the set, which one thread at a time runs: a KEYS or SUMMARY set selects a
     * batch's rows in one call, see {@link #select}; a ROWS set emits the candidate pairs of a batch's rows in calls of
     * at most a capacity, see {@link #beginPairs}, and the caller decides each probe row at its first pair that passes
     * the ON residual.
     */
    final class Probe implements QuietCloseable {
        // the row cursor of a ROWS set, or 0
        private final long cursor;
        // per probe row of the batch of a ROWS set a bit, set once the row is decided, or null
        private final @Nullable DirectLongList decided;
        private final NativeKeyBatch keys;
        // the references of the build rows of the pairs of a ROWS set, or null
        private final @Nullable DirectLongList references;
        // the probe values of a SUMMARY set, or null
        private final @Nullable ColumnValues values;
        private boolean isPaired;
        // the key batch of the batch whose pairs a ROWS set emits
        private long keyBatch;
        private int rowCount;

        private Probe(NativeKeyBatch keys) {
            this.keys = keys;
            final boolean isRows = content.getContent() == KeySetBuild.Content.ROWS;
            this.values = content.getContent() == KeySetBuild.Content.SUMMARY ? new ColumnValues(content.getProbeValueColumn()) : null;
            this.decided = isRows ? new DirectLongList(0, MemoryTag.NATIVE_JOIN_MAP, true) : null;
            this.references = isRows ? new DirectLongList(0, MemoryTag.NATIVE_JOIN_MAP, true) : null;
            this.cursor = isRows ? Unsafe.calloc(NativeKeySet.ROW_CURSOR_SIZE, MemoryTag.NATIVE_JOIN_MAP) : 0;
        }

        /**
         * Starts the candidate pairs of the rows of {@code input}, at least one, in a ROWS set: no row is decided yet.
         */
        void beginPairs(BatchView input) {
            assert content.getContent() == KeySetBuild.Content.ROWS && decided != null;
            rowCount = input.getRowCount();
            assert rowCount > 0;
            keyBatch = keys.encode(input);
            Unsafe.setMemory(cursor, NativeKeySet.ROW_CURSOR_SIZE, (byte) 0);
            final int words = (rowCount + Long.SIZE - 1) >>> 6;
            decided.clear();
            decided.ensureCapacity(words);
            Unsafe.setMemory(decided.getAddress(), (long) words * Long.BYTES, (byte) 0);
            decided.setPos(words);
            isPaired = false;
        }

        @Override
        public void close() {
            Throwable failure = release(null);
            failure = Misc.freeBestEffort(failure, decided);
            failure = Misc.freeBestEffort(failure, references);
            failure = Misc.freeBestEffort(failure, values);
            if (cursor != 0) {
                Unsafe.free(cursor, NativeKeySet.ROW_CURSOR_SIZE, MemoryTag.NATIVE_JOIN_MAP);
            }
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, keys));
        }

        /**
         * Decides probe row {@code row} of the batch, for which the set emits no further pair.
         */
        void decide(int row) {
            assert decided != null && row >= 0 && row < rowCount;
            final long address = decided.getAddress() + (long) (row >>> 6) * Long.BYTES;
            Unsafe.putLong(address, Unsafe.getLong(address) | 1L << row);
        }

        /**
         * The reference of the build row of pair {@code pair} the last {@link #nextPairs} wrote, see
         * {@link #rowReference}.
         */
        long getReference(int pair) {
            assert references != null;
            return references.get(pair);
        }

        /**
         * Whether a pair decided probe row {@code row} of the batch, see {@link #decide}.
         */
        boolean isDecided(int row) {
            assert decided != null && row >= 0 && row < rowCount;
            return (decided.get(row >>> 6) & 1L << row) != 0;
        }

        /**
         * Whether the set emitted every candidate pair of the batch.
         */
        boolean isPaired() {
            return isPaired;
        }

        /**
         * Writes to {@code rows} the probe rows of the next candidate pairs of the batch, at most {@code capacity}, whose
         * build rows {@link #getReference} tells, in ascending probe row, and returns their count.
         */
        int nextPairs(DirectIntList rows, int capacity) {
            assert references != null && decided != null && !isPaired && capacity > 0;
            rows.clear();
            rows.setCapacity(capacity);
            references.clear();
            references.ensureCapacity(capacity);
            final int count = NativeKeySet.probeRows(keySet, keyBatch, cursor, decided.getAddress(), rows.getAddress(), references.getAddress(), capacity);
            rows.setPos(count);
            references.setPos(count);
            isPaired = count < capacity || Unsafe.getInt(cursor + NativeKeySet.ROW_CURSOR_ROW_OFFSET) == rowCount;
            return count;
        }

        void open(@Nullable MemoryTracker tracker) {
            keys.open(tracker);
            if (values != null) {
                values.open(tracker);
            }
            if (decided != null) {
                decided.setMemoryTracker(tracker);
            }
            if (references != null) {
                references.setMemoryTracker(tracker);
            }
        }

        @Nullable Throwable release(@Nullable Throwable failure) {
            failure = Misc.freeBestEffort(failure, decided);
            failure = Misc.freeBestEffort(failure, references);
            if (values != null) {
                failure = values.release(failure);
            }
            keyBatch = 0;
            rowCount = 0;
            return keys.release(failure);
        }

        /**
         * Writes to the ints at {@code out} the rows of the batch of a KEYS or SUMMARY set that a SEMI step emits, and an
         * ANTI step with {@code isAnti}, in ascending order, and returns their count: those whose key the set holds, or
         * whose key's summary passes the comparison with the row's value. {@code input} holds at least one row.
         */
        int select(BatchView input, boolean isAnti, long out) {
            final long batch = keys.encode(input);
            final int mode = isAnti ? NativeKeySet.MODE_ANTI : NativeKeySet.MODE_SEMI;
            if (values != null) {
                return NativeKeySet.probeSummary(keySet, batch, values.of(input), mode, out);
            }
            return NativeKeySet.probe(keySet, batch, mode, out);
        }

        /**
         * Writes to the ints at {@code out} those of the first {@code rows} rows of the batch of a ROWS set, every pair of
         * which the caller evaluated, that a SEMI step emits, those decided, or an ANTI step with {@code isAnti}, the
         * others, in ascending order, and returns their count.
         */
        int selectDecided(int rows, boolean isAnti, long out) {
            assert decided != null && (isPaired || rows < rowCount) && rows <= rowCount;
            final long flip = isAnti ? -1L : 0L;
            int count = 0;
            for (int word = 0, words = (rows + Long.SIZE - 1) >>> 6; word < words; word++) {
                long bits = decided.get(word) ^ flip;
                final int base = word << 6;
                if (base + Long.SIZE > rows) {
                    bits &= (1L << (rows - base)) - 1;
                }
                while (bits != 0) {
                    Unsafe.putInt(out + (long) count * Integer.BYTES, base + Long.numberOfTrailingZeros(bits));
                    count++;
                    bits &= bits - 1;
                }
            }
            return count;
        }
    }

    /**
     * The values of one integer column of a batch's rows as a key batch of little-endian values of the summary's width,
     * which a summary collects or probes with: the column's own values in place, where {@link KeyBatchDescriptor#ofColumn}
     * allows, else a copy.
     */
    private final class ColumnValues implements QuietCloseable {
        private final MemoryCARWImpl buffer = new MemoryCARWImpl(BUFFER_PAGE_SIZE, Integer.MAX_VALUE, MemoryTag.NATIVE_JOIN_MAP);
        private final int column;
        private final KeyBatchDescriptor descriptor = new KeyBatchDescriptor();
        private final BatchRecord record = new BatchRecord();
        private final int type;
        private final int width;

        private ColumnValues(int column) {
            this.column = column;
            this.type = content.getValueType();
            this.width = content.getValueWidth();
        }

        @Override
        public void close() {
            final Throwable failure = release(null);
            Misc.free(descriptor);
            Misc.free(record);
            CairoException.rethrowCleanupFailure(failure);
        }

        /**
         * The address of the key batch of the values of the rows of {@code input}, at least one, valid until the next call.
         */
        long of(BatchView input) {
            final int count = input.getRowCount();
            if (descriptor.ofColumn(input.getColumn(column), count, width)) {
                return descriptor.getAddress();
            }
            buffer.jumpTo(0);
            final long base = buffer.appendAddressFor((long) count * width);
            record.of(input);
            for (int i = 0; i < count; i++) {
                record.setRow(i);
                final long address = base + (long) i * width;
                switch (ColumnType.tagOf(type)) {
                    case ColumnType.BYTE -> Unsafe.putByte(address, record.getByte(column));
                    case ColumnType.SHORT -> Unsafe.putShort(address, record.getShort(column));
                    case ColumnType.INT -> Unsafe.putInt(address, record.getInt(column));
                    case ColumnType.LONG -> Unsafe.putLong(address, record.getLong(column));
                    case ColumnType.DATE -> Unsafe.putLong(address, record.getDate(column));
                    case ColumnType.TIMESTAMP -> Unsafe.putLong(address, record.getTimestamp(column));
                    default -> throw new AssertionError("not a summary value type: " + ColumnType.nameOf(type));
                }
            }
            descriptor.ofRows(base, 0, count, width);
            return descriptor.getAddress();
        }

        private void open(@Nullable MemoryTracker tracker) {
            buffer.setMemoryTracker(tracker);
        }

        private @Nullable Throwable release(@Nullable Throwable failure) {
            return Misc.freeBestEffort(failure, buffer);
        }
    }
}
