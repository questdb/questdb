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
import io.questdb.cairo.map.MapRecord;
import io.questdb.cairo.map.MapRecordCursor;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.map.OrderedMap;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.vm.MemoryCARWImpl;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.DirectIntList;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The key table of a hash build, see {@link HashBuild}. Each lane's collector appends each row's hash, morsel ordinal,
 * place in the morsel and encoded key to the bucket the top bits of the hash name. When the build input is sealed the
 * bucket counts are exact, and the table plans partitions of contiguous buckets, one map each: a single one below the
 * small-build threshold or with one driver, more by the rows otherwise. Each partition, a task apiece unless an owner
 * that cannot wait with saved state inserts a single one itself, takes each bucket's rows in build order across the
 * lanes, by morsel ordinal, and links each at the head of its key's chain: forward for a chain that visits a key's newest
 * row first and backward for one in insertion order. A key's rows land in one partition, so no insertion is shared. A
 * counting table keeps each key's row count instead of its chain, and for a step that emits the build rows nothing
 * matched whether a probe row found the key.
 * <p>
 * A compact range of LONG keys can address the chain heads directly. Each key still belongs to one partition,
 * so the same insertion order and single-writer guarantee apply to every slot in the shared index.
 */
final class HashKeyTable implements QuietCloseable {
    private static final int BUCKET_BITS = 8;
    private static final int BUCKET_COUNT = 1 << BUCKET_BITS;
    // hash, morsel ordinal, place in the morsel's run and key size; behind the key in a table read backward
    private static final int ENTRY_HEADER = 2 * Long.BYTES + 2 * Integer.BYTES;
    private final long bucketPageSize;
    // the bytes of a key, -1 when a key column has no fixed size
    private final long keyBytes;
    private final IntList bucketPartitions = new IntList(BUCKET_COUNT);
    // per partition and lane: the address of the lane's next entry of the bucket being inserted, and its entries left
    private final LongList cursors = new LongList();
    private final boolean isCounting;
    private final boolean isMarking;
    private final boolean isReversed;
    private final DirectIntList longHeads = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final ObjList<OrderedMap> maps;
    private final long minPartitionedRows;
    private final IntList partitionBuckets = new IntList();
    private final long rowsPerPartition;
    private final OrderedMap.ProbeView stager = new OrderedMap.ProbeView();
    private final BatchPartitionTasks tasks;
    // the collectors of the lanes being inserted, in lane order
    private ObjList<Collector> collected;
    private int bucketCount;
    private boolean isInserting;
    private boolean isSingleLongKey;
    // the tasks that insert the partitions, see insertionTasks()
    private int insertingTasks;
    private DirectIntList links;
    private long minKey;
    private SqlExecutionCircuitBreaker ownerBreaker;
    private int partitionCount;
    private BatchTestHooks.@Nullable PartitionObserver partitionObserver;
    private int rowCount;
    private IntList runBases;
    private boolean trackLongRange;

    /**
     * {@code maxPartitions}: the drivers of the step, which bound its partitions. {@code isNewestFirst}: the chain
     * order of the step. {@code isCounting}: the table keeps the row count of each key instead of its chain.
     * {@code isMarking}: a counting table also keeps, in its second value, whether a probe row found the key.
     */
    HashKeyTable(CairoConfiguration configuration, ArrayColumnTypes keyTypes, ArrayColumnTypes valueTypes, int maxPartitions,
                 boolean isNewestFirst, boolean isCounting, boolean isMarking) {
        assert !isMarking || isCounting && valueTypes.getColumnCount() == 2;
        this.isReversed = !isNewestFirst;
        this.isCounting = isCounting;
        this.isMarking = isMarking;
        this.bucketPageSize = configuration.getSqlSmallMapPageSize();
        long bytes = 0;
        for (int i = 0, n = keyTypes.getColumnCount(); i < n && bytes >= 0; i++) {
            final int type = keyTypes.getColumnType(i);
            bytes = ColumnType.isVarSize(type) || ColumnType.sizeOf(type) < 0 ? -1 : bytes + ColumnType.sizeOf(type);
        }
        this.keyBytes = bytes;
        this.minPartitionedRows = configuration.getSqlParallelHashJoinGroupByBuildParallelMinRows();
        this.rowsPerPartition = configuration.getSqlParallelHashJoinGroupByBuildRowsPerPartition();
        this.maps = new ObjList<>(maxPartitions);
        this.tasks = new BatchPartitionTasks(maxPartitions, this::insertPartition);
        for (int i = 0; i < maxPartitions; i++) {
            maps.add(new OrderedMap(configuration.getSqlSmallMapPageSize(), keyTypes, valueTypes, configuration.getSqlSmallMapKeyCapacity(),
                    configuration.getSqlFastMapLoadFactor(), configuration.getSqlMapMaxResizes(), false));
        }
        for (int i = 0; i < BUCKET_COUNT; i++) {
            bucketPartitions.add(0);
        }
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeObjListBestEffort(failure, maps);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, stager));
    }

    /**
     * Binds {@code view} to the layout of the table's keys, which a probe stages its rows' keys in.
     */
    void bindLayout(OrderedMap.ProbeView view) {
        view.ofLayout(maps.getQuick(0));
    }

    /**
     * The row count of the key {@code view} staged in a counting table, 0 without the key, which a marking table
     * records as found. The flag only goes from false to true, so drivers that store it at once lose nothing, and
     * {@link #countUnmatched} reads it after every probe finished.
     */
    int count(OrderedMap.ProbeView view) {
        final MapValue value = view.findValueIn(mapFor(view));
        if (value == null) {
            return 0;
        }
        if (isMarking) {
            value.putBool(1, true);
        }
        return value.getInt(0);
    }

    /**
     * The rows of the keys no probe row found, in a marking table.
     */
    long countUnmatched() {
        assert isMarking;
        long count = 0;
        for (int i = 0; i < partitionCount; i++) {
            final MapRecordCursor cursor = maps.getQuick(i).getCursor();
            final MapRecord record = cursor.getRecord();
            while (cursor.hasNext()) {
                final MapValue value = record.getValue();
                if (!value.getBool(1)) {
                    count += value.getInt(0);
                }
            }
        }
        return count;
    }

    /**
     * The bytes the table takes at most for {@code rows} rows that {@code laneCount} lanes collect: each row's key entry
     * until its partition is inserted and at most as much again in the key table, a page of key entries per bucket for
     * each lane, and a first page for each partition's key table; -1 when a key's size is not fixed.
     */
    long estimateBytes(long rows, int laneCount) {
        if (keyBytes < 0) {
            return -1;
        }
        return rows * 2L * (ENTRY_HEADER + keyBytes) + ((long) laneCount * Math.min(rows, BUCKET_COUNT) + maps.size()) * bucketPageSize;
    }

    /**
     * The chain head of the key {@code record} holds, keyed by {@code sink}, staged by the owner, or -1.
     */
    int find(Record record, RecordSink sink) {
        bindLayout(stager);
        sink.copy(record, stager.withKey());
        return find(stager);
    }

    /**
     * The chain head, or the row count of a counting table, of the key {@code view} staged, or -1. Reads only what
     * sealing fixed.
     */
    int find(OrderedMap.ProbeView view) {
        final MapValue value = view.findValueIn(mapFor(view));
        return value != null ? value.getInt(0) : -1;
    }

    int findLong(long key) {
        if (isSingleLongKey) {
            return key == minKey ? 0 : -1;
        }
        final long index = key - minKey;
        return index >= 0 && index < longHeads.size() ? longHeads.get(index) : -1;
    }

    long getSingleLongKey() {
        assert isSingleLongKey;
        return minKey;
    }

    boolean hasLongIndex() {
        return isSingleLongKey || longHeads.size() > 0;
    }

    /**
     * Whether the table keeps the row count of each key instead of its chain.
     */
    boolean isCounting() {
        return isCounting;
    }

    Collector newCollector() {
        return new Collector();
    }

    void open(SqlExecutionContext context, long maxRows, boolean longKeys) {
        final MemoryTracker tracker = context.getMemoryTracker();
        final boolean unlimited = tracker == null || !tracker.hasLimit();
        // Small fixed-width builds need only one buffer per lane. Under a limit, keep releasing individual buckets as
        // the map grows, so its entries and all of the buffered keys never have to fit in memory together.
        bucketCount = unlimited && maxRows >= 0 && maxRows <= BatchRuntime.BATCH_ROW_COUNT && keyBytes >= 0
                && (maps.size() == 1 || maxRows < minPartitionedRows || maxRows <= rowsPerPartition) ? 1 : BUCKET_COUNT;
        trackLongRange = longKeys && !isCounting && unlimited;
        isSingleLongKey = false;
        longHeads.setMemoryTracker(tracker);
        ownerBreaker = context.getCircuitBreaker();
        partitionObserver = context.getCairoEngine().getBatchTestHooks().getPartitionObserver();
        for (int i = 0, n = maps.size(); i < n; i++) {
            maps.getQuick(i).setMemoryTracker(tracker);
        }
        stager.setMemoryTracker(tracker);
        tasks.open(context);
        partitionCount = 0;
        isInserting = false;
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        tasks.release();
        failure = Misc.freeBestEffort(failure, longHeads);
        for (int i = 0, n = maps.size(); i < n; i++) {
            failure = Misc.freeBestEffort(failure, maps.getQuick(i));
        }
        failure = Misc.freeBestEffort(failure, stager);
        collected = null;
        links = null;
        runBases = null;
        ownerBreaker = null;
        partitionObserver = null;
        isInserting = false;
        return failure;
    }

    /**
     * Inserts on the caller one partition that the runtime runs on no fiber for now; false when none is.
     */
    boolean runStalledInsert() {
        return tasks.runStalled();
    }

    /**
     * Plans the table from the exact bucket counts of {@code collectors}, those of the lanes in lane order, and inserts
     * every row, numbered by the build ordinal of its run's first row in {@code runBases}. A lone LONG in one bucket
     * needs no insertion. Each partition to insert runs as a task. An owner with a task wait saves its state and
     * releases its connection's slot until the group completes, see {@link BatchPartitionTasks#start(int, int)}.
     */
    void seal(int rowCount, ObjList<Collector> collectors, DirectIntList links, IntList runBases) {
        if (isInserting) {
            tasks.await();
        } else if (rowCount > 0) {
            ownerBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            this.collected = collectors;
            this.links = links;
            this.runBases = runBases;
            this.rowCount = rowCount;
            if (trackLongRange) {
                prepareLongIndex();
                if (isSingleLongKey) {
                    links.set(0, -1);
                    return;
                }
            }
            plan(rowCount);
            isInserting = true;
            insertingTasks = insertionTasks();
            tasks.start(partitionCount, insertingTasks);
        }
        isInserting = false;
    }

    /**
     * Stops the insertion of a build the execution no longer reads; the release waits for its tasks.
     */
    void stop() {
        tasks.stop();
    }

    private void countKey(MapValue value) {
        if (value.isNew()) {
            value.putInt(0, 1);
            if (isMarking) {
                value.putBool(1, false);
            }
        } else {
            value.putInt(0, value.getInt(0) + 1);
        }
    }

    /**
     * The address of the header of the next entry the cursor of a lane reads in a bucket at {@code position}.
     */
    private long header(long position) {
        return isReversed ? position - ENTRY_HEADER : position;
    }

    /**
     * Inserts the rows of the partition's buckets. A bucket's entries in one lane come in build order, a run of a
     * morsel at a time, so the cursor whose next run has the lowest ordinal, or the highest when reading backward,
     * goes on until its run ends.
     */
    private void insert(int partition, SqlExecutionCircuitBreaker breaker) {
        final BatchTestHooks.PartitionObserver observer = partitionObserver;
        if (observer != null) {
            observer.onInsert(rowCount, partition, insertingTasks);
        }
        final OrderedMap map = maps.getQuick(partition);
        final boolean dense = longHeads.size() > 0;
        final int laneCount = collected.size();
        final int cursor = 2 * laneCount * partition;
        int inserted = 0;
        for (int bucket = partitionBuckets.getQuick(partition), hi = partitionBuckets.getQuick(partition + 1); bucket < hi; bucket++) {
            int left = 0;
            for (int lane = 0; lane < laneCount; lane++) {
                final Collector keys = collected.getQuick(lane);
                final MemoryCARWImpl entries = keys.buckets.getQuick(bucket);
                final int count = keys.bucketCounts.getQuick(bucket);
                final long bytes = entries.getAppendOffset();
                cursors.setQuick(cursor + 2 * lane, bytes == 0 ? 0 : entries.addressOf(0) + (isReversed ? bytes : 0));
                cursors.setQuick(cursor + 2 * lane + 1, count);
                left += count;
            }
            while (left > 0) {
                int lane = -1;
                int ordinal = 0;
                for (int i = 0; i < laneCount; i++) {
                    if (cursors.getQuick(cursor + 2 * i + 1) > 0) {
                        final int next = Unsafe.getInt(header(cursors.getQuick(cursor + 2 * i)) + Long.BYTES);
                        if (lane < 0 || (isReversed ? next > ordinal : next < ordinal)) {
                            lane = i;
                            ordinal = next;
                        }
                    }
                }
                long position = cursors.getQuick(cursor + 2 * lane);
                long laneLeft = cursors.getQuick(cursor + 2 * lane + 1);
                long header = header(position);
                do {
                    if ((inserted++ & 255) == 0) {
                        if (tasks.isStopping()) {
                            return;
                        }
                        breaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    }
                    final long size = Unsafe.getLong(header + Long.BYTES + 2 * Integer.BYTES);
                    final long key = isReversed ? header - size : header + ENTRY_HEADER;
                    if (isCounting) {
                        countKey(map.withRawKey(key, size).createValue(Unsafe.getLong(header)));
                    } else {
                        final int row = runBases.getQuick(ordinal) + Unsafe.getInt(header + Long.BYTES + Integer.BYTES);
                        if (dense) {
                            final long index = Unsafe.getLong(key) - minKey;
                            assert index >= 0 && index < longHeads.size();
                            links.set(row, longHeads.get(index));
                            longHeads.set(index, row);
                        } else {
                            final MapValue value = map.withRawKey(key, size).createValue(Unsafe.getLong(header));
                            links.set(row, value.isNew() ? -1 : value.getInt(0));
                            value.putInt(0, row);
                        }
                    }
                    position = isReversed ? key : key + size;
                    left--;
                    header = header(position);
                } while (--laneLeft > 0 && Unsafe.getInt(header + Long.BYTES) == ordinal);
                cursors.setQuick(cursor + 2 * lane, position);
                cursors.setQuick(cursor + 2 * lane + 1, laneLeft);
            }
            for (int lane = 0; lane < laneCount; lane++) {
                collected.getQuick(lane).buckets.getQuick(bucket).close();
            }
        }
    }

    private OrderedMap mapFor(OrderedMap.ProbeView key) {
        return maps.getQuick(partitionCount <= 1 ? 0 : bucketPartitions.getQuick(BatchKeyPartitions.partitionOf(key.hash(), BUCKET_COUNT)));
    }

    private void insertPartition(int partition, int task) {
        insert(partition, tasks.breaker(task));
    }

    /**
     * The tasks that insert the planned partitions, which bound how many insert at once, see
     * {@link BatchPartitionTasks#taskCount}: one per partition while the query memory limit leaves headroom for
     * every partition's key table at once, fewer while it leaves room for fewer of the largest, and one at the
     * least, as a serial insertion takes them. A partition's key table takes at most as many bytes as the entries
     * the lanes collected for it, see {@link HashBuild#estimateBuildBytes}, which it frees as it inserts them.
     */
    private int insertionTasks() {
        if (partitionCount == 1) {
            return 1;
        }
        long largest = 0;
        for (int partition = 0; partition < partitionCount; partition++) {
            long bytes = bucketPageSize;
            for (int bucket = partitionBuckets.getQuick(partition), hi = partitionBuckets.getQuick(partition + 1); bucket < hi; bucket++) {
                for (int lane = 0, n = collected.size(); lane < n; lane++) {
                    bytes += collected.getQuick(lane).buckets.getQuick(bucket).getAppendOffset();
                }
            }
            largest = Math.max(largest, bytes);
        }
        return tasks.taskCount(partitionCount, largest);
    }

    /**
     * Groups the buckets into partitions by their exact counts: one below the small-build threshold or with one
     * driver, else as many as the rows ask for, each a contiguous range of buckets. A bucket is never split, so a
     * skewed one can fill a partition alone.
     */
    private void plan(int rowCount) {
        final int target = rowCount < minPartitionedRows || maps.size() < 2 ? 1
                : (int) Math.min(maps.size(), Math.max(1, Numbers.ceilDiv(rowCount, rowsPerPartition)));
        partitionBuckets.clear();
        partitionBuckets.add(0);
        int remaining = rowCount;
        int count = 0;
        int partition = 0;
        for (int bucket = 0; bucket < bucketCount; bucket++) {
            bucketPartitions.setQuick(bucket, partition);
            for (int i = 0, n = collected.size(); i < n; i++) {
                count += collected.getQuick(i).bucketCounts.getQuick(bucket);
            }
            if (bucket + 1 == bucketCount || count < remaining && partition + 1 < target
                    && count >= Numbers.ceilDiv(remaining, target - partition)) {
                partitionBuckets.add(bucket + 1);
                remaining -= count;
                count = 0;
                partition++;
            }
        }
        partitionCount = partition;
        cursors.setAll(2 * collected.size() * partitionCount, 0);
        if (longHeads.size() == 0) {
            for (int i = 0; i < partitionCount; i++) {
                maps.getQuick(i).reopen();
            }
        }
    }

    private void prepareLongIndex() {
        long maxKey = Long.MIN_VALUE;
        minKey = Long.MAX_VALUE;
        for (int i = 0, n = collected.size(); i < n; i++) {
            final Collector collector = collected.getQuick(i);
            minKey = Math.min(minKey, collector.minKey);
            maxKey = Math.max(maxKey, collector.maxKey);
        }
        if (rowCount == 1) {
            isSingleLongKey = bucketCount == 1;
            return;
        }
        // A negative span means subtraction overflowed. Allow at most one int per build row, including holes.
        final long span = maxKey - minKey;
        if (span >= 0 && span < rowCount) {
            longHeads.setCapacity(span + 1);
            longHeads.setPos(span + 1);
            longHeads.zero(-1);
        }
    }

    /**
     * The key entries of one lane by bucket, which one thread at a time appends.
     */
    final class Collector implements QuietCloseable {
        private final IntList bucketCounts = new IntList(BUCKET_COUNT);
        private final ObjList<MemoryCARWImpl> buckets = new ObjList<>(BUCKET_COUNT);
        private final OrderedMap.ProbeView stager = new OrderedMap.ProbeView();
        private long maxKey;
        private long minKey;

        @Override
        public void close() {
            final Throwable failure = Misc.freeObjListBestEffort(null, buckets);
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, stager));
        }

        /**
         * Appends the keys of the batch's rows, of morsel {@code ordinal} from place {@code first} in its run on.
         */
        void collect(BatchView input, BatchRecord record, RecordSink sink, int ordinal, int first) {
            record.of(input);
            for (int i = 0, n = input.getRowCount(); i < n; i++) {
                record.setRow(i);
                sink.copy(record, stager.withKey());
                final long hash = stager.hash();
                final int bucket = bucketCount == 1 ? 0 : BatchKeyPartitions.partitionOf(hash, BUCKET_COUNT);
                final long size = stager.getStagedKeySize();
                final long address = buckets.getQuick(bucket).appendAddressFor(ENTRY_HEADER + size);
                final long header = isReversed ? address + size : address;
                Unsafe.putLong(header, hash);
                Unsafe.putInt(header + Long.BYTES, ordinal);
                Unsafe.putInt(header + Long.BYTES + Integer.BYTES, first + i);
                Unsafe.putLong(header + Long.BYTES + 2 * Integer.BYTES, size);
                final long key = isReversed ? address : address + ENTRY_HEADER;
                stager.copyStagedKey(key);
                if (trackLongRange) {
                    assert size == Long.BYTES;
                    final long value = Unsafe.getLong(key);
                    minKey = Math.min(minKey, value);
                    maxKey = Math.max(maxKey, value);
                }
                bucketCounts.increment(bucket);
            }
        }

        void open(MemoryTracker tracker) {
            while (buckets.size() < bucketCount) {
                buckets.add(new MemoryCARWImpl(bucketPageSize, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT, null, 64));
            }
            minKey = Long.MAX_VALUE;
            maxKey = Long.MIN_VALUE;
            bucketCounts.setAll(bucketCount, 0);
            for (int i = 0; i < bucketCount; i++) {
                buckets.getQuick(i).setMemoryTracker(tracker);
            }
            stager.setMemoryTracker(tracker);
            stager.ofLayout(maps.getQuick(0));
        }

        @Nullable Throwable release(@Nullable Throwable failure) {
            for (int i = 0, n = Math.min(bucketCount, buckets.size()); i < n; i++) {
                failure = Misc.freeBestEffort(failure, buckets.getQuick(i));
            }
            return Misc.freeBestEffort(failure, stager);
        }
    }
}
