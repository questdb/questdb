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
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.map.OrderedMap;
import io.questdb.cairo.vm.MemoryCARWImpl;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Hash;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

import java.util.function.Consumer;

/**
 * Hash partitions of a keyed operation, one map each, which the operation builds once and opens for each execution
 * that keeps its keys in them. The owner stages a batch's keys by partition and applies an action to every partition's
 * rows, in tasks when the batch is large; each partition's rows come in row order.
 */
final class BatchKeyPartitions implements QuietCloseable {
    private final IntList active = new IntList();
    private final CairoConfiguration configuration;
    private final ObjList<OrderedMap> maps;
    private final Stage stage;
    private final BatchPartitionTasks tasks;
    private Action action;
    private SqlExecutionCircuitBreaker ownerBreaker;

    /**
     * The partitions of keys of {@code layout}, one for each of {@code count}, the drivers of the execution.
     */
    BatchKeyPartitions(Layout layout, int count) {
        configuration = layout.configuration();
        maps = new ObjList<>(count);
        tasks = new BatchPartitionTasks(count, this::applyTask);
        stage = new Stage(configuration, count, layout.keys(), false);
        for (int i = 0; i < count; i++) {
            maps.add(newPartition(configuration, layout.keys(), layout.values(), count));
        }
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, stage);
        CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(failure, maps));
    }

    static OrderedMap newPartition(CairoConfiguration configuration, ArrayColumnTypes keyTypes, ArrayColumnTypes valueTypes, int count) {
        return new OrderedMap(Math.max(64, configuration.getSqlSmallMapPageSize() / count), keyTypes, valueTypes,
                Math.max(1, configuration.getSqlSmallMapKeyCapacity() / count), configuration.getSqlFastMapLoadFactor(),
                configuration.getSqlMapMaxResizes(), false);
    }

    /**
     * The partition of {@code count} that a row whose key has {@code hash} goes to, in every operation that partitions
     * its rows by key: these partitions, a partitioned aggregate, the partitions of a window, the shards of a group
     * merge and the buckets of a hash-join build. It reads the high bits of the hash, which the maps of the partitions
     * do not read to place their keys: those read the low bits, every one of which a partition's keys then still vary
     * in. A power of two picks the top bits.
     */
    static int partitionOf(long hash, int count) {
        return (int) (((hash >>> 32) * count) >>> 32);
    }

    private void await() {
        if (tasks.hasPending()) {
            tasks.await();
            action = null;
        }
    }

    void drain(BatchSource source, Consumer<BatchView> build) {
        while (true) {
            await();
            final BatchView batch = source.next();
            if (batch == null) {
                return;
            }
            build.accept(batch);
        }
    }

    /**
     * Applies {@code action} to the keys of the batch's rows, which {@code sink} encodes, partition by partition.
     */
    void dispatch(BatchView batch, BatchRecord record, RecordSink sink, Action action) {
        dispatch(batch, record, sink, action, false);
    }

    @Nullable MapValue find(Record record, RecordSink sink) {
        final OrderedMap.ProbeView key = stage.stager;
        sink.copy(record, key.withKey());
        final OrderedMap map = maps.getQuick(stage.partitionOf(key.hash()));
        return map.isOpen() ? key.findValueIn(map) : null;
    }

    /**
     * Opens the partitions for an execution whose inputs hold {@code leftSize} and {@code rightSize} rows, -1 when
     * unknown, and tells whether the execution keeps its keys in them. It does not when both inputs are smaller than a
     * batch, or when fewer tasks than partitions can run at once, see {@link BatchPartitionTasks#taskCount}, each with a
     * page of its map and its share of a batch's staged keys: one map of the owner then keeps them all.
     */
    boolean open(SqlExecutionContext context, long leftSize, long rightSize) {
        if (leftSize >= 0 && rightSize >= 0 && Math.max(leftSize, rightSize) < BatchRuntime.BATCH_ROW_COUNT) {
            return false;
        }
        tasks.open(context);
        final int count = maps.size();
        final long staging = ((long) BatchRuntime.BATCH_ROW_COUNT * Stage.ENTRY_HEADER + count - 1) / count;
        if (tasks.taskCount(count, configuration.getSqlSmallMapPageSize() + staging) < count) {
            tasks.release();
            return false;
        }
        final MemoryTracker tracker = context.getMemoryTracker();
        ownerBreaker = context.getCircuitBreaker();
        for (int i = 0; i < count; i++) {
            maps.getQuick(i).setMemoryTracker(tracker);
        }
        stage.open(tracker, maps.getQuick(0));
        return true;
    }

    /**
     * Releases what an execution keeps in the partitions; they open again for the next one.
     */
    @Nullable Throwable release(@Nullable Throwable failure) {
        try {
            tasks.release();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        try {
            stage.release();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        for (int i = 0, n = maps.size(); i < n; i++) {
            failure = Misc.freeBestEffort(failure, maps.getQuick(i));
        }
        ownerBreaker = null;
        action = null;
        return failure;
    }

    /**
     * Applies {@code action} as {@link #dispatch} does, in tasks that an owner with a task wait returns from with saved
     * state; it continues with {@link #drain}, which waits for them first.
     */
    void start(BatchView batch, BatchRecord record, RecordSink sink, Action action) {
        dispatch(batch, record, sink, action, true);
    }

    private void apply(int index, SqlExecutionCircuitBreaker breaker) {
        final int partition = active.getQuick(index);
        final OrderedMap map = maps.getQuick(partition);
        if (!map.isOpen()) {
            map.reopen();
        }
        stage.apply(partition, map, action, tasks, breaker);
    }

    private void applyTask(int index, int task) {
        apply(index, tasks.breaker(task));
    }

    private void dispatch(BatchView batch, BatchRecord record, RecordSink sink, Action action, boolean isStarted) {
        final int rows = batch.getRowCount();
        if (rows == 0) {
            return;
        }
        stage.stage(batch, record, sink, ownerBreaker);
        active.clear();
        for (int i = 0, n = maps.size(); i < n; i++) {
            if (stage.hasRows(i)) {
                active.add(i);
            }
        }
        this.action = action;
        try {
            if (rows < BatchRuntime.BATCH_ROW_COUNT / 2) {
                for (int i = 0, n = active.size(); i < n; i++) {
                    apply(i, ownerBreaker);
                }
            } else if (isStarted) {
                tasks.start(active.size());
            } else {
                tasks.run(active.size());
            }
        } finally {
            if (!tasks.hasPending()) {
                this.action = null;
            }
        }
    }

    /**
     * The types of the keys and values of hash partitions.
     */
    record Layout(CairoConfiguration configuration, ArrayColumnTypes keys, ArrayColumnTypes values) {
    }

    interface Action {
        void apply(int row, MapKey key, long hash);
    }

    /**
     * The keys of one batch staged by the partition their hash names, a buffer per partition in row order: each entry
     * holds the hash, the row and the encoded key. Fixed-width keys copy their columns' values, which their hash
     * covers; other keys go through a sink. One thread at a time stages a batch and applies an action to its
     * partitions' rows.
     */
    static final class Stage implements QuietCloseable {
        private static final int ENTRY_HEADER = 2 * Long.BYTES + Integer.BYTES;
        private final ObjList<MemoryCARWImpl> buffers;
        private final int fixedWidth;
        // the fixed-width keys of the batch's rows, before they move to their partitions
        private final @Nullable MemoryCARWImpl fixedKeys;
        private final ArrayColumnTypes keyTypes;
        private final OrderedMap.ProbeView stager = new OrderedMap.ProbeView();

        /**
         * {@code isValueCopy}: copy the values of keys whose every column has a fixed size, which no sink converts.
         */
        Stage(CairoConfiguration configuration, int partitions, ArrayColumnTypes keyTypes, boolean isValueCopy) {
            this.keyTypes = keyTypes;
            boolean isFixed = isValueCopy;
            int width = 0;
            for (int i = 0, n = keyTypes.getColumnCount(); i < n && isFixed; i++) {
                final int size = ColumnType.sizeOf(keyTypes.getColumnType(i));
                isFixed = size > 0;
                width += size;
            }
            fixedWidth = isFixed ? width : -1;
            final long pageSize = configuration.getSqlSmallMapPageSize();
            fixedKeys = isFixed ? new MemoryCARWImpl(pageSize, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT, null, 64) : null;
            buffers = new ObjList<>(partitions);
            for (int i = 0; i < partitions; i++) {
                buffers.add(new MemoryCARWImpl(pageSize, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT, null, 64));
            }
        }

        @Override
        public void close() {
            Throwable failure = Misc.freeObjListBestEffort(null, buffers);
            failure = Misc.freeBestEffort(failure, fixedKeys);
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, stager));
        }

        /**
         * Applies {@code action} to the staged rows of {@code partition}, whose map {@code map} is. A caller in
         * {@code tasks} stops when they stop, and checks {@code breaker}; either may be null.
         */
        void apply(int partition, OrderedMap map, Action action, @Nullable BatchPartitionTasks tasks, @Nullable SqlExecutionCircuitBreaker breaker) {
            final MemoryCARWImpl buffer = buffers.getQuick(partition);
            final long start = buffer.addressOf(0);
            final long end = start + buffer.getAppendOffset();
            int processed = 0;
            for (long address = start; address < end; ) {
                if ((processed++ & 255) == 0) {
                    if (tasks != null && tasks.isStopping()) {
                        return;
                    }
                    if (breaker != null) {
                        breaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    }
                }
                final long hash = Unsafe.getLong(address);
                final int row = Unsafe.getInt(address + Long.BYTES);
                final long bytes = Unsafe.getLong(address + Long.BYTES + Integer.BYTES);
                action.apply(row, map.withRawKey(address + ENTRY_HEADER, bytes), hash);
                address += ENTRY_HEADER + bytes;
            }
        }

        boolean isFixed() {
            return fixedWidth >= 0;
        }

        boolean hasRows(int partition) {
            return buffers.getQuick(partition).getAppendOffset() > 0;
        }

        void open(MemoryTracker tracker, OrderedMap layout) {
            for (int i = 0, n = buffers.size(); i < n; i++) {
                buffers.getQuick(i).setMemoryTracker(tracker);
            }
            if (fixedKeys != null) {
                fixedKeys.setMemoryTracker(tracker);
            }
            stager.setMemoryTracker(tracker);
            stager.ofLayout(layout);
        }

        int partitionOf(long hash) {
            return BatchKeyPartitions.partitionOf(hash, buffers.size());
        }

        void release() {
            Misc.freeObjListAndKeepObjects(buffers);
            Misc.free(fixedKeys);
            stager.close();
        }

        /**
         * Stages the keys of the batch's rows, which {@code sink} encodes unless they are fixed-width; the owner of
         * the batch's thread may pass its {@code breaker}.
         */
        void stage(BatchView batch, BatchRecord record, @Nullable RecordSink sink, @Nullable SqlExecutionCircuitBreaker breaker) {
            for (int i = 0, n = buffers.size(); i < n; i++) {
                buffers.getQuick(i).jumpTo(0);
            }
            if (fixedWidth >= 0) {
                stageFixed(batch);
                return;
            }
            record.of(batch);
            for (int row = 0, rows = batch.getRowCount(); row < rows; row++) {
                if (breaker != null && (row & 255) == 255) {
                    breaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }
                record.setRow(row);
                sink.copy(record, stager.withKey());
                final long hash = stager.hash();
                final long size = stager.getStagedKeySize();
                final long address = buffers.getQuick(partitionOf(hash)).appendAddressFor(ENTRY_HEADER + size);
                putHeader(address, hash, row, size);
                stager.copyStagedKey(address + ENTRY_HEADER);
            }
        }

        private static void putHeader(long address, long hash, int row, long size) {
            Unsafe.putLong(address, hash);
            Unsafe.putInt(address + Long.BYTES, row);
            Unsafe.putLong(address + Long.BYTES + Integer.BYTES, size);
        }

        /**
         * Copies the key columns of the batch column by column into rows of the fixed width, then moves each row with
         * the hash of its bytes to its partition.
         */
        private void stageFixed(BatchView batch) {
            assert fixedKeys != null;
            final int count = batch.getRowCount();
            fixedKeys.jumpTo(0);
            final long base = fixedKeys.appendAddressFor((long) fixedWidth * count);
            long columnStart = base;
            for (int col = 0, n = keyTypes.getColumnCount(); col < n; col++) {
                final int type = keyTypes.getColumnType(col);
                final int shift = ColumnType.pow2SizeOf(type);
                final int size = 1 << shift;
                final ColumnView column = batch.getColumn(col);
                if (column.getLayout() == ColumnView.LAYOUT_ABSENT) {
                    TableUtils.setNull(type, columnStart, 1);
                    for (int row = 1; row < count; row++) {
                        Unsafe.copyMemory(columnStart, columnStart + (long) fixedWidth * row, size);
                    }
                } else {
                    for (int row = 0; row < count; row++) {
                        final long address = column.getDataAddress() + (column.physicalRow(row) << shift);
                        Unsafe.copyMemory(address, columnStart + (long) fixedWidth * row, size);
                    }
                }
                columnStart += size;
            }
            for (int row = 0; row < count; row++) {
                final long key = base + (long) fixedWidth * row;
                final long hash = Hash.hashMem64(key, fixedWidth);
                final long address = buffers.getQuick(partitionOf(hash)).appendAddressFor(ENTRY_HEADER + fixedWidth);
                putHeader(address, hash, row, fixedWidth);
                Unsafe.copyMemory(key, address + ENTRY_HEADER, fixedWidth);
            }
        }
    }
}
