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
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.map.OrderedMap;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

/**
 * LATEST ON: keeps the latest row of each key, the one with the greatest timestamp and the last of equal ones, in
 * {@link LatestRows}, under a slot per key that its first row gives it, and emits the winners in input order, or with
 * {@code isKeyOrder} in the order of their keys' first rows, as legacy's light forms do. Each slot records the input
 * ordinal of its latest row, which orders an emission in input order and tells which row of a batch is the last of its
 * key to win, the one row of the batch the latest rows keep. Over a table read newest first, the first row of a key
 * wins, the winners come out in table order or the requested symbol order, and the input stops once every key the
 * table can hold has won.
 */
public final class BatchLatestBy implements BatchOperator {
    // the input stops once every key the table can hold has won, or before it starts when the snapshot holds none
    static final BatchTraits TRAITS = BatchTraits.BLOCKING.earlyEnd();
    private static final int SLOT_KEY_INDEX = 1;
    private static final int SLOT_TIMESTAMP = 0;
    private final BatchKeyPartitions.Action chooser = this::choose;
    private final int columnCount;
    // the rows of the batches of winners the operator emits
    private final EmittedBatches emittedBatches = new EmittedBatches();
    // the handles of a run of rows the latest rows keep, and of the rows of an output batch
    private final DirectLongList handles = new DirectLongList(BatchRuntime.BATCH_ROW_COUNT, MemoryTag.NATIVE_DEFAULT, true);
    private final boolean isKeyOrder;
    private final @Nullable BatchKeyPartitions keyPartitions;
    private final RecordSink keySink;
    private final Map keys;
    private final LatestRows latest;
    private final @Nullable IntList latestKeyOrder;
    // per row of the batch, the slot of its key while the row is the latest of the key, Numbers.LONG_NULL otherwise
    private final DirectLongList matches = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
    // the pairs of input ordinal and slot an emission in input order sorts, and the space the sort copies through
    private final DirectLongList order = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
    // per slot, the input ordinal of its latest row
    private final DirectLongList ordinals = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT, true);
    private final BatchRecord record = new BatchRecord();
    private final @Nullable LatestByKeys tableKeys;
    private final int timestampIndex;
    private SqlExecutionCircuitBreaker circuitBreaker;
    // the order of the emission, null before it starts, and the positions it emits and the next of them
    private Emission emission;
    private long emitCount;
    private long emitPosition;
    private SymbolTableSource input;
    // the rows of the input before the batch, so the input ordinal of its first row
    private long inputRows;
    private boolean isOpen;
    // handles holds the rows of an output batch whose publish waited for its reads, which the retry publishes again
    private boolean isPublishPending;
    private long keyCount;
    private int listedColumn;
    private MemoryTracker memoryTracker;
    private BatchKeyPartitions partitions;
    private ColumnView timestamps;

    /**
     * {@code keySink} copies the key columns, {@code keyColumns}, into a map of {@code keyTypes}. {@code tableKeys}:
     * the keys of the table the input reads newest first, or null for another input; the operator owns it once
     * constructed.
     * {@code scanSegment}: the driver segment the operator is the first stage over, whose scan can keep the latest rows,
     * or null.
     * {@code workers}: the drivers of the execution, which choose the latest rows of hash partitions of the keys when it
     * is {@code partitioned}.
     */
    BatchLatestBy(
            CairoConfiguration configuration,
            RecordMetadata metadata,
            int timestampIndex,
            IntList keyColumns,
            ArrayColumnTypes keyTypes,
            RecordSink keySink,
            boolean partitioned,
            boolean isKeyOrder,
            @Nullable IntList latestKeyOrder,
            @Nullable LatestByKeys tableKeys,
            @Nullable DriverSegment scanSegment,
            int workers
    ) throws SqlException {
        this.tableKeys = tableKeys;
        this.latestKeyOrder = latestKeyOrder;
        this.columnCount = metadata.getColumnCount();
        this.timestampIndex = timestampIndex;
        this.keySink = keySink;
        this.isKeyOrder = isKeyOrder;
        // the scan owns the rows it keeps for the latest rows
        // over a table read newest first, the first row of a key wins, whatever its timestamp
        this.latest = LatestRows.of(metadata, scanSegment, keyColumns, tableKeys == null ? timestampIndex : -1);
        final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
        valueTypes.add(ColumnType.LONG).add(ColumnType.LONG);
        keyPartitions = partitioned && workers > 1
                ? new BatchKeyPartitions(new BatchKeyPartitions.Layout(configuration, keyTypes, valueTypes), workers) : null;
        // last, so that no failure leaves it to free; the query memory limit bounds it, not legacy's map resize limit
        this.keys = new OrderedMap(configuration.getSqlSmallMapPageSize(), keyTypes, valueTypes, configuration.getSqlSmallMapKeyCapacity(),
                configuration.getSqlFastMapLoadFactor(), Integer.MAX_VALUE, false);
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, keyPartitions);
        failure = Misc.freeBestEffort(failure, keys);
        failure = Misc.freeBestEffort(failure, latest);
        failure = Misc.freeBestEffort(failure, record);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, tableKeys));
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        // the plan defers a projection only into the result, so the partition tasks read the input's own columns
        assert input.deferredProjection == null;
        output.setRowCount(0);
        assert ordinals.size() < keyCount;
        final int rowCount = input.getRowCount();
        matches.clear();
        matches.ensureCapacity(rowCount);
        matches.setPos(rowCount);
        // each row can give a new key its slot: the slots grow once for the batch, not key by key
        ordinals.ensureCapacity(rowCount);
        record.of(input);
        final int rowHi = partitions != null ? chooseInPartitions(input, rowCount) : chooseInOrder(rowCount);
        latest.ensureSlots((int) ordinals.size());
        keepBatchWinners(input, rowHi);
        inputRows += rowCount;
        if (ordinals.size() == keyCount) {
            return Progress.INPUT_DONE;
        }
        if (latest.isCompactionDue()) {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            latest.compact();
        }
        return Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        if (emission == null) {
            startEmission();
        }
        if (!isPublishPending) {
            handles.clear();
            final int batchRows = emittedBatches.getRows();
            while (emitPosition < emitCount && handles.size() < batchRows) {
                final long slot = slotAt(emitPosition++);
                if (slot >= 0) {
                    handles.add(latest.get((int) slot));
                }
            }
        }
        final int rowCount = (int) handles.size();
        if (rowCount > 0) {
            // a publish that reads its rows back may wait, see RowFetch#fetch, and the retry publishes the same rows
            isPublishPending = true;
            latest.publish(handles, 0, rowCount, output, 0, 0);
            isPublishPending = false;
            latest.measure(emittedBatches, output, rowCount);
        }
        output.setRowCount(rowCount);
        return emitPosition < emitCount ? Progress.HAVE_MORE_OUTPUT : Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return columnCount;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return input.getSymbolTable(columnIndex);
    }

    /**
     * False when the snapshot holds none of the requested keys, so that no partition is read.
     */
    @Override
    public boolean prepareInput() {
        return keyCount != 0;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return input.newSymbolTable(columnIndex);
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen batchOpen) throws SqlException {
        final SqlExecutionContext executionContext = batchOpen.getExecutionContext();
        this.input = input;
        circuitBreaker = executionContext.getCircuitBreaker();
        keyCount = Long.MAX_VALUE;
        listedColumn = -1;
        if (tableKeys != null) {
            // first: an open of the keys' sub-query that waits opens the operator again, see #waitsAtOpen
            tableKeys.open(input, executionContext);
            keyCount = tableKeys.getCount();
            listedColumn = tableKeys.getListedColumn();
        }
        memoryTracker = executionContext.getMemoryTracker();
        isOpen = true;
        latest.open(executionContext);
        handles.setMemoryTracker(memoryTracker);
        handles.reopen();
        matches.setMemoryTracker(memoryTracker);
        order.setMemoryTracker(memoryTracker);
        ordinals.setMemoryTracker(memoryTracker);
        ordinals.reopen();
        ordinals.clear();
        if (keyPartitions != null && keyCount == Long.MAX_VALUE && listedColumn < 0 && latestKeyOrder == null
                && keyPartitions.open(executionContext, inputSize, inputSize)) {
            partitions = keyPartitions;
        }
        if (partitions == null) {
            keys.setMemoryTracker(memoryTracker);
            keys.reopen();
            keys.clear();
        }
        inputRows = 0;
        emission = null;
        emitCount = 0;
        emitPosition = 0;
        isPublishPending = false;
    }

    @Override
    public void readEvidence(ExchangeEvidence sink) {
        latest.readEvidence(sink);
        // an execution that ended before it emitted measured no batch
        sink.addEmittedBatch(emission != null ? emittedBatches.getPeakBytes() : 0);
    }

    /**
     * The latest rows keep the storage of the input batches that holds their rows, where the batches' owners let them.
     */
    @Override
    public boolean retainsInput() {
        return true;
    }

    @Override
    public BatchTraits traits() {
        return TRAITS;
    }

    /**
     * Whether the keys of the table come from a sub-query whose open can wait for WAL progress, see
     * {@link KeySubquery#waitsAtOpen}.
     */
    @Override
    public boolean waitsAtOpen() {
        return tableKeys != null && tableKeys.waitsAtOpen();
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        if (isOpen) {
            isOpen = false;
            failure = latest.release(failure);
            failure = Misc.freeBestEffort(failure, keys);
        }
        if (keyPartitions != null) {
            failure = keyPartitions.release(failure);
        }
        partitions = null;
        memoryTracker = null;
        failure = Misc.freeBestEffort(failure, handles);
        failure = Misc.freeBestEffort(failure, matches);
        failure = Misc.freeBestEffort(failure, order);
        failure = Misc.freeBestEffort(failure, ordinals);
        input = null;
        return failure;
    }

    private void choose(int row, MapKey key, long hash) {
        final MapValue value = key.createValue(hash);
        final long timestamp = timestamps == null || timestamps.getLayout() == ColumnView.LAYOUT_ABSENT ? Numbers.LONG_NULL
                : Unsafe.getLong(timestamps.getDataAddress() + timestamps.physicalRow(row) * Long.BYTES);
        // The first input row names a new key until the owner gives it its slot.
        matches.set(row, choose(value, timestamp, ~((long) row)));
    }

    private long choose(MapValue value, long timestamp, long newSlot) {
        final long slot;
        if (value.isNew()) {
            slot = newSlot;
            value.putLong(SLOT_KEY_INDEX, slot);
        } else if (tableKeys == null && timestamp >= value.getLong(SLOT_TIMESTAMP)) {
            slot = value.getLong(SLOT_KEY_INDEX);
        } else {
            return Numbers.LONG_NULL;
        }
        value.putLong(SLOT_TIMESTAMP, timestamp);
        return slot;
    }

    /**
     * Chooses the latest rows of the batch's keys in the hash partitions of the keys, then gives each new key the next
     * slot in row order, and returns the rows of the batch whose winners to keep: all of them.
     */
    private int chooseInPartitions(BatchView input, int rowCount) {
        timestamps = tableKeys == null ? input.getColumn(timestampIndex) : null;
        try {
            partitions.dispatch(input, record, keySink, chooser);
        } finally {
            timestamps = null;
        }
        for (int row = 0; row < rowCount; row++) {
            matches.set(row, resolveSlot(row, inputRows + row));
        }
        return rowCount;
    }

    /**
     * Chooses the latest rows of the batch's keys row by row, a row of a key the table's keys do not request winning
     * nothing, and returns the rows of the batch whose winners to keep: up to the row whose key completes the count of
     * keys the table can hold, which ends the read even where the count misses a key, as legacy's read does.
     */
    private int chooseInOrder(int rowCount) {
        for (int row = 0; row < rowCount; row++) {
            record.setRow(row);
            matches.set(row, listedColumn >= 0 && !tableKeys.isRequested(record.getInt(listedColumn)) ? Numbers.LONG_NULL : chooseRow(inputRows + row));
            if (ordinals.size() == keyCount) {
                return row + 1;
            }
        }
        return rowCount;
    }

    /**
     * The slot of the key of the record's row, whose input ordinal is {@code ordinal}, while the row is the latest of the
     * key, which it records; a new key takes the next slot. Numbers.LONG_NULL for a row that does not win.
     */
    private long chooseRow(long ordinal) {
        final MapKey key = keys.withKey();
        keySink.copy(record, key);
        final MapValue value = key.createValue();
        final long timestamp = tableKeys == null ? record.getTimestamp(timestampIndex) : Numbers.LONG_NULL;
        final long slot = choose(value, timestamp, ordinals.size());
        if (value.isNew()) {
            ordinals.add(ordinal);
        } else if (slot >= 0) {
            ordinals.set(slot, ordinal);
        }
        return slot;
    }

    /**
     * Keeps rows {@code [rowLo, rowHi)} of the batch, each the latest row of its key, under their slots.
     */
    private void keep(BatchView input, int rowLo, int rowHi) {
        handles.clear();
        latest.append(input, rowLo, rowHi, handles);
        for (int row = rowLo; row < rowHi; row++) {
            latest.set((int) matches.get(row), handles.get(row - rowLo));
        }
    }

    /**
     * Keeps the last row of each key that won among rows {@code [0, rowHi)} of the batch, in runs of rows that follow
     * each other: a row the batch superseded is not kept.
     */
    private void keepBatchWinners(BatchView input, int rowHi) {
        int runLo = -1;
        for (int row = 0; row <= rowHi; row++) {
            if (row < rowHi && isBatchWinner(row)) {
                if (runLo < 0) {
                    runLo = row;
                }
            } else if (runLo >= 0) {
                keep(input, runLo, row);
                runLo = -1;
            }
        }
    }

    private boolean isBatchWinner(int row) {
        final long slot = matches.get(row);
        return slot >= 0 && ordinals.get(slot) == inputRows + row;
    }

    /**
     * The slot of the key of row {@code row}, which the partition tasks chose, while the row is the latest of the key,
     * whose input ordinal {@code ordinal} it records; the first row of a new key gives the key the next slot.
     * Numbers.LONG_NULL for a row that does not win.
     */
    private long resolveSlot(int row, long ordinal) {
        long slot = matches.get(row);
        if (slot == Numbers.LONG_NULL) {
            return slot;
        }
        if (slot < 0) {
            final int first = (int) ~slot;
            if (first == row) {
                slot = ordinals.size();
                ordinals.add(ordinal);
                record.setRow(row);
                partitions.find(record, keySink).putLong(SLOT_KEY_INDEX, slot);
                return slot;
            }
            slot = matches.get(first);
        }
        ordinals.set(slot, ordinal);
        return slot;
    }

    /**
     * The slot the emission emits at {@code position}, or -1 for a requested key without a latest row.
     */
    private long slotAt(long position) {
        return switch (emission) {
            case SLOTS -> position;
            case LISTED_KEYS -> {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                final MapKey key = keys.withKey();
                key.putInt(latestKeyOrder.getQuick((int) position));
                final MapValue value = key.findValue();
                yield value != null ? value.getLong(SLOT_KEY_INDEX) : -1;
            }
            case REVERSED_SLOTS -> emitCount - 1 - position;
            case INPUT_ORDER -> order.get(2 * position + 1);
        };
    }

    /**
     * Chooses the order of the emission: the slots in the order of their keys' first rows, which follow the input over
     * a table read newest first, so that its reverse is table order; the requested keys in the order the index read
     * reports; or the input ordinals of the latest rows, sorted.
     */
    private void startEmission() {
        // the emission publishes every winner once, in an order the scan's frames need not follow
        latest.revisitFrames();
        // the values of the winners a publish reads back take a width the operator cannot tell before it measured them
        emittedBatches.open(memoryTracker, latest.isReadingBack() ? -1 : 0);
        final long slotCount = ordinals.size();
        if (isKeyOrder || latestKeyOrder != null && latestKeyOrder.size() > 0) {
            emission = latestKeyOrder == null ? Emission.SLOTS : Emission.LISTED_KEYS;
            emitCount = latestKeyOrder == null ? slotCount : latestKeyOrder.size();
            return;
        }
        emitCount = slotCount;
        if (tableKeys != null) {
            emission = Emission.REVERSED_SLOTS;
            return;
        }
        emission = Emission.INPUT_ORDER;
        order.clear();
        // the pairs, then the space the sort copies through
        order.ensureCapacity(4 * slotCount);
        for (long slot = 0; slot < slotCount; slot++) {
            order.add(ordinals.get(slot));
            order.add(slot);
        }
        if (slotCount > 1) {
            Vect.radixSortLongIndexAscChecked(order.getAddress(), slotCount, order.getAddress() + 2 * slotCount * Long.BYTES, 0, inputRows - 1);
        }
    }

    private enum Emission {
        INPUT_ORDER, LISTED_KEYS, REVERSED_SLOTS, SLOTS
    }
}
