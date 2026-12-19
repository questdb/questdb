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
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.vm.MemoryCARWImpl;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.orderby.SortColumn;
import io.questdb.griffin.engine.orderby.SortKeyEncoder;
import io.questdb.griffin.engine.orderby.SortKeyType;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

import java.util.function.IntToLongFunction;

/**
 * The sort entries of rows: per row its sort keys encoded as {@link SortKeyEncoder} lays them out for the native
 * routine, then one word that breaks ties and finds the row; the heap of the key tails of a variable layout; and the
 * sort of the entries by {@link BatchKeySort}. A fixed layout encodes a batch a key column at a time, straight from the
 * column's memory, and a variable one a row at a time. {@link BatchSort} encodes its input batch by batch, and a
 * {@link WindowEvaluator} the rows it evaluates for each order of its windows.
 */
final class EncodedSortEntries implements QuietCloseable {
    // Variable entry layout, encoded_var in ooo.cpp: k1, k2, key length, key offset or address, slot.
    static final int VAR_LENGTH_OFFSET = 16;
    private final DirectLongList entries = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
    // an entry ranks equal keys by the source row id of its row, a key word ahead of the slot
    private final boolean hasSourceRowId;
    private final long keyPageSize;
    // the 1-based input columns of the keys, negative for DESC
    private final IntList keys;
    private final RecordMetadata metadata;
    // the entries whose encoder's rank maps this one's shares, or null
    private final @Nullable EncodedSortEntries owner;
    // the row ids of the batch being encoded
    private final IntToLongFunction rowIds = row -> this.encodedBatch.getRowId(row);
    private final long sortStepCount;
    private final BatchKeySort sorter;
    private final int workers;
    private BatchView encodedBatch;
    private SortKeyEncoder encoder;
    private int entrySize;
    private boolean isVariable;
    private MemoryCARW keyHeap;
    private int keyLongs;
    private int longsPerEntry;
    private MemoryCARW spareHeap;

    /**
     * The entries of rows of {@code metadata} by {@code keys}, the 1-based indexes of the key columns, negative for
     * DESC. {@code hasSourceRowId}: an entry ranks equal keys by the source row id of its row, a key word ahead of the
     * slot. {@code workers}: the drivers of the execution, which sort the buckets of a large sort in parallel.
     */
    EncodedSortEntries(CairoConfiguration configuration, RecordMetadata metadata, IntList keys, boolean hasSourceRowId, int workers) {
        this(configuration.getSqlSortEncodedParallelThreshold(), configuration.getSqlSortKeyPageSize(), metadata, keys, hasSourceRowId,
                null, workers);
    }

    /**
     * Entries of the keys of {@code owner} over rows of the same columns, whose encoder shares the rank maps of the
     * owner's, which the owner builds as it opens, see {@link SortKeyEncoder#initFrom}.
     */
    EncodedSortEntries(EncodedSortEntries owner) {
        this(owner.sortStepCount, owner.keyPageSize, owner.metadata, owner.keys, false, owner, owner.workers);
        assert !owner.hasSourceRowId;
    }

    private EncodedSortEntries(long sortStepCount, long keyPageSize, RecordMetadata metadata, IntList keys, boolean hasSourceRowId,
                               @Nullable EncodedSortEntries owner, int workers) {
        this.metadata = metadata;
        this.keys = keys;
        this.hasSourceRowId = hasSourceRowId;
        this.owner = owner;
        this.keyPageSize = keyPageSize;
        this.sortStepCount = sortStepCount;
        this.workers = workers;
        this.sorter = new BatchKeySort(sortStepCount, workers);
        this.keyHeap = new MemoryCARWImpl(keyPageSize, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
        this.spareHeap = new MemoryCARWImpl(keyPageSize, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT);
    }

    /**
     * Frees the memory of the execution and the encoder's rank maps.
     */
    @Override
    public void close() {
        release();
    }

    /**
     * Whether {@link #encodeColumns} encodes the keys of {@code batch}: a fixed layout over key columns that carry no
     * row errors, in a batch without a deferred projection.
     */
    boolean canEncodeColumns(BatchView batch) {
        if (isVariable || batch.deferredProjection != null) {
            return false;
        }
        for (int i = 0, n = keys.size(); i < n; i++) {
            if (batch.getColumn(SortColumn.columnIndex(keys.getQuick(i))).hasRowErrors()) {
                return false;
            }
        }
        return true;
    }

    /**
     * Starts the entries of the next rows: no entry, an empty key heap.
     */
    void clear() {
        entries.clear();
        keyHeap.jumpTo(0);
    }

    /**
     * Moves the key tails of the first {@code count} entries of a variable layout to a heap of their own, which
     * becomes the key heap, so the tails of the entries beyond them stop taking memory.
     */
    void compactKeyHeap(long count) {
        if (!isVariable) {
            return;
        }
        spareHeap.jumpTo(0);
        for (long entry = entries.getAddress(), hi = entry + count * entrySize; entry < hi; entry += entrySize) {
            final long length = Unsafe.getLong(entry + VAR_LENGTH_OFFSET);
            // a shorter key is whole in the prefix words, and its key field is never read
            if (length > SortKeyEncoder.KEY_PREFIX_BYTES) {
                final long offset = spareHeap.getAppendOffset();
                Vect.memcpy(spareHeap.appendAddressFor(length), Unsafe.getLong(entry + BatchKeySort.VAR_KEY_OFFSET), length);
                Unsafe.putLong(entry + BatchKeySort.VAR_KEY_OFFSET, offset);
            }
        }
        final MemoryCARW compacted = spareHeap;
        spareHeap = keyHeap;
        keyHeap = compacted;
        encoder.setKeyHeap(keyHeap);
    }

    /**
     * Encodes the keys of {@code count} rows of {@code batch}, which {@link #canEncodeColumns} accepts, into the
     * entries from {@code dest} on, a key column at a time: the rows from row {@code lo} on, or those whose indexes
     * {@code selectedRows} lists from its {@code lo}-th on. An entry's tie word is the row's index in the batch where
     * the rows are selected, its slot counted from {@code slotBase} otherwise, and with {@code hasRowIds} the row id
     * the batch gives the row, which an entry of source row ids ranks before the slot.
     */
    void encodeColumns(BatchView batch, long dest, int lo, int count, long selectedRows, int slotBase, boolean hasRowIds) {
        assert !hasRowIds || lo == 0 && selectedRows == 0;
        for (int i = 0, n = keys.size(); i < n; i++) {
            final ColumnView key = batch.getColumn(SortColumn.columnIndex(keys.getQuick(i)));
            final int step = key.getIdentityStep();
            final int start = key.getIdentityStart() + (selectedRows == 0 ? lo * step : 0);
            final long indexes = key.getIndexAddress();
            final long first = indexes == 0 || selectedRows != 0 ? indexes : indexes + (long) lo * Integer.BYTES;
            encoder.encodeFixedColumn(i, dest, count, key.getDataAddress(), first, start, step, selectedRows);
        }
        encodedBatch = batch;
        encoder.finishFixedColumns(dest, count, slotBase, hasRowIds ? rowIds : null, selectedRows);
        encodedBatch = null;
    }

    /**
     * Encodes the keys of the row of {@code record} into the entry at {@code dest}, with {@code rowId} as its tie word.
     */
    void encodeRow(Record record, long dest, long rowId) {
        encoder.encode(record, dest, rowId);
    }

    /**
     * Frees the key heaps of the execution, once its entries no longer need their key tails.
     */
    void freeKeyHeap() {
        keyHeap.close();
        spareHeap.close();
    }

    DirectLongList getEntries() {
        return entries;
    }

    int getEntrySize() {
        return entrySize;
    }

    int getKeyLongs() {
        return keyLongs;
    }

    int getLongsPerEntry() {
        return longsPerEntry;
    }

    boolean isVariable() {
        return isVariable;
    }

    /**
     * Opens the entries of an execution over {@code input}, whose symbol tables give the ranks of the static symbol
     * keys: an owner builds them, and entries that share them adopt their owner's layout, the owner opened first.
     */
    void open(SymbolTableSource input, SqlExecutionContext context) {
        final MemoryTracker memoryTracker = context.getMemoryTracker();
        entries.setMemoryTracker(memoryTracker);
        keyHeap.setMemoryTracker(memoryTracker);
        spareHeap.setMemoryTracker(memoryTracker);
        if (encoder == null) {
            encoder = owner == null ? new SortKeyEncoder(metadata, keys, hasSourceRowId) : new SortKeyEncoder(metadata, keys, owner.encoder);
        }
        final SortKeyType keyType = owner == null ? encoder.init(input, memoryTracker) : encoder.initFrom(owner.encoder);
        sorter.open(keyType, context);
        isVariable = keyType.isVariable();
        encoder.setKeyHeap(keyHeap);
        entrySize = keyType.entrySize();
        longsPerEntry = entrySize / Long.BYTES;
        keyLongs = keyType.keyLength() / Long.BYTES;
    }

    /**
     * Gives back the key heap that the key of the entry at {@code entry}, the last one encoded, took, for an entry the
     * caller drops.
     */
    void reclaimKey(long entry) {
        if (isVariable) {
            keyHeap.jumpTo(Unsafe.getLong(entry + BatchKeySort.VAR_KEY_OFFSET));
        }
    }

    /**
     * Frees the memory of the execution; the entries open again for the next one.
     */
    void release() {
        sorter.close();
        entries.close();
        freeKeyHeap();
        Misc.free(encoder);
    }

    /**
     * The row that the {@code index}-th entry finds, its tie word.
     */
    int rowAt(int index) {
        return (int) Unsafe.getLong(entries.getAddress() + (long) index * entrySize + entrySize - Long.BYTES);
    }

    /**
     * Sorts the first {@code count} entries, in parallel bucket tasks where {@code isParallel} and they are many.
     */
    void sortEntries(long count, SqlExecutionCircuitBreaker circuitBreaker, boolean isParallel) {
        sorter.sort(entries.getAddress(), count, keyHeap, circuitBreaker, isParallel);
    }

    /**
     * Replaces the entries with those of {@code rowCount} rows of {@code rows}, which {@code record} reads, and sorts
     * them: the rows from the first on, or those whose indexes {@code ordinals} lists. An entry's tie word is the row's
     * index in {@code rows}, so the {@code i}-th row in the order is {@link #rowAt}{@code (i)}.
     */
    void sortRows(BatchView rows, BatchRecord record, @Nullable DirectIntList ordinals, int rowCount,
                  SqlExecutionCircuitBreaker circuitBreaker, boolean isParallel) {
        clear();
        entries.ensureCapacity((long) rowCount * longsPerEntry);
        if (canEncodeColumns(rows)) {
            for (int lo = 0; lo < rowCount; ) {
                final int count = Math.min(BatchRuntime.BATCH_ROW_COUNT, rowCount - lo);
                final long selectedRows = ordinals == null ? 0 : ordinals.getAddress() + (long) lo * Integer.BYTES;
                encodeColumns(rows, entries.getAppendAddress(), lo, count, selectedRows, lo, false);
                entries.skip((long) count * longsPerEntry);
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                lo += count;
            }
        } else {
            for (int i = 0; i < rowCount; i++) {
                final int row = ordinals == null ? i : ordinals.get(i);
                record.setRow(row);
                encoder.encode(record, entries.getAppendAddress(), row);
                entries.skip(longsPerEntry);
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
        }
        sortEntries(rowCount, circuitBreaker, isParallel);
    }
}
