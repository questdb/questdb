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

package io.questdb.griffin.engine.orderby;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.sql.DelegatingRecordCursor;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.vm.MemoryCARWImpl;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.Rows;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;

class EncodedSortLightRecordCursor implements DelegatingRecordCursor, RecordCursor.RowIdSource {
    private final IntHashSet buildReadColumns;
    private final SortKeyEncoder encoder;
    private final DirectLongList entryMem;
    // the LSD sort's scratch, see sortLsd(); null until the first
    private DirectLongList lsdScratch;
    private MemoryTracker memoryTracker;
    private final long keyCapBytes;
    private final MemoryCARW keyHeap;
    private final long parallelThreshold;
    private final long valueCapBytes;
    private RecordCursor baseCursor;
    private Record baseRecord;
    private SqlExecutionCircuitBreaker circuitBreaker;
    private long count;
    // the previous execution's entry count, a capacity hint for the next
    private long lastCount;
    // the entry count at which this execution grows its entries towards the previous one's, -1
    // for none
    private long hintAt = -1;
    // the sample the key spread reads, see SortKeyEncoder.spreadKeyWords()
    private long[] spreadSample;
    private long currentAddr;
    private long endAddr;
    private int entrySize;
    private boolean isOpen;
    private boolean isSorted;
    private SortKeyType keyType;
    private int longsPerEntry;
    private int rowIdOffset;
    private long startAddr;

    public EncodedSortLightRecordCursor(
            CairoConfiguration configuration,
            RecordMetadata metadata,
            IntList sortColumnFilter
    ) {
        try {
            this.encoder = new SortKeyEncoder(metadata, sortColumnFilter);
            this.buildReadColumns = SortKeyEncoder.extractSortKeyColumnIndexes(sortColumnFilter);
            this.entryMem = new DirectLongList(16 * 1024, MemoryTag.NATIVE_DEFAULT, true); // 128KB
            this.keyCapBytes = configuration.getSqlSortKeyMaxBytes();
            this.valueCapBytes = configuration.getSqlSortLightValueMaxBytes();
            this.parallelThreshold = configuration.getSqlSortEncodedParallelThreshold();
            final long keyHeapPageSize = configuration.getSqlSortKeyPageSize();
            // The key heap and the entry array share the same byte budget; size the
            // heap's page ceiling off the combined cap so a runaway build still trips
            // the overflow check rather than allocating without bound.
            final long maxKeyHeapBytes = Math.min(
                    Math.min(keyCapBytes, SortKeyEncoder.MAX_ENTRY_HEAP_BYTES)
                            + Math.min(valueCapBytes, SortKeyEncoder.MAX_ENTRY_HEAP_BYTES),
                    SortKeyEncoder.MAX_ENTRY_HEAP_BYTES
            );
            this.keyHeap = new MemoryCARWImpl(
                    keyHeapPageSize,
                    (int) Math.min(Integer.MAX_VALUE, maxKeyHeapBytes / Numbers.ceilPow2(keyHeapPageSize) + 1),
                    MemoryTag.NATIVE_DEFAULT,
                    PropertyKey.CAIRO_SQL_SORT_KEY_MAX_BYTES.getPropertyPath()
            );
            this.isOpen = true;
        } finally {
            if (!this.isOpen) {
                forceClose();
            }
        }
    }

    @Override
    public void close() {
        if (isOpen) {
            isOpen = false;
            forceClose();
        }
    }

    @Override
    public void copyRowFilterableRowIdsTo(DirectLongList target, PageFrameAddressCache addressCache) {
        long declaredRowCount = 0;
        for (long addr = startAddr; addr < endAddr; addr += entrySize) {
            if (addressCache.isFrameRowFilterable(Rows.toPartitionIndex(Unsafe.getLong(addr)))) {
                declaredRowCount++;
            }
        }
        if (declaredRowCount == 0) {
            return;
        }
        target.ensureCapacity(declaredRowCount);
        for (long addr = startAddr; addr < endAddr; addr += entrySize) {
            final long rowId = Unsafe.getLong(addr);
            if (addressCache.isFrameRowFilterable(Rows.toPartitionIndex(rowId))) {
                target.add(rowId);
            }
        }
    }

    @Override
    public Record getRecord() {
        return baseRecord;
    }

    @Override
    public Record getRecordB() {
        return baseCursor.getRecordB();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return baseCursor.getSymbolTable(columnIndex);
    }

    @Override
    public boolean hasNext() {
        if (!isSorted) {
            buildAndSort();
            isSorted = true;
        }
        if (currentAddr < endAddr) {
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            long rowId = Unsafe.getLong(currentAddr);
            currentAddr += entrySize;
            baseCursor.recordAt(baseRecord, rowId);
            return true;
        }
        return false;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return baseCursor.newSymbolTable(columnIndex);
    }

    @Override
    public void of(RecordCursor baseCursor, SqlExecutionContext executionContext) throws SqlException {
        // The tracker is rebound unconditionally below (outside the !isOpen guard) because
        // the ctor opens eagerly with isOpen=true; binding inside the guard would leave the
        // first query untracked. A second of() without an intervening close() would rebind
        // onto still-charged backing and underflow the per-query counter on free. close()
        // nulls baseCursor, so a null field here means fresh-or-closed.
        assert this.baseCursor == null : "of() without intervening close(): rebinding the memory tracker would underflow the per-query counter";
        // Take ownership before reopen() can throw: on a reopen OOM, close()
        // must find baseCursor here to free it instead of leaking it.
        this.baseCursor = baseCursor;
        this.baseRecord = baseCursor.getRecord();
        entryMem.setMemoryTracker(executionContext.getMemoryTracker());
        memoryTracker = executionContext.getMemoryTracker();
        if (!isOpen) {
            isOpen = true;
            entryMem.reopen();
        }
        baseCursor.setParquetDecodeHint(ParquetDecodeHint.SCATTERED);
        baseCursor.setParentUsedColumns(buildReadColumns);
        keyType = encoder.init(baseCursor);
        assert keyType != SortKeyType.UNSUPPORTED;
        if (keyType.isVariable()) {
            encoder.setKeyHeap(keyHeap);
        }
        entrySize = keyType.entrySize();
        rowIdOffset = keyType.rowIdOffset();
        longsPerEntry = entrySize / Long.BYTES;
        circuitBreaker = executionContext.getCircuitBreaker();
        isSorted = false;
        count = 0;
    }

    @Override
    public long preComputedStateSize() {
        return RecordCursor.fromBool(isSorted) + baseCursor.preComputedStateSize();
    }

    @Override
    public void recordAt(Record record, long atRowId) {
        baseCursor.recordAt(record, atRowId);
    }

    @Override
    public void setParquetDecodeHint(ParquetDecodeHint hint) {
        // We emit out of order, so of() pins the base to SCATTERED. An outer MONOTONIC push
        // (e.g. an ASOF light join slave) must not downgrade it and force base re-decodes.
    }

    @Override
    public long size() {
        return baseCursor.size();
    }

    @Override
    public void toTop() {
        currentAddr = startAddr;
        endAddr = startAddr + count * entrySize;
    }

    private void buildAndSort() {
        // Consult the breaker before consuming the base, so an empty base scan still observes cancellation.
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
        final boolean isVariable = keyType.isVariable();
        if (isVariable) {
            // Reset the key heap so a re-execution does not accrue stale key bytes;
            // appendAddressFor re-grows it lazily on the first encode.
            keyHeap.close();
        }
        // Pre-allocate if size is known
        long estimatedSize = baseCursor.size();
        long maxEntries = SortKeyEncoder.maxEntries(keyCapBytes, valueCapBytes, keyType);
        long maxEntryMemBytes = maxEntries * entrySize;
        if (estimatedSize > 0) {
            if (estimatedSize > maxEntries) {
                SortKeyEncoder.throwSortHeapOverflow(maxEntryMemBytes, true);
            }
            entryMem.setCapacity(estimatedSize * longsPerEntry);
        }
        // A size the base does not know is guessed from the previous execution's, see
        // EncodedSortCapacityHint
        hintAt = -1;
        if (estimatedSize <= 0 && lastCount > 0 && !isVariable) {
            final long start = EncodedSortCapacityHint.start(lastCount, maxEntries);
            entryMem.setCapacity(start * longsPerEntry);
            hintAt = Math.min(lastCount, maxEntries) > start ? start : -1;
        }

        // Collect (key, rowId) entries
        entryMem.clear();
        count = 0;
        if (isVariable) {
            // Variable keys spill into the key heap; the per-row check bounds the
            // entry array and the heap together against the combined budget.
            while (baseCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                entryMem.ensureCapacity(longsPerEntry);
                long addr = entryMem.getAppendAddress();
                encoder.encode(baseRecord, addr, baseRecord.getRowId());
                entryMem.skip(longsPerEntry);
                count++;
                if (count * entrySize + keyHeap.getAppendOffset() > maxEntryMemBytes) {
                    SortKeyEncoder.throwSortHeapOverflow(maxEntryMemBytes, true);
                }
            }
        } else if (estimatedSize > 0) {
            while (baseCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                long addr = entryMem.getAppendAddress();
                encoder.encode(baseRecord, addr, baseRecord.getRowId());
                entryMem.skip(longsPerEntry);
                count++;
            }
        } else {
            while (baseCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                if (count >= maxEntries) {
                    SortKeyEncoder.throwSortHeapOverflow(maxEntryMemBytes, true);
                }
                entryMem.ensureCapacity(longsPerEntry);
                long addr = entryMem.getAppendAddress();
                encoder.encode(baseRecord, addr, baseRecord.getRowId());
                entryMem.skip(longsPerEntry);
                if (++count == hintAt) {
                    applyCapacityHint(maxEntries);
                }
            }
        }

        if (count > 1) {
            if (isVariable) {
                long heapAddr = keyHeap.getAppendOffset() == 0 ? 0 : keyHeap.addressOf(0);
                Vect.sortEncodedVarEntries(entryMem.getAddress(), count, heapAddr, parallelThreshold, 0, 0);
            } else if (keyType.keyLength() != Long.BYTES || count < parallelThreshold || !sortLsd()) {
                if (keyType.keyLength() == Long.BYTES && count >= parallelThreshold) {
                    if (spreadSample == null) {
                        spreadSample = new long[SortKeyEncoder.SPREAD_SAMPLE_SIZE];
                    }
                    SortKeyEncoder.spreadKeyWords(entryMem.getAddress(), count, spreadSample);
                }
                Vect.sortEncodedEntries(entryMem.getAddress(), count, keyType.keyLength() / Long.BYTES, parallelThreshold, 0, 0);
            }
            circuitBreaker.statefulThrowExceptionIfTrippedNoThrottleOrYield();
        }
        if (isVariable) {
            // emit reads only rowIds; the key heap is not needed past the sort
            keyHeap.close();
        }
        lastCount = count;
        startAddr = entryMem.getAddress() + rowIdOffset;
        toTop();
        if (count > 0) {
            baseCursor.setRecordAtRows(this);
        }
        // Success-path free of the encoder's rank maps; a mid-build throw leaves them
        // for close(). The cursor is not retryable: buildAndSort resets state at entry.
        Misc.free(encoder);
    }

    // The stable parallel LSD sort of the entries, when the base's row ids ascend in scan order, see
    // Vect.sortEncodedEntriesLsd(); false leaves them to the MSD sort. Its scratch, as many entries
    // again, is charged to the query and freed once the entries are sorted.
    private boolean sortLsd() {
        if (lsdScratch == null) {
            lsdScratch = new DirectLongList(count * longsPerEntry, MemoryTag.NATIVE_DEFAULT, true);
        }
        lsdScratch.setMemoryTracker(memoryTracker);
        lsdScratch.reopen();
        try {
            lsdScratch.ensureCapacity(count * longsPerEntry);
            return Vect.sortEncodedEntriesLsd(entryMem.getAddress(), count, lsdScratch.getAddress());
        } finally {
            lsdScratch.close();
        }
    }

    private void forceClose() {
        lsdScratch = Misc.free(lsdScratch);
        Misc.free(entryMem);
        Misc.free(keyHeap);
        Misc.free(encoder);
        baseCursor = Misc.free(baseCursor);
        baseRecord = null;
    }

    private void applyCapacityHint(long maxEntries) {
        final long entries = EncodedSortCapacityHint.next(count, lastCount, maxEntries);
        entryMem.setCapacity(Math.max(entryMem.getCapacity(), entries * longsPerEntry));
        hintAt = entries < Math.min(lastCount, maxEntries) ? entries : -1;
    }
}
