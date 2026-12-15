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

package io.questdb.cairo;

import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.vm.MemoryCARWImpl;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryARW;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * RecordArray is similar to RecordChain, except that it stores the record's startOffset in a separate memory
 * location instead of at the record header.
 * This enhances its random access capability, making it behave more like an array,
 * while sacrificing the ability to access records like a linked list.
 * <p>
 * When all columns are fixed-width ({@code varOffset == 0}), row N sits at
 * offset {@code N * fixOffset} by construction, so the per-row aux index is
 * redundant and not allocated.
 */
public class RecordArray extends RecordChain {
    private final MemoryARW auxMem;
    private long nextRecordIndex = 0L;
    private long size = 0L;

    public RecordArray(@NotNull ColumnTypes columnTypes, RecordSink recordSink, long pageSize, int maxPages) {
        this(columnTypes, recordSink, pageSize, maxPages, null);
    }

    public RecordArray(
            @NotNull ColumnTypes columnTypes,
            @Nullable RecordSink recordSink,
            long pageSize,
            int maxPages,
            String maxPagesConfigKey
    ) {
        super(columnTypes, recordSink, pageSize, maxPages, maxPagesConfigKey);
        try {
            this.auxMem = varOffset > 0
                    ? Vm.getCARWInstance(Math.max(pageSize >> 4, Long.BYTES), maxPages, MemoryTag.NATIVE_RECORD_CHAIN, maxPagesConfigKey)
                    : null;
        } catch (Throwable th) {
            super.close();
            throw th;
        }
    }

    /**
     * An array whose memory starts at {@code initialSize} bytes and doubles up to {@code pageSize}, so it takes memory in
     * proportion to the records it holds, see {@link MemoryCARWImpl}; its record offsets take a sixteenth of both.
     */
    public RecordArray(
            @NotNull ColumnTypes columnTypes,
            @NotNull RecordSink recordSink,
            long initialSize,
            long pageSize,
            int maxPages
    ) {
        super(columnTypes, recordSink, initialSize, pageSize, maxPages);
        try {
            this.auxMem = varOffset > 0
                    ? new MemoryCARWImpl(Math.max(pageSize >> 4, Long.BYTES), maxPages, MemoryTag.NATIVE_RECORD_CHAIN, null, initialSize >> 4)
                    : null;
        } catch (Throwable th) {
            super.close();
            throw th;
        }
    }

    protected RecordArray(@NotNull ColumnTypes columnTypes, RecordSink recordSink, MemoryCARW mem, MemoryARW auxMem) {
        super(columnTypes, recordSink, mem);
        this.auxMem = varOffset > 0 ? auxMem : Misc.free(auxMem);
    }

    public long beginRecord() {
        recordOffset = varAppendOffset;
        if (auxMem != null) {
            auxMem.putLong(recordOffset);
        }
        size++;
        varAppendOffset = recordOffset + varOffset + fixOffset;
        // First jumpTo extends pages to the row end so random-access writes
        // via getAddressAtRowIndex land on allocated memory; second rewinds
        mem.jumpTo(varAppendOffset);
        mem.jumpTo(recordOffset + varOffset);
        return recordOffset;
    }

    @Override
    public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
        counter.add(size - nextRecordIndex);
        nextRecordIndex = size;
    }

    @Override
    public void clear() {
        super.clear();
        size = 0L;
        nextRecordIndex = 0L;
        if (auxMem != null) {
            auxMem.close();
        }
    }

    /**
     * Returns the native address of {@code columnIndex} in the row stored
     * under the given dense rowIndex, without disturbing any positioned record.
     * Used by callers that need to write into a fixed column slot for a row
     * referenced only by its rowIndex.
     */
    public long getAddressAtRowIndex(long rowIndex, int columnIndex) {
        return getAddress(rowToOffset(rowIndex), columnIndex);
    }

    public long getNextRecordIndex() {
        return nextRecordIndex;
    }

    @Override
    public boolean hasNext() {
        if (nextRecordIndex < size) {
            recordA.of(rowToOffset(nextRecordIndex));
            nextRecordIndex++;
            return true;
        }
        return false;
    }

    public boolean hasPrev() {
        if (nextRecordIndex >= 0 && nextRecordIndex < size) {
            recordA.of(rowToOffset(nextRecordIndex));
            nextRecordIndex--;
            return true;
        }
        return false;
    }

    public long put(Record record) {
        long offset = beginRecord();
        recordSink.copy(record, this);
        return offset;
    }

    public void putArrayAtRowIndex(long rowIndex, int columnIndex, @NotNull ArrayView value) {
        putArray(rowToOffset(rowIndex), columnIndex, value);
    }

    /**
     * Appends a row of an array with the same columns, byte for byte. A stored row passing through the generated sink
     * would make the sink's reads polymorphic, which stops the compiler inlining them for the base record.
     */
    public void putRow(RecordArray source, long rowIndex) {
        final long sourceOffset = source.rowToOffset(rowIndex);
        final long sourceEnd = rowIndex + 1 < source.size ? source.rowToOffset(rowIndex + 1) : source.varAppendOffset;
        final long length = sourceEnd - sourceOffset;
        final long offset = beginRecord();
        final long address = mem.appendAddressFor(offset, length);
        Vect.memcpy(address, source.addressOf(sourceOffset), length);
        for (long p = address, hi = address + varOffset; p < hi; p += Long.BYTES) {
            final long varAddress = Unsafe.getLong(p);
            if (varAddress != TableUtils.NULL_LEN) {
                Unsafe.putLong(p, varAddress - sourceOffset + offset);
            }
        }
        varAppendOffset = offset + length;
    }

    public void recordAtRowIndex(Record record, long rowIndex) {
        recordAt(record, rowToOffset(rowIndex));
    }

    /**
     * Empties the array like {@link #clear()}, but keeps its memory, so a caller
     * that refills the array repeatedly does not reallocate it each time.
     */
    public void reset() {
        varAppendOffset = 0L;
        size = 0L;
        nextRecordIndex = 0L;
        if (auxMem != null) {
            auxMem.jumpTo(0);
        }
    }

    @Override
    public void setMemoryTracker(@Nullable MemoryTracker tracker) {
        // Bind auxMem too (the per-row startOffset region), else it escapes the
        // per-query limit. auxMem is absent for fixed-width-only chains.
        super.setMemoryTracker(tracker);
        if (auxMem != null) {
            auxMem.setMemoryTracker(tracker);
        }
    }

    @Override
    public long size() {
        return size;
    }

    public void toBottom() {
        nextRecordIndex = size - 1;
    }

    @Override
    public void toTop() {
        nextRecordIndex = 0;
    }

    private long rowToOffset(long rowIndex) {
        return auxMem != null ? auxMem.getLong(rowIndex * Long.BYTES) : rowIndex * fixOffset;
    }

    @Override
    protected RecordChainRecord newChainRecord() {
        return new RecordArrayRecord(columnCount);
    }

    @Override
    protected long rowToDataOffset(long row) {
        return row;
    }

    class RecordArrayRecord extends RecordChainRecord {
        public RecordArrayRecord(int columnCount) {
            super(columnCount);
        }

        @Override
        public long getRowId() {
            return baseOffset;
        }
    }
}
