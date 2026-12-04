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

import io.questdb.cairo.arr.ArrayTypeDriver;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.BorrowedArray;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordBlock;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.WindowSPI;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.std.BinarySequence;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.DirectByteSequenceView;
import io.questdb.std.Interval;
import io.questdb.std.Long256;
import io.questdb.std.Long256Impl;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import io.questdb.std.Unsafe;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.DirectString;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.io.Closeable;

public class RecordChain implements Closeable, RecordCursor, RecordSinkSPI, WindowSPI {
    protected final int columnCount;
    protected final long fixOffset;
    protected final MemoryCARW mem;
    protected final RecordChainRecord recordA;
    protected final RecordChainRecord recordB;
    protected final RecordSink recordSink;
    protected final long varOffset;
    private final long[] columnOffsets;
    protected long recordOffset;
    protected long varAppendOffset = 0L;
    private long nextRecordOffset = -1L;
    private SequentialBlock block;
    private RecordChainRecord recordC;
    private SymbolTableSource symbolTableResolver;

    /**
     * Sink may be null when the caller does not need {@code put(Record)} - e.g. the
     * Light window chain only allocates rows via {@link #beginRecord} and writes via
     * {@link RecordSinkSPI} methods, never copying a full record. Calling
     * {@code put(Record)} on a chain constructed without a sink throws NPE.
     */
    public RecordChain(
            @Transient @NotNull ColumnTypes columnTypes,
            @Nullable RecordSink recordSink,
            long pageSize,
            int maxPages
    ) {
        this(columnTypes, recordSink, pageSize, maxPages, null);
    }

    public RecordChain(
            @Transient @NotNull ColumnTypes columnTypes,
            @Nullable RecordSink recordSink,
            long pageSize,
            int maxPages,
            String maxPagesConfigKey
    ) {
        this(columnTypes, recordSink, Vm.getCARWInstance(pageSize, maxPages, MemoryTag.NATIVE_RECORD_CHAIN, maxPagesConfigKey));
    }

    protected RecordChain(@Transient @NotNull ColumnTypes columnTypes, @Nullable RecordSink recordSink, MemoryCARW mem) {
        this.mem = mem;
        try {
            this.recordSink = recordSink;
            this.columnCount = columnTypes.getColumnCount();
            this.recordA = this.newChainRecord();
            this.recordB = this.newChainRecord();
            long varOffset = 0L;
            long fixOffset = 0L;

            this.columnOffsets = new long[columnCount];
            for (int i = 0; i < columnCount; i++) {
                int type = columnTypes.getColumnType(i);
                if (ColumnType.isVarSize(type)) {
                    columnOffsets[i] = varOffset;
                    varOffset += 8;
                } else {
                    columnOffsets[i] = fixOffset;
                    fixOffset += ColumnType.sizeOf(type);
                }
            }
            this.varOffset = varOffset;
            this.fixOffset = fixOffset;
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    public long addressOf(long offset) {
        return mem.addressOf(offset);
    }

    /**
     * Appends {@code rowCount} records to a chain without variable-size columns, linked like
     * {@code rowCount} calls of {@link #beginRecord}: the first after the record at
     * {@code prevOffset}, or after none when it is -1, and each after the one before it. Their
     * columns are left for the caller to write: record {@code r}'s column {@code c} is at
     * {@code addressOf(first) + r * getFixedRecordStride() + getOffsetOfColumn(0, c)}, where
     * {@code first} is the offset returned. The records lie one after another in memory, so those
     * addresses stay valid until the chain grows again.
     *
     * @return the offset of the first record appended
     */
    public long appendFixedRecords(long prevOffset, int rowCount) {
        assert varOffset == 0 : "the chain has a variable-size column";
        assert rowCount > 0;
        final long stride = getFixedRecordStride();
        final long first = varAppendOffset;
        final long end = first + stride * rowCount;
        final long address = mem.appendAddressFor(first, end - first);
        final long last = end - stride;
        for (long offset = first; offset < last; offset += stride) {
            Unsafe.putLong(address + (offset - first), offset + stride);
        }
        // no next record
        Unsafe.putLong(address + (last - first), -1L);
        if (prevOffset != -1) {
            mem.putLong(prevOffset, first);
        }
        recordOffset = last;
        varAppendOffset = end;
        mem.jumpTo(end);
        return first;
    }

    public long beginRecord(long prevOffset) {
        // no next record
        mem.putLong(varAppendOffset, -1);
        recordOffset = varAppendOffset;
        if (prevOffset != -1) {
            mem.putLong(prevOffset, recordOffset);
        }
        mem.jumpTo(rowToDataOffset(recordOffset + varOffset));
        varAppendOffset = rowToDataOffset(recordOffset + varOffset + fixOffset);
        return recordOffset;
    }

    @Override
    public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
        long result = 0;
        while (nextRecordOffset != -1) {
            result++;
            nextRecordOffset = mem.getLong(nextRecordOffset);
        }
        counter.add(result);
    }

    /**
     * The chain's memory, empty or not, grows to hold at least {@code bytes} from its start, so
     * that appending that much does not reallocate (and copy) it on the way.
     */
    public void reserve(long bytes) {
        if (bytes > mem.size()) {
            mem.extend(bytes);
        }
    }

    /**
     * The bytes the chain's records take, fixed and variable parts.
     */
    public long usedBytes() {
        return mem.getAppendOffset();
    }

    public void clear() {
        // memory will self-extend on write
        // reads are prevented by setting nextRecordOffset to -1
        // Misc.free is null-safe: the ctor calls close() on its error path, where mem may be null.
        Misc.free(mem);
        nextRecordOffset = -1L;
        varAppendOffset = 0L;
    }

    /**
     * Forgets every record like {@link #clear()}, but keeps the memory for the next ones when no
     * more than {@code maxKeptBytes} of it are allocated, so that refilling the chain does not
     * fault fresh pages in. Gives it back otherwise.
     *
     * @return the bytes kept, 0 when the memory was given back
     */
    public long clearKeepingMemory(long maxKeptBytes) {
        final long size = mem.size();
        if (size > maxKeptBytes) {
            clear();
            return 0;
        }
        mem.jumpTo(0);
        nextRecordOffset = -1L;
        varAppendOffset = 0L;
        return size;
    }

    @Override
    public void close() {
        clear();
        symbolTableResolver = null;
    }

    @Override
    public long getAddress(long recordOffset, int columnIndex) {
        return addressOf(getOffsetOfColumn(recordOffset, columnIndex));
    }

    public long getAppendOffset() {
        return mem.getAppendOffset();
    }

    /**
     * The distance between two records that {@link #appendFixedRecords} appended one after the
     * other: a record's link to the next one, then its fixed-size columns.
     */
    public long getFixedRecordStride() {
        return rowToDataOffset(0) + fixOffset;
    }

    /**
     * The offset of the record after the one at {@code recordOffset}, or -1 for the last one. The
     * first record of a filled chain is at offset 0.
     */
    public long getNextRecordOffset(long recordOffset) {
        return mem.getLong(recordOffset);
    }

    @TestOnly
    public long getReservedBytes() {
        return mem.size();
    }

    public long getOffsetOfColumn(long recordOffset, int columnIndex) {
        return rowToDataOffset(recordOffset) + varOffset + columnOffsets[columnIndex];
    }

    @Override
    public Record getRecord() {
        return recordA;
    }

    @Override
    public Record getRecordAt(long recordOffset) {
        if (recordC == null) {
            recordC = newChainRecord();
        }
        recordC.of(rowToDataOffset(recordOffset));
        return recordC;
    }

    @Override
    public Record getRecordB() {
        return recordB;
    }

    @Override
    public boolean hasNext() {
        if (nextRecordOffset != -1) {
            final long offset = nextRecordOffset;
            nextRecordOffset = mem.getLong(nextRecordOffset);
            recordA.of(rowToDataOffset(offset));
            return true;
        }
        return false;
    }

    public void of(long nextRecordOffset) {
        assert nextRecordOffset == -1 || (nextRecordOffset > -1 && nextRecordOffset + Long.BYTES <= mem.size());
        this.nextRecordOffset = nextRecordOffset;
    }

    @Override
    public long preComputedStateSize() {
        // chain just streams rows from the cache
        return 0;
    }

    /**
     * A block over the rows that the next {@link #hasNext()} calls return, see
     * {@link RecordCursor#peekRecordBlock(int)}, for a chain without variable-size columns whose
     * records were appended one after another, each linked to the one before it, and are iterated
     * in that order. Their rows then lie at a constant stride. The caller vouches for the order: a
     * chain that links its records otherwise, such as a join's per-key chains, must not use it.
     *
     * @return the block, or null when the chain has a variable-size column or no row is left
     */
    @Nullable
    public RecordBlock peekSequentialRecordBlock(int maxRows) {
        if (varOffset != 0 || nextRecordOffset == -1) {
            return null;
        }
        final long stride = rowToDataOffset(0) + fixOffset;
        final long rows = (varAppendOffset - nextRecordOffset) / stride;
        assert (varAppendOffset - nextRecordOffset) % stride == 0 : "records are not at a constant stride";
        if (rows < 1) {
            return null;
        }
        if (block == null) {
            block = new SequentialBlock();
        }
        block.of(nextRecordOffset, (int) Math.min(rows, maxRows), stride);
        return block;
    }

    public long put(Record record, long prevRecordOffset) {
        return put(record, prevRecordOffset, recordSink);
    }

    /**
     * Appends {@code record} as {@link #put(Record, long)} does, copied by {@code sink} rather
     * than the chain's own: a sink may hold scratch state, such as the DECIMAL128 and DECIMAL256
     * values it stages, so threads that each fill chains of their own must each copy through a
     * sink of their own too.
     */
    public long put(Record record, long prevRecordOffset, RecordSink sink) {
        long offset = beginRecord(prevRecordOffset);
        sink.copy(record, this);
        return offset;
    }

    @Override
    public void putArray(@NotNull ArrayView value) {
        mem.putLong(rowToDataOffset(recordOffset), varAppendOffset);
        recordOffset += 8;
        // appendAddressFor grows the memory if necessary
        long byteCount = ArrayTypeDriver.getPlainValueSize(value);
        final long appendAddress = mem.appendAddressFor(varAppendOffset, byteCount);
        ArrayTypeDriver.appendPlainValue(appendAddress, value);
        varAppendOffset += byteCount;
    }

    @Override
    public void putArray(long recordOffset, int columnIndex, @NotNull ArrayView value) {
        // For variable-size columns (like arrays), the pointer is stored at the beginning of the record
        // Calculate the offset: rowToDataOffset + columnOffsets[columnIndex]
        // (do NOT add varOffset since array columns are already in the var-size area)
        long columnOffset = rowToDataOffset(recordOffset) + columnOffsets[columnIndex];
        // Write the pointer to where the array data will be stored
        mem.putLong(columnOffset, varAppendOffset);
        // Write the actual array data
        long byteCount = ArrayTypeDriver.getPlainValueSize(value);
        final long appendAddress = mem.appendAddressFor(varAppendOffset, byteCount);
        ArrayTypeDriver.appendPlainValue(appendAddress, value);
        varAppendOffset += byteCount;
    }

    @Override
    public void putBin(BinarySequence value) {
        if (value == null) {
            putNull();
        } else {
            long offset = mem.getAppendOffset();
            mem.putLong(rowToDataOffset(recordOffset), varAppendOffset);
            recordOffset += 8;
            mem.jumpTo(varAppendOffset);
            mem.putBin(value);
            varAppendOffset = mem.getAppendOffset();
            mem.jumpTo(offset);
        }
    }

    @Override
    public void putBool(boolean value) {
        mem.putBool(value);
    }

    @Override
    public void putByte(byte value) {
        mem.putByte(value);
    }

    @Override
    public void putChar(char value) {
        mem.putChar(value);
    }

    @Override
    public void putDate(long date) {
        putLong(date);
    }

    @Override
    public void putDecimal128(Decimal128 decimal128) {
        mem.putDecimal128(decimal128.getHigh(), decimal128.getLow());
    }

    @Override
    public void putDecimal256(Decimal256 decimal256) {
        mem.putDecimal256(decimal256.getHh(), decimal256.getHl(), decimal256.getLh(), decimal256.getLl());
    }

    @Override
    public void putDouble(double value) {
        mem.putDouble(value);
    }

    @Override
    public void putFloat(float value) {
        mem.putFloat(value);
    }

    @Override
    public void putIPv4(int value) {
        putInt(value);
    }

    @Override
    public void putInt(int value) {
        mem.putInt(value);
    }

    @Override
    public void putInterval(Interval interval) {
        mem.putLong128(interval.getLo(), interval.getHi());
    }

    @Override
    public void putLong(long value) {
        mem.putLong(value);
    }

    @Override
    public void putLong128(long lo, long hi) {
        mem.putLong128(lo, hi);
    }

    @Override
    public void putLong256(Long256 value) {
        mem.putLong256(value);
    }

    @Override
    public void putLong256(long l0, long l1, long l2, long l3) {
        mem.putLong256(l0, l1, l2, l3);
    }

    @Override
    public void putRecord(Record value) {
        // no-op
    }

    @Override
    public void putShort(short value) {
        mem.putShort(value);
    }

    @Override
    public void putStr(CharSequence value) {
        if (value != null) {
            mem.putLong(rowToDataOffset(recordOffset), varAppendOffset);
            recordOffset += 8;
            mem.putStr(varAppendOffset, value);
            varAppendOffset += Vm.getStorageLength(value.length());
        } else {
            putNull();
        }
    }

    @Override
    public void putStr(CharSequence value, int lo, int hi) {
        final int len = hi - lo;
        mem.putLong(rowToDataOffset(recordOffset), varAppendOffset);
        recordOffset += 8;
        mem.putStr(varAppendOffset, value, lo, len);
        varAppendOffset += Vm.getStorageLength(len);
    }

    @Override
    public void putTimestamp(long value) {
        putLong(value);
    }

    @Override
    public void putVarchar(Utf8Sequence value) {
        if (value != null) {
            mem.putLong(rowToDataOffset(recordOffset), varAppendOffset);
            recordOffset += 8;
            // appendAddressFor grows the memory if necessary
            int byteCount = VarcharTypeDriver.getSingleMemValueByteCount(value);
            final long appendAddress = mem.appendAddressFor(varAppendOffset, byteCount);
            VarcharTypeDriver.appendPlainValue(appendAddress, value, false);
            varAppendOffset += byteCount;
        } else {
            putNull();
        }
    }

    @Override
    public void recordAt(Record record, long row) {
        ((RecordChainRecord) record).of(rowToDataOffset(row));
    }

    /**
     * Forgets the records but, unlike {@link #clear()}, keeps the memory for the next ones, and
     * makes room for {@code recordCount} records of the fixed part's size in one allocation, so a
     * chain whose size is known up front does not grow a page at a time.
     */
    public void rewind(long recordCount) {
        if (recordCount > 0) {
            // a record is its link to the next one, then the var-size offsets, then the fixed part
            mem.jumpTo(recordCount * (rowToDataOffset(0) + varOffset + fixOffset));
        }
        mem.jumpTo(0);
        nextRecordOffset = -1L;
        varAppendOffset = 0L;
    }

    /**
     * Binds the per-query native memory tracker. The chain is lazy by design
     * (the inner MemoryCARW does not allocate native memory until the first
     * write), so factories can safely set the tracker between cursors as long
     * as the chain's backing has been released first via {@link #clear()} or
     * {@link #close()}.
     */
    public void setMemoryTracker(@Nullable MemoryTracker tracker) {
        mem.setMemoryTracker(tracker);
    }

    public void setSymbolTableResolver(SymbolTableSource resolver) {
        this.symbolTableResolver = resolver;
    }

    @Override
    public long size() {
        return -1;
    }

    /**
     * Moves the iteration past the first {@code rowCount} rows of the block
     * {@link #peekSequentialRecordBlock(int)} returned.
     */
    public void skipSequentialRecordBlock(int rowCount) {
        if (rowCount < 1) {
            return;
        }
        final long stride = rowToDataOffset(0) + fixOffset;
        final long next = nextRecordOffset + rowCount * stride;
        assert next <= varAppendOffset;
        assert mem.getLong(next - stride) == (next == varAppendOffset ? -1 : next) : "records are not linked in append order";
        nextRecordOffset = next == varAppendOffset ? -1 : next;
    }

    @Override
    public void skip(int bytes) {
        mem.skip(bytes);
    }

    @Override
    public void skipVarSize() {
        // The column's owner, such as a window function's pass 2, writes the slot later.
        // Until then it holds NULL rather than whatever the freshly allocated memory held,
        // which a reader would dereference as a pointer.
        putNull();
    }

    @Override
    public void toTop() {
        if (mem.getAppendOffset() == 0) {
            nextRecordOffset = -1L;
        } else {
            nextRecordOffset = 0L;
        }
    }

    private void putNull() {
        mem.putLong(rowToDataOffset(recordOffset), TableUtils.NULL_LEN);
        recordOffset += 8;
    }

    protected RecordChainRecord newChainRecord() {
        return new RecordChainRecord(columnCount);
    }

    protected long rowToDataOffset(long row) {
        return row + 8;
    }

    private class SequentialBlock implements RecordBlock {
        private final RecordChainRecord record = newChainRecord();
        private long firstOffset;
        private int rowCount;
        private long stride;

        @Override
        public long getColumnAddress(int columnIndex) {
            // getOffsetOfColumn() less varOffset, which is 0: peekSequentialRecordBlock() offers no
            // block over a chain with a variable-size column
            assert varOffset == 0;
            return mem.addressOf(rowToDataOffset(firstOffset) + columnOffsets[columnIndex]);
        }

        @Override
        public long getColumnStride(int columnIndex) {
            return stride;
        }

        @Override
        public Record getRecordAt(int row) {
            record.of(rowToDataOffset(firstOffset + row * stride));
            return record;
        }

        @Override
        public int getRowCount() {
            return rowCount;
        }

        void of(long firstOffset, int rowCount, long stride) {
            this.firstOffset = firstOffset;
            this.rowCount = rowCount;
            this.stride = stride;
        }
    }

    protected class RecordChainRecord implements Record {
        private final ObjList<BorrowedArray> arrays;
        private final ObjList<DirectByteSequenceView> bsViews;
        private final ObjList<DirectString> csViewsA;
        private final ObjList<DirectString> csViewsB;
        private final ObjList<Interval> intervals;
        private final ObjList<Long256Impl> longs256A;
        private final ObjList<Long256Impl> longs256B;
        private final ObjList<DirectUtf8String> utf8ViewsA;
        private final ObjList<DirectUtf8String> utf8ViewsB;
        protected long baseOffset;
        private long fixedOffset;

        public RecordChainRecord(int columnCount) {
            this.bsViews = new ObjList<>(columnCount);
            this.csViewsA = new ObjList<>(columnCount);
            this.csViewsB = new ObjList<>(columnCount);
            this.intervals = new ObjList<>(columnCount);
            this.longs256A = new ObjList<>(columnCount);
            this.longs256B = new ObjList<>(columnCount);
            this.utf8ViewsA = new ObjList<>(columnCount);
            this.utf8ViewsB = new ObjList<>(columnCount);
            this.arrays = new ObjList<>(columnCount);
        }

        @Override
        public ArrayView getArray(int col, int columnType) {
            long offset = varWidthColumnOffset(col);
            long addr = mem.addressOf(offset);
            return ArrayTypeDriver.getPlainValue(addr, array(col));
        }

        @Override
        public BinarySequence getBin(int col) {
            long offset = varWidthColumnOffset(col);
            return offset == -1 ? null : mem.getBin(offset, bsView(col));
        }

        @Override
        public long getBinLen(int col) {
            long offset = varWidthColumnOffset(col);
            return offset == -1 ? TableUtils.NULL_LEN : mem.getLong(offset);
        }

        @Override
        public boolean getBool(int col) {
            return mem.getBool(fixedWithColumnOffset(col));
        }

        @Override
        public byte getByte(int col) {
            return mem.getByte(fixedWithColumnOffset(col));
        }

        @Override
        public char getChar(int col) {
            return mem.getChar(fixedWithColumnOffset(col));
        }

        @Override
        public void getDecimal128(int col, Decimal128 sink) {
            mem.getDecimal128(fixedWithColumnOffset(col), sink);
        }

        @Override
        public short getDecimal16(int col) {
            return mem.getDecimal16(fixedWithColumnOffset(col));
        }

        @Override
        public void getDecimal256(int col, Decimal256 sink) {
            mem.getDecimal256(fixedWithColumnOffset(col), sink);
        }

        @Override
        public int getDecimal32(int col) {
            return mem.getDecimal32(fixedWithColumnOffset(col));
        }

        @Override
        public long getDecimal64(int col) {
            return mem.getDecimal64(fixedWithColumnOffset(col));
        }

        @Override
        public byte getDecimal8(int col) {
            return mem.getDecimal8(fixedWithColumnOffset(col));
        }

        @Override
        public double getDouble(int col) {
            return mem.getDouble(fixedWithColumnOffset(col));
        }

        @Override
        public float getFloat(int col) {
            return mem.getFloat(fixedWithColumnOffset(col));
        }

        @Override
        public byte getGeoByte(int col) {
            // No column tops, return byte from mem.
            return mem.getByte(fixedWithColumnOffset(col));
        }

        @Override
        public int getGeoInt(int col) {
            // No column tops, return int from mem.
            return mem.getInt(fixedWithColumnOffset(col));
        }

        @Override
        public long getGeoLong(int col) {
            // No column tops, return long from mem.
            return mem.getLong(fixedWithColumnOffset(col));
        }

        @Override
        public short getGeoShort(int col) {
            // No column tops, return short from mem.
            return mem.getShort(fixedWithColumnOffset(col));
        }

        @Override
        public int getIPv4(int col) {
            return mem.getIPv4(fixedWithColumnOffset(col));
        }

        @Override
        public int getInt(int col) {
            return mem.getInt(fixedWithColumnOffset(col));
        }

        @Override
        public Interval getInterval(int col) {
            final long offset = fixedWithColumnOffset(col);
            return interval(col).of(mem.getLong(offset), mem.getLong(offset + Long.BYTES));
        }

        @Override
        public long getLong(int col) {
            return mem.getLong(fixedWithColumnOffset(col));
        }

        @Override
        public long getLong128Hi(int col) {
            return mem.getLong(fixedWithColumnOffset(col) + Long.BYTES);
        }

        @Override
        public long getLong128Lo(int col) {
            return mem.getLong(fixedWithColumnOffset(col));
        }

        @Override
        public void getLong256(int col, CharSink<?> sink) {
            mem.getLong256(fixedWithColumnOffset(col), sink);
        }

        @Override
        public Long256 getLong256A(int col) {
            Long256Impl long256 = long256A(col);
            mem.getLong256(fixedWithColumnOffset(col), long256);
            return long256;
        }

        @Override
        public Long256 getLong256B(int col) {
            Long256Impl long256 = long256B(col);
            mem.getLong256(fixedWithColumnOffset(col), long256);
            return long256;
        }

        @Override
        public long getLongIPv4(int col) {
            return Numbers.ipv4ToLong(mem.getIPv4(fixedWithColumnOffset(col)));
        }

        @Override
        public long getRowId() {
            return baseOffset - 8;
        }

        @Override
        public short getShort(int col) {
            return mem.getShort(fixedWithColumnOffset(col));
        }

        @Override
        public CharSequence getStrA(int col) {
            long offset = varWidthColumnOffset(col);
            assert offset > -2;
            return offset == -1 ? null : mem.getStr(offset, csViewA(col));
        }

        @Override
        public CharSequence getStrB(int col) {
            long offset = varWidthColumnOffset(col);
            assert offset > -2;
            return offset == -1 ? null : mem.getStr(offset, csViewB(col));
        }

        @Override
        public int getStrLen(int col) {
            final long offset = varWidthColumnOffset(col);
            if (offset > -1) {
                return mem.getInt(offset);
            }
            return TableUtils.NULL_LEN;
        }

        @Override
        public CharSequence getSymA(int col) {
            return symbolTableResolver.getSymbolTable(col).valueOf(getInt(col));
        }

        @Override
        public CharSequence getSymB(int col) {
            return symbolTableResolver.getSymbolTable(col).valueBOf(getInt(col));
        }

        @Override
        public Utf8Sequence getVarcharA(int col) {
            long offset = varWidthColumnOffset(col);
            if (offset == -1) {
                return null;
            }
            long addr = mem.addressOf(offset);
            return VarcharTypeDriver.getPlainValue(addr, utf8ViewA(col));
        }

        @Override
        public Utf8Sequence getVarcharB(int col) {
            long offset = varWidthColumnOffset(col);
            if (offset == -1) {
                return null;
            }
            long addr = mem.addressOf(offset);
            return VarcharTypeDriver.getPlainValue(addr, utf8ViewB(col));
        }

        @Override
        public int getVarcharSize(int col) {
            final long offset = varWidthColumnOffset(col);
            if (offset > -1) {
                return VarcharTypeDriver.getPlainValueSize(mem, offset);
            }
            return TableUtils.NULL_LEN;
        }

        private BorrowedArray array(int columnIndex) {
            if (arrays.getQuiet(columnIndex) == null) {
                arrays.extendAndSet(columnIndex, new BorrowedArray());
            }
            return arrays.getQuick(columnIndex);
        }

        private DirectByteSequenceView bsView(int columnIndex) {
            if (bsViews.getQuiet(columnIndex) == null) {
                bsViews.extendAndSet(columnIndex, new DirectByteSequenceView());
            }
            return bsViews.getQuick(columnIndex);
        }

        private DirectString csViewA(int columnIndex) {
            if (csViewsA.getQuiet(columnIndex) == null) {
                csViewsA.extendAndSet(columnIndex, new DirectString());
            }
            return csViewsA.getQuick(columnIndex);
        }

        private DirectString csViewB(int columnIndex) {
            if (csViewsB.getQuiet(columnIndex) == null) {
                csViewsB.extendAndSet(columnIndex, new DirectString());
            }
            return csViewsB.getQuick(columnIndex);
        }

        private long fixedWithColumnOffset(int index) {
            return fixedOffset + columnOffsets[index];
        }

        private Interval interval(int columnIndex) {
            if (intervals.getQuiet(columnIndex) == null) {
                intervals.extendAndSet(columnIndex, new Interval());
            }
            return intervals.getQuick(columnIndex);
        }

        private Long256Impl long256A(int columnIndex) {
            if (longs256A.getQuiet(columnIndex) == null) {
                longs256A.extendAndSet(columnIndex, new Long256Impl());
            }
            return longs256A.getQuick(columnIndex);
        }

        private Long256Impl long256B(int columnIndex) {
            if (longs256B.getQuiet(columnIndex) == null) {
                longs256B.extendAndSet(columnIndex, new Long256Impl());
            }
            return longs256B.getQuick(columnIndex);
        }

        private DirectUtf8String utf8ViewA(int columnIndex) {
            if (utf8ViewsA.getQuiet(columnIndex) == null) {
                utf8ViewsA.extendAndSet(columnIndex, new DirectUtf8String());
            }
            return utf8ViewsA.getQuick(columnIndex);
        }

        private DirectUtf8String utf8ViewB(int columnIndex) {
            if (utf8ViewsB.getQuiet(columnIndex) == null) {
                utf8ViewsB.extendAndSet(columnIndex, new DirectUtf8String());
            }
            return utf8ViewsB.getQuick(columnIndex);
        }

        private long varWidthColumnOffset(int index) {
            return mem.getLong(baseOffset + columnOffsets[index]);
        }

        protected void of(long offset) {
            this.baseOffset = offset;
            this.fixedOffset = offset + varOffset;
        }
    }
}
