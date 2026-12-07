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

package io.questdb.cairo.sql;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.BorrowedArray;
import io.questdb.cairo.vm.NullMemoryCMR;
import io.questdb.std.BinarySequence;
import io.questdb.std.BoolList;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.IntHashSet;
import io.questdb.std.Long256;
import io.questdb.std.Long256Acceptor;
import io.questdb.std.Unsafe;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.DirectString;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8SplitString;
import org.jetbrains.annotations.Nullable;

/**
 * A specialized {@link PageFrameMemoryRecord} for late materialization scenarios where some
 * columns contain only filtered (compacted) data while others contain full unfiltered data.
 * <p>
 * <b>Column types:</b>
 * <ul>
 *   <li><b>Filter columns</b> (marked in {@code filterIndexes}): hold full unfiltered data.
 *       These columns are addressed by the absolute row index within the frame.</li>
 *   <li><b>Non-filter columns</b>: hold compacted data for filtered rows only. These columns
 *       are addressed by the compacted index (position within the filtered rows list).</li>
 * </ul>
 * <p>
 * Positioning is done via {@link #setFilteredRowIndex(long, long)}, which takes both the
 * absolute and compacted indices. This single method handles both sequential iteration
 * (GROUP BY) and out-of-order access (HORIZON JOIN's K-way merge by horizon timestamp).
 * <p>
 * Inherited {@link #setRowIndex(long)} is overridden to throw
 * {@link UnsupportedOperationException}: the absolute index alone is not enough to position a
 * filtered record, so callers must use {@link #setFilteredRowIndex(long, long)}.
 * <p>
 * Inherited {@link #getPageAddress(int)} is also overridden to throw: filter and non-filter
 * columns use different indices, so a single raw page address has no consistent meaning here.
 * Callers must read column data through the record's typed getters, or use
 * {@link #getBatchPageAddress(int, long, long, long)} for a contiguous slice addressed by both
 * the absolute and compacted start indices.
 * <p>
 * For scenarios requiring full random access over an unfiltered frame, use
 * {@link PageFrameMemoryRecord} instead.
 *
 * @see PageFrameMemoryRecord
 */
public class PageFrameFilteredMemoryRecord extends PageFrameMemoryRecord {
    private final BoolList filteredColumns = new BoolList();
    private long compactedRowIndex = -1;

    @Override
    public void clear() {
        super.clear();
        compactedRowIndex = -1;
        filteredColumns.clear();
    }

    @Override
    public ArrayView getArray(int columnIndex, int columnType) {
        final BorrowedArray array = borrowedArray(columnIndex);
        final long auxPageAddress = auxPageAddresses.get(columnOffset + columnIndex);
        if (auxPageAddress != 0) {
            final long auxPageLim = auxPageAddress + auxPageSizes.get(columnOffset + columnIndex);
            final long dataPageAddress = pageAddresses.get(columnOffset + columnIndex);
            final long dataPageLim = dataPageAddress + pageSizes.get(columnOffset + columnIndex);
            array.of(
                    columnType,
                    auxPageAddress,
                    auxPageLim,
                    dataPageAddress,
                    dataPageLim,
                    getRowIndex(columnIndex)
            );
        } else {
            array.ofNull();
        }
        return array;
    }

    @Override
    public int getArrayDimLen(int columnIndex, int columnType, int dim) {
        assert dim >= 1 && dim <= ColumnType.decodeArrayDimensionality(columnType);
        return getArrayDimLen0(columnIndex, columnType, dim, getRowIndex(columnIndex));
    }

    @Override
    public double getArrayDouble1d2d(int columnIndex, int columnType, int idx0, int idx1) {
        return getArrayDouble1d2d0(columnIndex, columnType, idx0, idx1, getRowIndex(columnIndex));
    }

    @Override
    public long getBatchPageAddress(int columnIndex, long rowIndex, long compactedRowIndex, long valueSize) {
        if (needsLazyConversion(columnIndex)) {
            return 0;
        }
        final long pageAddress = pageAddresses.get(columnOffset + columnIndex);
        if (pageAddress == 0) {
            return 0;
        }
        final long startIndex = filteredColumns.get(columnIndex) ? rowIndex : compactedRowIndex;
        return pageAddress + startIndex * valueSize;
    }

    @Override
    public BinarySequence getBin(int columnIndex) {
        final long dataPageAddress = pageAddresses.get(columnOffset + columnIndex);
        if (dataPageAddress != 0) {
            final long auxPageAddress = auxPageAddresses.get(columnOffset + columnIndex);
            final long auxPageLim = auxPageSizes.get(columnOffset + columnIndex);
            final long auxOffset = getRowIndex(columnIndex) << 3;
            if (auxPageLim < auxOffset + 8) {
                throw CairoException.critical(0)
                        .put("binary is outside of file boundary [auxOffset=")
                        .put(auxOffset)
                        .put(", auxPageLim=")
                        .put(auxPageLim)
                        .put(']');
            }
            final long dataPageLim = pageSizes.get(columnOffset + columnIndex);
            final long dataOffset = Unsafe.getLong(auxPageAddress + auxOffset);
            return getBin(dataPageAddress, dataOffset, dataPageLim, bsView(columnIndex));
        }
        return NullMemoryCMR.INSTANCE.getBin(0);
    }

    // Note: This method is only called by {`@link` PageFrameMemoryPool#preTouchColumns},
    // which only operates on native format partitions (not Parquet). As a result,
    // this code path is not reachable and cannot be test covered.
    @Override
    public long getBinLen(int columnIndex) {
        final long dataPageAddress = pageAddresses.get(columnOffset + columnIndex);
        if (dataPageAddress != 0) {
            final long auxPageAddress = auxPageAddresses.get(columnOffset + columnIndex);
            final long auxPageLim = auxPageSizes.get(columnOffset + columnIndex);
            final long auxOffset = getRowIndex(columnIndex) << 3;
            if (auxPageLim < auxOffset + 8) {
                throw CairoException.critical(0)
                        .put("binary is outside of file boundary [auxOffset=")
                        .put(auxOffset)
                        .put(", auxPageLim=")
                        .put(auxPageLim)
                        .put(']');
            }
            final long dataPageLim = pageSizes.get(columnOffset + columnIndex);
            final long dataOffset = Unsafe.getLong(auxPageAddress + auxOffset);
            if (dataPageLim < dataOffset + 8) {
                throw CairoException.critical(0)
                        .put("binary is outside of file boundary [dataOffset=")
                        .put(dataOffset)
                        .put(", dataPageLim=")
                        .put(dataPageLim)
                        .put(']');
            }
            return Unsafe.getLong(dataPageAddress + dataOffset);
        }
        return NullMemoryCMR.INSTANCE.getBinLen(0);
    }

    @Override
    public boolean getBool(int columnIndex) {
        if (needsLazyConversion(columnIndex)) {
            return super.getBool(columnIndex);
        }
        final long address = pageAddresses.get(columnOffset + columnIndex);
        if (address != 0) {
            return Unsafe.getByte(address + getRowIndex(columnIndex)) == 1;
        }
        return NullMemoryCMR.INSTANCE.getBool(0);
    }

    @Override
    public byte getByte(int columnIndex) {
        if (needsLazyConversion(columnIndex)) {
            return super.getByte(columnIndex);
        }
        final long address = pageAddresses.get(columnOffset + columnIndex);
        if (address != 0) {
            return Unsafe.getByte(address + getRowIndex(columnIndex));
        }
        return NullMemoryCMR.INSTANCE.getByte(0);
    }

    @Override
    public char getChar(int columnIndex) {
        if (needsLazyConversion(columnIndex)) {
            return super.getChar(columnIndex);
        }
        final long address = pageAddresses.get(columnOffset + columnIndex);
        if (address != 0) {
            return Unsafe.getChar(address + (getRowIndex(columnIndex) << 1));
        }
        return NullMemoryCMR.INSTANCE.getChar(0);
    }

    @Override
    public void getDecimal128(int columnIndex, Decimal128 sink) {
        if (needsLazyConversion(columnIndex)) {
            super.getDecimal128(columnIndex, sink);
            return;
        }
        long address = pageAddresses.get(columnOffset + columnIndex);
        if (address != 0) {
            address += (getRowIndex(columnIndex) << 4);
            sink.ofRaw(
                    Unsafe.getLong(address),
                    Unsafe.getLong(address + 8L)
            );
        } else {
            sink.ofRawNull();
        }
    }

    @Override
    public short getDecimal16(int columnIndex) {
        if (needsLazyConversion(columnIndex)) {
            return super.getDecimal16(columnIndex);
        }
        long address = pageAddresses.get(columnOffset + columnIndex);
        if (address != 0) {
            return Unsafe.getShort(address + (getRowIndex(columnIndex) << 1));
        }
        return NullMemoryCMR.INSTANCE.getDecimal16(0);
    }

    @Override
    public void getDecimal256(int columnIndex, Decimal256 sink) {
        if (needsLazyConversion(columnIndex)) {
            super.getDecimal256(columnIndex, sink);
            return;
        }
        long address = pageAddresses.get(columnOffset + columnIndex);
        if (address != 0) {
            sink.ofRawAddress(address + (getRowIndex(columnIndex) << 5));
        } else {
            sink.ofRawNull();
        }
    }

    @Override
    public int getDecimal32(int columnIndex) {
        if (needsLazyConversion(columnIndex)) {
            return super.getDecimal32(columnIndex);
        }
        long address = pageAddresses.get(columnOffset + columnIndex);
        if (address != 0) {
            return Unsafe.getInt(address + (getRowIndex(columnIndex) << 2));
        }
        return NullMemoryCMR.INSTANCE.getDecimal32(0);
    }

    @Override
    public long getDecimal64(int columnIndex) {
        if (needsLazyConversion(columnIndex)) {
            return super.getDecimal64(columnIndex);
        }
        long address = pageAddresses.get(columnOffset + columnIndex);
        if (address != 0) {
            return Unsafe.getLong(address + (getRowIndex(columnIndex) << 3));
        }
        return NullMemoryCMR.INSTANCE.getDecimal64(0);
    }

    @Override
    public byte getDecimal8(int columnIndex) {
        if (needsLazyConversion(columnIndex)) {
            return super.getDecimal8(columnIndex);
        }
        long address = pageAddresses.get(columnOffset + columnIndex);
        if (address != 0) {
            return Unsafe.getByte(address + getRowIndex(columnIndex));
        }
        return NullMemoryCMR.INSTANCE.getDecimal8(0);
    }

    @Override
    public double getDouble(int columnIndex) {
        if (needsLazyConversion(columnIndex)) {
            return super.getDouble(columnIndex);
        }
        final long address = pageAddresses.get(columnOffset + columnIndex);
        if (address != 0) {
            return Unsafe.getDouble(address + (getRowIndex(columnIndex) << 3));
        }
        return NullMemoryCMR.INSTANCE.getDouble(0);
    }

    @Override
    public float getFloat(int columnIndex) {
        if (needsLazyConversion(columnIndex)) {
            return super.getFloat(columnIndex);
        }
        final long address = pageAddresses.get(columnOffset + columnIndex);
        if (address != 0) {
            return Unsafe.getFloat(address + (getRowIndex(columnIndex) << 2));
        }
        return NullMemoryCMR.INSTANCE.getFloat(0);
    }

    @Override
    public byte getGeoByte(int columnIndex) {
        final long address = pageAddresses.get(columnOffset + columnIndex);
        if (address != 0) {
            return Unsafe.getByte(address + getRowIndex(columnIndex));
        }
        return GeoHashes.BYTE_NULL;
    }

    @Override
    public int getGeoInt(int columnIndex) {
        final long address = pageAddresses.get(columnOffset + columnIndex);
        if (address != 0) {
            return Unsafe.getInt(address + (getRowIndex(columnIndex) << 2));
        }
        return GeoHashes.INT_NULL;
    }

    @Override
    public long getGeoLong(int columnIndex) {
        final long address = pageAddresses.get(columnOffset + columnIndex);
        if (address != 0) {
            return Unsafe.getLong(address + (getRowIndex(columnIndex) << 3));
        }
        return GeoHashes.NULL;
    }

    @Override
    public short getGeoShort(int columnIndex) {
        final long address = pageAddresses.get(columnOffset + columnIndex);
        if (address != 0) {
            return Unsafe.getShort(address + (getRowIndex(columnIndex) << 1));
        }
        return GeoHashes.SHORT_NULL;
    }

    @Override
    public int getIPv4(int columnIndex) {
        if (needsLazyConversion(columnIndex)) {
            return super.getIPv4(columnIndex);
        }
        final long address = pageAddresses.get(columnOffset + columnIndex);
        if (address != 0) {
            return Unsafe.getInt(address + (getRowIndex(columnIndex) << 2));
        }
        return NullMemoryCMR.INSTANCE.getIPv4(0);
    }

    @Override
    public int getInt(int columnIndex) {
        if (needsLazyConversion(columnIndex)) {
            return super.getInt(columnIndex);
        }
        final long address = pageAddresses.get(columnOffset + columnIndex);
        if (address != 0) {
            return Unsafe.getInt(address + (getRowIndex(columnIndex) << 2));
        }
        return NullMemoryCMR.INSTANCE.getInt(0);
    }

    @Override
    public long getLong(int columnIndex) {
        if (needsLazyConversion(columnIndex)) {
            return super.getLong(columnIndex);
        }
        final long address = pageAddresses.get(columnOffset + columnIndex);
        if (address != 0) {
            return Unsafe.getLong(address + (getRowIndex(columnIndex) << 3));
        }
        return NullMemoryCMR.INSTANCE.getLong(0);
    }

    @Override
    public long getLong128Hi(int columnIndex) {
        if (needsLazyConversion(columnIndex)) {
            return super.getLong128Hi(columnIndex);
        }
        long address = pageAddresses.get(columnOffset + columnIndex);
        if (address != 0) {
            return Unsafe.getLong(address + (getRowIndex(columnIndex) << 4) + Long.BYTES);
        }
        return NullMemoryCMR.INSTANCE.getLong128Hi();
    }

    @Override
    public long getLong128Lo(int columnIndex) {
        if (needsLazyConversion(columnIndex)) {
            return super.getLong128Lo(columnIndex);
        }
        long address = pageAddresses.get(columnOffset + columnIndex);
        if (address != 0) {
            return Unsafe.getLong(address + (getRowIndex(columnIndex) << 4));
        }
        return NullMemoryCMR.INSTANCE.getLong128Lo();
    }

    @Override
    public void getLong256(int columnIndex, CharSink<?> sink) {
        final long address = pageAddresses.get(columnOffset + columnIndex);
        if (address != 0) {
            getLong256(address + getRowIndex(columnIndex) * Long256.BYTES, sink);
            return;
        }
        NullMemoryCMR.INSTANCE.getLong256(0, sink);
    }

    /**
     * @throws UnsupportedOperationException always. A filtered record has no single page address per column with
     *                                       consistent indexing: filter columns hold full unfiltered data addressed
     *                                       by the absolute row index, while non-filter columns hold compacted data
     *                                       addressed by the compacted index. Read column data via the record's
     *                                       typed getters or {@link #getBatchPageAddress(int, long, long, long)}
     *                                       instead.
     */
    @Override
    public long getPageAddress(int columnIndex) {
        throw new UnsupportedOperationException("PageFrameFilteredMemoryRecord cannot expose a single page address");
    }

    @Override
    public short getShort(int columnIndex) {
        if (needsLazyConversion(columnIndex)) {
            return super.getShort(columnIndex);
        }
        final long address = pageAddresses.get(columnOffset + columnIndex);
        if (address != 0) {
            return Unsafe.getShort(address + (getRowIndex(columnIndex) << 1));
        }
        return NullMemoryCMR.INSTANCE.getShort(0);
    }

    @Override
    public CharSequence getStrA(int columnIndex) {
        if (needsLazyConversion(columnIndex)) {
            final long saved = rowIndex;
            try {
                rowIndex = getRowIndex(columnIndex);
                return super.getStrA(columnIndex);
            } finally {
                rowIndex = saved;
            }
        }
        return super.getStrA(columnIndex);
    }

    @Override
    public CharSequence getStrB(int columnIndex) {
        if (needsLazyConversion(columnIndex)) {
            final long saved = rowIndex;
            try {
                rowIndex = getRowIndex(columnIndex);
                return super.getStrB(columnIndex);
            } finally {
                rowIndex = saved;
            }
        }
        return super.getStrB(columnIndex);
    }

    @Override
    public int getStrLen(int columnIndex) {
        if (needsLazyConversion(columnIndex)) {
            final long saved = rowIndex;
            try {
                rowIndex = getRowIndex(columnIndex);
                return super.getStrLen(columnIndex);
            } finally {
                rowIndex = saved;
            }
        }
        final long dataPageAddress = pageAddresses.get(columnOffset + columnIndex);
        if (dataPageAddress != 0) {
            final long auxPageAddress = auxPageAddresses.get(columnOffset + columnIndex);
            final long auxPageLim = auxPageSizes.get(columnOffset + columnIndex);
            final long auxOffset = getRowIndex(columnIndex) << 3;
            if (auxPageLim < auxOffset + 8) {
                throw CairoException.critical(0)
                        .put("string is outside of file boundary [auxOffset=")
                        .put(auxOffset)
                        .put(", auxPageLim=")
                        .put(auxPageLim)
                        .put(']');
            }
            final long dataPageLim = pageSizes.get(columnOffset + columnIndex);
            final long dataOffset = Unsafe.getLong(auxPageAddress + auxOffset);
            if (dataPageLim < dataOffset + 4) {
                throw CairoException.critical(0)
                        .put("string is outside of file boundary [dataOffset=")
                        .put(dataOffset)
                        .put(", dataPageLim=")
                        .put(dataPageLim)
                        .put(']');
            }
            return Unsafe.getInt(dataPageAddress + dataOffset);
        }
        return NullMemoryCMR.INSTANCE.getStrLen(0);
    }

    // Note: Currently not used because PageFrameFilteredMemoryRecord
    // is only used by aggregate functions, which access symbols via getInt() + SymbolTable.
    @Override
    public CharSequence getSymA(int columnIndex) {
        final long address = pageAddresses.get(columnOffset + columnIndex);
        if (address != 0) {
            int key = Unsafe.getInt(address + (getRowIndex(columnIndex) << 2));
            return getSymbolTable(columnIndex).valueOf(key);
        }
        return null;
    }

    // Note: Currently not used because PageFrameFilteredMemoryRecord
    // is only used by aggregate functions, which access symbols via getInt() + SymbolTable.
    @Override
    public CharSequence getSymB(int columnIndex) {
        final long address = pageAddresses.get(columnOffset + columnIndex);
        if (address != 0) {
            int key = Unsafe.getInt(address + (getRowIndex(columnIndex) << 2));
            return getSymbolTable(columnIndex).valueBOf(key);
        }
        return null;
    }

    @Override
    public Utf8Sequence getVarcharA(int columnIndex) {
        if (needsLazyConversion(columnIndex)) {
            final long saved = rowIndex;
            try {
                rowIndex = getRowIndex(columnIndex);
                return super.getVarcharA(columnIndex);
            } finally {
                rowIndex = saved;
            }
        }
        return super.getVarcharA(columnIndex);
    }

    @Override
    public Utf8Sequence getVarcharB(int columnIndex) {
        if (needsLazyConversion(columnIndex)) {
            final long saved = rowIndex;
            try {
                rowIndex = getRowIndex(columnIndex);
                return super.getVarcharB(columnIndex);
            } finally {
                rowIndex = saved;
            }
        }
        return super.getVarcharB(columnIndex);
    }

    @Override
    public int getVarcharSize(int columnIndex) {
        if (needsLazyConversion(columnIndex)) {
            final long saved = rowIndex;
            try {
                rowIndex = getRowIndex(columnIndex);
                return super.getVarcharSize(columnIndex);
            } finally {
                rowIndex = saved;
            }
        }
        final long auxPageAddress = auxPageAddresses.get(columnOffset + columnIndex);
        if (auxPageAddress != 0) {
            if (frameFormat == PartitionFormat.PARQUET) {
                return VarcharTypeDriver.getSliceValueSize(auxPageAddress, getRowIndex(columnIndex));
            }
            return VarcharTypeDriver.getValueSize(auxPageAddress, getRowIndex(columnIndex));
        }
        return TableUtils.NULL_LEN;
    }

    /**
     * Binds this record to a new page frame. Both the absolute and compacted indices are reset
     * to -1: callers MUST invoke {@link #setFilteredRowIndex(long, long)} before any column
     * read. Reading a column before the first positioning call produces a negative page offset
     * and crashes loudly rather than silently returning data from a stale row.
     */
    public PageFrameFilteredMemoryRecord of(PageFrameMemory memory, PageFrameMemoryRecord other, IntHashSet filterIndexes) {
        super.init(memory);
        this.symbolTableSource = other.symbolTableSource;
        this.letter = other.letter;
        this.stableStrings = other.stableStrings;
        this.rowIndex = -1;
        this.compactedRowIndex = -1;
        filteredColumns.clear();
        for (int i = 0, n = memory.getColumnCount(); i < n; i++) {
            filteredColumns.add(filterIndexes.contains(i));
        }
        return this;
    }

    @Override
    public void setFilteredRowIndex(long rowIndex, long compactedRowIndex) {
        this.rowIndex = rowIndex;
        this.compactedRowIndex = compactedRowIndex;
    }

    /**
     * @throws UnsupportedOperationException always. A filtered record cannot be positioned by the absolute index
     *                                       alone because non-filter columns address rows by the compacted index.
     *                                       Use {@link #setFilteredRowIndex(long, long)} instead.
     */
    @Override
    public void setRowIndex(long rowIndex) {
        throw new UnsupportedOperationException("PageFrameFilteredMemoryRecord requires setFilteredRowIndex(rowIndex, compactedRowIndex)");
    }

    /**
     * Returns true when this column needs lazy parquet type conversion on read --
     * Var-to-Fixed, Fixed-to-Var, or Symbol-to-non-Symbol (excluding Symbol-to-Var).
     * The fast direct-read path bypasses the converter and would return raw bytes,
     * so callers must instead delegate to the parent class which routes through the
     * overridden {@link #getStr0} / {@link #getVarchar} and respects {@link #getRowIndex}.
     */
    private boolean needsLazyConversion(int columnIndex) {
        return hasTypeCasts && sourceColumnTypes.getQuick(columnIndex) != -1;
    }

    private long getRowIndex(int columnIndex) {
        if (filteredColumns.get(columnIndex)) {
            return rowIndex;
        }
        return compactedRowIndex;
    }

    @Override
    protected void getLong256(int columnIndex, Long256Acceptor sink) {
        final long columnAddress = pageAddresses.get(columnOffset + columnIndex);
        if (columnAddress != 0) {
            sink.fromAddress(columnAddress + (getRowIndex(columnIndex) << 5));
            return;
        }
        NullMemoryCMR.INSTANCE.getLong256(0, sink);
    }

    @Override
    protected CharSequence getStr0(int columnIndex, DirectString csView) {
        final long dataPageAddress = pageAddresses.get(columnOffset + columnIndex);
        if (dataPageAddress != 0) {
            final long auxPageAddress = auxPageAddresses.get(columnOffset + columnIndex);
            final long auxPageLim = auxPageSizes.get(columnOffset + columnIndex);
            final long auxOffset = getRowIndex(columnIndex) << 3;
            if (auxPageLim < auxOffset + 8) {
                throw CairoException.critical(0)
                        .put("string is outside of file boundary [auxOffset=")
                        .put(auxOffset)
                        .put(", auxPageLim=")
                        .put(auxPageLim)
                        .put(']');
            }
            final long dataPageLim = pageSizes.get(columnOffset + columnIndex);
            final long dataOffset = Unsafe.getLong(auxPageAddress + auxOffset);
            return getStr(dataPageAddress, dataOffset, dataPageLim, csView);
        }
        return NullMemoryCMR.INSTANCE.getStrB(0);
    }

    @Override
    @Nullable
    protected Utf8Sequence getVarchar(int columnIndex, Utf8SplitString utf8View) {
        final long auxPageAddress = auxPageAddresses.get(columnOffset + columnIndex);
        if (auxPageAddress != 0) {
            if (frameFormat == PartitionFormat.PARQUET) {
                return VarcharTypeDriver.getSliceValue(auxPageAddress, getRowIndex(columnIndex), utf8View);
            }
            final long auxPageLim = auxPageAddress + auxPageSizes.get(columnOffset + columnIndex);
            final long dataPageAddress = pageAddresses.get(columnOffset + columnIndex);
            final long dataPageLim = dataPageAddress + pageSizes.get(columnOffset + columnIndex);
            return VarcharTypeDriver.getSplitValue(
                    auxPageAddress,
                    auxPageLim,
                    dataPageAddress,
                    dataPageLim,
                    getRowIndex(columnIndex),
                    utf8View
            );
        }
        return null;
    }
}
