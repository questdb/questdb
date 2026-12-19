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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.BorrowedArray;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.vm.NullMemoryCMR;
import io.questdb.std.BinarySequence;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.DirectByteSequenceView;
import io.questdb.std.Interval;
import io.questdb.std.Long256;
import io.questdb.std.Long256Impl;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.DirectString;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8SplitString;

public final class BatchRecord implements Record, QuietCloseable {
    private final ObjList<BorrowedArray> arrays = new ObjList<>(0);
    private final ObjList<DirectByteSequenceView> binaries = new ObjList<>(0);
    private final ObjList<Interval> intervals = new ObjList<>(0);
    private final ObjList<Long256Impl> longs256A = new ObjList<>(0);
    private final ObjList<Long256Impl> longs256B = new ObjList<>(0);
    private final ObjList<BatchRecord> records = new ObjList<>(0);
    private BatchCopier recordCopier;
    private final ObjList<DirectString> stringsA = new ObjList<>(0);
    private final ObjList<DirectString> stringsB = new ObjList<>(0);
    private final ObjList<Utf8SplitString> varcharsA = new ObjList<>(0);
    private final ObjList<Utf8SplitString> varcharsB = new ObjList<>(0);
    private BatchView batch;
    private int row;
    private final boolean isResultRow;

    public BatchRecord() {
        this(false);
    }

    BatchRecord(boolean isResultRow) {
        this.isResultRow = isResultRow;
    }

    @Override
    public void close() {
        Misc.freeObjListAndClear(arrays);
        Misc.freeObjListAndClear(records);
    }

    @Override
    public ArrayView getArray(int col, int columnType) {
        BorrowedArray array = arrays.getQuiet(col);
        if (array == null) {
            arrays.extendAndSet(col, array = new BorrowedArray());
        }
        return batch.getColumn(col).arrayAt(row, columnType, array);
    }

    @Override
    public BinarySequence getBin(int col) {
        final long address = varAddress(col, ColumnView.LAYOUT_BINARY);
        if (address == 0) {
            return null;
        }
        final long len = Unsafe.getLong(address);
        if (len == TableUtils.NULL_LEN) {
            return null;
        }
        DirectByteSequenceView view = binaries.getQuiet(col);
        if (view == null) {
            binaries.extendAndSet(col, view = new DirectByteSequenceView());
        }
        return view.of(address + Long.BYTES, len);
    }

    @Override
    public long getBinLen(int col) {
        final long address = varAddress(col, ColumnView.LAYOUT_BINARY);
        return address == 0 ? TableUtils.NULL_LEN : Unsafe.getLong(address);
    }

    @Override
    public boolean getBool(int col) {
        final long address = fixedAddress(col, 0);
        return address != 0 ? Unsafe.getByte(address) == 1 : NullMemoryCMR.INSTANCE.getBool(0);
    }

    @Override
    public byte getByte(int col) {
        final long address = fixedAddress(col, 0);
        return address != 0 ? Unsafe.getByte(address) : NullMemoryCMR.INSTANCE.getByte(0);
    }

    @Override
    public char getChar(int col) {
        final long address = fixedAddress(col, 1);
        return address != 0 ? Unsafe.getChar(address) : NullMemoryCMR.INSTANCE.getChar(0);
    }

    @Override
    public long getDate(int col) {
        return getLong(col);
    }

    @Override
    public void getDecimal128(int col, Decimal128 sink) {
        final long address = fixedAddress(col, 4);
        if (address != 0) {
            sink.ofRaw(Unsafe.getLong(address), Unsafe.getLong(address + Long.BYTES));
        } else {
            sink.ofRawNull();
        }
    }

    @Override
    public short getDecimal16(int col) {
        final long address = fixedAddress(col, 1);
        return address != 0 ? Unsafe.getShort(address) : NullMemoryCMR.INSTANCE.getDecimal16(0);
    }

    @Override
    public void getDecimal256(int col, Decimal256 sink) {
        final long address = fixedAddress(col, 5);
        if (address != 0) {
            sink.ofRawAddress(address);
        } else {
            sink.ofRawNull();
        }
    }

    @Override
    public int getDecimal32(int col) {
        final long address = fixedAddress(col, 2);
        return address != 0 ? Unsafe.getInt(address) : NullMemoryCMR.INSTANCE.getDecimal32(0);
    }

    @Override
    public long getDecimal64(int col) {
        final long address = fixedAddress(col, 3);
        return address != 0 ? Unsafe.getLong(address) : NullMemoryCMR.INSTANCE.getDecimal64(0);
    }

    @Override
    public byte getDecimal8(int col) {
        final long address = fixedAddress(col, 0);
        return address != 0 ? Unsafe.getByte(address) : NullMemoryCMR.INSTANCE.getDecimal8(0);
    }

    @Override
    public double getDouble(int col) {
        final long address = fixedAddress(col, 3);
        return address != 0 ? Unsafe.getDouble(address) : NullMemoryCMR.INSTANCE.getDouble(0);
    }

    @Override
    public float getFloat(int col) {
        final long address = fixedAddress(col, 2);
        return address != 0 ? Unsafe.getFloat(address) : NullMemoryCMR.INSTANCE.getFloat(0);
    }

    @Override
    public byte getGeoByte(int col) {
        final long address = fixedAddress(col, 0);
        return address != 0 ? Unsafe.getByte(address) : GeoHashes.BYTE_NULL;
    }

    @Override
    public int getGeoInt(int col) {
        final long address = fixedAddress(col, 2);
        return address != 0 ? Unsafe.getInt(address) : GeoHashes.INT_NULL;
    }

    @Override
    public long getGeoLong(int col) {
        final long address = fixedAddress(col, 3);
        return address != 0 ? Unsafe.getLong(address) : GeoHashes.NULL;
    }

    @Override
    public short getGeoShort(int col) {
        final long address = fixedAddress(col, 1);
        return address != 0 ? Unsafe.getShort(address) : GeoHashes.SHORT_NULL;
    }

    @Override
    public Interval getInterval(int col) {
        final long address = fixedAddress(col, 4);
        if (address == 0) {
            return Interval.NULL;
        }
        Interval value = intervals.getQuiet(col);
        if (value == null) {
            intervals.extendAndSet(col, value = new Interval());
        }
        return value.of(Unsafe.getLong(address), Unsafe.getLong(address + Long.BYTES));
    }

    @Override
    public int getIPv4(int col) {
        final long address = fixedAddress(col, 2);
        return address != 0 ? Unsafe.getInt(address) : NullMemoryCMR.INSTANCE.getIPv4(0);
    }

    @Override
    public int getInt(int col) {
        final int value = readInt(col);
        // Reattaching a partition after TRUNCATE can leave keys outside the new dictionary.
        return isResultRow && batch.getColumn(col).getSymbolTable() instanceof StaticSymbolTable symbols && value >= symbols.getSymbolCount()
                ? SymbolTable.VALUE_IS_NULL : value;
    }

    @Override
    public long getLong(int col) {
        final long address = fixedAddress(col, 3);
        return address != 0 ? Unsafe.getLong(address) : NullMemoryCMR.INSTANCE.getLong(0);
    }

    @Override
    public long getLong128Hi(int col) {
        final long address = fixedAddress(col, 4);
        return address != 0 ? Unsafe.getLong(address + Long.BYTES) : NullMemoryCMR.INSTANCE.getLong128Hi();
    }

    @Override
    public long getLong128Lo(int col) {
        final long address = fixedAddress(col, 4);
        return address != 0 ? Unsafe.getLong(address) : NullMemoryCMR.INSTANCE.getLong128Lo();
    }

    @Override
    public void getLong256(int col, CharSink<?> sink) {
        final long address = fixedAddress(col, 5);
        if (address != 0) {
            Numbers.appendLong256FromUnsafe(address, sink);
        } else {
            NullMemoryCMR.INSTANCE.getLong256(0, sink);
        }
    }

    @Override
    public Long256 getLong256A(int col) {
        return readLong256(col, long256(longs256A, col));
    }

    @Override
    public Long256 getLong256B(int col) {
        return readLong256(col, long256(longs256B, col));
    }

    @Override
    public Record getRecord(int col) {
        final ColumnView column = batch.getColumn(col);
        final int index = column.recordIndex(row);
        if (index < 0) {
            return null;
        }
        BatchRecord nested = records.getQuiet(col);
        if (nested == null) {
            records.extendAndSet(col, nested = new BatchRecord());
        }
        nested.of(column.getRecordFields());
        nested.recordCopier = column.getRecordCopier();
        nested.row = index;
        return nested;
    }

    void copyTo(BatchView target) {
        recordCopier.append(batch, row, row + 1, target);
    }

    BatchCopier getRecordCopier() {
        return recordCopier;
    }

    int getColumnCount() {
        return batch.getColumnCount();
    }

    @Override
    public short getShort(int col) {
        final long address = fixedAddress(col, 1);
        return address != 0 ? Unsafe.getShort(address) : NullMemoryCMR.INSTANCE.getShort(0);
    }

    @Override
    public CharSequence getStrA(int col) {
        return isSymbol(col) ? getSymA(col) : readStr(col, stringsA);
    }

    @Override
    public CharSequence getStrB(int col) {
        return isSymbol(col) ? getSymB(col) : readStr(col, stringsB);
    }

    @Override
    public int getStrLen(int col) {
        if (isSymbol(col)) {
            return TableUtils.lengthOf(getSymA(col));
        }
        final long address = varAddress(col, ColumnView.LAYOUT_STRING);
        return address == 0 ? TableUtils.NULL_LEN : Unsafe.getInt(address);
    }

    /**
     * The dictionary of the keys of SYMBOL column {@code col} in the current batch.
     */
    SymbolTable getSymbolTable(int col) {
        return batch.getColumn(col).getSymbolTable();
    }

    // a SYMBOL column lowered as text holds the text for its consumer, a table writer, which reads it with getSymA
    @Override
    public CharSequence getSymA(int col) {
        if (batch.getColumn(col).getLayout() == ColumnView.LAYOUT_STRING) {
            return readStr(col, stringsA);
        }
        final int key = readInt(col);
        return key != SymbolTable.VALUE_IS_NULL ? batch.getColumn(col).getSymbolTable().valueOf(key) : null;
    }

    @Override
    public CharSequence getSymB(int col) {
        assert batch.getColumn(col).getLayout() != ColumnView.LAYOUT_STRING;
        final int key = readInt(col);
        return key != SymbolTable.VALUE_IS_NULL ? batch.getColumn(col).getSymbolTable().valueBOf(key) : null;
    }

    @Override
    public long getTimestamp(int col) {
        return getLong(col);
    }

    @Override
    public long getUpdateRowId() {
        return batch.getRowId(row);
    }

    @Override
    public Utf8Sequence getVarcharA(int col) {
        return readVarchar(col, varcharsA);
    }

    @Override
    public Utf8Sequence getVarcharB(int col) {
        return readVarchar(col, varcharsB);
    }

    @Override
    public int getVarcharSize(int col) {
        final ColumnView column = batch.getColumn(col);
        return switch (column.getLayout()) {
            case ColumnView.LAYOUT_VARCHAR -> VarcharTypeDriver.getValueSize(column.getAuxAddress(), column.physicalRow(row));
            case ColumnView.LAYOUT_VARCHAR_SLICE -> VarcharTypeDriver.getSliceValueSize(column.getAuxAddress(), column.physicalRow(row));
            default -> TableUtils.NULL_LEN;
        };
    }

    BatchView getBatch() {
        return batch;
    }

    int getLogicalRow() {
        return row;
    }

    Record at(int row) {
        if (batch.deferredProjection != null) {
            return batch.deferredRecordAt(row);
        }
        setRow(row);
        return this;
    }

    public void of(BatchView batch) {
        this.batch = batch;
        this.row = 0;
    }

    public void setRow(int row) {
        this.row = row;
    }

    private static Long256Impl long256(ObjList<Long256Impl> cache, int col) {
        Long256Impl value = cache.getQuiet(col);
        if (value == null) {
            cache.extendAndSet(col, value = new Long256Impl());
        }
        return value;
    }

    private long varAddress(int col, int layout) {
        final ColumnView column = batch.getColumn(col);
        if (column.getLayout() == ColumnView.LAYOUT_ABSENT) {
            return 0;
        }
        if (column.getLayout() != layout) {
            throw unreadable(col, layout == ColumnView.LAYOUT_STRING ? "STRING" : "BINARY");
        }
        return column.variableAddress(row);
    }

    /**
     * Whether column {@code col} holds a value of {@code 1 << shift} bytes at the current row within its data, see
     * {@link BatchTestHooks#isLongWide}.
     */
    boolean isFixedWidth(int col, int shift) {
        final ColumnView column = batch.getColumn(col);
        return column.getLayout() == ColumnView.LAYOUT_FIXED && (column.physicalRow(row) + 1) << shift <= column.getDataSize();
    }

    private long fixedAddress(int col, int shift) {
        final ColumnView column = batch.getColumn(col);
        return column.getLayout() == ColumnView.LAYOUT_ABSENT ? 0 : column.getDataAddress() + (column.physicalRow(row) << shift);
    }

    private int readInt(int col) {
        final long address = fixedAddress(col, 2);
        return address != 0 ? Unsafe.getInt(address) : NullMemoryCMR.INSTANCE.getInt(0);
    }

    private Long256 readLong256(int col, Long256Impl sink) {
        final long address = fixedAddress(col, 5);
        if (address != 0) {
            sink.fromAddress(address);
        } else {
            NullMemoryCMR.INSTANCE.getLong256(0, sink);
        }
        return sink;
    }

    private boolean isSymbol(int col) {
        final ColumnView column = batch.getColumn(col);
        return column.getLayout() == ColumnView.LAYOUT_FIXED && column.getSymbolTable() != null;
    }

    private CharSequence readStr(int col, ObjList<DirectString> cache) {
        final long address = varAddress(col, ColumnView.LAYOUT_STRING);
        if (address == 0) {
            return null;
        }
        final int len = Unsafe.getInt(address);
        if (len == TableUtils.NULL_LEN) {
            return null;
        }
        DirectString view = cache.getQuiet(col);
        if (view == null) {
            cache.extendAndSet(col, view = new DirectString());
        }
        return view.of(address + Integer.BYTES, len);
    }

    private Utf8Sequence readVarchar(int col, ObjList<Utf8SplitString> cache) {
        final ColumnView column = batch.getColumn(col);
        final int layout = column.getLayout();
        if (layout == ColumnView.LAYOUT_ABSENT) {
            return null;
        }
        if (layout != ColumnView.LAYOUT_VARCHAR && layout != ColumnView.LAYOUT_VARCHAR_SLICE) {
            throw unreadable(col, "VARCHAR");
        }
        Utf8SplitString view = cache.getQuiet(col);
        if (view == null) {
            cache.extendAndSet(col, view = new Utf8SplitString());
        }
        return column.varchar(row, view);
    }

    private CairoException unreadable(int col, String type) {
        return CairoException.nonCritical().put("column cannot be read as ").put(type).put(" [index=").put(col).put(']');
    }
}
