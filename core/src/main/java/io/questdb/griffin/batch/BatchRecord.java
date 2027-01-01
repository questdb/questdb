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
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf16Sink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8SplitString;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.Nullable;

import java.util.Arrays;

/**
 * The rows of a batch as records. The record of a result keeps where the values of the batch's columns lie, and finds the
 * physical row of a row once for the columns whose rows lie in the same order, so its reads of fixed-width values look up
 * no column: the batch must not change until the record is bound again, see {@link #of(BatchView)}. Any other record reads
 * the columns as they are.
 */
public final class BatchRecord implements Record, QuietCloseable {
    private static final int MAX_RETAINED_SINK_CAPACITY = 64 * 1024;
    private final ObjList<BorrowedArray> arrays = new ObjList<>(0);
    private final ObjList<DirectByteSequenceView> binaries = new ObjList<>(0);
    private final ObjList<Interval> intervals = new ObjList<>(0);
    private final ObjList<Long256Impl> longs256A = new ObjList<>(0);
    private final ObjList<Long256Impl> longs256B = new ObjList<>(0);
    private final ObjList<BatchRecord> records = new ObjList<>(0);
    private BatchCopier recordCopier;
    private final ObjList<DirectString> stringsA = new ObjList<>(0);
    private final ObjList<DirectString> stringsB = new ObjList<>(0);
    private final DirectString strLenDirect = new DirectString();
    private final ObjList<StringSink> strSinksA = new ObjList<>(0);
    private final ObjList<StringSink> strSinksB = new ObjList<>(0);
    private final Utf16LengthSink utf16LengthSink = new Utf16LengthSink();
    private final ObjList<Utf8SplitString> varcharsA = new ObjList<>(0);
    private final ObjList<Utf8SplitString> varcharsB = new ObjList<>(0);
    private final Utf8SplitString varcharLenView = new Utf8SplitString();
    private final ObjList<Utf8StringSink> utf8SinksA = new ObjList<>(0);
    private final ObjList<Utf8StringSink> utf8SinksB = new ObjList<>(0);
    private BatchView batch;
    // the addresses of the values of the columns of a result, 0 for a column each read looks at: one whose rows lie in
    // another order than those of the others, a constant, one without values, and one whose cells hold errors, which a read
    // raises. Null for a record of other rows.
    private long @Nullable [] addresses;
    // a column of the result holds keys of a static symbol table, see #getInt
    private boolean hasStaticKeys;
    // the order of the rows of the columns with an address, which the first of them gives: its mapping, or without one the
    // physical row of row 0 and the stride, which is 0 while no column has an address
    private int identityStart;
    private int identityStep;
    private long indexAddress;
    // the row in that order
    private long physicalRow;
    private int row;

    public BatchRecord() {
        this(false);
    }

    BatchRecord(boolean isResultRow) {
        addresses = isResultRow ? new long[0] : null;
    }

    @Override
    public void close() {
        Misc.freeObjListAndClear(arrays);
        Misc.freeObjListAndClear(records);
        strSinksA.clear();
        strSinksB.clear();
        utf8SinksA.clear();
        utf8SinksB.clear();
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
        final ColumnView column = batch.getColumn(col);
        if (column.getLayout() == ColumnView.LAYOUT_COMPACT) {
            final long address = column.fixedAddress(row, 3);
            if (address != 0) {
                final long value = Unsafe.getLong(address);
                if (value == Numbers.LONG_NULL) {
                    sink.ofRawNull();
                } else {
                    sink.ofRaw(value);
                }
            } else {
                sink.ofRawNull();
            }
            return;
        }
        final long address = column.fixedAddress(row, 4);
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
        final ColumnView column = batch.getColumn(col);
        if (column.getLayout() == ColumnView.LAYOUT_COMPACT) {
            final long address = column.fixedAddress(row, 3);
            if (address != 0) {
                final long value = Unsafe.getLong(address);
                if (value == Numbers.LONG_NULL) {
                    sink.ofRawNull();
                } else {
                    sink.ofRaw(value);
                }
            } else {
                sink.ofRawNull();
            }
            return;
        }
        final long address = column.fixedAddress(row, 5);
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
        return hasStaticKeys && batch.getColumn(col).getSymbolTable() instanceof StaticSymbolTable symbols && value >= symbols.getSymbolCount()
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
        return isSymbol(col) ? getSymA(col) : readStr(col, stringsA, varcharsA, strSinksA);
    }

    @Override
    public CharSequence getStrB(int col) {
        return isSymbol(col) ? getSymB(col) : readStr(col, stringsB, varcharsB, strSinksB);
    }

    @Override
    public int getStrLen(int col) {
        if (isSymbol(col)) {
            final int key = readInt(col);
            return key != SymbolTable.VALUE_IS_NULL
                    ? TableUtils.lengthOf(batch.getColumn(col).getSymbolTable().valueOfOnce(key))
                    : TableUtils.NULL_LEN;
        }
        final ColumnView column = batch.getColumn(col);
        final int layout = column.getLayout();
        if (layout == ColumnView.LAYOUT_ABSENT) {
            return TableUtils.NULL_LEN;
        }
        if (layout == ColumnView.LAYOUT_VARCHAR || layout == ColumnView.LAYOUT_VARCHAR_SLICE || layout == ColumnView.LAYOUT_DICT) {
            final Utf8Sequence value = column.varchar(row, varcharLenView);
            if (value == null) {
                return TableUtils.NULL_LEN;
            }
            if (value.isAscii()) {
                return value.size();
            }
            utf16LengthSink.reset();
            return Utf8s.utf8ToUtf16(value, utf16LengthSink) ? utf16LengthSink.length : TableUtils.NULL_LEN;
        }
        final long address = varAddress(col, ColumnView.LAYOUT_STRING);
        return address == 0 ? TableUtils.NULL_LEN : Unsafe.getInt(address);
    }

    // a SYMBOL column lowered as text holds the text for its consumer, a table writer, which reads it with getSymA
    @Override
    public CharSequence getSymA(int col) {
        if (batch.getColumn(col).getLayout() == ColumnView.LAYOUT_STRING) {
            return readStrColumn(col, stringsA);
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
        return readVarchar(col, varcharsA, stringsA, utf8SinksA);
    }

    @Override
    public Utf8Sequence getVarcharB(int col) {
        return readVarchar(col, varcharsB, stringsB, utf8SinksB);
    }

    @Override
    public int getVarcharSize(int col) {
        final ColumnView column = batch.getColumn(col);
        return switch (column.getLayout()) {
            case ColumnView.LAYOUT_VARCHAR ->
                    VarcharTypeDriver.getValueSize(column.getAuxAddress(), column.physicalRow(row));
            case ColumnView.LAYOUT_VARCHAR_SLICE ->
                    VarcharTypeDriver.getSliceValueSize(column.getAuxAddress(), column.physicalRow(row));
            case ColumnView.LAYOUT_DICT -> {
                final int code = Unsafe.getInt(column.getDataAddress() + (column.physicalRow(row) << 2));
                yield code < 0 ? TableUtils.NULL_LEN : VarcharTypeDriver.getSliceValueSize(column.getAuxAddress(), code);
            }
            case ColumnView.LAYOUT_STRING -> utf8ByteSize(readStrDirect(col));
            case ColumnView.LAYOUT_FIXED -> {
                if (column.getSymbolTable() != null) {
                    final int key = readInt(col);
                    yield key != SymbolTable.VALUE_IS_NULL ? utf8ByteSize(column.getSymbolTable().valueOfOnce(key)) : TableUtils.NULL_LEN;
                }
                yield TableUtils.NULL_LEN;
            }
            case ColumnView.LAYOUT_UNREAD -> throw ColumnView.unreadColumnError();
            default -> TableUtils.NULL_LEN;
        };
    }

    Record at(int row) {
        if (batch.deferredProjection != null) {
            return batch.deferredRecordAt(row);
        }
        setRow(row);
        return this;
    }

    /**
     * Binds the record to {@code batch}, whose columns a row of a result reads as they are now.
     */
    public void of(BatchView batch) {
        this.batch = batch;
        this.row = 0;
        if (addresses != null) {
            findAddresses();
        }
        if (batch == null) {
            trimStrSinks(strSinksA);
            trimStrSinks(strSinksB);
            trimUtf8Sinks(utf8SinksA);
            trimUtf8Sinks(utf8SinksB);
            for (int i = 0, n = records.size(); i < n; i++) {
                final BatchRecord nested = records.getQuick(i);
                if (nested != null) {
                    nested.of(null);
                }
            }
        }
    }

    public void setRow(int row) {
        this.row = row;
        if (identityStep != 0) {
            physicalRow = indexAddress == 0 ? identityStart + (long) identityStep * row : Unsafe.getInt(indexAddress + ((long) row << 2));
        }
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
        final int colLayout = column.getLayout();
        if (colLayout == ColumnView.LAYOUT_ABSENT) {
            return 0;
        }
        if (colLayout == ColumnView.LAYOUT_UNREAD) {
            throw ColumnView.unreadColumnError();
        }
        if (colLayout != layout) {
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
        if (column.getLayout() == ColumnView.LAYOUT_COMPACT) {
            return (column.physicalRow(row) + 1) << 3 <= column.getDataSize();
        }
        return column.getLayout() == ColumnView.LAYOUT_FIXED && (column.physicalRow(row) + 1) << shift <= column.getDataSize();
    }

    private long fixedAddress(int col, int shift) {
        if (addresses == null) {
            return batch.getColumn(col).fixedAddress(row, shift);
        }
        final long address = addresses[col];
        return address != 0 ? address + (physicalRow << shift) : batch.getColumn(col).fixedAddress(row, shift);
    }

    private void findAddresses() {
        assert addresses != null;
        hasStaticKeys = false;
        identityStep = 0;
        // a deferred projection computes the values of its rows, see #at; an encoded batch holds wire bytes, not raw columns
        final int count = batch != null && batch.deferredProjection == null && batch.getEncodedBlock() == null ? batch.getColumnCount() : 0;
        if (addresses.length < count) {
            addresses = new long[count];
        }
        for (int i = 0; i < count; i++) {
            final ColumnView column = batch.getColumn(i);
            hasStaticKeys |= column.getSymbolTable() instanceof StaticSymbolTable;
            addresses[i] = 0;
            if (column.getDataAddress() == 0 || column.isConstant() || column.hasRowErrors()) {
                continue;
            }
            if (identityStep == 0) {
                identityStart = column.getIdentityStart();
                identityStep = column.getIdentityStep();
                indexAddress = column.getIndexAddress();
            }
            if (indexAddress == column.getIndexAddress() && identityStart == column.getIdentityStart() && identityStep == column.getIdentityStep()) {
                addresses[i] = column.getDataAddress();
            }
        }
        Arrays.fill(addresses, count, addresses.length, 0);
        if (count > 0 && batch.getRowCount() > 0) {
            setRow(0);
        }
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

    private static StringSink strSink(ObjList<StringSink> cache, int col) {
        StringSink sink = cache.getQuiet(col);
        if (sink == null) {
            cache.extendAndSet(col, sink = new StringSink());
        }
        return sink;
    }

    private static Utf8Sequence encodeUtf8(int col, CharSequence value, ObjList<Utf8StringSink> sinks) {
        if (value == null) {
            return null;
        }
        Utf8StringSink sink = sinks.getQuiet(col);
        if (sink == null) {
            sinks.extendAndSet(col, sink = new Utf8StringSink());
        } else {
            sink.clear();
        }
        sink.put(value);
        return sink;
    }

    private static void trimStrSinks(ObjList<StringSink> sinks) {
        for (int i = 0, n = sinks.size(); i < n; i++) {
            final StringSink sink = sinks.getQuick(i);
            if (sink != null) {
                if (sink.capacity() > MAX_RETAINED_SINK_CAPACITY) {
                    sink.restoreInitialCapacity();
                } else {
                    sink.clear();
                }
            }
        }
    }

    private static void trimUtf8Sinks(ObjList<Utf8StringSink> sinks) {
        for (int i = 0, n = sinks.size(); i < n; i++) {
            final Utf8StringSink sink = sinks.getQuick(i);
            if (sink != null) {
                if (sink.getCapacity() > MAX_RETAINED_SINK_CAPACITY) {
                    sink.resetCapacity();
                } else {
                    sink.clear();
                }
            }
        }
    }

    private CharSequence readStr(int col, ObjList<DirectString> strCache, ObjList<Utf8SplitString> varcharCache, ObjList<StringSink> sinks) {
        final ColumnView column = batch.getColumn(col);
        final int layout = column.getLayout();
        if (layout == ColumnView.LAYOUT_ABSENT) {
            return null;
        }
        if (layout == ColumnView.LAYOUT_VARCHAR || layout == ColumnView.LAYOUT_VARCHAR_SLICE || layout == ColumnView.LAYOUT_DICT) {
            final Utf8Sequence value = readVarcharColumn(col, column, varcharCache);
            if (value == null) {
                return null;
            }
            return Utf8s.utf8ToUtf16OrView(value, strSink(sinks, col));
        }
        return readStrColumn(col, strCache);
    }

    private CharSequence readStrColumn(int col, ObjList<DirectString> cache) {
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

    private Utf8Sequence readVarchar(int col, ObjList<Utf8SplitString> varcharCache, ObjList<DirectString> strCache, ObjList<Utf8StringSink> sinks) {
        final ColumnView column = batch.getColumn(col);
        final int layout = column.getLayout();
        if (layout == ColumnView.LAYOUT_ABSENT) {
            return null;
        }
        if (layout == ColumnView.LAYOUT_UNREAD) {
            throw ColumnView.unreadColumnError();
        }
        if (layout == ColumnView.LAYOUT_STRING) {
            return encodeUtf8(col, readStrColumn(col, strCache), sinks);
        }
        if (layout == ColumnView.LAYOUT_FIXED && column.getSymbolTable() != null) {
            final CharSequence sym = sinks == utf8SinksA ? getSymA(col) : getSymB(col);
            return encodeUtf8(col, sym, sinks);
        }
        if (layout != ColumnView.LAYOUT_VARCHAR && layout != ColumnView.LAYOUT_VARCHAR_SLICE && layout != ColumnView.LAYOUT_DICT) {
            throw unreadable(col, "VARCHAR");
        }
        return readVarcharColumn(col, column, varcharCache);
    }

    private Utf8Sequence readVarcharColumn(int col, ColumnView column, ObjList<Utf8SplitString> cache) {
        Utf8SplitString view = cache.getQuiet(col);
        if (view == null) {
            cache.extendAndSet(col, view = new Utf8SplitString());
        }
        return column.varchar(row, view);
    }

    private @Nullable CharSequence readStrDirect(int col) {
        final long address = varAddress(col, ColumnView.LAYOUT_STRING);
        if (address == 0) {
            return null;
        }
        final int len = Unsafe.getInt(address);
        if (len == TableUtils.NULL_LEN) {
            return null;
        }
        return strLenDirect.of(address + Integer.BYTES, len);
    }

    private static int utf8ByteSize(@Nullable CharSequence cs) {
        if (cs == null) {
            return TableUtils.NULL_LEN;
        }
        final int len = cs.length();
        int bytes = 0;
        for (int i = 0; i < len; i++) {
            final char c = cs.charAt(i);
            if (c < 0x80) {
                bytes++;
            } else if (c < 0x800) {
                bytes += 2;
            } else if (Character.isHighSurrogate(c)) {
                if (i + 1 < len) {
                    bytes += Character.isLowSurrogate(cs.charAt(++i)) ? 4 : 1;
                } else {
                    bytes++;
                }
            } else if (Character.isSurrogate(c)) {
                bytes++;
            } else {
                bytes += 3;
            }
        }
        return bytes;
    }

    private CairoException unreadable(int col, String type) {
        return CairoException.nonCritical().put("column cannot be read as ").put(type).put(" [index=").put(col).put(']');
    }

    private static final class Utf16LengthSink implements Utf16Sink {
        private int length;

        @Override
        public Utf16Sink put(char c) {
            length++;
            return this;
        }

        @Override
        public Utf16Sink put(@Nullable Utf8Sequence us) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Utf16Sink putAscii(char c) {
            length++;
            return this;
        }

        @Override
        public Utf16Sink putAscii(@Nullable CharSequence cs) {
            if (cs != null) {
                length += cs.length();
            }
            return this;
        }

        @Override
        public Utf16Sink putNonAscii(long lo, long hi) {
            throw new UnsupportedOperationException();
        }

        @Override
        public int[] ryuScratch() {
            throw new UnsupportedOperationException();
        }

        private void reset() {
            length = 0;
        }
    }
}
