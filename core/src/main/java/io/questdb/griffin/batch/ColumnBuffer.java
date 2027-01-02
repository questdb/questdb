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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypeDriver;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.StringTypeDriver;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.arr.ArrayTypeDriver;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.idx.CoveredValues;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.vm.MemoryCARWImpl;
import io.questdb.griffin.batch.kernel.NativeCovering;
import io.questdb.griffin.engine.functions.cast.CastStrToSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.constants.Constants;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.constants.StringArrayConstant;
import io.questdb.std.BinarySequence;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimals;
import io.questdb.std.Interval;
import io.questdb.std.Long256;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8SplitString;
import org.jetbrains.annotations.Nullable;

public final class ColumnBuffer implements QuietCloseable {
    // past MIN_GROWN_SIZE, a buffer of a batch of a query with a memory limit grows to what it needs and a sixteenth
    // more, see BatchMemory
    private static final int GROWTH_SHIFT = 4;
    private static final long MIN_GROWN_SIZE = 4 * 1024;
    private static final long PAGE_SIZE = 64 * 1024;
    // the owner of a buffer that a pool hands to views that publish, null otherwise
    BufferPool.ColumnAllocation allocation;
    private final MemoryCARWImpl aux;
    private final MemoryCARWImpl data;
    private final Decimal128 decimal128;
    private final Decimal256 decimal256;
    private final boolean hasWeakArrayDims;
    // the buffer holds one batch at a time, which its writer sizes to the share of a batch, see BatchView#ofBatches
    private final boolean isBatchSized;
    private final int layout;
    private final int tag;
    private final int type;
    // the bytes of a value in data
    private final int valueSize;
    private @Nullable CellErrors errors;
    // true when this buffer holds copied raw 16-byte aux entries of an aux-only VARCHAR column without data
    private boolean isAuxOnly;
    // the dictionary of the keys an owned copy holds while they all come from it, which keptSymbolsPin retains
    private @Nullable SymbolTable keptSymbols;
    private @Nullable QuietCloseable keptSymbolsPin;
    // the NULL of the type, once a row takes it: a decimal type and an array type of many dimensions create one per call
    private @Nullable Function nullValue;
    private MemoryTracker memoryTracker;
    private CastStrToSymbolFunctionFactory.Func ownedSymbols;
    private BatchCopier recordCopier;
    private BatchView recordFields;
    private Utf8SplitString varcharSlice;

    /**
     * {@code rows}: the rows the buffer first allocates room for.
     */
    public ColumnBuffer(int type, @Nullable MemoryTracker tracker, long rows) {
        this(type, tracker, rows, false);
    }

    /**
     * {@code rows}: the rows the buffer first allocates room for. {@code isBatchSized}: the buffer holds one batch at a
     * time, which its writer sizes to the share of a batch of the query's memory limit, see {@link BatchMemory}.
     */
    public ColumnBuffer(int type, @Nullable MemoryTracker tracker, long rows, boolean isBatchSized) {
        this.type = type;
        this.isBatchSized = isBatchSized;
        this.memoryTracker = tracker;
        this.tag = ColumnType.tagOf(type);
        this.layout = ColumnView.layoutOf(type, false);
        final boolean isFixed = layout == ColumnView.LAYOUT_FIXED || layout == ColumnView.LAYOUT_ABSENT;
        this.valueSize = tag == ColumnType.RECORD ? Integer.BYTES : isFixed ? ColumnType.sizeOf(type) : Long.BYTES;
        // a column has the type of a value, whose width a signature type or an unresolved type lacks
        assert layout != ColumnView.LAYOUT_FIXED || valueSize > 0 : ColumnType.nameOf(type);
        this.data = new BatchMemory(rows * valueSize);
        this.data.setMemoryTracker(tracker);
        if (!isFixed) {
            this.aux = new BatchMemory(auxBytes(rows));
            this.aux.setMemoryTracker(tracker);
        } else {
            this.aux = null;
        }
        this.decimal128 = tag == ColumnType.DECIMAL128 ? new Decimal128() : null;
        this.decimal256 = ColumnType.isDecimal(type) ? new Decimal256() : null;
        this.hasWeakArrayDims = ColumnType.isArrayWithWeakDims(type);
    }

    /**
     * The failure of an array value of {@code actualType} where a value of {@code expectedType} goes, whose dimensions
     * differ.
     */
    static CairoException arrayDimensionalityMismatch(int expectedType, int actualType) {
        return CairoException.nonCritical().put("array dimensionality mismatch [expected=").put(ColumnType.nameOf(expectedType))
                .put(", actual=").put(ColumnType.nameOf(actualType)).put(']');
    }

    /**
     * Copies the value of {@code 1 << shift} bytes at {@code src} to {@code dst}.
     */
    public static void copyValue(long src, long dst, int shift) {
        switch (shift) {
            case 0 -> Unsafe.putByte(dst, Unsafe.getByte(src));
            case 1 -> Unsafe.putShort(dst, Unsafe.getShort(src));
            case 2 -> Unsafe.putInt(dst, Unsafe.getInt(src));
            case 3 -> Unsafe.putLong(dst, Unsafe.getLong(src));
            case 4 -> {
                Unsafe.putLong(dst, Unsafe.getLong(src));
                Unsafe.putLong(dst + Long.BYTES, Unsafe.getLong(src + Long.BYTES));
            }
            case 5 -> {
                Unsafe.putLong(dst, Unsafe.getLong(src));
                Unsafe.putLong(dst + Long.BYTES, Unsafe.getLong(src + Long.BYTES));
                Unsafe.putLong(dst + 2 * Long.BYTES, Unsafe.getLong(src + 2 * Long.BYTES));
                Unsafe.putLong(dst + 3 * Long.BYTES, Unsafe.getLong(src + 3 * Long.BYTES));
            }
            default -> throw new AssertionError(shift);
        }
    }

    /**
     * The offsets of the values of {@code rows} rows of a variable-size column.
     */
    private static long auxBytes(long rows) {
        return (rows + 1) * 2 * Long.BYTES;
    }

    public void append(Function function, Record record) {
        switch (tag) {
            case ColumnType.BOOLEAN -> data.putBool(function.getBool(record));
            case ColumnType.BYTE -> data.putByte(function.getByte(record));
            case ColumnType.SHORT -> data.putShort(function.getShort(record));
            case ColumnType.CHAR -> data.putChar(function.getChar(record));
            case ColumnType.INT, ColumnType.SYMBOL -> data.putInt(function.getInt(record));
            case ColumnType.IPv4 -> data.putInt(function.getIPv4(record));
            case ColumnType.FLOAT -> data.putFloat(function.getFloat(record));
            case ColumnType.LONG -> data.putLong(function.getLong(record));
            case ColumnType.DATE -> data.putLong(function.getDate(record));
            case ColumnType.TIMESTAMP -> data.putLong(function.getTimestamp(record));
            case ColumnType.DOUBLE -> data.putDouble(function.getDouble(record));
            case ColumnType.GEOBYTE -> data.putByte(function.getGeoByte(record));
            case ColumnType.GEOSHORT -> data.putShort(function.getGeoShort(record));
            case ColumnType.GEOINT -> data.putInt(function.getGeoInt(record));
            case ColumnType.GEOLONG -> data.putLong(function.getGeoLong(record));
            case ColumnType.DECIMAL8 -> data.putByte(function.getDecimal8(record));
            case ColumnType.DECIMAL16 -> data.putShort(function.getDecimal16(record));
            case ColumnType.DECIMAL32 -> data.putInt(function.getDecimal32(record));
            case ColumnType.DECIMAL64 -> data.putLong(function.getDecimal64(record));
            case ColumnType.DECIMAL128 -> {
                function.getDecimal128(record, decimal128);
                data.putLong(decimal128.getHigh());
                data.putLong(decimal128.getLow());
            }
            case ColumnType.DECIMAL256 -> {
                function.getDecimal256(record, decimal256);
                data.putLong(decimal256.getHh());
                data.putLong(decimal256.getHl());
                data.putLong(decimal256.getLh());
                data.putLong(decimal256.getLl());
            }
            case ColumnType.UUID, ColumnType.LONG128 -> {
                append128(function.getLong128Lo(record), function.getLong128Hi(record));
            }
            case ColumnType.INTERVAL -> {
                final Interval value = function.getInterval(record);
                append128(value.getLo(), value.getHi());
            }
            case ColumnType.LONG256 -> appendLong256(function.getLong256A(record));
            case ColumnType.RECORD -> {
                // the record of a function's own carries fields no reader reaches: a computed RECORD has no field
                // metadata, and every writer of a row writes a RECORD as NULL or nothing
                if (!(function.extendedOps().getRecord(record) instanceof BatchRecord nested)) {
                    data.putInt(-1);
                } else {
                    recordFields(nested.getRecordCopier(), nested.getColumnCount());
                    final int index = recordFields.getRowCount();
                    nested.copyTo(recordFields);
                    data.putInt(index);
                }
            }
            case ColumnType.STRING -> appendStr(function.getStrA(record));
            case ColumnType.ARRAY_STRING ->
                    appendStr(function instanceof StringArrayConstant array ? array.text() : function.getStrA(record));
            case ColumnType.VARCHAR -> appendVarchar(function.getVarcharA(record));
            case ColumnType.BINARY -> appendBinary(function.getBin(record));
            case ColumnType.ARRAY -> appendArray(function.getArray(record));
            case ColumnType.NULL, ColumnType.REGCLASS, ColumnType.REGPROCEDURE -> {
            }
            default -> throw new AssertionError("unsupported column type: " + ColumnType.nameOf(type));
        }
    }

    public void appendColumn(ColumnView source, int lo, int hi) {
        appendColumn(source, lo, hi, false);
    }

    public void appendColumn(ColumnView source, int lo, int hi, boolean ownSymbols) {
        if (hi == lo || layout == ColumnView.LAYOUT_ABSENT) {
            return;
        }
        if (source.getLayout() == ColumnView.LAYOUT_UNREAD) {
            throw ColumnView.unreadColumnError();
        }
        if (tag == ColumnType.RECORD) {
            appendRecordFields(source, lo, hi, ownSymbols);
        } else if (ownSymbols && tag == ColumnType.SYMBOL && source.getLayout() != ColumnView.LAYOUT_ABSENT
                && !hasKeysOf(source.getSymbolTable())) {
            if (tryKeepSymbols(source)) {
                appendFixed(source, lo, hi);
            } else {
                appendOwnedSymbols(source, lo, hi);
            }
        } else if (layout == ColumnView.LAYOUT_FIXED) {
            appendFixed(source, lo, hi);
        } else {
            if (source.isAuxOnlyVarchar()) {
                assert aux.getAppendOffset() == 0 || isAuxOnly : "cannot mix normal and aux-only VARCHAR rows in ColumnBuffer";
                isAuxOnly = true;
            } else if (source.getLayout() != ColumnView.LAYOUT_ABSENT) {
                assert !isAuxOnly : "cannot mix aux-only and normal VARCHAR rows in ColumnBuffer";
                if ((source.getLayout() == ColumnView.LAYOUT_VARCHAR_SLICE || source.getLayout() == ColumnView.LAYOUT_DICT) && varcharSlice == null) {
                    varcharSlice = new Utf8SplitString();
                }
            }
            BatchVariableColumnCopy.append(source, lo, hi, type, aux, data, varcharSlice);
        }
    }

    /**
     * Appends rows {@code [lo, hi)} of {@code source} as rows {@code row} on, as {@link #appendColumn} does, except that
     * a row whose value fails keeps its error, which a reader of the copy raises.
     */
    public void appendColumnKeepingErrors(ColumnView source, int lo, int hi, int row, boolean ownSymbols) {
        if (!source.hasRowErrors()) {
            appendColumn(source, lo, hi, ownSymbols);
            return;
        }
        for (int i = lo; i < hi; i++) {
            final int from = i;
            long error = 0;
            while (i < hi && (error = source.errorAddress(i)) == 0) {
                i++;
            }
            if (i > from) {
                appendColumn(source, from, i, ownSymbols);
            }
            if (error != 0) {
                getErrors().copy(row + i - lo, error);
                appendNull();
            }
        }
    }

    private void appendFixed(ColumnView source, int lo, int hi) {
        final int sourceLayout = source.getLayout();
        if (sourceLayout == ColumnView.LAYOUT_UNREAD) {
            throw ColumnView.unreadColumnError();
        }
        final int count = hi - lo;
        final int shift = ColumnType.pow2SizeOf(type);
        final long dst = appendFixedRows(count);
        if (sourceLayout == ColumnView.LAYOUT_ABSENT) {
            TableUtils.setNull(type, dst, count);
        } else if (sourceLayout == ColumnView.LAYOUT_COMPACT) {
            appendCompactFixed(source, lo, hi, dst, count, shift);
        } else if (source.isConstant()) {
            final long value = source.getDataAddress() + (source.physicalRow(lo) << shift);
            switch (shift) {
                case 0 -> Vect.memset(dst, count, Unsafe.getByte(value));
                case 1 -> Vect.setMemoryShort(dst, Unsafe.getShort(value), count);
                case 2 -> Vect.setMemoryInt(dst, Unsafe.getInt(value), count);
                case 3 -> Vect.setMemoryLong(dst, Unsafe.getLong(value), count);
                case 4 -> Vect.setMemoryLong128(dst, Unsafe.getLong(value), Unsafe.getLong(value + 8), count);
                case 5 -> Vect.setMemoryLong256(dst, Unsafe.getLong(value), Unsafe.getLong(value + 8),
                        Unsafe.getLong(value + 16), Unsafe.getLong(value + 24), count);
                default -> throw new AssertionError(shift);
            }
        } else {
            final long src = source.getDataAddress();
            final long first = source.physicalRow(lo);
            if (source.physicalRunLength(lo, hi, first) == count) {
                // the rows follow each other on the page, as those of a frame or of a filter that keeps every row do
                Vect.memcpy(dst, src + (first << shift), (long) count << shift);
            } else {
                // a copy per value: the rows a sort emits rarely follow each other, and those a filter keeps follow each
                // other in runs that are mostly too short for a copy per run to pay for finding the run's end
                for (int row = lo; row < hi; row++) {
                    copyValue(src + (source.physicalRow(row) << shift), dst + ((long) (row - lo) << shift), shift);
                }
            }
        }
    }

    private void appendCompactFixed(ColumnView source, int lo, int hi, long dst, int count, int shift) {
        final long src = source.getDataAddress();
        if (source.isConstant()) {
            final long v = Unsafe.getLong(src + (source.physicalRow(lo) << 3));
            if (shift == 4) {
                if (v == Numbers.LONG_NULL) {
                    Vect.setMemoryLong128(dst, Decimals.DECIMAL128_HI_NULL, Decimals.DECIMAL128_LO_NULL, count);
                } else {
                    Vect.setMemoryLong128(dst, v < 0 ? -1L : 0L, v, count);
                }
            } else if (shift == 5) {
                if (v == Numbers.LONG_NULL) {
                    Vect.setMemoryLong256(
                            dst,
                            Decimals.DECIMAL256_HH_NULL,
                            Decimals.DECIMAL256_HL_NULL,
                            Decimals.DECIMAL256_LH_NULL,
                            Decimals.DECIMAL256_LL_NULL,
                            count
                    );
                } else {
                    final long sign = v < 0 ? -1L : 0L;
                    Vect.setMemoryLong256(dst, sign, sign, sign, v, count);
                }
            } else {
                throw new AssertionError(shift);
            }
        } else if (shift == 4) {
            for (int row = lo; row < hi; row++) {
                final long v = Unsafe.getLong(src + (source.physicalRow(row) << 3));
                final long out = dst + ((long) (row - lo) << 4);
                if (v == Numbers.LONG_NULL) {
                    Unsafe.putLong(out, Decimals.DECIMAL128_HI_NULL);
                    Unsafe.putLong(out + Long.BYTES, Decimals.DECIMAL128_LO_NULL);
                } else {
                    Unsafe.putLong(out, v < 0 ? -1L : 0L);
                    Unsafe.putLong(out + Long.BYTES, v);
                }
            }
        } else if (shift == 5) {
            for (int row = lo; row < hi; row++) {
                final long v = Unsafe.getLong(src + (source.physicalRow(row) << 3));
                final long out = dst + ((long) (row - lo) << 5);
                if (v == Numbers.LONG_NULL) {
                    Unsafe.putLong(out, Decimals.DECIMAL256_HH_NULL);
                    Unsafe.putLong(out + Long.BYTES, Decimals.DECIMAL256_HL_NULL);
                    Unsafe.putLong(out + 2L * Long.BYTES, Decimals.DECIMAL256_LH_NULL);
                    Unsafe.putLong(out + 3L * Long.BYTES, Decimals.DECIMAL256_LL_NULL);
                } else {
                    final long sign = v < 0 ? -1L : 0L;
                    Unsafe.putLong(out, sign);
                    Unsafe.putLong(out + Long.BYTES, sign);
                    Unsafe.putLong(out + 2L * Long.BYTES, sign);
                    Unsafe.putLong(out + 3L * Long.BYTES, v);
                }
            }
        } else {
            throw new AssertionError(shift);
        }
    }

    /**
     * Translates the keys of {@code source} into the buffer's own dictionary, the keys the buffer kept first, when the
     * dictionaries meet or the source's dictionary lives only as long as its execution.
     */
    private void appendOwnedSymbols(ColumnView source, int lo, int hi) {
        if (ownedSymbols == null) {
            final CastStrToSymbolFunctionFactory.Func owned = new CastStrToSymbolFunctionFactory.Func(StrConstant.NULL, memoryTracker);
            if (keptSymbols != null) {
                final int rows = (int) (data.getAppendOffset() >> 2);
                try {
                    for (int row = 0; row < rows; row++) {
                        owned.translate(keptSymbols, data.getInt((long) row << 2));
                    }
                } catch (Throwable th) {
                    Misc.free(owned, th);
                    throw th;
                }
                // every kept key has its translation now, so rewriting them allocates nothing
                translateKeys(keptSymbols, owned);
                ownedSymbols = owned;
                releaseKeptSymbols();
            } else {
                ownedSymbols = owned;
            }
        }
        // a cached cursor can reuse its dictionary object with other keys the next time it opens
        ownedSymbols.forgetTranslations();
        final SymbolTable symbols = source.getSymbolTable();
        final long dst = appendFixedRows(hi - lo);
        for (int row = lo; row < hi; row++) {
            final int key = Unsafe.getInt(source.getDataAddress() + (source.physicalRow(row) << 2));
            Unsafe.putInt(dst + ((long) (row - lo) << 2), ownedSymbols.translate(symbols, key));
        }
    }

    private boolean hasKeysOf(@Nullable SymbolTable symbols) {
        return symbols != null && (symbols == ownedSymbols || symbols == keptSymbols);
    }

    /**
     * Keeps the keys of the first rows of an owned copy, and the dictionary they belong to, when a pin can retain it
     * beyond the execution.
     */
    private boolean tryKeepSymbols(ColumnView source) {
        if (ownedSymbols != null || keptSymbols != null || data.getAppendOffset() > 0) {
            return false;
        }
        keptSymbolsPin = source.retainSymbols();
        if (keptSymbolsPin == null) {
            return false;
        }
        keptSymbols = source.getSymbolTable();
        return true;
    }

    private void releaseKeptSymbols() {
        keptSymbols = null;
        keptSymbolsPin = Misc.free(keptSymbolsPin);
    }

    private void appendRecordFields(ColumnView source, int lo, int hi, boolean ownSymbols) {
        final BatchView fields = source.getRecordFields();
        if (fields == null) {
            Vect.setMemoryInt(data.appendAddressFor((long) (hi - lo) * Integer.BYTES), -1, hi - lo);
            return;
        }
        recordFields(source.getRecordCopier(), fields.getColumnCount());
        for (int row = lo; row < hi; ) {
            final int first = source.recordIndex(row++);
            if (first < 0) {
                data.putInt(-1);
            } else {
                final int start = recordFields.getRowCount();
                int count = 1;
                while (row < hi && source.recordIndex(row) == first + count) {
                    row++;
                    count++;
                }
                recordCopier.append(fields, first, first + count, recordFields, ownSymbols);
                for (int i = 0; i < count; i++) {
                    data.putInt(start + i);
                }
            }
        }
    }

    /**
     * Appends {@code count} rows of a fixed-width column and returns the address the caller writes their values at.
     */
    public long appendFixedRows(int count) {
        assert layout == ColumnView.LAYOUT_FIXED;
        return data.appendAddressFor((long) count << ColumnType.pow2SizeOf(type));
    }

    public long appendAuxBytes(long bytes) {
        return aux.appendAddressFor(bytes);
    }

    public long appendDataBytes(long bytes) {
        return data.appendAddressFor(bytes);
    }

    public long getDataAppendOffset() {
        return data.getAppendOffset();
    }

    public void initVarOffsetZero() {
        if (aux.getAppendOffset() == 0) {
            aux.putLong(0);
        }
    }

    public void append128(long lo, long hi) {
        data.putLong128(lo, hi);
    }

    public void appendFixedBits(long value) {
        switch (ColumnType.pow2SizeOf(type)) {
            case 0 -> data.putByte((byte) value);
            case 1 -> data.putShort((short) value);
            case 2 -> data.putInt((int) value);
            case 3 -> data.putLong(value);
            default -> throw new AssertionError(ColumnType.nameOf(type));
        }
    }

    public void appendLong256(Long256 value) {
        data.putLong256(value);
    }

    public void appendBinary(BinarySequence value) {
        aux.putLong(data.putBin(value));
    }

    public void appendBool(boolean value) {
        assert tag == ColumnType.BOOLEAN;
        data.putBool(value);
    }

    public void appendDouble(double value) {
        assert tag == ColumnType.DOUBLE;
        data.putDouble(value);
    }

    /**
     * Appends row {@code row} as the error of its cell, which a reader of the cell raises.
     */
    void appendError(int row, RuntimeException error) {
        getErrors().add(row, error);
        appendNull();
    }

    /**
     * Appends row {@code row} as a cell whose computation failed other than with an error of its value, see
     * {@link CellErrors#addServerFailure}.
     */
    public void appendServerFailure(int row) {
        getErrors().addServerFailure(row);
        appendNull();
    }

    /**
     * Whether {@code failure} is an error of the value whose evaluation it interrupted, as legacy raises it where a
     * consumer reads the value: it is then the error of a cell. These are a function's {@link CairoException} or
     * {@link ImplicitCastException}, and the {@link NumericException} of a decimal.
     * The subclasses of {@link CairoException} report the query's environment, a busy pool or a structure's limit. A
     * failed wait ({@link CairoException#isWaitFailure()}), such as for the WAL of a suspended table, is not the value's
     * either.
     */
    static boolean isValueError(RuntimeException failure) {
        final Class<?> type = failure.getClass();
        return type == CairoException.class && !((CairoException) failure).isWaitFailure() || type == ImplicitCastException.class
                || type == NumericException.class;
    }

    /**
     * Appends row {@code row}, whose value {@code failure} interrupted, as the error of its cell when the failure is
     * an error of the value, see {@link #isValueError}; rethrows any other failure, which ends the batch at the row.
     */
    void appendFailedValue(int row, RuntimeException failure) {
        if (!isValueError(failure)) {
            throw failure;
        }
        BatchOperator.checkRowError(failure);
        // a nested record copies its fields before it fails
        truncate(row);
        appendError(row, failure);
    }

    /**
     * Appends the value of {@code function} for {@code record} as row {@code row}; a value that fails is an error of
     * its cell, see {@link #appendFailedValue}.
     */
    public void appendValue(Function function, Record record, int row) {
        try {
            append(function, record);
        } catch (RuntimeException e) {
            appendFailedValue(row, e);
        }
    }

    public void appendNull() {
        if (nullValue == null) {
            nullValue = Constants.getNullConstant(type);
        }
        append(nullValue, null);
    }

    public void appendStr(@Nullable CharSequence value) {
        StringTypeDriver.appendValue(aux, data, value);
    }

    /**
     * Appends the texts of a covering index at {@code texts}, or bytes of BINARY values, in reverse when
     * {@code isBackward}.
     */
    public void appendTexts(CoveredValues texts, boolean isBackward) {
        assert !isAuxOnly;
        final int kind = switch (layout) {
            case ColumnView.LAYOUT_VARCHAR -> NativeCovering.TEXT_VARCHAR;
            case ColumnView.LAYOUT_STRING -> NativeCovering.TEXT_STRING;
            case ColumnView.LAYOUT_BINARY -> NativeCovering.TEXT_BINARY;
            default -> throw new AssertionError(ColumnType.nameOf(type));
        };
        final long dataSize = data.getAppendOffset();
        // a STRING or a BINARY that is NULL takes the bytes of its length
        final long room = texts.textSize + (long) texts.count * Long.BYTES;
        final long entries = aux.appendAddressFor((long) texts.count << (kind == NativeCovering.TEXT_VARCHAR ? 4 : 3));
        data.appendAddressFor(room);
        data.jumpTo(NativeCovering.copyTexts(kind, texts.offsets, texts.offsetSize, texts.count, texts.address, texts.size, isBackward,
                entries, data.getPageAddress(0), dataSize, dataSize + room));
    }

    public void appendVarchar(@Nullable Utf8Sequence value) {
        assert !isAuxOnly || value == null;
        if (aux.getAppendOffset() == 0) {
            isAuxOnly = false;
        }
        VarcharTypeDriver.appendValue(aux, data, value);
    }

    void appendRecordIndex(int index) {
        assert tag == ColumnType.RECORD;
        data.putInt(index);
    }

    public void appendSymbolKey(int key) {
        assert tag == ColumnType.SYMBOL;
        data.putInt(key);
    }

    public void appendLong(long value) {
        assert ColumnType.sizeOf(type) == Long.BYTES && layout == ColumnView.LAYOUT_FIXED;
        data.putLong(value);
    }

    public void clear() {
        isAuxOnly = false;
        ownedSymbols = Misc.free(ownedSymbols);
        releaseKeptSymbols();
        if (errors != null) {
            errors.clear(0);
        }
        data.jumpTo(0);
        if (recordFields != null) {
            recordCopier.clear(recordFields);
        }
        if (aux != null) {
            aux.jumpTo(0);
            if (layout == ColumnView.LAYOUT_STRING || layout == ColumnView.LAYOUT_BINARY) {
                aux.putLong(0);
            }
        }
    }

    @Override
    public void close() {
        ownedSymbols = Misc.free(ownedSymbols);
        releaseKeptSymbols();
        recordFields = Misc.free(recordFields);
        recordCopier = null;
        Misc.free(errors);
        Misc.free(data);
        Misc.free(aux);
    }

    public int getType() {
        return type;
    }

    @Nullable MemoryTracker getMemoryTracker() {
        return memoryTracker;
    }

    public void publish(ColumnView view, @Nullable SymbolTable symbolTable) {
        if (tag == ColumnType.RECORD) {
            view.ofRecords(recordFields, recordCopier, data.getPageAddress(0), data.getAppendOffset());
        } else if (aux == null) {
            view.of(layout, data.getPageAddress(0), data.getAppendOffset(), 0, 0,
                    ownedSymbols != null ? ownedSymbols : keptSymbols != null ? keptSymbols : symbolTable);
        } else if (isAuxOnly) {
            view.of(layout, 0, 0, aux.getPageAddress(0), aux.getAppendOffset(), symbolTable);
            view.markAuxOnly();
        } else {
            view.of(layout, data.getPageAddress(0), data.getAppendOffset(), aux.getPageAddress(0), aux.getAppendOffset(), symbolTable);
            view.setHasRowArrayTypes(hasWeakArrayDims);
        }
        view.setDataOwner(allocation);
        view.setErrors(errors);
        view.mapIdentity(0);
    }

    /**
     * Makes {@code view}, INT numbers of the values of this buffer, those values.
     */
    void publishRecords(ColumnView view) {
        assert tag == ColumnType.RECORD;
        view.setRecords(recordFields, recordCopier);
    }

    /**
     * Replaces the key of each row, one of {@code symbols}, by the key its text has in {@code target}.
     */
    void translateKeys(SymbolTable symbols, CastStrToSymbolFunctionFactory.Func target) {
        assert tag == ColumnType.SYMBOL;
        for (long offset = 0, size = data.getAppendOffset(); offset < size; offset += Integer.BYTES) {
            data.putInt(offset, target.translate(symbols, data.getInt(offset)));
        }
    }

    BatchView recordFields(BatchCopier copier, int count) {
        assert tag == ColumnType.RECORD;
        if (recordFields == null) {
            recordCopier = copier;
            recordFields = new BatchView(count);
            recordFields.open(memoryTracker);
            recordCopier.clear(recordFields);
        }
        return recordFields;
    }

    public void setMemoryTracker(@Nullable MemoryTracker tracker) {
        assert data.getAppendOffset() == 0 && (aux == null || aux.getAppendOffset() == 0);
        memoryTracker = tracker;
        if (errors != null) {
            errors.setMemoryTracker(tracker);
        }
        data.setMemoryTracker(tracker);
        if (aux != null) {
            aux.setMemoryTracker(tracker);
        }
    }

    /**
     * Opens the buffer, whose memory {@link #close()} freed, for a use under {@code tracker} whose first allocation has
     * room for {@code rows} rows, as that of a new buffer does.
     */
    public void reopen(@Nullable MemoryTracker tracker, long rows) {
        data.setInitialSize(rows * valueSize);
        if (aux != null) {
            aux.setInitialSize(auxBytes(rows));
        }
        setMemoryTracker(tracker);
    }

    /**
     * The bytes of the values and offsets the buffer holds.
     */
    public long getAppendedBytes() {
        return data.getAppendOffset() + (aux != null ? aux.getAppendOffset() : 0);
    }

    public long getOwnedCapacity() {
        return data.size() + (aux != null ? aux.size() : 0) + (recordFields != null ? recordFields.getOwnedSize() : 0)
                + (ownedSymbols != null ? ownedSymbols.getDictionarySize() : 0);
    }

    public void truncate(int rows) {
        if (errors != null) {
            errors.clear(rows);
        }
        if (aux != null) {
            if (isAuxOnly) {
                data.jumpTo(0);
                aux.jumpTo(Math.min(aux.getAppendOffset(), (long) rows << 4));
                if (rows == 0) {
                    isAuxOnly = false;
                }
            } else {
                final ColumnTypeDriver driver = tag == ColumnType.ARRAY_STRING ? StringTypeDriver.INSTANCE : ColumnType.getDriver(type);
                data.jumpTo(rows == 0 ? 0 : driver.getDataVectorSizeAt(aux.getPageAddress(0), rows - 1));
                aux.jumpTo(Math.min(aux.getAppendOffset(), driver.getAuxVectorSize(rows)));
            }
        } else if (tag == ColumnType.RECORD) {
            data.jumpTo((long) rows * Integer.BYTES);
            if (recordFields != null) {
                int last = -1;
                for (int i = rows - 1; i >= 0 && last == -1; i--) {
                    last = data.getInt((long) i * Integer.BYTES);
                }
                recordFields.truncateOwnedRows(last + 1);
            }
        } else if (layout != ColumnView.LAYOUT_ABSENT) {
            data.jumpTo((long) rows << ColumnType.pow2SizeOf(type));
            if (ownedSymbols != null) {
                int lastKey = -1;
                for (int i = 0; i < rows; i++) {
                    lastKey = Math.max(lastKey, data.getInt((long) i << 2));
                }
                ownedSymbols.truncateDictionary(lastKey + 1);
            }
        }
    }

    // a value's shape holds no dimension count, so a value of an array bind variable or a function of one, typed only
    // at BIND and free to differ by row (UNION ALL of two), keeps its type in the reserved word of its aux entry; the
    // readers of a buffer of a known type read the dimensions of the type, so a value of other dimensions, of a function
    // whose values disagree with its type, fails
    public void appendArray(ArrayView array) {
        if (!hasWeakArrayDims && !array.isNull() && array.getDimCount() != ColumnType.decodeArrayDimensionality(type)) {
            throw arrayDimensionalityMismatch(type, array.getType());
        }
        ArrayTypeDriver.appendValue(aux, data, array);
        if (hasWeakArrayDims && !array.isNull()) {
            assert !ColumnType.isArrayWithWeakDims(array.getType());
            aux.putInt(aux.getAppendOffset() - Integer.BYTES, array.getType());
        }
    }

    /**
     * The memory of a buffer. A pooled buffer holds a batch, which its driver sizes to a byte share of the query's
     * memory limit, see {@link QueryBudget#getBatchByteLimit()}, and so does the buffer of a view of batches, see
     * {@link BatchView#ofBatches}. Under a limit such a buffer grows to what the batch needs and a sixteenth more rather
     * than to the next page step, which may double it: what a batch takes then follows the bytes it holds, which grow
     * with the limit, and a larger limit never has a batch take up to twice the memory. Any other buffer keeps rows past
     * a batch, as a copy of the rows an operator retains does, which grows past the share, and grows by page steps,
     * which double it rather than copy it again for each sixteenth.
     */
    private final class BatchMemory extends MemoryCARWImpl {

        BatchMemory(long initialSize) {
            super(PAGE_SIZE, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT, null, initialSize);
        }

        @Override
        protected long limitGrowth(long requiredSize, long newSize) {
            if (allocation == null && !isBatchSized || memoryTracker == null || memoryTracker.getBudget().getBatchByteLimit() == 0) {
                return newSize;
            }
            return Math.min(newSize, Math.max(MIN_GROWN_SIZE, requiredSize + (requiredSize >> GROWTH_SHIFT)));
        }
    }

    private CellErrors getErrors() {
        if (errors == null) {
            errors = new CellErrors(memoryTracker);
        }
        return errors;
    }
}
