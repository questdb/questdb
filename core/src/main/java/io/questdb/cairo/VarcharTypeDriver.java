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

import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.vm.api.MemoryA;
import io.questdb.cairo.vm.api.MemoryARW;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.cairo.vm.api.MemoryCR;
import io.questdb.cairo.vm.api.MemoryMA;
import io.questdb.cairo.vm.api.MemoryOM;
import io.questdb.cairo.vm.api.MemoryR;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.TypeConstant;
import io.questdb.griffin.engine.functions.columns.VarcharColumn;
import io.questdb.griffin.engine.functions.constants.ConstantFunction;
import io.questdb.griffin.engine.functions.constants.VarcharConstant;
import io.questdb.griffin.engine.functions.constants.VarcharTypeConstant;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.str.DirectUtf8Sequence;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8SplitString;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import static io.questdb.cairo.ColumnType.VARCHAR_AUX_SHL;

public final class VarcharTypeDriver implements ColumnTypeDriver {
    public static final VarcharTypeDriver INSTANCE = new VarcharTypeDriver();
    public static final int VARCHAR_AUX_WIDTH_BYTES = 2 * Long.BYTES;
    public static final int VARCHAR_HEADER_FLAG_NULL = 4;
    // We store a prefix of this many bytes in auxiliary memory when the value is too large to inline.
    public static final int VARCHAR_INLINED_PREFIX_BYTES = 6;
    public static final long VARCHAR_INLINED_PREFIX_MASK = (1L << 8 * VARCHAR_INLINED_PREFIX_BYTES) - 1L;
    // Maximum byte length that we can fully inline into auxiliary memory. In this case
    // there is no need to store any part of the string in data memory.
    // When the string is longer than this, we store the first few bytes in auxiliary memory,
    // and the full value in data memory.
    public static final int VARCHAR_MAX_BYTES_FULLY_INLINED = 9;
    public static final long VARCHAR_MAX_COLUMN_SIZE = 1L << 48;
    // implicit-cast targets, best match first; see TypeDriver.getImplicitCasts()
    private static final short[] IMPLICIT_CASTS = {ColumnType.VARCHAR, ColumnType.STRING, ColumnType.CHAR, ColumnType.DOUBLE, ColumnType.LONG, ColumnType.INT, ColumnType.FLOAT, ColumnType.SHORT, ColumnType.BYTE, ColumnType.TIMESTAMP, ColumnType.DATE, ColumnType.SYMBOL, ColumnType.IPv4};
    private static final int FULLY_INLINED_STRING_OFFSET = 1;
    private static final int HEADER_FLAGS_WIDTH = 4;
    private static final int HEADER_FLAG_ASCII = 2;
    private static final int HEADER_FLAG_INLINED = 1;
    private static final int INLINED_LENGTH_MASK = (1 << 4) - 1;
    private static final int INLINED_PREFIX_OFFSET = 4;
    // The exclusive limit on the byte length of a varchar value. The length is encoded in 28 bits.
    private static final int LENGTH_LIMIT_BYTES = 1 << 28;
    private static final int DATA_LENGTH_MASK = LENGTH_LIMIT_BYTES - 1;

    /**
     * Appends UTF8 varchar type to the memory address with a header.
     * This is unsafe method, and it is assumed that the memory address is valid and has enough space to store the header and UTF8 bytes.
     * The number of bytes to be written can be obtained from {@link #getSingleMemValueByteCount(Utf8Sequence)}
     *
     * @param dataMemAddr    memory address to store header and UTF8 bytes in
     * @param value          the UTF8 string to be stored
     * @param eraseAsciiFlag when set to true, the written sequence will have ASCII flag set to false;
     *                       when set to false, the output flag will have the same value as {@code value.isAscii()}.
     */
    public static void appendPlainValue(long dataMemAddr, @Nullable Utf8Sequence value, boolean eraseAsciiFlag) {
        if (value == null) {
            Unsafe.putInt(dataMemAddr, TableUtils.NULL_LEN); // NULL
            return;
        }
        final int hi = value.size();
        value.writeTo(dataMemAddr + Integer.BYTES, 0, hi);
        if (eraseAsciiFlag) {
            Unsafe.putInt(dataMemAddr, hi);
        } else {
            // An empty varchar is ASCII by definition; force the flag so that an empty value
            // writes a non-zero header (size 0 | high bit) instead of 0. getPlainValue treats a
            // 0 header as absent/uninitialized memory (assert header != 0), so a 0 header for an
            // empty non-ASCII value would trip that assertion on read.
            final boolean ascii = value.isAscii() || hi == 0;
            // ASCII flag is signaled with the highest bit
            Unsafe.putInt(dataMemAddr, ascii ? hi | Integer.MIN_VALUE : hi);
        }
    }

    /**
     * Appends varchar to single data vector. The storage in this data vector is
     * length prefixed. The ascii flag is encoded to the highest bit of the length.
     *
     * @param dataMem the target append memory
     * @param value   the nullable varchar value, UTF8 encoded
     */
    public static void appendPlainValue(MemoryA dataMem, @Nullable Utf8Sequence value) {
        if (value == null) {
            dataMem.putInt(TableUtils.NULL_LEN);
            return;
        }
        final int size = value.size();
        // An empty varchar is ASCII by definition; force the flag so that an empty value writes
        // a non-zero header (size 0 | high bit) instead of 0. getPlainValue treats a 0 header as
        // absent/uninitialized memory (assert header != 0), so a 0 header for an empty non-ASCII
        // value would trip that assertion on read.
        final boolean ascii = value.isAscii() || size == 0;
        dataMem.putInt(ascii ? size | Integer.MIN_VALUE : size);
        dataMem.putVarchar(value, 0, size);
    }

    /**
     * Appends UTF8 varchar type to the data and aux vectors.
     *
     * @param auxMem  aux vector, contains pointer to data vector, size, flags and statistics about UTF8 string
     * @param dataMem data vector, contains UTF8 bytes
     * @param value   the UTF8 string to be stored
     */
    public static void appendValue(MemoryA auxMem, MemoryA dataMem, @Nullable Utf8Sequence value) {
        final long offset;
        if (value != null) {
            int size = value.size();
            if (size <= VARCHAR_MAX_BYTES_FULLY_INLINED) {
                int flags = HEADER_FLAG_INLINED;
                if (value.isAscii()) {
                    flags |= HEADER_FLAG_ASCII;
                }
                // size is known to be at most 4 bits
                auxMem.putByte((byte) ((size << HEADER_FLAGS_WIDTH) | flags));
                auxMem.putVarchar(value, 0, size);
                for (int i = size; i < VARCHAR_MAX_BYTES_FULLY_INLINED; i++) {
                    auxMem.putByte((byte) 0);
                }
                offset = dataMem.getAppendOffset();
            } else {
                if (size >= LENGTH_LIMIT_BYTES) {
                    throw CairoException.critical(0).put("varchar value is too long [size=")
                            .put(size).put(", max=").put(LENGTH_LIMIT_BYTES).put(']');
                }

                int flags = 0; // not inlined
                if (value.isAscii()) {
                    flags |= HEADER_FLAG_ASCII;
                }
                // Write the data vector before the aux entry that references it: the
                // 48-bit data offset (written last, below) is the pointer, the data its
                // target. StringTypeDriver.appendValue and the data-before-aux msync in
                // TableWriter.syncColumns0 use the same order. Program order becomes
                // durability order only where an msync enforces it (the sync and async
                // commit modes). putVarchar returns the pre-write append offset, so the
                // stored offset is unchanged.
                offset = dataMem.putVarchar(value, 0, size);
                if (offset >= VARCHAR_MAX_COLUMN_SIZE) {
                    throw CairoException.critical(0).put("varchar data column is too large [offset=")
                            .put(offset).put(", max=").put(VARCHAR_MAX_COLUMN_SIZE).put(']');
                }
                auxMem.putInt((size << HEADER_FLAGS_WIDTH) | flags);
                auxMem.putVarchar(value, 0, VARCHAR_INLINED_PREFIX_BYTES);
            }
        } else {
            auxMem.putInt(VARCHAR_HEADER_FLAG_NULL);
            // zero 6 (VARCHAR_INLINED_PREFIX_BYTES) bytes
            auxMem.putInt(0);
            auxMem.putShort((short) 0);
            offset = dataMem.getAppendOffset();
        }
        // write 48 bit offset (little-endian)
        auxMem.putShort((short) offset);
        auxMem.putInt((int) (offset >> 16));
    }

    public static long getDataVectorSize(MemoryR auxMem, long offset) {
        final int raw = auxMem.getInt(offset);
        // the first 4 bytes cannot ever be 0
        // why? the first 4 bytes contains size and flags and there are 3 possibilities:
        // 1. null string -> the null flag is set
        // 2. empty string -> it's fully inlined -> the inline flag is set
        // 3. non-empty string -> the size is non-zero
        assert raw != 0;
        final long dataOffset = getDataOffset(auxMem, offset);

        if (hasNullOrInlinedFlag(raw)) {
            return dataOffset;
        }
        // size of the string at this offset
        final int size = (raw >> HEADER_FLAGS_WIDTH) & DATA_LENGTH_MASK;
        return dataOffset + size;
    }

    /**
     * VARCHAR value size from a native aux header (inlined or split). The caller
     * must have already excluded NULL via {@link #hasNullFlag(int)}.
     */
    public static int getInlinedOrSplitSize(int auxHeader) {
        return hasInlinedFlag(auxHeader)
                ? (auxHeader >> HEADER_FLAGS_WIDTH) & INLINED_LENGTH_MASK
                : (auxHeader >> HEADER_FLAGS_WIDTH) & DATA_LENGTH_MASK;
    }

    /**
     * The first {@value #VARCHAR_INLINED_PREFIX_BYTES} value bytes of a split (non-inlined,
     * non-Parquet) VARCHAR, read straight from the aux entry into the low bytes of a
     * little-endian word with the high two bytes zeroed - no data-vector access. The caller
     * must have already excluded NULL and the inlined and Parquet representations.
     */
    public static long getInlinedPrefixWord(long auxEntry) {
        return Unsafe.getLong(auxEntry + INLINED_PREFIX_OFFSET) & VARCHAR_INLINED_PREFIX_MASK;
    }

    /**
     * Reads UTF8 varchar type from the memory with a header.
     *
     * @param dataMem memory with header and UTF8 bytes
     * @param offset  in the memory
     */
    public static Utf8Sequence getPlainValue(@NotNull MemoryR dataMem, long offset) {
        long address = dataMem.addressOf(offset);
        int header = Unsafe.getInt(address);
        assert header != 0;
        return isNull(header)
                ? null
                : dataMem.getDirectVarchar(offset + Integer.BYTES, size(header), isAscii(header));
    }

    /**
     * Reads UTF8 varchar type from the memory with a header.
     *
     * @param dataMemAddr memory address contains UTF8 bytes
     * @param sequence    to wrap UTF8 bytes with
     * @return the provided UTF8 wrapper or null.
     */
    public static DirectUtf8Sequence getPlainValue(long dataMemAddr, @NotNull DirectUtf8String sequence) {
        int header = Unsafe.getInt(dataMemAddr);
        if (isNull(header)) {
            return null;
        }
        return sequence.of(dataMemAddr + Integer.BYTES, dataMemAddr + Integer.BYTES + size(header), isAscii(header));
    }

    /**
     * Reads UTF8 varchar size from the memory with a header.
     *
     * @param dataMem memory with header and UTF8 bytes
     */
    public static int getPlainValueSize(MemoryR dataMem, long offset) {
        int header = dataMem.getInt(offset);
        if (isNull(header)) {
            return TableUtils.NULL_LEN;
        }
        return size(header);
    }

    /**
     * Reads UTF8 varchar size from the memory with a header.
     *
     * @param dataMemAddr memory with header and UTF8 bytes
     */
    public static int getPlainValueSize(long dataMemAddr) {
        int header = Unsafe.getInt(dataMemAddr);
        if (isNull(header)) {
            return TableUtils.NULL_LEN;
        }
        return size(header);
    }

    public static int getSingleMemValueByteCount(@Nullable Utf8Sequence value) {
        return value != null ? Integer.BYTES + value.size() : Integer.BYTES;
    }

    /**
     * Address of a non-null {@code VARCHAR_SLICE} (Parquet) value's UTF-8 bytes: a
     * direct pointer into the decompressed page/dict buffer. {@code auxEntry} is
     * {@code auxAddr + VARCHAR_AUX_WIDTH_BYTES * rowNum}.
     */
    public static long getSliceByteAddress(long auxEntry) {
        return Unsafe.getLong(auxEntry + Long.BYTES);
    }

    /**
     * VARCHAR value size from a {@code VARCHAR_SLICE} (Parquet) aux header. The
     * caller must have already excluded NULL via {@link #hasNullFlag(int)}.
     */
    public static int getSliceSize(int auxHeader) {
        return auxHeader >>> HEADER_FLAGS_WIDTH;
    }

    /**
     * Reads a VarcharSlice value from the aux vector.
     * VarcharSlice aux format: [length(i32), reserved(u32), pointer(u64)]
     */
    public static Utf8Sequence getSliceValue(long auxAddr, long rowNum, Utf8SplitString utf8SplitView) {
        long auxEntry = auxAddr + VARCHAR_AUX_WIDTH_BYTES * rowNum;
        int header = Unsafe.getInt(auxEntry);
        if ((header & VARCHAR_HEADER_FLAG_NULL) != 0) {
            return null;
        }
        int length = header >>> 4;
        boolean ascii = (header & 2) != 0;
        long ptr = Unsafe.getLong(auxEntry + 8);
        return utf8SplitView.of(ptr, ptr, ptr + length, length, ascii);
    }

    /**
     * Returns the size in bytes of a VarcharSlice value, or TableUtils.NULL_LEN for null.
     */
    public static int getSliceValueSize(long auxAddr, long rowNum) {
        if (rowNum < 0) {
            return TableUtils.NULL_LEN;
        }
        long auxEntry = auxAddr + VARCHAR_AUX_WIDTH_BYTES * rowNum;
        int header = Unsafe.getInt(auxEntry);
        if ((header & VARCHAR_HEADER_FLAG_NULL) != 0) {
            return TableUtils.NULL_LEN;
        }
        return header >>> 4;
    }

    /**
     * Reads a UTF-8 value from a VARCHAR column.
     *
     * @param auxMem  base pointer of the auxiliary vector
     * @param dataMem base pointer of the data vector
     * @param rowNum  the row number to read
     * @param ab      whether to return the A or B flyweight
     * @return a Utf8Sequence representing the value at rowNum, or null if the value is null
     */
    public static Utf8Sequence getSplitValue(MemoryCR auxMem, MemoryCR dataMem, long rowNum, int ab) {
        final long auxOffset = VARCHAR_AUX_WIDTH_BYTES * rowNum;
        int raw = auxMem.getInt(auxOffset);
        assert raw != 0;
        if (hasNullFlag(raw)) {
            return null;
        }
        boolean isAscii = hasAsciiFlag(raw);
        if (hasInlinedFlag(raw)) {
            long auxLo = auxMem.addressOf(auxOffset + FULLY_INLINED_STRING_OFFSET);
            long auxLim = auxMem.addressHi();
            int size = (raw >> HEADER_FLAGS_WIDTH) & INLINED_LENGTH_MASK;
            assert size <= VARCHAR_MAX_BYTES_FULLY_INLINED;
            return ab == 1
                    ? auxMem.getSplitVarcharA(auxLo, auxLo, auxLim, size, isAscii)
                    : auxMem.getSplitVarcharB(auxLo, auxLo, auxLim, size, isAscii);
        }
        long auxLo = auxMem.addressOf(auxOffset + INLINED_PREFIX_OFFSET);
        long dataLo = dataMem.addressOf(getDataOffset(auxMem, auxOffset));
        long dataLim = dataMem.addressHi();
        int size = (raw >> HEADER_FLAGS_WIDTH) & DATA_LENGTH_MASK;
        return ab == 1
                ? auxMem.getSplitVarcharA(auxLo, dataLo, dataLim, size, isAscii)
                : auxMem.getSplitVarcharB(auxLo, dataLo, dataLim, size, isAscii);
    }

    /**
     * Reads a UTF-8 value from a VARCHAR column.
     *
     * @param auxAddr       base pointer of the auxiliary vector
     * @param auxLim        limit of the addressable memory in the auxiliary vector
     * @param dataAddr      base pointer of the data vector
     * @param dataLim       limit of the addressable memory in the data vector
     * @param rowNum        the row number to read
     * @param utf8SplitView flyweight for the split string
     * @return utf8SplitView loaded with the read value, or null if the value is null
     */
    public static Utf8Sequence getSplitValue(long auxAddr, long auxLim, long dataAddr, long dataLim, long rowNum, Utf8SplitString utf8SplitView) {
        long auxEntry = auxAddr + VARCHAR_AUX_WIDTH_BYTES * rowNum;
        int raw = Unsafe.getInt(auxEntry);
        assert raw != 0;
        if (hasNullFlag(raw)) {
            return null;
        }
        boolean isAscii = hasAsciiFlag(raw);
        if (hasInlinedFlag(raw)) {
            long auxLo = auxEntry + FULLY_INLINED_STRING_OFFSET;
            int size = (raw >> HEADER_FLAGS_WIDTH) & INLINED_LENGTH_MASK;
            assert size <= VARCHAR_MAX_BYTES_FULLY_INLINED;
            return utf8SplitView.of(auxLo, auxLo, auxLim, size, isAscii);
        }
        long auxLo = auxEntry + INLINED_PREFIX_OFFSET;
        long dataLo = dataAddr + getDataOffset(auxEntry);
        int size = (raw >> HEADER_FLAGS_WIDTH) & DATA_LENGTH_MASK;
        return utf8SplitView.of(auxLo, dataLo, dataLim, size, isAscii);
    }

    /**
     * Address of a non-null native VARCHAR value's UTF-8 bytes: the inline bytes in
     * the aux entry for a fully-inlined value, otherwise the full value in the data
     * vector. {@code auxEntry} is {@code auxAddr + VARCHAR_AUX_WIDTH_BYTES * rowNum}.
     */
    public static long getValueByteAddress(int auxHeader, long auxEntry, long dataAddr) {
        return hasInlinedFlag(auxHeader)
                ? auxEntry + FULLY_INLINED_STRING_OFFSET
                : dataAddr + getDataOffset(auxEntry);
    }

    /**
     * Reads a UTF-8 value size from a VARCHAR column.
     *
     * @param auxAddr base pointer of the auxiliary vector
     * @param rowNum  the row number to read
     * @return value size or {@link TableUtils#NULL_LEN} in case of NULL
     */
    public static int getValueSize(long auxAddr, long rowNum) {
        if (rowNum < 0) {
            return TableUtils.NULL_LEN;
        }
        long auxEntry = auxAddr + VARCHAR_AUX_WIDTH_BYTES * rowNum;
        int raw = Unsafe.getInt(auxEntry);
        if (hasNullFlag(raw)) {
            return TableUtils.NULL_LEN;
        }
        if (hasInlinedFlag(raw)) {
            // inlined string
            return (raw >> HEADER_FLAGS_WIDTH) & INLINED_LENGTH_MASK;
        }
        return (raw >> HEADER_FLAGS_WIDTH) & DATA_LENGTH_MASK;
    }

    /**
     * Reads a UTF-8 value size from a VARCHAR column.
     *
     * @param auxMem auxiliary memory
     * @param rowNum the row number to read
     * @return value size or {@link TableUtils#NULL_LEN} in case of NULL
     */
    public static int getValueSize(MemoryR auxMem, long rowNum) {
        if (rowNum < 0) {
            return TableUtils.NULL_LEN;
        }
        final long auxOffset = VARCHAR_AUX_WIDTH_BYTES * rowNum;
        int raw = auxMem.getInt(auxOffset);
        if (hasNullFlag(raw)) {
            return TableUtils.NULL_LEN;
        }
        if (hasInlinedFlag(raw)) {
            // inlined string
            return (raw >> HEADER_FLAGS_WIDTH) & INLINED_LENGTH_MASK;
        }
        return (raw >> HEADER_FLAGS_WIDTH) & DATA_LENGTH_MASK;
    }

    public static boolean hasInlinedFlag(int auxHeader) {
        return (auxHeader & HEADER_FLAG_INLINED) == HEADER_FLAG_INLINED;
    }

    public static boolean hasNullFlag(int auxHeader) {
        return (auxHeader & VARCHAR_HEADER_FLAG_NULL) == VARCHAR_HEADER_FLAG_NULL;
    }

    @Override
    public void appendNull(MemoryA auxMem, MemoryA dataMem) {
        appendValue(auxMem, dataMem, null);
    }

    @Override
    public long auxRowsToBytes(long rowCount) {
        return VARCHAR_AUX_WIDTH_BYTES * rowCount;
    }

    @Override
    public void configureAuxMemMA(MemoryMA auxMem) {
        // no-op
    }

    @Override
    public void configureAuxMemMA(FilesFacade ff, MemoryMA auxMem, LPSZ fileName, long dataAppendPageSize, int memoryTag, int opts, int madviseOpts) {
        auxMem.of(
                ff,
                fileName,
                dataAppendPageSize,
                -1,
                MemoryTag.MMAP_TABLE_WRITER,
                opts,
                madviseOpts
        );
    }

    @Override
    public void configureAuxMemO3RSS(MemoryARW auxMem) {
        // no-op for varchar
    }

    @Override
    public void configureAuxMemOM(FilesFacade ff, MemoryOM auxMem, long fd, LPSZ fileName, long rowLo, long rowHi, int memoryTag, int opts) {
        auxMem.ofOffset(
                ff,
                fd,
                false,
                fileName,
                VARCHAR_AUX_WIDTH_BYTES * rowLo,
                VARCHAR_AUX_WIDTH_BYTES * rowHi,
                memoryTag,
                opts
        );
    }

    @Override
    public void configureDataMemOM(
            FilesFacade ff,
            MemoryR auxMem,
            MemoryOM dataMem,
            long dataFd,
            LPSZ fileName,
            long rowLo,
            long rowHi,
            int memoryTag,
            int opts
    ) {
        long lo = rowLo > 0 ? getDataOffset(auxMem, VARCHAR_AUX_WIDTH_BYTES * rowLo) : 0;
        long hi = rowHi > 0 ? getDataVectorSize(auxMem, VARCHAR_AUX_WIDTH_BYTES * (rowHi - 1)) : 0;
        dataMem.ofOffset(
                ff,
                dataFd,
                false,
                fileName,
                lo,
                hi,
                memoryTag,
                opts
        );
    }

    @Override
    public long dedupMergeVarColumnSize(long mergeIndexAddr, long mergeIndexCount, long srcDataFixAddr, long srcOooFixAddr) {
        return Vect.dedupMergeVarcharColumnSize(mergeIndexAddr, mergeIndexCount, srcDataFixAddr, srcOooFixAddr);
    }

    @Override
    public int defineBindVariable(BindVariableService service, int index, int columnType, int position) throws SqlException {
        service.setVarchar(index);
        return columnType;
    }

    @Override
    public PhysicalDescriptor.Accessor getAccessor() {
        return PhysicalDescriptor.Accessor.VARCHAR;
    }

    @Override
    public PhysicalDescriptor.Arithmetic getArithmetic() {
        return PhysicalDescriptor.Arithmetic.NONE;
    }

    @Override
    public long getAuxVectorOffset(long row) {
        return VARCHAR_AUX_WIDTH_BYTES * row;
    }

    @Override
    public short[] getImplicitCasts() {
        return IMPLICIT_CASTS;
    }

    @Override
    public PhysicalDescriptor.Movement getMovement() {
        return PhysicalDescriptor.Movement.VAR;
    }

    /**
     * VARCHAR_SLICE, which this driver also serves, has a name of its own.
     */
    @Override
    public String getName(int columnType) {
        return switch (columnType) {
            case ColumnType.VARCHAR -> "VARCHAR";
            case ColumnType.VARCHAR_SLICE -> "VARCHAR_SLICE";
            default -> ColumnType.UNKNOWN_NAME;
        };
    }

    @Override
    public ConstantFunction getNullConstant(int columnType) {
        return VarcharConstant.NULL;
    }

    @Override
    public long getNullLong(int longIndex) {
        return TableUtils.NULL_LEN;
    }

    /**
     * VARCHAR keeps NULL in the aux entry header.
     */
    @Override
    public NullPolicy getNullPolicy() {
        return NullPolicy.SENTINEL;
    }

    @Override
    public int getPgArrayOid() {
        return PgTypeOids.PG_ARR_VARCHAR;
    }

    @Override
    public int getPgOid() {
        return PgTypeOids.PG_VARCHAR;
    }

    @Override
    public int getRelationBits() {
        return 0;
    }

    @Override
    public RelationKind getRelationKind() {
        return RelationKind.TEXT;
    }

    /**
     * VARCHAR; this driver also serves VARCHAR_SLICE, the transient in-memory slice of a varchar.
     */
    @Override
    public ColumnTypeTag getTag() {
        return ColumnTypeTag.VARCHAR;
    }

    @Override
    public char getSignatureChar() {
        return 'ø';
    }

    @Override
    public TypeConstant getTypeConstant(int columnType) {
        return columnType == ColumnType.VARCHAR ? VarcharTypeConstant.INSTANCE : null;
    }

    @Override
    public WireKind getWireKind() {
        return WireKind.VARCHAR;
    }

    @Override
    public boolean isCastTarget(boolean isFromNull) {
        return true;
    }

    /**
     * Always a new instance: {@link VarcharColumn} is not thread-safe, so it is never pooled.
     */
    @Override
    public Function newColumnFunction(int columnIndex, int columnType) {
        return new VarcharColumn(columnIndex);
    }

    @Override
    public long getAuxVectorSize(long storageRowCount) {
        return VARCHAR_AUX_WIDTH_BYTES * storageRowCount;
    }

    @Override
    public long getDataVectorMinEntrySize() {
        return 0;
    }

    @Override
    public long getDataVectorOffset(long auxMemAddr, long row) {
        long auxEntry = auxMemAddr + VARCHAR_AUX_WIDTH_BYTES * row;
        assert Unsafe.getInt(auxEntry) != 0;
        return getDataOffset(auxEntry);
    }

    @Override
    public long getDataVectorSize(long auxMemAddr, long rowLo, long rowHi) {
        if (rowLo > rowHi) {
            return 0;
        }
        if (rowLo > 0) {
            return getDataVectorSizeAt(auxMemAddr, rowHi) - getDataVectorOffset(auxMemAddr, rowLo);
        }
        return getDataVectorSizeAt(auxMemAddr, rowHi);
    }

    @Override
    public long getDataVectorSizeAt(long auxMemAddr, long row) {
        return getDataVectorSize(auxMemAddr + VARCHAR_AUX_WIDTH_BYTES * row);
    }

    @Override
    public long getDataVectorSizeAtFromFd(FilesFacade ff, long auxFd, long row) {
        if (row < 0) {
            return 0;
        }
        final long auxFileOffset = VARCHAR_AUX_WIDTH_BYTES * row;
        final int raw = readInt(ff, auxFd, auxFileOffset);
        final int offsetLo = readInt(ff, auxFd, auxFileOffset + 8L);
        final int offsetHi = readInt(ff, auxFd, auxFileOffset + 12L);
        final long dataOffset = Numbers.encodeLowHighInts(offsetLo, offsetHi) >>> 16;
        if (hasNullOrInlinedFlag(raw)) {
            return dataOffset;
        }
        // Torn-write guard: a split entry's data offset must be >= the previous row's data end
        // (data offsets are monotonic). A torn/un-flushed aux entry leaves offset 0 while the
        // previous row's data end is non-zero. Computed from a single direct read of the previous
        // entry (no recursion).
        if (row > 0) {
            final long prevDataVectorSize = dataVectorEndAtFromFd(ff, auxFd, row - 1);
            if (dataOffset < prevDataVectorSize) {
                throw CairoException.critical(0)
                        .put("Invalid data offset read from varchar aux file, possible torn write [auxFd=").put(auxFd)
                        .put(", row=").put(row).put(", dataOffset=").put(dataOffset)
                        .put(", prevDataVectorSize=").put(prevDataVectorSize)
                        .put(", fileSize=").put(ff.length(auxFd)).put(']');
            }
        }
        return dataOffset + ((raw >> HEADER_FLAGS_WIDTH) & DATA_LENGTH_MASK);
    }

    // Reads the data-vector end (offset+size, or offset for null/inlined) of one aux entry from the fd.
    // Non-recursive; one entry only.
    private static long dataVectorEndAtFromFd(FilesFacade ff, long auxFd, long row) {
        final long auxFileOffset = VARCHAR_AUX_WIDTH_BYTES * row;
        final int raw = readInt(ff, auxFd, auxFileOffset);
        final int offsetLo = readInt(ff, auxFd, auxFileOffset + 8L);
        final int offsetHi = readInt(ff, auxFd, auxFileOffset + 12L);
        final long dataOffset = Numbers.encodeLowHighInts(offsetLo, offsetHi) >>> 16;
        if (hasNullOrInlinedFlag(raw)) {
            return dataOffset;
        }
        return dataOffset + ((raw >> HEADER_FLAGS_WIDTH) & DATA_LENGTH_MASK);
    }

    @Override
    public long getMinAuxVectorSize() {
        return 0;
    }

    @Override
    public boolean isSparseDataVector(long auxMemAddr, long dataMemAddr, long rowCount) {
        long lastSizeInDataVector = 0;
        for (int row = 0; row < rowCount; row++) {
            long offset = getDataVectorOffset(auxMemAddr, row);
            if (offset != lastSizeInDataVector) {
                // Swiss cheese hole in var col file
                return true;
            }
            lastSizeInDataVector = getDataVectorSizeAt(auxMemAddr, row);
        }
        return false;
    }

    @Override
    public long mergeShuffleColumnFromManyAddresses(
            long indexFormat,
            long primaryAddressList,
            long secondaryAddressList,
            long outPrimaryAddress,
            long outSecondaryAddress,
            long mergeIndex,
            long destDataOffset,
            long destDataSize
    ) {
        return Vect.mergeShuffleVarcharColumnFromManyAddresses(
                indexFormat,
                primaryAddressList,
                secondaryAddressList,
                outPrimaryAddress,
                outSecondaryAddress,
                mergeIndex,
                destDataOffset,
                destDataSize
        );
    }

    @Override
    public void o3ColumnMerge(
            long timestampMergeIndexAddr,
            long timestampMergeIndexCount,
            long srcAuxAddr1,
            long srcDataAddr1,
            long srcAuxAddr2,
            long srcDataAddr2,
            long dstAuxAddr,
            long dstDataAddr,
            long dstDataOffset
    ) {
        Vect.oooMergeCopyVarcharColumn(
                timestampMergeIndexAddr,
                timestampMergeIndexCount,
                srcAuxAddr1,
                srcDataAddr1,
                srcAuxAddr2,
                srcDataAddr2,
                dstAuxAddr,
                dstDataAddr,
                dstDataOffset
        );
    }

    @Override
    public void o3ColumnMergeWithTop(
            long timestampMergeIndexAddr,
            long timestampMergeIndexCount,
            long srcDataTop,
            long srcAuxAddr1,
            long srcDataAddr1,
            long srcAuxAddr2,
            long srcDataAddr2,
            long dstAuxAddr,
            long dstDataAddr,
            long dstDataOffset
    ) {
        Vect.oooMergeCopyVarcharColumnWithTop(
                timestampMergeIndexAddr,
                timestampMergeIndexCount,
                srcDataTop,
                srcAuxAddr1,
                srcDataAddr1,
                srcAuxAddr2,
                srcDataAddr2,
                dstAuxAddr,
                dstDataAddr,
                dstDataOffset
        );
    }

    @Override
    public void o3copyAuxVector(FilesFacade ff, long srcAddr, long srcLo, long srcHi, long dstAddr, long dstFileOffset, long dstFd, boolean mixedIOFlag) {
        O3CopyJob.copyFixedSizeCol(ff, srcAddr, srcLo, srcHi, dstAddr, dstFileOffset, dstFd, VARCHAR_AUX_SHL, mixedIOFlag);
    }

    @Override
    public void o3sort(
            long sortedTimestampsAddr,
            long sortedTimestampsRowCount,
            MemoryCR srcDataMem,
            MemoryCR srcAuxMem,
            MemoryCARW dstDataMem,
            MemoryCARW dstAuxMem
    ) {
        // ensure we have enough memory allocated
        final long srcDataAddr = srcDataMem.addressOf(0);
        final long srcAuxAddr = srcAuxMem.addressOf(0);
        // exclude the trailing offset from shuffling
        final long tgtAuxAddr = dstAuxMem.resize(getAuxVectorSize(sortedTimestampsRowCount));
        final long tgtDataAddr = dstDataMem.resize(getDataVectorSizeAt(srcAuxAddr, sortedTimestampsRowCount - 1));

        assert srcAuxAddr != 0;
        assert tgtAuxAddr != 0;

        // add max offset so that we do not have conditionals inside loop
        final long offset = Vect.sortVarcharColumn(
                sortedTimestampsAddr,
                sortedTimestampsRowCount,
                srcDataAddr,
                srcAuxAddr,
                tgtDataAddr,
                tgtAuxAddr
        );
        dstDataMem.jumpTo(offset);
        dstAuxMem.jumpTo(VARCHAR_AUX_WIDTH_BYTES * sortedTimestampsRowCount);
    }

    @Override
    public void rewindAppendPosition(long pos, MemoryMA auxMem, MemoryMA dataMem) {
        // The data vector goes back to where the row starts in it, so that the bytes of the cancelled row do not
        // stay in the file between the rows: the aux entry of the row holds that offset when the row wrote it, and
        // the end of the entry before it does otherwise.
        final long auxOffset = getAuxVectorOffset(pos);
        final long dataOffset;
        if (auxMem.getAppendOffset() > auxOffset) {
            // a jump back, to the page that holds the entry the row wrote
            auxMem.jumpTo(auxOffset);
            dataOffset = getDataOffset(auxMem.getAppendAddress());
        } else if (pos > 0) {
            // The row wrote no aux entry, but a put that failed can still have written data. Read the entry before
            // without jumping into auxMem: it can sit unmapped after a partition-switch cancel or at a page end.
            assert auxMem.getAppendOffset() == auxOffset;
            final long entryAddr = auxMem.map(auxOffset - VARCHAR_AUX_WIDTH_BYTES, VARCHAR_AUX_WIDTH_BYTES);
            dataOffset = entryAddr != 0
                    ? getDataVectorSize(entryAddr)
                    : getDataVectorSizeAtFromFd(auxMem.getFilesFacade(), auxMem.getFd(), pos - 1);
        } else {
            // the first row of the column
            assert auxMem.getAppendOffset() == 0;
            dataOffset = 0;
        }
        if (dataMem.getAppendOffset() != dataOffset) {
            dataMem.jumpTo(dataOffset);
        }
    }

    @Override
    public long setAppendAuxMemAppendPosition(MemoryMA auxMem, MemoryMA dataMem, int columnType, long rowCount) {
        if (rowCount > 0) {
            auxMem.jumpTo(VARCHAR_AUX_WIDTH_BYTES * (rowCount - HEADER_FLAG_INLINED));
            final long dataMemOffset = getDataVectorSize(auxMem.getAppendAddress());
            // Jump to the end of file to correctly trim the file
            auxMem.jumpTo(VARCHAR_AUX_WIDTH_BYTES * rowCount);
            return dataMemOffset;
        }
        auxMem.jumpTo(0);
        return 0;
    }

    @Override
    public long setAppendPosition(long pos, MemoryMA auxMem, MemoryMA dataMem) {
        if (pos > 0) {
            // Crash-consistency guard. Reopen places the append cursor from the data
            // offset in bytes 8-15 of the last aux entry, written after the row's data. A
            // torn entry can leave that offset zeroed under a valid-looking header, and
            // the next append would overwrite committed rows. Data offsets are monotonic,
            // so a last row that starts before the previous row's data end proves the aux
            // vector is damaged, and the open fails. This O(1) check catches one torn
            // entry, not a whole unflushed aux page (zeroed entries compare 0 < 0), which
            // nosync may lose on power loss by design.
            // Read entry[pos-2]'s data end first, while its page is mapped: the paged aux
            // memory (MemoryPMARImpl) would otherwise touch an unmapped page whenever
            // (pos-1)*WIDTH lands on a page boundary.
            long prevDataVectorSize = -1;
            if (pos > 1) {
                auxMem.jumpTo(getAuxVectorOffset(pos - 2));
                prevDataVectorSize = getDataVectorSize(auxMem.getAppendAddress());
            }

            // first we need to calculate already used space. both data and aux vectors.
            long auxVectorOffset = getAuxVectorOffset(pos - 1); // the last entry we are NOT overwriting
            auxMem.jumpTo(auxVectorOffset);
            long auxEntryPtr = auxMem.getAppendAddress();

            long dataVectorSize = getDataVectorSize(auxEntryPtr);

            if (prevDataVectorSize != -1) {
                long lastDataOffset = getDataOffset(auxEntryPtr);
                if (lastDataOffset < prevDataVectorSize) {
                    throw CairoException.critical(0)
                            .put("varchar aux vector is damaged, possible torn write on the last entry [pos=").put(pos)
                            .put(", lastDataOffset=").put(lastDataOffset)
                            .put(", prevDataVectorSize=").put(prevDataVectorSize)
                            .put(']');
                }
            }

            long auxVectorSize = getAuxVectorSize(pos);
            long totalDataSizeBytes = dataVectorSize + auxVectorSize;

            auxVectorOffset = getAuxVectorOffset(pos); // the entry we are about to overwrite with the next append
            // Jump to the end of file to correctly trim the file
            auxMem.jumpTo(auxVectorOffset);
            dataMem.jumpTo(dataVectorSize);
            return totalDataSizeBytes;
        }

        dataMem.jumpTo(0);
        auxMem.jumpTo(0);
        return 0;
    }

    @Override
    public void setDataVectorEntriesToNull(long dataMemAddr, long rowCount) {
        // this is a no-op, NULLs do not occupy space in the data vector
    }

    @Override
    public void setFullAuxVectorNull(long auxMemAddr, long rowCount) {
        // varchar vector does not have suffix
        Vect.setVarcharColumnNullRefs(auxMemAddr, 0, rowCount);
    }

    @Override
    public void setPartAuxVectorNull(long auxMemAddr, long initialOffset, long columnTop) {
        Vect.setVarcharColumnNullRefs(auxMemAddr, initialOffset, columnTop);
    }

    @Override
    public void shiftCopyAuxVector(long shift, long srcAddr, long srcLo, long srcHi, long dstAddr, long dstAddrSize) {
        // +1 since srcHi is inclusive
        assert (srcHi - srcLo + 1) * VARCHAR_AUX_WIDTH_BYTES <= dstAddrSize;
        Vect.shiftCopyVarcharColumnAux(shift, srcAddr, srcLo, srcHi, dstAddr);
    }

    private static long getDataOffset(long auxEntry) {
        return Unsafe.getLong(auxEntry + Long.BYTES) >>> 16;
    }

    private static long getDataOffset(MemoryR auxMem, long offset) {
        return auxMem.getLong(offset + 8L) >>> 16;
    }

    private static long getDataVectorSize(long auxEntry) {
        final int raw = Unsafe.getInt(auxEntry);
        assert raw != 0;
        final long dataOffset = getDataOffset(auxEntry);
        if (hasNullOrInlinedFlag(raw)) {
            return dataOffset;
        }
        // size of the string at this offset
        final int size = (raw >> HEADER_FLAGS_WIDTH) & DATA_LENGTH_MASK;
        assert size > VARCHAR_MAX_BYTES_FULLY_INLINED : String.format("size %,d <= %d, dataOffset %,d",
                size, VARCHAR_MAX_BYTES_FULLY_INLINED, dataOffset);

        return dataOffset + size;
    }

    private static boolean hasAsciiFlag(int auxHeader) {
        return (auxHeader & HEADER_FLAG_ASCII) == HEADER_FLAG_ASCII;
    }

    private static boolean hasNullOrInlinedFlag(int auxHeader) {
        return (auxHeader & (VARCHAR_HEADER_FLAG_NULL | HEADER_FLAG_INLINED)) != 0;
    }

    private static boolean isAscii(int header) {
        // ASCII flag is signaled with the highest bit
        return (header & Integer.MIN_VALUE) != 0;
    }

    private static boolean isNull(int header) {
        return header == TableUtils.NULL_LEN;
    }

    private static int readInt(FilesFacade ff, long fd, long offset) {
        long res = ff.readIntAsUnsignedLong(fd, offset);
        if (res < 0) {
            throw CairoException.critical(ff.errno())
                    .put("Invalid data read from varchar aux file [fd=").put(fd)
                    .put(", offset=").put(offset)
                    .put(", fileSize=").put(ff.length(fd))
                    .put(", result=").put(res)
                    .put(']');
        }
        return Numbers.decodeLowInt(res);
    }

    private static int size(int header) {
        return header & Integer.MAX_VALUE;
    }
}
