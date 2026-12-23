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
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.arr.ArrayTypeDriver;
import io.questdb.cairo.arr.BorrowedArray;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.std.DirectIntList;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8SplitString;
import org.jetbrains.annotations.Nullable;

public final class ColumnView {
    public static final int LAYOUT_ABSENT = 0;
    public static final int LAYOUT_ARRAY = 1;
    public static final int LAYOUT_BINARY = 2;
    public static final int LAYOUT_FIXED = 3;
    public static final int LAYOUT_STRING = 4;
    public static final int LAYOUT_VARCHAR = 5;
    public static final int LAYOUT_VARCHAR_SLICE = 6;
    // the key of a descending identity mapping among the mappings a selection composes, see #selectMapping
    private static final long DESCENDING_KEY = 1L << 32;
    // the reserved word of an array aux entry, after its offset and size
    private static final int ROW_ARRAY_TYPE_OFFSET = Long.BYTES + Integer.BYTES;
    boolean jitIneligible;
    boolean isNativePage;
    private long auxAddress;
    private long auxSize;
    private long dataAddress;
    // the owners of the value buffers and of the mapping, null for storage that outlives the execution's batches
    private @Nullable BufferOwner dataOwner;
    private long dataSize;
    private int errorCount;
    // the records of the cells that hold an error, by physical row, see NativeExpressions#CELL_ERROR_SIZE
    private long errors;
    private int identityStart;
    private boolean hasRowArrayTypes;
    private int identityStep = 1;
    private long indexAddress;
    private int layout;
    private @Nullable BufferOwner mappingOwner;
    private BatchView recordFields;
    private BatchCopier recordCopier;
    private SymbolTable symbolTable;
    // the owner whose storage keeps the dictionary of a SYMBOL column valid beyond the execution, null for a dictionary
    // that lives only as long as the execution
    private @Nullable BufferOwner symbolOwner;

    public static int layoutOf(int type, boolean isDecoded) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.VARCHAR -> isDecoded ? LAYOUT_VARCHAR_SLICE : LAYOUT_VARCHAR;
            case ColumnType.STRING, ColumnType.ARRAY_STRING -> LAYOUT_STRING;
            case ColumnType.BINARY -> LAYOUT_BINARY;
            case ColumnType.ARRAY -> LAYOUT_ARRAY;
            // a regclass or a regprocedure names a type a cast reads, whose values no writer of a row writes
            case ColumnType.NULL, ColumnType.REGCLASS, ColumnType.REGPROCEDURE -> LAYOUT_ABSENT;
            default -> LAYOUT_FIXED;
        };
    }

    public void copyFrom(ColumnView that) {
        dataOwner = that.dataOwner;
        mappingOwner = that.mappingOwner;
        errorCount = that.errorCount;
        errors = that.errors;
        jitIneligible = that.jitIneligible;
        isNativePage = that.isNativePage;
        hasRowArrayTypes = that.hasRowArrayTypes;
        layout = that.layout;
        recordFields = that.recordFields;
        recordCopier = that.recordCopier;
        dataAddress = that.dataAddress;
        dataSize = that.dataSize;
        auxAddress = that.auxAddress;
        auxSize = that.auxSize;
        identityStart = that.identityStart;
        identityStep = that.identityStep;
        indexAddress = that.indexAddress;
        symbolTable = that.symbolTable;
        symbolOwner = that.symbolOwner;
    }

    /**
     * Copies {@code that} from its row {@code rowLo} on.
     */
    public void copyFrom(ColumnView that, int rowLo) {
        copyFrom(that);
        skipRows(rowLo);
    }

    /** Moves the first row of the current mapping forward by the given number of rows. */
    void skipRows(int rowLo) {
        if (indexAddress == 0) {
            identityStart += identityStep * rowLo;
        } else {
            indexAddress += (long) rowLo << 2;
        }
    }

    long contiguousAddress(int shift) {
        return layout == LAYOUT_FIXED && dataAddress != 0 && isIdentity() && identityStart >= 0 && identityStep == 1 && errorCount == 0
                ? dataAddress + ((long) identityStart << shift) : 0;
    }

    public long getAuxAddress() {
        return auxAddress;
    }

    public long getAuxSize() {
        return auxSize;
    }

    public long getDataAddress() {
        return dataAddress;
    }

    /**
     * The owner of the value buffers, or null when they outlive the execution's batches.
     */
    public @Nullable BufferOwner getDataOwner() {
        return dataOwner;
    }

    public long getDataSize() {
        return dataSize;
    }

    public int getIdentityStart() {
        return identityStart;
    }

    /**
     * The physical stride of an unindexed column: 1 forward, -1 backward, or 0 for a repeated value.
     */
    public int getIdentityStep() {
        return identityStep;
    }

    public long getIndexAddress() {
        return indexAddress;
    }

    public int getLayout() {
        return layout;
    }

    public SymbolTable getSymbolTable() {
        return symbolTable;
    }

    /**
     * Whether the reserved word of each array aux entry holds the type of its value, as {@link ColumnBuffer} stores
     * it for a computed column whose declared type leaves the dimensions open, as an array bind variable's does
     * until it is bound. The type is 0 for a NULL value.
     */
    public boolean hasRowArrayTypes() {
        return hasRowArrayTypes;
    }

    boolean hasRowErrors() {
        return errorCount > 0;
    }

    boolean isJitIneligible() {
        return jitIneligible || errorCount > 0;
    }

    public boolean isNativePage() {
        return isNativePage;
    }

    /**
     * Returns a pin on the value buffers of a column that reads them in place, or null when the column maps its rows,
     * since the pin does not keep the mapping, or when the lifetime of the buffers cannot be extended.
     */
    public @Nullable QuietCloseable retainData() {
        return indexAddress == 0 && dataOwner != null ? dataOwner.pin() : null;
    }

    /**
     * Pins the value buffers as {@link #retainData()} does, without an object for the pin, and returns their owner, whose
     * pin the caller ends with {@link BufferOwner#unpin}, or null.
     */
    public @Nullable BufferOwner tryPinData() {
        return indexAddress == 0 && dataOwner != null && dataOwner.tryPin() ? dataOwner : null;
    }

    /**
     * Returns a pin that keeps the dictionary of a SYMBOL column valid for a reader outside the execution, or null when
     * the dictionary lives only as long as the execution.
     */
    @Nullable QuietCloseable retainSymbols() {
        return symbolOwner != null ? symbolOwner.pin() : null;
    }

    public boolean isConstant() {
        return indexAddress == 0 && identityStep == 0;
    }

    public boolean isIdentity() {
        return indexAddress == 0;
    }

    public void mapConstant() {
        mapIdentity(0, 0);
    }

    public void mapIdentity(int start) {
        mapIdentity(start, 1);
    }

    public void mapIdentity(int start, int step) {
        assert step >= -1 && step <= 1;
        identityStart = start;
        identityStep = step;
        mappingOwner = null;
        indexAddress = 0;
    }

    /**
     * Binds a physical mapping that a producer outside the batch operators supplies and owns: a batch that reads it
     * cannot outlive the producer's next write of it.
     */
    public void mapIndexed(DirectIntList mapping, int rowCount, int physicalRowCount) {
        checkIndexes(mapping, rowCount, physicalRowCount);
        if (rowCount == 0) {
            mapIdentity(0);
        } else {
            mapIndexed(mapping.getAddress());
        }
    }

    static void checkIndexes(DirectIntList mapping, int rowCount, int physicalRowCount) {
        if (rowCount != mapping.size() || physicalRowCount < 0) {
            throw CairoException.nonCritical().put("invalid batch mapping length [rows=").put(rowCount)
                    .put(", indexes=").put(mapping.size()).put(", physicalRows=").put(physicalRowCount).put(']');
        }
        for (int i = 0; i < rowCount; i++) {
            checkIndex(mapping.get(i), physicalRowCount);
        }
    }

    static void checkIndex(int index, int physicalRowCount) {
        if (index < 0 || index >= physicalRowCount) {
            throw CairoException.nonCritical().put("batch row index out of bounds [index=").put(index)
                    .put(", physicalRows=").put(physicalRowCount).put(']');
        }
    }

    /**
     * Attaches a row mapping of a view, whose producer has already bounded its rows, with its owner when the view
     * publishes.
     */
    void mapIndexed(BatchMapping mapping) {
        mapIndexed(mapping.getAddress(), mapping.allocation);
    }

    /** Attaches a slice of an index vector whose producer has already bounded its rows. */
    void mapIndexed(long indexAddress) {
        mapIndexed(indexAddress, null);
    }

    /** Attaches a slice of an index vector that {@code owner} holds, whose producer has already bounded its rows. */
    void mapIndexed(long indexAddress, @Nullable BufferOwner owner) {
        assert indexAddress != 0;
        this.indexAddress = indexAddress;
        mappingOwner = owner;
        identityStart = 0;
        identityStep = 1;
    }

    public void of(int layout, long dataAddress, long dataSize, long auxAddress, long auxSize, SymbolTable symbolTable) {
        this.dataOwner = null;
        this.errorCount = 0;
        this.errors = 0;
        this.jitIneligible = false;
        this.isNativePage = false;
        this.hasRowArrayTypes = false;
        this.layout = layout;
        recordFields = null;
        recordCopier = null;
        this.dataAddress = dataAddress;
        this.dataSize = dataSize;
        this.auxAddress = auxAddress;
        this.auxSize = auxSize;
        this.symbolTable = symbolTable;
        this.symbolOwner = null;
    }

    /**
     * Reads the values of an output of the Rust engine, which describes it at {@code address}, see
     * {@link NativeExpressions}, for {@code rowCount} rows.
     */
    void ofOutput(long address, int rowCount, @Nullable SymbolTable symbolTable) {
        of(
                Unsafe.getInt(address + NativeExpressions.OUTPUT_DESC_LAYOUT_OFFSET),
                Unsafe.getLong(address + NativeExpressions.OUTPUT_DESC_DATA_OFFSET),
                Unsafe.getLong(address + NativeExpressions.OUTPUT_DESC_DATA_SIZE_OFFSET),
                Unsafe.getLong(address + NativeExpressions.OUTPUT_DESC_AUX_OFFSET),
                Unsafe.getLong(address + NativeExpressions.OUTPUT_DESC_AUX_SIZE_OFFSET),
                symbolTable
        );
        if (rowCount != 1 && Unsafe.getInt(address + NativeExpressions.OUTPUT_DESC_ROWS_OFFSET) == 1) {
            mapConstant();
        } else {
            mapIdentity(0);
        }
        errors = Unsafe.getLong(address + NativeExpressions.OUTPUT_DESC_ERRORS_OFFSET);
        errorCount = (int) Unsafe.getLong(address + NativeExpressions.OUTPUT_DESC_ERROR_COUNT_OFFSET);
    }

    BatchCopier getRecordCopier() {
        return recordCopier;
    }

    BatchView getRecordFields() {
        return recordFields;
    }

    void ofRecords(BatchView fields, BatchCopier copier, long rowIndexes, long rowIndexesSize) {
        of(LAYOUT_FIXED, rowIndexes, rowIndexesSize, 0, 0, null);
        recordFields = fields;
        recordCopier = copier;
        mapIdentity(0);
    }

    public void ofAbsent() {
        of(LAYOUT_ABSENT, 0, 0, 0, 0, null);
        mapIdentity(0);
    }

    /**
     * The address of the value of {@code row} in a column of values of {@code 1 << shift} bytes, or 0 for an absent
     * column, whose values are NULL.
     */
    long fixedAddress(int row, int shift) {
        return layout == LAYOUT_ABSENT ? 0 : dataAddress + (physicalRow(row) << shift);
    }

    int recordIndex(int row) {
        final long physical = physicalRow(row);
        if (recordFields == null) {
            return -1;
        }
        return dataAddress == 0 ? (int) physical : Unsafe.getInt(dataAddress + (physical << 2));
    }

    public long physicalRow(int row) {
        final long physicalRow = mappedRow(row);
        if (errorCount > 0) {
            final long error = findError(physicalRow);
            if (error != 0) {
                throw NativeExpressions.cellError(error);
            }
        }
        return physicalRow;
    }

    /**
     * The physical row of {@code row}, without raising its row error: for a reader that keeps the row and leaves the
     * error to whoever reads its value.
     */
    long mappedRow(int row) {
        return indexAddress == 0 ? identityStart + (long) identityStep * row : Unsafe.getInt(indexAddress + ((long) row << 2));
    }

    /**
     * Writes the descriptor of the column, whose values are of {@code type}, at {@code address}, see
     * {@link NativeExpressions}: its storage and its row mapping, which the Rust engine reads in place, and its errors.
     */
    void describe(long address, int type) {
        Unsafe.putInt(address + NativeExpressions.COLUMN_DESC_LAYOUT_OFFSET, layout);
        Unsafe.putInt(address + NativeExpressions.COLUMN_DESC_TYPE_OFFSET, type);
        Unsafe.putLong(address + NativeExpressions.COLUMN_DESC_DATA_OFFSET, dataAddress);
        Unsafe.putLong(address + NativeExpressions.COLUMN_DESC_DATA_SIZE_OFFSET, dataSize);
        Unsafe.putLong(address + NativeExpressions.COLUMN_DESC_AUX_OFFSET, auxAddress);
        Unsafe.putLong(address + NativeExpressions.COLUMN_DESC_AUX_SIZE_OFFSET, auxSize);
        Unsafe.putLong(address + NativeExpressions.COLUMN_DESC_INDEX_OFFSET, indexAddress);
        Unsafe.putInt(address + NativeExpressions.COLUMN_DESC_IDENTITY_START_OFFSET, identityStart);
        Unsafe.putInt(address + NativeExpressions.COLUMN_DESC_IDENTITY_STEP_OFFSET, identityStep);
        Unsafe.putLong(address + NativeExpressions.COLUMN_DESC_ERRORS_OFFSET, errors);
        Unsafe.putLong(address + NativeExpressions.COLUMN_DESC_ERROR_COUNT_OFFSET, errorCount);
        Unsafe.putLong(address + NativeExpressions.COLUMN_DESC_SYMBOLS_OFFSET, 0);
    }

    /**
     * The address of the error of {@code row}, which its owner keeps as long as the values of the column, or 0.
     */
    long errorAddress(int row) {
        return errorCount > 0 ? findError(mappedRow(row)) : 0;
    }

    /**
     * Whether reading the value of {@code row} raises an error.
     */
    boolean hasRowError(int row) {
        return errorAddress(row) != 0;
    }

    int physicalRunLength(int row, int hi, long first) {
        if (isIdentity() && !hasRowErrors()) {
            return identityStep == 1 ? hi - row : 1;
        }
        int length = 1;
        while (row + length < hi && physicalRow(row + length) == first + length) {
            length++;
        }
        return length;
    }

    BorrowedArray arrayAt(int row, int columnType, BorrowedArray array) {
        if (layout == LAYOUT_ABSENT) {
            array.ofNull();
            return array;
        }
        final long physicalRow = physicalRow(row);
        final int rowType = hasRowArrayTypes
                ? Unsafe.getInt(auxAddress + ArrayTypeDriver.getAuxVectorOffsetStatic(physicalRow) + ROW_ARRAY_TYPE_OFFSET)
                : 0;
        return array.of(
                rowType != 0 ? rowType : columnType,
                auxAddress,
                auxAddress + auxSize,
                dataAddress,
                dataAddress + dataSize,
                physicalRow
        );
    }

    long variableAddress(int row) {
        return dataAddress + Unsafe.getLong(auxAddress + (physicalRow(row) << 3));
    }

    Utf8Sequence varchar(int row, Utf8SplitString view) {
        return layout == LAYOUT_VARCHAR_SLICE
                ? VarcharTypeDriver.getSliceValue(auxAddress, physicalRow(row), view)
                : VarcharTypeDriver.getSplitValue(auxAddress, auxAddress + auxSize, dataAddress, dataAddress + dataSize, physicalRow(row), view);
    }

    boolean canRetain() {
        return errorCount == 0 && recordFields == null && (indexAddress == 0 || mappingOwner != null)
                && (dataOwner != null || (auxAddress | dataAddress) == 0);
    }

    void retain(BatchLease lease) {
        // a batch that outlives its call reads a mapping only through its owner: an operator's own list changes under it
        assert indexAddress == 0 || mappingOwner != null : "published mapping without an owner";
        lease.retain(dataOwner);
        lease.retain(mappingOwner);
    }

    /**
     * Maps the rows of the column to its rows that {@code selection} names, in order: the selection itself for an
     * identity column, otherwise a composed mapping in the index list of {@code output} from {@code firstSlot} on that
     * the columns of one mapping share, which {@code mappingKeys}, cleared by the caller for each selection, tells apart.
     */
    void selectMapping(BatchMapping selection, BatchView output, LongList mappingKeys, int firstSlot) {
        if (isConstant()) {
            return;
        }
        final long key = !isIdentity() ? -indexAddress : identityStep == 1 ? identityStart : DESCENDING_KEY + identityStart;
        if (key == 0) {
            mapIndexed(selection);
            return;
        }
        int slot = mappingKeys.indexOf(key);
        if (slot >= 0) {
            mapIndexed(output.getIntList(slot + firstSlot));
            return;
        }
        slot = mappingKeys.size();
        mappingKeys.add(key);
        final BatchMapping mapping = output.getIntList(slot + firstSlot);
        mapping.clear();
        final long selectionAddress = selection.getAddress();
        final int selected = (int) selection.size();
        if (mapping.getCapacity() < selected) {
            mapping.setCapacity(selected);
        }
        if (isIdentity()) {
            for (int i = 0; i < selected; i++) {
                mapping.add(identityStart + identityStep * Unsafe.getInt(selectionAddress + ((long) i << 2)));
            }
        } else {
            for (int i = 0; i < selected; i++) {
                mapping.add(Unsafe.getInt(indexAddress + ((long) Unsafe.getInt(selectionAddress + ((long) i << 2)) << 2)));
            }
        }
        mapIndexed(mapping);
    }

    void setDataOwner(@Nullable BufferOwner owner) {
        dataOwner = owner;
    }

    void setErrors(@Nullable CellErrors errors) {
        this.errorCount = errors != null ? errors.getCount() : 0;
        this.errors = errors != null ? errors.getRecords() : 0;
    }

    public void setHasRowArrayTypes(boolean hasRowArrayTypes) {
        this.hasRowArrayTypes = hasRowArrayTypes;
    }

    /**
     * Binds another view of the dictionary of the column, such as the view of its consumer.
     */
    public void setSymbolTable(SymbolTable symbolTable) {
        this.symbolTable = symbolTable;
    }

    void setSymbolOwner(@Nullable BufferOwner owner) {
        symbolOwner = owner;
    }

    @Nullable BufferOwner getSymbolOwner() {
        return symbolOwner;
    }

    /** The address of the error of the cell at {@code physicalRow} of the column's storage, or 0. */
    private long findError(long physicalRow) {
        int lo = 0;
        int hi = errorCount - 1;
        while (lo <= hi) {
            final int mid = (lo + hi) >>> 1;
            final long error = errors + (long) mid * NativeExpressions.CELL_ERROR_SIZE;
            final int row = Unsafe.getInt(error + NativeExpressions.CELL_ERROR_ROW_OFFSET);
            if (row == physicalRow) {
                return error;
            }
            if (row < physicalRow) {
                lo = mid + 1;
            } else {
                hi = mid - 1;
            }
        }
        return 0;
    }
}
