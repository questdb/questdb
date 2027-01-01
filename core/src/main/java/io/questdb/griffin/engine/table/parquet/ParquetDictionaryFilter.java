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

package io.questdb.griffin.engine.table.parquet;

import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Os;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * Tests the conjuncts of a filter that read one column on the dictionary of that column in a row group, for one driver
 * of an execution: a conjunct evaluates once for each entry of the dictionary, and the encoded indexes of the rows tell
 * which of them it keeps, without the values of the column. Pages whose rows no entry can keep do not decompress, and
 * are not read of a file that is not mapped. The dictionary of a row group serves all the claims of its rows, and what a
 * test decompresses serves the decodes of the rows it leaves, see {@link ParquetDecodeProgress}.
 * <p>
 * A test leaves the rows that no conjunct drops, and the conjuncts that hold for all of those. The others are left to the
 * evaluation of the rows: those whose column has no dictionary, or pages of values beside the pages of indexes, and
 * those that fail for a row. What a test holds is charged to the query, and when the memory of the query does not suffice,
 * the filter lets go of it and leaves every row to the evaluation from then on.
 */
public final class ParquetDictionaryFilter implements QuietCloseable {
    /**
     * The index in the file of a column that the file lacks, whose rows are NULL, see {@link #addColumn}.
     */
    public static final int COLUMN_ABSENT = -1;
    /**
     * The index in the file of a column whose pages do not tell the values that the filter reads, see
     * {@link #addColumn}.
     */
    public static final int COLUMN_UNUSABLE = -2;
    // the fields of the last test, which the native filter begins with
    private static final long KEPT_ROWS_OFFSET = 0;
    private static final long KEPT_ROW_COUNT_OFFSET = KEPT_ROWS_OFFSET + Long.BYTES;
    private static final long KEPT_RUN_COUNT_OFFSET = KEPT_ROW_COUNT_OFFSET + Long.BYTES;
    private static final long PROVEN_OFFSET = KEPT_RUN_COUNT_OFFSET + Long.BYTES;
    private static final long IS_DECIDED_OFFSET = PROVEN_OFFSET + Long.BYTES;
    private static final long DISCARDED_COLUMNS_OFFSET = IS_DECIDED_OFFSET + Long.BYTES;
    // [parquet_column_index, column_type] pairs of the columns of the scan
    private final DirectIntList columns;
    // one bit per scan column: set when a stage after the filter reads the column; empty means every column
    private final DirectLongList consumedBits;
    // [column | (sqlType << 32), rfNativeHandle] pairs for runtime-filter dictionary filtering
    private final DirectLongList rfFilters;
    private long ptr;

    public ParquetDictionaryFilter(@Nullable MemoryTracker memoryTracker) {
        columns = new DirectIntList(16, MemoryTag.NATIVE_DEFAULT, true);
        columns.setMemoryTracker(memoryTracker);
        consumedBits = new DirectLongList(1, MemoryTag.NATIVE_DEFAULT, true);
        consumedBits.setMemoryTracker(memoryTracker);
        rfFilters = new DirectLongList(4, MemoryTag.NATIVE_DEFAULT, true);
        rfFilters.setMemoryTracker(memoryTracker);
        try {
            ptr = create(Unsafe.getNativeAllocator(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, memoryTracker));
        } catch (Throwable th) {
            Misc.free(rfFilters, th);
            Misc.free(consumedBits, th);
            Misc.free(columns, th);
            throw th;
        }
    }

    public void addRfFilter(int scanColumn, int sqlType, long rfNativeHandle) {
        rfFilters.reopen();
        rfFilters.add((scanColumn & 0xFFFF_FFFFL) | ((long) sqlType << 32));
        rfFilters.add(rfNativeHandle);
    }

    public void clearRfFilters() {
        rfFilters.clear();
    }

    public int getRfFilterCount() {
        return (int) (rfFilters.size() >>> 1);
    }

    /**
     * Adds the next column of the scan: its index in the file, {@link #COLUMN_ABSENT} or {@link #COLUMN_UNUSABLE}, and
     * the type a decode gives its values.
     */
    public void addColumn(int parquetIndex, int columnType) {
        columns.reopen();
        columns.add(parquetIndex);
        columns.add(columnType);
    }

    public void clearColumns() {
        columns.clear();
        consumedBits.clear();
    }

    DirectIntList getColumns() {
        return columns;
    }

    /**
     * Marks which of the first {@code columnCount} scan columns are read by stages after the filter, or leaves all
     * marked consumed when {@code consumedColumns} is null.
     */
    public void setConsumedColumns(@Nullable IntHashSet consumedColumns, int columnCount) {
        consumedBits.clear();
        if (consumedColumns == null || columnCount <= 0) {
            return;
        }
        final int words = (columnCount + 63) >>> 6;
        consumedBits.reopen();
        consumedBits.setCapacity(words);
        consumedBits.zero();
        consumedBits.setPos(words);
        for (int i = 0; i < columnCount; i++) {
            if (consumedColumns.contains(i)) {
                final int wordIdx = i >>> 6;
                consumedBits.set(wordIdx, consumedBits.get(wordIdx) | (1L << (i & 63)));
            }
        }
    }

    @Override
    public void close() {
        Misc.free(rfFilters);
        Misc.free(consumedBits);
        Misc.free(columns);
        if (ptr != 0) {
            destroy(ptr);
            ptr = 0;
        }
    }

    /**
     * Forgets the dictionaries of the tests so far, before a test of rows whose file may lie at the address of another
     * one that the tests read.
     */
    public void forgetChunks() {
        forgetChunks(ptr);
    }

    /**
     * The rows that the last test left.
     */
    public int getKeptRowCount() {
        return (int) Unsafe.getLong(ptr + KEPT_ROW_COUNT_OFFSET);
    }

    /**
     * The address of a bit for each row of the last test, from the lowest bit of the first word on, which is set for a row
     * the test left. Valid until the next test, unless that test left every row and proved no conjunct.
     */
    public long getKeptRows() {
        return Unsafe.getLong(ptr + KEPT_ROWS_OFFSET);
    }

    /**
     * The runs of neighbouring rows that the rows the last test left form.
     */
    public int getKeptRunCount() {
        return (int) Unsafe.getLong(ptr + KEPT_RUN_COUNT_OFFSET);
    }

    /**
     * The conjuncts that hold for every row the last test left, a bit for each of the first 64 in the order of the query.
     */
    public long getProvenConjuncts() {
        return Unsafe.getLong(ptr + PROVEN_OFFSET);
    }

    /**
     * Scan columns (bitmask over columns 0..63) whose decompressed pages were discarded by the last test because
     * their conjuncts were proven, no unproven conjunct reads them, and no downstream stage consumes them.
     */
    public long getDiscardedColumns() {
        return Unsafe.getLong(ptr + DISCARDED_COLUMNS_OFFSET);
    }

    /**
     * Whether every conjunct of the filter holds for every row the last test left.
     */
    public boolean isDecided() {
        return Unsafe.getLong(ptr + IS_DECIDED_OFFSET) != 0;
    }

    /**
     * Sets {@code target} to the rows that the last test left, ascending, or the last first when {@code isDescending};
     * {@code rowLo} is the number of the first row of the test.
     */
    public void listKeptRows(DirectIntList target, int rowLo, boolean isDescending) {
        final int count = getKeptRowCount();
        assert count == 0 || getKeptRows() != 0 : "dictionary filter has no kept-row bitmap";
        target.clear();
        target.ensureCapacity(count);
        listRows(ptr, rowLo, isDescending, target.getAddress());
        target.setPos(count);
    }

    /**
     * Tests the rows of a row group of the file of {@code decoderPtr}, see {@link ParquetDecoder#filterByDictionaries}.
     */
    void applyFile(long decoderPtr, long decodeContextPtr, long state, long share, int rowGroup, int rowLo, int rowHi) {
        applyFile(decoderPtr, decodeContextPtr, state, share, rowGroup, rowLo, rowHi, 0, -1);
    }

    void applyFile(long decoderPtr, long decodeContextPtr, long state, long share, int rowGroup, int rowLo, int rowHi,
                   long initialKeptPtr, int initialKeptCount) {
        final int consumedLen = (int) consumedBits.size();
        applyFile(ptr, state, decoderPtr, decodeContextPtr, columns.getAddress(), (int) (columns.size() >>> 1),
                consumedLen > 0 ? consumedBits.getAddress() : 0, consumedLen, rowGroup, rowLo, rowHi, share,
                initialKeptPtr, initialKeptCount);
    }

    /**
     * Tests registered runtime filters on the RLE dictionaries of a Parquet file row group ({@code read_parquet()}).
     */
    void applyFileRf(long decoderPtr, long decodeContextPtr, int rowGroup, int rowLo, int rowHi) {
        final int consumedLen = (int) consumedBits.size();
        final int rfCount = (int) (rfFilters.size() >>> 1);
        applyFileRf(
                ptr,
                rfCount > 0 ? rfFilters.getAddress() : 0,
                rfCount,
                decoderPtr,
                decodeContextPtr,
                columns.getAddress(),
                (int) (columns.size() >>> 1),
                consumedLen > 0 ? consumedBits.getAddress() : 0,
                consumedLen,
                rowGroup,
                rowLo,
                rowHi
        );
    }

    /**
     * Tests the rows of a row group of a table's partition, see {@link ParquetDecoder#filterByDictionaries}.
     */
    void applyPartition(long decodeContextPtr, long parquetAddr, long parquetSize, long parquetMetaPtr, long state, long share,
                        int rowGroup, int rowLo, int rowHi) {
        applyPartition(decodeContextPtr, parquetAddr, parquetSize, parquetMetaPtr, state, share, rowGroup, rowLo, rowHi, 0, -1);
    }

    void applyPartition(long decodeContextPtr, long parquetAddr, long parquetSize, long parquetMetaPtr, long state, long share,
                        int rowGroup, int rowLo, int rowHi, long initialKeptPtr, int initialKeptCount) {
        final int consumedLen = (int) consumedBits.size();
        applyPartition(ptr, state, decodeContextPtr, parquetAddr, parquetSize, parquetMetaPtr, columns.getAddress(), (int) (columns.size() >>> 1),
                consumedLen > 0 ? consumedBits.getAddress() : 0, consumedLen, rowGroup, rowLo, rowHi, share,
                initialKeptPtr, initialKeptCount);
    }

    /**
     * Tests registered runtime filters on the RLE dictionaries of a table's Parquet partition row group.
     */
    void applyPartitionRf(long decodeContextPtr, long parquetAddr, long parquetSize, long parquetMetaPtr,
                          int rowGroup, int rowLo, int rowHi) {
        final int consumedLen = (int) consumedBits.size();
        final int rfCount = (int) (rfFilters.size() >>> 1);
        applyPartitionRf(
                ptr,
                rfCount > 0 ? rfFilters.getAddress() : 0,
                rfCount,
                decodeContextPtr,
                parquetAddr,
                parquetSize,
                parquetMetaPtr,
                columns.getAddress(),
                (int) (columns.size() >>> 1),
                consumedLen > 0 ? consumedBits.getAddress() : 0,
                consumedLen,
                rowGroup,
                rowLo,
                rowHi
        );
    }

    private static native void applyFile(
            long ptr,
            long statePtr,
            long decoderPtr,
            long decodeContextPtr,
            long columnsPtr,
            int columnCount,
            long consumedBitsPtr,
            int consumedBitsLen,
            int rowGroup,
            int rowLo,
            int rowHi,
            long share,
            long initialKeptPtr,
            int initialKeptCount
    );

    private static native void applyFileRf(
            long ptr,
            long rfFiltersPtr,
            int rfFilterCount,
            long decoderPtr,
            long decodeContextPtr,
            long columnsPtr,
            int columnCount,
            long consumedBitsPtr,
            int consumedBitsLen,
            int rowGroup,
            int rowLo,
            int rowHi
    );

    private static native void applyPartition(
            long ptr,
            long statePtr,
            long decodeContextPtr,
            long parquetAddr,
            long parquetSize,
            long parquetMetaPtr,
            long columnsPtr,
            int columnCount,
            long consumedBitsPtr,
            int consumedBitsLen,
            int rowGroup,
            int rowLo,
            int rowHi,
            long share,
            long initialKeptPtr,
            int initialKeptCount
    );

    private static native void applyPartitionRf(
            long ptr,
            long rfFiltersPtr,
            int rfFilterCount,
            long decodeContextPtr,
            long parquetAddr,
            long parquetSize,
            long parquetMetaPtr,
            long columnsPtr,
            int columnCount,
            long consumedBitsPtr,
            int consumedBitsLen,
            int rowGroup,
            int rowLo,
            int rowHi
    );

    private static native long create(long allocator);

    private static native void destroy(long ptr);

    private static native void forgetChunks(long ptr);

    private static native void listRows(long ptr, int rowLo, boolean isDescending, long target);

    static {
        Os.init();
    }
}
