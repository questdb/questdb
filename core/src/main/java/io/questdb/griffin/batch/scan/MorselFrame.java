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

package io.questdb.griffin.batch.scan;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypeDriver;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.MmapPrefetchCoordinator;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.vm.NullMemoryCMR;
import io.questdb.cairo.vm.api.MemoryR;
import io.questdb.griffin.engine.table.parquet.ParquetDecoder;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Rows;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * The frame of the morsel a {@link MorselSource} reads, copied as the source claims the morsel: the page frame a scan
 * hands over is valid only during the claim. It is the one frame the source keeps, and the next claim overwrites it,
 * because the batches of a morsel copy the addresses they read and keep the pages through their owners. As a
 * {@link PageFrameMemory} it serves the pages of a native frame, column by column and in no native list, as only Java
 * reads them; of a Parquet frame it keeps the decoder and the row group, which the storages of the source decode.
 */
public final class MorselFrame implements PageFrameMemory {
    private static final int AUX_ADDRESS = 2;
    private static final int AUX_SIZE = 3;
    private static final int DATA_ADDRESS = 0;
    private static final int DATA_SIZE = 1;
    // the addresses serve the pages of a native frame; the values of a Parquet frame are in the decode of a storage
    private static final String NOT_NATIVE = "the addresses of a claimed Parquet frame are in the decode of its storage";
    // the longs of a column in the pages
    private static final int PAGE_LONGS = 4;
    private final int columnCount;
    private final RecordMetadata metadata;
    // per column of a native frame: the addresses and the sizes of its pages, see PAGE_LONGS
    private final long[] pages;
    // counts the claims, which tells a claim apart from the claims of the same frame before it
    private long claim = -1;
    private byte format = -1;
    private long frameSize;
    private boolean hasNativeAddresses;
    private @Nullable ParquetDecoder parquetDecoder;
    private @Nullable MmapPrefetchCoordinator prefetchCoordinator;
    private int parquetRowGroup;
    private int parquetRowGroupHi;
    private int parquetRowGroupLo;
    private long rowIdOffset;
    private int serial = -1;

    MorselFrame(RecordMetadata metadata) {
        this.metadata = metadata;
        columnCount = metadata.getColumnCount();
        pages = new long[columnCount * PAGE_LONGS];
    }

    @Override
    public long getAuxPageAddress(int columnIndex) {
        assert format == PartitionFormat.NATIVE && hasNativeAddresses : NOT_NATIVE;
        return pages[columnIndex * PAGE_LONGS + AUX_ADDRESS];
    }

    @Override
    public DirectLongList getAuxPageAddresses() {
        throw new UnsupportedOperationException();
    }

    @Override
    public long getAuxPageSize(int columnIndex) {
        assert format == PartitionFormat.NATIVE && hasNativeAddresses : NOT_NATIVE;
        return pages[columnIndex * PAGE_LONGS + AUX_SIZE];
    }

    @Override
    public DirectLongList getAuxPageSizes() {
        throw new UnsupportedOperationException();
    }

    @Override
    public int getColumnCount() {
        return columnCount;
    }

    @Override
    public int getColumnOffset() {
        return 0;
    }

    @Override
    public byte getFrameFormat() {
        return format;
    }

    @Override
    public int getFrameIndex() {
        return serial;
    }

    @Override
    public long getPageAddress(int columnIndex) {
        assert format == PartitionFormat.NATIVE && hasNativeAddresses : NOT_NATIVE;
        return pages[columnIndex * PAGE_LONGS + DATA_ADDRESS];
    }

    @Override
    public DirectLongList getPageAddresses() {
        throw new UnsupportedOperationException();
    }

    @Override
    public long getPageSize(int columnIndex) {
        assert format == PartitionFormat.NATIVE && hasNativeAddresses : NOT_NATIVE;
        return pages[columnIndex * PAGE_LONGS + DATA_SIZE];
    }

    @Override
    public DirectLongList getPageSizes() {
        throw new UnsupportedOperationException();
    }

    @Override
    public PageFrameMemoryPool getPool() {
        return null;
    }

    @Override
    public long getRowCount() {
        return frameSize;
    }

    @Override
    public long getRowIdOffset() {
        return rowIdOffset;
    }

    @Override
    public int getSourceColumnType(int columnIndex) {
        return -1;
    }

    @Override
    public boolean hasColumnTypeCasts() {
        return false;
    }

    @Override
    public boolean populateRemainingColumns(IntHashSet filterColumnIndexes, DirectLongList filteredRows, boolean fillWithNulls) {
        // a native frame holds every column
        throw new UnsupportedOperationException();
    }

    /**
     * Copies a previously captured native {@link MorselFrame} without touching a {@link PageFrame}.
     */
    void copyFrom(MorselFrame other) {
        assert other.format == PartitionFormat.NATIVE && other.hasNativeAddresses;
        claim++;
        format = other.format;
        frameSize = other.frameSize;
        hasNativeAddresses = true;
        rowIdOffset = other.rowIdOffset;
        parquetDecoder = null;
        prefetchCoordinator = null;
        parquetRowGroup = -1;
        parquetRowGroupLo = -1;
        parquetRowGroupHi = -1;
        serial = other.serial;
        System.arraycopy(other.pages, 0, pages, 0, pages.length);
    }

    /**
     * Copies a published native {@link AtomicFrameSlice} without taking any lock or touching a {@link PageFrame}.
     */
    void copyFromAtomic(AtomicFrameSlice atomic) {
        claim++;
        format = PartitionFormat.NATIVE;
        frameSize = atomic.getFrameSize();
        hasNativeAddresses = true;
        rowIdOffset = atomic.getRowIdOffset();
        parquetDecoder = null;
        prefetchCoordinator = null;
        parquetRowGroup = -1;
        parquetRowGroupLo = -1;
        parquetRowGroupHi = -1;
        serial = atomic.getSerial();
        System.arraycopy(atomic.getPages(), 0, pages, 0, pages.length);
    }

    /**
     * Materializes slice {@code [sliceLo, sliceHi)} of an already-open plain native partition directly
     * from {@code reader} outside the scan claim lock.
     */
    void ofNativePartitionSlice(
            TableReader reader,
            IntList columnIndexes,
            IntList columnSizeShifts,
            int partitionIndex,
            long sliceLo,
            long sliceHi,
            int serial
    ) {
        claim++;
        format = PartitionFormat.NATIVE;
        frameSize = sliceHi - sliceLo;
        hasNativeAddresses = true;
        rowIdOffset = Rows.toRowID(partitionIndex, sliceLo);
        parquetDecoder = null;
        prefetchCoordinator = null;
        parquetRowGroup = -1;
        parquetRowGroupLo = -1;
        parquetRowGroupHi = -1;
        this.serial = serial;
        final int base = reader.getColumnBase(partitionIndex);
        for (int i = 0, page = 0; i < columnCount; i++, page += PAGE_LONGS) {
            final int columnIndex = columnIndexes.getQuick(i);
            final int readerColIndex = TableReader.getPrimaryColumnIndex(base, columnIndex);
            final MemoryR colMem = reader.getColumn(readerColIndex);
            final long top = colMem instanceof NullMemoryCMR
                    ? sliceHi
                    : reader.getColumnTop(base, columnIndex);
            final long loAdj = sliceLo - top;
            final long hiAdj = sliceHi - top;
            final int sh = columnSizeShifts.getQuick(i);
            if (hiAdj > 0) {
                if (sh > -1) {
                    final long address = colMem.getPageAddress(0);
                    final long offset = loAdj << sh;
                    pages[page + DATA_ADDRESS] = address + offset;
                    pages[page + DATA_SIZE] = (hiAdj << sh) - offset;
                    pages[page + AUX_ADDRESS] = 0;
                    pages[page + AUX_SIZE] = 0;
                } else {
                    final int columnType = metadata.getColumnType(i);
                    final ColumnTypeDriver columnTypeDriver = ColumnType.getDriver(columnType);
                    final MemoryR auxCol = reader.getColumn(readerColIndex + 1);
                    final long auxAddress = auxCol.getPageAddress(0);
                    final long auxOffsetLo = columnTypeDriver.getAuxVectorOffset(loAdj);
                    final long auxOffsetHi = columnTypeDriver.getAuxVectorOffset(hiAdj);
                    final long dataSize = columnTypeDriver.getDataVectorSizeAt(auxAddress, hiAdj - 1);
                    final long dataAddress = dataSize > 0 ? colMem.getPageAddress(0) : 0;
                    pages[page + DATA_ADDRESS] = dataAddress;
                    pages[page + DATA_SIZE] = dataSize;
                    pages[page + AUX_ADDRESS] = auxAddress + auxOffsetLo;
                    pages[page + AUX_SIZE] = auxOffsetHi - auxOffsetLo;
                }
            } else {
                pages[page + DATA_ADDRESS] = 0;
                pages[page + DATA_SIZE] = (hiAdj - loAdj) << (sh > -1 ? sh : 0);
                pages[page + AUX_ADDRESS] = 0;
                pages[page + AUX_SIZE] = 0;
            }
        }
    }

    /**
     * Forgets the claimed frame.
     */
    void forget() {
        format = -1;
        hasNativeAddresses = false;
        serial = -1;
        parquetDecoder = null;
        prefetchCoordinator = null;
    }

    /**
     * The bytes the frame's addresses take.
     */
    @TestOnly
    long getAddressBytes() {
        return (long) pages.length * Long.BYTES;
    }

    long getClaim() {
        return claim;
    }

    long getFrameSize() {
        return frameSize;
    }

    public ParquetDecoder getParquetDecoder() {
        return parquetDecoder;
    }

    public @Nullable MmapPrefetchCoordinator getPrefetchCoordinator() {
        return prefetchCoordinator;
    }

    void setPrefetchCoordinator(@Nullable MmapPrefetchCoordinator prefetchCoordinator) {
        this.prefetchCoordinator = prefetchCoordinator;
    }

    public int getParquetRowGroup() {
        return parquetRowGroup;
    }

    int getParquetRowGroupHi() {
        return parquetRowGroupHi;
    }

    int getParquetRowGroupLo() {
        return parquetRowGroupLo;
    }

    /**
     * Whether the source claimed a frame that it has not forgotten.
     */
    @TestOnly
    boolean isClaimed() {
        return serial >= 0;
    }

    /**
     * Whether the decoder of the claimed Parquet frame resumes its row group through a decode progress.
     */
    boolean isDecodeProgressSupported() {
        return format == PartitionFormat.PARQUET && parquetDecoder.isDecodeProgressSupported();
    }

    /**
     * Whether the claim before took {@code frame}, a native frame at {@code serial} of the scan.
     */
    boolean isOf(PageFrame frame, int serial) {
        return isOf(frame, serial, false);
    }

    private boolean isOf(PageFrame frame, int serial, boolean skipNativeAddresses) {
        return this.serial == serial && format == PartitionFormat.NATIVE && frame.getFormat() == PartitionFormat.NATIVE
                && (skipNativeAddresses || hasNativeAddresses)
                && frameSize == frame.getPartitionHi() - frame.getPartitionLo()
                && rowIdOffset == Rows.toRowID(frame.getPartitionIndex(), frame.getPartitionLo());
    }

    /**
     * Copies {@code frame}, which is valid only during this call, the frame at {@code serial} of the scan.
     */
    void of(PageFrame frame, int serial) {
        of(frame, serial, false);
    }

    /**
     * Copies {@code frame}, skipping native column page address reads when {@code skipNativeAddresses} is true
     * (covering index reads whose values come from index sidecars rather than base native pages).
     */
    void of(PageFrame frame, int serial, boolean skipNativeAddresses) {
        assert frame.getCoveredIncludeIndices() == null : "a covering index read publishes its values through CoveredIndexRows, not the frame";
        claim++;
        if (isOf(frame, serial, skipNativeAddresses)) {
            return;
        }
        format = frame.getFormat();
        frameSize = frame.getPartitionHi() - frame.getPartitionLo();
        rowIdOffset = Rows.toRowID(frame.getPartitionIndex(), frame.getPartitionLo());
        parquetDecoder = frame.getParquetDecoder();
        prefetchCoordinator = null;
        parquetRowGroup = frame.getParquetRowGroup();
        parquetRowGroupLo = frame.getParquetRowGroupLo();
        parquetRowGroupHi = frame.getParquetRowGroupHi();
        this.serial = serial;
        if (format == PartitionFormat.NATIVE && !skipNativeAddresses) {
            hasNativeAddresses = true;
            for (int i = 0, page = 0; i < columnCount; i++, page += PAGE_LONGS) {
                pages[page + DATA_ADDRESS] = frame.getPageAddress(i);
                pages[page + DATA_SIZE] = frame.getPageSize(i);
                final boolean isVarSize = ColumnType.isVarSize(metadata.getColumnType(i));
                pages[page + AUX_ADDRESS] = isVarSize ? frame.getAuxPageAddress(i) : 0;
                pages[page + AUX_SIZE] = isVarSize ? frame.getAuxPageSize(i) : 0;
            }
        } else {
            hasNativeAddresses = false;
        }
    }

    /**
     * Row group {@code rowGroup}, of {@code rowCount} rows whose ids start at {@code rowIdOffset}, of the file of
     * {@code decoder}, the frame at {@code serial} of the scan.
     */
    void of(ParquetDecoder decoder, int rowGroup, int rowCount, long rowIdOffset, int serial) {
        of(decoder, rowGroup, 0, rowCount, rowIdOffset, serial);
    }

    /**
     * Slice {@code [rowGroupLo, rowGroupHi)} of row group {@code rowGroup}, whose ids start at {@code rowIdOffset},
     * of the file of {@code decoder}, the frame at {@code serial} of the scan.
     */
    void of(ParquetDecoder decoder, int rowGroup, int rowGroupLo, int rowGroupHi, long rowIdOffset, int serial) {
        format = PartitionFormat.PARQUET;
        frameSize = rowGroupHi - rowGroupLo;
        hasNativeAddresses = false;
        this.rowIdOffset = rowIdOffset;
        parquetDecoder = decoder;
        prefetchCoordinator = null;
        parquetRowGroup = rowGroup;
        parquetRowGroupLo = rowGroupLo;
        parquetRowGroupHi = rowGroupHi;
        this.serial = serial;
        claim++;
    }

    /**
     * Parquet frame {@code index} of {@code frames}.
     */
    void of(PageFrameAddressCache frames, int index) {
        of(frames.getParquetDecoder(index), frames.getParquetRowGroup(index), (int) frames.getFrameSize(index), frames.getRowIdOffset(index), index);
        parquetRowGroupLo = frames.getParquetRowGroupLo(index);
        parquetRowGroupHi = frames.getParquetRowGroupHi(index);
    }

    /**
     * The row of the row group of the claimed Parquet frame that is row {@code frameRow} of the frame, at most the end of
     * the frame.
     */
    public int toRowGroupRow(int frameRow) {
        return (int) Math.min(parquetRowGroupHi, parquetRowGroupLo + (long) frameRow);
    }
}
