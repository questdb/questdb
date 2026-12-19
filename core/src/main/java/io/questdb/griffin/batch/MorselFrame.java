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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.engine.table.parquet.ParquetDecoder;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Rows;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * The frame of the morsel a {@link MorselSource} reads, copied as the source claims the morsel: the page frame a scan
 * hands over is valid only during the claim. It is the one frame the source keeps, and the next claim overwrites it,
 * because the batches of a morsel copy the addresses they read and keep the pages through their owners. As a
 * {@link PageFrameMemory} it serves the pages of a native frame; of a Parquet frame it keeps the decoder and the row
 * group, which the storages of the source decode.
 */
final class MorselFrame implements PageFrameMemory, QuietCloseable {
    // the addresses serve the pages of a native frame; the values of a Parquet frame are in the decode of a storage
    private static final String NOT_NATIVE = "the addresses of a claimed Parquet frame are in the decode of its storage";
    private final DirectLongList auxPageAddresses;
    private final DirectLongList auxPageSizes;
    private final int columnCount;
    private final RecordMetadata metadata;
    private final DirectLongList pageAddresses;
    private final DirectLongList pageSizes;
    // counts the claims, which tells a claim apart from the claims of the same frame before it
    private long claim = -1;
    private byte format = -1;
    private long frameSize;
    private @Nullable ParquetDecoder parquetDecoder;
    private int parquetRowGroup;
    private int parquetRowGroupHi;
    private int parquetRowGroupLo;
    private long rowIdOffset;
    private int serial = -1;

    MorselFrame(RecordMetadata metadata) {
        this.metadata = metadata;
        columnCount = metadata.getColumnCount();
        pageAddresses = new DirectLongList(columnCount, MemoryTag.NATIVE_DEFAULT, true);
        pageSizes = new DirectLongList(columnCount, MemoryTag.NATIVE_DEFAULT, true);
        auxPageAddresses = new DirectLongList(columnCount, MemoryTag.NATIVE_DEFAULT, true);
        auxPageSizes = new DirectLongList(columnCount, MemoryTag.NATIVE_DEFAULT, true);
    }

    @Override
    public void close() {
        forget();
        Misc.free(pageAddresses);
        Misc.free(pageSizes);
        Misc.free(auxPageAddresses);
        Misc.free(auxPageSizes);
        setMemoryTracker(null);
    }

    @Override
    public long getAuxPageAddress(int columnIndex) {
        assert format == PartitionFormat.NATIVE : NOT_NATIVE;
        return auxPageAddresses.get(columnIndex);
    }

    @Override
    public DirectLongList getAuxPageAddresses() {
        assert format == PartitionFormat.NATIVE : NOT_NATIVE;
        return auxPageAddresses;
    }

    @Override
    public DirectLongList getAuxPageSizes() {
        assert format == PartitionFormat.NATIVE : NOT_NATIVE;
        return auxPageSizes;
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
        assert format == PartitionFormat.NATIVE : NOT_NATIVE;
        return pageAddresses.get(columnIndex);
    }

    @Override
    public DirectLongList getPageAddresses() {
        assert format == PartitionFormat.NATIVE : NOT_NATIVE;
        return pageAddresses;
    }

    @Override
    public long getPageSize(int columnIndex) {
        assert format == PartitionFormat.NATIVE : NOT_NATIVE;
        return pageSizes.get(columnIndex);
    }

    @Override
    public DirectLongList getPageSizes() {
        assert format == PartitionFormat.NATIVE : NOT_NATIVE;
        return pageSizes;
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
     * Forgets the claimed frame.
     */
    void forget() {
        format = -1;
        serial = -1;
        parquetDecoder = null;
    }

    /**
     * The native bytes the frame's addresses take.
     */
    @TestOnly
    long getAllocatedBytes() {
        return Long.BYTES * (pageAddresses.getCapacity() + pageSizes.getCapacity() + auxPageAddresses.getCapacity() + auxPageSizes.getCapacity());
    }

    long getClaim() {
        return claim;
    }

    long getFrameSize() {
        return frameSize;
    }

    ParquetDecoder getParquetDecoder() {
        return parquetDecoder;
    }

    int getParquetRowGroup() {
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
     * Copies {@code frame}, which is valid only during this call, the frame at {@code serial} of the scan.
     */
    void of(PageFrame frame, int serial) {
        assert frame.getCoveredIncludeIndices() == null : "a covering index read publishes its values through CoveredIndexRows, not the frame";
        format = frame.getFormat();
        frameSize = frame.getPartitionHi() - frame.getPartitionLo();
        rowIdOffset = Rows.toRowID(frame.getPartitionIndex(), frame.getPartitionLo());
        parquetDecoder = frame.getParquetDecoder();
        parquetRowGroup = frame.getParquetRowGroup();
        parquetRowGroupLo = frame.getParquetRowGroupLo();
        parquetRowGroupHi = frame.getParquetRowGroupHi();
        this.serial = serial;
        claim++;
        pageAddresses.clear();
        pageSizes.clear();
        auxPageAddresses.clear();
        auxPageSizes.clear();
        if (format == PartitionFormat.NATIVE) {
            for (int i = 0; i < columnCount; i++) {
                pageAddresses.add(frame.getPageAddress(i));
                pageSizes.add(frame.getPageSize(i));
                final boolean isVarSize = ColumnType.isVarSize(metadata.getColumnType(i));
                auxPageAddresses.add(isVarSize ? frame.getAuxPageAddress(i) : 0);
                auxPageSizes.add(isVarSize ? frame.getAuxPageSize(i) : 0);
            }
        }
    }

    /**
     * Allocates the addresses of a frame, which {@code tracker} charges, for an execution.
     */
    void open(@Nullable MemoryTracker tracker) {
        setMemoryTracker(tracker);
        try {
            pageAddresses.reopen();
            pageSizes.reopen();
            auxPageAddresses.reopen();
            auxPageSizes.reopen();
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    /**
     * The row of the row group of the claimed Parquet frame that is row {@code frameRow} of the frame, at most the end of
     * the frame.
     */
    int toRowGroupRow(int frameRow) {
        return (int) Math.min(parquetRowGroupHi, parquetRowGroupLo + (long) frameRow);
    }

    private void setMemoryTracker(@Nullable MemoryTracker tracker) {
        pageAddresses.setMemoryTracker(tracker);
        pageSizes.setMemoryTracker(tracker);
        auxPageAddresses.setMemoryTracker(tracker);
        auxPageSizes.setMemoryTracker(tracker);
    }
}
