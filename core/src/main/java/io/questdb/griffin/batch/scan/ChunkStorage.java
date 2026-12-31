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

import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.read.ChunkWindow;
import io.questdb.cairo.read.FileReadQueue;
import io.questdb.cairo.read.FileWindow;
import io.questdb.cairo.read.IoParquetFile;
import io.questdb.cairo.read.IoPartition;
import io.questdb.cairo.read.IoTableReader;
import io.questdb.cairo.sql.ParquetColumnResolver;
import io.questdb.griffin.engine.table.parquet.ParquetDecodeProgress;
import io.questdb.griffin.engine.table.parquet.ParquetDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetFileDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicLong;

/**
 * The column chunks of a row group of a Parquet partition, read into a {@link ChunkWindow}, and the decoder that finds
 * their pages there. A decoded window whose values point into the pages retains the storage.
 */
final class ChunkStorage extends ReadStorage<ChunkWindow> {
    // per-file-column contiguous decode row bounds [minRow, maxRow) tracked independently so partial columns do not
    // inherit the full-row-group range of another column
    private final IntList colRangeMax = new IntList();
    private final IntList colRangeMin = new IntList();
    // the columns of the file whose chunks the window has a place for, by their indexes there
    private final IntHashSet fileColumns = new IntHashSet();
    private final IntHashSet fullRangeColumns = new IntHashSet();
    // > 0: bytes transferred from ChunkReads.finish() (0 external pins); 0: unheld & 0 pins; < 0: -activeExternalPins
    private final AtomicLong heldScanBytes = new AtomicLong();
    private final MorselStoragePool<ChunkStorage> pool;
    // file columns actually requested for data decoding in this row group
    private final IntHashSet requestedColumns = new IntHashSet();
    private final ChunkScanHost scan;
    private @Nullable ParquetDecoder activeDecoder;
    // file column added solely for boundary-RG timestamp search (absent from resolver projection)
    private int extraOnlyFileColumn = -1;
    private @Nullable ParquetFileDecoder fileDecoder;
    private boolean hasPrefetch;
    private int heldScanGeneration;
    private @Nullable ParquetPartitionDecoder partitionDecoder;
    private long rowGroupRows;

    ChunkStorage(ChunkScanHost scan, MorselStoragePool<ChunkStorage> pool) {
        super(new ChunkWindow());
        this.scan = scan;
        this.pool = pool;
    }

    @Override
    public @Nullable Throwable free(@Nullable Throwable failure) {
        return pool.recycle(this, failure);
    }

    @Override
    protected boolean isHeldByDriver() {
        return true;
    }

    @Override
    protected @Nullable Throwable onBeforeLetGo(@Nullable Throwable failure) {
        return detachDecoders(failure);
    }

    @Override
    protected void onPin() {
        while (true) {
            final long cur = heldScanBytes.get();
            if (cur > 0L) {
                if (heldScanBytes.compareAndSet(cur, -1L)) {
                    scan.leaveRowGroup(cur, heldScanGeneration);
                    return;
                }
            } else {
                assert cur > Long.MIN_VALUE;
                if (heldScanBytes.compareAndSet(cur, cur - 1L)) {
                    return;
                }
            }
        }
    }

    @Override
    protected void onUnpin() {
        while (true) {
            final long cur = heldScanBytes.get();
            if (cur >= 0L) {
                return;
            }
            if (heldScanBytes.compareAndSet(cur, cur + 1L)) {
                return;
            }
        }
    }

    @Override
    @Nullable Throwable clear(@Nullable Throwable failure) {
        try {
            activeDecoder = null;
            failure = Misc.freeBestEffort(failure, partitionDecoder);
            failure = Misc.freeBestEffort(failure, fileDecoder);
            return super.clear(failure);
        } finally {
            releaseHeldScanBytes();
        }
    }

    @Override
    boolean isParkable() {
        final MemoryTracker t = tracker;
        return t == null || t.getEffectiveLimit() <= 0;
    }

    @Override
    @Nullable Throwable park(@Nullable Throwable failure) {
        try {
            failure = detachDecoders(failure);
            window.detachPartition();
            return super.park(failure);
        } finally {
            releaseHeldScanBytes();
        }
    }

    /**
     * Detaches metadata bindings from this storage's decoders while preserving their warm native
     * {@code DecodeContext}s for reuse across row groups in the same execution.
     */
    @Nullable Throwable detachDecoders(@Nullable Throwable failure) {
        activeDecoder = null;
        if (partitionDecoder != null) {
            try {
                partitionDecoder.detachForReuse();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        if (fileDecoder != null) {
            try {
                fileDecoder.detachForReuse();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        return failure;
    }

    /**
     * Transfers {@code bytes} of {@link ChunkScanHost#holdRowGroup} ownership for {@code generation} to this storage so
     * the scan keeps counting them until {@link #clear} frees the window (or {@link #onPin} detaches them). Returns
     * {@code false} when an active external pin holds the storage.
     */
    boolean transferHeldScanBytes(long bytes, int generation) {
        if (bytes <= 0L) {
            return false;
        }
        heldScanGeneration = generation;
        return heldScanBytes.compareAndSet(0L, bytes);
    }

    ParquetDecoder getDecoder() {
        assert activeDecoder != null;
        return activeDecoder;
    }

    ParquetPartitionDecoder getPartitionDecoder() {
        assert partitionDecoder != null;
        return partitionDecoder;
    }

    /**
     * Makes the storage hold row group {@code rowGroup} of {@code partition}, whose file is open, and no byte of it yet:
     * the chunks of the {@code columns} of {@code resolver}, or of every one when null, and of column
     * {@code extraFileColumn} of the file unless negative. Its reads run on {@code queue}, and {@code listener} learns as
     * they complete.
     */
    void openRowGroup(IoTableReader reader, FileReadQueue queue, FileWindow.Listener listener, IoPartition partition, int rowGroup,
                      ParquetColumnResolver resolver, @Nullable IntHashSet columns, int extraFileColumn) {
        resetRowGroupState(
                partition.getParquetFile().getMetadata().getRowGroupSize(rowGroup),
                partition.getParquetFile().getMetadata().getColumnCount()
        );
        final ParquetMetaFileReader metadata = partition.getParquetFile().getMetadata();
        if (partitionDecoder == null) {
            partitionDecoder = new ParquetPartitionDecoder();
        }
        activeDecoder = partitionDecoder;
        window.of(reader, queue, tracker, listener);
        partitionDecoder.ofExtents(metadata, metadata.getParquetFileSize(), window.getExtentsAddress(), partition.getPartitionIndex(),
                MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
        fileColumns.clear();
        resolver.listFileColumns(partitionDecoder, columns, fileColumns);
        if (extraFileColumn >= 0 && !fileColumns.contains(extraFileColumn)) {
            extraOnlyFileColumn = extraFileColumn;
            fileColumns.add(extraFileColumn);
        } else {
            extraOnlyFileColumn = -1;
        }
        window.open(partition, rowGroup, fileColumns);
    }

    /**
     * Makes the storage hold row group {@code rowGroup} of external Parquet file {@code file}, which is open, and no
     * byte of it yet.
     */
    void openRowGroup(FileWindow.Listener listener, IoParquetFile file, int rowGroup,
                      ParquetColumnResolver resolver, @Nullable IntHashSet columns, int extraFileColumn) {
        final ParquetFileDecoder sourceDecoder = file.getDecoder();
        resetRowGroupState(
                sourceDecoder.metadata().getRowGroupSize(rowGroup),
                sourceDecoder.getColumnCount()
        );
        if (fileDecoder == null) {
            fileDecoder = new ParquetFileDecoder();
        }
        activeDecoder = fileDecoder;
        window.of(scan.getGapBytes(), scan.getQueue(), tracker, listener);
        fileDecoder.ofExtents(sourceDecoder, window.getExtentsAddress(), file.getOpenId());
        fileColumns.clear();
        resolver.listFileColumns(fileDecoder, columns, fileColumns);
        if (extraFileColumn >= 0 && !fileColumns.contains(extraFileColumn)) {
            extraOnlyFileColumn = extraFileColumn;
            fileColumns.add(extraFileColumn);
        } else {
            extraOnlyFileColumn = -1;
        }
        window.open(file, rowGroup, fileColumns);
    }

    private void resetRowGroupState(long rowCount, int columnCount) {
        resetCopiedBytes();
        if (heldScanBytes.get() != 0L) {
            heldScanBytes.set(0L);
        }
        rowGroupRows = rowCount;
        extraOnlyFileColumn = -1;
        hasPrefetch = false;
        requestedColumns.clear();
        colRangeMin.setPos(columnCount);
        colRangeMax.setPos(columnCount);
        for (int i = 0; i < columnCount; i++) {
            colRangeMin.setQuick(i, Integer.MAX_VALUE);
            colRangeMax.setQuick(i, 0);
        }
    }

    void accountRequestedPrefetch() {
        window.accountRequestedPrefetch(requestedColumns);
    }

    boolean hasPrefetch() {
        return hasPrefetch;
    }

    boolean listFullyReadColumns(IntHashSet target) {
        target.clear();
        fullRangeColumns.clear();
        final int rangeLen = colRangeMin.size();
        for (int i = 0, n = fileColumns.size(); i < n; i++) {
            final int col = fileColumns.get(i);
            if (col == extraOnlyFileColumn) {
                continue;
            }
            if (col >= 0 && col < rangeLen
                    && colRangeMin.getQuick(col) == 0
                    && colRangeMax.getQuick(col) >= rowGroupRows) {
                fullRangeColumns.add(col);
            }
        }
        if (fullRangeColumns.size() == 0) {
            return false;
        }
        if (!window.listFullyReadColumns(fullRangeColumns, target)) {
            return false;
        }
        final int expectedCount = extraOnlyFileColumn >= 0 ? fileColumns.size() - 1 : fileColumns.size();
        return target.size() == expectedCount;
    }

    /**
     * Starts async reads of the full chunks of {@code columns}, or every file column in this storage when null.
     */
    void readAhead(@Nullable IntHashSet columns) {
        final IntHashSet cols;
        if (columns == null) {
            cols = fileColumns;
        } else {
            fullRangeColumns.clear();
            for (int i = 0, n = columns.size(); i < n; i++) {
                final int col = columns.get(i);
                if (fileColumns.contains(col)) {
                    fullRangeColumns.add(col);
                }
            }
            cols = fullRangeColumns;
        }
        if (cols.size() > 0) {
            hasPrefetch = true;
            window.readColumns(cols);
        }
    }

    /**
     * Reads the bytes that a decode through {@code progress} of rows {@code [rowLo, rowHi)} of the row group, or of the
     * {@code rowCount} rows among them at {@code rowsAddr} unless 0, needs and the storage lacks, of the columns of
     * {@code resolver} that {@link ParquetColumnResolver#listMissing} names. Returns whether the storage holds them all;
     * otherwise it has started reads, and the caller asks for the same again as they complete.
     */
    boolean read(ParquetColumnResolver resolver, @Nullable IntHashSet columns, boolean isInclude, int rowLo, int rowHi, long rowsAddr, long rowCount,
                 ParquetDecodeProgress progress) {
        return read(resolver, columns, isInclude, rowLo, rowHi, rowsAddr, rowCount, progress, true);
    }

    boolean read(ParquetColumnResolver resolver, @Nullable IntHashSet columns, boolean isInclude, int rowLo, int rowHi, long rowsAddr, long rowCount,
                 ParquetDecodeProgress progress, boolean isDataRead) {
        while (window.advance()) {
            assert activeDecoder != null;
            resolver.listMissing(activeDecoder, columns, isInclude, window.getRowGroup(), rowLo, rowHi, rowsAddr, rowCount, progress, tracker);
            if (isDataRead) {
                final int activeCount = resolver.getActiveFileColumnCount();
                final int rangeLen = colRangeMin.size();
                for (int i = 0; i < activeCount; i++) {
                    final int col = resolver.getActiveFileColumn(i);
                    requestedColumns.add(col);
                    if (rowsAddr == 0 && col >= 0 && col < rangeLen) {
                        if (rowLo < colRangeMin.getQuick(col)) {
                            colRangeMin.setQuick(col, rowLo);
                        }
                        if (rowHi > colRangeMax.getQuick(col)) {
                            colRangeMax.setQuick(col, rowHi);
                        }
                    }
                }
            }
            if (!window.readMissing()) {
                return true;
            }
        }
        return false;
    }

    private void releaseHeldScanBytes() {
        if (heldScanBytes.get() != 0L) {
            final long bytes = heldScanBytes.getAndSet(0L);
            if (bytes > 0L) {
                scan.leaveRowGroup(bytes, heldScanGeneration);
            }
        }
    }
}
