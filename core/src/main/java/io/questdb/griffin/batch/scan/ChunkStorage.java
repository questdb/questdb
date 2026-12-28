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
import io.questdb.cairo.read.IoPartition;
import io.questdb.cairo.read.IoTableReader;
import io.questdb.cairo.sql.ParquetColumnResolver;
import io.questdb.griffin.engine.table.parquet.ParquetDecodeProgress;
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
    private final ParquetPartitionDecoder decoder = new ParquetPartitionDecoder();
    // the columns of the file whose chunks the window has a place for, by their indexes there
    private final IntHashSet fileColumns = new IntHashSet();
    private final IntHashSet fullRangeColumns = new IntHashSet();
    // > 0: bytes transferred from ChunkReads.finish() (0 external pins); 0: unheld & 0 pins; < 0: -activeExternalPins
    private final AtomicLong heldScanBytes = new AtomicLong();
    private final MorselStoragePool<ChunkStorage> pool;
    // file columns actually requested for data decoding in this row group
    private final IntHashSet requestedColumns = new IntHashSet();
    private final IoTableScan scan;
    private boolean hasPrefetch;
    private int heldScanGeneration;
    private long rowGroupRows;

    ChunkStorage(IoTableScan scan, MorselStoragePool<ChunkStorage> pool) {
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
            return super.clear(Misc.freeBestEffort(failure, decoder));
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
            failure = Misc.freeBestEffort(failure, decoder);
            window.detachPartition();
            return super.park(failure);
        } finally {
            releaseHeldScanBytes();
        }
    }

    /**
     * Transfers {@code bytes} of {@link IoTableScan#holdRowGroup} ownership for {@code generation} to this storage so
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

    ParquetPartitionDecoder getDecoder() {
        return decoder;
    }

    /**
     * Makes the storage hold row group {@code rowGroup} of {@code partition}, whose file is open, and no byte of it yet:
     * the chunks of the {@code columns} of {@code resolver}, or of every one when null, and of column
     * {@code extraFileColumn} of the file unless negative. Its reads run on {@code queue}, and {@code listener} learns as
     * they complete.
     */
    void openRowGroup(IoTableReader reader, FileReadQueue queue, FileWindow.Listener listener, IoPartition partition, int rowGroup,
                      ParquetColumnResolver resolver, @Nullable IntHashSet columns, int extraFileColumn) {
        resetCopiedBytes();
        if (heldScanBytes.get() != 0L) {
            heldScanBytes.set(0L);
        }
        final ParquetMetaFileReader metadata = partition.getParquetFile().getMetadata();
        rowGroupRows = metadata.getRowGroupSize(rowGroup);
        hasPrefetch = false;
        requestedColumns.clear();
        final int columnCount = metadata.getColumnCount();
        colRangeMin.setPos(columnCount);
        colRangeMax.setPos(columnCount);
        for (int i = 0; i < columnCount; i++) {
            colRangeMin.setQuick(i, Integer.MAX_VALUE);
            colRangeMax.setQuick(i, 0);
        }
        window.of(reader, queue, tracker, listener);
        decoder.ofExtents(metadata, metadata.getParquetFileSize(), window.getExtentsAddress(), partition.getPartitionIndex(),
                MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
        fileColumns.clear();
        if (extraFileColumn >= 0) {
            fileColumns.add(extraFileColumn);
        }
        resolver.listFileColumns(decoder, columns, fileColumns);
        window.open(partition, rowGroup, fileColumns);
    }

    void accountRequestedPrefetch() {
        window.accountRequestedPrefetch(requestedColumns);
    }

    long getUnaccountedRequestedPrefetchBytes() {
        return window.getRequestedPrefetchBytes(requestedColumns);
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
        return target.size() == fileColumns.size();
    }

    /**
     * Starts async reads of the full chunks of {@code columns}, or every file column in this storage when null.
     */
    void readAhead(@Nullable IntHashSet columns) {
        final IntHashSet cols = columns != null ? columns : fileColumns;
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
            resolver.listMissing(decoder, columns, isInclude, window.getRowGroup(), rowLo, rowHi, rowsAddr, rowCount, progress, tracker);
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
