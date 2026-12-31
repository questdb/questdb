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

import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.read.FileWindow;
import io.questdb.cairo.read.IoParquetFile;
import io.questdb.cairo.read.IoPartition;
import io.questdb.cairo.sql.ParquetColumnResolver;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.parquet.ParquetDecodeProgress;
import io.questdb.griffin.engine.table.parquet.ParquetDecoder;
import io.questdb.std.IntHashSet;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The explicit reads of one driver of the row groups it claims of the Parquet partitions of an {@link IoTableScan}. A
 * step that decodes asks for the bytes it needs first, see {@link #read}: it waits with saved state until they are read,
 * and asks for the same again as it resumes, so a wait comes before anything the step changes.
 * <p>
 * The first window that a driver decodes in an execution reads its own bytes alone, as the consumer may stop there. From
 * the second on, the driver reads what the rest of its morsel needs at once, in few and long reads.
 * <p>
 * The driver holds the chunks of its row group while it decodes; when the scan reads asynchronously and has room
 * under any query memory limit, {@link IoTableScan} overlaps reading the next row group's columns with decoding the
 * current one, reusing a small warm pool of {@link ChunkStorage} buffers so steady-state scans avoid per-row-group
 * native allocations and stall-free I/O matches or beats mmap throughput.
 */
final class ChunkReads implements FileWindow.Listener {
    private final IntHashSet fullyReadColumns = new IntHashSet();
    // columns already read for the rest of the claimed morsel in predicate-only (filter or prefilter) mode
    private final IntHashSet readFilterColumns = new IntHashSet();
    private final ChunkScanHost scan;
    private final ExplicitReadWait wait;
    private SqlExecutionContext context;
    // whether the driver decoded a window in this execution
    private boolean hasDecoded;
    // whether the driver decoded a window in the currently claimed row group
    private boolean hasDecodedRowGroup;
    // the memory that the claimed row group takes
    private long heldBytes;
    // whether the storage holds what the rows the morsel has left need of the columns that the late filter reads first
    private boolean isFilterRead;
    // whether it holds what they need of every column
    private boolean isMorselRead;
    private @Nullable PlanAnalysis metrics;
    // the external Parquet file of the claimed row group, null for table-partition scans or between claims
    private @Nullable IoParquetFile parquetFile;
    // the partition of the claimed row group, null for external Parquet scans or between claims
    private @Nullable IoPartition partition;
    private long readBytes;
    // holds the claimed row group, and its memory stays for the next one
    private @Nullable ChunkStorage storage;

    ChunkReads(ChunkScanHost scan, ExplicitReadWait wait) {
        this.scan = scan;
        this.wait = wait;
    }

    @Override
    public void onReadsComplete(FileWindow window) {
        wait.wake();
    }

    long getReadBytes() {
        return readBytes;
    }

    /**
     * Waits for the reads that {@link #readMissing()} started.
     */
    void await() {
        wait.observe();
        if (!storage.window.advance()) {
            throw wait.suspend(context);
        }
    }

    /**
     * Has {@link #takeReferenced()} tell of the decodes from now on.
     */
    void beginDecode() {
        storage.window.resetReferenced();
        hasDecoded = true;
        hasDecodedRowGroup = true;
    }

    /**
     * Takes row group {@code rowGroup} of {@code partition}, whose reference the driver now holds, and returns its decoder.
     * {@code searched} is the storage in which the claim searched the row group, with the bytes it read for that, or null.
     * {@code resolver} maps the columns of the scan.
     */
    ParquetDecoder claim(IoPartition partition, int rowGroup, @Nullable ChunkStorage searched, ParquetColumnResolver resolver) {
        assert this.partition == null && this.parquetFile == null;
        this.partition = partition;
        prepareClaimStorage(searched);
        if (searched == null) {
            final IoTableScan tableScan = (IoTableScan) scan;
            storage.openRowGroup(tableScan.getIoReader(), scan.getQueue(), this, partition, rowGroup, resolver, scan.earlyColumns(), -1);
        }
        heldBytes = scan.holdRowGroup(storage.window.getCapacity());
        return storage.getDecoder();
    }

    /**
     * Takes row group {@code rowGroup} of external Parquet file {@code file}, whose reference the driver now holds,
     * and returns its decoder.
     */
    ParquetDecoder claim(IoParquetFile file, int rowGroup, @Nullable ChunkStorage prefetched, ParquetColumnResolver resolver) {
        assert this.partition == null && this.parquetFile == null;
        this.parquetFile = file;
        prepareClaimStorage(prefetched);
        if (prefetched == null) {
            storage.openRowGroup(this, file, rowGroup, resolver, scan.earlyColumns(), -1);
        }
        heldBytes = scan.holdRowGroup(storage.window.getCapacity());
        return storage.getDecoder();
    }

    private void prepareClaimStorage(@Nullable ChunkStorage prepared) {
        hasDecodedRowGroup = false;
        isFilterRead = false;
        readFilterColumns.clear();
        isMorselRead = false;
        if (prepared != null || storage != null && storage.isShared()) {
            final ChunkStorage replaced = storage;
            storage = prepared;
            CairoException.rethrowCleanupFailure(replaced != null ? replaced.letGo(null) : null);
        }
        if (prepared != null) {
            prepared.window.setListener(this);
        } else if (storage == null) {
            storage = scan.takeChunkStorage();
        }
    }

    /**
     * Counts what the reads of {@code storage}, which holds a row group for the last time, took.
     */
    void countReads(ChunkStorage storage) {
        final long read = storage.window.getReadBytes();
        readBytes += read;
        if (metrics != null) {
            metrics.addMetric(PlanAnalysis.Metric.READ_BYTES, read);
            metrics.addMetric(PlanAnalysis.Metric.NEEDED_READ_BYTES, storage.window.getNeededBytes());
        }
    }

    /**
     * Ends the morsel: the reads that no thread has started never run, and those in progress, which a driver that fails
     * may leave, keep the storage and the file.
     */
    @Nullable Throwable finish(@Nullable Throwable failure) {
        if (partition == null && parquetFile == null) {
            return failure;
        }
        final int fileIndex = partition != null ? partition.getPartitionIndex() : 0;
        if (storage != null) {
            // the reads taken back read no bytes
            storage.window.dropQueuedReads();
            storage.accountRequestedPrefetch();
            countReads(storage);
            if (failure == null && (hasDecodedRowGroup || storage.hasPrefetch()) && storage.window.isSettled() && storage.window.getReadBytes() > 0) {
                final boolean allRead = storage.listFullyReadColumns(fullyReadColumns);
                scan.recordFullyReadColumns(fileIndex, allRead, fullyReadColumns);
            }
            failure = storage.detachDecoders(failure);
            if (!storage.window.isSettled() || isMemoryTight() || (heldBytes > 0 && storage.isShared())) {
                if (heldBytes > 0 && storage.transferHeldScanBytes(heldBytes, scan.getExecutionGeneration())) {
                    heldBytes = 0;
                }
                failure = releaseStorage(failure);
            }
        }
        if (heldBytes > 0) {
            scan.leaveRowGroup(heldBytes);
            heldBytes = 0;
        }
        final IoPartition releasedPartition = partition;
        partition = null;
        if (releasedPartition != null) {
            try {
                releasedPartition.release();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        final IoParquetFile releasedFile = parquetFile;
        parquetFile = null;
        if (releasedFile != null) {
            try {
                releasedFile.release();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        return failure;
    }

    /**
     * Whether a driver that ends its morsel keeps no memory for the next one, see {@link ChunkScanHost#isRowGroupMemoryTight}.
     */
    boolean isMemoryTight() {
        return (partition != null || parquetFile != null) && scan.isRowGroupMemoryTight(heldBytes);
    }

    /**
     * Whether {@link #setMorselRead} told that the storage holds what the morsel needs of the columns that a window decodes:
     * of those in {@code columns} when {@code isFilterOnly}, whose windows read the payload of the rows they keep by
     * themselves, or of every column.
     */
    boolean isMorselRead(boolean isFilterOnly, @Nullable IntHashSet columns) {
        if (isMorselRead) {
            return true;
        }
        if (!isFilterOnly || !isFilterRead || columns == null || readFilterColumns.size() < columns.size()) {
            return false;
        }
        for (int i = 0, n = columns.size(); i < n; i++) {
            if (!readFilterColumns.contains(columns.get(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether the driver reads what the rest of its morsel needs, rather than its next window alone.
     */
    boolean isReadingMorsel() {
        return hasDecoded;
    }

    void open(SqlExecutionContext executionContext) {
        context = executionContext;
        metrics = PlanAnalysis.metricsOf(executionContext);
        hasDecoded = false;
        hasDecodedRowGroup = false;
        readBytes = 0;
    }

    /**
     * Waits until the bytes that a decode needs are read, see {@link ChunkStorage#read}.
     */
    void read(ParquetColumnResolver resolver, @Nullable IntHashSet columns, boolean isInclude, int rowLo, int rowHi, long rowsAddr, long rowCount,
              ParquetDecodeProgress progress, boolean isDataRead) {
        wait.observe();
        if (!storage.read(resolver, columns, isInclude, rowLo, rowHi, rowsAddr, rowCount, progress, isDataRead)) {
            throw wait.suspend(context);
        }
    }

    /**
     * Starts to read the bytes that the last call of the decoder lacked, and returns whether there are any.
     */
    boolean readMissing() {
        return storage.window.readMissing();
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        failure = releaseStorage(finish(failure));
        metrics = null;
        context = null;
        return failure;
    }

    /**
     * Frees the memory kept for the next row group. The driver reads none, but the input may have ended while it claimed its
     * last one, which it then never read.
     */
    void releaseSpareMemory() {
        CairoException.rethrowCleanupFailure(releaseStorage(finish(null)));
    }

    void setMorselRead(boolean isFilterOnly, @Nullable IntHashSet columns) {
        if (isFilterOnly && columns != null) {
            isFilterRead = true;
            readFilterColumns.addAll(columns);
        } else {
            isMorselRead = true;
        }
    }

    /**
     * The storage when a decode since {@link #beginDecode()} left values that point into its pages, which whoever keeps the
     * values retains, or null.
     */
    @Nullable ChunkStorage takeReferenced() {
        return storage.window.isReferenced() ? storage : null;
    }

    private @Nullable Throwable releaseStorage(@Nullable Throwable failure) {
        final ChunkStorage released = storage;
        storage = null;
        return released != null ? released.letGo(failure) : failure;
    }
}
