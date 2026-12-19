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
import io.questdb.cairo.TableReaderSnapshot;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.TablePageFrameCursor;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Rows;
import org.jetbrains.annotations.Nullable;

/**
 * The rows of one {@link TableScan} that its consumer keeps by frame row id and reads back later: the locators of a
 * sort, the payload of a materialized window, the latest rows of a join, the deferred rows of an index read in key
 * order. The scan records here the frames it reads, see {@link #add}, and the consumer publishes the columns of the
 * rows it keeps from those frames, see {@link #publish}; no other object touches the frames. A scan keeps the rows of
 * one consumer, see {@link TableScan#retainRows}, and owns them. The rows are their own fetch, whose publishes of
 * several threads take turns.
 * <p>
 * A publish maps the pages of a native frame with the owner of the scan's snapshot, the owner the scan's own batches of
 * the frame carry, so a consumer that keeps a published batch keeps its pages readable; it gathers other rows into the
 * output's buffers, which carry the owners of those buffers.
 */
public final class ScanRows implements RetainedRows, RowFetch {
    // the columns of a decoded frame the scan decodes first, the others decoding as the consumer publishes, or null
    private final @Nullable IntHashSet earlyColumns;
    private final PageFrameAddressCache frames = new PageFrameAddressCache();
    private final BatchFrameGather gather;
    // the deferred rows of an index read, which a scan records only over Parquet partitions, see #bind
    private final boolean isIndexRows;
    // the columns a Parquet frame decodes for a consumer that publishes its rows in scan order, null for every column
    private final @Nullable IntHashSet projection;
    private final TableScan scan;
    // the open scan reads native partitions alone
    private boolean isNative;
    // the open scan records its frames
    private boolean isRecording;
    // keeps the native pages that publishes map readable for the batches that outlive the execution
    private @Nullable SnapshotPages nativePages;
    private @Nullable PageFrameMemoryPool pages;

    /**
     * {@code columns}: the scan column each published column reads, in order, null for every column of the scan.
     * {@code earlyColumns}: see {@link #getEarlyColumns()}. {@code isScanOrder}: the consumer publishes its rows in scan
     * order, so a Parquet frame decodes only the published columns, one frame at a time.
     */
    ScanRows(TableScan scan, @Nullable IntList columns, @Nullable IntHashSet earlyColumns, boolean isScanOrder, boolean isIndexRows) {
        assert !isScanOrder || columns != null;
        this.scan = scan;
        this.earlyColumns = earlyColumns;
        this.isIndexRows = isIndexRows;
        if (isScanOrder) {
            projection = new IntHashSet();
            projection.addAll(columns);
        } else {
            projection = null;
        }
        gather = new BatchFrameGather(scan.getMetadata(), columns);
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(release(null));
        Misc.free(gather);
        pages = Misc.free(pages);
        Misc.free(frames);
    }

    /**
     * Publishes the rows of the {@code count} frame row ids of {@code locators} from {@code lo} on, in their order, into
     * the output from column {@code column} on, through the output's index list {@code mappingSlot}, see
     * {@link BatchFrameGather#publishInOrder}.
     */
    @Override
    public void fetch(DirectLongList locators, int lo, int count, BatchView output, int column, int mappingSlot) {
        // the scan's drivers may still add frames
        synchronized (frames) {
            gather.publishInOrder(frames, locators, lo, count, output, column, mappingSlot);
        }
    }

    /**
     * The columns of a decoded frame that the scan decodes first, as a frame of rows the consumer keeps by locator
     * needs no other column until the consumer publishes them, or null for every column.
     */
    @Override
    public @Nullable IntHashSet getEarlyColumns() {
        return earlyColumns;
    }

    /**
     * Every column, but over the Parquet frames of an index read, which decodes the rows it selects alone: a publish
     * would decode a frame again. Known once the open scan reads its frames.
     */
    @Override
    public boolean isLocated(int column) {
        return isNative || !scan.isIndexed();
    }

    /**
     * Whether the open scan reads native partitions alone: a row of a Parquet frame decodes again for each publish.
     */
    @Override
    public boolean isRepublishCheap() {
        return isNative;
    }

    @Override
    public RowFetch newFetch() {
        return this;
    }

    /**
     * Binds the consumer's execution once the scan is open: the frames of later publishes come from the pool the
     * execution decodes Parquet frames in, and their native pages carry the owner of the scan's snapshot.
     */
    @Override
    public void open(SqlExecutionContext executionContext) {
        final MemoryTracker tracker = executionContext.getMemoryTracker();
        if (pages == null) {
            pages = new PageFrameMemoryPool(executionContext.getCairoEngine().getConfiguration());
            pages.releaseUnreadFrames();
        }
        pages.setMemoryTracker(tracker);
        pages.of(frames, ParquetDecodeHint.MONOTONIC, projection);
        if (projection != null) {
            // the rows leave in scan order, so only the current frame needs a decode buffer
            pages.setParquetDecodeHint(ParquetDecodeHint.MONOTONIC, 0);
        }
        final PageFrameCursor cursor = scan.getPageFrameCursor();
        final TableReaderSnapshot snapshot = cursor instanceof TablePageFrameCursor table ? table.getTableReader().getSharedPartitions() : null;
        nativePages = snapshot != null ? new SnapshotPages(snapshot) : null;
        gather.open(pages, cursor, nativePages, tracker);
    }

    /**
     * Adds the decodes of Parquet frames the publishes of the open execution made to {@code sink}.
     */
    @Override
    public void readEvidence(ExchangeEvidence sink) {
        sink.addFetchDecodes(pages != null ? pages.getDecodeCount() : 0);
    }

    /**
     * Releases the consumer's execution.
     */
    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        gather.release();
        if (nativePages != null) {
            failure = nativePages.release(failure);
            nativePages = null;
        }
        return Misc.freeBestEffort(failure, pages);
    }

    /**
     * Tells the publishes of the open execution that they return to each other's frames, see
     * {@link BatchFrameGather#revisitFrames}.
     */
    @Override
    public void revisit(long maxCachedBytes) {
        gather.revisitFrames(maxCachedBytes);
    }

    /**
     * Records frame {@code frame} of the scan, its {@code serial}-th, for later publishes.
     */
    void add(int serial, PageFrame frame) {
        if (isRecording) {
            synchronized (frames) {
                frames.add(serial, frame);
            }
        }
    }

    /**
     * Starts recording the frames of the scan's execution, which {@code cursor} reads: every frame, or for the rows of
     * an index read the frames of a table with Parquet partitions, see {@link #isIndexRowsDeferred()}.
     */
    void bind(PageFrameCursor cursor, RecordMetadata metadata, @Nullable MemoryTracker tracker) {
        isNative = cursor instanceof TablePageFrameCursor table && !table.getTableReader().hasParquetPartitions();
        isRecording = !isIndexRows || !isNative;
        if (isRecording) {
            frames.setMemoryTracker(tracker);
            frames.of(metadata, cursor);
        }
    }

    /**
     * Whether the open scan is an index read whose rows of decoded frames carry their frame row ids rather than their
     * values, for a fetch that reads them in key order: a read of a table with Parquet partitions.
     */
    boolean isIndexRowsDeferred() {
        return isIndexRows && isRecording;
    }

    /**
     * Whether the frame of the row of frame row id {@code handle} is a native frame.
     */
    boolean isNativeFrame(long handle) {
        synchronized (frames) {
            return frames.getFrameFormat(Rows.toPartitionIndex(handle)) == PartitionFormat.NATIVE;
        }
    }

    /**
     * Whether the open scan records its frames, and its rows carry frame row ids: always, and for the rows of an index
     * read where they are deferred, see {@link #isIndexRowsDeferred()}.
     */
    boolean isRecording() {
        return isRecording;
    }

    /**
     * Frees the frames of the scan's execution once the scan releases it.
     */
    void unbind() {
        Misc.free(frames);
    }
}
