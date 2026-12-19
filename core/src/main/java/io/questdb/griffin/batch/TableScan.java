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

import io.questdb.cairo.AbstractPartitionFrameCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.FullPartitionFrameCursorFactory;
import io.questdb.cairo.IntervalPartitionFrameCursorFactory;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.lv.LiveViewRouting;
import io.questdb.griffin.engine.table.BwdTableReaderPageFrameCursor;
import io.questdb.griffin.engine.table.FwdTableReaderPageFrameCursor;
import io.questdb.griffin.engine.table.TablePageFrameCursor;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The table snapshot of one execution, or the frames of another source such as a Parquet file, handed out as morsels
 * in scan order. Frames are read from the snapshot only as morsels are claimed, so partitions past the rows a query
 * needs are never opened. A native frame is cut into morsels of at most {@link #MORSEL_ROW_LIMIT} rows; a Parquet
 * frame is one morsel, because its rows are decoded together, and so is a frame that an index reads. Claims are
 * serialized by the caller.
 */
public final class TableScan implements MorselScan, RowRetention {
    static final int MORSEL_ROW_LIMIT = 64 * BatchRuntime.BATCH_ROW_COUNT;
    private final IntList columnIndexes;
    private final IntList columnSizeShifts;
    private final RecordCursor.Counter counter = new RecordCursor.Counter();
    private final @Nullable PageFrames frames;
    private final @Nullable IndexScan index;
    private final boolean isBackward;
    // a partition splits into frames as for one driver, see TableScanDescriptor#fixFrames
    private final boolean isFrameSplitFixed;
    // the live view whose in-memory tier the frames are routed through, or null
    private final @Nullable TableToken liveView;
    private final boolean isUpdate;
    // the runtime intervals of the frames or the keys of the index read can wait for WAL progress as the scan opens
    private final boolean isOpenWaiting;
    private final RecordMetadata metadata;
    private final PartitionFrameCursorFactory partitionFrames;
    private IndexReader coveredReader;
    private PageFrame frame;
    private int frameRow;
    private int frameRowHi;
    // the frame's position in the scan, or in the pass over the frames of one key of a read in key order
    private int frameSerial;
    private boolean isFrameDecoded;
    private PageFrameCursor openCursor;
    private TablePageFrameCursor pageFrameCursor;
    private TablePageFrameCursor tailCursor;
    private long rowHi;
    private long rowLo;
    private long rowsLeft;
    private long skipLeft;
    // the row ids a consumer reads besides those of the retainer, see #rowIds
    private RowIds requestedRowIds = RowIds.NONE;
    // the consumer that keeps rows of the scan by frame row id, for which the scan records its frames, or null
    private @Nullable ScanRows retainer;

    /**
     * The scan of the frames of a table that {@code readPath} keeps on them, see {@link ReadPathPolicy}. Owns
     * {@code index}, the index read of the scan, or null for a scan of frames. {@code liveView} names the live view
     * whose frames the scan routes through the view's in-memory tier, or is null. {@code isOpenWaiting}: see
     * {@link #waitsAtOpen}. {@code isFrameSplitFixed}: see {@link TableScanDescriptor#fixFrames}.
     */
    TableScan(ReadPathPolicy.ReadPath readPath, RecordMetadata metadata, PartitionFrameCursorFactory partitionFrames, IntList columnIndexes,
              IntList columnSizeShifts, boolean isBackward, @Nullable IndexScan index, @Nullable TableToken liveView, boolean isUpdate,
              boolean isOpenWaiting, boolean isFrameSplitFixed) {
        readPath.onBuild(ReadPathPolicy.Path.MAPPED);
        assert liveView == null || index == null;
        this.isUpdate = isUpdate;
        this.isOpenWaiting = isOpenWaiting;
        assert !isUpdate || !isBackward;
        this.metadata = metadata;
        this.liveView = liveView;
        this.partitionFrames = partitionFrames;
        if (partitionFrames instanceof AbstractPartitionFrameCursorFactory factory && !factory.getTableToken().isLiveView()) {
            factory.setSnapshotColumns(columnIndexes, index == null && !isUpdate);
        }
        this.columnIndexes = columnIndexes;
        this.columnSizeShifts = columnSizeShifts;
        this.isBackward = isBackward;
        this.isFrameSplitFixed = isFrameSplitFixed;
        this.index = index;
        this.frames = null;
    }

    /**
     * A forward scan of the {@code metadata} columns of the frames that {@code frames} opens, which the scan owns.
     */
    public TableScan(RecordMetadata metadata, PageFrames frames) {
        this(metadata, frames, false, null);
    }

    TableScan(RecordMetadata metadata, PageFrames frames, boolean isBackward, @Nullable IndexScan index) {
        this.metadata = metadata;
        this.frames = frames;
        this.partitionFrames = null;
        this.columnIndexes = null;
        this.columnSizeShifts = null;
        this.isBackward = isBackward;
        this.isFrameSplitFixed = false;
        this.isUpdate = false;
        this.isOpenWaiting = false;
        this.index = index;
        this.liveView = null;
    }

    /**
     * Whether the scan evaluates, as it opens, runtime intervals that can wait for WAL progress, or reads the keys of its
     * index read from a sub-query whose open can, which the open then does in a step that can suspend, see
     * {@link BatchOpen#await}: a wait leaves the scan unopened, to open again once it ends.
     */
    @Override
    public boolean waitsAtOpen() {
        return isOpenWaiting;
    }

    @Override
    public void close() {
        release();
        pageFrameCursor = Misc.free(pageFrameCursor);
        Misc.free(partitionFrames);
        Misc.free(frames);
        Misc.free(index);
        retainer = Misc.free(retainer);
    }

    long getUpdateTxn() {
        assert isUpdate;
        return ((TablePageFrameCursor) pageFrameCursor).getTableReader().getTxn();
    }

    @Override
    public boolean isUpdate() {
        return isUpdate;
    }

    public int getColumnCount() {
        return metadata.getColumnCount();
    }

    @Nullable int[] getCoveringMapping() {
        return index != null ? index.getCoveringMapping() : null;
    }

    @Override
    public TableScan getFrameScan() {
        return this;
    }

    @Override
    public boolean hasMappedPages() {
        return true;
    }

    public RecordMetadata getMetadata() {
        return metadata;
    }

    /**
     * The frames of the execution in scan order, valid until {@link #release()}.
     */
    public PageFrameCursor getPageFrameCursor() {
        return openCursor;
    }

    /**
     * Whether the scan reads its frames, and the rows of each, from the last to the first.
     */
    public boolean isBackward() {
        return isBackward;
    }

    /**
     * Serves rows {@code [lo, hi)} of a scan of frames, counted in scan order, until the next {@link #open}. Call it
     * before the first claim.
     */
    @Override
    public void limitRows(long lo, long hi) {
        assert 0 <= lo && lo <= hi && frameSerial == 0 && index == null;
        rowLo = lo;
        rowHi = hi;
        rewind();
    }

    public SymbolTable newSymbolTable(int columnIndex) {
        return openCursor.newSymbolTable(columnIndex);
    }

    @Override
    public MorselReader newReader(CairoConfiguration configuration, int batchRowCount, @Nullable BatchLatestPredicate predicate) {
        return new MorselSource(configuration, this, batchRowCount, predicate);
    }

    @Override
    public void open(SqlExecutionContext executionContext) throws SqlException {
        if (frames != null) {
            openCursor = frames.open(executionContext);
        } else {
            if (pageFrameCursor == null) {
                pageFrameCursor = newPageCursor(isBackward, executionContext);
            }
            final TablePageFrameCursor tableCursor = openTableCursor(executionContext);
            openCursor = liveView != null ? routeLiveView(tableCursor, executionContext) : tableCursor;
            if (index != null) {
                try {
                    index.open(tableCursor, executionContext);
                } catch (QueryPendingException e) {
                    // the open of the key sub-query waits: the scan opens again once the wait ends
                    releaseScan();
                    throw e;
                }
            }
        }
        if (retainer != null) {
            retainer.bind(openCursor, metadata, executionContext.getMemoryTracker());
        }
        rowLo = 0;
        rowHi = Long.MAX_VALUE;
        frameSerial = 0;
        resetClaims();
    }

    @Override
    public void release() {
        final TablePageFrameCursor tail = tailCursor;
        tailCursor = null;
        try {
            releaseScan();
        } catch (Throwable th) {
            Misc.free(tail, th);
            throw th;
        }
        Misc.free(tail);
    }

    /**
     * Gives the scan's rows the ids {@code rowIds}, which a consumer reads besides those of the retainer: the frame row
     * ids by which a sort breaks ties and an aggregate orders first and last values, or the ordinals of a filtered live
     * view, see {@link #rowIds()}.
     */
    void requestRowIds(RowIds rowIds) {
        assert !isUpdate && rowIds != RowIds.TABLE;
        requestedRowIds = rowIds;
    }

    /**
     * Keeps the rows of the scan for a consumer that names them by frame row id and publishes the {@code columns} of
     * them later, see {@link ScanRows#ScanRows}; the scan records its frames for it. A scan keeps the rows of one
     * consumer, so a second consumer that asks fails: the planner shares the rows of one consumer or retains none.
     */
    @Override
    public ScanRows retainRows(@Nullable IntList columns, @Nullable IntHashSet earlyColumns, boolean isScanOrder) {
        return retain(new ScanRows(this, columns, earlyColumns, isScanOrder, false));
    }

    /**
     * The scan itself, whose rows a consumer retains by their frame row ids, see {@link #retainRows}, unless they are
     * the rows of an UPDATE, which no consumer retains, or an index that covers the columns reads their values.
     */
    @Override
    public @Nullable RowRetention rowRetention() {
        return getCoveringMapping() == null && !isUpdate ? this : null;
    }

    /**
     * Keeps the rows an index read defers over Parquet partitions for the fetch that reads them in key order, see
     * {@link ScanRows#isIndexRowsDeferred()}. Fails as {@link #retainRows} does.
     */
    ScanRows retainIndexRows() {
        assert index != null;
        return retain(new ScanRows(this, null, null, false, true));
    }

    /**
     * The ids the rows of the open scan carry, see {@link BatchView#getRowId}.
     */
    RowIds rowIds() {
        if (isUpdate) {
            return RowIds.TABLE;
        }
        return retainer != null && retainer.isRecording() ? RowIds.FRAME : requestedRowIds;
    }

    /**
     * The columns of a decoded frame the scan decodes first, see {@link ScanRows#getEarlyColumns()}, or null for every
     * column.
     */
    @Nullable IntHashSet earlyColumns() {
        return retainer != null ? retainer.getEarlyColumns() : null;
    }

    /**
     * Whether the open scan is an index read that publishes the frame row ids of the rows it selects in a decoded frame
     * rather than their values, see {@link ScanRows#isIndexRowsDeferred()}.
     */
    boolean isIndexRowsDeferred() {
        return retainer != null && retainer.isIndexRowsDeferred();
    }

    private ScanRows retain(ScanRows rows) {
        if (retainer != null) {
            Misc.free(rows);
            throw new IllegalStateException("table scan rows are retained already");
        }
        assert !isUpdate;
        retainer = rows;
        return rows;
    }

    private void releaseScan() {
        if (retainer != null) {
            retainer.unbind();
        }
        coveredReader = null;
        frame = null;
        if (index != null) {
            index.release();
        }
        Throwable failure = null;
        if (openCursor != null) {
            final PageFrameCursor cursor = openCursor;
            openCursor = null;
            try {
                if (frames != null) {
                    frames.release();
                } else {
                    cursor.close();
                }
            } catch (Throwable th) {
                failure = th;
            }
        }
        if (partitionFrames instanceof IntervalPartitionFrameCursorFactory intervalFrames && intervalFrames.getIntervalModel() != null) {
            try {
                intervalFrames.getIntervalModel().cursorClosed();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * The rows of the scan when its snapshot tells them without counting, as legacy's cursor reports a size, or -1.
     */
    @Override
    public long reportedSize() {
        return openCursor.hasActivePushdownFilter() ? -1 : openCursor.size();
    }

    /**
     * The rows of the scan, counted without reading them, as legacy's cursor calculates its size. Call it before the
     * first claim.
     */
    @Override
    public long calculateSize() {
        assert frameSerial == 0;
        if (openCursor.hasActivePushdownFilter()) {
            return -1;
        }
        final long size = openCursor.size();
        if (size > -1) {
            return size;
        }
        counter.clear();
        openCursor.calculateSize(counter);
        openCursor.toTop();
        return counter.get();
    }

    long claimedScanRows() {
        return rowHi - rowsLeft - skipLeft;
    }

    ColumnMapping getColumnMapping() {
        return openCursor.getColumnMapping();
    }

    boolean isExternal() {
        return openCursor.isExternal();
    }

    /**
     * Whether an index selects the rows of the scan, whose count is then unknown.
     */
    @Override
    public boolean isIndexed() {
        return index != null;
    }

    @Nullable String sampleIndex(SqlExecutionContext context) throws SqlException {
        assert index != null;
        try {
            open(context);
            return index.frameScanReason();
        } finally {
            release();
        }
    }

    @Override
    public boolean isUsingIndex() {
        return index != null && index.isIndexRead();
    }

    @Override
    public boolean supportsFilteredRewind() {
        return partitionFrames != null && liveView == null && !isUpdate && (index == null || !index.isLatest());
    }

    /**
     * Whether a morsel delivers its rows from the last to the first: an index reads the rows of a frame in the
     * direction of the index, whatever order the frames come in.
     */
    boolean isRowBackward() {
        return index != null ? index.isRowBackward() : isBackward;
    }

    /**
     * Hands the next morsel to {@code target}, reading the next frame from the snapshot when the current one is used
     * up; false when the scan has no more rows. The frame stays valid while its morsels are claimed, because only a
     * claim moves the snapshot to the next frame. A latest read ends once it has found every key.
     */
    boolean nextMorsel(MorselSource target) {
        return nextMorsel(target, MORSEL_ROW_LIMIT);
    }

    boolean nextMorsel(MorselSource target, int maxRows) {
        if (rowsLeft == 0 || index != null && index.isComplete()) {
            return false;
        }
        while (frameRow == frameRowHi) {
            if (!nextFrame()) {
                return false;
            }
        }
        final boolean isWholeFrame = target.isWholeFrameRequired() || coveredReader == null && (isFrameDecoded || index != null && index.requiresWholeNativeFrame());
        final int rowLimit = coveredReader == null ? maxRows : BatchRuntime.BATCH_ROW_COUNT;
        if (isRowBackward() != (tailCursor != null)) {
            final int lo = (int) Math.max(isWholeFrame ? frameRow : Math.max(frameRow, frameRowHi - rowLimit), frameRowHi - rowsLeft);
            assert lo < frameRowHi;
            target.claim(frame, frameSerial, isFrameDecoded, lo, frameRowHi, -1);
            rowsLeft -= frameRowHi - lo;
            frameRowHi = lo;
        } else {
            final int hi = (int) Math.min(isWholeFrame ? frameRowHi : Math.min(frameRowHi, (long) frameRow + rowLimit), frameRow + rowsLeft);
            assert hi > frameRow;
            target.claim(frame, frameSerial, isFrameDecoded, frameRow, hi, requestedRowIds == RowIds.ORDINAL ? claimedScanRows() - frameRow : -1);
            rowsLeft -= hi - frameRow;
            frameRow = hi;
        }
        if (index != null) {
            index.claim(frame, target, coveredReader);
        }
        return true;
    }

    IntList trackLatestKeyOrder() {
        assert index != null;
        return index.trackLatestKeyOrder();
    }

    /** The original cursor keeps its symbol tables while this cursor visits the same snapshot's frames from the other end. */
    @Override
    public boolean openTail(SqlExecutionContext context) throws SqlException {
        if (!(partitionFrames instanceof AbstractPartitionFrameCursorFactory factory) || factory.getSnapshot() == null
                || index != null || liveView != null || isUpdate || requestedRowIds == RowIds.ORDINAL || rowLo != 0 || rowHi != Long.MAX_VALUE
                || partitionFrames.isNonDeterministic() || openCursor.hasActivePushdownFilter()) {
            return false;
        }
        assert frameSerial == 0 && tailCursor == null;
        tailCursor = newPageCursor(!isBackward, context);
        try {
            tailCursor.of(context, partitionFrames.getCursor(context, columnIndexes,
                    isBackward ? PartitionFrameCursorFactory.ORDER_ASC : PartitionFrameCursorFactory.ORDER_DESC));
        } catch (Throwable th) {
            Misc.free(tailCursor, th);
            tailCursor = null;
            throw th;
        }
        return true;
    }

    private TablePageFrameCursor newPageCursor(boolean backward, SqlExecutionContext context) {
        final int workerCount = isFrameSplitFixed ? 1 : BatchRuntime.executionDriverCount(context);
        return backward
                ? new BwdTableReaderPageFrameCursor(columnIndexes, columnSizeShifts, partitionFrames.getPushdownFilterConditions(), workerCount)
                : new FwdTableReaderPageFrameCursor(columnIndexes, columnSizeShifts, partitionFrames.getPushdownFilterConditions(), workerCount);
    }

    private TablePageFrameCursor openTableCursor(SqlExecutionContext executionContext) throws SqlException {
        try {
            return pageFrameCursor.of(executionContext, partitionFrames.getCursor(executionContext, columnIndexes,
                    isBackward ? PartitionFrameCursorFactory.ORDER_DESC : PartitionFrameCursorFactory.ORDER_ASC));
        } catch (Throwable th) {
            Misc.free(pageFrameCursor, th);
            throw th;
        }
    }

    /**
     * The frames of the live view: the table's frames and those of the view's pinned in-memory slot, or the table's
     * alone when the slot cannot serve the read. A slot newer than the table snapshot opens the snapshot again, a
     * bounded number of times.
     */
    private PageFrameCursor routeLiveView(TablePageFrameCursor tableCursor, SqlExecutionContext executionContext) throws SqlException {
        if (partitionFrames instanceof AbstractPartitionFrameCursorFactory factory && factory.getSnapshot() instanceof LiveViewRouting.Snapshot snapshot) {
            return snapshot.routeFrames(executionContext, tableCursor, isBackward, metadata);
        }
        final LiveViewInstance instance = executionContext.getCairoEngine().getLiveViewRegistry().getViewInstance(liveView.getTableName());
        if (instance == null) {
            return tableCursor;
        }
        for (int attempt = 0; ; attempt++) {
            final PageFrameCursor routed = LiveViewRouting.routeFrames(executionContext, tableCursor, isBackward, instance, metadata,
                    attempt >= LiveViewRouting.MAX_STALE_DISK_RETRIES);
            if (routed != null) {
                return routed;
            }
            tableCursor = openTableCursor(executionContext);
        }
    }

    /**
     * Borrows the only frame of a small table until the scan closes. A short first frame (e.g. a column top or
     * a configured frame split) leaves the cursor at the start for the regular drivers.
     */
    @Nullable PageFrame trySingleFrame() {
        assert frameSerial == 0;
        if (retainer != null || rowIds() != RowIds.NONE || rowLo != 0 || rowHi != Long.MAX_VALUE) {
            return null;
        }
        final long size = reportedSize();
        if (size > 0 && size <= BatchRuntime.BATCH_ROW_COUNT && pageFrameCursor.getTableReader().getPartitionCount() == 1
                && !pageFrameCursor.getTableReader().hasParquetPartitions()) {
            final PageFrame next = openCursor.next();
            if (next != null && next.getFormat() == PartitionFormat.NATIVE && next.getPartitionHi() - next.getPartitionLo() == size) {
                for (int i = 0, n = getColumnCount(); i < n; i++) {
                    if (next.getPageAddress(i) == 0) {
                        openCursor.toTop();
                        return null;
                    }
                }
                return next;
            }
            openCursor.toTop();
        }
        return null;
    }

    boolean canReadSingleFrame() {
        return partitionFrames instanceof FullPartitionFrameCursorFactory && !partitionFrames.isNonDeterministic()
                && liveView == null && !isBackward && index == null && !isUpdate;
    }

    @Nullable PageFrame nextFullFrame() {
        assert !isBackward && index == null && skipLeft == 0 && rowsLeft == Long.MAX_VALUE;
        while (nextFrame()) {
            if (frameRow < frameRowHi) {
                return frame;
            }
        }
        return null;
    }

    private boolean nextFrame() {
        while (true) {
            final PageFrame next = tailCursor != null ? tailCursor.next()
                    : skipLeft > 0 && !openCursor.hasActivePushdownFilter() ? openCursor.next(skipLeft) : openCursor.next();
            if (next == null) {
                if (index != null && index.nextKey()) {
                    openCursor.toTop();
                    frameSerial = 0;
                    continue;
                }
                return false;
            }
            final long rowCount = next.getPartitionHi() - next.getPartitionLo();
            if (skipLeft >= rowCount) {
                skipLeft -= rowCount;
                continue;
            }
            frame = next;
            coveredReader = index != null ? index.coveringReader(frame) : null;
            if (retainer != null) {
                retainer.add(frameSerial, next);
            }
            frameSerial++;
            isFrameDecoded = next.getFormat() == PartitionFormat.PARQUET;
            // the skipped rows come first in scan order: the last rows of a frame read backward
            frameRow = isBackward ? 0 : (int) skipLeft;
            frameRowHi = (int) (isBackward ? rowCount - skipLeft : rowCount);
            skipLeft = 0;
            return true;
        }
    }

    private void resetClaims() {
        coveredReader = null;
        frame = null;
        frameRow = frameRowHi = 0;
        skipLeft = rowLo;
        rowsLeft = index != null && index.isEmpty() ? 0 : rowHi - rowLo;
    }

    @Override
    public void rewind() {
        openCursor.toTop();
        frameSerial = 0;
        if (index != null) {
            index.rewind();
        }
        resetClaims();
    }

    /**
     * The ids a scan gives the rows it publishes, see {@link #rowIds()}.
     */
    enum RowIds {
        NONE,
        /**
         * The frame row id of the row with the frame's position in the scan counted from one, which
         * {@link RetainedRows#locator(long)} turns into the frame row id of the scan's frames.
         */
        FRAME,
        /**
         * The position of the row among the rows the scan claims, see {@link #claimedScanRows()}.
         */
        ORDINAL,
        /**
         * The row id of the table, valid in the transaction of the scan's snapshot, which an UPDATE writes.
         */
        TABLE
    }

    /**
     * The page frames of a scan of something other than a table.
     */
    public interface PageFrames extends QuietCloseable {

        /**
         * Opens the frames of one execution; they stay valid until {@link #release()}.
         */
        PageFrameCursor open(SqlExecutionContext executionContext) throws SqlException;

        void release();
    }
}
