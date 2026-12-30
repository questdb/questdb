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

package io.questdb.griffin.engine.table;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.async.AdaptiveDispatchLimit;
import io.questdb.cairo.sql.async.PageFrameReduceTask;
import io.questdb.cairo.sql.async.PageFrameSequence;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.DirectLongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rows;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * Used to handle the LIMIT -N clause with the descending timestamp order case. To do so, this cursor
 * accumulates the row ids in a buffer and only then starts the iteration. That's necessary to preserve
 * the timestamp-based order in the result set. The buffer is filled in from bottom to top.
 * <p>
 * Here is an illustration of the described problem:
 * <pre>
 * row iteration order    frames                      frame iteration order
 *         |            [ row 0   <- frame 0 start           /\
 *         |              row 1                              |
 *         |              row 2 ] <- frame 0 end             |
 *         |            [ row 3   <- frame 1 start           |
 *        \/              row 4 ] <- frame 1 end             |
 * </pre>
 * A negative LIMIT over a join whose master the cursor reads goes on to older rows through {@link #readOlderRows()},
 * and returns to the rows it keeps through {@link #readRows(DirectLongList)}. The frame sequence reads the frames last
 * to first in scan order, so a frame with a higher index holds older rows.
 * <p>
 * Over an {@link AsyncFilterFanOut}, the LIMIT counts the rows the query returns above the scan, and the cursor returns
 * the last rows that pass the filter and return as many of them, without the ones that return none.
 */
class AsyncFilteredNegativeLimitRecordCursor implements AbstractAsyncFilteredRecordCursorFactory.RecordFreer, LastRowsCursor {
    private static final Log LOG = LogFactory.getLog(AsyncFilteredNegativeLimitRecordCursor.class);
    // Each read of older rows covers this many times the rows read before it, so the join over the
    // master rows rewinds a logarithmic number of times.
    private static final long ROW_COUNT_GROWTH = 2;
    private final AdaptiveDispatchLimit dispatchLimit;
    // Used for random access: we may have to deserialize Parquet page frame.
    private final PageFrameMemoryPool frameMemoryPool;
    private final boolean hasDescendingOrder;
    // The cursor returns the master rows of a join under a negative LIMIT, which may read older rows.
    private final boolean isJoinMaster;
    // The rows of the first frame a join's master reads; 0 gives every frame the regular size.
    // The step between the rows of an older frame the cursor returns, in scan order.
    private final long olderFrameRowStep;
    private final int rampStartRowCount;
    private final PageFrameMemoryRecord record;
    // The buffered rows start at bufferLo; the ones before rowLo are older than the rows the cursor returns.
    private long bufferLo;
    private AsyncFilterFanOut fanOut;
    private int frameIndex;
    private int frameLimit;
    private PageFrameSequence<?> frameSequence;
    // Rows older than the buffered ones may pass the filter.
    private boolean hasOlderRows;
    private boolean isOpen;
    // The join read the cursor, see isRead(); until then the cursor has no size, as before it read its frames, even
    // once hasRows() read them.
    private boolean isRead;
    // The sequence dispatches the frames older than the buffered rows, newest first, for the LIMIT to read one by one.
    private boolean isStreamingOlderFrames;
    // The task of the older frame whose rows the cursor returns; it stays held until the LIMIT reads older rows.
    private long olderFrameCursor = -1;
    // The older frame the cursor returns from its next toTop(), whose rows end at olderFrameRowLimit; -1 while the
    // cursor returns buffered rows.
    private int olderFrameIndex = -1;
    // The rows of the older frame the cursor returns, in scan order: the index of the next one in olderFrameRows, and
    // the index past the last one.
    private long olderFrameRowEnd;
    private long olderFrameRowLimit;
    private long olderFrameRowPos;
    private DirectLongList olderFrameRows;
    private PageFrameMemoryRecord recordB;
    // The rows read so far that count toward the limit: the buffered rows, or the rows they return above the scan.
    private long rowCount;
    // The buffered rows the cursor returns end at rowHi.
    private long rowHi;
    // The row hasNext() returned last.
    private long rowId;
    private long rowIndex;
    // Artificial limit on remaining rows to be returned from this cursor.
    // It is typically copied from LIMIT clause on SQL statement.
    private long rowLimit;
    private long rowLo;
    // Buffer used to accumulate all filtered row ids.
    private DirectLongList rows;
    // The rows the cursor has not returned are those of the frames past unreadFrameIndex, and those of
    // frame unreadFrameIndex before local row unreadRowLimit in scan order.
    private int unreadFrameIndex;
    private long unreadRowLimit;

    /**
     * {@code isJoinMaster}: the cursor returns the master rows of a join under a negative LIMIT, which may read older
     * rows through {@link #readOlderRows()}. The cursor then buffers every row that passes the filter in the frames it
     * reads, up to the buffer's capacity, rather than only the rows of the limit, so that the older rows the buffer holds
     * need no new read of their frames, and its frames ramp up from {@code rampStartRowCount} rows to their regular
     * size, see {@link PageFrameSequence#rampUpFrameSizes(int)}, so that the join reads about as many of the last rows
     * as it needs. A {@code rampStartRowCount} of 0 gives every frame the regular size.
     */
    public AsyncFilteredNegativeLimitRecordCursor(
            @NotNull CairoConfiguration configuration,
            int scanDirection,
            int workerCount,
            boolean isJoinMaster,
            int rampStartRowCount
    ) {
        // close() only frees these once isOpen (set in of()), so a ctor failure must free the
        // already-allocated natives here; build them into locals so the catch can release them.
        PageFrameMemoryRecord record = null;
        PageFrameMemoryPool frameMemoryPool = null;
        try {
            record = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER);
            frameMemoryPool = new PageFrameMemoryPool(configuration);
        } catch (Throwable th) {
            Misc.free(record);
            Misc.free(frameMemoryPool);
            throw th;
        }
        this.record = record;
        this.hasDescendingOrder = scanDirection == RecordCursorFactory.SCAN_DIRECTION_BACKWARD;
        this.olderFrameRowStep = hasDescendingOrder ? -1 : 1;
        this.isJoinMaster = isJoinMaster;
        this.rampStartRowCount = isJoinMaster ? rampStartRowCount : 0;
        this.frameMemoryPool = frameMemoryPool;
        this.dispatchLimit = new AdaptiveDispatchLimit(configuration.getSqlParallelFilterDispatchLimit(), workerCount);
    }

    @Override
    public void close() {
        if (isOpen) {
            try {
                if (frameSequence != null) {
                    LOG.debug()
                            .$("closing [shard=").$(frameSequence.getShard())
                            .$(", frameCount=").$(frameLimit)
                            .I$();

                    collectOlderFrame(true);
                    cancelTasks();
                    frameSequence.reset();
                }
            } finally {
                Misc.free(frameMemoryPool);
                isOpen = false;
            }
        }
    }

    @Override
    public void collectFrameMemoryPools(ObjList<PageFrameMemoryPool> out) {
        out.add(frameMemoryPool);
    }

    @Override
    public void freeRecords() {
        Misc.free(record);
        Misc.free(recordB);
        Misc.free(frameMemoryPool);
    }

    @Override
    public Record getRecord() {
        return record;
    }

    @Override
    public Record getRecordB() {
        if (recordB != null) {
            return recordB;
        }
        recordB = new PageFrameMemoryRecord(record, PageFrameMemoryRecord.RECORD_B_LETTER);
        return recordB;
    }

    @Override
    public long getRowId() {
        return rowId;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return frameSequence.getSymbolTableSource().getSymbolTable(columnIndex);
    }

    @Override
    public boolean hasNext() {
        isRead = true;
        if (olderFrameRowPos != olderFrameRowEnd) {
            return returnOlderFrameRow();
        }
        // check for the first hasNext call
        if (frameIndex == -1) {
            fetchAllFrames();
        }
        if (rowIndex < rowHi) {
            rowId = rows.get(rowIndex);
            final PageFrameMemory frameMemory = frameMemoryPool.navigateTo(Rows.toPartitionIndex(rowId));
            record.init(frameMemory);
            record.setRowIndex(Rows.toLocalRowID(rowId));
            rowIndex++;
            return true;
        }
        return nextOlderFrameRow();
    }

    @Override
    public boolean hasOlderRows() {
        return rowLo > bufferLo || hasOlderRows;
    }

    @Override
    public boolean hasRows() {
        assert frameIndex == -1 : "the LIMIT asks for the master rows before the join reads them";
        fetchAllFrames();
        // the frames hold no row older than the buffered ones when they buffered none
        return rowLo < rowHi;
    }

    @Override
    public boolean isFanOutCountReached() {
        return fanOut != null && rowCount >= rowLimit;
    }

    /**
     * Whether the cursor returns the master rows of a join, whose older rows it may read through the tasks.
     */
    public boolean isJoinMaster() {
        return isJoinMaster;
    }

    @Override
    public boolean isOpen() {
        return isOpen;
    }

    @Override
    public boolean isRead() {
        return isRead;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return frameSequence.getSymbolTableSource().newSymbolTable(columnIndex);
    }

    @Override
    public long preComputedStateSize() {
        return frameIndex;
    }

    /**
     * Sets the rows the cursor returns from its next {@link #toTop()} to the rows that pass the filter before the ones
     * it returned: while the buffer can hold them, {@link #ROW_COUNT_GROWTH} times as many of the last rows, and then
     * the next older frame. The last rows come from the buffer, which holds every row that passes the filter in the
     * frames read so far, up to its capacity; under an {@link AsyncFilterFanOut}, which buffers only the rows of the
     * limit, the filter reads them again. The first read of an older frame has the sequence dispatch every older
     * frame, newest first, so that the workers filter the next frames while the join reads one; the frames ramp up
     * to their regular size, see {@link PageFrameSequence#rampUpFrameSizes(int)}, and the dispatch limit grows while
     * the LIMIT reads on, see {@link AdaptiveDispatchLimit}. Returns false, changing nothing, when no older row may
     * pass the filter.
     */
    @Override
    public boolean readOlderRows() {
        assert isRead() : "the LIMIT reads older rows after the join read the last ones";
        if (!hasOlderRows()) {
            return false;
        }
        if (olderFrameIndex == -1) {
            final long capacity = rows.getCapacity();
            if (rowLo > bufferLo) {
                rowLimit = Math.min(rowLimit * ROW_COUNT_GROWTH, capacity);
                rowHi = rowLo;
                rowLo = Math.max(bufferLo, capacity - rowLimit);
                return true;
            }
            if (fanOut == null && bufferLo > 0) {
                // The buffer holds every row that passes the filter in the frames read so far, and the join read them.
                unreadFrameIndex = frameIndex;
                unreadRowLimit = hasDescendingOrder ? frameRowCount(frameIndex) - 1 : 0;
            } else if (rowLo < rowHi) {
                unreadFrameIndex = Rows.toPartitionIndex(rows.get(rowLo));
                unreadRowLimit = Rows.toLocalRowID(rows.get(rowLo));
            }
            if (fanOut != null && rowLimit < capacity) {
                readLastRows(Math.min(rowLimit * ROW_COUNT_GROWTH, capacity));
                rowHi = rowLo;
                while (rowHi < capacity && isUnread(rows.get(rowHi))) {
                    rowHi++;
                }
                return true;
            }
            rowLo = capacity;
            rowHi = capacity;
            bufferLo = capacity;
        }
        int olderFrame = unreadFrameIndex;
        long olderRowLimit = unreadRowLimit;
        if (unreadRowCount(olderFrame, olderRowLimit) == 0) {
            if (olderFrame == frameLimit) {
                hasOlderRows = false;
                return false;
            }
            olderFrame++;
            olderRowLimit = untouchedRowLimit(olderFrame);
        }
        // the join read the frame before this one
        collectOlderFrame(false);
        if (!isStreamingOlderFrames) {
            frameSequence.toTop(olderFrame, frameLimit);
            ((AsyncFilterAtom) frameSequence.getAtom()).toTop();
            dispatchLimit.of(Long.MAX_VALUE);
            dispatchLimit.expectLimitedRead();
            isStreamingOlderFrames = true;
        }
        olderFrameIndex = olderFrame;
        olderFrameRowLimit = olderRowLimit;
        hasOlderRows = olderFrame < frameLimit;
        if (hasOlderRows) {
            unreadFrameIndex = olderFrame + 1;
            unreadRowLimit = untouchedRowLimit(unreadFrameIndex);
        }
        return true;
    }

    @Override
    public void readRows(DirectLongList rowIds) {
        final long capacity = rows.getCapacity();
        final long rowIdCount = rowIds.size();
        assert rowIdCount <= capacity;
        collectOlderFrame(false);
        if (isStreamingOlderFrames) {
            // the frames the workers filter ahead hold no row the LIMIT keeps
            cancelTasks();
            isStreamingOlderFrames = false;
        }
        olderFrameIndex = -1;
        hasOlderRows = false;
        for (long i = 0; i < rowIdCount; i++) {
            rows.set(capacity - 1 - i, rowIds.get(i));
        }
        rowLo = capacity - rowIdCount;
        bufferLo = rowLo;
        rowHi = capacity;
        rowIndex = rowLo;
    }

    @Override
    public void recordAt(Record record, long atRowId) {
        final PageFrameMemoryRecord frameMemoryRecord = (PageFrameMemoryRecord) record;
        frameMemoryPool.navigateTo(Rows.toPartitionIndex(atRowId), frameMemoryRecord);
        frameMemoryRecord.setRowIndex(Rows.toLocalRowID(atRowId));
    }

    @Override
    public long remainingMasterRowCount() {
        return 0;
    }

    @Override
    public void setParquetDecodeHint(ParquetDecodeHint hint) {
        frameMemoryPool.setParquetDecodeHint(hint);
    }

    @Override
    public long size() {
        if (!isRead || olderFrameIndex > -1) {
            return -1;
        }
        return rowHi - rowLo;
    }

    @Override
    public void toTop() {
        // The LIMIT rewinds the join only after readOlderRows() or readRows() released the older frame, so the
        // rewind leaves the frame to the next hasNext() to take.
        assert olderFrameCursor == -1 : "the join rewinds its master while the master holds an older frame";
        rowIndex = rowLo;
    }

    /**
     * The index of the first of the ascending local rows that is not below {@code localRow}.
     */
    private static long lowerBound(DirectLongList localRows, long localRow) {
        long lo = 0;
        long hi = localRows.size();
        while (lo < hi) {
            final long mid = (lo + hi) >>> 1;
            if (localRows.get(mid) < localRow) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    private CairoException buildInterruptionException() {
        return frameSequence.buildInterruptionException();
    }

    /**
     * Has the workers skip the tasks they did not start, waits for the started ones, and so for the memory they hold.
     * The frame sequence drops the cancellation when it rewinds.
     */
    private void cancelTasks() {
        if (frameLimit > -1) {
            frameSequence.cancel(SqlExecutionCircuitBreaker.STATE_OK);
            frameSequence.await();
        }
    }

    /**
     * Buffers the rows of the frame that return rows above the scan, up to the one that completes the limit, and
     * returns how many rows above the scan they return.
     * <p>
     * The read leaves {@link #hasOlderRows} false, so the LIMIT never reads older rows than these. That loses no row:
     * the counter counts the rows of each master row as the UNNEST over the scan does, the longest array of its
     * sources, see {@link io.questdb.griffin.engine.join.UnnestFanOut}, where a count-only JSON source counts the
     * elements the real one returns, and the planner keeps the count only under joins that return at least one row for each row of
     * the UNNEST, or none at all over an empty table. So once the count reaches the limit, the join returns at least
     * the rows the LIMIT keeps, or none. The LIMIT asserts it, see {@link MasterSuffixRows#isFanOutCountReached}.
     */
    private long collectFanOutRows(PageFrameReduceTask task) {
        final DirectLongList frameRows = task.getFilteredRows();
        final long frameSize = frameRows.size();
        final long frameStartRowCount = rowCount;
        if (task.isFanOutCounted()) {
            for (long i = 0; i < frameSize && rowCount < rowLimit; i += 2) {
                rows.set(--rowIndex, Rows.toRowID(frameIndex, frameRows.get(i)));
                rowCount += frameRows.get(i + 1);
            }
            fanOut.setRemainingRowLimit(rowLimit - rowCount);
        } else if (frameSize > 0) {
            if (fanOut.isCounting()) {
                frameSequence.awaitInFlightTasks();
                fanOut.stopWorkers();
            }
            countFanOutRows(task.getFrameMemory(), frameRows);
        }
        return rowCount - frameStartRowCount;
    }

    private void collectOlderFrame(boolean forceCollect) {
        if (olderFrameCursor > -1) {
            frameSequence.collect(olderFrameCursor, forceCollect);
            olderFrameCursor = -1;
            olderFrameRowPos = olderFrameRowEnd;
            // The record reads the page frame memory of the task, which is no longer ours.
            record.clear();
        }
    }

    /**
     * Buffers the last filtered rows of the frame, up to the limit, or for a join's master up to the buffer's
     * capacity, and returns how many rows the filter kept.
     */
    private long collectRows(DirectLongList frameRows) {
        final long frameRowCount = frameRows.size();
        if (frameRowCount > 0) {
            final long frameStartRowCount = rowCount;
            final long bufferRowLimit = isJoinMaster ? rows.getCapacity() : rowLimit;
            if (hasDescendingOrder) {
                for (long i = 0; i < frameRowCount && rowCount < bufferRowLimit; i++, rowCount++) {
                    rows.set(--rowIndex, Rows.toRowID(frameIndex, frameRows.get(i)));
                }
            } else {
                for (long i = frameRowCount - 1; i > -1 && rowCount < bufferRowLimit; i--, rowCount++) {
                    rows.set(--rowIndex, Rows.toRowID(frameIndex, frameRows.get(i)));
                }
            }
            hasOlderRows = rowCount - frameStartRowCount < frameRowCount || frameIndex < frameLimit;
        }
        return frameRowCount;
    }

    /**
     * Buffers rows as {@link #collectFanOutRows} does, of a frame whose filtered rows no thread counted.
     */
    private void countFanOutRows(PageFrameMemory frameMemory, DirectLongList frameRows) {
        final RecordFanOut ownerFanOut = fanOut.getOwnerFanOut();
        final SqlExecutionCircuitBreaker circuitBreaker = frameSequence.getCircuitBreaker();
        final long frameRowCount = frameRows.size();
        record.init(frameMemory);
        try {
            for (long i = 0; i < frameRowCount && rowCount < rowLimit; i++) {
                circuitBreaker.statefulThrowExceptionIfTripped();
                final long localRow = frameRows.get(hasDescendingOrder ? i : frameRowCount - 1 - i);
                record.setRowIndex(localRow);
                final long rowFanOut = ownerFanOut.getFanOut(record);
                if (rowFanOut > 0) {
                    rows.set(--rowIndex, Rows.toRowID(frameIndex, localRow));
                    rowCount += rowFanOut;
                }
            }
        } finally {
            ownerFanOut.releaseOversizedBuffers();
        }
    }

    private void fetchAllFrames() {
        if (frameLimit == -1) {
            if (rampStartRowCount > 0 && fanOut == null) {
                frameSequence.rampUpFrameSizes(rampStartRowCount);
            }
            frameSequence.prepareForDispatch();
            frameLimit = frameSequence.getFrameCount() - 1;
        }

        boolean allFramesActive = true;
        try {
            do {
                final long cursor = frameSequence.next(nextDispatchLimit(frameSequence.getTaskCount()), false);
                if (cursor > -1) {
                    PageFrameReduceTask task = frameSequence.getTask(cursor);
                    LOG.debug()
                            .$("collected [shard=").$(frameSequence.getShard())
                            .$(", frameIndex=").$(task.getFrameIndex())
                            .$(", frameCount=").$(frameSequence.getFrameCount())
                            .$(", active=").$(frameSequence.isActive())
                            .$(", cursor=").$(cursor)
                            .I$();

                    if (task.hasImmediateError()) {
                        throw task.buildError();
                    }

                    final boolean isFrameActive = frameSequence.isActive();
                    allFramesActive &= isFrameActive;
                    frameIndex = task.getFrameIndex();
                    final long foundRowCount = !isFrameActive ? 0 : fanOut != null ? collectFanOutRows(task) : collectRows(task.getFilteredRows());
                    dispatchLimit.onFrameCollected(foundRowCount, frameSequence.getFrameRowCount(frameIndex));

                    final boolean isLimitReached = rowCount >= rowLimit;
                    if (isFrameActive && !isLimitReached && task.hasDeferredFrameError()) {
                        throw task.buildError();
                    }
                    frameSequence.collect(cursor, isLimitReached);
                    if (isLimitReached) {
                        // The frames past the limit hold no row the query returns, nor an error it reports.
                        break;
                    }
                } else if (cursor == -2) {
                    break; // No frames to filter.
                } else {
                    Os.pause();
                }
            } while (frameIndex < frameLimit);
        } catch (Throwable e) {
            LOG.error().$("negative limit filter error [ex=").$(e).I$();
            throw e;
        }

        if (!allFramesActive) {
            throw buildInterruptionException();
        }
        cancelTasks();
        if (fanOut != null) {
            fanOut.clear();
        }
        bufferLo = rowIndex;
        rowLo = fanOut != null ? rowIndex : Math.max(rowIndex, rows.getCapacity() - rowLimit);
        rowIndex = rowLo;
        rowHi = rows.getCapacity();
    }

    private long frameRowCount(int frame) {
        return frameSequence.getFrameRowCount(frame);
    }

    /**
     * True when the row lies before the rows the cursor returned in scan order.
     */
    private boolean isUnread(long rowId) {
        final int rowFrameIndex = Rows.toPartitionIndex(rowId);
        if (rowFrameIndex != unreadFrameIndex) {
            return rowFrameIndex > unreadFrameIndex;
        }
        final long localRow = Rows.toLocalRowID(rowId);
        return hasDescendingOrder ? localRow > unreadRowLimit : localRow < unreadRowLimit;
    }

    /**
     * Takes the task of the older frame the cursor returns, the next one the sequence dispatches, and keeps its rows
     * before the ones the cursor returned. Returns false once the cursor took it: the task stays held until the LIMIT
     * reads older rows or the rows it keeps.
     */
    private boolean nextOlderFrame() {
        if (olderFrameIndex == -1 || olderFrameCursor > -1) {
            return false;
        }
        try {
            while (true) {
                final long cursor = frameSequence.next(
                        dispatchLimit.get(
                                frameSequence.getTaskCount(),
                                frameSequence.getUpcomingAverageFrameRowCount(dispatchLimit.getInitialLimit())
                        ),
                        false
                );
                if (cursor > -1) {
                    olderFrameCursor = cursor;
                    final PageFrameReduceTask task = frameSequence.getTask(cursor);
                    if (task.hasError()) {
                        throw task.buildError();
                    }
                    if (frameSequence.isActive()) {
                        assert task.getFrameIndex() == olderFrameIndex : "the sequence dispatches the older frames newest first";
                        olderFrameRows = task.getFilteredRows();
                        dispatchLimit.onFrameCollected(olderFrameRows.size(), frameRowCount(olderFrameIndex));
                        if (hasDescendingOrder) {
                            olderFrameRowPos = olderFrameRows.size() - 1;
                            olderFrameRowEnd = lowerBound(olderFrameRows, olderFrameRowLimit + 1) - 1;
                        } else {
                            olderFrameRowPos = 0;
                            olderFrameRowEnd = lowerBound(olderFrameRows, olderFrameRowLimit);
                        }
                        record.init(task.getFrameMemory());
                        return true;
                    }
                    // A stopped sequence filters no rows; a later task may carry the error that stopped it.
                    collectOlderFrame(false);
                } else if (cursor == -2) {
                    // The sequence dispatches every older frame the cursor takes, one task each, and only the
                    // cursor stops it without a reason, after it read them: no frame runs short, and a stop with a
                    // reason throws from next().
                    assert false : "the sequence ran out of frames before older frame " + olderFrameIndex;
                    throw buildInterruptionException();
                } else {
                    Os.pause();
                }
            }
        } catch (Throwable e) {
            LOG.error().$("negative limit filter error [ex=").$(e).I$();
            throw e;
        }
    }

    private int nextDispatchLimit(int taskCount) {
        if (fanOut != null && frameIndex == -1) {
            // counting the rows above may parse large values, so the last frame alone tells first whether the read
            // needs older ones
            return Math.min(dispatchLimit.getInitialLimit(), 1);
        }
        return dispatchLimit.get(taskCount, frameSequence.getUpcomingAverageFrameRowCount(dispatchLimit.getInitialLimit()));
    }

    private boolean nextOlderFrameRow() {
        while (olderFrameRowPos == olderFrameRowEnd) {
            if (!nextOlderFrame()) {
                return false;
            }
        }
        return returnOlderFrameRow();
    }

    private void readLastRows(long rowLimit) {
        frameSequence.toTop();
        ((AsyncFilterAtom) frameSequence.getAtom()).toTop();
        reset(rowLimit);
        fetchAllFrames();
    }

    private void reset(long rowLimit) {
        this.rowLimit = rowLimit;
        dispatchLimit.of(rowLimit);
        frameIndex = -1;
        rowIndex = rows.getCapacity();
        bufferLo = rowIndex;
        rowLo = rowIndex;
        rowHi = rowIndex;
        rowCount = 0;
        hasOlderRows = false;
    }

    private boolean returnOlderFrameRow() {
        final long localRow = olderFrameRows.get(olderFrameRowPos);
        olderFrameRowPos += olderFrameRowStep;
        record.setRowIndex(localRow);
        rowId = Rows.toRowID(olderFrameIndex, localRow);
        return true;
    }

    private long unreadRowCount(int frame, long rowLimit) {
        return hasDescendingOrder ? frameRowCount(frame) - 1 - rowLimit : rowLimit;
    }

    private long untouchedRowLimit(int frame) {
        return hasDescendingOrder ? -1 : frameRowCount(frame);
    }

    /**
     * The page frame tasks the cursor may keep in flight when it fetches its next frame.
     */
    @TestOnly
    int getDispatchLimit() {
        return nextDispatchLimit(AdaptiveDispatchLimit.UNKNOWN_TASK_COUNT);
    }

    /**
     * {@code fanOut}: the fan-out of the sequence's atom, or null, see {@link AsyncFilterFanOut#setRowLimit}.
     */
    void of(PageFrameSequence<?> frameSequence, long rowLimit, DirectLongList negativeLimitRows, @Nullable AsyncFilterFanOut fanOut) {
        this.isOpen = true;
        isRead = false;
        this.frameSequence = frameSequence;
        this.frameLimit = -1;
        this.rows = negativeLimitRows;
        this.fanOut = fanOut;
        olderFrameCursor = -1;
        olderFrameIndex = -1;
        isStreamingOlderFrames = false;
        olderFrameRowEnd = 0;
        olderFrameRowPos = 0;
        reset(rowLimit);
        frameMemoryPool.setMemoryTracker(frameSequence.getMemoryTracker());
        ((AsyncFilterAtom) frameSequence.getAtom()).setParentUsedColumns(null);
        frameMemoryPool.of(frameSequence.getPageFrameAddressCache());
        record.of(frameSequence.getSymbolTableSource());
        if (recordB != null) {
            recordB.of(frameSequence.getSymbolTableSource());
        }
    }
}
