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
import io.questdb.cairo.ImplicitCastException;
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
import io.questdb.std.IntHashSet;
import io.questdb.std.Misc;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * Returns the rows the parallel filter keeps, in scan order. A read its reader may stop early, such as one under a
 * LIMIT, keeps as many page frame tasks in flight as {@link AdaptiveDispatchLimit} allows, and cancels the ones no
 * worker started when the reader stops. Such a read of a scan that ramps up, see {@link #rampStartRowCount}, filters
 * its first small frames on the owner thread, so a reader that finds its rows there opens no further partition and
 * wakes no worker.
 */
class AsyncFilteredRecordCursor implements AbstractAsyncFilteredRecordCursorFactory.RecordFreer, RecordCursor {
    private static final Log LOG = LogFactory.getLog(AsyncFilteredRecordCursor.class);
    private final AdaptiveDispatchLimit dispatchLimit;
    // Used for random access: we may have to deserialize Parquet page frame.
    private final PageFrameMemoryPool frameMemoryPool;
    private final boolean hasDescendingOrder;
    // The rows of the first page frame of a read a LIMIT above may stop, whose frames then grow to their regular size,
    // see PageFrameCursor#rampUpFrameSizes(int), and the most rows the owner thread filters before it dispatches
    // tasks; 0 when every frame has its regular size.
    private final int rampStartRowCount;
    private final PageFrameMemoryRecord record;
    private boolean allFramesActive;
    private long cursor = -1;
    private int frameIndex;
    private int frameLimit;
    private long frameRowCount;
    private long frameRowIndex;
    private PageFrameSequence<?> frameSequence;
    private boolean hasLimitAbove;
    // The read returned every row, so the next one is not expected to stop early.
    private boolean isExhausted;
    private boolean isOpen;
    private long locallyFilteredRowCount;
    // The OG rows remaining, used to reset the counter when re-running cursor from top().
    private long ogRowsRemaining;
    private PageFrameMemoryRecord recordB;
    private DirectLongList rows;
    // Artificial limit on remaining rows to be returned from this cursor.
    // It is typically copied from LIMIT clause on SQL statement.
    private long rowsRemaining;

    /**
     * {@code rampStartRowCount}: the rows of the first page frame of a read that a LIMIT above may stop, see
     * {@link #expectLimitedIteration}, 0 for frames of the regular size.
     */
    public AsyncFilteredRecordCursor(
            @NotNull CairoConfiguration configuration,
            int scanDirection,
            int workerCount,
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
        this.hasDescendingOrder = scanDirection == RecordCursorFactory.SCAN_DIRECTION_BACKWARD;
        this.record = record;
        this.frameMemoryPool = frameMemoryPool;
        this.dispatchLimit = new AdaptiveDispatchLimit(configuration.getSqlParallelFilterDispatchLimit(), workerCount);
        this.rampStartRowCount = rampStartRowCount;
    }

    @Override
    public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, RecordCursor.Counter counter) {
        if (frameIndex == -1) {
            fetchNextFrame(true);
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
        }

        if (rowsRemaining < 1) {
            return;
        }

        // We have rows in the current frame we still need to dispatch
        if (frameRowIndex < frameRowCount) {
            long frameRowsLeft = Math.min(frameRowCount - frameRowIndex, rowsRemaining);
            rowsRemaining -= frameRowsLeft;
            frameRowIndex += frameRowsLeft;
            counter.add(frameRowsLeft);
            if (rowsRemaining < 1) {
                frameSequence.cancel(SqlExecutionCircuitBreaker.STATE_OK);
                return;
            }
        }

        // Release the previous queue item.
        // There is no identity check here because this check
        // had been done when 'cursor' was assigned.
        collectCursor(false);

        while (hasMoreFrames()) {
            fetchNextFrame(true);
            if (frameRowCount > 0 && frameRowIndex < frameRowCount) {
                long frameRowsLeft = Math.min(frameRowCount - frameRowIndex, rowsRemaining);
                rowsRemaining -= frameRowsLeft;
                frameRowIndex += frameRowsLeft;
                counter.add(frameRowsLeft);
                if (rowsRemaining < 1) {
                    frameSequence.cancel(SqlExecutionCircuitBreaker.STATE_OK);
                    return;
                } else {
                    collectCursor(false);
                }
            }

            if (!allFramesActive) {
                throw buildInterruptionException();
            }

            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
        }

        if (!allFramesActive) {
            throw buildInterruptionException();
        }
    }

    @Override
    public void close() {
        if (isOpen) {
            try {
                if (frameSequence != null) {
                    LOG.debug()
                            .$("closing [shard=").$(frameSequence.getShard())
                            .$(", frameIndex=").$(frameIndex)
                            .$(", frameCount=").$(frameLimit)
                            .$(", frameId=").$(frameSequence.getId())
                            .$(", cursor=").$(cursor)
                            .I$();

                    collectCursor(true);
                    cancelTasks();
                    if (frameSequence.getFrameCount() > 0) {
                        frameSequence.await();
                    }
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
    public void expectLimitedIteration() {
        dispatchLimit.expectLimitedRead();
        hasLimitAbove = true;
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
    public SymbolTable getSymbolTable(int columnIndex) {
        return frameSequence.getSymbolTableSource().getSymbolTable(columnIndex);
    }

    @Override
    public boolean hasNext() {
        // Check for the first hasNext call.
        if (frameIndex == -1) {
            fetchNextFrame(false);
        }

        // Check for already reached row limit.
        if (rowsRemaining <= 0) {
            return false;
        }

        // We have rows in the current frame we still need to dispatch
        if (frameRowIndex < frameRowCount) {
            record.setRowIndex(rows.get(rowIndex()));
            frameRowIndex++;
            return checkLimit();
        }

        // Release the previous queue item.
        // There is no identity check here because this check
        // had been done when 'cursor' was assigned.
        collectCursor(false);

        // Do we have more frames?
        if (hasMoreFrames()) {
            fetchNextFrame(false);
            if (frameRowCount > 0 && frameRowIndex < frameRowCount) {
                record.setRowIndex(rows.get(rowIndex()));
                frameRowIndex++;
                return checkLimit();
            }
        }

        if (!allFramesActive) {
            throw buildInterruptionException();
        }
        isExhausted = isEveryFrameFetched();
        return false;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return frameSequence.getSymbolTableSource().newSymbolTable(columnIndex);
    }

    @Override
    public long preComputedStateSize() {
        return 0;
    }

    @Override
    public void recordAt(Record record, long atRowId) {
        frameMemoryPool.recordAt(record, atRowId);
    }

    @Override
    public void setParentUsedColumns(@Nullable IntHashSet columnIndexes) {
        ((AsyncFilterAtom) frameSequence.getAtom()).setParentUsedColumns(columnIndexes);
    }

    @Override
    public void setParquetDecodeHint(ParquetDecodeHint hint) {
        frameMemoryPool.setParquetDecodeHint(hint);
    }

    @Override
    public void setRecordAtRows(@Nullable RowIdSource source) {
        frameMemoryPool.setRecordAtRows(source);
    }

    @Override
    public long size() {
        return -1;
    }

    @Override
    public void skipRows(Counter rowCount, long maxRowsAfterSkip) {
        // The hint cannot clamp the decode of a frame, since the filter discards rows, but it bounds the rows the
        // reader asks for, which sizes the tasks in flight.
        dispatchLimit.onSkip(Math.max(frameRowCount - frameRowIndex, 0), rowCount.get(), maxRowsAfterSkip);
        if (frameIndex == -1) {
            fetchNextFrame(false);
        }

        long rowCountLeft = Math.min(rowsRemaining, rowCount.get());

        // We have rows in the current frame we still need to dispatch
        if (frameRowIndex < frameRowCount) {
            long frameRowsLeft = Math.min(frameRowCount - frameRowIndex, rowCountLeft);
            rowsRemaining -= frameRowsLeft;
            frameRowIndex += frameRowsLeft;
            rowCountLeft -= frameRowsLeft;
            rowCount.dec(frameRowsLeft);
            if (rowCountLeft == 0) {
                return;
            }
        }

        // Release the previous queue item.
        // There is no identity check here because this check
        // had been done when 'cursor' was assigned.
        collectCursor(false);

        while (hasMoreFrames()) {
            fetchNextFrame(false);
            if (frameRowCount > 0 && frameRowIndex < frameRowCount) {
                long frameRowsLeft = Math.min(frameRowCount - frameRowIndex, rowCountLeft);
                rowsRemaining -= frameRowsLeft;
                frameRowIndex += frameRowsLeft;
                rowCountLeft -= frameRowsLeft;
                rowCount.dec(frameRowsLeft);
                if (rowCountLeft == 0) {
                    return;
                }
            }

            collectCursor(false);

            if (!allFramesActive) {
                throw buildInterruptionException();
            }
        }
        isExhausted = isEveryFrameFetched();
    }

    @Override
    public void toTop() {
        collectCursor(false);
        cancelTasks();
        frameSequence.toTop();
        ((AsyncFilterAtom) frameSequence.getAtom()).toTop();
        dispatchLimit.toTop(isExhausted);
        isExhausted = false;
        locallyFilteredRowCount = 0;
        rowsRemaining = ogRowsRemaining;
        // Don't reset frameLimit here since its value is used to prepare frame sequence for dispatch only once.
        frameIndex = -1;
        frameRowIndex = -1;
        frameRowCount = -1;
        allFramesActive = true;
    }

    private CairoException buildInterruptionException() {
        return frameSequence.buildInterruptionException();
    }

    /**
     * Has the workers skip the tasks they did not start: the reader asks for no more of their rows. The frame sequence
     * drops the cancellation when it opens or rewinds.
     */
    private void cancelTasks() {
        if (frameSequence.getFrameCount() > 0) {
            frameSequence.cancel(SqlExecutionCircuitBreaker.STATE_OK);
        }
    }

    private boolean checkLimit() {
        if (--rowsRemaining < 0) {
            frameSequence.cancel(SqlExecutionCircuitBreaker.STATE_OK);
            return false;
        }
        return true;
    }

    private void collectCursor(boolean forceCollect) {
        if (cursor > -1) {
            frameSequence.collect(cursor, forceCollect);
            // It is necessary to clear 'cursor' value
            // because we updated frameIndex and loop can exit due to lack of frames.
            // Non-update of 'cursor' could cause double-free.
            cursor = -1;
            // We also need to clear the record as it's initialized with the task's
            // page frame memory that is now closed.
            record.clear();
        }
    }

    private void fetchNextFrame(boolean countOnly) {
        try {
            do {
                cursor = nextTask(countOnly);
                if (cursor > -1) {
                    PageFrameReduceTask task = frameSequence.getTask(cursor);
                    LOG.debug()
                            .$("collected [shard=").$(frameSequence.getShard())
                            .$(", frameIndex=").$(task.getFrameIndex())
                            .$(", frameCount=").$(frameSequence.getFrameCount())
                            .$(", frameId=").$(frameSequence.getId())
                            .$(", active=").$(frameSequence.isActive())
                            .$(", cursor=").$(cursor)
                            .I$();

                    if (task.hasError()) {
                        throw task.buildError();
                    }

                    allFramesActive &= frameSequence.isActive();
                    frameRowCount = task.getFilteredRowCount();
                    if (task.isCountOnly()) {
                        rows = null;
                    } else {
                        rows = task.getFilteredRows();
                        assert rows.size() == frameRowCount;
                    }
                    frameIndex = task.getFrameIndex();
                    frameRowIndex = 0;
                    if (!frameSequence.isActive()) {
                        frameRowCount = 0;
                    }
                    onFrameFetched();
                    if (frameRowCount > 0) {
                        initRecord(task.getFrameMemory());
                        break;
                    }
                    collectCursor(false);
                } else if (cursor == -2) {
                    frameRowIndex = 0;
                    frameRowCount = 0;
                    break; // no more frames to filter
                } else {
                    Os.pause();
                }
            } while (hasMoreFrames());
        } catch (Throwable th) {
            if (th instanceof CairoException ce) {
                if (ce.isInterruption() || ce.isCancellation()) {
                    LOG.error().$("filter error [ex=").$safe(ce.getFlyweightMessage()).I$();
                    throw buildInterruptionException();
                } else {
                    LOG.error().$("filter error [ex=").$(th).I$();
                    throw ce;
                }
            }
            LOG.error().$("filter error [ex=").$(th).I$();
            // Preserve typed user-facing errors (ImplicitCastException / NumericException)
            // raised via task.buildError() so the caller can recognise them.
            if (th instanceof ImplicitCastException || th instanceof NumericException) {
                throw (RuntimeException) th;
            }
            throw CairoException.nonCritical().put(th.getMessage());
        }
    }

    private boolean hasMoreFrames() {
        return frameIndex < frameLimit || !frameSequence.isReadyToDispatch();
    }

    private void initRecord(PageFrameMemory frameMemory) {
        if (frameMemoryPool.isRecordingKnownDecodedBytes()) {
            final long decodedBytes = frameMemory.getFullWindowDecodedBytes();
            if (decodedBytes > -1) {
                frameMemoryPool.recordKnownFrameDecodedBytes(frameIndex, decodedBytes);
            }
        }
        record.init(frameMemory);
    }

    private boolean isEveryFrameFetched() {
        return frameIndex > -1 && rowsRemaining > 0 && !hasMoreFrames();
    }

    /**
     * Whether the owner thread filters the next frame itself, before the frame sequence lists the frames of every
     * partition and wakes the workers: the rows of a few small frames may be all the LIMIT above needs.
     */
    private boolean isFilteredLocally(boolean countOnly) {
        return isRampedUp()
                && dispatchLimit.get() < Integer.MAX_VALUE
                && (!countOnly || rowsRemaining < Long.MAX_VALUE)
                && locallyFilteredRowCount < rampStartRowCount;
    }

    private boolean isRampedUp() {
        return rampStartRowCount > 0 && hasLimitAbove && dispatchLimit.isLimitedRead();
    }

    /**
     * Returns the cursor of the next frame's task, -1 to retry, or -2 when no frame is left.
     */
    private long nextTask(boolean countOnly) {
        if (!frameSequence.isReadyToDispatch()) {
            final boolean isFilteredLocally = isFilteredLocally(countOnly);
            if (isRampedUp() && frameSequence.getFrameCount() == 0) {
                frameSequence.rampUpFrameSizes(rampStartRowCount, isFilteredLocally);
            }
            if (isFilteredLocally) {
                final long cursor = frameSequence.nextLocal(countOnly);
                frameLimit = frameSequence.getFrameCount() - 1;
                return cursor;
            }
            frameSequence.prepareForDispatch();
            frameLimit = frameSequence.getFrameCount() - 1;
        }
        if (frameIndex == frameLimit) {
            return -2;
        }
        return frameSequence.next(
                dispatchLimit.get(
                        frameSequence.getTaskCount(),
                        frameSequence.getUpcomingAverageFrameRowCount(dispatchLimit.getInitialLimit())
                ),
                countOnly
        );
    }

    private void onFrameFetched() {
        final long scannedRowCount = frameSequence.getFrameRowCount(frameIndex);
        final boolean isLocal = !frameSequence.isReadyToDispatch();
        if (isLocal) {
            locallyFilteredRowCount += scannedRowCount;
        }
        dispatchLimit.onFrameCollected(frameRowCount, scannedRowCount, isLocal);
    }

    private long rowIndex() {
        return hasDescendingOrder ? (frameRowCount - frameRowIndex - 1) : frameRowIndex;
    }

    /**
     * The page frame tasks the cursor may keep in flight when it fetches its next frame.
     */
    @TestOnly
    int getDispatchLimit() {
        return dispatchLimit.get(
                AdaptiveDispatchLimit.UNKNOWN_TASK_COUNT,
                frameSequence.getUpcomingAverageFrameRowCount(dispatchLimit.getInitialLimit())
        );
    }

    void of(PageFrameSequence<?> frameSequence, long rowsRemaining) {
        this.isOpen = true;
        this.frameSequence = frameSequence;
        this.rowsRemaining = rowsRemaining;
        this.ogRowsRemaining = rowsRemaining;
        dispatchLimit.of(rowsRemaining);
        this.frameIndex = -1;
        this.frameLimit = -1;
        this.frameRowIndex = -1;
        this.frameRowCount = -1;
        this.allFramesActive = true;
        this.hasLimitAbove = false;
        this.isExhausted = false;
        this.locallyFilteredRowCount = 0;
        frameMemoryPool.setMemoryTracker(frameSequence.getMemoryTracker());
        ((AsyncFilterAtom) frameSequence.getAtom()).setParentUsedColumns(null);
        frameMemoryPool.of(frameSequence.getPageFrameAddressCache());
        record.of(frameSequence.getSymbolTableSource());
        if (recordB != null) {
            recordB.of(frameSequence.getSymbolTableSource());
        }
    }
}
