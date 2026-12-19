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

package io.questdb.legacy.griffin.engine.table;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.Function;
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

class AsyncFilteredRecordCursor implements AsyncFilteredRecordCursorFactory.RecordFreer, RecordCursor {
    private static final Log LOG = LogFactory.getLog(AsyncFilteredRecordCursor.class);
    // Sizes the in-flight page frame tasks of a read that the reader may stop early.
    private final AdaptiveDispatchLimit dispatchLimit;
    private final Function filter;
    // Used for random access: we may have to deserialize Parquet page frame.
    private final PageFrameMemoryPool frameMemoryPool;
    private final boolean hasDescendingOrder;
    // The rows of the first page frame of a limited read whose frames ramp up, 0 when they do not.
    private final int rampFirstFrameRowCount;
    private final PageFrameMemoryRecord record;
    private boolean allFramesActive;
    private long cursor = -1;
    private int frameIndex;
    private int frameLimit;
    private long frameRowCount;
    private long frameRowIndex;
    private PageFrameSequence<?> frameSequence;
    private boolean isExhausted;
    private boolean isOpen;
    private boolean isRampingUpLimitedReads;
    // Unfiltered rows scanned during the lazy local prefix before prepareForDispatch() runs.
    private long localScannedRows;
    // The OG rows remaining, used to reset the counter when re-running cursor from top().
    private long ogRowsRemaining;
    private PageFrameMemoryRecord recordB;
    private DirectLongList rows;
    // Artificial limit on remaining rows to be returned from this cursor.
    // It is typically copied from LIMIT clause on SQL statement.
    private long rowsRemaining;

    public AsyncFilteredRecordCursor(@NotNull CairoConfiguration configuration, Function filter, int scanDirection, int workerCount) {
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
        this.filter = filter;
        this.hasDescendingOrder = scanDirection == RecordCursorFactory.SCAN_DIRECTION_BACKWARD;
        this.record = record;
        this.frameMemoryPool = frameMemoryPool;
        this.dispatchLimit = new AdaptiveDispatchLimit(configuration.getSqlParallelFilterDispatchLimit(), workerCount);
        this.rampFirstFrameRowCount = configuration.getSqlPageFrameRampStartRows();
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
                    if (frameLimit > -1 || frameSequence.getFrameCount() > 0) {
                        // The reader may stop ahead of the last frame, as it does under a LIMIT.
                        // Workers skip the published tasks they have not started instead of
                        // reducing them for nothing. The frame sequence resets the cancellation
                        // when the factory reopens it.
                        frameSequence.cancel(SqlExecutionCircuitBreaker.STATE_OK);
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
        // The parent may stop early, so the in-flight page frame tasks start at the configured
        // dispatch limit and grow while the parent keeps reading.
        dispatchLimit.expectLimitedRead();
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
        if (frameSequence.isReadyToDispatch() && frameLimit > -1 && frameIndex == frameLimit) {
            isExhausted = true;
        }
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
        // The hint cannot clamp the decode of a frame: the filter discards rows, so the
        // consumer's "max output rows" says nothing about the rows of a frame without
        // knowing the filter selectivity. It sizes the in-flight tasks of a limited read.
        final long pendingRowCount = frameRowIndex < frameRowCount ? frameRowCount - frameRowIndex : 0;
        dispatchLimit.onSkip(pendingRowCount, rowCount.get(), maxRowsAfterSkip);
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
        if (allFramesActive && frameSequence.isReadyToDispatch() && frameLimit > -1 && frameIndex == frameLimit && rowsRemaining > 0) {
            isExhausted = true;
        }
    }

    @Override
    public void toTop() {
        collectCursor(false);
        filter.toTop();
        if (frameLimit > -1 || frameSequence.getFrameCount() > 0) {
            // The frame sequence resets the cancellation once the workers finish the tasks they started.
            frameSequence.cancel(SqlExecutionCircuitBreaker.STATE_OK);
        }
        frameSequence.toTop();
        dispatchLimit.toTop(isExhausted);
        isExhausted = false;
        rowsRemaining = ogRowsRemaining;
        // Don't reset frameLimit here since its value is used to prepare frame sequence for dispatch only once.
        frameIndex = -1;
        frameRowIndex = -1;
        frameRowCount = -1;
        localScannedRows = 0;
        allFramesActive = true;
    }

    private CairoException buildInterruptionException() {
        return frameSequence.buildInterruptionException();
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
                if (!frameSequence.isReadyToDispatch()) {
                    if (shouldReadLocally(countOnly)) {
                        // A parent that stops early, such as a LIMIT above a RIGHT or FULL join,
                        // may need only the leading rows. Pull and reduce ramped frames locally on
                        // the owner thread up to rampFirstFrameRowCount scanned rows before listing
                        // every partition/frame and waking workers via prepareForDispatch().
                        if (frameSequence.getFrameCount() == 0) {
                            frameSequence.rampUpFrameSizes(rampFirstFrameRowCount, true);
                        }
                        cursor = frameSequence.nextLocal(countOnly);
                        if (cursor > -1) {
                            frameLimit = frameSequence.getFrameCount() - 1;
                        } else {
                            frameRowIndex = 0;
                            frameRowCount = 0;
                            break;
                        }
                    } else {
                        if (isRampingUpLimitedReads
                                && rampFirstFrameRowCount > 0
                                && dispatchLimit.isLimitedRead()
                                && frameSequence.getFrameCount() == 0) {
                            frameSequence.rampUpFrameSizes(rampFirstFrameRowCount);
                        }
                        frameSequence.prepareForDispatch();
                        frameLimit = frameSequence.getFrameCount() - 1;
                        if (frameIndex >= frameLimit) {
                            frameRowIndex = 0;
                            frameRowCount = 0;
                            break;
                        }
                        cursor = frameSequence.next(
                                dispatchLimit.get(
                                        frameSequence.getTaskCount(),
                                        frameSequence.getUpcomingAverageFrameRowCount(dispatchLimit.getInitialLimit())
                                ),
                                countOnly
                        );
                    }
                } else {
                    cursor = frameSequence.next(
                            dispatchLimit.get(
                                    frameSequence.getTaskCount(),
                                    frameSequence.getUpcomingAverageFrameRowCount(dispatchLimit.getInitialLimit())
                            ),
                            countOnly
                    );
                }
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
                    final long scannedFrameRows = frameSequence.getFrameRowCount(frameIndex);
                    final boolean isLocalFrame = !frameSequence.isReadyToDispatch();
                    if (isLocalFrame) {
                        localScannedRows += scannedFrameRows;
                    }
                    if (frameRowCount > 0 && frameSequence.isActive()) {
                        dispatchLimit.onFrameCollected(frameRowCount, scannedFrameRows, isLocalFrame);
                        final PageFrameMemory frameMemory = task.getFrameMemory();
                        if (frameMemoryPool.isRecordingKnownDecodedBytes()) {
                            final long decodedBytes = frameMemory.getFullWindowDecodedBytes();
                            if (decodedBytes >= 0L) {
                                frameMemoryPool.recordKnownFrameDecodedBytes(frameIndex, decodedBytes);
                            }
                        }
                        record.init(frameMemory);
                        break;
                    } else {
                        // Force reset frame size if frameSequence was canceled or failed.
                        frameRowCount = 0;
                        dispatchLimit.onFrameCollected(0, scannedFrameRows, isLocalFrame);
                        collectCursor(false);
                    }
                } else if (cursor == -2) {
                    frameRowIndex = 0;
                    frameRowCount = 0;
                    break; // No frames to filter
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

    private long rowIndex() {
        return hasDescendingOrder ? (frameRowCount - frameRowIndex - 1) : frameRowIndex;
    }

    private boolean shouldReadLocally(boolean countOnly) {
        return isRampingUpLimitedReads
                && rampFirstFrameRowCount > 0
                && dispatchLimit.isLimitedRead()
                && dispatchLimit.get() < Integer.MAX_VALUE
                && (!countOnly || rowsRemaining < Long.MAX_VALUE)
                && localScannedRows < rampFirstFrameRowCount;
    }

    int getDispatchLimit() {
        return frameSequence != null
                ? dispatchLimit.get(
                AdaptiveDispatchLimit.UNKNOWN_TASK_COUNT,
                frameSequence.getUpcomingAverageFrameRowCount(dispatchLimit.getInitialLimit())
        )
                : dispatchLimit.get();
    }

    void of(PageFrameSequence<?> frameSequence, long rowsRemaining) {
        this.isOpen = true;
        this.frameSequence = frameSequence;
        this.rowsRemaining = rowsRemaining;
        this.ogRowsRemaining = rowsRemaining;
        // A LIMIT N query may stop early, so it sizes the in-flight page frame tasks to the rows it reads.
        dispatchLimit.of(rowsRemaining);
        this.frameIndex = -1;
        this.frameLimit = -1;
        this.frameRowIndex = -1;
        this.frameRowCount = -1;
        this.localScannedRows = 0;
        this.allFramesActive = true;
        this.isExhausted = false;
        frameMemoryPool.setMemoryTracker(frameSequence.getMemoryTracker());
        ((AsyncFilterAtom) frameSequence.getAtom()).setParentUsedColumns(null);
        frameMemoryPool.of(frameSequence.getPageFrameAddressCache());
        record.of(frameSequence.getSymbolTableSource());
        if (recordB != null) {
            recordB.of(frameSequence.getSymbolTableSource());
        }
    }

    // Makes the page frames of every read that a parent may stop early start at
    // cairo.sql.page.frame.ramp.start.rows rows and ramp up, see PageFrameCursor#rampUpFrameSizes(int).
    void rampUpLimitedReads() {
        isRampingUpLimitedReads = true;
    }
}
