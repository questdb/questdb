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
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.TailWindowCursor;
import io.questdb.cairo.sql.async.AdaptiveDispatchLimit;
import io.questdb.cairo.sql.async.PageFrameReduceTask;
import io.questdb.cairo.sql.async.PageFrameSequence;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.DirectLongList;
import io.questdb.std.Misc;
import io.questdb.std.NumericException;
import io.questdb.std.Os;
import io.questdb.std.Rows;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Parallel async-filter {@link TailWindowCursor} used by
 * {@link AsyncFilteredRecordCursorFactory} and
 * {@link AsyncJitFilteredRecordCursorFactory}.
 * <p>
 * During discovery mode, the cursor drives the existing {@link PageFrameSequence}
 * in reverse frame order with progressive frame-size ramp-up and adaptive
 * dispatch limit, exposing one filtered frame at a time in natural row order.
 * Once the driver collects enough contributing master rows,
 * {@link #enterReplayMode(DirectLongList, long, long)} cancels and awaits any
 * remaining filter tasks while keeping the address cache open, then replays the
 * kept row IDs through {@link PageFrameMemoryPool} on the exact same
 * {@link PageFrameMemoryRecord} instance.
 */
class AsyncTailWindowRecordCursor implements AsyncFilteredRecordCursorFactory.RecordFreer, TailWindowCursor {
    private static final Log LOG = LogFactory.getLog(AsyncTailWindowRecordCursor.class);
    private final AdaptiveDispatchLimit dispatchLimit;
    private final PageFrameMemoryPool frameMemoryPool;
    private final boolean hasDescendingOrder;
    private final int rampFirstFrameRowCount;
    private final PageFrameMemoryRecord record;
    private boolean allFramesActive;
    private long currentRowId = -1;
    private long cursor = -1;
    private int frameIndex;
    private int frameLimit;
    private long frameRowCount;
    private long frameRowIndex;
    private PageFrameSequence<?> frameSequence;
    private boolean isOpen;
    private boolean isReplayMode;
    private boolean isSequenceAwaited;
    private boolean isSequencePrepared;
    private DirectLongList keptRowIds;
    private PageFrameMemoryRecord recordB;
    private long replayEnd;
    private long replayIndex;
    private long replayStart;
    private DirectLongList rows;

    AsyncTailWindowRecordCursor(@NotNull CairoConfiguration configuration, int scanDirection, int workerCount) {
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
        this.frameMemoryPool = frameMemoryPool;
        this.hasDescendingOrder = scanDirection == RecordCursorFactory.SCAN_DIRECTION_BACKWARD;
        this.dispatchLimit = new AdaptiveDispatchLimit(configuration.getSqlParallelFilterDispatchLimit(), workerCount);
        this.rampFirstFrameRowCount = configuration.getSqlPageFrameRampStartRows();
    }

    @Override
    public boolean advanceBackwardFrame() {
        assert !isReplayMode;
        // Release the task held by the previous discovery frame before fetching the next one.
        collectCursor(false);

        if (!isSequencePrepared) {
            if (rampFirstFrameRowCount > 0) {
                frameSequence.rampUpFrameSizes(rampFirstFrameRowCount);
            }
            frameSequence.prepareForDispatch();
            frameLimit = frameSequence.getFrameCount() - 1;
            isSequencePrepared = true;
        }

        if (frameIndex >= frameLimit) {
            if (!allFramesActive) {
                throw buildInterruptionException();
            }
            return false;
        }

        try {
            do {
                cursor = frameSequence.next(
                        dispatchLimit.get(
                                frameSequence.getTaskCount(),
                                frameSequence.getUpcomingAverageFrameRowCount(dispatchLimit.getInitialLimit())
                        ),
                        false
                );
                if (cursor > -1) {
                    final PageFrameReduceTask task = frameSequence.getTask(cursor);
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
                    rows = task.getFilteredRows();
                    assert rows.size() == frameRowCount;
                    frameIndex = task.getFrameIndex();
                    frameRowIndex = 0;

                    if (frameRowCount > 0 && frameSequence.isActive()) {
                        record.init(task.getFrameMemory());
                        return true;
                    }
                    frameRowCount = 0;
                    dispatchLimit.onFrameCollected(0, frameSequence.getFrameRowCount(frameIndex));
                    collectCursor(false);
                } else if (cursor == -2) {
                    break;
                } else {
                    Os.pause();
                }
            } while (frameIndex < frameLimit);
        } catch (Throwable th) {
            if (th instanceof CairoException ce) {
                if (ce.isInterruption() || ce.isCancellation()) {
                    LOG.error().$("tail-window filter error [ex=").$safe(ce.getFlyweightMessage()).I$();
                    throw buildInterruptionException();
                }
                LOG.error().$("tail-window filter error [ex=").$(th).I$();
                throw ce;
            }
            LOG.error().$("tail-window filter error [ex=").$(th).I$();
            if (th instanceof ImplicitCastException || th instanceof NumericException) {
                throw (RuntimeException) th;
            }
            throw CairoException.nonCritical().put(th.getMessage());
        }

        if (!allFramesActive) {
            throw buildInterruptionException();
        }
        return false;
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
                    if (frameLimit > -1 && !isSequenceAwaited) {
                        frameSequence.cancel(SqlExecutionCircuitBreaker.STATE_OK);
                        frameSequence.await();
                        isSequenceAwaited = true;
                    }
                    frameSequence.reset();
                }
            } finally {
                keptRowIds = null;
                rows = null;
                Misc.free(frameMemoryPool);
                isOpen = false;
            }
        }
    }

    @Override
    public void enterReplayMode(DirectLongList keptRowIds, long startIdx, long endIdx) {
        assert !isReplayMode;
        collectCursor(true);
        if (frameLimit > -1 && !isSequenceAwaited) {
            frameSequence.cancel(SqlExecutionCircuitBreaker.STATE_OK);
            frameSequence.await();
            isSequenceAwaited = true;
        }
        this.keptRowIds = keptRowIds;
        this.replayStart = startIdx;
        this.replayEnd = endIdx;
        this.replayIndex = startIdx;
        this.isReplayMode = true;
    }

    @Override
    public void freeRecords() {
        Misc.free(record);
        Misc.free(recordB);
        Misc.free(frameMemoryPool);
    }

    @Override
    public long getCurrentRowId() {
        return currentRowId;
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
        if (isReplayMode) {
            if (replayIndex < replayEnd) {
                final long rowId = keptRowIds.get(replayIndex++);
                final PageFrameMemory frameMemory = frameMemoryPool.navigateTo(Rows.toPartitionIndex(rowId));
                record.init(frameMemory);
                record.setRowIndex(Rows.toLocalRowID(rowId));
                return true;
            }
            return false;
        }
        if (frameRowIndex < frameRowCount) {
            final long localRowId = rows.get(rowIndex());
            currentRowId = Rows.toRowID(frameIndex, localRowId);
            record.setRowIndex(localRowId);
            frameRowIndex++;
            return true;
        }
        return false;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return frameSequence.getSymbolTableSource().newSymbolTable(columnIndex);
    }

    @Override
    public void onFrameCollected(long joinedRowCount) {
        dispatchLimit.onFrameCollected(joinedRowCount, frameSequence.getFrameRowCount(frameIndex));
    }

    @Override
    public long preComputedStateSize() {
        return isReplayMode ? 1 : 0;
    }

    @Override
    public void recordAt(Record record, long atRowId) {
        frameMemoryPool.recordAt(record, atRowId);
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
    public void toTop() {
        if (isReplayMode) {
            replayIndex = replayStart;
        } else {
            frameRowIndex = 0;
        }
    }

    @Override
    public boolean wasCurrentFrameRead() {
        return frameRowIndex > 0;
    }

    void of(PageFrameSequence<?> frameSequence, long need) {
        this.isOpen = true;
        this.frameSequence = frameSequence;
        this.cursor = -1;
        this.frameIndex = -1;
        this.frameLimit = -1;
        this.frameRowIndex = 0;
        this.frameRowCount = 0;
        this.currentRowId = -1;
        this.rows = null;
        this.allFramesActive = true;
        this.isSequencePrepared = false;
        this.isSequenceAwaited = false;
        this.isReplayMode = false;
        this.keptRowIds = null;
        this.replayStart = 0;
        this.replayEnd = 0;
        this.replayIndex = 0;
        dispatchLimit.of(need);
        frameMemoryPool.setMemoryTracker(frameSequence.getMemoryTracker());
        ((AsyncFilterAtom) frameSequence.getAtom()).setParentUsedColumns(null);
        frameMemoryPool.of(frameSequence.getPageFrameAddressCache());
        record.of(frameSequence.getSymbolTableSource());
        if (recordB != null) {
            recordB.of(frameSequence.getSymbolTableSource());
        }
    }

    private CairoException buildInterruptionException() {
        return frameSequence.buildInterruptionException();
    }

    private void collectCursor(boolean forceCollect) {
        if (cursor > -1) {
            frameSequence.collect(cursor, forceCollect);
            cursor = -1;
            record.clear();
        }
    }

    private long rowIndex() {
        return hasDescendingOrder ? (frameRowCount - frameRowIndex - 1) : frameRowIndex;
    }
}
