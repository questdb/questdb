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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordBlock;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.async.PageFrameReduceTask;
import io.questdb.cairo.sql.async.PageFrameSequence;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.Misc;
import io.questdb.std.NumericException;
import io.questdb.std.Os;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

class AsyncFilteredRecordCursor implements AsyncFilteredRecordCursorFactory.RecordFreer, RecordCursor {
    private static final Log LOG = LogFactory.getLog(AsyncFilteredRecordCursor.class);
    private final int defaultDispatchLimit;
    private final Function filter;
    // Used for random access: we may have to deserialize Parquet page frame.
    private final PageFrameMemoryPool frameMemoryPool;
    private final boolean hasDescendingOrder;
    private final RecordMetadata metadata;
    private final PageFrameMemoryRecord record;
    private boolean allFramesActive;
    private SelectedRowsBlock block;
    private long cursor = -1;
    private int dispatchLimit;
    // the dispatch limit a gathered execution lowered, to restore on toTop(); -1 for none
    private int dispatchLimitBeforeGather = -1;
    private int frameIndex;
    private int frameLimit;
    private long frameRowCount;
    private long frameRowIndex;
    private PageFrameSequence<?> frameSequence;
    private boolean isOpen;
    // The OG rows remaining, used to reset the counter when re-running cursor from top().
    private long ogRowsRemaining;
    private PageFrameMemoryRecord recordB;
    // the projection over this cursor whose columns the filtering threads computed, or null
    private FrameProjection projection;
    // per column, the current frame's gathered values (see AsyncFilterAtom#gather), 0 for a column
    // read at the frame's rows; null until a frame is gathered
    private long[] gatheredAddresses;
    private boolean isFrameGathered;
    private DirectLongList rows;
    // the current frame's rows are all of its rows, see AsyncFilterAtom.selectsWholeFrame()
    private boolean isWholeFrame;
    // Artificial limit on remaining rows to be returned from this cursor.
    // It is typically copied from LIMIT clause on SQL statement.
    private long rowsRemaining;

    public AsyncFilteredRecordCursor(
            @NotNull CairoConfiguration configuration,
            @NotNull RecordMetadata metadata,
            Function filter,
            int scanDirection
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
        this.filter = filter;
        this.metadata = metadata;
        this.hasDescendingOrder = scanDirection == RecordCursorFactory.SCAN_DIRECTION_BACKWARD;
        this.record = record;
        this.frameMemoryPool = frameMemoryPool;
        this.defaultDispatchLimit = configuration.getSqlParallelFilterDispatchLimit();
    }

    @Override
    public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, RecordCursor.Counter counter) {
        if (frameIndex == -1) {
            fetchNextFrame(dispatchLimit, true);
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

        while (frameIndex < frameLimit) {
            fetchNextFrame(dispatchLimit, true);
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
                    if (frameLimit > -1) {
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
    public void expectLimitedIteration() {
        // it must be a LIMIT N query, so put a cap the number of in-flight page frame tasks
        dispatchLimit = defaultDispatchLimit;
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
            fetchNextFrame(dispatchLimit, false);
        }

        // Check for already reached row limit.
        if (rowsRemaining <= 0) {
            return false;
        }

        // We have rows in the current frame we still need to dispatch
        if (frameRowIndex < frameRowCount) {
            record.setRowIndex(rows.get(rowIndex()));
            if (projection != null) {
                projection.ofRow(rowIndex());
            }
            frameRowIndex++;
            return checkLimit();
        }

        // Release the previous queue item.
        // There is no identity check here because this check
        // had been done when 'cursor' was assigned.
        collectCursor(false);

        // Do we have more frames?
        if (frameIndex < frameLimit) {
            fetchNextFrame(dispatchLimit, false);
            if (frameRowCount > 0 && frameRowIndex < frameRowCount) {
                record.setRowIndex(rows.get(rowIndex()));
                if (projection != null) {
                    projection.ofRow(rowIndex());
                }
                frameRowIndex++;
                return checkLimit();
            }
        }

        if (!allFramesActive) {
            throw buildInterruptionException();
        }
        return false;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return frameSequence.getSymbolTableSource().newSymbolTable(columnIndex);
    }

    /**
     * The rest of the current frame's selected rows, gathered by their row indexes from the
     * frame's memory, which the task holds until the cursor collects it. When the current frame
     * has no rows left, the next frame comes first, as {@link #hasNext()} would fetch it.
     */
    @Override
    public RecordBlock peekRecordBlock(int maxRows) {
        if (hasDescendingOrder) {
            return null;
        }
        if (frameIndex == -1) {
            if (frameLimit == -1) {
                // a block consumer from the start: the filtering threads gather the rows' fixed-size
                // columns, which the blocks then offer as dense columns
                final AsyncFilterAtom atom = (AsyncFilterAtom) frameSequence.getAtom();
                atom.setGathering(true);
                if (atom.isGathering()) {
                    // the frames gathered ahead of the consumer wait in their tasks: a bounded run-ahead
                    // keeps what they hold small, see AsyncFilterAtom#GATHER_MAX_BYTES
                    dispatchLimitBeforeGather = dispatchLimit;
                    dispatchLimit = Math.min(dispatchLimit, Math.max(4, 2 * defaultDispatchLimit));
                }
            }
            // the first frame, as the first hasNext() fetches it
            fetchNextFrame(dispatchLimit, false);
        }
        if (rowsRemaining <= 0) {
            return null;
        }
        if (frameRowIndex >= frameRowCount) {
            // no row of this frame is left to return: move to the next frame with rows, as
            // hasNext() does before returning that frame's first row
            collectCursor(false);
            if (frameIndex >= frameLimit) {
                return null;
            }
            fetchNextFrame(dispatchLimit, false);
            if (frameRowCount < 1 || frameRowIndex >= frameRowCount) {
                return null;
            }
        }
        if (block == null) {
            block = new SelectedRowsBlock();
        }
        block.of((int) Math.min(Math.min(frameRowCount - frameRowIndex, rowsRemaining), maxRows));
        if (projection != null) {
            projection.ofBlock(frameRowIndex);
        }
        return block;
    }

    @Override
    public long preComputedStateSize() {
        return 0;
    }

    @Override
    public void recordAt(Record record, long atRowId) {
        if (projection != null && record == this.record) {
            // not a filtered row's position: the projection computes it
            projection.ofRow(-1);
        }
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
    public void skipRecordBlock(int rowCount) {
        assert frameRowIndex + rowCount <= frameRowCount && rowCount <= rowsRemaining;
        frameRowIndex += rowCount;
        rowsRemaining -= rowCount;
    }

    @Override
    public void skipRows(Counter rowCount, long maxRowsAfterSkip) {
        // hint is dropped here: filter discards rows, so the consumer's "max
        // output rows" cannot translate to a per-frame decode clamp without
        // knowing the filter selectivity.
        if (frameIndex == -1) {
            fetchNextFrame(dispatchLimit, false);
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

        while (frameIndex < frameLimit) {
            fetchNextFrame(dispatchLimit, false);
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
    }

    /**
     * Forward scans only: a backward scan returns each frame's selected rows in reverse.
     */
    @Override
    public boolean supportsRecordBlocks() {
        return !hasDescendingOrder;
    }

    @Override
    public void toTop() {
        collectCursor(false);
        // a re-read starts with rows, or a block, before the first frame; the frames are gathered
        // only for a block consumer from the start, which toTop() cannot tell yet
        ((AsyncFilterAtom) frameSequence.getAtom()).setGathering(false);
        if (dispatchLimitBeforeGather != -1) {
            dispatchLimit = dispatchLimitBeforeGather;
            dispatchLimitBeforeGather = -1;
        }
        filter.toTop();
        frameSequence.toTop();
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

    private boolean checkLimit() {
        if (--rowsRemaining < 0) {
            frameSequence.cancel(SqlExecutionCircuitBreaker.STATE_OK);
            return false;
        }
        return true;
    }

    private void collectCursor(boolean forceCollect) {
        if (cursor > -1) {
            // a task the filtering thread gathered, whether or not its rows were read
            ((AsyncFilterAtom) frameSequence.getAtom()).releaseGathered(frameSequence.getTask(cursor));
            frameSequence.collect(cursor, forceCollect);
            // It is necessary to clear 'cursor' value
            // because we updated frameIndex and loop can exit due to lack of frames.
            // Non-update of 'cursor' could cause double-free.
            cursor = -1;
            // We also need to clear the record as it's initialized with the task's
            // page frame memory that is now closed.
            record.clear();
            isFrameGathered = false;
            isWholeFrame = false;
            if (projection != null) {
                // the task's values may be the next frame's now
                projection.ofFrame(0, 0);
            }
        }
    }

    private void fetchNextFrame(int dispatchLimit, boolean countOnly) {
        if (frameLimit == -1) {
            frameSequence.prepareForDispatch();
            frameLimit = frameSequence.getFrameCount() - 1;
        }

        try {
            do {
                cursor = frameSequence.next(dispatchLimit, countOnly);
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
                    // A task over several sub-frames, a run of custom Enterprise frames of one row
                    // group, has one projected and one gathered values list for all of them, so
                    // AsyncFilterAtom.project() leaves both empty for it.
                    assert (!task.isProjected() && !task.isGathered()) || task.getSubFrameCount() == 1;
                    if (projection != null) {
                        projection.ofFrame(rows != null && task.isProjected() ? task.getProjectedValues().getAddress() : 0, frameRowCount);
                    }
                    if (frameRowCount > 0 && frameSequence.isActive()) {
                        record.init(task.getFrameMemory());
                        isFrameGathered = rows != null && task.isGathered();
                        // every row of the frame selected: its columns lie as the block gives them
                        isWholeFrame = rows != null && !hasDescendingOrder && AsyncFilterAtom.selectsWholeFrame(task);
                        if (isFrameGathered) {
                            final AsyncFilterAtom atom = (AsyncFilterAtom) frameSequence.getAtom();
                            if (gatheredAddresses == null || gatheredAddresses.length < atom.getColumnCount()) {
                                gatheredAddresses = new long[atom.getColumnCount()];
                            }
                            atom.gatheredColumnAddresses(record, task.getGatheredValues().getAddress(), frameRowCount, gatheredAddresses);
                        }
                        break;
                    } else {
                        // Force reset frame size if frameSequence was canceled or failed.
                        frameRowCount = 0;
                        collectCursor(false);
                    }
                } else if (cursor == -2) {
                    break; // No frames to filter
                } else {
                    Os.pause();
                }
            } while (frameIndex < frameLimit);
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

    private long rowIndex() {
        return hasDescendingOrder ? (frameRowCount - frameRowIndex - 1) : frameRowIndex;
    }

    /**
     * The projection over this cursor whose columns the filtering threads compute, see
     * {@link FrameProjection}; null for none.
     */
    void setProjection(@Nullable FrameProjection projection) {
        this.projection = projection;
    }

    void of(PageFrameSequence<?> frameSequence, long rowsRemaining) {
        this.isOpen = true;
        this.frameSequence = frameSequence;
        this.rowsRemaining = rowsRemaining;
        this.ogRowsRemaining = rowsRemaining;
        // put a cap the number of in-flight page frame tasks in case of LIMIT N query
        this.dispatchLimit = rowsRemaining != Long.MAX_VALUE ? defaultDispatchLimit : Integer.MAX_VALUE;
        this.dispatchLimitBeforeGather = -1;
        this.frameIndex = -1;
        this.frameLimit = -1;
        this.frameRowIndex = -1;
        this.frameRowCount = -1;
        this.allFramesActive = true;
        frameMemoryPool.setMemoryTracker(frameSequence.getMemoryTracker());
        ((AsyncFilterAtom) frameSequence.getAtom()).setParentUsedColumns(null);
        ((AsyncFilterAtom) frameSequence.getAtom()).setGathering(false);
        this.isFrameGathered = false;
        this.isWholeFrame = false;
        frameMemoryPool.of(frameSequence.getPageFrameAddressCache());
        record.of(frameSequence.getSymbolTableSource());
        if (recordB != null) {
            recordB.of(frameSequence.getSymbolTableSource());
        }
    }

    /**
     * The current frame's selected rows from {@code frameRowIndex}: the filter's row list gives
     * each row's index in the frame, at which the record's getters read every column.
     */
    private class SelectedRowsBlock implements RecordBlock {
        private int rowCount;

        @Override
        public long getColumnAddress(int columnIndex) {
            if (ColumnType.isVarSize(metadata.getColumnType(columnIndex))) {
                return 0;
            }
            if (isWholeFrame) {
                final long address = record.getPageAddress(columnIndex);
                return address != 0 ? address + (long) frameRowIndex * ColumnType.sizeOf(metadata.getColumnType(columnIndex)) : 0;
            }
            if (isFrameGathered && gatheredAddresses[columnIndex] != 0) {
                // the filtered rows' values, one after another, from the frame's first row on
                return gatheredAddresses[columnIndex] + (long) frameRowIndex * ColumnType.sizeOf(metadata.getColumnType(columnIndex));
            }
            // the address the record's getters read at row index x * stride: 0 for a column
            // absent from the frame (a column top) and for a column read with a type cast,
            // both then read through getRecordAt(), as the getters read them
            return record.getPageAddress(columnIndex);
        }

        @Override
        public long getColumnRowIndexesAddress(int columnIndex) {
            return isWholeFrame || (isFrameGathered && gatheredAddresses[columnIndex] != 0) ? 0 : getRowIndexesAddress();
        }

        @Override
        public long getColumnStride(int columnIndex) {
            return ColumnType.sizeOf(metadata.getColumnType(columnIndex));
        }

        @Override
        public Record getRecordAt(int row) {
            record.setRowIndex(rows.get(frameRowIndex + row));
            if (projection != null) {
                projection.ofRow(frameRowIndex + row);
            }
            return record;
        }

        @Override
        public long getRowIndexesAddress() {
            return isWholeFrame ? 0 : rows.getAddress() + frameRowIndex * Long.BYTES;
        }

        @Override
        public int getRowCount() {
            return rowCount;
        }

        void of(int rowCount) {
            this.rowCount = rowCount;
        }
    }
}
