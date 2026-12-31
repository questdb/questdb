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
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.DirectLongList;
import io.questdb.std.LongList;
import io.questdb.std.Rows;
import org.jetbrains.annotations.NotNull;

/**
 * Returns the last rows of a page frame scan in the order of the scan, and reads only the page frames that hold them,
 * last frame first. A position is the distance of a row from the last row of the scan: the cursor returns the rows of
 * positions [positionLo, positionHi), highest first, or the rows of the list {@link #readRows} set.
 */
class LastRowsRecordCursor extends AbstractPageFrameRecordCursor implements LastRowsCursor {
    // Each read of older rows covers this many times the rows read before it, up to the end of the frames read so far,
    // so the join over the rows rewinds a logarithmic number of times and never reads past the frame that holds the
    // oldest row it needs.
    private static final long ROW_COUNT_GROWTH = 2;
    // The position of the last row of each frame in scan order, and, after them, the count of the rows of all frames.
    private final LongList framePositions = new LongList();
    private int boundFrameIndex;
    // The record reads the rows of positions above this one of the bound frame by stepping rowId, or reads none so
    // when the cursor returns listed rows or must bind its frame first.
    private long boundPositionLo;
    private SqlExecutionCircuitBreaker circuitBreaker;
    private int frameIndex;
    private boolean hasDescendingOrder;
    private boolean hasMoreFrames;
    private boolean isOpen;
    private boolean isRead;
    private DirectLongList listedRows;
    private long position;
    private long positionHi;
    private long positionLo;
    private long rowId;
    // The step of rowId from a row to the next one of the same frame.
    private long rowIdStep;

    LastRowsRecordCursor(@NotNull CairoConfiguration configuration, @NotNull RecordMetadata metadata) {
        super(configuration, metadata);
    }

    @Override
    public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, RecordCursor.Counter counter) {
        readLastRows();
        counter.add(position - positionLo);
        position = positionLo;
        boundPositionLo = Long.MAX_VALUE;
    }

    @Override
    public void close() {
        isOpen = false;
        listedRows = null;
        super.close();
    }

    @Override
    public long getRowId() {
        return rowId;
    }

    @Override
    public boolean hasNext() {
        if (position > boundPositionLo && isFrameBound(boundFrameIndex)) {
            position--;
            rowId += rowIdStep;
            recordA.setRowIndex(Rows.toLocalRowID(rowId));
            return true;
        }
        return nextFrameRow();
    }

    @Override
    public boolean hasOlderRows() {
        return listedRows == null && (hasMoreFrames || positionHi < fetchedRowCount());
    }

    @Override
    public boolean hasRows() {
        fetchFrames(1);
        return fetchedRowCount() > 0;
    }

    @Override
    public boolean isFanOutCountReached() {
        return false;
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
    public boolean isUsingIndex() {
        return false;
    }

    @Override
    public void of(PageFrameCursor frameCursor, SqlExecutionContext executionContext) {
        throw new UnsupportedOperationException();
    }

    @Override
    public long preComputedStateSize() {
        return RecordCursor.fromBool(isRead);
    }

    @Override
    public boolean readOlderRows() {
        assert isRead : "the LIMIT reads older rows after the join read the last ones";
        if (!hasOlderRows()) {
            return false;
        }
        final long readRowCount = positionHi;
        if (readRowCount == fetchedRowCount()) {
            fetchFrames(readRowCount + 1);
            if (readRowCount == fetchedRowCount()) {
                return false;
            }
        }
        positionLo = readRowCount;
        positionHi = Math.min(Math.max(readRowCount, 1) * ROW_COUNT_GROWTH, fetchedRowCount());
        toTop();
        return true;
    }

    @Override
    public void readRows(DirectLongList rowIds) {
        listedRows = rowIds;
        positionLo = 0;
        positionHi = rowIds.size();
        toTop();
    }

    @Override
    public long remainingMasterRowCount() {
        return 0;
    }

    @Override
    public long size() {
        return isRead ? positionHi - positionLo : -1;
    }

    @Override
    public void skipRows(RecordCursor.Counter skipCounter, long maxRowsAfterSkip) {
        readLastRows();
        final long skippedRowCount = Math.min(skipCounter.get(), position - positionLo);
        position -= skippedRowCount;
        skipCounter.dec(skippedRowCount);
        boundPositionLo = Long.MAX_VALUE;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Last rows page frame scan");
    }

    @Override
    public void toTop() {
        position = positionHi;
        frameIndex = frameCount - 1;
        // The rows to decode of the frame the record reads may differ from the ones of the pass before.
        boundFrameIndex = -1;
        boundPositionLo = Long.MAX_VALUE;
    }

    /**
     * Adds frames of the scan, last one first, until they hold {@code rowCount} rows or the scan has no more frames.
     */
    private void fetchFrames(long rowCount) {
        while (hasMoreFrames && fetchedRowCount() < rowCount) {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
            final PageFrame frame = frameCursor.next();
            if (frame == null) {
                hasMoreFrames = false;
                return;
            }
            frameAddressCache.add(frameCount, frame);
            long frameRowCount = frame.isExactRowCount() ? frame.getPartitionHi() - frame.getPartitionLo() : frame.getResolvedRowCount();
            if (frameRowCount < 0) {
                frameRowCount = frameMemoryPool.navigateTo(frameCount).getRowCount();
            }
            frameCount++;
            framePositions.add(fetchedRowCount() + frameRowCount);
        }
    }

    private long fetchedRowCount() {
        return framePositions.getLast();
    }

    /**
     * True when the record reads the frame, from the frame memory the pool bound for it.
     */
    private boolean isFrameBound(int rowFrameIndex) {
        return rowFrameIndex == boundFrameIndex && recordA.getFrameIndex() == rowFrameIndex
                && (recordA.getBoundPool() != frameMemoryPool || recordA.getBoundGeneration() == frameMemoryPool.getBindGeneration());
    }

    /**
     * Returns the row at the next position, binding the record to its frame when it reads another frame, and lets
     * {@link #hasNext()} step through the following rows of the frame.
     */
    private boolean nextFrameRow() {
        readLastRows();
        if (position == positionLo) {
            return false;
        }
        position--;
        rowId = rowIdAt(position);
        final int rowFrameIndex = Rows.toPartitionIndex(rowId);
        if (!isFrameBound(rowFrameIndex)) {
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            recordA.init(navigateTo(rowFrameIndex));
            boundFrameIndex = rowFrameIndex;
        }
        recordA.setRowIndex(Rows.toLocalRowID(rowId));
        boundPositionLo = listedRows != null ? Long.MAX_VALUE : Math.max(positionLo, framePositions.getQuick(frameIndex));
        return true;
    }

    /**
     * The lowest index of {@link #listedRows} that holds a row of the frame: the list holds the rows of a frame next
     * to each other, and those of a frame read later, which hold older rows, after them.
     */
    private long firstListedRow(int rowFrameIndex) {
        long lo = positionLo;
        long hi = position;
        while (lo < hi) {
            final long mid = (lo + hi) >>> 1;
            if (Rows.toPartitionIndex(listedRows.get(mid)) < rowFrameIndex) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    /**
     * Decodes the rows of the frame the cursor returns from the current one on; a frame whose row count decoding tells
     * is decoded whole, as a part of it numbers its rows differently.
     */
    private PageFrameMemory navigateTo(int rowFrameIndex) {
        if (!frameAddressCache.isFrameRowCountExact(rowFrameIndex)) {
            return frameMemoryPool.navigateTo(rowFrameIndex);
        }
        final long lastPosition = listedRows != null ? firstListedRow(rowFrameIndex)
                : Math.max(positionLo, framePositions.getQuick(rowFrameIndex));
        final long localRow = Rows.toLocalRowID(rowId);
        final long lastLocalRow = Rows.toLocalRowID(rowIdAt(lastPosition));
        return frameMemoryPool.navigateTo(rowFrameIndex, (int) Math.min(localRow, Math.min(lastLocalRow, Integer.MAX_VALUE)),
                (int) Math.min(Math.max(localRow, lastLocalRow) + 1, Integer.MAX_VALUE));
    }

    private void readLastRows() {
        if (!isRead) {
            fetchFrames(positionHi);
            positionHi = Math.min(positionHi, fetchedRowCount());
            isRead = true;
            toTop();
        }
    }

    /**
     * The row at a position, or at an index of the list, of the frame {@link #frameIndex} or a frame read before it.
     */
    private long rowIdAt(long position) {
        if (listedRows != null) {
            return listedRows.get(position);
        }
        while (position < framePositions.getQuick(frameIndex)) {
            frameIndex--;
        }
        return Rows.toRowID(frameIndex, hasDescendingOrder ? position - framePositions.getQuick(frameIndex)
                : framePositions.getQuick(frameIndex + 1) - 1 - position);
    }

    int getFrameCount() {
        return frameCount;
    }

    long getReadRowCount() {
        return fetchedRowCount();
    }

    /**
     * Opens the cursor over the last {@code rowCount} rows of the scan. {@code frameCursor}, which the cursor takes,
     * returns the frames of the scan last one first. {@code hasDescendingOrder}: whether the scan returns the rows of
     * a frame last one first. The frames ramp up from {@code rampStartRowCount} rows to their regular size, see
     * {@link PageFrameCursor#rampUpFrameSizes(int)}, so that the join reads about as many of the last rows as it
     * needs; 0 gives every frame the regular size.
     */
    void of(PageFrameCursor frameCursor, SqlExecutionContext executionContext, long rowCount, boolean hasDescendingOrder, int rampStartRowCount) {
        if (rampStartRowCount > 0) {
            frameCursor.rampUpFrameSizes(rampStartRowCount);
        }
        this.frameCursor = frameCursor;
        this.hasDescendingOrder = hasDescendingOrder;
        rowIdStep = hasDescendingOrder ? -1 : 1;
        boundPositionLo = Long.MAX_VALUE;
        circuitBreaker = executionContext.getCircuitBreaker();
        framePositions.clear();
        framePositions.add(0);
        hasMoreFrames = true;
        isOpen = true;
        isRead = false;
        listedRows = null;
        positionLo = 0;
        positionHi = rowCount;
        position = 0;
        recordA.of(frameCursor);
        recordB.of(frameCursor);
        frameMemoryPool.setCircuitBreaker(circuitBreaker);
        init(executionContext.getMemoryTracker());
    }
}
