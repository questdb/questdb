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
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.AbstractPageFrameRecordCursor;
import io.questdb.legacy.cairo.sql.TailWindowCursor;
import io.questdb.std.DirectLongList;
import io.questdb.std.Rows;
import org.jetbrains.annotations.NotNull;

/**
 * Unfiltered (or serial-filter-below) {@link TailWindowCursor} backed directly
 * by a reverse {@link PageFrameCursor} with progressive frame-size ramp-up.
 * <p>
 * During discovery mode, each {@link #advanceBackwardFrame()} pulls the next
 * reverse page frame, caches its address entry at ordinal {@code frameCount},
 * and exposes that frame's rows in the query's natural scan order. In replay
 * mode, {@link #hasNext()} navigates directly to the kept row IDs through
 * {@link #frameMemoryPool} on the same {@link #recordA} instance.
 */
class PageFrameTailWindowRecordCursor extends AbstractPageFrameRecordCursor implements TailWindowCursor {
    private final boolean hasDescendingOrder;
    private final TailWindowPageFrameRecordCursorFactory owner;
    private final int rampFirstFrameRowCount;
    private int activeFrameIndex = -1;
    private SqlExecutionCircuitBreaker circuitBreaker;
    private long currentRowId = -1;
    private long frameRowCount;
    private long frameRowIndex;
    private boolean isReplayMode;
    private DirectLongList keptRowIds;
    private long replayEnd;
    private long replayIndex;
    private long replayStart;

    PageFrameTailWindowRecordCursor(
            @NotNull CairoConfiguration configuration,
            @NotNull RecordMetadata metadata,
            int scanDirection,
            @NotNull TailWindowPageFrameRecordCursorFactory owner
    ) {
        super(configuration, metadata);
        this.hasDescendingOrder = scanDirection == RecordCursorFactory.SCAN_DIRECTION_BACKWARD;
        this.owner = owner;
        this.rampFirstFrameRowCount = configuration.getSqlPageFrameRampStartRows();
    }

    @Override
    public boolean advanceBackwardFrame() {
        assert !isReplayMode;
        PageFrame frame;
        while ((frame = frameCursor.next()) != null) {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
            final long rowCount = frame.getPartitionHi() - frame.getPartitionLo();
            if (rowCount <= 0) {
                continue;
            }
            final int ordinal = frameCount++;
            frameAddressCache.add(ordinal, frame);
            final PageFrameMemory frameMemory = frameMemoryPool.navigateTo(ordinal);
            final long decodedRowCount = frameMemory.getRowCount();
            if (decodedRowCount <= 0) {
                continue;
            }
            recordA.init(frameMemory);
            activeFrameIndex = ordinal;
            frameRowCount = decodedRowCount;
            frameRowIndex = 0;
            return true;
        }
        activeFrameIndex = -1;
        frameRowCount = 0;
        frameRowIndex = 0;
        return false;
    }

    @Override
    public void cancelTailWindow() {
        owner.cancelOpenedTailWindow();
    }

    @Override
    public void close() {
        keptRowIds = null;
        isReplayMode = false;
        activeFrameIndex = -1;
        frameRowCount = 0;
        frameRowIndex = 0;
        super.close();
    }

    @Override
    public void enterReplayMode(DirectLongList keptRowIds, long startIdx, long endIdx) {
        assert !isReplayMode;
        this.keptRowIds = keptRowIds;
        this.replayStart = startIdx;
        this.replayEnd = endIdx;
        this.replayIndex = startIdx;
        this.isReplayMode = true;
    }

    @Override
    public long getCurrentRowId() {
        return currentRowId;
    }

    public int getFrameCount() {
        return frameCount;
    }

    @Override
    public long getTailWindowOriginalSize() {
        return frameCursor.hasActivePushdownFilter() ? -1 : frameCursor.sizeEstimate();
    }

    @Override
    public boolean hasNext() {
        if (isReplayMode) {
            if (replayIndex < replayEnd) {
                final long rowId = keptRowIds.get(replayIndex++);
                final PageFrameMemory frameMemory = frameMemoryPool.navigateTo(Rows.toPartitionIndex(rowId));
                recordA.init(frameMemory);
                recordA.setRowIndex(Rows.toLocalRowID(rowId));
                return true;
            }
            return false;
        }
        if (frameRowIndex < frameRowCount) {
            final long localRowId = hasDescendingOrder ? (frameRowCount - frameRowIndex - 1) : frameRowIndex;
            currentRowId = Rows.toRowID(activeFrameIndex, localRowId);
            frameMemoryPool.navigateTo(activeFrameIndex, recordA);
            recordA.setRowIndex(localRowId);
            frameRowIndex++;
            return true;
        }
        return false;
    }

    @Override
    public boolean isUsingIndex() {
        return false;
    }

    @Override
    public void of(PageFrameCursor frameCursor, SqlExecutionContext sqlExecutionContext) {
        if (this.frameCursor != frameCursor) {
            close();
            this.frameCursor = frameCursor;
        }
        recordA.of(frameCursor);
        recordB.of(frameCursor);
        circuitBreaker = sqlExecutionContext.getCircuitBreaker();
        frameMemoryPool.setCircuitBreaker(circuitBreaker);
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
        activeFrameIndex = -1;
        currentRowId = -1;
        frameRowCount = 0;
        frameRowIndex = 0;
        isReplayMode = false;
        keptRowIds = null;
        replayStart = 0;
        replayEnd = 0;
        replayIndex = 0;
        super.init(sqlExecutionContext.getMemoryTracker());
        if (rampFirstFrameRowCount > 0) {
            this.frameCursor.rampUpFrameSizes(rampFirstFrameRowCount);
        }
    }

    @Override
    public void onFrameCollected(long joinedRowCount) {
        // Single-threaded page-frame scan has no async dispatch window to adapt.
    }

    @Override
    public long preComputedStateSize() {
        return isReplayMode ? 1 : 0;
    }

    @Override
    public long size() {
        return -1;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Page frame tail-window scan");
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
}
