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
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.DirectLongList;
import io.questdb.std.Rows;
import org.jetbrains.annotations.NotNull;

/**
 * The last rows a filter passes, for a negative LIMIT -n. The cursor reads the page frames of the base in the reverse
 * of its scan order, walks each frame against that order, evaluates the filter once for each row it visits, and stops
 * after n matches. Every row it did not visit comes before the rows it kept, so they are the last n matches of one
 * evaluation of the filter. It emits them from the end of its row id list, in the scan order of the base, and a rewind
 * replays them without evaluating the filter again.
 */
class FilteredNegativeLimitRecordCursor extends AbstractDescendingRecordListCursor {
    private final Function filter;
    // A backward base scans its rows newest first, so the end of its order is the oldest rows: the frames come from the
    // first, and the walk visits the rows of each frame from its first.
    private final boolean isBaseBackward;
    private long rowLimit;

    FilteredNegativeLimitRecordCursor(
            @NotNull CairoConfiguration configuration,
            @NotNull RecordMetadata metadata,
            @NotNull DirectLongList rows,
            @NotNull Function filter,
            boolean isBaseBackward
    ) {
        super(configuration, metadata, rows);
        this.filter = filter;
        this.isBaseBackward = isBaseBackward;
    }

    @Override
    public void close() {
        if (isOpen()) {
            filter.cursorClosed();
            super.close();
        }
    }

    @Override
    public void toPlan(PlanSink sink) {
        // FilteredLimitRecordCursorFactory prints the filter and the frames this cursor reads
        throw new UnsupportedOperationException();
    }

    @Override
    protected void buildTreeMap() {
        long rowCount = 0;
        PageFrame frame;
        while (rowCount < rowLimit && (frame = frameCursor.next()) != null) {
            // checks cancellation and timeout on every frame, unlike the count-throttled check
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
            final int frameIndex = frameCount;
            frameAddressCache.add(frameIndex, frame);
            frameMemoryPool.navigateTo(frameCount++, recordA);
            final long frameRowCount = frame.getPartitionHi() - frame.getPartitionLo();
            if (isBaseBackward) {
                for (long row = 0; row < frameRowCount && rowCount < rowLimit; row++) {
                    recordA.setRowIndex(row);
                    if (filter.getBool(recordA)) {
                        rows.add(Rows.toRowID(frameIndex, row));
                        rowCount++;
                    }
                }
            } else {
                for (long row = frameRowCount - 1; row > -1 && rowCount < rowLimit; row--) {
                    recordA.setRowIndex(row);
                    if (filter.getBool(recordA)) {
                        rows.add(Rows.toRowID(frameIndex, row));
                        rowCount++;
                    }
                }
            }
        }
    }

    void of(PageFrameCursor pageFrameCursor, SqlExecutionContext executionContext, long rowLimit) throws SqlException {
        // open before the first allocation, so close() frees the frame cursor and the row id list if of() fails
        isOpen = true;
        this.rowLimit = rowLimit;
        super.of(pageFrameCursor, executionContext);
        filter.init(pageFrameCursor, executionContext);
    }
}
