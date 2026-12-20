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

package io.questdb.legacy.cairo.sql;

import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.std.DirectLongList;

/**
 * Scan cursor controlled by a {@code LimitRecordCursor} running a two-phase
 * tail-window scan for a negative {@code LIMIT} above joins or post-join
 * filters.
 * <p>
 * During discovery (phase 1), each {@link #advanceBackwardFrame()} call loads
 * the next page frame in reverse scan order. While active, {@link #hasNext()}
 * yields only that single frame's rows in the query's natural row order and
 * {@link #toTop()} rewinds only within that frame so the join pipeline above
 * evaluates each frame cleanly.
 * <p>
 * Once the driver collects enough contributing master row IDs to cover the
 * negative limit, {@link #enterReplayMode(DirectLongList, long, long)}
 * transitions the cursor to replay (phase 2). From then on {@link #hasNext()}
 * and {@link #toTop()} iterate over {@code keptRowIds[startIdx, endIdx)} on
 * the same {@link Record} instance that the pipeline above bound in
 * {@code of()}.
 */
public interface TailWindowCursor extends RecordCursor {

    /**
     * Loads the next non-empty page frame in reverse scan order and resets the
     * in-frame row position to the start of that frame.
     *
     * @return {@code true} if a non-empty frame is ready to iterate, or
     * {@code false} if no more frames remain
     */
    boolean advanceBackwardFrame();

    /**
     * Switches this cursor from discovery mode to replay mode over
     * {@code keptRowIds[startIdx, endIdx)}. Cancels and awaits any background
     * filter workers while keeping the page-frame address cache open until
     * {@link #close()}.
     *
     * @param keptRowIds native buffer holding kept master row IDs in natural scan order
     * @param startIdx   inclusive start index in {@code keptRowIds}
     * @param endIdx     exclusive end index in {@code keptRowIds}
     */
    void enterReplayMode(DirectLongList keptRowIds, long startIdx, long endIdx);

    /**
     * Returns the encoded {@code Rows.toRowID(frameIndex, localRowId)} of the
     * row most recently returned by {@link #hasNext()} during discovery mode.
     *
     * @return the current master row ID
     */
    long getCurrentRowId();

    /**
     * Reports the number of joined output rows produced by the pipeline above
     * for the most recently drained frame so parallel scans can adapt their
     * in-flight dispatch limit.
     *
     * @param joinedRowCount number of output rows emitted for the active frame
     */
    void onFrameCollected(long joinedRowCount);

    /**
     * Returns {@code true} if at least one row was pulled from the current
     * discovery frame via {@link #hasNext()}. Returns {@code false} when an
     * operator above short-circuited without reading the master (for example,
     * a hash join whose build side is empty).
     *
     * @return {@code true} if the current discovery frame was read
     */
    boolean wasCurrentFrameRead();
}
