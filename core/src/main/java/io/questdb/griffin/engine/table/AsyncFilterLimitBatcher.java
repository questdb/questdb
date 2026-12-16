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

import io.questdb.cairo.sql.async.PageFrameSequence;
import io.questdb.std.Numbers;

/**
 * Sizes the dispatch of an Async Filter scan under a LIMIT, so that a LIMIT met in the first frames filters fewer
 * frames. The first batch holds the tasks the LIMIT needs if every row matches. At every task the owner collects
 * afterwards, the batcher estimates the rows the LIMIT still needs at the selectivity of the collected tasks. While
 * the dispatched tasks cover that estimate it holds them; otherwise it dispatches a new batch: the tasks needed, and
 * at least twice as many tasks as the last batch added. Once nothing has matched, or a batch reaches the dispatch
 * limit, the window slides at the dispatch limit, as a scan without batching does.
 * <p>
 * The owner thread alone uses it, like the rest of the cursor's state.
 */
final class AsyncFilterLimitBatcher {
    // cairo.sql.parallel.filter.dispatch.limit
    private final int dispatchLimit;
    // Rows of tasks [0, batchEndTaskIndex).
    private long batchEndRowCount;
    // Tasks [0, batchEndTaskIndex) may be dispatched.
    private int batchEndTaskIndex;
    // The tasks the next batch adds past batchEndTaskIndex, at least.
    private int batchSize;
    // The window slides at the dispatch limit from now on.
    private boolean isAtDispatchLimit;
    // Rows of tasks [0, scannedTaskCount).
    private long scannedRowCount;
    // The tasks folded into scannedRowCount: the collected task count at the last call.
    private int scannedTaskCount;

    AsyncFilterLimitBatcher(int dispatchLimit) {
        this.dispatchLimit = dispatchLimit;
        clear();
    }

    void clear() {
        batchEndRowCount = 0;
        batchEndTaskIndex = 0;
        batchSize = 1;
        isAtDispatchLimit = false;
        scannedRowCount = 0;
        scannedTaskCount = 0;
    }

    /**
     * Returns the cap on in-flight tasks for the next {@link PageFrameSequence#next(int, boolean)} call.
     *
     * @param frameSequence     the scan's sequence, prepared for dispatch
     * @param matchedRowCount   the rows of the collected tasks that the filter passed
     * @param remainingRowCount the rows the LIMIT still needs, Long.MAX_VALUE when the cursor does not know the
     *                          LIMIT (a limited sort above it, see expectLimitedIteration())
     */
    int nextDispatchLimit(PageFrameSequence<?> frameSequence, long matchedRowCount, long remainingRowCount) {
        if (isAtDispatchLimit) {
            return dispatchLimit;
        }
        final int collectedTaskCount = frameSequence.getCollectedTaskCount();
        while (scannedTaskCount < collectedTaskCount) {
            scannedRowCount += frameSequence.getTaskRowCount(scannedTaskCount++);
        }
        final long neededRowCount = neededRowCount(matchedRowCount, remainingRowCount);
        if (neededRowCount == Long.MAX_VALUE) {
            // nothing matched, or the estimate overflows
            isAtDispatchLimit = true;
            return dispatchLimit;
        }
        final int taskCount = frameSequence.getTaskCount();
        final int previousBatchEnd = batchEndTaskIndex;
        while (batchEndTaskIndex < taskCount
                && batchEndRowCount - scannedRowCount < neededRowCount
                && batchEndTaskIndex - collectedTaskCount < dispatchLimit) {
            batchEndRowCount += frameSequence.getTaskRowCount(batchEndTaskIndex++);
        }
        if (batchEndTaskIndex == previousBatchEnd && previousBatchEnd > collectedTaskCount) {
            // the dispatched tasks cover the estimate: hold them
            return previousBatchEnd - collectedTaskCount;
        }
        final long batchEnd = Math.max(
                Math.max(batchEndTaskIndex, (long) previousBatchEnd + batchSize),
                collectedTaskCount + 1L
        );
        if (batchEnd - collectedTaskCount >= dispatchLimit) {
            isAtDispatchLimit = true;
            return dispatchLimit;
        }
        final int end = (int) Math.min(taskCount, batchEnd);
        while (batchEndTaskIndex < end) {
            batchEndRowCount += frameSequence.getTaskRowCount(batchEndTaskIndex++);
        }
        batchSize = (int) Math.min(dispatchLimit, (batchEnd - previousBatchEnd) << 1);
        return end - collectedTaskCount;
    }

    // Rows past the collected tasks that the LIMIT needs at the selectivity of the collected tasks, or Long.MAX_VALUE
    // when no collected row matched or the estimate overflows.
    private long neededRowCount(long matchedRowCount, long remainingRowCount) {
        if (scannedRowCount == 0) {
            // no row scanned yet: every row may match; an unknown LIMIT needs one task
            return remainingRowCount == Long.MAX_VALUE ? 0 : remainingRowCount;
        }
        if (matchedRowCount == 0) {
            return Long.MAX_VALUE;
        }
        final long scaledRowCount = Numbers.saturatedMultiplyNonNegative(remainingRowCount, scannedRowCount);
        return scaledRowCount == Long.MAX_VALUE ? Long.MAX_VALUE : Numbers.ceilDiv(scaledRowCount, matchedRowCount);
    }
}
