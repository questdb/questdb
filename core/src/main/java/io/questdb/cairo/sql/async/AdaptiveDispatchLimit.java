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

package io.questdb.cairo.sql.async;

import io.questdb.cairo.sql.RecordCursor;

/**
 * Sizes the page frame tasks that an ordered parallel cursor keeps in flight for a reader that may
 * stop before the last frame, such as the reader of a LIMIT. {@link #get()} and {@link #get(int)}
 * return the dispatch limit that the cursor passes to {@link PageFrameSequence#next(int, boolean)}.
 * <p>
 * A limit too small starves the workers of a long scan: the owner thread has no queued task to
 * steal, and a worker that finishes ahead of the oldest task idles until the reader collects that
 * task. A limit too large makes the workers start tasks whose frames the reader never reads, and
 * the reader then waits for them when it stops. The limit starts at the configured
 * {@code cairo.sql.parallel.filter.dispatch.limit}, so a reader that finds its rows in the first
 * frames stops as early as before, and grows while the reader keeps asking for frames:
 * <ul>
 * <li>on the initial parallel dispatch before any parallel frame is collected, when
 * {@code initialLimit > 1}, {@code initialLimit <= workerCount}, and the remaining undispatched
 * tasks after any local prefix equal {@code initialLimit + 1}, to those remaining tasks so that
 * the single tail task runs alongside the workers via owner work-stealing instead of stalling
 * behind the first parallel task's completion;</li>
 * <li>to the number of frames the reader collected, rounded down to a power of two, so that it
 * doubles each time the reader consumes the frames it dispatched and still asks for rows;</li>
 * <li>when the reader announced how many rows it reads, to the number of frames that the rows it
 * still needs take at the yield of the collected frames, where frames without any row count as
 * having found one, capped at {@code initialLimit + collectedFrameCount} so sparse leading frames
 * cannot jump straight to full reduce-queue saturation in a single step;</li>
 * <li>when the reader announced nothing, to {@code initialLimit + collectedFrameCount} once the
 * frames of the initial limit held no row at all, ramping smoothly to full queue depth on
 * zero-match scans while bounding over-dispatch when a hit arrives after sparse leading frames.</li>
 * </ul>
 * When callers report unfiltered scanned row counts via {@link #onFrameCollected(long, long)} and
 * pass the average upcoming task size to {@link #get(int, long)}, the growth terms normalize
 * {@code collectedFrameCount} down to {@code min(collectedFrameCount, collectedScannedRowCount / upcomingFrameRowCount)}
 * so tiny ramped frames or small active tail partitions cannot inflate dispatch limits ahead of
 * much larger upcoming frames.
 * <p>
 * A read that nobody announced as limited keeps the limit unbounded, as does a reader that
 * announces that it reads every row.
 * <p>
 * The owner thread alone calls the methods of this class.
 */
public final class AdaptiveDispatchLimit {
    public static final int UNKNOWN_TASK_COUNT = 0;
    private static final long NO_ROW_COUNT = -1;
    private final int initialLimit;
    private final int workerCount;
    // Rows that the reader announced to read from the start of the read, NO_ROW_COUNT when it did not.
    private long announcedRowCount = NO_ROW_COUNT;
    // Frames collected since the start of the read, the empty ones included.
    private int collectedFrameCount;
    // Rows of the collected frames that the reader reads.
    private long collectedRowCount;
    // Unfiltered rows scanned across collected frames, 0 when callers do not report them.
    private long collectedScannedRowCount;
    private boolean isLimitedRead;
    // The LIMIT of the cursor itself, Long.MAX_VALUE when it has none.
    private long limitRowCount = Long.MAX_VALUE;
    // Frames collected locally on the owner thread before the first parallel dispatch wave.
    private int localCollectedFrameCount;

    public AdaptiveDispatchLimit(int initialLimit) {
        this(initialLimit, initialLimit);
    }

    public AdaptiveDispatchLimit(int initialLimit, int workerCount) {
        this.initialLimit = initialLimit;
        this.workerCount = workerCount;
    }

    /**
     * Marks the read as one that the reader may stop before the last row, as a parent that
     * implements a LIMIT announces with {@link RecordCursor#expectLimitedIteration()}.
     */
    public void expectLimitedRead() {
        isLimitedRead = true;
    }

    public int get() {
        return get(UNKNOWN_TASK_COUNT, 0);
    }

    public int get(int taskCount) {
        return get(taskCount, 0);
    }

    public int get(int taskCount, long upcomingFrameRowCount) {
        if (!isLimitedRead) {
            return Integer.MAX_VALUE;
        }
        if (initialLimit < 1) {
            // A limit below one makes the owner thread reduce every frame of a limited read.
            return initialLimit;
        }
        long expectedRowCount = limitRowCount;
        if (announcedRowCount != NO_ROW_COUNT) {
            if (announcedRowCount == Long.MAX_VALUE && limitRowCount == Long.MAX_VALUE) {
                // The reader reads every row, as LIMIT 5, 9223372036854775807 does.
                return Integer.MAX_VALUE;
            }
            expectedRowCount = Math.min(expectedRowCount, announcedRowCount);
        }
        // Normalize collected frames by upcoming task size when callers report scanned rows so
        // tiny ramped frames or small active tail partitions cannot inflate rampCap or yield
        // projections ahead of much larger upcoming frames.
        final int effectiveFrameCount = upcomingFrameRowCount > 0 && collectedScannedRowCount > 0
                ? (int) Math.min(collectedFrameCount, collectedScannedRowCount / upcomingFrameRowCount)
                : collectedFrameCount;
        final long rampCap = (long) initialLimit + effectiveFrameCount;
        long limit = Math.max(initialLimit, Integer.highestOneBit(effectiveFrameCount));
        if (expectedRowCount == Long.MAX_VALUE) {
            if (collectedRowCount == 0 && effectiveFrameCount >= initialLimit) {
                limit = Math.max(limit, rampCap);
            }
        } else if (effectiveFrameCount > 0) {
            final long neededRowCount = Math.max(expectedRowCount - collectedRowCount, 1);
            final long foundRowCount = Math.max(collectedRowCount, 1);
            // The frames that the needed rows take at the yield of the collected frames, rounded up,
            // bounded by rampCap so sparse or empty leading frames ramp smoothly rather than
            // saturating the reduce queue in a single step.
            final long frameCount = neededRowCount > (Long.MAX_VALUE - foundRowCount) / effectiveFrameCount
                    ? Long.MAX_VALUE
                    : (neededRowCount * effectiveFrameCount + foundRowCount - 1) / foundRowCount;
            limit = Math.max(limit, Math.min(frameCount, rampCap));
        }
        // When a single tail task sits beyond the initial parallel window and fits alongside the
        // workers via owner work-stealing (remaining == initialLimit + 1 <= workerCount + 1),
        // dispatch it in the first parallel wave rather than stalling it behind the first parallel
        // task's completion. Keep initialLimit == 1 strict so callers disabling speculative
        // dispatch never prefetch a second task.
        if (collectedFrameCount == localCollectedFrameCount
                && initialLimit > 1
                && initialLimit <= workerCount
                && taskCount > localCollectedFrameCount
                && taskCount - localCollectedFrameCount - 1 == initialLimit) {
            limit = Math.max(limit, taskCount - localCollectedFrameCount);
        }
        return (int) Math.min(limit, Integer.MAX_VALUE);
    }

    public int getInitialLimit() {
        return initialLimit;
    }

    /**
     * Returns whether the reader may stop before the last row: a parent announced a limited read
     * with {@link #expectLimitedRead()}, or the cursor has a LIMIT of its own.
     */
    public boolean isLimitedRead() {
        return isLimitedRead;
    }

    /**
     * Opens a read.
     *
     * @param limitRowCount the LIMIT of the cursor itself, Long.MAX_VALUE when it has none
     */
    public void of(long limitRowCount) {
        this.limitRowCount = limitRowCount;
        this.isLimitedRead = limitRowCount != Long.MAX_VALUE;
        toTop();
    }

    /**
     * Accounts for a collected frame.
     *
     * @param rowCount the rows of the frame that the reader reads, zero for an empty frame and for
     *                 a frame of a cancelled sequence
     */
    public void onFrameCollected(long rowCount) {
        onFrameCollected(rowCount, 0);
    }

    /**
     * Accounts for a collected frame along with its unfiltered scanned row count.
     *
     * @param rowCount        the rows of the frame that the reader reads, zero for an empty frame
     *                        and for a frame of a cancelled sequence
     * @param scannedRowCount unfiltered rows scanned in the frame, or {@code 0} when unavailable
     */
    public void onFrameCollected(long rowCount, long scannedRowCount) {
        onFrameCollected(rowCount, scannedRowCount, false);
    }

    /**
     * Accounts for a collected frame along with its unfiltered scanned row count and whether it
     * ran on the owner-local prefix before parallel dispatch started.
     *
     * @param rowCount        the rows of the frame that the reader reads, zero for an empty frame
     *                        and for a frame of a cancelled sequence
     * @param scannedRowCount unfiltered rows scanned in the frame, or {@code 0} when unavailable
     * @param isLocal         {@code true} when the frame was reduced locally before the first
     *                        parallel dispatch wave
     */
    public void onFrameCollected(long rowCount, long scannedRowCount, boolean isLocal) {
        collectedFrameCount++;
        if (isLocal) {
            localCollectedFrameCount++;
        }
        collectedRowCount += rowCount;
        if (scannedRowCount > 0) {
            collectedScannedRowCount = scannedRowCount > Long.MAX_VALUE - collectedScannedRowCount
                    ? Long.MAX_VALUE
                    : collectedScannedRowCount + scannedRowCount;
        }
    }

    /**
     * Takes the bound that the reader passes to {@link RecordCursor#skipRows(RecordCursor.Counter, long)}.
     *
     * @param pendingRowCount  rows of the collected frames that the reader has not read yet
     * @param skipRowCount     rows that the reader skips
     * @param maxRowsAfterSkip rows that the reader reads at most after the skip,
     *                         {@link RecordCursor#UNBOUNDED_ROW_COUNT} when it does not know
     */
    public void onSkip(long pendingRowCount, long skipRowCount, long maxRowsAfterSkip) {
        if (maxRowsAfterSkip == RecordCursor.UNBOUNDED_ROW_COUNT) {
            return;
        }
        final long consumedRowCount = Math.max(collectedRowCount - Math.max(pendingRowCount, 0), 0);
        final long skip = Math.max(skipRowCount, 0);
        final long max = Math.max(maxRowsAfterSkip, 0);
        announcedRowCount = max > Long.MAX_VALUE - consumedRowCount - skip
                ? Long.MAX_VALUE
                : consumedRowCount + skip + max;
    }

    /**
     * Restarts the read from the first frame. The read stays limited, and the reader announces its
     * bound again.
     */
    public void toTop() {
        announcedRowCount = NO_ROW_COUNT;
        collectedFrameCount = 0;
        localCollectedFrameCount = 0;
        collectedRowCount = 0;
        collectedScannedRowCount = 0;
    }

    /**
     * Restarts the read from the first frame. When {@code isFullScanCompleted} is true, the
     * previous pass read every frame without stopping early, so subsequent passes within the
     * same execution dispatch without a limit; otherwise the read stays limited and restarts
     * from the initial limit.
     */
    public void toTop(boolean isFullScanCompleted) {
        if (isFullScanCompleted) {
            isLimitedRead = false;
        }
        toTop();
    }
}
