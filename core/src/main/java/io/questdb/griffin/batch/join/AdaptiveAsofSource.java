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

package io.questdb.griffin.batch.join;

import io.questdb.cairo.CairoException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.EitherSource;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.std.MemoryTracker;
import org.jetbrains.annotations.Nullable;

/**
 * Open-time memory guardrail for parallel in-order subquery ASOF/LT joins: when no query memory
 * limit is set, delegates directly to the parallel {@code ORDERED_BUILD} pipeline with zero
 * overhead; when a memory limit is active and estimated right-side build bytes exceed half the
 * limit, falls back to the 1-driver streaming {@link BatchAsofSweep} pipeline using
 * {@code O(distinct keys)} memory instead of materializing the right side.
 */
final class AdaptiveAsofSource extends EitherSource {
    // When right rowBound() is unknown (-1) and the query memory limit is at most 4 MiB, prefer streaming sweep.
    static final long UNKNOWN_ROWS_FALLBACK_LIMIT = 4L << 20;
    // For single-stream ordered right plans (LIMIT/window), keep sweep when left is tiny or right exceeds this cap
    // without a much larger left side to amortize serial right materialization across parallel left probing.
    static final long SINGLE_STREAM_LEFT_PARALLEL_MIN = 32_768L;
    static final long SINGLE_STREAM_RIGHT_BUILD_CAP = 65_536L;

    private final BatchOpen.Step chooseAfterFallbackOpen = this::chooseAfterFallbackOpen;
    private final long estimatedRightRowBytes;
    private final boolean isSingleStreamOrderedRight;
    private final BatchAsofSweep sweep;
    private @Nullable PlanAnalysis analysis;
    private int fallbackSegmentMark;
    private boolean isFallback;
    private long openLimit;

    AdaptiveAsofSource(
            BatchSource primary,
            BatchSource fallback,
            BatchAsofSweep sweep,
            long estimatedRightRowBytes,
            boolean isSingleStreamOrderedRight
    ) {
        super(primary, fallback);
        this.sweep = sweep;
        this.estimatedRightRowBytes = Math.max(1L, estimatedRightRowBytes);
        this.isSingleStreamOrderedRight = isSingleStreamOrderedRight;
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        analysis = PlanAnalysis.of(open.getExecutionContext());
        final MemoryTracker tracker = open.getExecutionContext().getMemoryTracker();
        final long limit = tracker != null && tracker.hasLimit() ? tracker.getLimit() : 0;
        if (limit <= 0 && !isSingleStreamOrderedRight) {
            isFallback = false;
            isChosenOpen = true;
            first.beginOpen(open);
            return;
        }
        // Open lightweight streaming sweep first (zero build materialization), inspect actual open-time
        // row bounds against memory budget and left/right sizes, and switch to parallel primary when justified.
        openLimit = limit;
        fallbackSegmentMark = open.markSegments();
        isFallback = true;
        isChosenOpen = true;
        second.beginOpen(open);
        open.then(chooseAfterFallbackOpen);
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        analysis = null;
        return super.release(failure);
    }

    @Override
    protected BatchSource chosen() {
        return isFallback ? second : first;
    }

    private void chooseAfterFallbackOpen(BatchOpen open) throws SqlException {
        final long rightRows = sweep.getSlaveRowBound();
        final long leftRows = sweep.getMasterRowBound();
        final boolean isOverBudget;
        if (openLimit > 0) {
            final long budget = openLimit >>> 1;
            isOverBudget = rightRows < 0
                    ? openLimit <= UNKNOWN_ROWS_FALLBACK_LIMIT
                    : rightRows > 0 && rightRows > budget / estimatedRightRowBytes;
        } else {
            isOverBudget = false;
        }
        final boolean isSingleStreamSweep = isSingleStreamOrderedRight
                && (leftRows >= 0 && leftRows < SINGLE_STREAM_LEFT_PARALLEL_MIN
                || rightRows > SINGLE_STREAM_RIGHT_BUILD_CAP && (leftRows < 0 || rightRows > leftRows / 2)
                || rightRows < 0 && leftRows < 0);
        if (isOverBudget || isSingleStreamSweep) {
            if (analysis != null) {
                analysis.addFact(this, "execution", isOverBudget
                        ? "streamed on one driver under memory limit"
                        : "streamed on one driver for single-stream right input");
            }
            return;
        }
        isChosenOpen = false;
        final Throwable releaseFailure = second.release(null);
        open.truncateSegments(fallbackSegmentMark);
        CairoException.rethrowCleanupFailure(releaseFailure);
        isFallback = false;
        isChosenOpen = true;
        first.beginOpen(open);
    }
}
