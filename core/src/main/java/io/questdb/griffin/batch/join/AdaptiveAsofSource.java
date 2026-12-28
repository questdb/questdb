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

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ExchangeEvidence;
import io.questdb.griffin.batch.scan.ScanAccess;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Open-time memory guardrail for parallel in-order subquery ASOF/LT joins: when no query memory
 * limit is set, delegates directly to the parallel {@code ORDERED_BUILD} pipeline with zero
 * overhead; when a memory limit is active and estimated right-side build bytes exceed half the
 * limit, falls back to the 1-driver streaming {@link BatchAsofSweep} pipeline using
 * {@code O(distinct keys)} memory instead of materializing the right side.
 */
final class AdaptiveAsofSource implements BatchSource {
    // When right rowBound() is unknown (-1) and the query memory limit is at most 4 MiB, prefer streaming sweep.
    static final long UNKNOWN_ROWS_FALLBACK_LIMIT = 4L << 20;

    private final BatchOpen.Step chooseAfterFallbackOpen = this::chooseAfterFallbackOpen;
    private final long estimatedRightRowBytes;
    private final BatchSource fallback;
    private final BatchSource primary;
    private final BatchAsofSweep sweep;
    private @Nullable PlanAnalysis analysis;
    private int fallbackSegmentMark;
    private boolean isChosenOpen;
    private boolean isFallback;
    private long openLimit;

    AdaptiveAsofSource(BatchSource primary, BatchSource fallback, BatchAsofSweep sweep, long estimatedRightRowBytes) {
        this.primary = primary;
        this.fallback = fallback;
        this.sweep = sweep;
        this.estimatedRightRowBytes = Math.max(1L, estimatedRightRowBytes);
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        analysis = PlanAnalysis.of(open.getExecutionContext());
        final MemoryTracker tracker = open.getExecutionContext().getMemoryTracker();
        final long limit = tracker != null && tracker.hasLimit() ? tracker.getLimit() : 0;
        if (limit <= 0) {
            isFallback = false;
            isChosenOpen = true;
            primary.beginOpen(open);
            return;
        }
        // Memory limit active: open lightweight streaming sweep first (zero build materialization),
        // check right's rowBound(), and switch to parallel primary only if estimated build fits in limit / 2.
        openLimit = limit;
        fallbackSegmentMark = open.markSegments();
        isFallback = true;
        isChosenOpen = true;
        fallback.beginOpen(open);
        open.then(chooseAfterFallbackOpen);
    }

    @Override
    public long calculateSize() {
        return chosen().calculateSize();
    }

    @Override
    public long calculateSizeForCount() {
        return chosen().calculateSizeForCount();
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, primary);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, fallback));
    }

    @Override
    public void demand(long rows, long enoughRows) {
        chosen().demand(rows, enoughRows);
    }

    @Override
    public void finishRead() {
        chosen().finishRead();
    }

    @Override
    public @Nullable TableScan getFrameScan() {
        return null;
    }

    @Override
    public int getScanDirection() {
        final int primaryDir = primary.getScanDirection();
        return primaryDir == fallback.getScanDirection() ? primaryDir : RecordCursorFactory.SCAN_DIRECTION_OTHER;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return chosen().getSymbolTable(columnIndex);
    }

    @Override
    public boolean hasDeferredProjection() {
        return primary.hasDeferredProjection() || fallback.hasDeferredProjection();
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return chosen().newSymbolTable(columnIndex);
    }

    @Override
    public @Nullable BatchView next() {
        return chosen().next();
    }

    @Override
    public @Nullable BatchView nextBuffered() {
        return chosen().nextBuffered();
    }

    @Override
    public void readEvidence(ExchangeEvidence sink) {
        if (isChosenOpen) {
            chosen().readEvidence(sink);
        }
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        analysis = null;
        if (!isChosenOpen) {
            return failure;
        }
        isChosenOpen = false;
        return chosen().release(failure);
    }

    @Override
    public void collectUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
        if (isChosenOpen) {
            chosen().collectUnbuiltProducedFilters(out);
        } else {
            primary.collectUnbuiltProducedFilters(out);
            fallback.collectUnbuiltProducedFilters(out);
        }
    }

    @Override
    public boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
        return isChosenOpen
                ? chosen().hasUnreadyRuntimeFilter(candidates)
                : primary.hasUnreadyRuntimeFilter(candidates) || fallback.hasUnreadyRuntimeFilter(candidates);
    }

    @Override
    public long preDynamicFilterReportedSize() {
        return chosen().preDynamicFilterReportedSize();
    }

    @Override
    public long reportedSize() {
        return chosen().reportedSize();
    }

    @Override
    public void resumeAfterErrors() {
        chosen().resumeAfterErrors();
    }

    @Override
    public boolean retainsNativePages() {
        return isChosenOpen ? chosen().retainsNativePages() : primary.retainsNativePages() && fallback.retainsNativePages();
    }

    @Override
    public long rowBound() {
        return chosen().rowBound();
    }

    @Override
    public int deliveredOrdinal() {
        return chosen().deliveredOrdinal();
    }

    @Override
    public @Nullable ScanAccess scanAccess() {
        return chosen().scanAccess();
    }

    @Override
    public void serveLongBatches() {
        primary.serveLongBatches();
        fallback.serveLongBatches();
    }

    @Override
    public void setOutputRetained(boolean retained) {
        primary.setOutputRetained(retained);
        fallback.setOutputRetained(retained);
    }

    @Override
    public void startScanAhead() {
        chosen().startScanAhead();
    }

    @Override
    public void stop() {
        if (isChosenOpen) {
            chosen().stop();
        }
    }

    private void chooseAfterFallbackOpen(BatchOpen open) throws SqlException {
        final long rightRows = sweep.getSlaveRowBound();
        final long budget = openLimit >>> 1;
        final boolean exceedsBudget = rightRows < 0
                ? openLimit <= UNKNOWN_ROWS_FALLBACK_LIMIT
                : rightRows > 0 && rightRows > budget / estimatedRightRowBytes;
        if (exceedsBudget) {
            if (analysis != null) {
                analysis.addFact(this, "execution", "streamed on one driver under memory limit");
            }
            return;
        }
        isChosenOpen = false;
        final Throwable releaseFailure = fallback.release(null);
        open.truncateSegments(fallbackSegmentMark);
        CairoException.rethrowCleanupFailure(releaseFailure);
        isFallback = false;
        isChosenOpen = true;
        primary.beginOpen(open);
    }

    private BatchSource chosen() {
        return isFallback ? fallback : primary;
    }
}
