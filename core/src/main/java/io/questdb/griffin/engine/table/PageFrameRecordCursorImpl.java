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
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.cairo.sql.RowCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.IndexOrder;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Reads the rows of the page frames in frame order. {@link KeyOrderedPageFrameRecordCursor} reads them key by key, so
 * that the per-row path of this scan stays small enough for the JIT to inline it into the loops that drive it.
 */
public class PageFrameRecordCursorImpl extends AbstractPageFrameRecordCursor {
    // @TestOnly observability for the page frames that the gather of a read ordered by keys scans row by row rather
    // than probing the index once per key.
    @TestOnly
    public static final AtomicLong testDenseScanFrames = new AtomicLong();
    // @TestOnly observability for the models of a direct read and of a gather that a read ordered by keys runs to choose
    // between them.
    @TestOnly
    public static final AtomicLong testDirectModelRuns = new AtomicLong();
    // @TestOnly observability for the page frames whose rows of the keys of a window the gather of a read ordered by
    // keys counts by the index, key by key, before it scans them.
    @TestOnly
    public static final AtomicLong testFrameKeyCounts = new AtomicLong();
    // @TestOnly observability for the page frames the cursor opens a row cursor over, which shows whether a read ordered
    // by keys walks the page frames of a key that has no row there.
    @TestOnly
    public static final AtomicLong testReadFrames = new AtomicLong();
    // @TestOnly observability for the choices between the windows of a read ordered by keys and the passes of its keys
    // that the read makes without the model of those passes, see KeyOrderedPageFrameRecordCursor.isKeyPassCheaper().
    @TestOnly
    public static final AtomicLong testUnmodelledKeyPassChoices = new AtomicLong();
    // @TestOnly observability for the rows the cursor walks one at a time when it sizes itself or skips rows without
    // page frame arithmetic, which no row it returns reflects. A plain static boolean guards both counters, as in
    // BitmapIndexFwdReader.
    @TestOnly
    public static final AtomicLong testWalkedRows = new AtomicLong();
    @TestOnly
    public static boolean isWalkCounterEnabled = false;
    private static final long NO_SKIP_WALK = -1;
    protected final Function filter;
    private final boolean entityCursor;
    private final RowCursorFactory rowCursorFactory;
    protected SqlExecutionCircuitBreaker circuitBreaker;
    protected boolean isExhausted;
    protected long maxRowsAfterSkip = RecordCursor.UNBOUNDED_ROW_COUNT;
    protected RowCursor rowCursor;
    protected long rowsProducedSinceSkip;
    private boolean areCursorsPrepared;
    // The frame ordinal the LAST skip walk started at and the target it skipped, for the skip walk that
    // shaped the frames now in the address cache. NO_SKIP_WALK when an ordinary walk shaped them. A walk
    // that cuts frames differently than these two values say must not reuse those frames; see
    // resetFrameCache().
    private int cachedSkipWalkFrameCount = -1;
    private long cachedSkipWalkTarget = NO_SKIP_WALK;
    // The rows the last skipRows() call passed one at a time through hasNext(), in its row-by-row branch; 0 when it
    // passed them by page-frame row counts.
    private long rowsSkippedRowByRow;

    public PageFrameRecordCursorImpl(
            CairoConfiguration configuration,
            @Transient RecordMetadata metadata,
            RowCursorFactory rowCursorFactory,
            boolean entityCursor,
            // this cursor owns the "init()", "toTop()" and "cursorClosed()" lifecycle of filter
            @Nullable Function filter
    ) {
        super(configuration, metadata);
        assert !(rowCursorFactory instanceof KeyOrderedRowCursorFactory) || this instanceof KeyOrderedPageFrameRecordCursor
                : "a key ordered row cursor factory needs KeyOrderedPageFrameRecordCursor";
        this.rowCursorFactory = rowCursorFactory;
        this.entityCursor = entityCursor;
        this.filter = filter;
    }

    @Override
    public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, RecordCursor.Counter counter) {
        if (isExhausted) {
            return;
        }
        prepareRowCursorFactory();
        if (rowsProducedSinceSkip >= maxRowsAfterSkip) {
            isExhausted = true;
            return;
        }

        if (isSizeWalked()) {
            long walkedRows = 0;
            while (hasNext()) {
                counter.inc();
                walkedRows++;
            }
            countWalkedRows(walkedRows);
            return;
        }

        if (rowCursor != null) {
            while (rowsProducedSinceSkip < maxRowsAfterSkip && rowCursor.hasNext()) {
                rowCursor.next();
                counter.inc();
                rowsProducedSinceSkip++;
            }
            rowCursor = Misc.free(rowCursor);
        }

        // Full-partition counting already resolves inexact partitions. Interval counting,
        // pushdown pruning (which drops whole non-matching parquet row groups), a partly
        // consumed inexact partition, or a post-skip cap need frame-local counts instead.
        // Exact frames still contribute their spans without decoding or visiting their rows.
        if (!frameCursor.supportsSizeCalculation()
                || frameCursor.hasActivePushdownFilter()
                || (frameCount > 0 && frameCursor.hasInexactFrames())
                || maxRowsAfterSkip != RecordCursor.UNBOUNDED_ROW_COUNT) {
            final int cachedFrameCount = cachedSkipWalkTarget == NO_SKIP_WALK ? frameAddressCache.getFrameCount() : 0;
            int frameIndex = frameCount;
            PageFrame frame;
            while (rowsProducedSinceSkip < maxRowsAfterSkip && (frame = frameCursor.next()) != null) {
                this.circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
                final long rowCount = frameRowCount(
                        frame,
                        frameIndex < cachedFrameCount ? frameIndex : -1,
                        maxRowsAfterSkip - rowsProducedSinceSkip
                );
                frameIndex++;
                final long counted = Math.min(rowCount, maxRowsAfterSkip - rowsProducedSinceSkip);
                counter.add(counted);
                rowsProducedSinceSkip += counted;
            }
            isExhausted = true;
            return;
        }

        counter.add(frameCursor.getRemainingRowsInInterval());

        frameCursor.calculateSize(circuitBreaker, counter);
        isExhausted = true;
    }

    @Override
    public void close() {
        final boolean isOpen = frameCursor != null;
        rowCursor = Misc.free(rowCursor);
        super.close();
        if (isOpen) {
            Throwable failure = Function.cursorClosedBestEffort(null, filter);
            failure = rowCursorFactory.cursorClosed(failure);
            CairoException.rethrowCleanupFailure(failure);
        }
    }

    public RowCursorFactory getRowCursorFactory() {
        return rowCursorFactory;
    }

    /**
     * The rows {@link #hasNext()} yielded since the cursor opened, went back to its top or last
     * skipped: {@link #skipRows} zeroes the count as it starts, and again once a row-by-row skip
     * lands. The rows that skip walked are {@link #getRowsSkippedRowByRow()}.
     */
    @TestOnly
    public long getRowsProducedSinceSkip() {
        return rowsProducedSinceSkip;
    }

    /**
     * The rows the last {@link #skipRows} call passed one at a time through {@link #hasNext()}, in
     * its row-by-row branch: 0 when it passed them by page-frame row counts.
     */
    @TestOnly
    public long getRowsSkippedRowByRow() {
        return rowsSkippedRowByRow;
    }

    @Override
    public boolean hasNext() {
        if (isExhausted) {
            return false;
        }
        prepareRowCursorFactory();
        try {
            // frames are only decoded up to the cap; rows past it are undecoded memory
            if (rowsProducedSinceSkip >= maxRowsAfterSkip) {
                isExhausted = true;
                return false;
            }
            if (rowCursor != null && rowCursor.hasNext()) {
                final int frameIndex = frameCount - 1;
                final long rowIndex = rowCursor.next();
                frameMemoryPool.navigateTo(frameIndex, recordA);
                recordA.setRowIndex(rowIndex);
                rowsProducedSinceSkip++;
                return true;
            }

            if (hasSkipWalkFramesAtTop()) {
                dropSkipWalkFrames();
            }
            PageFrame frame;
            while ((frame = frameCursor.next()) != null) {
                final int frameIndex = addFrame(frame);
                final PageFrameMemory frameMemory = navigateToFrame(frame, frameIndex);
                rowCursor = Misc.free(rowCursor);
                rowCursor = rowCursorFactory.getCursor(frame, frameMemory);
                if (rowCursor.hasNext()) {
                    recordA.init(frameMemory);
                    recordA.setRowIndex(rowCursor.next());
                    rowsProducedSinceSkip++;
                    return true;
                }
            }
        } catch (NoMoreFramesException ignore) {
            isExhausted = true;
            return false;
        }

        isExhausted = true;
        return false;
    }

    // A scan of every row of its frames tells its row count from the table it opened, see size(), so an empty table
    // answers without a read, unless its size would read a catalog, see isSizeCheap().
    @Override
    public boolean isKnownEmpty() {
        return isSizeCheap() && size() == 0;
    }

    @Override
    public boolean isSizeCheap() {
        return frameCursor == null || !frameCursor.hasCustomFrames();
    }

    @Override
    public boolean isUsingIndex() {
        return rowCursorFactory.isUsingIndex();
    }

    @Override
    public void of(PageFrameCursor frameCursor, SqlExecutionContext sqlExecutionContext) throws SqlException {
        if (this.frameCursor != frameCursor) {
            close();
            this.frameCursor = frameCursor;
        }
        try {
            recordA.of(frameCursor);
            recordB.of(frameCursor);
            rowCursorFactory.init(frameCursor, sqlExecutionContext);
            circuitBreaker = sqlExecutionContext.getCircuitBreaker();
            frameMemoryPool.setCircuitBreaker(circuitBreaker);
            // Consult the breaker at open (time-throttled), so a scan over an empty table (zero frames, so the
            // per-frame check in hasNext never runs) still observes cancellation/timeout even when this cursor is
            // not the query's first breaker consultation. The time-throttled variant checks cancellation/timeout
            // unconditionally (so the count-throttle window can't skip it, unlike statefulThrowExceptionIfTripped())
            // while bounding the connection probe to once per wall-clock window, matching the per-frame check above.
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
            areCursorsPrepared = false;
            isExhausted = false;
            rowCursor = Misc.free(rowCursor);
            maxRowsAfterSkip = RecordCursor.UNBOUNDED_ROW_COUNT;
            rowsProducedSinceSkip = 0;
            cachedSkipWalkFrameCount = -1;
            cachedSkipWalkTarget = NO_SKIP_WALK;
            // prepare for page frame iteration
            super.init(sqlExecutionContext.getMemoryTracker());
            if (filter != null) {
                filter.init(this, sqlExecutionContext);
            }
        } catch (Throwable th) {
            Misc.free(this, th);
            throw th;
        }
    }

    @Override
    public long preComputedStateSize() {
        return RecordCursor.fromBool(areCursorsPrepared);
    }

    @Override
    public long size() {
        // Same gate as calculateSize() and skipRows(): pushdown pruning drops whole
        // non-matching parquet row groups, so frameCursor.size() reports physical rows
        // the cursor never yields. Report unknown size instead of that over-count.
        // Check entityCursor and frameCursor.size() before hasInexactFrames() so
        // interval scans (whose size() is always -1) and non-entity cursors never open
        // or bind Delta partition states just to return -1.
        if (!entityCursor || frameCursor.hasActivePushdownFilter()) {
            return -1;
        }
        final long size = frameCursor.size();
        return size < 0 || frameCursor.hasInexactFrames() ? -1 : size;
    }

    @Override
    public long sizeEstimate() {
        if (!entityCursor || frameCursor == null || frameCursor.hasActivePushdownFilter()) {
            return -1;
        }
        return frameCursor.sizeEstimate();
    }

    @Override
    public long sizeUpperBound() {
        if (!entityCursor || frameCursor == null || frameCursor.hasActivePushdownFilter()) {
            return -1;
        }
        return frameCursor.sizeUpperBound();
    }

    @Override
    public void skipRows(Counter rowCount, long requestedMaxRowsAfterSkip) {
        if (isExhausted) {
            return;
        }
        prepareRowCursorFactory();

        // Zero-read counting / early exhaustion (requestedMaxRowsAfterSkip <= 0) is sound for
        // any entity scan regardless of direction because no frame rows are read after skip.
        // Leading-row decode clamping additionally requires ascending in-frame row order
        // (isForwardScan()), because PageFrameBwdRowCursor reads from rowCount - 1 down to 0.
        // Pushdown pruning does not forfeit either: a page frame never spans more than one row
        // group, so pruning drops whole frames rather than rows inside a frame.
        final boolean isEntity = filter == null && rowCursorFactory.isEntity();
        final boolean canClamp = isEntity && rowCursorFactory.isForwardScan();
        final long postSkipMaxRows;
        if (isEntity && requestedMaxRowsAfterSkip <= 0) {
            postSkipMaxRows = 0;
        } else if (canClamp) {
            postSkipMaxRows = requestedMaxRowsAfterSkip;
        } else {
            postSkipMaxRows = RecordCursor.UNBOUNDED_ROW_COUNT;
        }
        rowsProducedSinceSkip = 0;
        rowsSkippedRowByRow = 0;

        // The fast path below cuts frames at the skip target, so it must not run over frames a walk that
        // cut them elsewhere left in the address cache - it would read their addresses and page limits
        // with this walk's row counts. Two walks cut frames the same way when neither skips, or when both
        // skip the same rows from the top of the cursor; a skip walk is deterministic, so those frames
        // are this walk's own and stay reusable. See resetFrameCache().
        // Only a layout whose skips were all issued from the top can be repeated, hence the two
        // frameCount == 0 tests: a mid-walk skip records its own ordinal, which no compare matches, so a
        // layout it cut gets dropped rather than reused. That also keeps this compare and the record
        // below on the SAME quantity - at frameCount == 0 toTop()/of() has freed rowCursor, so the
        // mid-frame drain further down cannot move the target between the two.
        final long requestedSkip = rowCount.get();
        final boolean isCachedWalkRepeated = requestedSkip > 0
                ? frameCount == 0 && cachedSkipWalkFrameCount == 0 && requestedSkip == cachedSkipWalkTarget
                : cachedSkipWalkTarget == NO_SKIP_WALK;
        final boolean isCountOnlySkip = postSkipMaxRows == 0 && filter == null && !rowCursorFactory.isUsingIndex();
        final boolean hasFramesOfAnotherWalk = !isCountOnlySkip && !isCachedWalkRepeated && frameAddressCache.getFrameCount() > frameCount;

        // Use slow path when:
        // - filter is present (need to evaluate each row)
        // - using index (row order may not be sequential)
        // - frames of an earlier walk are cached and this walk is already past its first frame: the cache
        //   cannot be renumbered from zero without stranding the frames this walk has already handed out,
        //   so skip row by row instead, which cuts frames exactly where the cached ones were cut. Those
        //   leftovers are always an ORDINARY cut: a walk only gets past its first frame without dropping
        //   the cache when it reproduced the cached layout's leading skip (or when neither walk skipped),
        //   and a skip that ran after that point recorded its own ordinal, which stops the next walk from
        //   reaching here at all.
        if (filter != null || rowCursorFactory.isUsingIndex() || (hasFramesOfAnotherWalk && frameCount > 0)) {
            // hasNext() charges every row it yields against the clamp, but the rows this loop
            // walks are the skip itself, not reads after it. So walk unclamped and arm the
            // clamp only once the skip lands, mirroring ReadParquetRecordCursor.isInSkipRows.
            // Clamping the walk lets the first hasNext() find the budget already spent and
            // report exhaustion, which skips nothing whenever postSkipMaxRows is 0 -- the
            // value LimitRecordCursor.calculateSize() passes to size a cursor it will not read.
            maxRowsAfterSkip = RecordCursor.UNBOUNDED_ROW_COUNT;
            final long skipCount = rowCount.get();
            while (rowCount.get() > 0 && hasNext()) {
                rowCount.dec();
            }
            countWalkedRows(skipCount - rowCount.get());
            maxRowsAfterSkip = postSkipMaxRows;
            rowsSkippedRowByRow = rowsProducedSinceSkip;
            rowsProducedSinceSkip = 0;
            return;
        }
        maxRowsAfterSkip = postSkipMaxRows;
        if (hasFramesOfAnotherWalk) {
            // Only reachable at the top of the cursor, where nothing holds a frame ordinal yet.
            dropSkipWalkFrames();
        }

        // If we're mid-frame after hasNext() calls, exhaust current rowCursor first,
        // then fall through to the fast path for remaining frames
        if (rowCursor != null) {
            while (rowCount.get() > 0 && rowCursor.hasNext()) {
                rowCursor.next();
                rowCount.dec();
            }
            if (rowCount.get() == 0) {
                if (maxRowsAfterSkip == 0) {
                    assert isEntity;
                    rowCursor = Misc.free(rowCursor);
                    isExhausted = true;
                }
                return;
            }
            rowCursor = Misc.free(rowCursor);
        }

        long skipTarget = rowCount.get();
        if (skipTarget <= 0) {
            if (maxRowsAfterSkip == 0) {
                assert isEntity;
                isExhausted = true;
            }
            return;
        }
        // Record this skip walk so a later walk can tell whether the cached frames match its cut.
        // A count-only skip (maxRowsAfterSkip == 0) never writes to frameAddressCache, so it leaves
        // any prior walk's cached layout intact.
        // Mark the walk non-reusable until the loop completes so a mid-loop exception forces the
        // next walk to drop any partial speculative entry rather than alias frameMemoryPool.
        final int skipStartFrameCount = frameCount;
        if (maxRowsAfterSkip != 0) {
            cachedSkipWalkFrameCount = -1;
            cachedSkipWalkTarget = skipTarget;
        }
        PageFrame pageFrame;
        PageFrameMemory landingMemory = null;
        long landingFrameSize = 0;
        while ((pageFrame = frameCursor.next(maxRowsAfterSkip == 0 ? Long.MAX_VALUE : skipTarget)) != null) {
            landingMemory = null;
            // Consult the breaker on each frame so a skip across many partitions or pruned parquet row
            // groups stays cancellable, matching hasNext().
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
            long frameSize = pageFrame.getPartitionHi() - pageFrame.getPartitionLo();
            if (pageFrame.isSkipSkeleton()) {
                assert maxRowsAfterSkip == 0 || frameSize <= skipTarget : "skip skeleton overshot the skip target [frameSize=" + frameSize
                        + ", skipTarget=" + skipTarget + ']';
            }

            // Only inexact frames whose row count no reader resolved before need decode
            // to determine how many rows the skip consumes. Skipped and count-only frames
            // never enter frameAddressCache; only the landing frame is registered.
            if (!pageFrame.isExactRowCount()) {
                final long resolved = pageFrame.getResolvedRowCount();
                if (resolved > -1) {
                    frameSize = resolved;
                } else if (skipTarget >= frameSize) {
                    frameSize = frameMemoryPool.countRows(pageFrame);
                } else if (maxRowsAfterSkip == 0) {
                    assert isEntity;
                    assert skipTarget <= Integer.MAX_VALUE;
                    frameSize = frameMemoryPool.countRows(pageFrame, (int) skipTarget);
                } else if (frameCount < frameAddressCache.getFrameCount()
                        && !frameAddressCache.describesCachedFrame(frameCount, pageFrame)) {
                    // Repeated skip walk over an unresolved frame that never caches a resolved
                    // count (e.g. a sub-window): slot frameCount already holds pass 1's landing
                    // frame, so count this skipped frame via scratch without aliasing that slot.
                    frameSize = frameMemoryPool.countRows(pageFrame);
                } else {
                    frameAddressCache.add(frameCount++, pageFrame);
                    if (canClamp && maxRowsAfterSkip < frameSize - skipTarget) {
                        final long needed = skipTarget + maxRowsAfterSkip;
                        assert needed <= Integer.MAX_VALUE;
                        landingMemory = frameMemoryPool.navigateToLeadingRows(frameCount - 1, (int) needed);
                    } else {
                        landingMemory = frameMemoryPool.navigateTo(frameCount - 1);
                    }
                    frameSize = landingMemory.getRowCount();
                }
            }
            if (frameSize > skipTarget) {
                if (maxRowsAfterSkip == 0) {
                    assert isEntity;
                    rowCount.dec(skipTarget);
                    rowCursor = Misc.free(rowCursor);
                    isExhausted = true;
                    return;
                }
                if (landingMemory == null) {
                    assert !pageFrame.isSkipSkeleton();
                    frameAddressCache.add(frameCount++, pageFrame);
                }
                landingFrameSize = frameSize;
                rowCount.dec(skipTarget);
                break;
            }
            if (landingMemory != null && skipStartFrameCount == 0) {
                // Speculatively cached unresolved frame at slot 0 deduplicated to <= skipTarget.
                // Nothing has been yielded yet, so drop it now and keep slot 0 for the real
                // landing frame: Pass 1 and Pass 2 then assign identical ordinals, keeping
                // Pass 1 rowIds valid for recordAt() across rewinds and letting Pass 2 hit
                // the cached landing frame directly.
                resetFrameCache();
            }
            rowCount.dec(frameSize);
            skipTarget -= frameSize;
            if (skipTarget == 0 && maxRowsAfterSkip == 0) {
                assert isEntity;
                rowCursor = Misc.free(rowCursor);
                isExhausted = true;
                return;
            }
        }
        if (maxRowsAfterSkip != 0) {
            cachedSkipWalkFrameCount = skipStartFrameCount;
        }

        // page frame is null when table has no partitions so there's nothing to skip
        if (pageFrame != null) {
            if (maxRowsAfterSkip == 0) {
                assert isEntity;
                rowCursor = Misc.free(rowCursor);
                isExhausted = true;
                return;
            }
            final int frameIndex = frameCount - 1;
            final PageFrameMemory frameMemory;
            if (pageFrame.isExactRowCount()) {
                final long roomInFrame = landingFrameSize - skipTarget;
                final long takeFromFrame = Math.min(roomInFrame, maxRowsAfterSkip);
                // The skipped frame prefix is never read, so the decode window starts at
                // the skip landing row; the pool rebases published addresses to keep
                // frame-relative row indexes valid. Only a forward 1:1 scan may do this.
                final int inFrameLo = canClamp ? (int) Math.min(skipTarget, Integer.MAX_VALUE) : 0;
                final int inFrameHi = (int) Math.min(skipTarget + takeFromFrame, Integer.MAX_VALUE);
                frameMemory = frameMemoryPool.navigateTo(frameIndex, inFrameLo, inFrameHi);
            } else if (landingMemory != null) {
                frameMemory = landingMemory;
            } else if (canClamp && maxRowsAfterSkip < landingFrameSize - skipTarget) {
                final long needed = skipTarget + maxRowsAfterSkip;
                assert needed <= Integer.MAX_VALUE;
                frameMemory = frameMemoryPool.navigateToLeadingRows(frameIndex, (int) needed);
            } else {
                frameMemory = frameMemoryPool.navigateTo(frameIndex);
            }
            // move to frame, rowlo doesn't matter
            recordA.init(frameMemory);
            recordA.setRowIndex(0);
            rowCursor = Misc.free(rowCursor);
            rowCursor = rowCursorFactory.getCursor(pageFrame, frameMemory);
            rowCursor.jumpTo(skipTarget);
        } else {
            isExhausted = true;
        }
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Page frame scan");
    }

    @Override
    public void toTop() {
        if (filter != null) {
            filter.toTop();
        }
        rowCursor = Misc.free(rowCursor);
        isExhausted = false;
        maxRowsAfterSkip = RecordCursor.UNBOUNDED_ROW_COUNT;
        rowsProducedSinceSkip = 0;
        super.toTop();
    }

    protected static void countWalkedRows(long rows) {
        if (isWalkCounterEnabled) {
            testWalkedRows.addAndGet(rows);
        }
    }

    /**
     * Returns the cursor over the rows the per-key row cursor factories find, in the index order the planner chose:
     * key by key for {@link IndexOrder#KEY}, otherwise in page frame order, merged by the row cursor factory
     * that the order names.
     */
    static PageFrameRecordCursorImpl newIndexScanCursor(
            CairoConfiguration configuration,
            @Transient RecordMetadata metadata,
            IndexOrder indexOrder,
            ObjList<? extends FunctionBasedRowCursorFactory> cursorFactories,
            int[] cursorFactoriesIdx,
            int indexDirection,
            @Nullable Function filter
    ) {
        return switch (indexOrder) {
            case KEY -> new KeyOrderedPageFrameRecordCursor(
                    configuration,
                    metadata,
                    new KeyOrderedSequentialRowCursorFactory(cursorFactories, cursorFactoriesIdx, indexDirection),
                    false,
                    filter
            );
            case TIMESTAMP, TABLE -> new PageFrameRecordCursorImpl(
                    configuration,
                    metadata,
                    new HeapRowCursorFactory(cursorFactories, cursorFactoriesIdx),
                    false,
                    filter
            );
            case TABLE_PER_FRAME -> new PageFrameRecordCursorImpl(
                    configuration,
                    metadata,
                    new BitSetRowCursorFactory(cursorFactories, cursorFactoriesIdx, filter),
                    false,
                    filter
            );
            case KEY_PER_FRAME -> new PageFrameRecordCursorImpl(
                    configuration,
                    metadata,
                    new SequentialRowCursorFactory(cursorFactories, cursorFactoriesIdx),
                    false,
                    filter
            );
            case NONE -> throw new UnsupportedOperationException();
        };
    }

    /**
     * Caches the addresses of the page frame under the next frame index of the walk and returns that index, once the
     * circuit breaker lets the walk go on. The breaker is consulted once per page frame, so that a walk of many page
     * frames stays cancellable, through its time-throttled check: the count-throttled one would skip about two million
     * page frames between real checks, and the un-throttled one would probe the connection with a recv() per page
     * frame, which a nested-loop or cross join that walks this cursor once per master row turns into a syscall per
     * master row. The time-throttled check reads the cancellation and the timeout every page frame and probes the
     * connection once per wall-clock window of the query.
     */
    protected final int addFrame(PageFrame frame) {
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
        frameAddressCache.add(frameCount, frame);
        return frameCount++;
    }

    protected final void dropSkipWalkFrames() {
        resetFrameCache();
        cachedSkipWalkFrameCount = -1;
        cachedSkipWalkTarget = NO_SKIP_WALK;
    }

    /**
     * True at the first page frame of a walk while the cached frames are a skip walk's, which cuts frames where an
     * ordinary walk does not, so the walk drops them with {@link #dropSkipWalkFrames()} before it reads any of them.
     * The walk tests this in its own row loop, where the JIT profiles the branch as never taken and leaves the drop
     * out of the compiled loop.
     */
    protected final boolean hasSkipWalkFramesAtTop() {
        return frameCount == 0 && cachedSkipWalkTarget != NO_SKIP_WALK;
    }

    /**
     * True when the cursor counts its size by walking its rows rather than by page frame arithmetic.
     */
    protected boolean isSizeWalked() {
        // Filters and indexes can select individual rows, so they must walk row by row.
        return filter != null || rowCursorFactory.isUsingIndex();
    }

    /**
     * True when the clamp of a skip may decode only the leading rows of a parquet frame, which is sound only for a
     * scan that yields the frame's rows 1:1 in ascending order. isEntity() is that guarantee; a scattered/index row
     * cursor reports false. Pushdown pruning does not forfeit the clamp: a page frame never spans more than one row
     * group, so pruning drops whole frames rather than rows inside a frame, and every frame the scan does yield stays
     * 1:1.
     */
    protected final boolean isSkipClampable() {
        return filter == null && rowCursorFactory.isEntity() && rowCursorFactory.isForwardScan();
    }

    /**
     * Prepares the row cursor factory over the page frames once per {@link #of(PageFrameCursor, SqlExecutionContext)}.
     *
     * @return true when this call prepared it
     */
    protected final boolean prepareRowCursorFactory() {
        if (!areCursorsPrepared) {
            rowCursorFactory.prepareCursor(frameCursor);
            areCursorsPrepared = true;
            return true;
        }
        return false;
    }

    // The rows {@code frame} yields (capped at {@code maxRows} when counting an
    // unresolved inexact frame): its span when exact, the count a reader resolved before when
    // known, otherwise a keys-only count through the pool (reusing the cached frame slot when
    // already populated, or a single scratch slot without growing frameAddressCache).
    private long frameRowCount(PageFrame frame, int cachedFrameIndex, long maxRows) {
        final long frameSize = frame.getPartitionHi() - frame.getPartitionLo();
        if (frame.isExactRowCount()) {
            return frameSize;
        }
        final long resolved = frame.getResolvedRowCount();
        if (resolved > -1) {
            return resolved;
        }
        if (cachedFrameIndex > -1) {
            if (maxRows < frameSize) {
                assert maxRows <= Integer.MAX_VALUE;
                return frameMemoryPool.countRows(cachedFrameIndex, (int) maxRows);
            }
            return frameMemoryPool.countRows(cachedFrameIndex);
        }
        if (maxRows < frameSize) {
            assert maxRows <= Integer.MAX_VALUE;
            return frameMemoryPool.countRows(frame, (int) maxRows);
        }
        return frameMemoryPool.countRows(frame);
    }

    protected final PageFrameMemory navigateToFrame(PageFrame frame, int frameIndex) {
        final long remaining = maxRowsAfterSkip - rowsProducedSinceSkip;
        final long frameSize = frame.getPartitionHi() - frame.getPartitionLo();
        final long clampedHi = Math.min(frameSize, remaining);
        final int inFrameHi = (int) Math.min(clampedHi, Integer.MAX_VALUE);
        return frame.isExactRowCount()
                ? frameMemoryPool.navigateTo(frameIndex, inFrameHi)
                : frameMemoryPool.navigateToLeadingRows(frameIndex, inFrameHi);
    }
}
