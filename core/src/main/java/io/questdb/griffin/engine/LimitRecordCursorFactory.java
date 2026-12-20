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

package io.questdb.griffin.engine;

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.AbstractPageFrameRecordCursor;
import io.questdb.griffin.engine.table.AsyncHashJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.MasterSuffixRows;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rows;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

public class LimitRecordCursorFactory extends AbstractRecordCursorFactory {
    private final RecordCursorFactory base;
    private final LimitBounds bounds;
    private final LimitRecordCursor cursor;
    private final @Nullable ObjList<AsyncHashJoinRecordCursorFactory> limitBoundJoins;
    private ReverseLimitPageFrameRecordCursor reverseCursor;

    /**
     * {@code masterSuffixRows}: the last master rows of the join the base runs, which the base factory owns. When the
     * join emits fewer rows than a negative LIMIT selects over the last master rows, the cursor rewinds
     * the join, which keeps its slave side, over older master rows only, until the join emits as many rows as the
     * LIMIT selects or reads all master rows. The rows of each master row come out together and in master order, so
     * the last rows of the join are those of the master rows it emitted them for, and the cursor rewinds the join over
     * just those master rows to return them.
     */
    public LimitRecordCursorFactory(
            RecordCursorFactory base,
            LimitBounds bounds,
            @Nullable MasterSuffixRows masterSuffixRows
    ) {
        this(base, bounds, masterSuffixRows, null);
    }

    /**
     * {@code limitBoundJoins}: the parallel hash joins whose rows bound the rows of the base, one for one, which
     * {@link #getCursor} hands the rows the LIMIT reads before it opens the base, so that each join dispatches no
     * more page frames than they need; see {@link AsyncHashJoinRecordCursorFactory#setLimitRows(long)}. The base
     * factory owns them.
     */
    public LimitRecordCursorFactory(
            RecordCursorFactory base,
            LimitBounds bounds,
            @Nullable MasterSuffixRows masterSuffixRows,
            @Nullable ObjList<AsyncHashJoinRecordCursorFactory> limitBoundJoins
    ) {
        super(base.getMetadata());
        // A LIMIT that reads the last master rows of a join reads them from a serial join, see MasterSuffixRows.
        assert masterSuffixRows == null || limitBoundJoins == null;
        this.base = base;
        this.bounds = bounds;
        this.cursor = new LimitRecordCursor(bounds, masterSuffixRows);
        this.limitBoundJoins = limitBoundJoins;
    }

    /**
     * The rows of its base that a LIMIT with the given bounds reads first, as a parallel hash join under it counts
     * them: the larger bound where both are non-negative and one is positive, else {@link Long#MAX_VALUE}, as for a
     * negative or a NULL bound, which reads every row.
     */
    public static long boundRows(LimitBounds.Values values) {
        final long limitRows = values.isFirstN() ? Math.max(values.getLo(), values.getHi()) : -1;
        return limitRows > 0 ? limitRows : Long.MAX_VALUE;
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return base;
    }

    @TestOnly
    public long getWalkedRowCount() {
        return cursor.walkedRowCount;
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        if (limitBoundJoins != null) {
            // Evaluate the LIMIT once, before the base opens, so that every parallel hash join it reaches takes the
            // rows it reads without evaluating the LIMIT again.
            bounds.init(null, executionContext);
            final long boundRows = boundRows(bounds.getValues());
            for (int i = 0, n = limitBoundJoins.size(); i < n; i++) {
                limitBoundJoins.getQuick(i).setLimitRows(boundRows);
            }
        }
        final RecordCursor baseCursor = base.getCursor(executionContext);
        try {
            final boolean supportsReverseScan = base.supportsReversePageFrameScan() && executionContext.getCairoEngine() != null;
            if (limitBoundJoins != null) {
                cursor.ofResolvedBounds(baseCursor, executionContext, supportsReverseScan);
            } else {
                cursor.of(baseCursor, executionContext, supportsReverseScan);
            }
            if (cursor.canUseReversePageFrameScan(supportsReverseScan)) {
                final LimitBounds.Values values = bounds.getValues();
                final long tailSkip = -values.getHi();
                final long take = values.getHi() - values.getLo();
                final boolean baseDescending = base.getScanDirection() == SCAN_DIRECTION_BACKWARD;
                final int reverseOrder = baseDescending
                        ? PartitionFrameCursorFactory.ORDER_ASC
                        : PartitionFrameCursorFactory.ORDER_DESC;
                cursor.close();
                final PageFrameCursor reverseFrameCursor = base.getPageFrameCursor(executionContext, reverseOrder);
                if (reverseFrameCursor != null) {
                    try {
                        if (reverseCursor == null) {
                            reverseCursor = new ReverseLimitPageFrameRecordCursor(
                                    executionContext.getCairoEngine().getConfiguration(),
                                    getMetadata()
                            );
                        }
                        reverseCursor.of(reverseFrameCursor, executionContext, tailSkip, take, baseDescending);
                        return reverseCursor;
                    } catch (Throwable th) {
                        if (reverseCursor != null && reverseCursor.getPageFrameCursor() == reverseFrameCursor) {
                            reverseCursor.close();
                        } else {
                            Misc.free(reverseFrameCursor);
                        }
                        throw th;
                    }
                }
                final RecordCursor reopenedBase = base.getCursor(executionContext);
                cursor.ofResolvedBounds(reopenedBase, executionContext, false);
            }
            return cursor;
        } catch (Throwable th) {
            cursor.close();
            throw th;
        }
    }

    @Override
    public int getScanDirection() {
        return base.getScanDirection();
    }

    @Override
    public boolean hasTableScanTimestamp() {
        return base.hasTableScanTimestamp();
    }

    @Override
    public boolean implementsLimit() {
        return true;
    }

    // Stable iff the limit expressions (which may be arbitrary functions) and the base are stable.
    @Override
    public boolean isNonDeterministic() {
        return bounds.isNonDeterministic() || base.isNonDeterministic();
    }

    @Override
    public boolean isLegacyStableWithinExecution() {
        final Function leftFunc = bounds.getLoFunction();
        if (leftFunc != null && !leftFunc.isStableWithinExecution()) {
            return false;
        }
        final Function rightFunc = bounds.getHiFunction();
        if (rightFunc != null && !rightFunc.isStableWithinExecution()) {
            return false;
        }
        return base.isLegacyStableWithinExecution();
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return base.recordCursorSupportsRandomAccess();
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Limit");
        final Function leftFunc = bounds.getLoFunction();
        final Function rightFunc = bounds.getHiFunction();
        final boolean isCursorOpen = cursor.base != null || (reverseCursor != null && reverseCursor.isOpen());
        if (leftFunc != null) {
            sink.meta(rightFunc != null ? "left" : "value");
            sink.val(leftFunc);
            if (leftFunc.isRuntimeConstant() && isCursorOpen) {
                sink.val('[').val(bounds.getLoArg()).val(']');
            }
        }
        if (rightFunc != null) {
            sink.meta("right").val(rightFunc);
            if (rightFunc.isRuntimeConstant() && isCursorOpen) {
                sink.val('[').val(bounds.getHiArg()).val(']');
            }
        }

        if (isCursorOpen && leftFunc != null && bounds.getLoArg() != Numbers.LONG_NULL) {
            if (cursor.isBaseSizeKnown()) {
                sink.meta("skip-rows").val(cursor.baseRowsToSkip);
                sink.meta("take-rows").val(cursor.baseRowsToTake);
            } else if (cursor.areBoundsResolved()) {
                sink.meta("skip-rows-max").val(cursor.baseRowsToSkip);
                sink.meta("take-rows-max").val(cursor.baseRowsToTake);
            } else {
                final long lo = bounds.getValues().getLo();
                final long hi = bounds.getValues().getHi();
                if (lo < 0) {
                    sink.meta("skip-rows").val("baseRows").val(lo);
                    sink.meta("take-rows-max").val(hi - lo);
                } else {
                    // lo >= 0
                    // If both lo and hi were >= 0, bounds would already have been resolved in cursor.of().
                    // But cursor bounds aren't resolved, therefore hi < 0.
                    sink.meta("skip-rows-max").val(lo);
                    sink.meta("take-rows").val("baseRows").val(hi - lo);
                }
            }
        }
        sink.child(base);
    }

    @Override
    public boolean usesCompiledFilter() {
        return base.usesCompiledFilter();
    }

    @Override
    public boolean usesIndex() {
        return base.usesIndex();
    }

    @Override
    protected void _close() {
        final ReverseLimitPageFrameRecordCursor reverse = this.reverseCursor;
        this.reverseCursor = null;
        Throwable failure = Misc.freeBestEffort(null, reverse);
        failure = Misc.freeBestEffort(failure, base);
        failure = bounds.close(failure);
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Applies a LIMIT over a base cursor; a negative LIMIT counts the base rows first, then skips to the last ones.
     */
    public static class LimitRecordCursor implements RecordCursor {
        private final LimitBounds bounds;
        private final RecordCursor.Counter counter = new Counter();
        // The trailing master rows of one read of the master scan whose joined rows cover the rows the LIMIT still
        // misses, as a ring of (row id, joined row count) pairs; null, as masterRows, without masterSuffixRows.
        private final DirectLongList masterRowRing;
        // The master rows whose joined rows the LIMIT returns, newest first.
        private final DirectLongList masterRows;
        private final MasterSuffixRows masterSuffixRows;
        private RecordCursor base;
        private long baseRowsToSkip;
        private long baseRowsToTake;
        private long baseSize;
        private SqlExecutionCircuitBreaker circuitBreaker;
        // The base sits at the first row the LIMIT returns, where toTop() left it.
        private boolean isBaseAtFirstRow;
        private long remaining;
        private long ringCapacity;
        private long ringHead;
        private long ringRowCount;
        private long ringSize;
        private long ringTail;
        private long size;
        // The joined rows the last read of older master rows walked one by one, see remainingMasterRowCount().
        private long walkedRowCount;

        public LimitRecordCursor(LimitBounds bounds, @Nullable MasterSuffixRows masterSuffixRows) {
            this.bounds = bounds;
            this.masterSuffixRows = masterSuffixRows;
            this.masterRowRing = masterSuffixRows == null ? null : new DirectLongList(16, MemoryTag.NATIVE_DEFAULT, true);
            this.masterRows = masterSuffixRows == null ? null : new DirectLongList(16, MemoryTag.NATIVE_DEFAULT, true);
        }

        @Override
        public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter sizeCounter) {
            ensureReadyToConsume();
            if (isBaseSizeKnown()) {
                sizeCounter.add(remaining);
            } else if (remaining > 0) {
                counter.set(remaining);
                // No further reads after the skip -- max=0 lets the base
                // skip the landing-frame decode altogether.
                isBaseAtFirstRow = false;
                base.skipRows(counter, 0);
                sizeCounter.add(remaining - counter.get());
                counter.clear();
            }
            remaining = 0;
        }

        @Override
        public void close() {
            Misc.free(masterRowRing);
            Misc.free(masterRows);
            base = Misc.free(base);
        }

        @Override
        public Record getRecord() {
            return base.getRecord();
        }

        @Override
        public Record getRecordB() {
            return base.getRecordB();
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return base.getSymbolTable(columnIndex);
        }

        @Override
        public boolean hasNext() {
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            ensureReadyToConsume();
            if (remaining <= 0) {
                return false;
            }
            isBaseAtFirstRow = false;
            if (base.hasNext()) {
                remaining--;
                return true;
            }
            return false;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return base.newSymbolTable(columnIndex);
        }

        @Override
        public long preComputedStateSize() {
            return RecordCursor.fromBool(isBaseSizeKnown()) + RecordCursor.fromBool(areBoundsResolved()) + base.preComputedStateSize();
        }

        @Override
        public void recordAt(Record record, long atRowId) {
            base.recordAt(record, atRowId);
        }

        @Override
        public void setParentUsedColumns(@Nullable IntHashSet columnIndexes) {
            base.setParentUsedColumns(columnIndexes);
        }

        @Override
        public void setParquetDecodeHint(ParquetDecodeHint hint) {
            base.setParquetDecodeHint(hint);
        }

        @Override
        public void setRecordAtRows(@Nullable RowIdSource source) {
            base.setRecordAtRows(source);
        }

        @Override
        public long size() {
            return size;
        }

        @Override
        public void skipRows(Counter skipCounter, long maxRowsAfterSkip) {
            ensureReadyToConsume();
            if (baseSize == 0) {
                return;
            }
            long rowsToSkip = skipCounter.get();
            long excessCount = Math.max(0, rowsToSkip - remaining);
            rowsToSkip -= excessCount;
            skipCounter.dec(excessCount);
            final long baseMax = Math.min(maxRowsAfterSkip, remaining - rowsToSkip);
            isBaseAtFirstRow = false;
            base.skipRows(skipCounter, baseMax);
            long counterAfterSkip = skipCounter.get();
            if (counterAfterSkip > 0) {
                remaining = 0;
            } else {
                // counterAfterSkip should never be negative, so normally it will be zero here.
                // However, if the base cursor is broken and makes it negative, it's better
                // not to erase the trace of that bug, so we preserve its effect.
                remaining -= (rowsToSkip - counterAfterSkip);
                if (remaining < 0) {
                    remaining = 0;
                }
            }
            skipCounter.add(excessCount);
        }

        @Override
        public void toTop() {
            ensureBoundsResolved();
            // An empty base has no row to rewind to, and stays unread when the LIMIT did not need to read it.
            if (!isBaseAtFirstRow && baseSize != 0) {
                base.toTop();
                counter.set(baseRowsToSkip);
                // Unconditional call: even with baseRowsToSkip == 0, this pushes
                // baseRowsToTake as the post-skip cap so the base can clamp
                // decoding of the first frames.
                base.skipRows(counter, baseRowsToTake);
                counter.clear();
                isBaseAtFirstRow = true;
            }
            remaining = baseRowsToTake;
        }

        private boolean areBoundsResolved() {
            return baseRowsToTake != -1;
        }

        private void calculateBaseSize() {
            isBaseAtFirstRow = false;
            base.toTop();
            base.calculateSize(circuitBreaker, counter);
            baseSize = counter.get();
            counter.clear();
        }

        private boolean canUseReversePageFrameScan(boolean supportsReverseScan) {
            return supportsReverseScan
                    && masterSuffixRows == null
                    && !isBaseSizeKnown()
                    && !areBoundsResolved()
                    && hasReverseScanBounds();
        }

        private boolean hasReverseScanBounds() {
            final long lo = bounds.getValues().getLo();
            final long hi = bounds.getValues().getHi();
            if (lo >= 0 || hi > 0 || lo >= hi || lo == Numbers.LONG_NULL || hi == Numbers.LONG_NULL) {
                return false;
            }
            return hi - lo > 0;
        }

        private void ensureBoundsResolved() {
            if (!areBoundsResolved()) {
                final long lastRowCount = bounds.getValues().getLastRowCount();
                if (masterSuffixRows == null && lastRowCount > -1) {
                    base.expectLastRows(lastRowCount);
                }
                if (masterSuffixRows != null && (base.isKnownEmpty() || !masterSuffixRows.hasRows())) {
                    // Each row of the join belongs to a master row, so the join is left unread, its slave included,
                    // when its master holds no row.
                    baseSize = 0;
                } else {
                    // If baseSize was cheap to get, bounds would already have been sorted out in of().
                    // Now it's time to use the heavy-handed approach to getting baseSize.
                    calculateBaseSize();
                    assert masterSuffixRows == null || baseSize == 0 || baseSize >= lastRowCount || !masterSuffixRows.isFanOutCountReached()
                            : "the join returned fewer rows than the fan-out count of its last master rows";
                    if (masterSuffixRows != null && baseSize < lastRowCount && masterSuffixRows.hasOlderRows(lastRowCount)) {
                        readOlderMasterRows();
                    }
                }
                // If both LIMIT args were non-negative, we would have resolved the bounds without
                // needing to know baseSize. Since we're here, one of the args must be negative.
                resolveBoundsFromNegativeArgs();
            }
        }

        private void ensureReadyToConsume() {
            if (remaining != -1) {
                return;
            }
            ensureBoundsResolved();
            toTop();
        }

        private boolean isBaseSizeKnown() {
            return baseSize >= 0;
        }

        /**
         * The join emitted fewer rows than the LIMIT selects over the last master rows the scan returns, so it goes
         * on over older master rows until it emits the {@code -lo} rows the LIMIT selects or runs out of master rows.
         * Each read of the scan returns master rows the join has not read. The join emits the rows of a master row
         * while its master cursor stands on that row, so the scan's cursor names the master row of each joined row,
         * and the cursor keeps the master rows whose joined rows are among the last {@code -lo}, starting with those
         * of the last master rows. The scan then returns just those master rows, and the join emits their rows,
         * which the bounds trim to the last {@code -lo}.
         */
        private void readOlderMasterRows() {
            final long rowCount = -bounds.getValues().getLo();
            final long ringCapacity = rowCount + 1;
            masterRows.setCapacity(rowCount);
            masterRowRing.setCapacity(2 * ringCapacity);
            this.ringCapacity = ringCapacity;
            walkedRowCount = 0;
            long keptRowCount = 0;
            long missingRowCount = rowCount;
            boolean hasRows = baseSize > 0 || masterSuffixRows.readOlderRows();
            while (hasRows) {
                isBaseAtFirstRow = false;
                base.toTop();
                ringHead = 0;
                ringTail = ringCapacity - 1;
                ringSize = 0;
                ringRowCount = 0;
                long rowId = -1;
                long rowIdCount = 0;
                boolean hasNext;
                do {
                    hasNext = base.hasNext();
                    final long nextRowId = hasNext ? masterSuffixRows.getRowId() : -1;
                    if (nextRowId != rowId) {
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        keepMasterRow(rowId, rowIdCount, missingRowCount);
                        rowId = nextRowId;
                        rowIdCount = 0;
                    }
                    if (hasNext) {
                        walkedRowCount++;
                        rowIdCount++;
                        final long rowsLeft = base.remainingMasterRowCount();
                        if (rowsLeft > 0) {
                            counter.set(rowsLeft);
                            base.skipRows(counter, UNBOUNDED_ROW_COUNT);
                            rowIdCount += rowsLeft - counter.get();
                            counter.clear();
                        }
                    }
                } while (hasNext);
                for (long i = ringSize - 1; i > -1; i--) {
                    masterRows.add(masterRowRing.get(2 * ((ringHead + i) % ringCapacity)));
                }
                keptRowCount += ringRowCount;
                if (ringRowCount >= missingRowCount) {
                    break;
                }
                missingRowCount -= ringRowCount;
                hasRows = masterSuffixRows.readOlderRows();
            }
            Misc.free(masterRowRing);
            masterSuffixRows.readRows(masterRows);
            baseSize = keptRowCount;
        }

        /**
         * Adds the master row and the count of its joined rows to the ring, then drops the oldest master rows while
         * the newer ones alone cover the missing rows.
         */
        private void keepMasterRow(long rowId, long rowIdCount, long missingRowCount) {
            if (rowIdCount == 0) {
                return;
            }
            ringTail = (ringTail + 1) % ringCapacity;
            masterRowRing.set(2 * ringTail, rowId);
            masterRowRing.set(2 * ringTail + 1, rowIdCount);
            ringSize++;
            ringRowCount += rowIdCount;
            while (ringRowCount - masterRowRing.get(2 * ringHead + 1) >= missingRowCount) {
                ringRowCount -= masterRowRing.get(2 * ringHead + 1);
                ringHead = (ringHead + 1) % ringCapacity;
                ringSize--;
            }
        }

        private void resolveBoundsCheap(boolean supportsReverseScan) {
            final long lo = bounds.getValues().getLo();
            final long hi = bounds.getValues().getHi();
            if (lo == hi) {
                // There's either a single zero argument (LIMIT 0) or two equal arguments (LIMIT n, n).
                // In both cases the result is an empty cursor.
                size = baseRowsToSkip = baseRowsToTake = 0;
                return;
            }
            if (lo >= 0 && hi >= 0) {
                if (base.isSizeCheap()) {
                    baseSize = base.size();
                }
                resolveBoundsTail(lo, hi);
                return;
            }
            if (supportsReverseScan && hasReverseScanBounds() && !base.isSizeCheap()) {
                // Avoid O(P) base.size() on Delta tables; getCursor() will switch to reverse scan.
                return;
            }
            baseSize = base.size();
            if (baseSize >= 0) {
                resolveBoundsFromNegativeArgs();
            }
        }

        private void resolveBoundsFromNegativeArgs() {
            assert baseSize >= 0 : "baseSize < 0";
            final long lo = bounds.getValues().getLo();
            final long hi = bounds.getValues().getHi();
            long startInclusive, endExclusive;
            if (lo < 0) {
                startInclusive = baseSize + lo;
                endExclusive = baseSize + hi;
            } else {
                // This method is called only when lo < 0 || hi < 0.
                // In this branch, we know that lo >= 0, therefore hi < 0.
                startInclusive = lo;
                endExclusive = baseSize + hi;
            }
            startInclusive = Math.max(0, startInclusive);
            resolveBoundsTail(startInclusive, endExclusive);
        }

        private void resolveBoundsTail(long startInclusive, long endExclusive) {
            if (baseSize >= 0) {
                endExclusive = Math.min(baseSize, endExclusive);
            }
            if (startInclusive >= endExclusive) {
                size = baseRowsToSkip = baseRowsToTake = 0;
                return;
            }
            baseRowsToSkip = startInclusive;
            baseRowsToTake = endExclusive - startInclusive;
            if (baseSize >= 0) {
                size = baseRowsToTake;
            }
        }

        public void of(RecordCursor base, SqlExecutionContext executionContext) throws SqlException {
            of(base, executionContext, false);
        }

        /**
         * Opens the cursor over {@code base} at the bounds their owner resolved last, see {@link LimitBounds#init}.
         */
        public void ofResolvedBounds(RecordCursor base, SqlExecutionContext executionContext) {
            ofResolvedBounds(base, executionContext, false);
        }

        void of(RecordCursor base, SqlExecutionContext executionContext, boolean supportsReverseScan) throws SqlException {
            this.base = base;
            bounds.init(base, executionContext);
            ofResolvedBounds(base, executionContext, supportsReverseScan);
        }

        void ofResolvedBounds(RecordCursor base, SqlExecutionContext executionContext, boolean supportsReverseScan) {
            this.base = base;
            this.circuitBreaker = executionContext.getCircuitBreaker();

            baseSize = -1;
            size = -1;
            baseRowsToSkip = -1;
            baseRowsToTake = -1;
            remaining = -1;
            isBaseAtFirstRow = false;
            counter.clear();
            final long lo = bounds.getValues().getLo();
            // A negative LIMIT over a master suffix resolves its bounds once the join runs.
            if (masterSuffixRows == null || lo >= 0) {
                resolveBoundsCheap(supportsReverseScan);
            }
            if (lo >= 0 && bounds.getValues().getHi() > lo) {
                base.expectLimitedIteration();
            }
        }
    }

    /**
     * Serves negative limits ({@code LIMIT -N} and {@code LIMIT -N, -M}) over unfiltered
     * page-frame table scans whose base size is unknown (inexact Delta dedup partitions and
     * interval scans). Walks page frames from the end of the scan, collects contiguous
     * {@code (frameIndex, rowLo, rowHi, trailingMaxRows)} slices until the limit is met, and
     * replays them in the base scan's forward (or descending) order.
     */
    private static final class ReverseLimitPageFrameRecordCursor extends AbstractPageFrameRecordCursor {
        private static final int SLICE_LONGS = 4;
        private final LongList slices = new LongList();
        private boolean baseDescending;
        private SqlExecutionCircuitBreaker circuitBreaker;
        private int currentFrameIndex = -1;
        private long currentRow;
        private int currentSlice = -1;
        private long currentSliceEnd;
        private boolean isCountOnly;
        private boolean isFetched;
        private boolean isOpen;
        private long remaining;
        private long tailSkip;
        private long takeLimit;
        private long totalRows = -1;

        public ReverseLimitPageFrameRecordCursor(
                @NotNull CairoConfiguration configuration,
                @NotNull RecordMetadata metadata
        ) {
            super(configuration, metadata);
        }

        @Override
        public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter sizeCounter) {
            if (!isFetched) {
                fetchFrames(true);
            }
            sizeCounter.add(remaining);
            remaining = 0;
            currentSlice = -1;
            currentRow = 0;
            currentSliceEnd = 0;
            currentFrameIndex = -1;
        }

        @Override
        public void close() {
            slices.clear();
            isCountOnly = false;
            isFetched = false;
            isOpen = false;
            totalRows = -1;
            remaining = 0;
            currentSlice = -1;
            currentFrameIndex = -1;
            super.close();
        }

        @Override
        public boolean hasNext() {
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            if (!isFetched) {
                fetchFrames(false);
            }
            if (remaining <= 0) {
                return false;
            }
            if (isCountOnly) {
                // Count-only fetch left frameAddressCache and slices empty; materialize slices
                // now that the caller rewound and is reading rows.
                final long skipFromTop = totalRows - remaining;
                frameCursor.toTop();
                fetchFrames(false);
                if (skipFromTop > 0) {
                    remaining -= skipFromTop;
                    advancePosition(skipFromTop);
                }
            }
            while (currentRow == currentSliceEnd) {
                currentSlice--;
                assert currentSlice >= 0;
                loadSlice(currentSlice);
            }
            final int offset = currentSlice * SLICE_LONGS;
            final int frameIndex = (int) slices.getQuick(offset);
            if (currentFrameIndex != frameIndex
                    || recordA.getFrameIndex() != frameIndex
                    || (recordA.getBoundPool() == frameMemoryPool && recordA.getBoundGeneration() != frameMemoryPool.getBindGeneration())) {
                navigateToSlice(
                        frameIndex,
                        slices.getQuick(offset + 1),
                        slices.getQuick(offset + 2),
                        (int) slices.getQuick(offset + 3)
                );
                currentFrameIndex = frameIndex;
            }
            recordA.setRowIndex(currentRow);
            currentRow += baseDescending ? -1 : 1;
            remaining--;
            return true;
        }

        @Override
        public boolean isUsingIndex() {
            return false;
        }

        @Override
        public void of(PageFrameCursor frameCursor, SqlExecutionContext sqlExecutionContext) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long preComputedStateSize() {
            return RecordCursor.fromBool(isFetched);
        }

        @Override
        public void recordAt(Record record, long rowId) {
            final int frameIndex = Rows.toPartitionIndex(rowId);
            final int trailingMaxRows = findSliceTrailingMaxRows(frameIndex);
            if (trailingMaxRows > 0) {
                final PageFrameMemoryRecord frameMemoryRecord = (PageFrameMemoryRecord) record;
                frameMemoryPool.navigateToTrailingRows(frameIndex, trailingMaxRows, frameMemoryRecord);
                frameMemoryRecord.setRowIndex(Rows.toLocalRowID(rowId));
                return;
            }
            super.recordAt(record, rowId);
        }

        @Override
        public long size() {
            return isFetched ? totalRows : -1;
        }

        @Override
        public void skipRows(Counter skipCounter, long maxRowsAfterSkip) {
            if (!isFetched) {
                fetchFrames(maxRowsAfterSkip <= 0);
            }
            final long toSkip = skipCounter.get();
            if (toSkip <= 0 || remaining <= 0) {
                return;
            }
            final long actualSkip = Math.min(toSkip, remaining);
            skipCounter.dec(actualSkip);
            remaining -= actualSkip;
            if (!isCountOnly) {
                advancePosition(actualSkip);
            }
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.type("Reverse limit page frame scan");
        }

        @Override
        public void toTop() {
            if (!isFetched) {
                return;
            }
            resetPosition();
        }

        private void advancePosition(long count) {
            long left = count;
            while (left > 0) {
                final long inSlice = baseDescending
                        ? currentRow - currentSliceEnd
                        : currentSliceEnd - currentRow;
                if (left < inSlice) {
                    currentRow += baseDescending ? -left : left;
                    left = 0;
                } else {
                    left -= inSlice;
                    currentSlice--;
                    if (currentSlice >= 0) {
                        loadSlice(currentSlice);
                    } else {
                        assert left == 0 && remaining == 0;
                        currentRow = currentSliceEnd;
                        currentFrameIndex = -1;
                    }
                }
            }
        }

        private void fetchFrames(boolean countOnly) {
            slices.clear();
            frameCount = 0;
            isCountOnly = countOnly;
            long skipLeft = tailSkip;
            long takeLeft = takeLimit;
            long total = 0;
            PageFrame frame;
            while (takeLeft > 0 && (frame = frameCursor.next(countOnly ? Long.MAX_VALUE : skipLeft)) != null) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
                final long frameSize = frame.getPartitionHi() - frame.getPartitionLo();
                if (frame.isSkipSkeleton()) {
                    assert countOnly || frameSize <= skipLeft;
                    if (frameSize <= skipLeft) {
                        skipLeft -= frameSize;
                        continue;
                    }
                    final long takeFromFrame = Math.min(frameSize - skipLeft, takeLeft);
                    total += takeFromFrame;
                    skipLeft = 0;
                    takeLeft -= takeFromFrame;
                    continue;
                }
                final long frameRowCount;
                int sliceTrailingMaxRows = 0;
                if (frame.isExactRowCount()) {
                    if (skipLeft >= frameSize) {
                        skipLeft -= frameSize;
                        continue;
                    }
                    frameRowCount = frameSize;
                    if (!countOnly) {
                        frameAddressCache.add(frameCount, frame);
                    }
                } else {
                    final long resolved = frame.getResolvedRowCount();
                    if (resolved > -1) {
                        if (skipLeft >= resolved) {
                            skipLeft -= resolved;
                            continue;
                        }
                        if (countOnly) {
                            frameRowCount = resolved;
                        } else {
                            frameAddressCache.add(frameCount, frame);
                            final boolean bounded = takeLeft < resolved - skipLeft && skipLeft + takeLeft <= Integer.MAX_VALUE;
                            if (bounded) {
                                final int needed = (int) (skipLeft + takeLeft);
                                if (baseDescending) {
                                    frameRowCount = frameMemoryPool.navigateToLeadingRows(frameCount, needed).getRowCount();
                                } else {
                                    frameRowCount = frameMemoryPool.navigateToTrailingRows(frameCount, needed).getRowCount();
                                    if (frameMemoryPool.isTrailingPartial(frameCount)) {
                                        sliceTrailingMaxRows = needed;
                                    }
                                }
                            } else {
                                frameRowCount = resolved;
                            }
                        }
                    } else if (skipLeft >= frameSize) {
                        frameRowCount = frameMemoryPool.countRows(frame);
                        skipLeft -= frameRowCount;
                        continue;
                    } else if (countOnly) {
                        final boolean bounded = takeLeft < frameSize - skipLeft && skipLeft + takeLeft <= Integer.MAX_VALUE;
                        if (bounded) {
                            final int needed = (int) (skipLeft + takeLeft);
                            frameRowCount = baseDescending
                                    ? frameMemoryPool.countRows(frame, needed)
                                    : frameMemoryPool.countRowsTrailing(frame, needed);
                        } else {
                            frameRowCount = frameMemoryPool.countRows(frame);
                        }
                    } else {
                        frameAddressCache.add(frameCount, frame);
                        final boolean bounded = takeLeft < frameSize - skipLeft && skipLeft + takeLeft <= Integer.MAX_VALUE;
                        if (bounded) {
                            final int needed = (int) (skipLeft + takeLeft);
                            if (baseDescending) {
                                frameRowCount = frameMemoryPool.navigateToLeadingRows(frameCount, needed).getRowCount();
                            } else {
                                frameRowCount = frameMemoryPool.navigateToTrailingRows(frameCount, needed).getRowCount();
                                if (frameMemoryPool.isTrailingPartial(frameCount)) {
                                    sliceTrailingMaxRows = needed;
                                }
                            }
                        } else {
                            frameRowCount = frameMemoryPool.navigateTo(frameCount).getRowCount();
                        }
                    }
                }
                if (countOnly) {
                    if (skipLeft >= frameRowCount) {
                        skipLeft -= frameRowCount;
                        continue;
                    }
                    final long takeFromFrame = Math.min(frameRowCount - skipLeft, takeLeft);
                    total += takeFromFrame;
                    skipLeft = 0;
                    takeLeft -= takeFromFrame;
                    continue;
                }
                final int frameIndex = frameCount++;
                if (skipLeft >= frameRowCount) {
                    skipLeft -= frameRowCount;
                    continue;
                }
                final long available = frameRowCount - skipLeft;
                final long takeFromFrame = Math.min(available, takeLeft);
                final long rowLo;
                final long rowHi;
                if (baseDescending) {
                    rowLo = skipLeft;
                    rowHi = skipLeft + takeFromFrame;
                } else {
                    rowHi = frameRowCount - skipLeft;
                    rowLo = rowHi - takeFromFrame;
                }
                slices.add(frameIndex);
                slices.add(rowLo);
                slices.add(rowHi);
                slices.add(sliceTrailingMaxRows);
                total += takeFromFrame;
                skipLeft = 0;
                takeLeft -= takeFromFrame;
            }
            totalRows = total;
            isFetched = true;
            resetPosition();
        }

        private int findSliceTrailingMaxRows(int frameIndex) {
            if (currentSlice >= 0) {
                final int offset = currentSlice * SLICE_LONGS;
                if ((int) slices.getQuick(offset) == frameIndex) {
                    return (int) slices.getQuick(offset + 3);
                }
            }
            int lo = 0;
            int hi = slices.size() / SLICE_LONGS - 1;
            while (lo <= hi) {
                final int mid = (lo + hi) >>> 1;
                final int midFrame = (int) slices.getQuick(mid * SLICE_LONGS);
                if (midFrame < frameIndex) {
                    lo = mid + 1;
                } else if (midFrame > frameIndex) {
                    hi = mid - 1;
                } else {
                    return (int) slices.getQuick(mid * SLICE_LONGS + 3);
                }
            }
            return 0;
        }

        private boolean isOpen() {
            return isOpen;
        }

        private void loadSlice(int sliceIdx) {
            currentSlice = sliceIdx;
            final int offset = sliceIdx * SLICE_LONGS;
            final long rowLo = slices.getQuick(offset + 1);
            final long rowHi = slices.getQuick(offset + 2);
            if (baseDescending) {
                currentRow = rowHi - 1;
                currentSliceEnd = rowLo - 1;
            } else {
                currentRow = rowLo;
                currentSliceEnd = rowHi;
            }
            currentFrameIndex = -1;
        }

        private void navigateToSlice(int frameIndex, long rowLo, long rowHi, int trailingMaxRows) {
            final PageFrameMemory frameMemory;
            if (frameAddressCache.isFrameRowCountExact(frameIndex)) {
                final int inFrameLo = (int) Math.min(rowLo, Integer.MAX_VALUE);
                final int inFrameHi = (int) Math.min(rowHi, Integer.MAX_VALUE);
                frameMemory = frameMemoryPool.navigateTo(frameIndex, inFrameLo, inFrameHi);
            } else if (trailingMaxRows > 0) {
                frameMemory = frameMemoryPool.navigateToTrailingRows(frameIndex, trailingMaxRows);
            } else if (baseDescending && rowHi < frameAddressCache.getFrameSize(frameIndex) && rowHi <= Integer.MAX_VALUE) {
                frameMemory = frameMemoryPool.navigateToLeadingRows(frameIndex, (int) rowHi);
            } else {
                frameMemory = frameMemoryPool.navigateTo(frameIndex);
            }
            recordA.init(frameMemory);
        }

        private void resetPosition() {
            remaining = totalRows;
            currentFrameIndex = -1;
            if (isCountOnly || slices.size() == 0) {
                currentSlice = -1;
                currentRow = 0;
                currentSliceEnd = 0;
            } else {
                loadSlice(slices.size() / SLICE_LONGS - 1);
            }
        }

        void of(
                PageFrameCursor frameCursor,
                SqlExecutionContext executionContext,
                long tailSkip,
                long takeLimit,
                boolean baseDescending
        ) {
            if (this.frameCursor != frameCursor) {
                close();
                this.frameCursor = frameCursor;
            }
            recordA.of(frameCursor);
            recordB.of(frameCursor);
            this.circuitBreaker = executionContext.getCircuitBreaker();
            frameMemoryPool.setCircuitBreaker(circuitBreaker);
            this.circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
            this.tailSkip = tailSkip;
            this.takeLimit = takeLimit;
            this.baseDescending = baseDescending;
            this.slices.clear();
            this.isCountOnly = false;
            this.isFetched = false;
            this.totalRows = -1;
            this.remaining = 0;
            this.currentSlice = -1;
            this.currentRow = 0;
            this.currentSliceEnd = 0;
            this.currentFrameIndex = -1;
            this.isOpen = true;
            super.init(executionContext.getMemoryTracker());
        }
    }
}
