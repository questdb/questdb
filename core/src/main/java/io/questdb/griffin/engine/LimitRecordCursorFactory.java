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
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.TailWindowCursor;
import io.questdb.cairo.sql.TailWindowSource;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.AbstractPageFrameRecordCursor;
import io.questdb.griffin.engine.table.AsyncHashJoinRecordCursorFactory;
import io.questdb.std.IntHashSet;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rows;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

public class LimitRecordCursorFactory extends AbstractRecordCursorFactory {
    private final RecordCursorFactory base;
    private final LimitRecordCursor cursor;
    private final @Nullable ObjList<AsyncHashJoinRecordCursorFactory> limitBoundJoins;
    private final @Nullable TailWindowDriver tailWindowDriver;
    private ReverseLimitPageFrameRecordCursor reverseCursor;

    public LimitRecordCursorFactory(
            RecordCursorFactory base,
            Function loFunction,
            @Nullable Function hiFunction,
            int argPos
    ) {
        this(base, loFunction, hiFunction, argPos, null, null, 0);
    }

    public LimitRecordCursorFactory(
            RecordCursorFactory base,
            Function loFunction,
            @Nullable Function hiFunction,
            int argPos,
            @Nullable ObjList<AsyncHashJoinRecordCursorFactory> limitBoundJoins,
            @Nullable TailWindowSource tailWindowSource,
            int maxNegativeLimit
    ) {
        super(base.getMetadata());
        // SqlCodeGenerator.generateLimit() looks for both in the base. collectRowBoundedJoins() reaches a
        // parallel hash join through projections, runtime-constant filters, ASOF and LT masters and UNION ALL
        // branches, and findTailWindowSource() follows such a path no further than its first UNION ALL or
        // parallel hash join. So getCursor() hands the LIMIT to the joins only on its branch that reads no tail.
        assert tailWindowSource == null || limitBoundJoins == null;
        this.base = base;
        this.cursor = new LimitRecordCursor(loFunction, hiFunction, argPos);
        this.limitBoundJoins = limitBoundJoins;
        this.tailWindowDriver = tailWindowSource != null && maxNegativeLimit > 0
                ? new TailWindowDriver(tailWindowSource, maxNegativeLimit)
                : null;
    }

    /**
     * True for a LIMIT whose rows {@link TailWindowDriver} finds by reading the tail of the base alone.
     *
     * @param hi               the upper bound, 0 for a LIMIT without one
     * @param maxNegativeLimit the most rows that the driver collects
     */
    public static boolean isTailWindowLimit(long lo, long hi, long maxNegativeLimit) {
        return lo < 0
                && lo != Numbers.LONG_NULL
                && hi <= 0
                && lo < hi
                && -lo <= maxNegativeLimit;
    }

    public static long resolveLo(long lo, long hi, int position) throws SqlException {
        if (lo == Numbers.LONG_NULL && hi != Numbers.LONG_NULL) {
            return 0;
        }
        if (lo < 0 && hi > 0) {
            throw SqlException.$(position, "LIMIT <negative>, <positive> is not allowed");
        }
        return lo;
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return base;
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        final boolean supportsReverseScan = base.supportsReversePageFrameScan() && executionContext.getCairoEngine() != null;
        final boolean hasLimitBoundJoins = limitBoundJoins != null;
        if (tailWindowDriver == null) {
            if (hasLimitBoundJoins) {
                // Evaluate the LIMIT expressions once before opening base so every reachable
                // parallel hash join receives the bound without re-parsing or re-evaluating the AST.
                cursor.initLimitFunctions(null, executionContext);
                final long boundRows = cursor.getBoundRows();
                for (int i = 0, n = limitBoundJoins.size(); i < n; i++) {
                    limitBoundJoins.getQuick(i).setLimitRows(boundRows);
                }
            }
            final RecordCursor baseCursor = base.getCursor(executionContext);
            try {
                if (hasLimitBoundJoins) {
                    cursor.ofResolved(baseCursor, executionContext, null, supportsReverseScan);
                } else {
                    cursor.of(baseCursor, executionContext, supportsReverseScan);
                }
                return maybeUseReverseScan(executionContext, supportsReverseScan);
            } catch (Throwable th) {
                cursor.close();
                throw th;
            }
        }

        // LIMIT expressions are parsed against EmptyRecordMetadata, so evaluate them before
        // opening base to decide whether to arm the underlying TailWindowSource.
        cursor.initLimitFunctions(null, executionContext);
        final boolean useTailWindow = tailWindowDriver.shouldUseTailWindow(cursor.lo, cursor.hi);
        final long need = useTailWindow ? -cursor.lo : 0;

        RecordCursor baseCursor = null;
        boolean adopted = false;
        try {
            TailWindowCursor anchorCursor = null;
            if (useTailWindow) {
                tailWindowDriver.armSource(need);
                try {
                    baseCursor = base.getCursor(executionContext);
                } finally {
                    tailWindowDriver.disarmSource();
                }
                anchorCursor = tailWindowDriver.consumeOpenedAnchor();
                if (anchorCursor == null) {
                    // A false gate above the anchor returned an empty cursor without opening it,
                    // or HashJoinLight swapped sides and cancelled tail-windowing.
                    tailWindowDriver.reset();
                }
            } else {
                baseCursor = base.getCursor(executionContext);
            }
            adopted = true;
            cursor.ofResolved(baseCursor, executionContext, anchorCursor != null ? tailWindowDriver : null, supportsReverseScan);
            return maybeUseReverseScan(executionContext, supportsReverseScan);
        } catch (Throwable th) {
            if (adopted) {
                Misc.free(cursor, th);
            } else {
                Misc.free(baseCursor, th);
                tailWindowDriver.reset();
            }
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
        final Function leftFunc = cursor.leftFunction;
        if (leftFunc != null && leftFunc.isNonDeterministic()) {
            return true;
        }
        final Function rightFunc = cursor.rightFunction;
        if (rightFunc != null && rightFunc.isNonDeterministic()) {
            return true;
        }
        return base.isNonDeterministic();
    }

    @Override
    public boolean isStableAcrossRewinds() {
        return RecordCursorFactory.isFunctionStableWithinExecution(cursor.leftFunction)
                && RecordCursorFactory.isFunctionStableWithinExecution(cursor.rightFunction)
                && base.isStableAcrossRewinds();
    }

    @Override
    public boolean isStableWithinExecution() {
        final Function leftFunc = cursor.leftFunction;
        if (leftFunc != null && !leftFunc.isStableWithinExecution()) {
            return false;
        }
        final Function rightFunc = cursor.rightFunction;
        if (rightFunc != null && !rightFunc.isStableWithinExecution()) {
            return false;
        }
        return base.isStableWithinExecution();
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return base.recordCursorSupportsRandomAccess();
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Limit");
        Function leftFunc = cursor.leftFunction;
        Function rightFunc = cursor.rightFunction;
        boolean isCursorOpen = cursor.base != null || (reverseCursor != null && reverseCursor.isOpen());
        if (leftFunc != null) {
            sink.meta(rightFunc != null ? "left" : "value");
            sink.val(leftFunc);
            if (leftFunc.isRuntimeConstant() && isCursorOpen) {
                sink.val('[').val(cursor.leftArg).val(']');
            }
        }
        if (rightFunc != null) {
            sink.meta("right").val(rightFunc);
            if (rightFunc.isRuntimeConstant() && isCursorOpen) {
                sink.val('[').val(cursor.rightArg).val(']');
            }
        }

        if (isCursorOpen && leftFunc != null && cursor.leftArg != Numbers.LONG_NULL) {
            if (cursor.isBaseSizeKnown()) {
                sink.meta("skip-rows").val(cursor.baseRowsToSkip);
                sink.meta("take-rows").val(cursor.baseRowsToTake);
            } else if (cursor.areBoundsResolved()) {
                sink.meta("skip-rows-max").val(cursor.baseRowsToSkip);
                sink.meta("take-rows-max").val(cursor.baseRowsToTake);
            } else {
                long lo = cursor.lo;
                long hi = cursor.hi;
                if (lo < 0) {
                    sink.meta("skip-rows").val("baseRows").val(lo);
                    // if lo < 0, hi should always be <= 0, but guard it just in case.
                    // We don't want any exceptions in toPlan(), so just silently skip unexpected value.
                    if (hi <= 0) {
                        sink.meta("take-rows-max").val(hi - lo);
                    }
                } else {
                    // lo >= 0
                    // If both lo and hi were >= 0, bounds would already have been resolved in cursor.of().
                    // But cursor bounds aren't resolved, therefore hi < 0.
                    sink.meta("skip-rows-max").val(lo);
                    sink.meta("take-rows").val("baseRows").val(hi - lo);
                }
            }
        }
        if (isCursorOpen && cursor.isTailWindowActive()) {
            sink.attr("tail-window").val(true);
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

    private RecordCursor maybeUseReverseScan(SqlExecutionContext executionContext, boolean supportsReverseScan) throws SqlException {
        if (cursor.canUseReversePageFrameScan(supportsReverseScan)) {
            final long tailSkip = -cursor.hi;
            final long take = cursor.hi - cursor.lo;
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
            cursor.ofResolved(reopenedBase, executionContext, null, false);
        }
        return cursor;
    }

    @Override
    protected void _close() {
        // The factory adopts the LIMIT functions, see SqlCodeGenerator.generateLimit(), and a LIMIT
        // expression can own native memory, as an ARRAY constant does.
        final ReverseLimitPageFrameRecordCursor reverse = this.reverseCursor;
        this.reverseCursor = null;
        Throwable failure = Misc.freeBestEffort(null, reverse);
        failure = Misc.freeBestEffort(failure, base);
        failure = Misc.freeBestEffort(failure, tailWindowDriver);
        failure = Misc.freeBestEffort(failure, cursor.leftFunction);
        failure = Misc.freeBestEffort(failure, cursor.rightFunction);
        CairoException.rethrowCleanupFailure(failure);
    }

    private static class LimitRecordCursor implements RecordCursor {
        private final int argPos;
        private final RecordCursor.Counter counter = new Counter();
        private final Function leftFunction;
        private final Function rightFunction;
        private @Nullable TailWindowDriver activeTailWindowDriver;
        private RecordCursor base;
        private long baseRowsToSkip;
        private long baseRowsToTake;
        private long baseSize;
        private SqlExecutionCircuitBreaker circuitBreaker;
        private long hi;
        // leftArg and rightArg hold the values of the limit functions in the current execution
        private long leftArg;
        private long lo;
        private long remaining;
        private long rightArg;
        private long size;

        public LimitRecordCursor(Function leftFunction, Function rightFunction, int argPos) {
            this.leftFunction = leftFunction;
            this.rightFunction = rightFunction;
            this.argPos = argPos;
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
                base.skipRows(counter, 0);
                sizeCounter.add(remaining - counter.get());
                counter.clear();
            }
            remaining = 0;
        }

        @Override
        public void close() {
            final RecordCursor baseToClose = this.base;
            this.base = null;
            final TailWindowDriver driver = this.activeTailWindowDriver;
            this.activeTailWindowDriver = null;
            try {
                Misc.free(baseToClose);
            } finally {
                if (driver != null) {
                    driver.reset();
                }
            }
        }

        @Override
        public void collectFrameMemoryPools(ObjList<PageFrameMemoryPool> out) {
            if (base != null) {
                base.collectFrameMemoryPools(out);
            }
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
        public long resolveBaseRowId(long rowId) {
            return base != null ? base.resolveBaseRowId(rowId) : rowId;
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
            long rowsToSkip = skipCounter.get();
            long excessCount = Math.max(0, rowsToSkip - remaining);
            rowsToSkip -= excessCount;
            skipCounter.dec(excessCount);
            final long baseMax = Math.min(maxRowsAfterSkip, remaining - rowsToSkip);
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
            base.toTop();
            counter.set(baseRowsToSkip);
            // Unconditional call: even with baseRowsToSkip == 0, this pushes
            // baseRowsToTake as the post-skip cap so the base can clamp
            // decoding of the first frames.
            base.skipRows(counter, baseRowsToTake);
            remaining = baseRowsToTake;
            counter.clear();
        }

        private boolean areBoundsResolved() {
            return baseRowsToTake != -1;
        }

        private boolean canUseReversePageFrameScan(boolean supportsReverseScan) {
            return supportsReverseScan
                    && activeTailWindowDriver == null
                    && !isBaseSizeKnown()
                    && !areBoundsResolved()
                    && hasReverseScanBounds();
        }

        private boolean hasReverseScanBounds() {
            if (lo >= 0 || hi > 0 || lo >= hi || lo == Numbers.LONG_NULL || hi == Numbers.LONG_NULL) {
                return false;
            }
            return hi - lo > 0;
        }

        private void ensureBoundsResolved() {
            if (!areBoundsResolved()) {
                if (activeTailWindowDriver != null) {
                    baseSize = activeTailWindowDriver.discoverTail(base, circuitBreaker);
                } else {
                    // If baseSize was cheap to get, bounds would already have been sorted out in of().
                    // Now it's time to use the heavy-handed approach to getting baseSize.
                    base.toTop();
                    base.calculateSize(circuitBreaker, counter);
                    baseSize = counter.get();
                    counter.clear();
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

        private void resolveBoundsCheap(boolean supportsReverseScan) {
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
            long startInclusive, endExclusive;
            if (lo < 0) {
                startInclusive = baseSize + lo;
                if (hi <= 0) {
                    endExclusive = baseSize + hi;
                } else {
                    // "LIMIT <negative>, <positive> is validated against in of() because it's confusing.
                    // We handle it here anyway, in case this decision changes.
                    endExclusive = hi;
                }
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

        void initLimitFunctions(@Nullable SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            // initLimitFunctions() reads the limit functions once per execution and keeps their values, so it
            // releases their cursor state as soon as it has the values.
            try {
                leftFunction.init(symbolTableSource, executionContext);
                if (rightFunction != null) {
                    rightFunction.init(symbolTableSource, executionContext);
                }
                leftArg = leftFunction.getLong(null);
                rightArg = rightFunction != null ? rightFunction.getLong(null) : 0;
            } finally {
                leftFunction.cursorClosed();
                if (rightFunction != null) {
                    rightFunction.cursorClosed();
                }
            }
            if (rightFunction == null) {
                if (leftArg >= 0) {
                    lo = 0;
                    hi = leftArg;
                } else {
                    lo = leftArg;
                    hi = 0;
                }
            } else {
                hi = rightArg;
                lo = resolveLo(leftArg, hi, argPos);
                if (lo > hi && Numbers.sameSign(lo, hi)) {
                    final long l = hi;
                    hi = lo;
                    lo = l;
                }
            }
        }

        long getBoundRows() {
            final long limitRows = rightFunction != null
                    ? (leftArg < 0 || rightArg < 0 ? -1 : Math.max(leftArg, rightArg))
                    : leftArg;
            return limitRows > 0 ? limitRows : Long.MAX_VALUE;
        }

        boolean isTailWindowActive() {
            return activeTailWindowDriver != null;
        }

        void of(RecordCursor base, SqlExecutionContext executionContext, boolean supportsReverseScan) throws SqlException {
            this.base = base;
            initLimitFunctions(base, executionContext);
            ofResolved(base, executionContext, null, supportsReverseScan);
        }

        void ofResolved(
                RecordCursor base,
                SqlExecutionContext executionContext,
                @Nullable TailWindowDriver activeTailWindowDriver,
                boolean supportsReverseScan
        ) {
            this.base = base;
            this.circuitBreaker = executionContext.getCircuitBreaker();
            this.activeTailWindowDriver = activeTailWindowDriver;
            baseSize = -1;
            size = -1;
            baseRowsToSkip = -1;
            baseRowsToTake = -1;
            remaining = -1;
            counter.clear();
            if (activeTailWindowDriver == null) {
                resolveBoundsCheap(supportsReverseScan);
                // A LIMIT that reads the first rows of the base lets the parallel cursors below, such as
                // the async filter that a join reads its master through, size the page frame tasks that
                // they dispatch ahead of the reader to the rows it reads: toTop() announces them with
                // skipRows(). A negative bound reads the base to its end, and LIMIT 0 reads nothing.
                if (lo >= 0 && hi > lo) {
                    base.expectLimitedIteration();
                }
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
