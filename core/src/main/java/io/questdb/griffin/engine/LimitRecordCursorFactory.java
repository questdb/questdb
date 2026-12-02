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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.TailWindowCursor;
import io.questdb.cairo.sql.TailWindowSource;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.IntHashSet;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import org.jetbrains.annotations.Nullable;

public class LimitRecordCursorFactory extends AbstractRecordCursorFactory {
    private final RecordCursorFactory base;
    private final LimitRecordCursor cursor;
    private final @Nullable TailWindowDriver tailWindowDriver;

    public LimitRecordCursorFactory(
            RecordCursorFactory base,
            Function loFunction,
            @Nullable Function hiFunction,
            int argPos
    ) {
        this(base, loFunction, hiFunction, argPos, null, 0);
    }

    public LimitRecordCursorFactory(
            RecordCursorFactory base,
            Function loFunction,
            @Nullable Function hiFunction,
            int argPos,
            @Nullable TailWindowSource tailWindowSource,
            int maxNegativeLimit
    ) {
        super(base.getMetadata());
        this.base = base;
        this.cursor = new LimitRecordCursor(loFunction, hiFunction, argPos);
        this.tailWindowDriver = tailWindowSource != null && maxNegativeLimit > 0
                ? new TailWindowDriver(tailWindowSource, maxNegativeLimit)
                : null;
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
        if (tailWindowDriver == null) {
            final RecordCursor baseCursor = base.getCursor(executionContext);
            try {
                cursor.of(baseCursor, executionContext);
                return cursor;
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
        if (useTailWindow) {
            tailWindowDriver.prepareBuffers(need);
        }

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
            cursor.ofResolved(baseCursor, executionContext, anchorCursor != null ? tailWindowDriver : null);
            return cursor;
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
        boolean isCursorOpen = cursor.base != null;
        if (leftFunc != null) {
            sink.meta(rightFunc != null ? "left" : "value");
            sink.val(leftFunc);
            if (leftFunc.isRuntimeConstant() && isCursorOpen) {
                sink.val('[').val(leftFunc.getLong(null)).val(']');
            }
        }
        if (rightFunc != null) {
            sink.meta("right").val(rightFunc);
            if (rightFunc.isRuntimeConstant() && isCursorOpen) {
                sink.val('[').val(rightFunc.getLong(null)).val(']');
            }
        }

        if (isCursorOpen && leftFunc != null && leftFunc.getLong(null) != Numbers.LONG_NULL) {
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

    @Override
    protected void _close() {
        // The factory adopts the LIMIT functions, see SqlCodeGenerator.generateLimit(), and a LIMIT
        // expression can own native memory, as an ARRAY constant does.
        Throwable failure = Misc.freeBestEffort(null, base);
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
        private long lo;
        private long remaining;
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
            } else {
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

        private void resolveBoundsCheap() {
            if (lo == hi) {
                // There's either a single zero argument (LIMIT 0) or two equal arguments (LIMIT n, n).
                // In both cases the result is an empty cursor.
                size = baseRowsToSkip = baseRowsToTake = 0;
                return;
            }
            baseSize = base.size();
            if (lo >= 0 && hi >= 0) {
                resolveBoundsTail(lo, hi);
            } else if (baseSize >= 0) {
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
            leftFunction.init(symbolTableSource, executionContext);
            if (rightFunction != null) {
                rightFunction.init(symbolTableSource, executionContext);
            }
            long leftArg = leftFunction.getLong(null);
            if (rightFunction == null) {
                if (leftArg >= 0) {
                    lo = 0;
                    hi = leftArg;
                } else {
                    lo = leftArg;
                    hi = 0;
                }
            } else {
                hi = rightFunction.getLong(null);
                lo = resolveLo(leftArg, hi, argPos);
                if (lo > hi && Numbers.sameSign(lo, hi)) {
                    final long l = hi;
                    hi = lo;
                    lo = l;
                }
            }
        }

        boolean isTailWindowActive() {
            return activeTailWindowDriver != null;
        }

        void of(RecordCursor base, SqlExecutionContext executionContext) throws SqlException {
            this.base = base;
            initLimitFunctions(base, executionContext);
            ofResolved(base, executionContext, null);
        }

        void ofResolved(
                RecordCursor base,
                SqlExecutionContext executionContext,
                @Nullable TailWindowDriver activeTailWindowDriver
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
                resolveBoundsCheap();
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
}
