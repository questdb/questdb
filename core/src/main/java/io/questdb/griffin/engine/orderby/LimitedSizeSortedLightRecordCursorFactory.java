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

package io.questdb.griffin.engine.orderby;

import io.questdb.PropertyKey;
import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.sql.DelegatingRecordCursor;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.LimitRecordCursorFactory;
import io.questdb.griffin.engine.RecordComparator;
import io.questdb.std.DirectIntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Same as SortedLightRecordCursorFactory but using LimitedSizeLongTreeChain instead.
 */
public class LimitedSizeSortedLightRecordCursorFactory extends AbstractRecordCursorFactory {
    private final RecordComparator comparator;
    private final CairoConfiguration configuration;
    private final Function hiFunction;
    private final int limitPosition;
    private final Function loFunction;
    private final ObjList<DirectIntList> rankMaps;
    private final ListColumnFilter sortColumnFilter;
    private final int timestampIndex;
    private RecordCursorFactory base;
    // factory does not own the chain, just keeps the reference to enable updating of the limits
    private LimitedSizeLongTreeChain chain;
    // initialization delayed to getCursor() because lo/hi need to be evaluated
    private DelegatingRecordCursor cursor; // LimitedSizeSortedLightRecordCursor or LimitedSizePartiallySortedLightRecordCursor
    private boolean isFirstN;
    private long limit;
    private long skipFirst;
    private long skipLast;

    public LimitedSizeSortedLightRecordCursorFactory(
            CairoConfiguration configuration,
            RecordMetadata metadata,
            RecordCursorFactory base,
            RecordComparator comparator,
            Function loFunc,
            @Nullable Function hiFunc,
            int limitPosition,
            ListColumnFilter sortColumnFilter,
            int timestampIndex // index of timestamp that base record cursor is already sorted on
    ) {
        super(metadata);
        this.base = base;
        this.loFunction = loFunc;
        this.hiFunction = hiFunc;
        this.limitPosition = limitPosition;
        this.configuration = configuration;
        this.comparator = comparator;
        this.sortColumnFilter = sortColumnFilter;
        this.timestampIndex = timestampIndex;
        this.rankMaps = SortKeyEncoder.createRankMaps(metadata, sortColumnFilter);
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return base;
    }

    // Stable iff the limit expressions (which may be arbitrary functions) and the base are stable;
    // sorting itself introduces no value sources.
    @Override
    public boolean isNonDeterministic() {
        if (loFunction != null && loFunction.isNonDeterministic()) {
            return true;
        }
        if (hiFunction != null && hiFunction.isNonDeterministic()) {
            return true;
        }
        return base.isNonDeterministic();
    }

    @Override
    public boolean isStableAcrossRewinds() {
        return RecordCursorFactory.isFunctionStableWithinExecution(loFunction)
                && RecordCursorFactory.isFunctionStableWithinExecution(hiFunction)
                && base.isStableAcrossRewinds();
    }

    @Override
    public boolean isStableWithinExecution() {
        if (loFunction != null && !loFunction.isStableWithinExecution()) {
            return false;
        }
        if (hiFunction != null && !hiFunction.isStableWithinExecution()) {
            return false;
        }
        return base.isStableWithinExecution();
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        final RecordCursor baseCursor = base.getCursor(executionContext);
        try {
            initialize(executionContext, baseCursor);
        } catch (Throwable th) {
            Misc.free(baseCursor);
            throw th;
        }

        try {
            cursor.of(baseCursor, executionContext);
            return cursor;
        } catch (Throwable th) {
            Misc.free(cursor);
            throw th;
        }
    }

    @Override
    public int getScanDirection() {
        return SortedRecordCursorFactory.getScanDirection(sortColumnFilter);
    }

    @Override
    public boolean hasTableScanTimestamp() {
        return SortedRecordCursorFactory.hasTableScanTimestamp(getMetadata(), sortColumnFilter, base);
    }

    @Override
    public boolean implementsLimit() {
        return true;
    }

    /*
     * 1. "limit L" means we only need to keep :
     * L >=0 - first L records
     * L < 0 - last L records
     * 2. "limit L, H" means we need to keep :
     * L < 0          - last  L records (but skip last H records, if H >=0 then don't skip anything)
     * L >= 0, H >= 0 - first H records (but skip first L later, if H <= L then return empty set)
     * L >= 0, H < 0  - the result spans from record L-th from the beginning up to H-th from the end, so the
     * chain stays unbounded (limit -1) and the cursor skips L rows from the start and H from the end.
     * <p>
     * Similar to LimitRecordCursorFactory.LimitRecordCursor, but doesn't check the underlying count.
     */
    public void initializeLimitedSizeCursor(SqlExecutionContext executionContext, RecordCursor baseCursor) throws SqlException {
        computeLimits(baseCursor, executionContext);
        // Lazy variant: the chain skeleton is constructed but the key/value heaps
        // are not allocated until the first cursor's of() binds a MemoryTracker
        // and calls reopen(). This keeps malloc/free symmetric on the per-query
        // counter from the very first cursor.
        this.chain = new LimitedSizeLongTreeChain(
                configuration.getSqlSortKeyPageSize(),
                configuration.getSqlSortKeyMaxBytes(),
                configuration.getSqlSortLightValuePageSize(),
                configuration.getSqlSortLightValueMaxBytes(),
                PropertyKey.CAIRO_SQL_SORT_KEY_MAX_BYTES.getPropertyPath(),
                PropertyKey.CAIRO_SQL_SORT_LIGHT_VALUE_MAX_BYTES.getPropertyPath(),
                false
        );

        if (timestampIndex == -1 || !isFirstN) {
            this.cursor = new LimitedSizeSortedLightRecordCursor(chain, comparator, rankMaps);
        } else {
            this.cursor = new LimitedSizePartiallySortedLightRecordCursor(chain, comparator, timestampIndex, rankMaps);
        }
        chain.updateLimits(isFirstN, limit);
        ((DynamicLimitCursor) cursor).updateLimits(isFirstN, limit, skipFirst, skipLast);
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return true;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Sort light");
        sink.meta("lo").val(loFunction);
        if (hiFunction != null) {
            sink.meta("hi").val(hiFunction);
        }
        if (timestampIndex != -1) {
            sink.meta("partiallySorted").val(true);
        }
        SortedLightRecordCursorFactory.addSortKeys(sink, sortColumnFilter);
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

    private void computeLimits(RecordCursor baseCursor, SqlExecutionContext executionContext) throws SqlException {
        long lo;
        final long rawHi;
        // computeLimits() reads the limit functions once per execution, so it releases their
        // cursor state as soon as it has their values
        try {
            loFunction.init(baseCursor, executionContext);
            if (hiFunction != null) {
                hiFunction.init(baseCursor, executionContext);
            }
            lo = loFunction.getLong(null);
            rawHi = hiFunction != null ? hiFunction.getLong(null) : 0;
        } finally {
            loFunction.cursorClosed();
            if (hiFunction != null) {
                hiFunction.cursorClosed();
            }
        }

        this.skipFirst = 0;
        this.skipLast = 0;
        this.limit = 0;
        this.isFirstN = false;

        if (lo < 0 && hiFunction == null) {
            // last N rows
            // lo is negative, -5 for example
            // if we have 12 records we need to skip 12-5 = 7
            // if we have 4 records = return all of them
            // set limit to return remaining rows
            this.limit = -lo;
        } else if (lo > -1 && hiFunction == null) {
            // first N rows
            this.isFirstN = true;
            this.limit = lo;
        } else {
            // at this stage we also have 'hi'
            long hi = rawHi;
            lo = LimitRecordCursorFactory.resolveLo(lo, hi, limitPosition);
            if (lo < 0) {
                // right, here we are looking for something like -10,-5 five rows away from tail
                if (lo == hi) {
                    // this is invalid bottom range, for example -3, -10
                    this.limit = 0;//produce empty result
                } else {
                    this.limit = -Math.min(hi, lo);
                    this.skipLast = Math.max(-Math.max(hi, lo), 0);
                }
            } else { // lo >= 0
                if (hi < 0) {
                    // A NULL hi yields the empty result (limit stays 0); checking it here
                    // also keeps skipLast = -hi from overflowing to Long.MIN_VALUE.
                    if (hi != Numbers.LONG_NULL) {
                        // if lo>=0 but hi<0 then we fall back to standard algorithm because we can't estimate result size
                        // (it's from lo up to end-hi so probably whole result anyway )
                        this.limit = -1;
                        this.skipFirst = lo;
                        this.skipLast = -hi;
                    }
                } else { // both lo and hi are positive
                    this.isFirstN = true;
                    this.limit = Math.max(hi, lo);
                    // but we've to skip to lo
                    this.skipFirst = Math.min(hi, lo);
                }
            }
        }
    }

    private void initialize(SqlExecutionContext executionContext, RecordCursor baseCursor) throws SqlException {
        if (isInitialized()) {
            if (chain != null && cursor instanceof DynamicLimitCursor) {
                computeLimits(baseCursor, executionContext);
                // The cursor implementation was picked once, off the first execution's isFirstN;
                // it has to re-gate any first-N-only behaviour on the value we just re-derived.
                chain.updateLimits(isFirstN, limit);
                ((DynamicLimitCursor) cursor).updateLimits(isFirstN, limit, skipFirst, skipLast);
            }
            return;
        }

        initializeLimitedSizeCursor(executionContext, baseCursor);
    }

    private boolean isInitialized() {
        return cursor != null;
    }

    @Override
    protected void _close() {
        final RecordCursorFactory base = this.base;
        this.base = null;
        final DelegatingRecordCursor cursor = this.cursor;
        this.cursor = null;
        Throwable failure = Misc.freeBestEffort(null, base);
        failure = Misc.freeBestEffort(failure, cursor);
        failure = Misc.freeBestEffort(failure, loFunction);
        failure = Misc.freeBestEffort(failure, hiFunction);
        CairoException.rethrowCleanupFailure(failure);
    }
}
