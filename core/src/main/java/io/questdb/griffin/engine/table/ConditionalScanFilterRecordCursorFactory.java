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

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionResources;
import io.questdb.std.Misc;
import org.jetbrains.annotations.NotNull;

import java.io.Closeable;

/**
 * Runtime-guarded scan-filter copy ahead of a master-nulling join (RIGHT/FULL OUTER).
 * <p>
 * When a table's WHERE conjuncts contain a bind variable or runtime constant (for example
 * {@code t0.c = $1} or {@code t0.ts >= $1 AND t0.ts <= $2}), compile-time analysis cannot prove
 * that the predicate rejects the table's NULL-extended row for every execution (in QuestDB
 * {@code NULL = NULL} and {@code NULL >= NULL} hold, and {@code BOOLEAN}/{@code BYTE}/{@code SHORT}/
 * {@code CHAR} NULL-extended rows carry {@code false}/{@code 0}/{@code '\0'}).
 * <p>
 * Once per cursor open on the query-owner thread, this factory evaluates a dedicated probe copy of
 * the predicate on the table's NULL record ({@link io.questdb.griffin.engine.join.NullRecordFactory}):
 * <ul>
 *     <li>If the probe returns {@code false}, the kept post-join filter drops every NULL-extended
 *     row for this execution, so the factory delegates directly to the filtered scan (JIT, async
 *     filter, interval scan, symbol index, or Parquet row-group pruning).</li>
 *     <li>If the probe returns {@code true} (or throws a non-fatal cast/SQL error), the factory
 *     delegates directly to the unfiltered scan so the kept post-join filter produces exact results
 *     and reports any error on real rows at its original position.</li>
 * </ul>
 * <p>
 * Both branches always open the underlying base scan, preserving {@link io.questdb.griffin.engine.join.SharedPrimary}
 * and {@link io.questdb.griffin.engine.join.OuterJoinNullCheck} invariants. The factory never
 * advertises {@link #supportsFilterStealing()} or {@link #supportsTimeFrameCursor()}, because
 * stealing would evaluate the filter unconditionally and {@link #newTimeFrameCursor()} carries no
 * {@link SqlExecutionContext}.
 */
public final class ConditionalScanFilterRecordCursorFactory extends AbstractRecordCursorFactory {
    public static final byte PROBE_FILTER = 1;
    public static final byte PROBE_PASS = 0;
    public static final byte PROBE_THREW = 2;
    public static final byte PROBE_UNSET = -1;
    // The probe function is compiled with isSymbolTableStatic=false, so SYMBOL columns read
    // directly from NullRecord without consulting a TableReader symbol table.
    private static final SymbolTableSource NULL_SYMBOL_TABLE_SOURCE = new SymbolTableSource() {
        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return null;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return null;
        }
    };

    private final boolean isProbeNonThrowing;
    private final boolean ownsUnfiltered;
    private byte cachedProbeState = PROBE_UNSET;
    private RecordCursorFactory filtered;
    private Record nullRecord;
    private Function probeFilter;
    private FilteredRecordCursor serialCursor;
    private Function serialFilter;
    private RecordCursorFactory unfiltered;

    /**
     * Switches between a filtered delegate (JIT/async filter, interval scan, symbol index, or
     * Parquet-pruned scan) and an unfiltered delegate. When {@code ownsUnfiltered} is {@code false},
     * {@code filtered} already owns {@code unfiltered} as its base factory.
     */
    public ConditionalScanFilterRecordCursorFactory(
            @NotNull RecordCursorFactory filtered,
            @NotNull RecordCursorFactory unfiltered,
            boolean ownsUnfiltered,
            @NotNull Function probeFilter,
            @NotNull Record nullRecord
    ) {
        this(filtered, unfiltered, ownsUnfiltered, probeFilter, nullRecord, false);
    }

    public ConditionalScanFilterRecordCursorFactory(
            @NotNull RecordCursorFactory filtered,
            @NotNull RecordCursorFactory unfiltered,
            boolean ownsUnfiltered,
            @NotNull Function probeFilter,
            @NotNull Record nullRecord,
            boolean isProbeNonThrowing
    ) {
        super(unfiltered.getMetadata());
        this.filtered = filtered;
        this.unfiltered = unfiltered;
        this.ownsUnfiltered = ownsUnfiltered;
        this.probeFilter = probeFilter;
        this.nullRecord = nullRecord;
        this.isProbeNonThrowing = isProbeNonThrowing;
    }

    /**
     * Serial fallback over any base factory (sub-query, CTE, view, LATEST ON, intermediate join, or
     * non-parallel table scan). Holds its own {@link FilteredRecordCursor} directly so an existing
     * {@link FilteredRecordCursorFactory} base is never collapsed with the conditional predicate.
     */
    public ConditionalScanFilterRecordCursorFactory(
            @NotNull RecordCursorFactory base,
            @NotNull Function serialFilter,
            @NotNull Function probeFilter,
            @NotNull Record nullRecord,
            boolean isProbeNonThrowing
    ) {
        super(base.getMetadata());
        this.unfiltered = base;
        this.ownsUnfiltered = true;
        this.serialFilter = serialFilter;
        this.serialCursor = new FilteredRecordCursor(serialFilter);
        this.probeFilter = probeFilter;
        this.nullRecord = nullRecord;
        this.isProbeNonThrowing = isProbeNonThrowing;
    }

    public static byte evaluateProbe(
            @NotNull Function probeFilter,
            @NotNull Record nullRecord,
            SqlExecutionContext executionContext
    ) {
        return evaluateProbe(probeFilter, nullRecord, executionContext, false);
    }

    public static byte evaluateProbe(
            @NotNull Function probeFilter,
            @NotNull Record nullRecord,
            SqlExecutionContext executionContext,
            boolean deferOutOfMemory
    ) {
        final SqlExecutionResources resources = executionContext.getExecutionResources();
        final int resourceMark = resources != null ? resources.resourceCount() : 0;
        try {
            probeFilter.init(NULL_SYMBOL_TABLE_SOURCE, executionContext);
            return probeFilter.getBool(nullRecord) ? PROBE_PASS : PROBE_FILTER;
        } catch (CairoException e) {
            if (e.isInterruption() || (!deferOutOfMemory && e.isOutOfMemory())) {
                throw e;
            }
            return PROBE_THREW;
        } catch (ImplicitCastException | SqlException | UnsupportedOperationException ignored) {
            return PROBE_THREW;
        } finally {
            Throwable cleanupFailure = null;
            try {
                probeFilter.cursorClosed();
            } catch (Throwable th) {
                cleanupFailure = th;
            }
            if (resources != null) {
                cleanupFailure = resources.releaseFrom(resourceMark, cleanupFailure);
            }
            CairoException.rethrowCleanupFailure(cleanupFailure);
        }
    }

    public void clearCachedProbeState() {
        cachedProbeState = PROBE_UNSET;
    }

    public void disableForCurrentExecution() {
        cachedProbeState = PROBE_THREW;
    }

    public byte evaluateAndCacheProbe(SqlExecutionContext executionContext) {
        return evaluateAndCacheProbe(executionContext, false);
    }

    public byte evaluateAndCacheProbe(SqlExecutionContext executionContext, boolean deferOutOfMemory) {
        if (cachedProbeState != PROBE_UNSET) {
            return cachedProbeState;
        }
        final byte state = evaluateProbe(probeFilter, nullRecord, executionContext, deferOutOfMemory);
        cachedProbeState = state;
        return state;
    }

    @Override
    public void changePageFrameSizes(int minRows, int maxRows) {
        if (filtered != null) {
            filtered.changePageFrameSizes(minRows, maxRows);
        }
        if (ownsUnfiltered) {
            unfiltered.changePageFrameSizes(minRows, maxRows);
        }
    }

    @Override
    public boolean followedOrderByAdvice() {
        if (filtered == null) {
            return unfiltered.followedOrderByAdvice();
        }
        return filtered.followedOrderByAdvice() && unfiltered.followedOrderByAdvice();
    }

    @Override
    public boolean fragmentedSymbolTables() {
        return unfiltered.fragmentedSymbolTables() || (filtered != null && filtered.fragmentedSymbolTables());
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        if (shouldFilter(executionContext)) {
            if (filtered != null) {
                return filtered.getCursor(executionContext);
            }
            final RecordCursor baseCursor = unfiltered.getCursor(executionContext);
            try {
                serialCursor.of(baseCursor, executionContext);
                return serialCursor;
            } catch (Throwable th) {
                Misc.free(baseCursor, th);
                throw th;
            }
        }
        return unfiltered.getCursor(executionContext);
    }

    @Override
    public PageFrameCursor getPageFrameCursor(SqlExecutionContext executionContext, int order) throws SqlException {
        if (!supportsPageFrameCursor()) {
            return null;
        }
        return (shouldFilter(executionContext) ? filtered : unfiltered).getPageFrameCursor(executionContext, order);
    }

    public Function getProbeFilter() {
        return probeFilter;
    }

    @Override
    public int getScanDirection() {
        if (filtered == null) {
            return unfiltered.getScanDirection();
        }
        final int filteredDirection = filtered.getScanDirection();
        return filteredDirection == unfiltered.getScanDirection() ? filteredDirection : SCAN_DIRECTION_OTHER;
    }

    public RecordCursorFactory getUnfiltered() {
        return unfiltered;
    }

    @Override
    public boolean hasParquetConvertedColumns(SqlExecutionContext executionContext) {
        return unfiltered.hasParquetConvertedColumns(executionContext)
                || (filtered != null && filtered.hasParquetConvertedColumns(executionContext));
    }

    @Override
    public boolean hasTableScanTimestamp() {
        if (filtered == null) {
            return unfiltered.hasTableScanTimestamp();
        }
        return filtered.hasTableScanTimestamp()
                && unfiltered.hasTableScanTimestamp()
                && filtered.getScanDirection() == unfiltered.getScanDirection();
    }

    public boolean isCachedProbeStateUnset() {
        return cachedProbeState == PROBE_UNSET;
    }

    @Override
    public boolean isNonDeterministic() {
        return probeFilter.isNonDeterministic()
                || unfiltered.isNonDeterministic()
                || (filtered != null ? filtered.isNonDeterministic() : serialFilter.isNonDeterministic());
    }

    public boolean isProbeNonThrowing() {
        return isProbeNonThrowing;
    }

    @Override
    public boolean isRewindRecomputing() {
        return unfiltered.isRewindRecomputing() || (filtered != null && filtered.isRewindRecomputing());
    }

    @Override
    public boolean isStableAcrossRewinds() {
        return probeFilter.isStableWithinExecution()
                && unfiltered.isStableAcrossRewinds()
                && (filtered != null ? filtered.isStableAcrossRewinds() : serialFilter.isStableWithinExecution());
    }

    @Override
    public boolean isStableWithinExecution() {
        return probeFilter.isStableWithinExecution()
                && unfiltered.isStableWithinExecution()
                && (filtered != null ? filtered.isStableWithinExecution() : serialFilter.isStableWithinExecution());
    }

    @Override
    public boolean producesMaterializedPageFrames() {
        return unfiltered.producesMaterializedPageFrames()
                && (filtered == null || filtered.producesMaterializedPageFrames());
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        if (filtered == null) {
            return unfiltered.recordCursorSupportsRandomAccess();
        }
        return filtered.recordCursorSupportsRandomAccess() && unfiltered.recordCursorSupportsRandomAccess();
    }

    public boolean shouldFilter(SqlExecutionContext executionContext) throws SqlException {
        if (cachedProbeState != PROBE_UNSET) {
            return cachedProbeState == PROBE_FILTER;
        }
        return evaluateProbe(probeFilter, nullRecord, executionContext) == PROBE_FILTER;
    }

    @Override
    public boolean supportsPageFrameCursor() {
        return filtered != null
                && filtered.supportsPageFrameCursor()
                && unfiltered.supportsPageFrameCursor()
                && filtered.producesMaterializedPageFrames()
                && unfiltered.producesMaterializedPageFrames();
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Conditional Filter");
        if (filtered != null) {
            sink.meta("guard").val(probeFilter);
            sink.child(filtered);
            if (ownsUnfiltered) {
                sink.child(unfiltered);
            }
        } else {
            sink.meta("filter").val(serialFilter);
            sink.meta("guard").val(probeFilter);
            sink.child(unfiltered);
        }
    }

    @Override
    public boolean usesCompiledFilter() {
        return unfiltered.usesCompiledFilter() || (filtered != null && filtered.usesCompiledFilter());
    }

    @Override
    public boolean usesExternalDataSource() {
        return unfiltered.usesExternalDataSource() || (filtered != null && filtered.usesExternalDataSource());
    }

    @Override
    public boolean usesIndex() {
        return unfiltered.usesIndex() || (filtered != null && filtered.usesIndex());
    }

    @Override
    protected void _close() {
        this.cachedProbeState = PROBE_UNSET;
        this.serialCursor = null;
        final RecordCursorFactory filtered = this.filtered;
        this.filtered = null;
        final RecordCursorFactory unfiltered = this.unfiltered;
        this.unfiltered = null;
        final Function serialFilter = this.serialFilter;
        this.serialFilter = null;
        final Function probeFilter = this.probeFilter;
        this.probeFilter = null;
        final Record nullRecord = this.nullRecord;
        this.nullRecord = null;

        Throwable failure = Misc.freeBestEffort(null, filtered);
        if (ownsUnfiltered) {
            failure = Misc.freeBestEffort(failure, unfiltered);
        }
        failure = Misc.freeBestEffort(failure, serialFilter);
        failure = Misc.freeBestEffort(failure, probeFilter);
        if (nullRecord instanceof Closeable closeable) {
            failure = Misc.freeBestEffort(failure, closeable);
        }
        CairoException.rethrowCleanupFailure(failure);
    }
}
