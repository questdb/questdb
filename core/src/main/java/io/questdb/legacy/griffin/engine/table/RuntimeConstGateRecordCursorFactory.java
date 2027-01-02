/*******************************************************************************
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

package io.questdb.legacy.griffin.engine.table;

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ReaderScanProfile;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PartitionFrameCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.EmptyTableRandomRecordCursor;
import io.questdb.griffin.engine.table.TablePageFrameCursor;
import io.questdb.legacy.cairo.sql.LegacyRecordCursorFactory;
import io.questdb.legacy.griffin.model.ExpressionNode;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * Gates an outer scan behind a whole-predicate boolean filter that is a runtime constant, i.e.
 * one that evaluates to a single value per query execution rather than per row (for example
 * {@code where (select b from x limit 1)} or {@code where not (select b from x limit 1)}).
 * <p>
 * The filter is re-evaluated at every cursor open - never baked at compile time - because a
 * runtime constant may differ between executions (bind variables, {@code now()}, changed
 * sub-query data). When the filter is:
 * <ul>
 *     <li>{@code true}: the gate delegates straight to the base cursor. Every base row matches,
 *     so no per-row predicate branch is needed;</li>
 *     <li>{@code false} (including NULL, which QuestDB's two-valued BOOLEAN renders as false):
 *     the gate returns an empty cursor without opening the base, so a false predicate costs no
 *     outer I/O.</li>
 * </ul>
 * The gate owns both the base factory and the filter and frees each exactly once on close,
 * including on the record-cursor false path where the base cursor was never opened.
 * <p>
 * A base that holds the place that reads the cursor of a shared primary, see
 * {@link io.questdb.legacy.griffin.engine.join.SharedPrimary}, has to open in every execution when a place
 * outside the base reads the state of the primary: the cursor of the primary opens and closes that
 * state, see {@link RecordCursorFactory#getSharedCursor(SqlExecutionContext, int)}. Over such a base
 * the false record-cursor path opens the base cursor, without reading a row of it, and closes it
 * with the empty cursor that it returns. A base that holds every place of its primaries opens
 * nothing while false, as nothing reads their state then.
 * <p>
 * The gate also preserves the base's page-frame capability: {@link #supportsPageFrameCursor()}
 * reports the base's value, so a parent parallel/vectorized operator (count/sum aggregation,
 * parallel GROUP BY, horizon join, TopK) keeps its page-frame path instead of falling back to
 * serial. On {@link #getPageFrameCursor} the true path delegates straight to the base cursor
 * (full parallel scan), while the false path returns a wrapper that yields zero frames. That
 * false page-frame wrapper opens a real base cursor so the metadata accessors
 * ({@code getColumnMapping()}, {@code getSymbolTable()}) honor their contracts during a parallel
 * consumer's setup - acquiring the base reader but lifting no column data. Only the rare false
 * page-frame path pays that reader acquisition; the common false record-cursor path stays fully
 * zero-I/O.
 * <p>
 * The false wrapper claims only the capability the base actually provides: a table base gets a
 * {@link TablePageFrameCursor} wrapper (parents such as a projection downcast to that surface),
 * while a non-table base such as {@code read_parquet()} - whose page-frame cursor is a plain
 * {@link PageFrameCursor} - gets a plain wrapper, so the gate never advertises a table contract
 * it cannot honor.
 * <p>
 * The gate is "nothing but a filter" over a base with identical metadata, so it also advertises
 * {@link #supportsFilterStealing()} (when the base supports page frames and the original filter
 * expression was retained). This matters for consumers that cannot use the gate's page frames:
 * the ASOF/LT join fast paths need a TIME-frame cursor on the slave, which the gate does not
 * provide, so they unwrap the gate via stealing and run the filtered fast join over the base -
 * without it a runtime-const slave WHERE would fall back to scanning and hashing the whole slave
 * prefix. Consumers that can ride the gate's page frames directly (parallel GROUP BY, TopK,
 * window/horizon join masters) must prefer them over stealing: the passthrough evaluates the
 * filter zero times per row and yields zero frames when false, both of which stealing would
 * forfeit.
 */
public class RuntimeConstGateRecordCursorFactory extends AbstractRecordCursorFactory implements LegacyRecordCursorFactory {
    private RecordCursorFactory base;
    private EmptyPageFrameCursor emptyPageFrameCursor;
    private EmptyRecordCursor emptyRecordCursor;
    private EmptyTablePageFrameCursor emptyTablePageFrameCursor;
    private Function filter;
    private final ExpressionNode filterExpr;
    private boolean isBaseOpenRequired;

    public RuntimeConstGateRecordCursorFactory(RecordCursorFactory base, Function filter, @Nullable ExpressionNode filterExpr) {
        this(base, filter, filterExpr, false);
    }

    /**
     * @param isBaseOpenRequired whether the false record-cursor path opens the base, because the
     *                           base holds a place that reads a shared primary, see the class comment
     */
    public RuntimeConstGateRecordCursorFactory(
            RecordCursorFactory base,
            Function filter,
            @Nullable ExpressionNode filterExpr,
            boolean isBaseOpenRequired
    ) {
        super(base.getMetadata());
        this.base = base;
        this.filter = filter;
        this.filterExpr = filterExpr;
        this.isBaseOpenRequired = isBaseOpenRequired;
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return base;
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        // Re-evaluate the runtime constant for THIS execution; the sub-query is self-contained,
        // so it inits against a null symbol-table source (matching the join const-filter path).
        if (isGateOpen(executionContext)) {
            return base.getCursor(executionContext);
        }
        // The empty result never iterates and never consults the circuit breaker on its own.
        // Honor cancellation once at open, so a gated-out query still observes a tripped breaker.
        executionContext.getCircuitBreaker().statefulThrowExceptionIfTrippedTimeThrottledOrYield();
        if (!isBaseOpenRequired) {
            return EmptyTableRandomRecordCursor.INSTANCE;
        }
        final RecordCursor baseCursor = base.getCursor(executionContext);
        if (emptyRecordCursor == null) {
            emptyRecordCursor = new EmptyRecordCursor();
        }
        return emptyRecordCursor.of(baseCursor);
    }

    @Override
    public Function getFilter() {
        return filter;
    }

    @Override
    public PageFrameCursor getPageFrameCursor(SqlExecutionContext executionContext, int order) throws SqlException {
        // Re-evaluate the runtime constant for THIS execution, same contract as getCursor. A
        // consumer calls exactly one of getCursor()/getPageFrameCursor() per execution.
        if (isGateOpen(executionContext)) {
            // TRUE: delegate straight to the base page-frame cursor so the base's full parallel /
            // vectorized scan is preserved with zero wrapper overhead.
            return base.getPageFrameCursor(executionContext, order);
        }
        // The empty result never iterates and never consults the circuit breaker on its own.
        // Honor cancellation once at open, so a gated-out query still observes a tripped breaker.
        executionContext.getCircuitBreaker().statefulThrowExceptionIfTrippedTimeThrottledOrYield();
        // FALSE: open a real base page-frame cursor so getColumnMapping()/getSymbolTable()/
        // newSymbolTable() honor their contracts during a parallel consumer's setup, then wrap it
        // to yield ZERO frames so no column data is ever lifted. This acquires the base reader on
        // the rare false page-frame path; the common false record-cursor path (getCursor) stays
        // fully zero-I/O.
        final PageFrameCursor baseCursor = base.getPageFrameCursor(executionContext, order);
        try {
            // Claim only what the base provides: a table base keeps the TablePageFrameCursor
            // surface (parents such as a projection downcast to it), while a non-table base
            // (e.g. read_parquet) gets a plain PageFrameCursor wrapper instead of a
            // getTableReader()/hasIntervalFilter()/toPartition() contract it cannot honor.
            if (baseCursor instanceof TablePageFrameCursor tableBaseCursor) {
                if (emptyTablePageFrameCursor == null) {
                    emptyTablePageFrameCursor = new EmptyTablePageFrameCursor();
                }
                return emptyTablePageFrameCursor.of(tableBaseCursor);
            }
            if (emptyPageFrameCursor == null) {
                emptyPageFrameCursor = new EmptyPageFrameCursor();
            }
            return emptyPageFrameCursor.of(baseCursor);
        } catch (Throwable th) {
            Misc.free(baseCursor);
            throw th;
        }
    }

    @Override
    public int getScanDirection() {
        return base.getScanDirection();
    }

    // Contract: non-null whenever supportsFilterStealing() is true; steal consumers pass it to
    // collectColumnIndexes/compileWorkerFiltersConditionally without a null check.
    @Override
    public ExpressionNode getStealFilterExpr() {
        return filterExpr;
    }

    // Closes everything but base factory and filter (interface contract): the steal consumer
    // adopts base and filter, so only the gate's own wrappers are released here. base/filter
    // stay referenced so a pre-adoption failure that closes this shell still frees them exactly
    // once; after successful adoption the shell is abandoned unclosed, like the async filter
    // factories after their halfClose().
    @Override
    public void halfClose() {
        emptyPageFrameCursor = Misc.free(emptyPageFrameCursor);
        emptyRecordCursor = Misc.free(emptyRecordCursor);
        emptyTablePageFrameCursor = Misc.free(emptyTablePageFrameCursor);
    }

    @Override
    public TableToken getTableToken() {
        return base.getTableToken();
    }

    @Override
    public @Nullable RecordCursorFactory getTailWindowBase() {
        return base;
    }

    @Override
    public boolean hasNonNullTimestamp() {
        return base.hasNonNullTimestamp();
    }

    @Override
    public boolean hasTableScanTimestamp() {
        return base.hasTableScanTimestamp();
    }

    @Override
    public boolean implementsLimit() {
        return base.implementsLimit();
    }

    // Stable iff the retained filter and the base are stable.
    @Override
    public boolean isNonDeterministic() {
        return filter.isNonDeterministic() || base.isNonDeterministic();
    }

    @Override
    public boolean isStableAcrossRewinds() {
        return filter.isStableWithinExecution() && base.isStableAcrossRewinds();
    }

    @Override
    public boolean isLegacyStableWithinExecution() {
        return filter.isStableWithinExecution() && base.isLegacyStableWithinExecution();
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return base.recordCursorSupportsRandomAccess();
    }

    @Override
    public void releaseStolenFilter() {
        filter = null;
    }

    /**
     * Sets whether the false record-cursor path opens the base, see the class comment. The code
     * generator decides it once it has built the whole tree, which may read the state of a shared
     * primary in the base through places that it builds after the gate.
     */
    public void setBaseOpenRequired(boolean isBaseOpenRequired) {
        this.isBaseOpenRequired = isBaseOpenRequired;
    }

    // The gate is a pure filter over a base with identical metadata, so parents may steal the
    // filter and use the base directly - the ASOF/LT join fast paths depend on this because they
    // need the base's time-frame cursor, which the gate does not forward. Guarded on the base's
    // page-frame support because steal consumers assert it on the unwrapped base (parallel GROUP
    // BY), and on the retained expression because getStealFilterExpr() must honor its non-null
    // contract. Never a bare true.
    @Override
    public boolean supportsFilterStealing() {
        return filterExpr != null && base != null && base.supportsPageFrameCursor();
    }

    // The gate keeps the base's page-frame capability: TRUE delegates to the base cursor (full
    // parallel scan), FALSE returns an empty page-frame cursor. Reporting the base's value lets a
    // parent parallel/vectorized operator keep its page-frame path instead of falling back to
    // serial.
    @Override
    public boolean supportsPageFrameCursor() {
        return base.supportsPageFrameCursor();
    }

    @Override
    public boolean supportsReversePageFrameCursor() {
        return base.supportsReversePageFrameCursor();
    }

    @Override
    public boolean supportsUpdateRowId(TableToken tableToken) {
        return base.supportsUpdateRowId(tableToken);
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Filter");
        sink.meta("filter").val(filter);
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
        final EmptyPageFrameCursor emptyPageFrameCursor = this.emptyPageFrameCursor;
        this.emptyPageFrameCursor = null;
        final EmptyRecordCursor emptyRecordCursor = this.emptyRecordCursor;
        this.emptyRecordCursor = null;
        final EmptyTablePageFrameCursor emptyTablePageFrameCursor = this.emptyTablePageFrameCursor;
        this.emptyTablePageFrameCursor = null;
        final RecordCursorFactory base = this.base;
        this.base = null;
        final Function filter = this.filter;
        this.filter = null;

        Throwable failure = Misc.freeBestEffort(null, emptyPageFrameCursor);
        failure = Misc.freeBestEffort(failure, emptyRecordCursor);
        failure = Misc.freeBestEffort(failure, emptyTablePageFrameCursor);
        failure = Misc.freeBestEffort(failure, base);
        failure = Misc.freeBestEffort(failure, filter);
        CairoException.rethrowCleanupFailure(failure);
    }

    // The gate evaluates the runtime constant once per execution, so it releases the filter's
    // cursor state as soon as it has the result.
    private boolean isGateOpen(SqlExecutionContext executionContext) throws SqlException {
        try {
            filter.init(null, executionContext);
            return filter.getBool(null);
        } finally {
            filter.cursorClosed();
        }
    }

    /**
     * Wraps a real base page-frame cursor to expose an EMPTY scan for the gate's false path.
     * Every frame-producing method reports empty so no column data is ever lifted, while the
     * metadata accessors delegate to the base cursor so a parallel consumer's setup contract is
     * honored. Opening the base cursor acquires its reader; the wrapper releases it on close.
     * <p>
     * This wrapper claims only the plain {@link PageFrameCursor} surface, so it can sit over any
     * base (e.g. read_parquet()). When the base cursor is a {@link TablePageFrameCursor}, the
     * gate hands out {@link EmptyTablePageFrameCursor} instead so parents that downcast to the
     * table surface keep working.
     */
    private static class EmptyPageFrameCursor implements PageFrameCursor {
        private PageFrameCursor baseCursor;

        @Override
        public void calculateSize(RecordCursor.Counter counter) {
            // Empty scan: no rows to add to the counter.
        }

        @Override
        public void close() {
            baseCursor = Misc.free(baseCursor);
        }

        @Override
        public ColumnMapping getColumnMapping() {
            return baseCursor.getColumnMapping();
        }

        @Override
        public long getRemainingRowsInInterval() {
            return 0;
        }

        @Override
        public StaticSymbolTable getSymbolTable(int columnIndex) {
            return baseCursor.getSymbolTable(columnIndex);
        }

        @Override
        public boolean isExternal() {
            return baseCursor.isExternal();
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return baseCursor.newSymbolTable(columnIndex);
        }

        @Override
        public @Nullable PageFrame next(long skipTarget) {
            return null;
        }

        @Override
        public void releaseOpenPartitions() {
            baseCursor.releaseOpenPartitions();
        }

        @Override
        public void setScanProfile(ReaderScanProfile profile) {
            baseCursor.setScanProfile(profile);
        }

        @Override
        public long size() {
            return 0;
        }

        @Override
        public boolean supportsSizeCalculation() {
            return true;
        }

        @Override
        public void toTop() {
            // Empty scan: nothing to rewind.
        }

        private EmptyPageFrameCursor of(PageFrameCursor baseCursor) {
            this.baseCursor = baseCursor;
            return this;
        }
    }

    /**
     * The gate's false record cursor over a base that has to open in every execution, see the class
     * comment. It holds the open base cursor, reads none of its rows, and closes it on close. Every
     * other method acts as {@link EmptyTableRandomRecordCursor} does, which the gate returns over
     * any other base.
     */
    private static final class EmptyRecordCursor implements RecordCursor {
        private RecordCursor baseCursor;

        @Override
        public void close() {
            baseCursor = Misc.free(baseCursor);
        }

        @Override
        public Record getRecord() {
            return EmptyTableRandomRecordCursor.INSTANCE.getRecord();
        }

        @Override
        public Record getRecordB() {
            return EmptyTableRandomRecordCursor.INSTANCE.getRecordB();
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return EmptyTableRandomRecordCursor.INSTANCE.getSymbolTable(columnIndex);
        }

        @Override
        public boolean hasNext() {
            return false;
        }

        @Override
        public boolean isKnownEmpty() {
            return true;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return EmptyTableRandomRecordCursor.INSTANCE.newSymbolTable(columnIndex);
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public void recordAt(Record record, long atRowId) {
        }

        @Override
        public long size() {
            return 0;
        }

        @Override
        public void toTop() {
        }

        private EmptyRecordCursor of(RecordCursor baseCursor) {
            this.baseCursor = baseCursor;
            return this;
        }
    }

    /**
     * The gate's false-path wrapper over a table base: extends the empty scan with the
     * {@link TablePageFrameCursor} surface, delegating the table-specific methods to the typed
     * base cursor - the same reader the TRUE path would expose. The gate hands this wrapper out
     * only when the base cursor is a {@link TablePageFrameCursor}, so no cast can fail.
     */
    private static final class EmptyTablePageFrameCursor extends EmptyPageFrameCursor implements TablePageFrameCursor {
        private TablePageFrameCursor tableBaseCursor;

        @Override
        public void close() {
            tableBaseCursor = null;
            super.close();
        }

        @Override
        public TableReader getTableReader() {
            return tableBaseCursor.getTableReader();
        }

        @Override
        public boolean hasIntervalFilter() {
            return tableBaseCursor.hasIntervalFilter();
        }

        // This wrapper is initialized via of(TablePageFrameCursor), not via
        // of(SqlExecutionContext, PartitionFrameCursor). The base factory's getPageFrameCursor()
        // already handles partition-level initialization; we only wrap its result.
        @Override
        public TablePageFrameCursor of(SqlExecutionContext executionContext, PartitionFrameCursor partitionFrameCursor) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void toPartition(int partitionIndex) {
            tableBaseCursor.toPartition(partitionIndex);
        }

        private EmptyTablePageFrameCursor of(TablePageFrameCursor baseCursor) {
            this.tableBaseCursor = baseCursor;
            super.of(baseCursor);
            return this;
        }
    }
}
