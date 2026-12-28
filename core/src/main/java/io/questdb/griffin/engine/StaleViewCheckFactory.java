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

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SingleSymbolFilter;
import io.questdb.cairo.sql.async.PageFrameSequence;
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.SCSequence;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;

public class StaleViewCheckFactory implements RecordCursorFactory {
    private final RecordCursorFactory base;
    private final CairoEngine engine;
    // the definitions of the views the plan expanded, which the view graph owns and never changes
    private final ObjList<ViewDefinition> views;

    public StaleViewCheckFactory(RecordCursorFactory base, ObjList<ViewDefinition> views, CairoEngine engine) {
        this.base = base;
        this.views = new ObjList<>(views);
        this.engine = engine;
    }

    /**
     * The factory of the query that {@code factory} checks the views of, or {@code factory} itself when it checks no
     * view: the plan EXPLAIN shows and the plan that consumes a statement's rows.
     */
    public static RecordCursorFactory unwrap(RecordCursorFactory factory) {
        return factory instanceof StaleViewCheckFactory check ? check.base : factory;
    }

    /**
     * Throws {@link io.questdb.cairo.sql.TableReferenceOutOfDateException} when a view of {@code views}, the views a plan
     * expanded, has changed since the plan expanded it, so the caller compiles the plan again.
     */
    public static void verifyViews(CairoEngine engine, ObjList<ViewDefinition> views) {
        for (int i = 0, n = views.size(); i < n; i++) {
            final ViewDefinition view = views.getQuick(i);
            engine.verifyViewToken(view.getViewToken(), view.getSeqTxn());
        }
    }

    @Override
    public void close() {
        base.close();
    }

    /**
     * Throws {@link io.questdb.cairo.sql.TableReferenceOutOfDateException} when a view the plan expanded has changed
     * since, see {@link #verifyViews(CairoEngine, ObjList)}: a reader of the plan that opens no cursor, such as
     * EXPLAIN, checks the views here.
     */
    public void verifyViews() {
        verifyViews(engine, views);
    }

    @Override
    public SingleSymbolFilter convertToSampleByIndexPageFrameCursorFactory() {
        return base.convertToSampleByIndexPageFrameCursorFactory();
    }

    @Override
    public PageFrameSequence<?> execute(@Transient SqlExecutionContext executionContext, SCSequence collectSubSeq, int order) throws SqlException {
        return base.execute(executionContext, collectSubSeq, order);
    }

    @Override
    public boolean followedOrderByAdvice() {
        return base.followedOrderByAdvice();
    }

    @Override
    public boolean fragmentedSymbolTables() {
        return base.fragmentedSymbolTables();
    }

    @Override
    public String getBaseColumnName(int idx) {
        return base.getBaseColumnName(idx);
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return base.getBaseFactory();
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        // Consult the breaker once at open, so a view read whose base cursor is served from a cached
        // result (and therefore performs no per-frame checks) still observes cancellation.
        executionContext.getCircuitBreaker().statefulThrowExceptionIfTrippedTimeThrottledOrYield();
        verifyViews();
        return base.getCursor(executionContext);
    }

    @Override
    public RecordMetadata getMetadata() {
        return base.getMetadata();
    }

    @Override
    public PageFrameCursor getPageFrameCursor(SqlExecutionContext executionContext, int order) throws SqlException {
        // Parquet export and QWP egress open a cached plan here rather than through getCursor(),
        // so a view redefined since the plan compiled has to be caught here too. Otherwise the
        // plan keeps serving the old body, and whatever the new definition compiles in, such as
        // Enterprise's audit of a view re-created WITH AUDIT, never reaches it.
        verifyViews(engine, views);
        return base.getPageFrameCursor(executionContext, order);
    }

    @Override
    public int getScanDirection() {
        return base.getScanDirection();
    }

    @Override
    public TableToken getTableToken() {
        return base.getTableToken();
    }

    @Override
    public boolean hasParquetConvertedColumns(SqlExecutionContext executionContext) {
        // Must delegate to the immediate base: the default asks getBaseFactory(), which skips
        // this wrapper's own base. A Parquet export would then miss a column whose type changed
        // after its Parquet partition was written, and hand the encoder the old layout.
        return base.hasParquetConvertedColumns(executionContext);
    }

    @Override
    public boolean hasNonNullTimestamp() {
        return base.hasNonNullTimestamp();
    }

    @Override
    public boolean hasTableScanTimestamp() {
        // Must delegate to the immediate base, see hasParquetConvertedColumns().
        return base.hasTableScanTimestamp();
    }

    @Override
    public boolean implementsLimit() {
        return base.implementsLimit();
    }

    @Override
    public boolean isStableAcrossRewinds() {
        return base.isStableAcrossRewinds();
    }

    @Override
    public boolean producesMaterializedPageFrames() {
        // Must delegate to the immediate base like supportsPageFrameCursor() /
        // getPageFrameCursor() do: getBaseFactory() here returns base.getBaseFactory()
        // (it skips this wrapper's own base for top-K peeling), so the default
        // getBaseFactory()-delegating implementation would step over a metadata-only
        // producer (e.g. a single-key covering scan) and wrongly report it as
        // materialized -- re-opening the all-null covered-column parquet export.
        return base.producesMaterializedPageFrames();
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return this.base.recordCursorSupportsRandomAccess();
    }

    @Override
    public void revertFromSampleByIndexPageFrameCursorFactory() {
        base.revertFromSampleByIndexPageFrameCursorFactory();
    }

    @Override
    public boolean supportsConcurrentExecutions() {
        return base.supportsConcurrentExecutions();
    }

    @Override
    public boolean supportsPageFrameCursor() {
        return base.supportsPageFrameCursor();
    }

    @Override
    public boolean supportsReversePageFrameScan() {
        return base.supportsReversePageFrameScan();
    }

    @Override
    public boolean supportsUpdateRowId(TableToken tableName) {
        return base.supportsUpdateRowId(tableName);
    }

    @Override
    public void toPlan(PlanSink sink) {
        base.toPlan(sink);
    }

    @Override
    public boolean usesCompiledFilter() {
        return base.usesCompiledFilter();
    }

    @Override
    public boolean usesExternalDataSource() {
        // Must delegate to the immediate base, see hasParquetConvertedColumns().
        return base.usesExternalDataSource();
    }
}
