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
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.bool.GuardedFilterFunctionFactory;
import io.questdb.std.Misc;

/**
 * Reads a table through one of two factories, which each execution picks by the guard, a predicate that reads no
 * column: the filtered one when the guard is false, and the open one, which returns every row the filtered one does,
 * when the guard is true or fails, see {@link GuardedFilterFunctionFactory}. Both factories have the same columns, and
 * the factory reports only the properties both have. It serves the page frames of the factory the guard picks when
 * both serve page frames.
 */
public class ConditionalFilterRecordCursorFactory extends AbstractRecordCursorFactory {
    private RecordCursorFactory filtered;
    private Function guard;
    private RecordCursorFactory open;

    public ConditionalFilterRecordCursorFactory(RecordCursorFactory filtered, RecordCursorFactory open, Function guard) {
        super(metadata(filtered.getMetadata(), open.getMetadata()));
        this.filtered = filtered;
        this.open = open;
        this.guard = guard;
    }

    @Override
    public void changePageFrameSizes(int minRows, int maxRows) {
        filtered.changePageFrameSizes(minRows, maxRows);
        open.changePageFrameSizes(minRows, maxRows);
    }

    @Override
    public boolean fragmentedSymbolTables() {
        return filtered.fragmentedSymbolTables() || open.fragmentedSymbolTables();
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        return GuardedFilterFunctionFactory.isFilterApplied(guard, executionContext)
                ? filtered.getCursor(executionContext) : open.getCursor(executionContext);
    }

    @Override
    public PageFrameCursor getPageFrameCursor(SqlExecutionContext executionContext, int order) throws SqlException {
        if (!supportsPageFrameCursor()) {
            return null;
        }
        return GuardedFilterFunctionFactory.isFilterApplied(guard, executionContext)
                ? filtered.getPageFrameCursor(executionContext, order) : open.getPageFrameCursor(executionContext, order);
    }

    @Override
    public int getScanDirection() {
        final int direction = open.getScanDirection();
        return filtered.getScanDirection() == direction ? direction : SCAN_DIRECTION_OTHER;
    }

    @Override
    public boolean hasParquetConvertedColumns(SqlExecutionContext executionContext) {
        return filtered.hasParquetConvertedColumns(executionContext) || open.hasParquetConvertedColumns(executionContext);
    }

    @Override
    public boolean hasNonNullTimestamp() {
        return filtered.hasNonNullTimestamp() && open.hasNonNullTimestamp();
    }

    @Override
    public boolean hasTableScanTimestamp() {
        return filtered.hasTableScanTimestamp() && open.hasTableScanTimestamp()
                && filtered.getScanDirection() == open.getScanDirection();
    }

    @Override
    public boolean isLegacyStableWithinExecution() {
        return guard.isStableWithinExecution() && filtered.isLegacyStableWithinExecution() && open.isLegacyStableWithinExecution();
    }

    @Override
    public boolean isNonDeterministic() {
        return guard.isNonDeterministic() || filtered.isNonDeterministic() || open.isNonDeterministic();
    }

    @Override
    public boolean isRewindRecomputing() {
        return filtered.isRewindRecomputing() || open.isRewindRecomputing();
    }

    @Override
    public boolean isStableAcrossRewinds() {
        return filtered.isStableAcrossRewinds() && open.isStableAcrossRewinds();
    }

    @Override
    public boolean mayHaveParquetPartitions(SqlExecutionContext executionContext) {
        return filtered.mayHaveParquetPartitions(executionContext) || open.mayHaveParquetPartitions(executionContext);
    }

    @Override
    public boolean producesMaterializedPageFrames() {
        return filtered.producesMaterializedPageFrames() && open.producesMaterializedPageFrames();
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return filtered.recordCursorSupportsRandomAccess() && open.recordCursorSupportsRandomAccess();
    }

    @Override
    public boolean supportsPageFrameCursor() {
        return filtered.supportsPageFrameCursor() && open.supportsPageFrameCursor();
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Conditional Filter");
        sink.meta("guard").val(guard);
        sink.child(filtered);
        sink.child(open);
    }

    @Override
    public boolean usesCompiledFilter() {
        return filtered.usesCompiledFilter() || open.usesCompiledFilter();
    }

    @Override
    public boolean usesExternalDataSource() {
        return filtered.usesExternalDataSource() || open.usesExternalDataSource();
    }

    @Override
    public boolean usesIndex() {
        return filtered.usesIndex() || open.usesIndex();
    }

    private static RecordMetadata metadata(RecordMetadata filtered, RecordMetadata open) {
        return open.getTimestampIndex() == -1 || filtered.getTimestampIndex() == open.getTimestampIndex()
                ? open : GenericRecordMetadata.copyOfSansTimestamp(open);
    }

    @Override
    protected void _close() {
        final RecordCursorFactory filtered = this.filtered;
        this.filtered = null;
        final RecordCursorFactory open = this.open;
        this.open = null;
        final Function guard = this.guard;
        this.guard = null;
        Throwable failure = Misc.freeBestEffort(null, filtered);
        failure = Misc.freeBestEffort(failure, open);
        failure = Misc.freeBestEffort(failure, guard);
        CairoException.rethrowCleanupFailure(failure);
    }
}
