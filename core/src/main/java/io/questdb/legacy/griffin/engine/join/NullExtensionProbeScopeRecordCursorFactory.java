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

package io.questdb.legacy.griffin.engine.join;

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Misc;
import org.jetbrains.annotations.NotNull;

/**
 * Opens a level-wide {@link NullExtensionProbeState} evaluation scope above trailing joins that
 * carry surviving {@link io.questdb.legacy.griffin.engine.table.ConditionalScanFilterRecordCursorFactory}
 * guards joined after the outermost {@link NullExtensionFilterRecordCursorFactory}.
 * <p>
 * Without this outer scope, a trailing hash join opens its slave scan guard before descending into
 * the master {@link NullExtensionFilterRecordCursorFactory} (and a master-first join such as
 * {@link CrossJoinRecordCursorFactory} opens its slave after the wrapper's {@code endEvaluation()}
 * already cleared cached probe state), causing duplicate probe evaluations and half-aborted
 * executions where upstream scans run unfiltered while trailing guards stay filtered.
 * <p>
 * Returns {@code base.getCursor(executionContext)} directly with no per-row cursor wrapper.
 */
public final class NullExtensionProbeScopeRecordCursorFactory extends AbstractRecordCursorFactory {
    private final NullExtensionProbeState probeState;
    private RecordCursorFactory base;

    public NullExtensionProbeScopeRecordCursorFactory(
            @NotNull RecordCursorFactory base,
            @NotNull NullExtensionProbeState probeState
    ) {
        super(base.getMetadata());
        this.base = base;
        this.probeState = probeState;
    }

    @Override
    public void changePageFrameSizes(int minRows, int maxRows) {
        base.changePageFrameSizes(minRows, maxRows);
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
    public RecordCursorFactory getBaseFactory() {
        return base;
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        final boolean isScopeOwner = probeState.beginEvaluation();
        try {
            if (isScopeOwner) {
                probeState.evaluateScope(executionContext);
            }
            return base.getCursor(executionContext);
        } finally {
            if (isScopeOwner) {
                probeState.endEvaluation();
            }
        }
    }

    @Override
    public int getScanDirection() {
        return base.getScanDirection();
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

    @Override
    public boolean isNonDeterministic() {
        return base.isNonDeterministic();
    }

    @Override
    public boolean isRewindRecomputing() {
        return base.isRewindRecomputing();
    }

    @Override
    public boolean isStableAcrossRewinds() {
        return base.isStableAcrossRewinds();
    }

    @Override
    public boolean isLegacyStableWithinExecution() {
        return base.isLegacyStableWithinExecution();
    }

    @Override
    public boolean isTailWindowBlocking() {
        return base.isTailWindowBlocking();
    }

    @Override
    public boolean mayHaveParquetPartitions(SqlExecutionContext executionContext) {
        return base.mayHaveParquetPartitions(executionContext);
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return base.recordCursorSupportsRandomAccess();
    }

    @Override
    public boolean supportsUpdateRowId(TableToken tableName) {
        return base.supportsUpdateRowId(tableName);
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Null-Extension Probe Scope");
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
        final RecordCursorFactory base = this.base;
        this.base = null;
        Misc.free(base);
    }
}
