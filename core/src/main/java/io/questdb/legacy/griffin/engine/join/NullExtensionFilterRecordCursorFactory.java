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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.NoRandomAccessRecordCursor;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.legacy.griffin.engine.table.ConditionalScanFilterRecordCursorFactory;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * Drops rows that an intermediate master-nulling join (RIGHT or FULL OUTER) NULL-extended when an
 * upstream conditional WHERE predicate rejects {@code NullRecord} for the current execution.
 * <p>
 * Instead of re-compiling and re-evaluating all upstream WHERE predicates per row after every
 * intermediate join, this factory delegates runtime guard evaluation to a level-shared
 * {@link NullExtensionProbeState} (evaluating each upstream probe at most once per execution,
 * preserving SQL {@code WHERE} short-circuit and error-deferral semantics, or filtering
 * unconditionally when {@code probeState == null}) and skips rows where
 * {@link OuterJoinRecordSource#getOuterJoinRecord()} reports {@code !hasMaster()} in O(1).
 * <p>
 * Surviving {@link ConditionalScanFilterRecordCursorFactory} guards inside {@code probeState} are
 * owned by {@code base} and are never closed by this factory. Standalone owned probes in
 * {@code [ownedFrom, ownedTo)} are owned and closed exclusively by this factory.
 */
public final class NullExtensionFilterRecordCursorFactory extends AbstractRecordCursorFactory {
    private final NullExtensionFilterRecordCursor cursor = new NullExtensionFilterRecordCursor();
    private final int entryCount;
    private final OuterJoinRecordSource outerJoinSource;
    private final int ownedFrom;
    private final @Nullable NullExtensionProbeState probeState;
    private final int unconditionalWhereOrder;
    private RecordCursorFactory base;
    private int ownedTo;

    public NullExtensionFilterRecordCursorFactory(
            @NotNull RecordCursorFactory base,
            @NotNull OuterJoinRecordSource outerJoinSource
    ) {
        this(base, outerJoinSource, null, 0, 0, 0, 0);
    }

    public NullExtensionFilterRecordCursorFactory(
            @NotNull RecordCursorFactory base,
            @NotNull OuterJoinRecordSource outerJoinSource,
            @Nullable NullExtensionProbeState probeState,
            int entryCount,
            int unconditionalWhereOrder,
            int ownedFrom,
            int ownedTo
    ) {
        super(base.getMetadata());
        assert unconditionalWhereOrder >= 0;
        assert probeState != null
                ? (unconditionalWhereOrder < Integer.MAX_VALUE || probeState.hasFilterEntry(entryCount))
                : (unconditionalWhereOrder < Integer.MAX_VALUE && entryCount == 0 && ownedFrom == ownedTo);
        assert ownedFrom >= 0 && ownedTo >= ownedFrom;
        this.base = base;
        this.outerJoinSource = outerJoinSource;
        this.probeState = probeState;
        this.entryCount = entryCount;
        this.unconditionalWhereOrder = unconditionalWhereOrder;
        this.ownedFrom = ownedFrom;
        this.ownedTo = ownedTo;
        if (probeState != null) {
            probeState.registerWrapper(entryCount, unconditionalWhereOrder);
        }
    }

    public void extendOwnedProbes(int newOwnedTo) {
        assert probeState != null && newOwnedTo >= ownedTo;
        this.ownedTo = newOwnedTo;
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return base;
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        if (probeState == null) {
            final RecordCursor baseCursor = base.getCursor(executionContext);
            final Record outerRecord = outerJoinSource.getOuterJoinRecord();
            if (outerRecord == null) {
                return baseCursor;
            }
            assert outerRecord instanceof RightOuterJoinRecord || outerRecord instanceof FullOuterJoinRecord;
            cursor.of(baseCursor, outerRecord);
            return cursor;
        }
        final boolean isScopeOwner = probeState.beginEvaluation();
        try {
            if (isScopeOwner && probeState.hasPotentiallyThrowingEntry() && probeState.getWrapperCount() > 1) {
                probeState.evaluateScope(executionContext);
            }
            final boolean isFiltering = probeState.shouldFilter(executionContext, entryCount, unconditionalWhereOrder);
            final RecordCursor baseCursor = base.getCursor(executionContext);
            if (!isFiltering) {
                return baseCursor;
            }
            final Record outerRecord = outerJoinSource.getOuterJoinRecord();
            if (outerRecord == null) {
                return baseCursor;
            }
            assert outerRecord instanceof RightOuterJoinRecord || outerRecord instanceof FullOuterJoinRecord;
            cursor.of(baseCursor, outerRecord);
            return cursor;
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

    @TestOnly
    public @Nullable NullExtensionProbeState getProbeState() {
        return probeState;
    }

    @Override
    public boolean hasNonNullTimestamp() {
        return base.hasNonNullTimestamp();
    }

    public boolean hasProbeState() {
        return probeState != null;
    }

    @Override
    public boolean isStableAcrossRewinds() {
        return base.isStableAcrossRewinds();
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    @Override
    public void toPlan(PlanSink sink) {
        if (unconditionalWhereOrder == Integer.MAX_VALUE && probeState != null) {
            sink.type("Conditional Null-Extension Filter");
            sink.meta("guard");
            probeState.guardsToPlan(entryCount, sink);
        } else {
            sink.type("Null-Extension Filter");
        }
        sink.child(base);
    }

    @Override
    protected void _close() {
        final RecordCursorFactory base = this.base;
        this.base = null;
        Throwable failure = Misc.freeBestEffort(null, cursor);
        if (probeState != null && ownedTo > ownedFrom) {
            failure = probeState.closeOwnedProbes(failure, ownedFrom, ownedTo);
        }
        failure = Misc.freeBestEffort(failure, base);
        CairoException.rethrowCleanupFailure(failure);
    }

    private static final class NullExtensionFilterRecordCursor implements NoRandomAccessRecordCursor {
        private RecordCursor baseCursor;
        private FullOuterJoinRecord fullRecord;
        private RightOuterJoinRecord rightRecord;

        @Override
        public void close() {
            final RecordCursor base = this.baseCursor;
            this.baseCursor = null;
            this.rightRecord = null;
            this.fullRecord = null;
            Misc.free(base);
        }

        @Override
        public void collectFrameMemoryPools(ObjList<PageFrameMemoryPool> out) {
            baseCursor.collectFrameMemoryPools(out);
        }

        @Override
        public void expectLimitedIteration() {
            baseCursor.expectLimitedIteration();
        }

        @Override
        public Record getRecord() {
            return baseCursor.getRecord();
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return baseCursor.getSymbolTable(columnIndex);
        }

        @Override
        public boolean hasNext() {
            if (rightRecord != null) {
                while (baseCursor.hasNext()) {
                    if (rightRecord.hasMaster()) {
                        return true;
                    }
                }
                return false;
            }
            while (baseCursor.hasNext()) {
                if (fullRecord.hasMaster()) {
                    return true;
                }
            }
            return false;
        }

        @Override
        public boolean isKnownEmpty() {
            return baseCursor.isKnownEmpty();
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return baseCursor.newSymbolTable(columnIndex);
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public long size() {
            return -1;
        }

        @Override
        public void toTop() {
            baseCursor.toTop();
        }

        private void of(RecordCursor baseCursor, Record outerRecord) {
            this.baseCursor = baseCursor;
            if (outerRecord instanceof RightOuterJoinRecord r) {
                this.rightRecord = r;
                this.fullRecord = null;
            } else {
                this.rightRecord = null;
                this.fullRecord = (FullOuterJoinRecord) outerRecord;
            }
        }
    }
}
