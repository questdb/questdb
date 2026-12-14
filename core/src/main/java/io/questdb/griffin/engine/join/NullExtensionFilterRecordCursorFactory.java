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

package io.questdb.griffin.engine.join;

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
import io.questdb.griffin.engine.table.ConditionalScanFilterRecordCursorFactory;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * Drops rows that an intermediate master-nulling join (RIGHT or FULL OUTER) NULL-extended when an
 * upstream conditional scan filter is active for the current execution.
 * <p>
 * When a table ahead of an intermediate master-nulling join filters its scan conditionally, that
 * join finds fewer matches and NULL-extends the master side on additional right-side rows, which a
 * later join referencing an earlier table would otherwise match on {@code NULL = NULL}. Instead of
 * re-compiling and re-evaluating all upstream WHERE predicates after every intermediate join, this
 * factory delegates runtime guard evaluation to a level-shared {@link NullExtensionProbeState}
 * (evaluating each upstream guard at most once per execution, aborting if any potentially-throwing
 * upstream predicate throws a non-fatal exception, and using OR semantics across surviving guards;
 * or filtering unconditionally when {@code probeState == null}) and skips rows where
 * {@link OuterJoinRecordSource#getOuterJoinRecord()} reports {@code !hasMaster()} in O(1).
 * <p>
 * The upstream {@link ConditionalScanFilterRecordCursorFactory} instances inside {@code probeState}
 * are owned by {@code base} and are never closed by this factory. Pruned throwing probes in
 * {@code [ownedPrunedFrom, ownedPrunedTo)} are owned and closed exclusively by this factory.
 */
public final class NullExtensionFilterRecordCursorFactory extends AbstractRecordCursorFactory {
    private final NullExtensionFilterRecordCursor cursor = new NullExtensionFilterRecordCursor();
    private final int guardCount;
    private final boolean isUnconditional;
    private final OuterJoinRecordSource outerJoinSource;
    private final int ownedPrunedFrom;
    private final int ownedPrunedTo;
    private final @Nullable NullExtensionProbeState probeState;
    private final int prunedCount;
    private RecordCursorFactory base;

    public NullExtensionFilterRecordCursorFactory(
            @NotNull RecordCursorFactory base,
            @NotNull OuterJoinRecordSource outerJoinSource
    ) {
        this(base, outerJoinSource, null, 0, 0, true, 0, 0);
    }

    public NullExtensionFilterRecordCursorFactory(
            @NotNull RecordCursorFactory base,
            @NotNull OuterJoinRecordSource outerJoinSource,
            @Nullable NullExtensionProbeState probeState,
            int guardCount,
            int prunedCount,
            boolean isUnconditional,
            int ownedPrunedFrom,
            int ownedPrunedTo
    ) {
        super(base.getMetadata());
        assert probeState != null ? (isUnconditional || guardCount > 0) : (isUnconditional && guardCount == 0 && prunedCount == 0 && ownedPrunedFrom == ownedPrunedTo);
        assert ownedPrunedFrom >= 0 && ownedPrunedTo >= ownedPrunedFrom;
        this.base = base;
        this.outerJoinSource = outerJoinSource;
        this.probeState = probeState;
        this.guardCount = guardCount;
        this.prunedCount = prunedCount;
        this.isUnconditional = isUnconditional;
        this.ownedPrunedFrom = ownedPrunedFrom;
        this.ownedPrunedTo = ownedPrunedTo;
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
            final boolean isFiltering = probeState.shouldFilter(executionContext, guardCount, prunedCount, isUnconditional);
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

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    @Override
    public void toPlan(PlanSink sink) {
        if (!isUnconditional && probeState != null) {
            sink.type("Conditional Null-Extension Filter");
            sink.meta("guard");
            for (int i = 0; i < guardCount; i++) {
                if (i > 0) {
                    sink.val(" or ");
                }
                final ConditionalScanFilterRecordCursorFactory guard = probeState.getGuard(i);
                sink.val(guard.getProbeFilter(), guard);
            }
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
        if (probeState != null && ownedPrunedTo > ownedPrunedFrom) {
            failure = probeState.closePrunedProbes(failure, ownedPrunedFrom, ownedPrunedTo);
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
        @TestOnly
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
