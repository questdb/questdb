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

package io.questdb.griffin.engine.join;

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.NoRandomAccessRecordCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

public class UnnestRecordCursorFactory extends AbstractRecordCursorFactory {
    private final ObjList<CharSequence> columnNames;
    private final boolean hasOrdinality;
    private RecordCursorFactory baseFactory;
    private UnnestRecordCursor cursor;
    private ObjList<Function> functions;
    private ObjList<UnnestSource> sources;

    public UnnestRecordCursorFactory(
            RecordMetadata metadata,
            RecordCursorFactory baseFactory,
            ObjList<Function> functions,
            ObjList<UnnestSource> sources,
            int columnSplit,
            boolean hasOrdinality,
            ObjList<CharSequence> columnNames
    ) {
        super(metadata);
        this.baseFactory = baseFactory;
        this.functions = functions;
        this.sources = sources;
        this.hasOrdinality = hasOrdinality;
        this.columnNames = columnNames;
        try {
            if (hasOrdinality) {
                sources.add(new OrdinalityUnnestSource());
            }
            this.cursor = new UnnestRecordCursor(columnSplit, functions, sources);
        } catch (Throwable th) {
            Misc.free(this, th);
            throw th;
        }
    }

    @Override
    public boolean followedOrderByAdvice() {
        return baseFactory.followedOrderByAdvice();
    }

    @Override
    public RecordCursor getCursor(
            SqlExecutionContext executionContext
    ) throws SqlException {
        final RecordCursor baseCursor = baseFactory.getCursor(executionContext);
        try {
            final MemoryTracker memoryTracker = executionContext.getMemoryTracker();
            for (int i = 0, n = sources.size(); i < n; i++) {
                sources.getQuick(i).setMemoryTracker(memoryTracker);
            }
            Function.init(functions, baseCursor, executionContext, null);
            cursor.of(
                    baseCursor,
                    executionContext.getCircuitBreaker()
            );
            return cursor;
        } catch (Throwable th) {
            Misc.free(baseCursor, th);
            Function.cursorClosedBestEffort(th, functions);
            clearSourcesBestEffort(th, sources);
            throw th;
        }
    }

    @Override
    public int getScanDirection() {
        return baseFactory.getScanDirection();
    }

    @Override
    public boolean isRewindRecomputing() {
        return baseFactory.isRewindRecomputing();
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Unnest");
        sink.attr("columns").val(columnNames);
        if (hasOrdinality) {
            sink.attr("ordinality").val(true);
        }
        sink.child(baseFactory);
    }

    // Wraps a single input without exposing it through getBaseFactory(), so the external-source
    // property is propagated explicitly. Guards against a null base during teardown.
    @Override
    public boolean usesExternalDataSource() {
        final RecordCursorFactory baseFactory = this.baseFactory;
        return baseFactory != null && baseFactory.usesExternalDataSource();
    }

    @Override
    protected void _close() {
        final RecordMetadata metadata = detachMetadata();
        final RecordCursorFactory baseFactory = this.baseFactory;
        this.baseFactory = null;
        final UnnestRecordCursor cursor = this.cursor;
        this.cursor = null;
        final ObjList<Function> functions = this.functions;
        this.functions = null;
        final ObjList<UnnestSource> sources = this.sources;
        this.sources = null;

        Throwable failure = Misc.freeIfCloseableBestEffort(null, metadata);
        failure = Misc.freeBestEffort(failure, cursor);
        failure = Misc.freeBestEffort(failure, baseFactory);
        failure = Misc.freeObjListBestEffort(failure, functions);
        failure = Misc.freeObjListIfCloseableBestEffort(failure, sources);
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * The rows UNNEST returns for the base row: one for each element of the longest array of the sources.
     */
    static int countSources(ObjList<UnnestSource> sources, Record baseRecord) {
        int maxArrayLen = 0;
        for (int i = 0, n = sources.size(); i < n; i++) {
            maxArrayLen = Math.max(maxArrayLen, sources.getQuick(i).count(baseRecord));
        }
        return maxArrayLen;
    }

    private static @Nullable Throwable clearSourcesBestEffort(@Nullable Throwable failure, ObjList<UnnestSource> sources) {
        for (int i = 0, n = sources.size(); i < n; i++) {
            try {
                sources.getQuick(i).clear();
            } catch (Throwable th) {
                if (failure == null) {
                    failure = th;
                } else if (failure != th) {
                    failure.addSuppressed(th);
                }
            }
        }
        return failure;
    }

    private static class UnnestRecordCursor implements NoRandomAccessRecordCursor {
        // getCursor() initializes the factory's functions, and close() releases their cursor state
        private final ObjList<Function> functions;
        private final UnnestRecord record;
        private final ObjList<UnnestSource> sources;
        private int arrayIndex;
        private RecordCursor baseCursor;
        private SqlExecutionCircuitBreaker circuitBreaker;
        private boolean isMasterPending;
        private int maxArrayLen;

        public UnnestRecordCursor(
                int columnSplit,
                ObjList<Function> functions,
                ObjList<UnnestSource> sources
        ) {
            this.functions = functions;
            this.sources = sources;
            this.record = new UnnestRecord(columnSplit, sources);
        }

        @Override
        public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
            if (!isMasterPending) {
                counter.add(maxArrayLen - arrayIndex);
                isMasterPending = true;
            }
            final Record baseRecord = baseCursor.getRecord();
            while (baseCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                counter.add(countSources(sources, baseRecord));
            }
        }

        @Override
        public void close() {
            if (baseCursor != null) {
                final RecordCursor baseCursor = this.baseCursor;
                this.baseCursor = null;
                Throwable failure = Misc.freeBestEffort(null, baseCursor);
                failure = Function.cursorClosedBestEffort(failure, functions);
                failure = clearSourcesBestEffort(failure, sources);
                CairoException.rethrowCleanupFailure(failure);
            }
        }

        @Override
        public void expectLimitedIteration() {
            // UNNEST reads its base as it returns rows and skips the rows of an empty array: the cap limits how
            // far the tasks of the base run ahead, never the rows it returns
            baseCursor.expectLimitedIteration();
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            if (columnIndex < record.getSplit()) {
                return baseCursor.getSymbolTable(columnIndex);
            }
            return null;
        }

        @Override
        public boolean hasNext() {
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            if ((isMasterPending || arrayIndex == maxArrayLen) && !nextMasterRow()) {
                return false;
            }
            record.setArrayIndex(arrayIndex);
            arrayIndex++;
            return true;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            if (columnIndex < record.getSplit()) {
                return baseCursor.newSymbolTable(columnIndex);
            }
            return null;
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public long remainingMasterRowCount() {
            // the arrays of the master rows left tell the rows they join, which reading those rows alone finds
            return baseCursor.remainingMasterRowCount() == 0 ? maxArrayLen - arrayIndex : -1;
        }

        @Override
        public long size() {
            return -1;
        }

        @Override
        public void skipRows(Counter rowCount, long maxRowsAfterSkip) {
            while (rowCount.get() > 0 && (!isMasterPending || nextMasterRow())) {
                final long skippedRowCount = Math.min(rowCount.get(), maxArrayLen - arrayIndex);
                rowCount.dec(skippedRowCount);
                arrayIndex += (int) skippedRowCount;
                isMasterPending = arrayIndex == maxArrayLen;
            }
        }

        @Override
        public void toTop() {
            baseCursor.toTop();
            isMasterPending = true;
            arrayIndex = 0;
            maxArrayLen = 0;
        }

        /**
         * Moves on to the first element of the next master row whose arrays hold one.
         */
        private boolean nextMasterRow() {
            isMasterPending = true;
            arrayIndex = 0;
            maxArrayLen = 0;
            final Record baseRecord = baseCursor.getRecord();
            while (baseCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                for (int i = 0, n = sources.size(); i < n; i++) {
                    maxArrayLen = Math.max(maxArrayLen, sources.getQuick(i).init(baseRecord));
                }
                if (maxArrayLen > 0) {
                    isMasterPending = false;
                    return true;
                }
            }
            return false;
        }

        void of(
                RecordCursor baseCursor,
                SqlExecutionCircuitBreaker circuitBreaker
        ) {
            this.baseCursor = baseCursor;
            this.circuitBreaker = circuitBreaker;
            this.isMasterPending = true;
            this.arrayIndex = 0;
            this.maxArrayLen = 0;
            Record baseRecord = baseCursor.getRecord();
            record.of(baseRecord);
        }
    }
}
