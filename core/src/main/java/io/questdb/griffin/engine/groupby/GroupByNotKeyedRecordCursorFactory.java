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

package io.questdb.griffin.engine.groupby;

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.NoRandomAccessRecordCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.cairo.sql.VirtualRecordNoRowid;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.SharedCursorHandover;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

public class GroupByNotKeyedRecordCursorFactory extends AbstractRecordCursorFactory {
    private RecordCursorFactory base;
    private GroupByNotKeyedRecordCursor cursor;
    private ObjList<GroupByFunction> groupByFunctions;
    private @Nullable ObjList<ObjList<Function>> sharedRecordFunctions;
    private SimpleMapValue value;
    private final VirtualRecord virtualRecordA;
    private ObjList<GroupByNotKeyedSharedCursor> sharedCursors;

    public GroupByNotKeyedRecordCursorFactory(
            @Transient @NotNull BytecodeAssembler asm,
            CairoConfiguration configuration,
            RecordCursorFactory base,
            RecordMetadata groupByMetadata,
            ObjList<GroupByFunction> groupByFunctions,
            int valueCount,
            @Nullable ObjList<ObjList<Function>> sharedRecordFunctions
    ) {
        super(groupByMetadata);
        this.base = base;
        this.groupByFunctions = groupByFunctions;
        this.sharedRecordFunctions = sharedRecordFunctions;
        try {
            this.value = new SimpleMapValue(valueCount);
            this.virtualRecordA = new VirtualRecordNoRowid(groupByFunctions);
            this.virtualRecordA.of(value);

            final GroupByFunctionsUpdater updater = GroupByFunctionsUpdaterFactory.getInstance(asm, groupByFunctions);
            boolean earlyExitSupported = GroupByUtils.isEarlyExitSupported(groupByFunctions);

            if (earlyExitSupported) {
                this.cursor = new EarlyExitGroupByNotKeyedRecordCursor(configuration, groupByFunctions, updater);
            } else {
                this.cursor = new GroupByNotKeyedRecordCursor(configuration, groupByFunctions, updater);
            }
        } catch (Throwable e) {
            Misc.free(this, e);
            throw e;
        }
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return base;
    }

    // Stable iff every aggregate (which may evaluate arbitrary argument expressions, for example
    // max(rnd_timestamp(...))) and the base are stable.
    @Override
    public boolean isNonDeterministic() {
        for (int i = 0, n = groupByFunctions.size(); i < n; i++) {
            if (groupByFunctions.getQuick(i).isNonDeterministic()) {
                return true;
            }
        }
        return base.isNonDeterministic();
    }

    @Override
    public boolean isLegacyStableWithinExecution() {
        for (int i = 0, n = groupByFunctions.size(); i < n; i++) {
            if (!groupByFunctions.getQuick(i).isStableWithinExecution()) {
                return false;
            }
        }
        return base.isLegacyStableWithinExecution();
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        if (cursor.handover.acquirePrimary()) {
            cursor.toTop();
            return cursor;
        }
        try {
            return openCursor(executionContext);
        } catch (Throwable th) {
            cursor.handover.abortPrimary();
            throw th;
        }
    }

    @Override
    public RecordCursor getSharedCursor(SqlExecutionContext executionContext, int sharedId) throws SqlException {
        final ObjList<ObjList<Function>> sharedRecordFunctions = this.sharedRecordFunctions;
        if (sharedRecordFunctions == null) {
            throw new UnsupportedOperationException();
        }
        assert sharedId > 0;
        if (sharedCursors == null) {
            sharedCursors = new ObjList<>();
        }
        final int idx = sharedId - 1;
        assert idx < sharedRecordFunctions.size();
        final ObjList<Function> sharedFunctions = sharedRecordFunctions.getQuick(idx);
        GroupByNotKeyedSharedCursor shared = sharedCursors.getQuiet(idx);
        if (shared == null) {
            shared = new GroupByNotKeyedSharedCursor(cursor, sharedFunctions, value);
            sharedCursors.extendAndSet(idx, shared);
        }
        assert !shared.isOpen;
        // A shared consumer on the build side of a hash join opens before the primary cursor. The owner group-by
        // functions must initialize before any consumer's clones, exactly once per query: stateful functions inside
        // aggregate arguments, such as cursor comparisons caching a scalar sub-query result, run their initialization
        // in the owner and every consumer inherits that state. The consumer therefore opens the primary, which
        // getCursor then shares until all consumers close.
        final boolean alreadyOpen = cursor.handover.acquireShared();
        if (!alreadyOpen) {
            try {
                openCursor(executionContext);
            } catch (Throwable th) {
                if (cursor.handover.releaseShared()) {
                    cursor.closeUnderlyingBestEffort(th);
                }
                throw th;
            }
        }
        try {
            // donate the owner state to the consumer's aligned clones before they initialize
            assert groupByFunctions.size() == sharedFunctions.size();
            for (int i = 0, n = groupByFunctions.size(); i < n; i++) {
                groupByFunctions.getQuick(i).offerStateTo(sharedFunctions.getQuick(i));
            }
            shared.of(cursor.baseCursor, executionContext);
            return shared;
        } catch (Throwable th) {
            Misc.clearObjListBestEffort(th, sharedFunctions);
            Function.cursorClosedBestEffort(th, sharedFunctions);
            if (cursor.handover.releaseShared()) {
                cursor.closeUnderlyingBestEffort(th);
            }
            throw th;
        }
    }

    /**
     * Returns true when this factory builds an early-exit non-keyed group-by
     * cursor, i.e. one that stops scanning the base cursor as soon as the
     * aggregate value is final (see {@link EarlyExitGroupByNotKeyedRecordCursor}).
     * That happens for aggregates such as {@code count_distinct} over a constant
     * or over a fully-enumerated symbol column, where reading further rows cannot
     * change the result.
     */
    public boolean isEarlyExitSupported() {
        return cursor instanceof EarlyExitGroupByNotKeyedRecordCursor;
    }

    // The cursor computes its one row once and emits it again on a rewind.
    @Override
    public boolean isRewindRecomputing() {
        return false;
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    @Override
    public boolean supportsSharedCursors() {
        return sharedRecordFunctions != null;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("GroupBy");
        sink.meta("vectorized").val(false);
        sink.optAttr("values", groupByFunctions, true);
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
        final GroupByNotKeyedRecordCursor cursor = this.cursor;
        this.cursor = null;
        final ObjList<GroupByFunction> groupByFunctions = this.groupByFunctions;
        this.groupByFunctions = null;
        final ObjList<GroupByNotKeyedSharedCursor> sharedCursors = this.sharedCursors;
        this.sharedCursors = null;
        final ObjList<ObjList<Function>> sharedRecordFunctions = this.sharedRecordFunctions;
        this.sharedRecordFunctions = null;
        final SimpleMapValue value = this.value;
        this.value = null;

        Throwable cleanupFailure = Misc.freeObjListBestEffort(null, sharedCursors);
        if (cursor != null) {
            cleanupFailure = cursor.forceCloseBestEffort(cleanupFailure);
        }
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, value);
        cleanupFailure = Misc.freeObjListBestEffort(cleanupFailure, groupByFunctions);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, base);
        cleanupFailure = GroupByRecordCursorFactory.freeSharedRecordFunctionsBestEffort(
                cleanupFailure,
                sharedRecordFunctions
        );
        CairoException.rethrowCleanupFailure(cleanupFailure);
    }

    private RecordCursor openCursor(SqlExecutionContext executionContext) throws SqlException {
        final RecordCursor baseCursor = base.getCursor(executionContext);
        try {
            return cursor.of(baseCursor, executionContext);
        } catch (Throwable th) {
            cursor.closeUnderlyingBestEffort(th);
            throw th;
        }
    }

    private static class GroupByNotKeyedSharedCursor implements NoRandomAccessRecordCursor {
        private final ObjList<Function> groupByFunctions;
        private final GroupByNotKeyedRecordCursor primaryCursor;
        private final VirtualRecord record;
        private boolean isExhausted;
        private boolean isOpen;

        GroupByNotKeyedSharedCursor(GroupByNotKeyedRecordCursor cursor, ObjList<Function> functions, SimpleMapValue value) {
            this.primaryCursor = cursor;
            this.groupByFunctions = functions;
            this.record = new VirtualRecordNoRowid(functions);
            this.record.of(value);
        }

        @Override
        public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
            if (!isExhausted) {
                counter.inc();
                isExhausted = true;
            }
        }

        @Override
        public void close() {
            if (!isOpen) {
                return;
            }
            isOpen = false;
            Throwable failure = Misc.clearObjListBestEffort(null, groupByFunctions);
            failure = Function.cursorClosedBestEffort(failure, groupByFunctions);
            if (primaryCursor.handover.releaseShared()) {
                failure = primaryCursor.closeUnderlyingBestEffort(failure);
            }
            CairoException.rethrowCleanupFailure(failure);
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return (SymbolTable) groupByFunctions.getQuick(columnIndex);
        }

        @Override
        public boolean hasNext() {
            if (isExhausted) {
                return false;
            }
            primaryCursor.buildValueConditionally();
            isExhausted = true;
            return true;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return ((SymbolFunction) groupByFunctions.getQuick(columnIndex)).newSymbolTable();
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public long size() {
            return 1;
        }

        @Override
        public void toTop() {
            isExhausted = false;
            GroupByUtils.toTop(groupByFunctions);
        }

        void of(RecordCursor baseCursor, SqlExecutionContext executionContext) throws SqlException {
            Function.init(groupByFunctions, baseCursor, executionContext, null);
            isExhausted = false;
            isOpen = true;
        }

    }

    private class EarlyExitGroupByNotKeyedRecordCursor extends GroupByNotKeyedRecordCursor {

        public EarlyExitGroupByNotKeyedRecordCursor(
                CairoConfiguration configuration,
                ObjList<GroupByFunction> groupByFunctions,
                GroupByFunctionsUpdater groupByFunctionsUpdater
        ) {
            super(configuration, groupByFunctions, groupByFunctionsUpdater);
        }

        @Override
        public boolean earlyExit() {
            boolean earlyExit = true;
            for (int i = 0, n = groupByFunctions.size(); i < n; i++) {
                earlyExit &= groupByFunctions.getQuick(i).earlyExit(value);
            }
            return earlyExit;
        }
    }

    private class GroupByNotKeyedRecordCursor implements NoRandomAccessRecordCursor {
        protected final ObjList<GroupByFunction> groupByFunctions;
        private final GroupByAllocator allocator;
        private final GroupByFunctionsUpdater groupByFunctionsUpdater;
        private final SharedCursorHandover handover = new SharedCursorHandover();
        // hold on to reference of base cursor here
        // because we use it as symbol table source for the functions
        private RecordCursor baseCursor;
        private SqlExecutionCircuitBreaker circuitBreaker;
        private boolean isExhausted;
        private boolean isOpen;
        private boolean isValueBuilt;

        public GroupByNotKeyedRecordCursor(
                CairoConfiguration configuration,
                ObjList<GroupByFunction> groupByFunctions,
                GroupByFunctionsUpdater groupByFunctionsUpdater
        ) {
            this.groupByFunctions = groupByFunctions;
            this.groupByFunctionsUpdater = groupByFunctionsUpdater;
            // Lazy variant: the allocator's chunk index is not allocated until the
            // first cursor's of() binds a MemoryTracker and calls reopen(), keeping
            // per-query alloc/free accounting symmetric from the very first cursor.
            this.allocator = GroupByAllocatorFactory.createAllocator(configuration, false);
            GroupByUtils.setAllocator(groupByFunctions, allocator);
        }

        @Override
        public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
            if (!isExhausted) {
                counter.inc();
                isExhausted = true;
            }
        }

        @Override
        public void close() {
            if (handover.releasePrimary()) {
                closeUnderlying();
            }
        }

        void closeUnderlying() {
            CairoException.rethrowCleanupFailure(closeUnderlyingBestEffort(null));
        }

        @Nullable Throwable closeUnderlyingBestEffort(@Nullable Throwable failure) {
            if (isOpen) {
                isOpen = false;
                isValueBuilt = false;
                final RecordCursor baseCursor = this.baseCursor;
                this.baseCursor = null;
                failure = Misc.freeBestEffort(failure, baseCursor);
                failure = Misc.freeBestEffort(failure, allocator);
                failure = Misc.clearObjListBestEffort(failure, groupByFunctions);
                failure = Function.cursorClosedBestEffort(failure, groupByFunctions);
            }
            return failure;
        }

        @Nullable Throwable forceCloseBestEffort(@Nullable Throwable failure) {
            handover.clear();
            return closeUnderlyingBestEffort(failure);
        }

        public boolean earlyExit() {
            return false; // no early exit support here
        }

        @Override
        public Record getRecord() {
            return virtualRecordA;
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return (SymbolTable) groupByFunctions.getQuick(columnIndex);
        }

        @Override
        public boolean hasNext() {
            if (isExhausted) {
                return false;
            }
            buildValueConditionally();
            isExhausted = true;
            return true;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return ((SymbolFunction) groupByFunctions.getQuick(columnIndex)).newSymbolTable();
        }

        public RecordCursor of(RecordCursor baseCursor, SqlExecutionContext executionContext) throws SqlException {
            this.baseCursor = baseCursor;
            this.isOpen = true;
            this.isExhausted = false;
            this.isValueBuilt = false;
            this.circuitBreaker = executionContext.getCircuitBreaker();
            allocator.setMemoryTracker(executionContext.getMemoryTracker());
            allocator.reopen();
            Function.init(groupByFunctions, baseCursor, executionContext, null);
            return this;
        }

        @Override
        public long preComputedStateSize() {
            return RecordCursor.fromBool(isValueBuilt);
        }

        @Override
        public long size() {
            return 1;
        }

        @Override
        public void toTop() {
            isExhausted = false;
        }

        void buildValueConditionally() {
            if (!isValueBuilt) {
                // Consult the breaker before aggregating, so an empty base scan (which only calls
                // updateEmpty below, never the row loop) still observes cancellation.
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
                final Record baseRecord = baseCursor.getRecord();
                if (baseCursor.hasNext()) {
                    long rowId = 0;
                    groupByFunctionsUpdater.updateNew(value, baseRecord, rowId++);
                    while (baseCursor.hasNext()) {
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        groupByFunctionsUpdater.updateExisting(value, baseRecord, rowId++);
                        if (earlyExit()) {
                            break;
                        }
                    }
                } else {
                    groupByFunctionsUpdater.updateEmpty(value);
                }
                isValueBuilt = true;
            }
        }
    }
}
