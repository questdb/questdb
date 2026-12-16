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
import io.questdb.cairo.sql.PageFrameMemoryPool;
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
    // who holds the owner state that a shared cursor opened, created with the first shared cursor
    private SharedCursorOwnership sharedCursorOwnership;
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
        try {
            this.value = new SimpleMapValue(valueCount);
            this.base = base;
            this.groupByFunctions = groupByFunctions;
            this.sharedRecordFunctions = sharedRecordFunctions;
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
    public boolean isStableAcrossRewinds() {
        return RecordCursorFactory.areFunctionsStableWithinExecution(groupByFunctions) && base.isStableAcrossRewinds();
    }

    @Override
    public boolean isStableWithinExecution() {
        for (int i = 0, n = groupByFunctions.size(); i < n; i++) {
            if (!groupByFunctions.getQuick(i).isStableWithinExecution()) {
                return false;
            }
        }
        return base.isStableWithinExecution();
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        if (sharedCursorOwnership != null && sharedCursorOwnership.claimPrimary()) {
            // A shared consumer opened before this primary in the current execution and already
            // opened the owner state (and may already have built the aggregate value). Hand it over as is.
            cursor.toTop();
            return cursor;
        }
        openOwner(executionContext);
        if (sharedCursorOwnership != null) {
            sharedCursorOwnership.markPrimaryOpen();
        }
        return cursor;
    }

    @Override
    public RecordCursor getSharedCursor(SqlExecutionContext executionContext, int sharedId) throws SqlException {
        final ObjList<ObjList<Function>> sharedRecordFunctions = this.sharedRecordFunctions;
        if (sharedRecordFunctions == null) {
            throw new UnsupportedOperationException();
        }
        final boolean isOwnerOpenedHere = cursor.baseCursor == null;
        if (sharedCursors == null) {
            sharedCursors = new ObjList<>();
            sharedCursorOwnership = new SharedCursorOwnership(cursor, !isOwnerOpenedHere);
        }
        int idx = sharedId - 1;
        GroupByNotKeyedSharedCursor shared = sharedCursors.getQuiet(idx);
        if (shared == null) {
            assert idx < sharedRecordFunctions.size();
            shared = new GroupByNotKeyedSharedCursor(cursor, sharedRecordFunctions.getQuick(idx), value, sharedCursorOwnership.newHolder());
            sharedCursors.extendAndSet(idx, shared);
        }
        // The owner group-by functions must initialize before any shared consumer's clones,
        // regardless of open order: stateful functions inside aggregate arguments - such as
        // cursor comparisons caching a scalar sub-query result - run their expensive and
        // potentially nondeterministic initialization exactly once per query, in the owner,
        // and every consumer inherits that state. Shared consumers can open first (they sit
        // on the build side of the enclosing join), so open the owner here when the primary
        // has not; the primary getCursor claims it without re-running cursor.of().
        if (isOwnerOpenedHere) {
            openOwner(executionContext);
        }
        try {
            GroupByUtils.initSharedFunctions(groupByFunctions, sharedRecordFunctions.getQuick(idx), cursor.baseCursor, executionContext);
        } catch (Throwable e) {
            if (isOwnerOpenedHere) {
                // This call opened the owner state, and no primary holds it yet; release it
                // under the current per-query tracker so the next execution starts clean.
                Misc.free(cursor, e);
            }
            throw e;
        }
        shared.of();
        return shared;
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
        if (sharedCursorOwnership != null) {
            sharedCursorOwnership.clear();
        }

        Throwable cleanupFailure = Misc.freeBestEffort(null, value);
        cleanupFailure = Misc.freeObjListBestEffort(cleanupFailure, groupByFunctions);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, base);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, cursor);
        cleanupFailure = GroupByRecordCursorFactory.freeSharedRecordFunctionsBestEffort(
                cleanupFailure,
                sharedRecordFunctions
        );
        // Shared cursors hold no native memory; primary state freed above covers it.
        Misc.clear(sharedCursors);
        CairoException.rethrowCleanupFailure(cleanupFailure);
    }

    private void openOwner(SqlExecutionContext executionContext) throws SqlException {
        final RecordCursor baseCursor = base.getCursor(executionContext);
        try {
            cursor.of(baseCursor, executionContext);
        } catch (Throwable th) {
            cursor.close();
            throw th;
        }
    }

    private static class GroupByNotKeyedSharedCursor implements NoRandomAccessRecordCursor {
        private final ObjList<Function> groupByFunctions;
        private final SharedCursorOwnership.Holder ownerHolder;
        private final GroupByNotKeyedRecordCursor primaryCursor;
        private final VirtualRecord record;
        private boolean isExhausted;

        GroupByNotKeyedSharedCursor(
                GroupByNotKeyedRecordCursor cursor,
                ObjList<Function> functions,
                SimpleMapValue value,
                SharedCursorOwnership.Holder ownerHolder
        ) {
            this.ownerHolder = ownerHolder;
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
            GroupByUtils.closeSharedCursor(null, groupByFunctions, ownerHolder);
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
            GroupByUtils.toTopSharedFunctions(groupByFunctions);
        }

        void of() {
            isExhausted = false;
            ownerHolder.hold();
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
        private final GroupByAllocator allocator;
        private final GroupByFunctionsUpdater groupByFunctionsUpdater;
        // hold on to reference of base cursor here
        // because we use it as symbol table source for the functions
        private RecordCursor baseCursor;
        private SqlExecutionCircuitBreaker circuitBreaker;
        private boolean isExhausted;
        private boolean isValueBuilt;

        public GroupByNotKeyedRecordCursor(
                CairoConfiguration configuration,
                ObjList<GroupByFunction> groupByFunctions,
                GroupByFunctionsUpdater groupByFunctionsUpdater
        ) {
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
            if (sharedCursorOwnership != null && !sharedCursorOwnership.releasePrimary()) {
                return;
            }
            final RecordCursor base = baseCursor;
            baseCursor = null;
            Throwable cleanupFailure = Misc.freeBestEffort(null, base);
            cleanupFailure = Misc.freeBestEffort(cleanupFailure, allocator);
            Misc.clearObjList(groupByFunctions);
            // the factory's _close() frees and nulls the functions before it closes this cursor
            cleanupFailure = Function.cursorClosedBestEffort(cleanupFailure, groupByFunctions);
            CairoException.rethrowCleanupFailure(cleanupFailure);
        }

        @Override
        public void collectFrameMemoryPools(ObjList<PageFrameMemoryPool> out) {
            baseCursor.collectFrameMemoryPools(out);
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
