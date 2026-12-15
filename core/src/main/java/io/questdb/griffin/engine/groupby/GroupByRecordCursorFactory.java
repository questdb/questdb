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
import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapRecordCursor;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.AbstractVirtualFunctionRecordCursor;
import io.questdb.griffin.engine.SharedCursorHandover;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.DirectLongLongSortedList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

public class GroupByRecordCursorFactory extends AbstractRecordCursorFactory {
    private RecordCursorFactory base;
    private GroupByRecordCursor cursor;
    private ObjList<GroupByFunction> groupByFunctions;
    private ObjList<Function> keyFunctions;
    // this sink is used to copy recordKeyMap keys to dataMap
    private final RecordSink mapSink;
    private ObjList<Function> recordFunctions;
    private @Nullable ObjList<ObjList<Function>> sharedRecordFunctions;
    private ObjList<GroupBySharedCursor> sharedCursors;

    public GroupByRecordCursorFactory(
            @Transient @NotNull BytecodeAssembler asm,
            CairoConfiguration configuration,
            RecordCursorFactory base,
            @Transient @NotNull ListColumnFilter listColumnFilter,
            @Transient @NotNull ArrayColumnTypes keyTypes,
            @Transient @NotNull ArrayColumnTypes valueTypes,
            RecordMetadata groupByMetadata,
            ObjList<GroupByFunction> groupByFunctions,
            ObjList<Function> keyFunctions,
            ObjList<Function> recordFunctions,
            @Nullable ObjList<ObjList<Function>> sharedRecordFunctions
    ) {
        super(groupByMetadata);
        try {
            this.base = base;
            this.groupByFunctions = groupByFunctions;
            this.keyFunctions = keyFunctions;
            this.recordFunctions = recordFunctions;
            this.sharedRecordFunctions = sharedRecordFunctions;
            // sink will be storing record columns to map key
            this.mapSink = RecordSinkFactory.getInstance(configuration, asm, base.getMetadata(), listColumnFilter, keyFunctions, null);
            final GroupByFunctionsUpdater updater = GroupByFunctionsUpdaterFactory.getInstance(asm, groupByFunctions);
            this.cursor = new GroupByRecordCursor(configuration, recordFunctions, groupByFunctions, keyFunctions, updater, keyTypes, valueTypes);
        } catch (Throwable e) {
            Misc.free(this, e);
            throw e;
        }
    }

    public static void freeSharedRecordFunctions(@Nullable ObjList<ObjList<Function>> sharedRecordFunctions) {
        CairoException.rethrowCleanupFailure(freeSharedRecordFunctionsBestEffort(null, sharedRecordFunctions));
    }

    public static Throwable freeSharedRecordFunctionsBestEffort(
            Throwable cleanupFailure,
            @Nullable ObjList<ObjList<Function>> sharedRecordFunctions
    ) {
        if (sharedRecordFunctions != null) {
            for (int i = 0, n = sharedRecordFunctions.size(); i < n; i++) {
                final ObjList<Function> functions = sharedRecordFunctions.getQuick(i);
                sharedRecordFunctions.setQuick(i, null);
                cleanupFailure = Misc.freeObjListBestEffort(cleanupFailure, functions);
            }
        }
        return cleanupFailure;
    }

    public static ObjList<String> getKeys(ObjList<Function> recordFunctions, RecordMetadata metadata) {
        ObjList<String> keyFuncs = null;
        for (int i = 0, n = recordFunctions.size(); i < n; i++) {
            if (!(recordFunctions.get(i) instanceof GroupByFunction)) {
                if (keyFuncs == null) {
                    keyFuncs = new ObjList<>();
                }
                keyFuncs.add(metadata.getColumnName(i));
            }
        }
        return keyFuncs;
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return base;
    }

    // Stable iff every key function and aggregate (either may evaluate arbitrary expressions,
    // for example rnd_timestamp(...) as a group key) and the base are stable.
    @Override
    public boolean isNonDeterministic() {
        for (int i = 0, n = keyFunctions.size(); i < n; i++) {
            if (keyFunctions.getQuick(i).isNonDeterministic()) {
                return true;
            }
        }
        for (int i = 0, n = groupByFunctions.size(); i < n; i++) {
            if (groupByFunctions.getQuick(i).isNonDeterministic()) {
                return true;
            }
        }
        return base.isNonDeterministic();
    }

    @Override
    public boolean isStableAcrossRewinds() {
        return RecordCursorFactory.areFunctionsStableWithinExecution(keyFunctions)
                && RecordCursorFactory.areFunctionsStableWithinExecution(groupByFunctions)
                && RecordCursorFactory.areFunctionsStableWithinExecution(recordFunctions)
                && base.isStableAcrossRewinds();
    }

    @Override
    public boolean isLegacyStableWithinExecution() {
        for (int i = 0, n = keyFunctions.size(); i < n; i++) {
            if (!keyFunctions.getQuick(i).isStableWithinExecution()) {
                return false;
            }
        }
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
        GroupBySharedCursor shared = sharedCursors.getQuiet(idx);
        final ObjList<Function> sharedFunctions = sharedRecordFunctions.getQuick(idx);
        if (shared == null) {
            shared = new GroupBySharedCursor(cursor, sharedFunctions);
            sharedCursors.extendAndSet(idx, shared);
        }
        assert !shared.isOpen;
        // A shared consumer on the build side of a hash join opens before the primary cursor and reads its
        // symbol tables as it opens; getCursor then shares the open primary until all consumers close.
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
            GroupByUtils.initSharedFunctions(recordFunctions, sharedFunctions, cursor.managedCursor, executionContext);
            shared.of(cursor.dataMap);
            return shared;
        } catch (Throwable th) {
            if (cursor.handover.releaseShared()) {
                cursor.closeUnderlyingBestEffort(th);
            }
            throw th;
        }
    }

    @Override
    public boolean recordCursorSupportsLongTopK(int columnIndex) {
        final int columnType = getMetadata().getColumnType(columnIndex);
        return columnType == ColumnType.LONG || ColumnType.isTimestamp(columnType);
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return true;
    }

    @Override
    public boolean supportsSharedCursors() {
        return sharedRecordFunctions != null;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("GroupBy");
        sink.meta("vectorized").val(false);
        sink.optAttr("keys", getKeys(recordFunctions, getMetadata()));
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
        final GroupByRecordCursor cursor = this.cursor;
        this.cursor = null;
        this.groupByFunctions = null; // groupByFunctions are included in recordFunctions
        final ObjList<Function> keyFunctions = this.keyFunctions;
        this.keyFunctions = null;
        final ObjList<Function> recordFunctions = this.recordFunctions;
        this.recordFunctions = null;
        final ObjList<GroupBySharedCursor> sharedCursors = this.sharedCursors;
        this.sharedCursors = null;
        final ObjList<ObjList<Function>> sharedRecordFunctions = this.sharedRecordFunctions;
        this.sharedRecordFunctions = null;

        Throwable cleanupFailure = Misc.freeObjListBestEffort(null, sharedCursors);
        if (cursor != null) {
            cleanupFailure = cursor.forceCloseBestEffort(cleanupFailure);
        }
        cleanupFailure = Misc.freeObjListBestEffort(cleanupFailure, recordFunctions);
        cleanupFailure = Misc.freeObjListBestEffort(cleanupFailure, keyFunctions);
        cleanupFailure = freeSharedRecordFunctionsBestEffort(cleanupFailure, sharedRecordFunctions);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, base);
        CairoException.rethrowCleanupFailure(cleanupFailure);
    }

    private RecordCursor openCursor(SqlExecutionContext executionContext) throws SqlException {
        final RecordCursor baseCursor = base.getCursor(executionContext);
        try {
            // init all record functions for this cursor, in case functions require metadata and/or symbol tables
            Function.init(recordFunctions, baseCursor, executionContext, null);
        } catch (Throwable th) {
            Function.cursorClosedBestEffort(th, recordFunctions);
            Misc.free(baseCursor, th);
            throw th;
        }

        try {
            cursor.of(baseCursor, executionContext);
            return cursor;
        } catch (Throwable th) {
            cursor.closeUnderlyingBestEffort(th);
            throw th;
        }
    }

    private static class GroupBySharedCursor extends AbstractVirtualFunctionRecordCursor {
        private final GroupByRecordCursor primaryCursor;
        private MapRecordCursor cachedMapCursor;
        private Map dataMap;
        private boolean isOpen;

        GroupBySharedCursor(GroupByRecordCursor cursor, ObjList<Function> functions) {
            super(functions, true);
            this.primaryCursor = cursor;
        }

        @Override
        public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
            buildMapConditionally();
            baseCursor.calculateSize(circuitBreaker, counter);
        }

        @Override
        public void close() {
            if (!isOpen) {
                return;
            }
            isOpen = false;
            final RecordCursor mapCursor = this.baseCursor;
            this.baseCursor = null;
            Throwable failure = Misc.freeBestEffort(null, mapCursor);
            failure = GroupByUtils.closeSharedFunctions(failure, getFunctions());
            if (primaryCursor.handover.releaseShared()) {
                failure = primaryCursor.closeUnderlyingBestEffort(failure);
            }
            CairoException.rethrowCleanupFailure(failure);
        }

        @Override
        public boolean hasNext() {
            buildMapConditionally();
            return super.hasNext();
        }

        @Override
        public void longTopK(DirectLongLongSortedList list, int columnIndex) {
            buildMapConditionally();
            ((MapRecordCursor) baseCursor).longTopK(list, getFunctions().getQuick(columnIndex));
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public void toTop() {
            if (baseCursor != null) {
                baseCursor.toTop();
                GroupByUtils.toTopSharedFunctions(getFunctions());
            }
        }

        private void buildMapConditionally() {
            if (baseCursor == null) {
                primaryCursor.buildMapConditionally();
                if (cachedMapCursor != null) {
                    dataMap.initCursor(cachedMapCursor);
                } else {
                    cachedMapCursor = dataMap.newCursor();
                }
                of(cachedMapCursor);
            }
        }

        void of(Map dataMap) {
            this.dataMap = dataMap;
            this.isOpen = true;
        }
    }

    private class GroupByRecordCursor extends VirtualFunctionSkewedSymbolRecordCursor {
        private final GroupByAllocator allocator;
        private final Map dataMap;
        private final ObjList<GroupByFunction> groupByFunctions;
        private final GroupByFunctionsUpdater groupByFunctionsUpdater;
        private final SharedCursorHandover handover = new SharedCursorHandover();
        private final ObjList<Function> keyFunctions;
        private SqlExecutionCircuitBreaker circuitBreaker;
        private boolean isDataMapBuilt;
        private boolean isOpen;
        private long rowId;

        public GroupByRecordCursor(
                CairoConfiguration configuration,
                ObjList<Function> functions,
                ObjList<GroupByFunction> groupByFunctions,
                ObjList<Function> keyFunctions,
                GroupByFunctionsUpdater groupByFunctionsUpdater,
                @Transient @NotNull ArrayColumnTypes keyTypes,
                @Transient @NotNull ArrayColumnTypes valueTypes
        ) {
            super(functions);
            Map dataMap = null;
            GroupByAllocator allocator = null;
            try {
                // Lazy variant: the map skeleton is constructed but the native heap and
                // hash directory are not allocated until the first cursor's of() binds a
                // MemoryTracker and calls reopen(). This keeps malloc/free symmetric on
                // the per-query counter from the very first cursor.
                dataMap = MapFactory.createUnorderedMap(configuration, keyTypes, valueTypes, true, false);
                // Lazy variant: the allocator's chunk index is not allocated until the
                // first cursor's of() binds a MemoryTracker and calls reopen(), keeping
                // per-query alloc/free accounting symmetric from the very first cursor.
                allocator = GroupByAllocatorFactory.createAllocator(configuration, false);
                GroupByUtils.setAllocator(groupByFunctions, allocator);
                this.dataMap = dataMap;
                this.groupByFunctions = groupByFunctions;
                this.groupByFunctionsUpdater = groupByFunctionsUpdater;
                this.keyFunctions = keyFunctions;
                this.allocator = allocator;
                this.isOpen = false;
            } catch (Throwable th) {
                Misc.free(dataMap, th);
                Misc.free(allocator, th);
                throw th;
            }
        }

        @Override
        public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
            buildMapConditionally();
            baseCursor.calculateSize(circuitBreaker, counter);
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
                isDataMapBuilt = false;
                failure = Misc.freeBestEffort(failure, dataMap);
                failure = Misc.freeBestEffort(failure, allocator);
                failure = Misc.clearObjListBestEffort(failure, groupByFunctions);
                final RecordCursor mapCursor = this.baseCursor;
                this.baseCursor = null;
                failure = Misc.freeBestEffort(failure, mapCursor);
                failure = Function.cursorClosedBestEffort(failure, getFunctions());
                final RecordCursor base = this.managedCursor;
                this.managedCursor = null;
                failure = Misc.freeBestEffort(failure, base);
                failure = Function.cursorClosedBestEffort(failure, keyFunctions);
            }
            return failure;
        }

        @Nullable Throwable forceCloseBestEffort(@Nullable Throwable failure) {
            handover.clear();
            return closeUnderlyingBestEffort(failure);
        }

        @Override
        public boolean hasNext() {
            buildMapConditionally();
            return super.hasNext();
        }

        @Override
        public void longTopK(DirectLongLongSortedList list, int columnIndex) {
            buildMapConditionally();
            ((MapRecordCursor) baseCursor).longTopK(list, recordFunctions.getQuick(columnIndex));
        }

        public void of(RecordCursor managedCursor, SqlExecutionContext executionContext) throws SqlException {
            this.managedCursor = managedCursor;
            if (!isOpen) {
                isOpen = true;
                final MemoryTracker memoryTracker = executionContext.getMemoryTracker();
                dataMap.setMemoryTracker(memoryTracker);
                dataMap.reopen();
                allocator.setMemoryTracker(memoryTracker);
                allocator.reopen();
            }
            this.circuitBreaker = executionContext.getCircuitBreaker();
            Function.init(keyFunctions, managedCursor, executionContext, null);
            isDataMapBuilt = false;
            rowId = 0;
        }

        @Override
        public long preComputedStateSize() {
            return isDataMapBuilt ? 1 : 0;
        }

        @Override
        public void toTop() {
            super.toTop();
            rowId = 0;
        }

        private void buildDataMap() {
            final Record baseRecord = managedCursor.getRecord();
            // Consult the breaker before the build loop, so an empty base scan still observes cancellation.
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
            while (managedCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                final MapKey key = dataMap.withKey();
                mapSink.copy(baseRecord, key);
                MapValue value = key.createValue();
                if (value.isNew()) {
                    groupByFunctionsUpdater.updateNew(value, baseRecord, rowId++);
                } else {
                    groupByFunctionsUpdater.updateExisting(value, baseRecord, rowId++);
                }
            }
            super.of(dataMap.getCursor());
            isDataMapBuilt = true;
        }

        private void buildMapConditionally() {
            if (!isDataMapBuilt) {
                buildDataMap();
            }
        }
    }
}
