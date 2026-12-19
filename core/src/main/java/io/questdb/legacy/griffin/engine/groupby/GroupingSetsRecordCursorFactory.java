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

package io.questdb.legacy.griffin.engine.groupby;

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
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
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByAllocatorFactory;
import io.questdb.griffin.engine.groupby.GroupByFunctionsUpdater;
import io.questdb.griffin.engine.groupby.GroupByFunctionsUpdaterFactory;
import io.questdb.griffin.engine.groupby.GroupByRecordCursorFactory;
import io.questdb.griffin.engine.groupby.NullingRecord;
import io.questdb.griffin.engine.groupby.VirtualFunctionSkewedSymbolRecordCursor;
import io.questdb.legacy.cairo.sql.LegacyRecordCursorFactory;
import io.questdb.legacy.griffin.engine.functions.groupby.GroupingFunction;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.TestOnly;

/**
 * Executes GROUP BY with GROUPING SETS using a single-pass, N-map approach.
 * Scans the source data once and updates N aggregation maps (one per grouping
 * set) with different key projections.
 *
 * <p>All maps share the same key layout (union of all GROUP BY columns) and
 * the same value layout. For each grouping set, a {@link NullingRecord} wraps
 * the source record and returns NULL for columns not active in that set.
 * The standard {@link RecordSink} copies from this wrapped record, so the
 * map key has NULLs for inactive columns. Rows with different values for
 * inactive columns then hash to the same map entry, achieving correct
 * aggregation per grouping set.</p>
 */
public class GroupingSetsRecordCursorFactory extends AbstractRecordCursorFactory implements LegacyRecordCursorFactory {
    private RecordCursorFactory base;
    private GroupingSetsRecordCursor cursor;
    private ObjList<GroupByFunction> groupByFunctions;
    private ObjList<Function> keyFunctions;
    private ObjList<Function> recordFunctions;

    public GroupingSetsRecordCursorFactory(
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
            ObjList<IntList> groupingSets,
            IntList keyColumnIndices
    ) throws SqlException {
        super(groupByMetadata);
        try {
            this.base = base;
            this.groupByFunctions = groupByFunctions;
            this.keyFunctions = keyFunctions;
            this.recordFunctions = recordFunctions;

            int setCount = groupingSets.size();
            int totalKeyColumns = keyColumnIndices.size();

            // Copy raw key columns through the nulling record and virtual keys
            // through the original input record.
            RecordSink mapSink = RecordSinkFactory.getInstance(
                    configuration, asm, base.getMetadata(), listColumnFilter, null, null
            );
            RecordSink functionSink = keyFunctions.size() > 0 ? RecordSinkFactory.getInstance(
                    configuration, asm, base.getMetadata(), new ListColumnFilter(), keyFunctions, null
            ) : null;

            // Build per-set lists of base column indices to null out. For each
            // grouping set, columns NOT in its active list must return NULL.
            ObjList<IntList> nulledColumnsPerSet = new ObjList<>(setCount);
            for (int s = 0; s < setCount; s++) {
                IntList activeIndices = groupingSets.getQuick(s);
                IntList nulled = new IntList();
                for (int k = 0; k < totalKeyColumns; k++) {
                    if (!containsValue(activeIndices, k) && keyColumnIndices.getQuick(k) >= 0) {
                        nulled.add(keyColumnIndices.getQuick(k));
                    }
                }
                nulledColumnsPerSet.add(nulled);
            }

            // Find GROUPING() functions among the group-by functions.
            ObjList<GroupingFunction> groupingFunctions = new ObjList<>();
            for (int i = 0, n = groupByFunctions.size(); i < n; i++) {
                GroupByFunction f = groupByFunctions.getQuick(i);
                if (f instanceof GroupingFunction gf) {
                    groupingFunctions.add(gf);
                }
            }

            for (int i = 0, n = groupingFunctions.size(); i < n; i++) {
                groupingFunctions.getQuick(i).init(groupingSets, keyColumnIndices);
            }

            GroupByFunctionsUpdater updater = GroupByFunctionsUpdaterFactory.getInstance(asm, groupByFunctions);
            this.cursor = new GroupingSetsRecordCursor(
                    configuration,
                    recordFunctions,
                    groupByFunctions,
                    updater,
                    keyTypes,
                    valueTypes,
                    mapSink,
                    functionSink,
                    nulledColumnsPerSet,
                    groupingFunctions,
                    setCount,
                    totalKeyColumns
            );
        } catch (Throwable e) {
            Misc.free(this, e);
            throw e;
        }
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return base;
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        final RecordCursor baseCursor = base.getCursor(executionContext);
        try {
            Function.init(recordFunctions, baseCursor, executionContext, null);
        } catch (Throwable th) {
            baseCursor.close();
            throw th;
        }

        try {
            cursor.of(baseCursor, executionContext);
            return cursor;
        } catch (Throwable th) {
            cursor.close();
            throw th;
        }
    }

    /**
     * Returns how many grouping sets roll every key up, as the {@code ()} of ROLLUP does. Each of
     * them yields a row even when the input holds none.
     */
    @TestOnly
    public int getGrandTotalSetCount() {
        int count = 0;
        for (int s = 0; s < cursor.setCount; s++) {
            if (cursor.isGrandTotalSet(s)) {
                count++;
            }
        }
        return count;
    }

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
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("GroupBy");
        sink.meta("vectorized").val(false);
        sink.attr("groupingSets").val(true);
        sink.optAttr("keys", GroupByRecordCursorFactory.getKeys(recordFunctions, getMetadata()));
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
        final GroupingSetsRecordCursor cursor = this.cursor;
        this.cursor = null;
        this.groupByFunctions = null; // groupByFunctions are included in recordFunctions
        final ObjList<Function> keyFunctions = this.keyFunctions;
        this.keyFunctions = null;
        final ObjList<Function> recordFunctions = this.recordFunctions;
        this.recordFunctions = null;

        Throwable cleanupFailure = Misc.freeObjListBestEffort(null, recordFunctions);
        cleanupFailure = Misc.freeObjListBestEffort(cleanupFailure, keyFunctions);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, base);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, cursor);
        CairoException.rethrowCleanupFailure(cleanupFailure);
    }

    // O(N) linear scan, called only during construction (not on the data path).
    // N is the number of active key columns per set (small in practice).
    private static boolean containsValue(IntList list, int value) {
        for (int i = 0, n = list.size(); i < n; i++) {
            if (list.getQuick(i) == value) {
                return true;
            }
        }
        return false;
    }

    /**
     * Cursor that iterates N aggregation maps sequentially. Each map corresponds
     * to one grouping set. Within each map, rows are iterated normally. When
     * one map is exhausted, the cursor advances to the next map.
     */
    private class GroupingSetsRecordCursor extends VirtualFunctionSkewedSymbolRecordCursor {
        private final GroupByAllocator allocator;
        private final ObjList<Map> dataMaps;
        private final RecordSink functionSink;
        private final GroupByFunctionsUpdater groupByFunctionsUpdater;
        private final ObjList<GroupingFunction> groupingFunctions;
        private final RecordSink mapSink;
        private final ObjList<IntList> nulledColumnsPerSet;
        private final ObjList<NullingRecord> nullingRecords;
        private final int keyColumnCount;
        private final int setCount;
        private SqlExecutionCircuitBreaker circuitBreaker;
        private int currentSetIndex;
        private boolean isDataMapBuilt;
        private boolean isOpen;
        private long rowId;

        public GroupingSetsRecordCursor(
                CairoConfiguration configuration,
                ObjList<Function> functions,
                ObjList<GroupByFunction> groupByFunctions,
                GroupByFunctionsUpdater groupByFunctionsUpdater,
                @Transient @NotNull ArrayColumnTypes keyTypes,
                @Transient @NotNull ArrayColumnTypes valueTypes,
                RecordSink mapSink,
                RecordSink functionSink,
                ObjList<IntList> nulledColumnsPerSet,
                ObjList<GroupingFunction> groupingFunctions,
                int setCount,
                int keyColumnCount
        ) {
            super(functions, false);
            try {
                this.groupByFunctionsUpdater = groupByFunctionsUpdater;
                this.groupingFunctions = groupingFunctions;
                this.mapSink = mapSink;
                this.functionSink = functionSink;
                this.nulledColumnsPerSet = nulledColumnsPerSet;
                this.setCount = setCount;
                this.keyColumnCount = keyColumnCount;

                // One map per grouping set. Maps start with a small initial
                // capacity and grow lazily during the scan, so the upfront
                // allocation cost is modest for typical set counts (< 20).
                this.dataMaps = new ObjList<>(setCount);
                for (int i = 0; i < setCount; i++) {
                    dataMaps.add(MapFactory.createUnorderedMap(configuration, keyTypes, valueTypes, true, false));
                }

                // Pre-allocate NullingRecord wrappers (one per set)
                this.nullingRecords = new ObjList<>(setCount);
                for (int i = 0; i < setCount; i++) {
                    nullingRecords.add(new NullingRecord());
                }

                this.allocator = GroupByAllocatorFactory.createAllocator(configuration, false);
                GroupByUtils.setAllocator(groupByFunctions, allocator);
                this.isOpen = false;
            } catch (Throwable th) {
                close();
                throw th;
            }
        }

        @Override
        public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
            buildMapConditionally();
            if (baseCursor != null) {
                baseCursor.calculateSize(circuitBreaker, counter);
            }
            for (int i = currentSetIndex + 1; i < setCount; i++) {
                counter.add(dataMaps.getQuick(i).size());
            }
            currentSetIndex = setCount;
        }

        @Override
        public void close() {
            if (isOpen) {
                isOpen = false;
                for (int i = 0, n = dataMaps.size(); i < n; i++) {
                    Misc.free(dataMaps.getQuick(i));
                }
                Misc.free(allocator);
                Misc.clearObjList(groupByFunctions);
                super.close();
            }
        }

        @Override
        public boolean hasNext() {
            buildMapConditionally();
            if (baseCursor != null && baseCursor.hasNext()) {
                return true;
            }
            // Advance to next map
            while (++currentSetIndex < setCount) {
                of(dataMaps.getQuick(currentSetIndex).getCursor());
                if (baseCursor.hasNext()) {
                    return true;
                }
            }
            return false;
        }

        public void of(RecordCursor managedCursor, SqlExecutionContext executionContext) throws SqlException {
            this.managedCursor = managedCursor;
            // Clear baseCursor to prevent stale state if buildDataMaps() throws
            // (e.g. circuit breaker). Without this, close() could see a baseCursor
            // from a previous execution cycle.
            this.baseCursor = null;
            if (!isOpen) {
                isOpen = true;
                final MemoryTracker memoryTracker = executionContext.getMemoryTracker();
                for (int i = 0; i < setCount; i++) {
                    final Map dataMap = dataMaps.getQuick(i);
                    dataMap.setMemoryTracker(memoryTracker);
                    dataMap.reopen();
                }
                allocator.setMemoryTracker(memoryTracker);
                allocator.reopen();
            }
            this.circuitBreaker = executionContext.getCircuitBreaker();
            Function.init(keyFunctions, managedCursor, executionContext, null);
            isDataMapBuilt = false;
            currentSetIndex = -1;
            rowId = 0;
        }

        @Override
        public long preComputedStateSize() {
            return isDataMapBuilt ? 1 : 0;
        }

        @Override
        public long size() {
            buildMapConditionally();
            long total = 0;
            for (int i = 0; i < setCount; i++) {
                total += dataMaps.getQuick(i).size();
            }
            return total;
        }

        @Override
        public long sizeEstimate() {
            if (!isDataMapBuilt) {
                return -1;
            }
            long total = 0;
            for (int i = 0; i < setCount; i++) {
                total += dataMaps.getQuick(i).size();
            }
            return total;
        }

        @Override
        public void toTop() {
            currentSetIndex = 0;
            of(dataMaps.getQuick(0).getCursor());
            rowId = 0;
        }

        /**
         * Scans the source data once and populates all N maps. For each input
         * row, wraps it in a NullingRecord per grouping set and updates the
         * corresponding map. This is the single-pass core of GROUPING SETS.
         *
         * <p>Before updating each set's map, setCurrentSet(s) is called on all
         * GROUPING() functions so that computeFirst() stores the correct
         * bitmask in the map value for that set.</p>
         */
        private void buildDataMaps() {
            final Record baseRecord = managedCursor.getRecord();
            // Initialize NullingRecords with the base record
            for (int s = 0; s < setCount; s++) {
                nullingRecords.getQuick(s).of(baseRecord, nulledColumnsPerSet.getQuick(s));
            }

            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
            while (managedCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                for (int s = 0; s < setCount; s++) {
                    // Set the current grouping set index so GROUPING() functions
                    // store the correct bitmask when computeFirst() is called.
                    updateGroupingFunctions(s);
                    final MapKey key = dataMaps.getQuick(s).withKey();
                    // The NullingRecord returns NULL for inactive columns,
                    // so the map key has NULLs for non-grouped columns.
                    mapSink.copy(nullingRecords.getQuick(s), key);
                    if (functionSink != null) {
                        // Prefix expressions keep their original inputs even when
                        // another grouping key rolls up a column they reference. They
                        // give the same value in every set, yet each set's key evaluates
                        // them again: keys interleave plain and expression columns, so
                        // reusing one evaluation would need a typed per-row copy of each
                        // value. Only expression keys pay it, once per set, next to the
                        // hash and aggregate update that every set pays anyway.
                        functionSink.copy(baseRecord, key);
                    }
                    MapValue value = key.createValue();
                    if (value.isNew()) {
                        groupByFunctionsUpdater.updateNew(value, baseRecord, rowId);
                    } else {
                        groupByFunctionsUpdater.updateExisting(value, baseRecord, rowId);
                    }
                }
                rowId++;
            }
            for (int s = 0; s < setCount; s++) {
                final Map dataMap = dataMaps.getQuick(s);
                if (dataMap.size() == 0 && isGrandTotalSet(s)) {
                    final MapKey key = dataMap.withKey();
                    mapSink.copy(nullingRecords.getQuick(s), key);
                    final MapValue value = key.createValue();
                    if (value.isNew()) {
                        groupByFunctionsUpdater.updateEmpty(value);
                        updateGroupingFunctions(s);
                        for (int i = 0, n = groupingFunctions.size(); i < n; i++) {
                            groupingFunctions.getQuick(i).computeFirst(value, nullingRecords.getQuick(s), rowId);
                        }
                    }
                }
            }
            // Start iteration from first map
            currentSetIndex = 0;
            of(dataMaps.getQuick(0).getCursor());
            isDataMapBuilt = true;
        }

        private void buildMapConditionally() {
            if (!isDataMapBuilt) {
                buildDataMaps();
            }
        }

        private boolean isGrandTotalSet(int setIndex) {
            return nulledColumnsPerSet.getQuick(setIndex).size() == keyColumnCount;
        }

        private void updateGroupingFunctions(int setIndex) {
            for (int i = 0, n = groupingFunctions.size(); i < n; i++) {
                groupingFunctions.getQuick(i).setCurrentSet(setIndex);
            }
        }
    }
}
