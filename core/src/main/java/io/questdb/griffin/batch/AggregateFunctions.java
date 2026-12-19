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

package io.questdb.griffin.batch;

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnFilter;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.map.MapValueMergeFunction;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.codegen.AggregateFactoryGenerator;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.groupby.GroupingFunction;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByAllocatorFactory;
import io.questdb.griffin.engine.groupby.GroupByFunctionsUpdater;
import io.questdb.griffin.engine.groupby.GroupByFunctionsUpdaterFactory;
import io.questdb.griffin.engine.groupby.SimpleMapValue;
import io.questdb.griffin.engine.groupby.GroupByUtils;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.DirectIntList;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The aggregate functions of one consumer, which it borrows, through their life in each execution: the allocator
 * their groups take memory from, the updater that calls all of them for a row, and which of them an open initialized,
 * which the release clears and tells that their cursor closed. An {@link AggregateState} and a {@link BatchWindowJoin}
 * hold their functions this way.
 */
final class AggregateFunctions {
    private final GroupByAllocator allocator;
    private final ObjList<GroupByFunction> functions;
    private final GroupByFunctionsUpdater updater;
    private int initialized;

    AggregateFunctions(CairoConfiguration configuration, BytecodeAssembler asm, ObjList<GroupByFunction> functions) {
        this(configuration, GroupByFunctionsUpdaterFactory.getInstanceClass(asm, functions.size()), functions);
    }

    /**
     * {@code updaterClass}: the updater generated for as many functions, see
     * {@link GroupByFunctionsUpdaterFactory#getInstanceClass}.
     */
    AggregateFunctions(CairoConfiguration configuration, Class<? extends GroupByFunctionsUpdater> updaterClass, ObjList<GroupByFunction> functions) {
        this.functions = functions;
        this.updater = GroupByFunctionsUpdaterFactory.getInstance(updaterClass, functions);
        this.allocator = GroupByAllocatorFactory.createAllocator(configuration, false);
        GroupByUtils.setAllocator(functions, allocator);
    }

    /**
     * Checks each function whose call might wait, including functions that read a lazy input that can wait.
     */
    static void requireRestartable(ObjList<FunctionExpression> calls, ObjList<GroupByFunction> functions, boolean isOverLazyChain) throws SqlException {
        for (int i = 0, n = calls.size(); i < n; i++) {
            final FunctionExpression call = calls.getQuick(i);
            final boolean isInterrupted = isOverLazyChain ? readsValues(call) : SqlExecutionRequirements.requiresLiveWalProgress(call);
            if (isInterrupted && !functions.getQuick(i).isRestartable()) {
                throw SqlException.$(call.getPosition(), "batch engine does not support aggregates that cannot repeat a call that waits yet");
            }
        }
    }

    static void update(GroupByFunctionsUpdater updater, MapValue value, Record record, long rowId) {
        if (value.isNew()) {
            updater.updateNew(value, record, rowId);
        } else {
            updater.updateExisting(value, record, rowId);
        }
    }

    void aggregate(GroupStore.KeyedGroups groups, AggregateState state, BatchView input, int rowLo, int rowHi, long rowIdLo,
                   @Nullable DirectIntList newKeys) {
        final BatchRecord record = state.getRecord();
        final GroupByFunctionsUpdater updater = this.updater;
        int row = rowLo;
        try {
            for (; row < rowHi; row++) {
                aggregateRow(groups, record, updater, row, state.rowId(input, rowIdLo, row), newKeys);
            }
        } catch (RuntimeException e) {
            groups.setFailedRow(row);
            throw e;
        }
    }

    void aggregateGlobal(MapValue value, AggregateState state, BatchView input, int rowLo, int rowHi, long rowIdLo) {
        final BatchRecord record = state.getRecord();
        final GroupByFunctionsUpdater updater = this.updater;
        int row = rowLo;
        if (row < rowHi && value.isNew()) {
            record.setRow(row);
            updater.updateNew(value, record, state.rowId(input, rowIdLo, row));
            value.setNew(false);
            row++;
        }
        for (; row < rowHi; row++) {
            record.setRow(row);
            updater.updateExisting(value, record, state.rowId(input, rowIdLo, row));
        }
    }

    /**
     * Adds {@code count} rows to the group through the batch routines of the functions, whose arguments are
     * at {@code addresses}, see {@link GroupByFunction#computeBatch}.
     */
    void aggregateBatch(SimpleMapValue value, long[] addresses, int count, long rowIdLo) {
        final ObjList<GroupByFunction> functions = this.functions;
        if (count > 0) {
            if (value.isNew()) {
                updater.updateEmpty(value);
                value.setNew(false);
            }
            for (int i = 0, n = functions.size(); i < n; i++) {
                functions.getQuick(i).computeBatch(value, addresses[i], count, rowIdLo);
            }
        }
    }

    /**
     * Adds {@code rowCount} rows to the group of an open store, without reading them, through functions that
     * aggregate a batch of rows from their count alone; functions that are all row counts take the count.
     */
    void aggregateRows(MapValue value, long rowCount, boolean isRowCount) {
        assert value.isNew();
        updater.updateEmpty(value);
        value.setNew(false);
        if (isRowCount) {
            for (int i = 0, n = functions.size(); i < n; i++) {
                functions.getQuick(i).setLong(value, rowCount);
            }
            return;
        }
        for (long rowIdLo = 0; rowIdLo < rowCount; ) {
            final int batchRowCount = (int) Math.min(rowCount - rowIdLo, Integer.MAX_VALUE);
            for (int i = 0, n = functions.size(); i < n; i++) {
                functions.getQuick(i).computeBatch(value, 0, batchRowCount, rowIdLo);
            }
            rowIdLo += batchRowCount;
        }
    }

    void aggregateSharded(GroupStore.KeyedGroups groups, AggregateState state, BatchView input, BatchPartialAggregate partial, DirectIntList newKeys) {
        final BatchRecord record = state.getRecord();
        final GroupByFunctionsUpdater updater = this.updater;
        for (int row = 0; row < input.getRowCount(); row++) {
            record.setRow(row);
            final MapValue value = groups.shardGroup(partial, record);
            if (value.isNew()) {
                newKeys.add(row);
            }
            update(updater, value, record, state.rowId(input, 0, row));
        }
    }

    ObjList<GroupByFunction> getFunctions() {
        return functions;
    }

    MapValueMergeFunction getMerger() {
        return updater;
    }

    void mergeGlobal(MapValue value, MapValue other, boolean isCountOnly) {
        if (isCountOnly) {
            for (int i = 0, n = functions.size(); i < n; i++) {
                final int index = functions.getQuick(i).getValueIndex();
                value.addLong(index, other.getLong(index));
            }
        } else {
            updater.merge(value, other);
        }
    }

    void updateEmpty(MapValue value) {
        updater.updateEmpty(value);
    }

    /** A saved update can resume partway through a row. Each new window reuses the preceding window's state. */
    void updateWindow(MapValue value, Record record, long rowId, boolean hasRows, boolean hasAggregate, @Nullable AggregateUpdate saved) {
        if (saved != null) {
            saved.update(value, record, rowId, hasRows ? AggregateUpdate.Mode.NEXT
                    : hasAggregate ? AggregateUpdate.Mode.RETAINED : AggregateUpdate.Mode.FIRST);
        } else if (hasRows) {
            updater.updateExisting(value, record, rowId);
        } else if (hasAggregate) {
            updater.updateRetained(value, record, rowId);
        } else {
            updater.updateNew(value, record, rowId);
        }
    }

    /**
     * Opens the allocator and initializes the functions in order; a function whose initialization fails counts as
     * initialized. An open that a wait interrupted runs again from the first function.
     */
    void open(SymbolTableSource symbols, SqlExecutionContext executionContext) throws SqlException {
        allocator.setMemoryTracker(executionContext.getMemoryTracker());
        allocator.reopen();
        for (int i = 0, n = functions.size(); i < n; i++) {
            initialized = i + 1;
            functions.getQuick(i).init(symbols, executionContext);
        }
    }

    /**
     * Frees the groups' memory, then clears the initialized functions and tells them that their cursor closed, keeping
     * {@code failure} primary; the functions open again for the next execution.
     */
    @Nullable Throwable release(@Nullable Throwable failure) {
        failure = Misc.freeBestEffort(failure, allocator);
        for (int i = 0; i < initialized; i++) {
            failure = Misc.clearBestEffort(failure, functions.getQuick(i));
        }
        failure = Function.cursorClosed(failure, functions, initialized);
        initialized = 0;
        return failure;
    }

    private static void aggregateRow(GroupStore.KeyedGroups groups, BatchRecord record, GroupByFunctionsUpdater updater, int row, long rowId,
                                     @Nullable DirectIntList newKeys) {
        record.setRow(row);
        final MapValue value = groups.group(0, record);
        if (newKeys != null && value.isNew()) {
            newKeys.add(row);
        }
        update(updater, value, record, rowId);
    }

    private static boolean readsValues(FunctionExpression call) {
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            if ((call.argumentAt(i).getFunctionFlags() & BoundExpression.CONSTANT) == 0) {
                return true;
            }
        }
        return false;
    }

    /** The grouping-set store that tells legacy GROUPING() functions which set their group belongs to. */
    static final class GroupingSets extends GroupStore.GroupingSetGroups {
        private final ObjList<GroupingFunction> functions;

        GroupingSets(CairoConfiguration configuration, BytecodeAssembler asm, RecordMetadata input, ColumnFilter keys, ArrayColumnTypes keyTypes,
                     ArrayColumnTypes valueTypes, ObjList<Function> keyFunctions, ObjList<IntList> nulledColumns, ObjList<GroupingFunction> functions) {
            super(configuration, asm, input, keys, keyTypes, valueTypes, keyFunctions, nulledColumns, null);
            this.functions = functions;
        }

        static ObjList<GroupingFunction> prepare(AggregatePlan plan, ObjList<GroupByFunction> aggregates) {
            AggregateFactoryGenerator.setGroupingArgumentKeys(plan, aggregates);
            final ObjList<GroupingFunction> functions = new ObjList<>();
            for (int i = 0, n = aggregates.size(); i < n; i++) {
                if (aggregates.getQuick(i) instanceof GroupingFunction grouping) {
                    grouping.init(plan.getGroupingSets());
                    functions.add(grouping);
                }
            }
            return functions;
        }

        @Override
        void aggregate(AggregateState state, BatchView input, int rowLo, int rowHi, long rowIdLo, @Nullable DirectIntList newKeys) {
            final BatchRecord record = state.getRecord();
            final GroupByFunctionsUpdater updater = state.getFunctionUpdates().updater;
            for (int row = rowLo; row < rowHi; row++) {
                record.setRow(row);
                for (int set = 0, n = getSetCount(); set < n; set++) {
                    update(updater, group(set, record), record, state.rowId(input, rowIdLo, row));
                }
            }
        }

        @Override
        MapValue group(int set, Record row) {
            select(set);
            return super.group(set, row);
        }

        @Override
        void initializeEmpty(AggregateState state, int set, MapValue value, Record row) {
            super.initializeEmpty(state, set, value, row);
            select(set);
            for (int i = 0, n = functions.size(); i < n; i++) {
                functions.getQuick(i).computeFirst(value, row, 0);
            }
        }

        private void select(int set) {
            for (int i = 0, n = functions.size(); i < n; i++) {
                functions.getQuick(i).setCurrentSet(set);
            }
        }
    }
}
