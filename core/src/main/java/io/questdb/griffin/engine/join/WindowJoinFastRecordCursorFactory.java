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
import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.NoRandomAccessRecordCursor;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.TimeFrameCursor;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByAllocatorFactory;
import io.questdb.griffin.engine.groupby.GroupByColumnSink;
import io.questdb.griffin.engine.groupby.GroupByFunctionsUpdater;
import io.questdb.griffin.engine.groupby.GroupByFunctionsUpdaterFactory;
import io.questdb.griffin.engine.groupby.GroupByLongList;
import io.questdb.griffin.engine.groupby.GroupByUtils;
import io.questdb.griffin.engine.groupby.SimpleMapValue;
import io.questdb.griffin.engine.table.SelectedRecord;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.DirectIntIntHashMap;
import io.questdb.std.DirectIntMultiLongHashMap;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Rows;
import io.questdb.std.Transient;
import io.questdb.std.Vect;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import static io.questdb.griffin.engine.join.AbstractAsOfJoinFastRecordCursor.scaleTimestamp;
import static io.questdb.griffin.engine.join.AsyncWindowJoinAtom.findFunctionWithSameArg;
import static io.questdb.griffin.engine.join.AsyncWindowJoinFastAtom.*;
import static io.questdb.griffin.engine.join.AsyncWindowJoinFastRecordCursorFactory.findPrevailingForMasterRow;
import static io.questdb.griffin.engine.join.AsyncWindowJoinRecordCursorFactory.addSaturating;
import static io.questdb.griffin.engine.join.AsyncWindowJoinRecordCursorFactory.subtractSaturating;

/**
 * Single-threaded WINDOW JOIN factory with symbol-based join key optimization.
 * <p>
 * Iterates over the master cursor and joins against the slave table via time frame
 * cursor. Requires an equality condition on symbol columns between master and slave tables.
 *
 * @see AsyncWindowJoinFastRecordCursorFactory for the multi-threaded variant
 */
public class WindowJoinFastRecordCursorFactory extends AbstractRecordCursorFactory {
    /**
     * {@code lastSlaveTimestamp} value that marks the per-symbol index complete: the index scan ran
     * out of slave rows, so the index holds every slave row from its lower bound onwards.
     * <p>
     * Master rows arrive in timestamp order, so the window's lower bound only moves forward: once
     * the slave is exhausted, no later master row can want a row the index doesn't already hold.
     * Parking the last indexed timestamp at {@link Long#MAX_VALUE} keeps the rebuild gate shut for
     * the rest of the scan. Without it every master row whose window reaches past the last slave
     * row - {@code windowHi} worth of them - rebuilds the index over its whole window and finds
     * nothing new.
     * <p>
     * All four {@code hasNext()} index scans establish completeness the same way, so the rules live
     * here rather than four times over. A scan seeds the flag from {@code isFrameCursorExhausted()}
     * straight after {@code findRowLo()}: that lookup walks past the last frame only when it finds no
     * row at all, so the flag stays false whenever the scan below actually runs, and the scan then has
     * the final say. A scan ends for one of two reasons and only the first completes the index - the
     * slave ran out of rows, or the next frame merely starts past the lookahead horizon (see
     * {@link #indexLookaheadHi(long)}), which says nothing about the rows beyond it.
     * <p>
     * When the index is NOT complete, the four scans credit the horizon they SEARCHED rather than the
     * last row they happened to find. Both are upper bounds on what the index holds, but a slave gap
     * wider than the lookahead margin leaves the last indexed row far below the horizon, and
     * crediting it re-fires the gate on every following master row for a re-scan that finds nothing
     * new. Crediting the horizon is sound because a scan consumed every slave row up to it: it stops
     * on the first row past the horizon, on a frame that opens past the horizon, or on a
     * {@code findRowLo()} that found nothing in the whole interval. The master is ascending and the
     * window bounds are constant here (a dynamic window never reaches this factory), so a later
     * row's lower bound only moves up, staying inside the range the index already covers - and the
     * aggregation re-filters the index against each master row's own window regardless.
     * <p>
     * The pre-scan {@code lastSlaveTimestamp = Long.MIN_VALUE} therefore has one remaining reader:
     * a circuit breaker firing mid-scan leaves the partial index credited nothing, so the next call
     * rebuilds instead of trusting a horizon the scan never reached.
     */
    private static final long INDEX_COMPLETE = Long.MAX_VALUE;
    // Index lookahead multiplier. Defines the size of the time interval used to build per-symbol
    // in-memory index with row ids/timestamps to be used by aggregation. Aimed to improve performance
    // for the dense master row timestamps case by not having to rebuild the index for each unique
    // master timestamp.
    private static final int INDEX_LOOKAHEAD = 2;
    private static final int INITIAL_COLUMN_SINK_CAPACITY = 64;
    private static final int INITIAL_LIST_CAPACITY = 16;
    private final boolean includePrevailing;
    private final long indexLookaheadMargin;
    private final int masterSymbolIndex;
    private final int slaveSymbolIndex;
    private final boolean vectorized;
    private final long windowHi;
    private final long windowLo;
    private AbstractWindowJoinFastRecordCursor cursor;
    private ObjList<GroupByFunction> groupByFunctions;
    private Function joinFilter;
    private JoinRecordMetadata joinMetadata;
    private RecordCursorFactory masterFactory;
    private RecordCursorFactory slaveFactory;
    private SimpleMapValue value;

    public WindowJoinFastRecordCursorFactory(
            @Transient @NotNull BytecodeAssembler asm,
            CairoConfiguration configuration,
            @NotNull RecordMetadata metadata,
            @NotNull JoinRecordMetadata joinMetadata,
            @NotNull RecordCursorFactory masterFactory,
            @NotNull RecordCursorFactory slaveFactory,
            @Nullable IntList columnIndex,
            boolean includePrevailing,
            long windowLo,
            long windowHi,
            @NotNull ObjList<GroupByFunction> groupByFunctions,
            @NotNull ArrayColumnTypes columnTypes,
            int slaveSymbolIndex,
            int masterSymbolIndex,
            @Nullable Function joinFilter,
            boolean vectorized
    ) {
        super(metadata);
        try {
            this.masterFactory = masterFactory;
            this.slaveFactory = slaveFactory;
            this.joinMetadata = joinMetadata;
            this.joinFilter = joinFilter;
            // Adopted here, before the first statement that can throw: the cursor only clears this
            // list (Mutable.clear(), not close()), so _close() is its sole release point and the
            // generator has already nulled its own reference. GroupByFunctionsUpdaterFactory below
            // can throw, and so can the assert.
            this.groupByFunctions = groupByFunctions;
            // Checked after the adopting assignment above, not at the top of the constructor: the
            // generator transfers ownership of the join filter before it calls this, and the catch
            // below frees the FIELD, so an -ea failure any earlier leaks it.
            assert slaveFactory.supportsTimeFrameCursor();
            this.includePrevailing = includePrevailing;
            this.windowLo = windowLo;
            this.windowHi = windowHi;
            this.indexLookaheadMargin = indexLookaheadMargin(windowLo, windowHi);
            this.value = new SimpleMapValue(columnTypes.getColumnCount());
            final int columnSplit = masterFactory.getMetadata().getColumnCount();
            var masterMetadata = masterFactory.getMetadata();
            var slaveMetadata = slaveFactory.getMetadata();
            this.vectorized = vectorized;

            final GroupByFunctionsUpdater groupByFunctionsUpdater = GroupByFunctionsUpdaterFactory.getInstance(asm, groupByFunctions);
            if (vectorized) {
                var groupByCount = groupByFunctions.size();
                var groupByFunctionToColumnIndex = new IntList(groupByCount);
                ObjList<Function> groupByFunctionArgs = new ObjList<>(groupByCount);
                IntList groupByFunctionTypes = new IntList(groupByCount);
                for (int i = 0; i < groupByCount; i++) {
                    var func = groupByFunctions.getQuick(i);
                    var funcArg = func.getComputeBatchArg();
                    var funcArgType = ColumnType.tagOf(func.getComputeBatchArgType());
                    int index = findFunctionWithSameArg(groupByFunctionArgs, groupByFunctionTypes, funcArg, funcArgType);
                    if (index == -1) {
                        groupByFunctionArgs.add(funcArg);
                        groupByFunctionTypes.add(funcArgType);
                        groupByFunctionToColumnIndex.add(groupByFunctionArgs.size() - 1);
                    } else {
                        groupByFunctionToColumnIndex.add(index);
                    }
                }

                this.cursor = new WindowJoinFastVectRecordCursor(
                        configuration,
                        columnIndex,
                        columnSplit,
                        masterMetadata.getTimestampIndex(),
                        slaveMetadata.getTimestampIndex(),
                        masterMetadata.getTimestampType(),
                        slaveMetadata.getTimestampType(),
                        groupByFunctions,
                        groupByFunctionsUpdater,
                        value,
                        2 + groupByFunctionArgs.size(),
                        groupByFunctionArgs,
                        groupByFunctionTypes,
                        groupByFunctionToColumnIndex
                );
            } else {
                if (includePrevailing) {
                    if (joinFilter != null) {
                        this.cursor = new WindowJoinWithPrevailingAndJoinFilterFastRecordCursor(
                                configuration,
                                columnIndex,
                                columnSplit,
                                masterMetadata.getTimestampIndex(),
                                slaveMetadata.getTimestampIndex(),
                                masterMetadata.getTimestampType(),
                                slaveMetadata.getTimestampType(),
                                groupByFunctions,
                                groupByFunctionsUpdater,
                                value,
                                3
                        );
                    } else {
                        this.cursor = new WindowJoinWithPrevailingFastRecordCursor(
                                configuration,
                                columnIndex,
                                columnSplit,
                                masterMetadata.getTimestampIndex(),
                                slaveMetadata.getTimestampIndex(),
                                masterMetadata.getTimestampType(),
                                slaveMetadata.getTimestampType(),
                                groupByFunctions,
                                groupByFunctionsUpdater,
                                value,
                                3
                        );
                    }
                } else {
                    this.cursor = new WindowJoinFastRecordCursor(
                            configuration,
                            columnIndex,
                            columnSplit,
                            masterMetadata.getTimestampIndex(),
                            slaveMetadata.getTimestampIndex(),
                            masterMetadata.getTimestampType(),
                            slaveMetadata.getTimestampType(),
                            groupByFunctions,
                            groupByFunctionsUpdater,
                            value,
                            3
                    );
                }
            }
            this.slaveSymbolIndex = slaveSymbolIndex;
            this.masterSymbolIndex = masterSymbolIndex;
        } catch (Throwable th) {
            releaseAdoptedStateOnConstructorFailure();
            throw th;
        }
    }

    @Override
    public boolean followedOrderByAdvice() {
        return masterFactory.followedOrderByAdvice();
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        RecordCursor masterCursor = masterFactory.getCursor(executionContext);
        TimeFrameCursor slaveCursor = null;
        try {
            slaveCursor = slaveFactory.getTimeFrameCursor(executionContext);
            slaveCursor.setParquetDecodeHint(ParquetDecodeHint.SCATTERED);
            cursor.of(masterCursor, slaveCursor, executionContext);
        } catch (Throwable ex) {
            Misc.free(masterCursor);
            Misc.free(slaveCursor);
            // of() binds the per-query tracker and reopens the allocators before it can throw;
            // close() frees them under that tracker and resets isOpen so the factory stays reusable.
            Misc.free(cursor);
            throw ex;
        }
        return cursor;
    }

    @TestOnly
    public long getIndexRebuildCount() {
        return cursor.indexRebuildCount;
    }

    @Override
    public int getScanDirection() {
        return masterFactory.getScanDirection();
    }

    @Override
    public boolean isRewindRecomputing() {
        return masterFactory.isRewindRecomputing() || slaveFactory.isRewindRecomputing();
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Window Fast Join");

        sink.attr("vectorized").val(vectorized);
        sink.attr("symbol")
                .val(masterFactory.getMetadata().getColumnName(masterSymbolIndex))
                .val("=")
                .val(slaveFactory.getMetadata().getColumnName(slaveSymbolIndex));

        sink.attr("window lo");
        if (windowLo == 0) {
            sink.val("current row");
        } else if (windowLo < 0) {
            sink.val(Math.abs(windowLo)).val(" following");
        } else {
            sink.val(windowLo).val(" preceding");
        }
        sink.val(includePrevailing ? " (include prevailing)" : " (exclude prevailing)");

        sink.attr("window hi");
        if (windowHi == 0) {
            sink.val("current row");
        } else if (windowHi < 0) {
            sink.val(Math.abs(windowHi)).val(" preceding");
        } else {
            sink.val(windowHi).val(" following");
        }

        if (joinFilter != null) {
            sink.setMetadata(joinMetadata);
            sink.attr("join filter").val(joinFilter);
            sink.setMetadata(null);
        }

        sink.child(masterFactory);
        sink.child(slaveFactory);
    }

    // A join reads externally if either input does. getBaseFactory() cannot express this because it
    // returns a single child, so the two-child propagation is explicit here, mirroring
    // AbstractJoinRecordCursorFactory. Guards against a null child during teardown.
    @Override
    public boolean usesExternalDataSource() {
        final RecordCursorFactory masterFactory = this.masterFactory;
        if (masterFactory != null && masterFactory.usesExternalDataSource()) {
            return true;
        }
        final RecordCursorFactory slaveFactory = this.slaveFactory;
        return slaveFactory != null && slaveFactory.usesExternalDataSource();
    }

    @Override
    protected void _close() {
        final RecordMetadata metadata = detachMetadata();
        final AbstractWindowJoinFastRecordCursor cursor = this.cursor;
        this.cursor = null;
        final ObjList<GroupByFunction> groupByFunctions = this.groupByFunctions;
        this.groupByFunctions = null;
        final Function joinFilter = this.joinFilter;
        this.joinFilter = null;
        final JoinRecordMetadata joinMetadata = this.joinMetadata;
        this.joinMetadata = null;
        final RecordCursorFactory masterFactory = this.masterFactory;
        this.masterFactory = null;
        final RecordCursorFactory slaveFactory = this.slaveFactory;
        this.slaveFactory = null;
        final SimpleMapValue value = this.value;
        this.value = null;

        Throwable failure = Misc.freeIfCloseableBestEffort(null, metadata);
        failure = Misc.freeBestEffort(failure, masterFactory);
        if (slaveFactory != masterFactory) {
            failure = Misc.freeBestEffort(failure, slaveFactory);
        }
        failure = Misc.freeBestEffort(failure, cursor);
        failure = Misc.freeBestEffort(failure, joinFilter);
        if (joinMetadata != metadata) {
            failure = Misc.freeBestEffort(failure, joinMetadata);
        }
        failure = Misc.freeBestEffort(failure, value);
        // Last, defensively. The cursor's close() runs Misc.clearObjList(groupByFunctions), and
        // clear() touches the very native buffers close() releases (StringDistinctAggGroupByFunction
        // resets its sink capacity, which reallocs). Callers close the cursor before the factory and
        // that close() is isOpen-guarded, so today the clear cannot follow the free -- ordering the
        // free after the cursor keeps it that way if a caller ever closes the factory first.
        failure = Misc.freeObjListBestEffort(failure, groupByFunctions);
        CairoException.rethrowCleanupFailure(failure);
    }

    private static StaticSymbolTable asStaticSymbolTable(SymbolTable symbolTable) {
        if (symbolTable instanceof StaticSymbolTable sst) {
            return sst;
        }
        if (symbolTable instanceof SymbolFunction sf) {
            StaticSymbolTable sst = sf.getStaticSymbolTable();
            if (sst != null) {
                return sst;
            }
        }
        throw new AssertionError("Failed to get static symbol table from " + symbolTable);
    }

    /**
     * How far past the window's own upper bound ({@code masterTimestamp + windowHi}) the
     * per-symbol slave index reaches, so that the following master rows reuse it instead of
     * rebuilding it. Derived from the window bounds alone, so the factory computes it once and
     * {@link #indexLookaheadHi(long)} adds it to each master row's bound.
     * <p>
     * The margin is {@code INDEX_LOOKAHEAD - 1} times the larger of the window's forward reach
     * ({@code windowHi}) and its span ({@code windowLo + windowHi}), which is the reach the
     * rebuild has to pay for anyway. Taking the span alone starves a purely future window
     * ({@code windowLo < 0}, where {@code windowHi} is the larger of the two); taking
     * {@code windowHi} alone starves every window that reaches back further than it reaches
     * forward - {@code 4 HOURS PRECEDING AND CURRENT ROW} and the past-only {@code 4 HOURS
     * PRECEDING AND 2 HOURS PRECEDING} get no margin at all (the rebuild gate fires for every
     * master row), and {@code 4 HOURS PRECEDING AND 1 HOUR FOLLOWING} rebuilds every hour while
     * each rebuild rescans five, a 6x slave over-read. The max amortizes the rebuild over the
     * rows the index already holds in both directions.
     * <p>
     * The SQL code generator rejects a frame whose hi is below its lo, so the margin is
     * non-negative; it only goes non-positive on a zero-width window (nothing to amortize over),
     * and {@code indexLookaheadHi} then falls back to the bare window bound. The span saturates
     * rather than wraps, so a window that spans the whole timestamp range keeps a positive margin.
     */
    private static long indexLookaheadMargin(long windowLo, long windowHi) {
        final long span = Math.max(windowHi, addSaturating(windowLo, windowHi));
        if (span <= 0) {
            return span;
        }
        try {
            return Math.multiplyExact(span, INDEX_LOOKAHEAD - 1);
        } catch (ArithmeticException e) {
            return Long.MAX_VALUE;
        }
    }

    /**
     * Upper timestamp bound for building the per-symbol slave index. It must never reach below
     * the window's own upper bound ({@code masterTimestamp + windowHi}) - doing so would drop the
     * window's most recent rows. See {@link #indexLookaheadMargin(long, long)}.
     */
    private long indexLookaheadHi(long masterTimestamp) {
        final long windowTimestampHi = addSaturating(masterTimestamp, windowHi);
        if (indexLookaheadMargin <= 0) {
            return windowTimestampHi;
        }
        // Saturate rather than wrap: the horizon must stay at or above the window's upper bound.
        return addSaturating(windowTimestampHi, indexLookaheadMargin);
    }

    /**
     * Releases what THIS constructor adopted, and only that.
     * <p>
     * The base factories and the join metadata belong to {@code SqlCodeGenerator} until the
     * constructor returns - the contract the async siblings already honour, and the one the
     * generator's own catch implements (it frees master, slave and the join metadata itself).
     * Calling {@link #close()} here instead released them a second time. That is a no-op for an
     * {@link io.questdb.cairo.AbstractRecordCursorFactory}, whose {@code close()} is flag-guarded,
     * but not for a factory implementing {@code RecordCursorFactory} directly: for instance
     * {@code CoveringIndexRecordCursorFactory.close()} frees its partition-frame factory and its
     * functions unguarded, so a master of that shape was double freed.
     * <p>
     * Nulling the three fields before {@code close()} keeps the release of the adopted handles -
     * the join filter, the group-by functions, the cursor and the map value - in one place.
     */
    private void releaseAdoptedStateOnConstructorFailure() {
        masterFactory = null;
        slaveFactory = null;
        joinMetadata = null;
        close();
    }

    // The cursors call this from close() to release what init() built in the join filter and the
    // aggregates. _close() nulls them before it closes the cursor.
    private Throwable functionsCursorClosed(Throwable failure) {
        failure = Function.cursorClosedBestEffort(failure, joinFilter);
        return Function.cursorClosedBestEffort(failure, groupByFunctions);
    }

    private abstract class AbstractWindowJoinFastRecordCursor implements NoRandomAccessRecordCursor {
        protected final GroupByFunctionsUpdater groupByFunctionsUpdater;
        // Stores metadata about storage of slave underlying records
        // vectorized layout: | timestamp pointer | current row lo | column0 pointer | ... | columnN pointer |
        // un-vectorized layout: | timestamp pointer | row ids pointer | current row lo |
        protected final DirectIntMultiLongHashMap slaveData;
        protected final DirectIntIntHashMap slaveSymbolLookupMap;
        // Counts how many times the cursor rebuilt the slave index. The lookahead margin amortizes a
        // rebuild across many master rows and INDEX_COMPLETE stops rebuilding once the index spans the
        // rest of the slave, so this stays far below one rebuild per master row. Rows alone cannot show
        // that - a rebuild re-derives the same index from the same rows - so tests assert on this.
        protected long indexRebuildCount;

        public AbstractWindowJoinFastRecordCursor(GroupByFunctionsUpdater groupByFunctionsUpdater, int valueCount) {
            try {
                this.groupByFunctionsUpdater = groupByFunctionsUpdater;
                this.slaveSymbolLookupMap = new DirectIntIntHashMap(
                        SLAVE_MAP_INITIAL_CAPACITY,
                        SLAVE_MAP_LOAD_FACTOR,
                        0,
                        StaticSymbolTable.VALUE_NOT_FOUND,
                        MemoryTag.NATIVE_UNORDERED_MAP
                );
                this.slaveData = new DirectIntMultiLongHashMap(
                        SLAVE_MAP_INITIAL_CAPACITY,
                        SLAVE_MAP_LOAD_FACTOR,
                        0,
                        0,
                        valueCount,
                        MemoryTag.NATIVE_UNORDERED_MAP
                );
            } catch (Throwable th) {
                close();
                throw th;
            }
        }

        @Override
        public void close() {
            Throwable failure = Misc.freeBestEffort(null, slaveData);
            failure = Misc.freeBestEffort(failure, slaveSymbolLookupMap);
            failure = functionsCursorClosed(failure);
            CairoException.rethrowCleanupFailure(failure);
        }

        abstract void of(
                RecordCursor masterCursor,
                TimeFrameCursor slaveCursor,
                SqlExecutionContext sqlExecutionContext
        ) throws SqlException;

        /**
         * Binds the two slave maps to the per-query tracker, like the allocators next to them.
         * {@code slaveSymbolLookupMap} holds one entry per master symbol and {@code slaveData} one
         * per key in the indexed window, so both grow with the join's symbol cardinality and both
         * belong under the per-query limit rather than the global counter alone.
         * <p>
         * Runs while both maps are closed - {@code close()} releases them and drops their tracker -
         * so every block is freed under the tracker that charged it.
         */
        protected void bindSlaveMapsToTracker(SqlExecutionContext sqlExecutionContext) {
            final MemoryTracker memoryTracker = sqlExecutionContext.getMemoryTracker();
            slaveSymbolLookupMap.setMemoryTracker(memoryTracker);
            slaveData.setMemoryTracker(memoryTracker);
        }

        protected void setupSlaveLookupMap(RecordCursor masterCursor, TimeFrameCursor slaveCursor) {
            slaveSymbolLookupMap.reopen();
            // Master may project the symbol through a SymbolColumn (e.g. CTE / sub-select), so unwrap.
            StaticSymbolTable masterSymbolTable = asStaticSymbolTable(masterCursor.getSymbolTable(masterSymbolIndex));
            StaticSymbolTable slaveSymbolTable = slaveCursor.getSymbolTable(slaveSymbolIndex);
            for (int masterKey = 0, n = masterSymbolTable.getSymbolCount(); masterKey < n; masterKey++) {
                final CharSequence masterSym = masterSymbolTable.valueOf(masterKey);
                final int slaveKey = slaveSymbolTable.keyOf(masterSym);
                if (slaveKey != StaticSymbolTable.VALUE_NOT_FOUND) {
                    slaveSymbolLookupMap.put(slaveKey + KEY_SHIFT, masterKey);
                }
            }
            if (masterSymbolTable.containsNullValue() && slaveSymbolTable.containsNullValue()) {
                slaveSymbolLookupMap.put(NULL_KEY, StaticSymbolTable.VALUE_IS_NULL);
            }
        }
    }

    private class WindowJoinFastRecordCursor extends AbstractWindowJoinFastRecordCursor {
        protected final JoinRecord internalJoinRecord;
        protected final int masterTimestampIndex;
        protected final long masterTimestampScale;
        protected final GroupByAllocator slaveAllocator;
        protected final GroupByLongList slaveRowIds;
        protected final WindowJoinTimeFrameHelper slaveTimeFrameHelper;
        protected final int slaveTimestampIndex;
        protected final long slaveTimestampScale;
        protected final GroupByLongList slaveTimestamps;
        protected final SimpleMapValue value;
        private final GroupByAllocator allocator;
        private final int columnSplit;
        private final @Nullable IntList crossIndex;
        private final ObjList<GroupByFunction> groupByFunctions;
        private final VirtualRecord groupByRecord;
        private final JoinRecord joinRecord;
        private final JoinSymbolTableSource joinSymbolTableSource;
        private final Record record;
        protected SqlExecutionCircuitBreaker circuitBreaker;
        protected long lastSlaveTimestamp;
        protected RecordCursor masterCursor;
        protected Record masterRecord;
        private boolean isOpen;
        private TimeFrameCursor slaveCursor;

        public WindowJoinFastRecordCursor(
                @NotNull CairoConfiguration configuration,
                @Nullable IntList columnIndex,
                int columnSplit,
                int masterTimestampIndex,
                int slaveTimestampIndex,
                int masterTimestampType,
                int slaveTimestampType,
                @NotNull ObjList<GroupByFunction> groupByFunctions,
                @NotNull GroupByFunctionsUpdater groupByFunctionsUpdater,
                @NotNull SimpleMapValue value,
                int valueCount
        ) {
            super(groupByFunctionsUpdater, valueCount);
            // super() eagerly mallocs slaveData and slaveSymbolLookupMap. A throw below (e.g.
            // getSqlAsOfJoinLookAhead) reaches the factory with this.cursor still null, so the
            // factory's own catch cannot free them - close() must. It is safe during construction:
            // super.close() frees the two maps unconditionally and everything else is behind
            // if (isOpen), which is still false. Matches the WindowJoinFastVectRecordCursor twin.
            try {
                this.crossIndex = columnIndex;
                this.columnSplit = columnSplit;
                this.groupByFunctions = groupByFunctions;
                this.allocator = GroupByAllocatorFactory.createAllocator(configuration, false);
                GroupByUtils.setAllocator(groupByFunctions, allocator);
                this.value = value;
                this.masterTimestampIndex = masterTimestampIndex;
                this.slaveTimestampIndex = slaveTimestampIndex;
                if (masterTimestampType == slaveTimestampType) {
                    masterTimestampScale = slaveTimestampScale = 1L;
                } else {
                    masterTimestampScale = ColumnType.getTimestampDriver(masterTimestampType).toNanosScale();
                    slaveTimestampScale = ColumnType.getTimestampDriver(slaveTimestampType).toNanosScale();
                }
                this.slaveTimeFrameHelper = new WindowJoinTimeFrameHelper(configuration.getSqlAsOfJoinLookAhead(), slaveTimestampScale);
                this.joinSymbolTableSource = new JoinSymbolTableSource(columnSplit);

                this.internalJoinRecord = new JoinRecord(columnSplit);
                this.groupByRecord = new VirtualRecord(groupByFunctions);
                groupByRecord.of(value);
                this.joinRecord = new JoinRecord(columnSplit);
                if (columnIndex != null) {
                    SelectedRecord sr = new SelectedRecord(columnIndex);
                    sr.of(joinRecord);
                    this.record = sr;
                } else {
                    this.record = joinRecord;
                }

                this.slaveAllocator = GroupByAllocatorFactory.createAllocator(configuration, false);
                this.slaveTimestamps = new GroupByLongList(INITIAL_LIST_CAPACITY);
                this.slaveTimestamps.setAllocator(slaveAllocator);
                this.slaveRowIds = new GroupByLongList(INITIAL_LIST_CAPACITY);
                this.slaveRowIds.setAllocator(slaveAllocator);

                this.lastSlaveTimestamp = Long.MIN_VALUE;
            } catch (Throwable th) {
                close();
                throw th;
            }
        }

        @Override
        public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
            masterCursor.calculateSize(circuitBreaker, counter);
        }

        @Override
        public void close() {
            Throwable failure = null;
            try {
                super.close();
            } catch (Throwable th) {
                failure = th;
            }
            if (isOpen) {
                isOpen = false;
                final RecordCursor master = masterCursor;
                masterCursor = null;
                final TimeFrameCursor slave = slaveCursor;
                slaveCursor = null;
                failure = Misc.freeBestEffort(failure, allocator);
                failure = Misc.clearObjListBestEffort(failure, groupByFunctions);
                failure = Misc.freeBestEffort(failure, master);
                failure = Misc.freeBestEffort(failure, slave);
                failure = Misc.freeBestEffort(failure, slaveAllocator);
                slaveTimestamps.resetPtr();
                slaveRowIds.resetPtr();
            }
            CairoException.rethrowCleanupFailure(failure);
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            if (crossIndex != null) {
                columnIndex = crossIndex.getQuick(columnIndex);
            }
            if (columnIndex < columnSplit) {
                return masterCursor.getSymbolTable(columnIndex);
            }
            return (SymbolTable) groupByFunctions.getQuick(columnIndex - columnSplit);
        }

        @Override
        public boolean hasNext() {
            if (!masterCursor.hasNext()) {
                return false;
            }

            // Aggregate the slave rows over [slaveTimestampLo; masterTimestampHi]; the index behind them spans the wider lookahead horizon.
            long masterTimestamp = masterRecord.getTimestamp(masterTimestampIndex);
            long slaveTimestampLo = scaleTimestamp(subtractSaturating(masterTimestamp, windowLo), masterTimestampScale);
            long masterTimestampHi = scaleTimestamp(addSaturating(masterTimestamp, windowHi), masterTimestampScale);

            if (masterTimestampHi > lastSlaveTimestamp) {
                indexRebuildCount++;
                // Only the index rebuild reads the lookahead horizon; the reuse path never does.
                final long slaveTimestampHi = scaleTimestamp(indexLookaheadHi(masterTimestamp), masterTimestampScale);
                slaveData.clear();
                slaveAllocator.clear();
                lastSlaveTimestamp = Long.MIN_VALUE;
                final Record slaveRecord = slaveTimeFrameHelper.getRecord();
                long slaveRowIndex = slaveTimeFrameHelper.findRowLo(slaveTimestampLo, slaveTimestampHi);
                // Seeded per INDEX_COMPLETE's rules; the scan below has the final say.
                boolean isIndexComplete = slaveTimeFrameHelper.isFrameCursorExhausted();
                if (slaveRowIndex != Long.MIN_VALUE) {
                    long baseSlaveRowId = Rows.toRowID(slaveTimeFrameHelper.getTimeFrameIndex(), 0);
                    slaveTimeFrameHelper.recordAt(baseSlaveRowId);
                    for (; ; ) {
                        slaveTimeFrameHelper.recordAtRowIndex(slaveRowIndex);
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        final long slaveTimestamp = scaleTimestamp(slaveRecord.getTimestamp(slaveTimestampIndex), slaveTimestampScale);
                        if (slaveTimestamp > slaveTimestampHi) {
                            break;
                        }

                        final int slaveKey = slaveRecord.getInt(slaveSymbolIndex);
                        final int matchingMasterKey = slaveSymbolLookupMap.get(toSymbolMapKey(slaveKey));
                        if (matchingMasterKey != StaticSymbolTable.VALUE_NOT_FOUND) {
                            final int idx = toSymbolMapKey(matchingMasterKey);
                            slaveTimestamps.of(slaveData.get(idx, 1));
                            slaveRowIds.of(slaveData.get(idx, 0));
                            slaveTimestamps.add(slaveTimestamp);
                            slaveRowIds.add(baseSlaveRowId + slaveRowIndex);
                            slaveData.put(idx, 1, slaveTimestamps.ptr());
                            slaveData.put(idx, 0, slaveRowIds.ptr());
                        }

                        if (++slaveRowIndex >= slaveTimeFrameHelper.getTimeFrameRowHi()) {
                            if (!slaveTimeFrameHelper.nextFrame(slaveTimestampHi)) {
                                // Only a slave that ran out of rows completes the index; see INDEX_COMPLETE.
                                isIndexComplete = slaveTimeFrameHelper.isFrameCursorExhausted();
                                break;
                            }
                            slaveRowIndex = slaveTimeFrameHelper.getTimeFrameRowLo();
                            baseSlaveRowId = Rows.toRowID(slaveTimeFrameHelper.getTimeFrameIndex(), 0);
                            // don't forget to switch the record to the new frame
                            slaveTimeFrameHelper.recordAt(baseSlaveRowId);
                        }
                    }
                }
                if (isIndexComplete) {
                    lastSlaveTimestamp = INDEX_COMPLETE;
                } else {
                    // The horizon searched, not the last row found; see INDEX_COMPLETE.
                    lastSlaveTimestamp = slaveTimestampHi;
                }
            }

            groupByFunctionsUpdater.updateEmpty(value);
            value.setNew(true);

            final int masterKey = internalJoinRecord.getInt(masterSymbolIndex);
            final int idx = toSymbolMapKey(masterKey);
            // Read the raw pointers before binding the flyweights: a key absent from the slave leaves
            // 0 here, and GroupByLongList.of(0) ALLOCATES an empty list instead of binding one. The
            // pointer is never written back, so binding unconditionally allocated once per master row
            // and the bump allocator only reclaims at an index rebuild - which stops for good once
            // lastSlaveTimestamp reaches INDEX_COMPLETE. Mirrors the async cursor and the two
            // prevailing cursors below.
            final long rowIdsPtr = slaveData.get(idx, 0);
            final long timestampsPtr = slaveData.get(idx, 1);

            if (rowIdsPtr != 0) {
                slaveRowIds.of(rowIdsPtr);
                assert slaveRowIds.size() > 0;
                slaveTimestamps.of(timestampsPtr);
                assert slaveTimestamps.size() > 0;

                long rowLo = slaveData.get(idx, 2);
                rowLo = Vect.binarySearch64Bit(slaveTimestamps.dataPtr(), slaveTimestampLo, rowLo, slaveTimestamps.size() - 1, Vect.BIN_SEARCH_SCAN_UP);
                rowLo = rowLo < 0 ? -rowLo - 1 : rowLo;
                slaveData.put(idx, 2, rowLo);
                long rowHi = Vect.binarySearch64Bit(slaveTimestamps.dataPtr(), masterTimestampHi, rowLo, slaveTimestamps.size() - 1, Vect.BIN_SEARCH_SCAN_DOWN);
                rowHi = rowHi < 0 ? -rowHi - 1 : rowHi + 1;
                if (rowLo < rowHi) {
                    for (long i = rowLo; i < rowHi; i++) {
                        final long slaveRowId = slaveRowIds.get(i);
                        slaveTimeFrameHelper.recordAt(slaveRowId);
                        if (joinFilter == null || joinFilter.getBool(internalJoinRecord)) {
                            if (value.isNew()) {
                                groupByFunctionsUpdater.updateNew(value, internalJoinRecord, slaveRowId);
                                value.setNew(false);
                            } else {
                                groupByFunctionsUpdater.updateExisting(value, internalJoinRecord, slaveRowId);
                            }
                        }
                    }
                }
            }

            return true;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            if (crossIndex != null) {
                columnIndex = crossIndex.getQuick(columnIndex);
            }
            if (columnIndex < columnSplit) {
                return masterCursor.newSymbolTable(columnIndex);
            }
            return ((SymbolFunction) groupByFunctions.getQuick(columnIndex - columnSplit)).newSymbolTable();
        }

        @Override
        public long preComputedStateSize() {
            return masterCursor.preComputedStateSize();
        }

        @Override
        public boolean isSizeCheap() {
            return masterCursor == null || masterCursor.isSizeCheap();
        }

        @Override
        public long size() {
            return masterCursor.size();
        }

        @Override
        public long sizeEstimate() {
            return masterCursor != null ? masterCursor.sizeEstimate() : -1;
        }

        @Override
        public long sizeUpperBound() {
            return masterCursor != null ? masterCursor.sizeUpperBound() : -1;
        }

        @Override
        public void toTop() {
            masterCursor.toTop();
            slaveTimeFrameHelper.toTop();
            lastSlaveTimestamp = Long.MIN_VALUE;
            indexRebuildCount = 0;
            slaveData.clear();
            allocator.clear();
            slaveAllocator.clear();
            slaveTimestamps.resetPtr();
            slaveRowIds.resetPtr();
            GroupByUtils.toTop(groupByFunctions);
        }

        void of(RecordCursor masterCursor, TimeFrameCursor slaveCursor, SqlExecutionContext sqlExecutionContext) throws SqlException {
            if (!isOpen) {
                isOpen = true;
                bindSlaveMapsToTracker(sqlExecutionContext);
                slaveData.reopen();
                allocator.setMemoryTracker(sqlExecutionContext.getMemoryTracker());
                allocator.reopen();
                slaveAllocator.setMemoryTracker(sqlExecutionContext.getMemoryTracker());
                slaveAllocator.reopen();
                setupSlaveLookupMap(masterCursor, slaveCursor);
            }
            this.masterRecord = masterCursor.getRecord();
            joinRecord.of(masterRecord, groupByRecord);
            slaveTimeFrameHelper.of(slaveCursor);
            internalJoinRecord.of(masterRecord, slaveTimeFrameHelper.getRecord());
            joinSymbolTableSource.of(masterCursor, slaveTimeFrameHelper.getSymbolTableSource());
            if (joinFilter != null) {
                joinFilter.init(joinSymbolTableSource, sqlExecutionContext);
            }
            Function.init(groupByFunctions, joinSymbolTableSource, sqlExecutionContext, null);
            circuitBreaker = sqlExecutionContext.getCircuitBreaker();
            lastSlaveTimestamp = Long.MIN_VALUE;
            indexRebuildCount = 0;

            // Adopt master/slave last so an init() throw above can't double-free them via the getCursor() catch.
            this.masterCursor = masterCursor;
            this.slaveCursor = slaveCursor;
        }
    }

    private class WindowJoinFastVectRecordCursor extends AbstractWindowJoinFastRecordCursor {
        private final GroupByAllocator allocator;
        private final int columnCount;
        private final GroupByColumnSink columnSink;
        private final int columnSplit;
        private final @Nullable IntList crossIndex;
        private final ObjList<Function> groupByFuncArgs;
        private final IntList groupByFuncTypes;
        private final IntList groupByFunctionToColumnIndex;
        private final ObjList<GroupByFunction> groupByFunctions;
        private final VirtualRecord groupByRecord;
        private final JoinRecord internalJoinRecord;
        private final JoinRecord joinRecord;
        private final JoinSymbolTableSource joinSymbolTableSource;
        private final int masterTimestampIndex;
        private final long masterTimestampScale;
        private final WindowJoinPrevailingCache prevailingCache;
        private final Record record;
        private final GroupByAllocator slaveAllocator;
        private final WindowJoinTimeFrameHelper slaveTimeFrameHelper;
        private final int slaveTimestampIndex;
        private final long slaveTimestampScale;
        private final GroupByLongList timestamps;
        private final SimpleMapValue value;
        private SqlExecutionCircuitBreaker circuitBreaker;
        private boolean isOpen;
        private long lastSlaveTimestamp = Long.MIN_VALUE;
        private RecordCursor masterCursor;
        private Record masterRecord;
        private TimeFrameCursor slaveCursor;

        public WindowJoinFastVectRecordCursor(
                @NotNull CairoConfiguration configuration,
                @Nullable IntList columnIndex,
                int columnSplit,
                int masterTimestampIndex,
                int slaveTimestampIndex,
                int masterTimestampType,
                int slaveTimestampType,
                @NotNull ObjList<GroupByFunction> groupByFunctions,
                @NotNull GroupByFunctionsUpdater groupByFunctionsUpdater,
                @NotNull SimpleMapValue value,
                int valueCount,
                @NotNull ObjList<Function> groupByFuncArgs,
                @NotNull IntList groupByFuncTypes,
                @NotNull IntList groupByFunctionToColumnIndex
        ) {
            super(groupByFunctionsUpdater, valueCount);
            try {
                this.crossIndex = columnIndex;
                this.columnSplit = columnSplit;
                this.groupByFunctions = groupByFunctions;
                this.allocator = GroupByAllocatorFactory.createAllocator(configuration, false);
                GroupByUtils.setAllocator(groupByFunctions, allocator);
                this.value = value;
                this.masterTimestampIndex = masterTimestampIndex;
                this.slaveTimestampIndex = slaveTimestampIndex;
                if (masterTimestampType == slaveTimestampType) {
                    masterTimestampScale = slaveTimestampScale = 1L;
                } else {
                    masterTimestampScale = ColumnType.getTimestampDriver(masterTimestampType).toNanosScale();
                    slaveTimestampScale = ColumnType.getTimestampDriver(slaveTimestampType).toNanosScale();
                }
                this.slaveTimeFrameHelper = new WindowJoinTimeFrameHelper(configuration.getSqlAsOfJoinLookAhead(), slaveTimestampScale);
                this.prevailingCache = new WindowJoinPrevailingCache();
                this.joinSymbolTableSource = new JoinSymbolTableSource(columnSplit);

                this.internalJoinRecord = new JoinRecord(columnSplit);
                this.groupByRecord = new VirtualRecord(groupByFunctions);
                groupByRecord.of(value);
                this.joinRecord = new JoinRecord(columnSplit);
                if (columnIndex != null) {
                    SelectedRecord sr = new SelectedRecord(columnIndex);
                    sr.of(joinRecord);
                    this.record = sr;
                } else {
                    this.record = joinRecord;
                }

                this.slaveAllocator = GroupByAllocatorFactory.createAllocator(configuration, false);
                this.columnSink = new GroupByColumnSink(INITIAL_COLUMN_SINK_CAPACITY);
                this.columnSink.setAllocator(slaveAllocator);
                this.timestamps = new GroupByLongList(INITIAL_LIST_CAPACITY);
                this.timestamps.setAllocator(slaveAllocator);

                this.columnCount = groupByFuncArgs.size();
                this.groupByFuncArgs = groupByFuncArgs;
                this.groupByFuncTypes = groupByFuncTypes;
                this.groupByFunctionToColumnIndex = groupByFunctionToColumnIndex;
            } catch (Throwable th) {
                close();
                throw th;
            }
        }

        @Override
        public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
            masterCursor.calculateSize(circuitBreaker, counter);
        }

        @Override
        public void close() {
            Throwable failure = null;
            try {
                super.close();
            } catch (Throwable th) {
                failure = th;
            }
            failure = Misc.freeBestEffort(failure, prevailingCache);
            if (isOpen) {
                isOpen = false;
                final RecordCursor master = masterCursor;
                masterCursor = null;
                final TimeFrameCursor slave = slaveCursor;
                slaveCursor = null;
                failure = Misc.freeBestEffort(failure, allocator);
                failure = Misc.freeBestEffort(failure, slaveAllocator);
                failure = Misc.clearObjListBestEffort(failure, groupByFunctions);
                failure = Misc.freeBestEffort(failure, master);
                failure = Misc.freeBestEffort(failure, slave);
                timestamps.resetPtr();
                columnSink.resetPtr();
            }
            CairoException.rethrowCleanupFailure(failure);
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            if (crossIndex != null) {
                columnIndex = crossIndex.getQuick(columnIndex);
            }
            if (columnIndex < columnSplit) {
                return masterCursor.getSymbolTable(columnIndex);
            }
            return (SymbolTable) groupByFunctions.getQuick(columnIndex - columnSplit);
        }

        @Override
        public boolean hasNext() {
            if (!masterCursor.hasNext()) {
                return false;
            }

            // Aggregate the slave rows over [slaveTimestampLo; masterTimestampHi]; the index behind them spans the wider lookahead horizon.
            long masterTimestamp = masterRecord.getTimestamp(masterTimestampIndex);
            long slaveTimestampLo = scaleTimestamp(subtractSaturating(masterTimestamp, windowLo), masterTimestampScale);
            long masterTimestampHi = scaleTimestamp(addSaturating(masterTimestamp, windowHi), masterTimestampScale);

            final Record slaveRecord = slaveTimeFrameHelper.getRecord();
            if (masterTimestampHi > lastSlaveTimestamp) {
                indexRebuildCount++;
                // Only the index rebuild reads the lookahead horizon; the reuse path never does.
                final long slaveTimestampHi = scaleTimestamp(indexLookaheadHi(masterTimestamp), masterTimestampScale);
                slaveData.clear();
                slaveAllocator.clear();
                lastSlaveTimestamp = Long.MIN_VALUE;
                long slaveRowIndex = slaveTimeFrameHelper.findRowLo(slaveTimestampLo, slaveTimestampHi, includePrevailing);
                // Seeded per INDEX_COMPLETE's rules; the scan below has the final say.
                boolean isIndexComplete = slaveTimeFrameHelper.isFrameCursorExhausted();
                final int prevailingFrameIndex = slaveTimeFrameHelper.getPrevailingFrameIndex();
                final long prevailingRowIndex = slaveTimeFrameHelper.getPrevailingRowIndex();
                prevailingCache.of(prevailingFrameIndex, prevailingRowIndex);

                if (slaveRowIndex != Long.MIN_VALUE) {
                    long baseSlaveRowId = Rows.toRowID(slaveTimeFrameHelper.getTimeFrameIndex(), 0);
                    slaveTimeFrameHelper.recordAt(baseSlaveRowId);
                    for (; ; ) {
                        slaveTimeFrameHelper.recordAtRowIndex(slaveRowIndex);
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        final long slaveTimestamp = scaleTimestamp(slaveRecord.getTimestamp(slaveTimestampIndex), slaveTimestampScale);
                        if (slaveTimestamp > slaveTimestampHi) {
                            break;
                        }

                        final int slaveKey = slaveRecord.getInt(slaveSymbolIndex);
                        final int matchingMasterKey = slaveSymbolLookupMap.get(toSymbolMapKey(slaveKey));
                        if (matchingMasterKey != StaticSymbolTable.VALUE_NOT_FOUND) {
                            final int idx = toSymbolMapKey(matchingMasterKey);
                            timestamps.of(slaveData.get(idx, 0));
                            timestamps.add(slaveTimestamp);
                            slaveData.put(idx, 0, timestamps.ptr());

                            // Copy the column values to be aggregated.
                            for (int i = 0; i < columnCount; i++) {
                                var funcArg = groupByFuncArgs.getQuick(i);
                                if (funcArg != null) {
                                    final long sinkPtr = slaveData.get(idx, i + 2);
                                    columnSink.of(sinkPtr);
                                    if (includePrevailing && sinkPtr == 0) {
                                        // Reserve an extra slot for the prevailing value by writing the first value twice.
                                        columnSink.put(internalJoinRecord, funcArg, (short) groupByFuncTypes.getQuick(i));
                                    }
                                    columnSink.put(internalJoinRecord, funcArg, (short) groupByFuncTypes.getQuick(i));
                                    slaveData.put(idx, i + 2, columnSink.ptr());
                                }
                            }
                        }

                        if (++slaveRowIndex >= slaveTimeFrameHelper.getTimeFrameRowHi()) {
                            if (!slaveTimeFrameHelper.nextFrame(slaveTimestampHi)) {
                                // Only a slave that ran out of rows completes the index; see INDEX_COMPLETE.
                                isIndexComplete = slaveTimeFrameHelper.isFrameCursorExhausted();
                                break;
                            }
                            slaveRowIndex = slaveTimeFrameHelper.getTimeFrameRowLo();
                            baseSlaveRowId = Rows.toRowID(slaveTimeFrameHelper.getTimeFrameIndex(), 0);
                            // don't forget to switch the record to the new frame
                            slaveTimeFrameHelper.recordAt(baseSlaveRowId);
                        }
                    }
                }
                if (isIndexComplete) {
                    lastSlaveTimestamp = INDEX_COMPLETE;
                } else {
                    // The horizon searched, not the last row found; see INDEX_COMPLETE.
                    lastSlaveTimestamp = slaveTimestampHi;
                }
            }

            for (int i = 0, n = groupByFunctions.size(); i < n; i++) {
                groupByFunctions.getQuick(i).setEmpty(value);
            }

            final int masterKey = internalJoinRecord.getInt(masterSymbolIndex);
            final int idx = toSymbolMapKey(masterKey);
            // See the scalar cursor: binding the flyweight to a 0 pointer allocates an empty list
            // that is never written back, so an unmatched key allocated once per master row.
            final long timestampsPtr = slaveData.get(idx, 0);
            if (timestampsPtr != 0) {
                timestamps.of(timestampsPtr);
                assert timestamps.size() > 0;
                long rowLo = slaveData.get(idx, 1);
                rowLo = Vect.binarySearch64Bit(timestamps.dataPtr(), slaveTimestampLo, rowLo, timestamps.size() - 1, Vect.BIN_SEARCH_SCAN_UP);
                rowLo = rowLo < 0 ? -rowLo - 1 : rowLo;
                slaveData.put(idx, 1, rowLo);
                long rowHi = Vect.binarySearch64Bit(timestamps.dataPtr(), masterTimestampHi, rowLo, timestamps.size() - 1, Vect.BIN_SEARCH_SCAN_DOWN);
                rowHi = rowHi < 0 ? -rowHi - 1 : rowHi + 1;

                if (includePrevailing && (rowLo >= rowHi || timestamps.get(rowLo) > slaveTimestampLo)) {
                    // No rows in the time window or the first row has timestamp higher than the low window boundary.
                    // In both cases we need to include the prevailing value.
                    if (rowLo > 0) {
                        // Yay! We already have the prevailing value in the in-memory index.
                        rowLo--;
                    } else {
                        // There are no slave rows corresponding to the time window for the symbol.
                        // Let's find the prevailing value.
                        final long slaveRowId = prevailingCache.findPrevailingSlaveRowId(
                                slaveTimeFrameHelper,
                                slaveRecord,
                                slaveSymbolIndex,
                                slaveSymbolLookupMap,
                                masterKey
                        );
                        if (slaveRowId != Long.MIN_VALUE) {
                            slaveTimeFrameHelper.recordAt(slaveRowId);
                            // Copy the column values for the prevailing row to zero slot.
                            for (int i = 0; i < columnCount; i++) {
                                var funcArg = groupByFuncArgs.getQuick(i);
                                if (funcArg != null) {
                                    final long sinkPtr = slaveData.get(idx, i + 2);
                                    assert sinkPtr != 0;
                                    columnSink.of(sinkPtr).putAt(0, internalJoinRecord, funcArg, (short) groupByFuncTypes.getQuick(i));
                                }
                            }
                            // Set rowLo to -1, so that the zero slot value is included into the aggregation.
                            rowLo = -1;
                        }
                    }
                }

                if (rowLo < rowHi) {
                    for (int i = 0, n = groupByFunctions.size(); i < n; i++) {
                        int mapIndex = groupByFunctionToColumnIndex.getQuick(i);
                        final long ptr = slaveData.get(idx, mapIndex + 2);
                        if (ptr != 0) {
                            final long typeSize = ColumnType.sizeOfTag((short) groupByFuncTypes.getQuick(mapIndex));
                            // in case of include prevailing column values are shifted by one slot, hence `rowLo + 1`
                            final long efficientRowLo = includePrevailing ? rowLo + 1 : rowLo;
                            groupByFunctions.getQuick(i).computeBatch(value, columnSink.of(ptr).startAddress() + typeSize * efficientRowLo, (int) (rowHi - rowLo), 0);
                        } else { // no-arg function, e.g. count()
                            groupByFunctions.getQuick(i).computeBatch(value, 0, (int) (rowHi - rowLo), 0);
                        }
                    }
                }
            } else if (includePrevailing) {
                // There are no slave rows corresponding to the master page frame for the symbol.
                // Let's find the prevailing value.
                final long slaveRowId = prevailingCache.findPrevailingSlaveRowId(
                        slaveTimeFrameHelper,
                        slaveRecord,
                        slaveSymbolIndex,
                        slaveSymbolLookupMap,
                        masterKey
                );
                if (slaveRowId != Long.MIN_VALUE) {
                    slaveTimeFrameHelper.recordAt(slaveRowId);
                    groupByFunctionsUpdater.updateNew(value, internalJoinRecord, slaveRowId);
                }
            }

            return true;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            if (crossIndex != null) {
                columnIndex = crossIndex.getQuick(columnIndex);
            }
            if (columnIndex < columnSplit) {
                return masterCursor.newSymbolTable(columnIndex);
            }
            return ((SymbolFunction) groupByFunctions.getQuick(columnIndex - columnSplit)).newSymbolTable();
        }

        @Override
        public long preComputedStateSize() {
            return masterCursor.preComputedStateSize();
        }

        @Override
        public boolean isSizeCheap() {
            return masterCursor == null || masterCursor.isSizeCheap();
        }

        @Override
        public long size() {
            return masterCursor.size();
        }

        @Override
        public long sizeEstimate() {
            return masterCursor != null ? masterCursor.sizeEstimate() : -1;
        }

        @Override
        public long sizeUpperBound() {
            return masterCursor != null ? masterCursor.sizeUpperBound() : -1;
        }

        @Override
        public void toTop() {
            masterCursor.toTop();
            slaveTimeFrameHelper.toTop();
            prevailingCache.clear();
            lastSlaveTimestamp = Long.MIN_VALUE;
            indexRebuildCount = 0;
            allocator.clear();
            slaveAllocator.clear();
            timestamps.resetPtr();
            columnSink.resetPtr();
            slaveData.clear();
            GroupByUtils.toTop(groupByFunctions);
        }

        void of(RecordCursor masterCursor, TimeFrameCursor slaveCursor, SqlExecutionContext sqlExecutionContext) throws SqlException {
            if (!isOpen) {
                isOpen = true;
                bindSlaveMapsToTracker(sqlExecutionContext);
                slaveData.reopen();
                prevailingCache.setMemoryTracker(sqlExecutionContext.getMemoryTracker());
                prevailingCache.reopen();
                allocator.setMemoryTracker(sqlExecutionContext.getMemoryTracker());
                allocator.reopen();
                slaveAllocator.setMemoryTracker(sqlExecutionContext.getMemoryTracker());
                slaveAllocator.reopen();
                setupSlaveLookupMap(masterCursor, slaveCursor);
            }
            this.masterRecord = masterCursor.getRecord();
            joinRecord.of(masterRecord, groupByRecord);
            slaveTimeFrameHelper.of(slaveCursor);
            internalJoinRecord.of(masterRecord, slaveTimeFrameHelper.getRecord());
            joinSymbolTableSource.of(masterCursor, slaveTimeFrameHelper.getSymbolTableSource());
            Function.init(groupByFunctions, joinSymbolTableSource, sqlExecutionContext, null);
            circuitBreaker = sqlExecutionContext.getCircuitBreaker();
            lastSlaveTimestamp = Long.MIN_VALUE;
            indexRebuildCount = 0;

            // Adopt master/slave last so an init() throw above can't double-free them via the getCursor() catch.
            this.masterCursor = masterCursor;
            this.slaveCursor = slaveCursor;
        }
    }

    private class WindowJoinWithPrevailingAndJoinFilterFastRecordCursor extends WindowJoinFastRecordCursor {
        private int prevailingFrameIndex = -1;
        private long prevailingRowIndex = Long.MIN_VALUE;

        public WindowJoinWithPrevailingAndJoinFilterFastRecordCursor(
                @NotNull CairoConfiguration configuration,
                @Nullable IntList columnIndex,
                int columnSplit,
                int masterTimestampIndex,
                int slaveTimestampIndex,
                int masterTimestampType,
                int slaveTimestampType,
                @NotNull ObjList<GroupByFunction> groupByFunctions,
                @NotNull GroupByFunctionsUpdater groupByFunctionsUpdater,
                @NotNull SimpleMapValue value,
                int valueCount
        ) {
            super(
                    configuration,
                    columnIndex,
                    columnSplit,
                    masterTimestampIndex,
                    slaveTimestampIndex,
                    masterTimestampType,
                    slaveTimestampType,
                    groupByFunctions,
                    groupByFunctionsUpdater,
                    value,
                    valueCount
            );
        }

        @Override
        public boolean hasNext() {
            if (!masterCursor.hasNext()) {
                return false;
            }

            // Aggregate the slave rows over [slaveTimestampLo; masterTimestampHi]; the index behind them spans the wider lookahead horizon.
            long masterTimestamp = masterRecord.getTimestamp(masterTimestampIndex);
            long slaveTimestampLo = scaleTimestamp(subtractSaturating(masterTimestamp, windowLo), masterTimestampScale);
            long masterTimestampHi = scaleTimestamp(addSaturating(masterTimestamp, windowHi), masterTimestampScale);

            if (masterTimestampHi > lastSlaveTimestamp) {
                indexRebuildCount++;
                // Only the index rebuild reads the lookahead horizon; the reuse path never does.
                final long slaveTimestampHi = scaleTimestamp(indexLookaheadHi(masterTimestamp), masterTimestampScale);
                slaveData.clear();
                slaveAllocator.clear();
                lastSlaveTimestamp = Long.MIN_VALUE;
                final Record slaveRecord = slaveTimeFrameHelper.getRecord();
                long slaveRowIndex = slaveTimeFrameHelper.findRowLo(slaveTimestampLo, slaveTimestampHi, true);
                // Seeded per INDEX_COMPLETE's rules; the scan below has the final say.
                boolean isIndexComplete = slaveTimeFrameHelper.isFrameCursorExhausted();
                prevailingFrameIndex = slaveTimeFrameHelper.getPrevailingFrameIndex();
                prevailingRowIndex = slaveTimeFrameHelper.getPrevailingRowIndex();
                if (slaveRowIndex != Long.MIN_VALUE) {
                    long baseSlaveRowId = Rows.toRowID(slaveTimeFrameHelper.getTimeFrameIndex(), 0);
                    slaveTimeFrameHelper.recordAt(baseSlaveRowId);
                    for (; ; ) {
                        slaveTimeFrameHelper.recordAtRowIndex(slaveRowIndex);
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        final long slaveTimestamp = scaleTimestamp(slaveRecord.getTimestamp(slaveTimestampIndex), slaveTimestampScale);
                        if (slaveTimestamp > slaveTimestampHi) {
                            break;
                        }

                        final int slaveKey = slaveRecord.getInt(slaveSymbolIndex);
                        final int matchingMasterKey = slaveSymbolLookupMap.get(toSymbolMapKey(slaveKey));
                        if (matchingMasterKey != StaticSymbolTable.VALUE_NOT_FOUND) {
                            final int idx = toSymbolMapKey(matchingMasterKey);
                            slaveTimestamps.of(slaveData.get(idx, 1));
                            slaveRowIds.of(slaveData.get(idx, 0));
                            slaveTimestamps.add(slaveTimestamp);
                            slaveRowIds.add(baseSlaveRowId + slaveRowIndex);
                            slaveData.put(idx, 1, slaveTimestamps.ptr());
                            slaveData.put(idx, 0, slaveRowIds.ptr());
                        }

                        if (++slaveRowIndex >= slaveTimeFrameHelper.getTimeFrameRowHi()) {
                            if (!slaveTimeFrameHelper.nextFrame(slaveTimestampHi)) {
                                // Only a slave that ran out of rows completes the index; see INDEX_COMPLETE.
                                isIndexComplete = slaveTimeFrameHelper.isFrameCursorExhausted();
                                break;
                            }
                            slaveRowIndex = slaveTimeFrameHelper.getTimeFrameRowLo();
                            baseSlaveRowId = Rows.toRowID(slaveTimeFrameHelper.getTimeFrameIndex(), 0);
                            // don't forget to switch the record to the new frame
                            slaveTimeFrameHelper.recordAt(baseSlaveRowId);
                        }
                    }
                }
                if (isIndexComplete) {
                    lastSlaveTimestamp = INDEX_COMPLETE;
                } else {
                    // The horizon searched, not the last row found; see INDEX_COMPLETE.
                    lastSlaveTimestamp = slaveTimestampHi;
                }
            }

            groupByFunctionsUpdater.updateEmpty(value);
            value.setNew(true);

            final int masterKey = internalJoinRecord.getInt(masterSymbolIndex);
            final int idx = toSymbolMapKey(masterKey);
            final long rowIdsPtr = slaveData.get(idx, 0);
            final long timestampsPtr = slaveData.get(idx, 1);

            boolean needToFindPrevailing = true;
            if (rowIdsPtr != 0) {
                slaveRowIds.of(rowIdsPtr);
                assert slaveRowIds.size() > 0;
                slaveTimestamps.of(timestampsPtr);
                assert slaveTimestamps.size() > 0;

                long rowLo = slaveData.get(idx, 2);
                rowLo = Vect.binarySearch64Bit(slaveTimestamps.dataPtr(), slaveTimestampLo, rowLo, slaveTimestamps.size() - 1, Vect.BIN_SEARCH_SCAN_UP);
                rowLo = rowLo < 0 ? -rowLo - 1 : rowLo;
                slaveData.put(idx, 2, rowLo);
                long rowHi = Vect.binarySearch64Bit(slaveTimestamps.dataPtr(), masterTimestampHi, rowLo, slaveTimestamps.size() - 1, Vect.BIN_SEARCH_SCAN_DOWN);
                rowHi = rowHi < 0 ? -rowHi - 1 : rowHi + 1;

                if (rowLo < rowHi) {
                    // First, check if one of the first rows matching the join filter is also at the slaveTimestampLo timestamp.
                    // If so, we don't need to do backward scan to find the prevailing row.
                    long adjustedRowLo = rowLo;
                    for (long i = rowLo; i < rowHi; i++) {
                        if (slaveTimestamps.get(i) > slaveTimestampLo) {
                            break;
                        }
                        adjustedRowLo++;
                        final long slaveRowId = slaveRowIds.get(i);
                        slaveTimeFrameHelper.recordAt(slaveRowId);
                        if (joinFilter.getBool(internalJoinRecord)) {
                            groupByFunctionsUpdater.updateNew(value, internalJoinRecord, slaveRowId);
                            value.setNew(false);
                            needToFindPrevailing = false;
                            break;
                        }
                    }

                    // Do a backward scan to find the prevailing row.
                    if (needToFindPrevailing) {
                        // First check the accumulated row ids.
                        for (long i = rowLo - 1; i >= 0; i--) {
                            final long slaveRowId = slaveRowIds.get(i);
                            slaveTimeFrameHelper.recordAt(slaveRowId);
                            if (joinFilter.getBool(internalJoinRecord)) {
                                groupByFunctionsUpdater.updateNew(value, internalJoinRecord, slaveRowId);
                                value.setNew(false);
                                needToFindPrevailing = false;
                                break;
                            }
                        }
                        // If no luck, do the backward scan.
                        if (needToFindPrevailing) {
                            findPrevailingForMasterRow(
                                    slaveTimeFrameHelper,
                                    slaveTimeFrameHelper.getRecord(),
                                    slaveSymbolIndex,
                                    slaveSymbolLookupMap,
                                    prevailingFrameIndex,
                                    prevailingRowIndex,
                                    masterKey,
                                    joinFilter,
                                    internalJoinRecord,
                                    groupByFunctionsUpdater,
                                    value
                            );
                        }
                    }

                    // At last, process time window rows.
                    for (long i = adjustedRowLo; i < rowHi; i++) {
                        final long slaveRowId = slaveRowIds.get(i);
                        slaveTimeFrameHelper.recordAt(slaveRowId);
                        if (joinFilter.getBool(internalJoinRecord)) {
                            if (value.isNew()) {
                                groupByFunctionsUpdater.updateNew(value, internalJoinRecord, slaveRowId);
                                value.setNew(false);
                            } else {
                                groupByFunctionsUpdater.updateExisting(value, internalJoinRecord, slaveRowId);
                            }
                        }
                    }
                } else {
                    // There are no slave rows corresponding to the time window.
                    // Let's find the prevailing value.

                    // First, check the accumulated row ids.
                    for (long i = rowLo - 1; i >= 0; i--) {
                        final long slaveRowId = slaveRowIds.get(i);
                        slaveTimeFrameHelper.recordAt(slaveRowId);
                        if (joinFilter.getBool(internalJoinRecord)) {
                            groupByFunctionsUpdater.updateNew(value, internalJoinRecord, slaveRowId);
                            value.setNew(false);
                            needToFindPrevailing = false;
                            break;
                        }
                    }
                    // If the prevailing row is not there, we have to do the backward scan.
                    if (needToFindPrevailing) {
                        findPrevailingForMasterRow(
                                slaveTimeFrameHelper,
                                slaveTimeFrameHelper.getRecord(),
                                slaveSymbolIndex,
                                slaveSymbolLookupMap,
                                prevailingFrameIndex,
                                prevailingRowIndex,
                                masterKey,
                                joinFilter,
                                internalJoinRecord,
                                groupByFunctionsUpdater,
                                value
                        );
                    }
                }
            } else {
                // There are no slave rows corresponding to the master page frame for the symbol.
                // Let's find the prevailing value.
                findPrevailingForMasterRow(
                        slaveTimeFrameHelper,
                        slaveTimeFrameHelper.getRecord(),
                        slaveSymbolIndex,
                        slaveSymbolLookupMap,
                        prevailingFrameIndex,
                        prevailingRowIndex,
                        masterKey,
                        joinFilter,
                        internalJoinRecord,
                        groupByFunctionsUpdater,
                        value
                );
            }

            return true;
        }
    }

    private class WindowJoinWithPrevailingFastRecordCursor extends WindowJoinFastRecordCursor {
        private final WindowJoinPrevailingCache prevailingCache;

        public WindowJoinWithPrevailingFastRecordCursor(
                @NotNull CairoConfiguration configuration,
                @Nullable IntList columnIndex,
                int columnSplit,
                int masterTimestampIndex,
                int slaveTimestampIndex,
                int masterTimestampType,
                int slaveTimestampType,
                @NotNull ObjList<GroupByFunction> groupByFunctions,
                @NotNull GroupByFunctionsUpdater groupByFunctionsUpdater,
                @NotNull SimpleMapValue value,
                int valueCount
        ) {
            super(
                    configuration,
                    columnIndex,
                    columnSplit,
                    masterTimestampIndex,
                    slaveTimestampIndex,
                    masterTimestampType,
                    slaveTimestampType,
                    groupByFunctions,
                    groupByFunctionsUpdater,
                    value,
                    valueCount
            );

            // super() already holds the two native maps (and its own allocators). If the cache's
            // eager DirectIntLongHashMap malloc throws, close() must free them: super.close() frees
            // the maps and this class's close() frees the (still-null, no-op) cache.
            try {
                this.prevailingCache = new WindowJoinPrevailingCache();
            } catch (Throwable th) {
                close();
                throw th;
            }
        }

        @Override
        public void close() {
            Throwable failure = null;
            try {
                super.close();
            } catch (Throwable th) {
                failure = th;
            }
            failure = Misc.freeBestEffort(failure, prevailingCache);
            CairoException.rethrowCleanupFailure(failure);
        }

        @Override
        public boolean hasNext() {
            if (!masterCursor.hasNext()) {
                return false;
            }

            // Aggregate the slave rows over [slaveTimestampLo; masterTimestampHi]; the index behind them spans the wider lookahead horizon.
            long masterTimestamp = masterRecord.getTimestamp(masterTimestampIndex);
            long slaveTimestampLo = scaleTimestamp(subtractSaturating(masterTimestamp, windowLo), masterTimestampScale);
            long masterTimestampHi = scaleTimestamp(addSaturating(masterTimestamp, windowHi), masterTimestampScale);
            final Record slaveRecord = slaveTimeFrameHelper.getRecord();

            if (masterTimestampHi > lastSlaveTimestamp) {
                indexRebuildCount++;
                // Only the index rebuild reads the lookahead horizon; the reuse path never does.
                final long slaveTimestampHi = scaleTimestamp(indexLookaheadHi(masterTimestamp), masterTimestampScale);
                slaveData.clear();
                slaveAllocator.clear();
                lastSlaveTimestamp = Long.MIN_VALUE;
                long slaveRowIndex = slaveTimeFrameHelper.findRowLo(slaveTimestampLo, slaveTimestampHi, true);
                // Seeded per INDEX_COMPLETE's rules; the scan below has the final say.
                boolean isIndexComplete = slaveTimeFrameHelper.isFrameCursorExhausted();
                final int prevailingFrameIndex = slaveTimeFrameHelper.getPrevailingFrameIndex();
                final long prevailingRowIndex = slaveTimeFrameHelper.getPrevailingRowIndex();
                prevailingCache.of(prevailingFrameIndex, prevailingRowIndex);

                if (slaveRowIndex != Long.MIN_VALUE) {
                    long baseSlaveRowId = Rows.toRowID(slaveTimeFrameHelper.getTimeFrameIndex(), 0);
                    slaveTimeFrameHelper.recordAt(baseSlaveRowId);
                    for (; ; ) {
                        slaveTimeFrameHelper.recordAtRowIndex(slaveRowIndex);
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        final long slaveTimestamp = scaleTimestamp(slaveRecord.getTimestamp(slaveTimestampIndex), slaveTimestampScale);
                        if (slaveTimestamp > slaveTimestampHi) {
                            break;
                        }

                        final int slaveKey = slaveRecord.getInt(slaveSymbolIndex);
                        final int matchingMasterKey = slaveSymbolLookupMap.get(toSymbolMapKey(slaveKey));
                        if (matchingMasterKey != StaticSymbolTable.VALUE_NOT_FOUND) {
                            final int idx = toSymbolMapKey(matchingMasterKey);
                            slaveTimestamps.of(slaveData.get(idx, 1));
                            slaveRowIds.of(slaveData.get(idx, 0));
                            slaveTimestamps.add(slaveTimestamp);
                            slaveRowIds.add(baseSlaveRowId + slaveRowIndex);
                            slaveData.put(idx, 1, slaveTimestamps.ptr());
                            slaveData.put(idx, 0, slaveRowIds.ptr());
                        }

                        if (++slaveRowIndex >= slaveTimeFrameHelper.getTimeFrameRowHi()) {
                            if (!slaveTimeFrameHelper.nextFrame(slaveTimestampHi)) {
                                // Only a slave that ran out of rows completes the index; see INDEX_COMPLETE.
                                isIndexComplete = slaveTimeFrameHelper.isFrameCursorExhausted();
                                break;
                            }
                            slaveRowIndex = slaveTimeFrameHelper.getTimeFrameRowLo();
                            baseSlaveRowId = Rows.toRowID(slaveTimeFrameHelper.getTimeFrameIndex(), 0);
                            // don't forget to switch the record to the new frame
                            slaveTimeFrameHelper.recordAt(baseSlaveRowId);
                        }
                    }
                }
                if (isIndexComplete) {
                    lastSlaveTimestamp = INDEX_COMPLETE;
                } else {
                    // The horizon searched, not the last row found; see INDEX_COMPLETE.
                    lastSlaveTimestamp = slaveTimestampHi;
                }
            }

            groupByFunctionsUpdater.updateEmpty(value);
            value.setNew(true);

            final int masterKey = internalJoinRecord.getInt(masterSymbolIndex);
            final int idx = toSymbolMapKey(masterKey);
            final long rowIdsPtr = slaveData.get(idx, 0);
            final long timestampsPtr = slaveData.get(idx, 1);

            if (rowIdsPtr != 0) {
                slaveRowIds.of(rowIdsPtr);
                assert slaveRowIds.size() > 0;
                slaveTimestamps.of(timestampsPtr);
                assert slaveTimestamps.size() > 0;

                long rowLo = slaveData.get(idx, 2);
                rowLo = Vect.binarySearch64Bit(slaveTimestamps.dataPtr(), slaveTimestampLo, rowLo, slaveTimestamps.size() - 1, Vect.BIN_SEARCH_SCAN_UP);
                rowLo = rowLo < 0 ? -rowLo - 1 : rowLo;
                slaveData.put(idx, 2, rowLo);
                long rowHi = Vect.binarySearch64Bit(slaveTimestamps.dataPtr(), masterTimestampHi, rowLo, slaveTimestamps.size() - 1, Vect.BIN_SEARCH_SCAN_DOWN);
                rowHi = rowHi < 0 ? -rowHi - 1 : rowHi + 1;

                if (rowLo >= rowHi || slaveTimestamps.get(rowLo) > slaveTimestampLo) {
                    // No rows in the time window or the first row has timestamp higher than the low window boundary.
                    // In both cases we need to include the prevailing value.
                    if (rowLo > 0) {
                        // Yay! We already have the prevailing value in the in-memory index.
                        rowLo--;
                    } else {
                        // There are no slave rows corresponding to the time window for the symbol.
                        // Let's find the prevailing value.
                        final long slaveRowId = prevailingCache.findPrevailingSlaveRowId(
                                slaveTimeFrameHelper,
                                slaveRecord,
                                slaveSymbolIndex,
                                slaveSymbolLookupMap,
                                masterKey
                        );
                        if (slaveRowId != Long.MIN_VALUE) {
                            slaveTimeFrameHelper.recordAt(slaveRowId);
                            groupByFunctionsUpdater.updateNew(value, internalJoinRecord, slaveRowId);
                            value.setNew(false);
                        }
                    }
                }

                if (rowLo < rowHi) {
                    for (long i = rowLo; i < rowHi; i++) {
                        final long slaveRowId = slaveRowIds.get(i);
                        slaveTimeFrameHelper.recordAt(slaveRowId);
                        if (value.isNew()) {
                            groupByFunctionsUpdater.updateNew(value, internalJoinRecord, slaveRowId);
                            value.setNew(false);
                        } else {
                            groupByFunctionsUpdater.updateExisting(value, internalJoinRecord, slaveRowId);
                        }
                    }
                }
            } else {
                // There are no slave rows corresponding to the master page frame for the symbol.
                // Let's find the prevailing value.
                final long slaveRowId = prevailingCache.findPrevailingSlaveRowId(
                        slaveTimeFrameHelper,
                        slaveRecord,
                        slaveSymbolIndex,
                        slaveSymbolLookupMap,
                        masterKey
                );
                if (slaveRowId != Long.MIN_VALUE) {
                    slaveTimeFrameHelper.recordAt(slaveRowId);
                    groupByFunctionsUpdater.updateNew(value, internalJoinRecord, slaveRowId);
                }
            }

            return true;
        }

        @Override
        public void toTop() {
            super.toTop();
            prevailingCache.clear();
        }

        @Override
        void of(RecordCursor masterCursor, TimeFrameCursor slaveCursor, SqlExecutionContext sqlExecutionContext) throws SqlException {
            prevailingCache.setMemoryTracker(sqlExecutionContext.getMemoryTracker());
            prevailingCache.reopen();
            super.of(masterCursor, slaveCursor, sqlExecutionContext);
        }
    }
}
