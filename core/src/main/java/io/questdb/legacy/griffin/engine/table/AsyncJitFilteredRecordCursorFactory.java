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

package io.questdb.legacy.griffin.engine.table;

import io.questdb.MessageBus;
import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.PageFrameReduceTask;
import io.questdb.cairo.sql.async.PageFrameReduceTaskFactory;
import io.questdb.cairo.sql.async.PageFrameReducer;
import io.questdb.cairo.sql.async.PageFrameSequence;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.AsyncFilterUtils;
import io.questdb.jit.CompiledCountOnlyFilter;
import io.questdb.jit.CompiledFilter;
import io.questdb.legacy.cairo.sql.LegacyRecordCursorFactory;
import io.questdb.legacy.cairo.sql.RecordFanOut;
import io.questdb.legacy.cairo.sql.TailWindowCursor;
import io.questdb.legacy.cairo.sql.TailWindowSource;
import io.questdb.legacy.griffin.model.ExpressionNode;
import io.questdb.mp.SCSequence;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import static io.questdb.cairo.sql.PartitionFrameCursorFactory.*;

public class AsyncJitFilteredRecordCursorFactory extends AbstractRecordCursorFactory implements LegacyRecordCursorFactory, TailWindowSource {
    private static final PageFrameReducer REDUCER = AsyncJitFilteredRecordCursorFactory::reduce;

    private final CairoConfiguration configuration;
    private final ExpressionNode filterExpr;
    private final int limitLoPos;
    private final int maxNegativeLimit;
    private final int sharedQueryWorkerCount;
    private RecordCursorFactory base;
    private ObjList<Function> bindVarFunctions;
    private MemoryCARW bindVarMemory;
    private CompiledCountOnlyFilter compiledCountOnlyFilter;
    private CompiledFilter compiledFilter;
    private AsyncFilteredRecordCursor cursor;
    // counts the rows above the scan for a fan-out limit, see setFanOut()
    private RecordFanOut fanOut;
    // the negative LIMIT of the rows above the scan, see setFanOutLimit()
    private Function fanOutLimitFunction;
    private Function filter;
    private PageFrameSequence<AsyncJitFilterAtom> frameSequence;
    private boolean isTailWindowArmed;
    private Function limitLoFunction;
    private AsyncFilteredNegativeLimitRecordCursor negativeLimitCursor;
    private DirectLongList negativeLimitRows;
    private AsyncTailWindowRecordCursor openedTailWindowCursor;
    private AsyncTailWindowRecordCursor tailWindowCursor;
    private long tailWindowNeed;

    public AsyncJitFilteredRecordCursorFactory(
            @NotNull CairoEngine engine,
            @NotNull CairoConfiguration configuration,
            @NotNull MessageBus messageBus,
            @NotNull RecordCursorFactory base,
            @NotNull ObjList<Function> bindVarFunctions,
            @NotNull CompiledFilter compiledFilter,
            @NotNull CompiledCountOnlyFilter compiledCountOnlyFilter,
            @NotNull Function filter,
            @NotNull IntHashSet filterUsedColumnIndexes,
            @NotNull PageFrameReduceTaskFactory reduceTaskFactory,
            @Nullable ObjList<Function> perWorkerFilters,
            @NotNull ExpressionNode filterExpr,
            @Nullable Function limitLoFunction,
            int limitLoPos,
            int workerCount,
            boolean enablePreTouch
    ) {
        super(base.getMetadata());
        assert !(base instanceof FilteredRecordCursorFactory);
        assert !(base instanceof AsyncJitFilteredRecordCursorFactory);
        this.configuration = configuration;
        this.base = base;
        this.compiledFilter = compiledFilter;
        this.compiledCountOnlyFilter = compiledCountOnlyFilter;
        this.filter = filter;
        this.filterExpr = filterExpr;
        this.bindVarFunctions = bindVarFunctions;
        // A throw part-way through this constructor never returns the factory, so _close() never runs
        // and everything allocated up to that point is unreachable: the bind variable memory is
        // native, and a per-worker filter can hold native memory of its own. The caller frees what it
        // passed in - the compiled filters, the filter, the bind variable functions and the base
        // factory - so build the rest into locals and release them here.
        //
        // The caller retains the per-worker filter list until this constructor returns. Once the atom
        // takes the filters, its failure paths close them and null the list slots, so the caller can
        // safely close any remaining entries. The atom belongs to the frame sequence from the moment
        // the PageFrameSequence constructor is entered: that constructor closes the atom on its own
        // failure path, and close() closes it afterwards. Nothing that can throw sits between the two
        // calls, so isPerWorkerFiltersOwned covers the whole gap and every object below is closed
        // exactly once on every path.
        MemoryCARW bindVarMemory = null;
        AsyncFilteredRecordCursor cursor = null;
        AsyncFilteredNegativeLimitRecordCursor negativeLimitCursor = null;
        PageFrameSequence<AsyncJitFilterAtom> frameSequence = null;
        final int maxNegativeLimit;
        boolean isPerWorkerFiltersOwned = true;
        try {
            cursor = new AsyncFilteredRecordCursor(configuration, filter, base.getScanDirection(), workerCount);
            negativeLimitCursor = new AsyncFilteredNegativeLimitRecordCursor(configuration, base.getScanDirection(), workerCount);
            bindVarMemory = Vm.getCARWInstance(
                    configuration.getSqlJitBindVarsMemoryPageSize(),
                    configuration.getSqlJitBindVarsMemoryMaxPages(),
                    MemoryTag.NATIVE_JIT
            );
            final int columnCount = base.getMetadata().getColumnCount();
            final IntList columnTypes = new IntList(columnCount);
            for (int i = 0; i < columnCount; i++) {
                int columnType = base.getMetadata().getColumnType(i);
                columnTypes.add(columnType);
            }
            final AsyncJitFilterAtom atom = new AsyncJitFilterAtom(
                    configuration,
                    filter,
                    filterUsedColumnIndexes,
                    perWorkerFilters,
                    compiledFilter,
                    compiledCountOnlyFilter,
                    bindVarMemory,
                    bindVarFunctions,
                    columnTypes,
                    enablePreTouch
            );
            isPerWorkerFiltersOwned = false;
            frameSequence = new PageFrameSequence<>(
                    engine,
                    configuration,
                    messageBus,
                    atom,
                    REDUCER,
                    reduceTaskFactory,
                    workerCount,
                    PageFrameReduceTask.TYPE_FILTER
            );
            maxNegativeLimit = configuration.getSqlMaxNegativeLimit();
        } catch (Throwable th) {
            Misc.free(frameSequence, th);
            if (isPerWorkerFiltersOwned) {
                Misc.freeObjList(perWorkerFilters, th);
            }
            Misc.free(bindVarMemory, th);
            // The cursors are not open yet, and close() frees their records only once they are, so
            // release the records directly - the same call halfClose() makes on the open factory.
            freeRecordsBestEffort(th, cursor);
            freeRecordsBestEffort(th, negativeLimitCursor);
            throw th;
        }
        this.cursor = cursor;
        this.negativeLimitCursor = negativeLimitCursor;
        this.bindVarMemory = bindVarMemory;
        this.frameSequence = frameSequence;
        this.limitLoFunction = limitLoFunction;
        this.limitLoPos = limitLoPos;
        this.maxNegativeLimit = maxNegativeLimit;
        this.sharedQueryWorkerCount = workerCount;
    }

    @Override
    public void armTailWindow(long need) {
        this.isTailWindowArmed = true;
        this.tailWindowNeed = need;
        this.openedTailWindowCursor = null;
    }

    @Override
    public void changePageFrameSizes(int minRows, int maxRows) {
        base.changePageFrameSizes(minRows, maxRows);
    }

    @Override
    public @Nullable TailWindowCursor consumeOpenedTailWindowCursor() {
        final TailWindowCursor opened = this.openedTailWindowCursor;
        this.openedTailWindowCursor = null;
        return opened;
    }

    @Override
    public void disarmTailWindow() {
        this.isTailWindowArmed = false;
        this.tailWindowNeed = 0;
    }

    @Override
    public PageFrameSequence<AsyncJitFilterAtom> execute(SqlExecutionContext executionContext, SCSequence collectSubSeq, int order) throws SqlException {
        return frameSequence.of(base, executionContext, collectSubSeq, order);
    }

    @Override
    @TestOnly
    public AsyncJitFilterAtom getAtom() {
        return frameSequence.getAtom();
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return base;
    }

    @Override
    public ObjList<Function> getBindVarFunctions() {
        return bindVarFunctions;
    }

    @Override
    public MemoryCARW getBindVarMemory() {
        return bindVarMemory;
    }

    @Override
    public CompiledFilter getCompiledFilter() {
        return compiledFilter;
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        // Consult the breaker at open, so a scan over an empty table still observes cancellation.
        executionContext.getCircuitBreaker().statefulThrowExceptionIfTrippedTimeThrottledOrYield();
        // see AsyncFilteredRecordCursorFactory.getCursor()
        final AsyncJitFilterAtom atom = frameSequence.getAtom();
        atom.setFanOutRowLimit(0);
        long rowsRemaining;
        int baseOrder = base.getScanDirection() == SCAN_DIRECTION_BACKWARD ? ORDER_DESC : ORDER_ASC;
        if (isTailWindowArmed) {
            assert limitLoFunction == null && fanOutLimitFunction == null;
            // Allocate tailWindowCursor before execute() so an OOM cannot leave frameSequence open
            // and leak its TableReader.
            final AsyncTailWindowRecordCursor twCursor = getTailWindowCursor();
            twCursor.of(execute(executionContext, null, reverse(baseOrder)), tailWindowNeed);
            openedTailWindowCursor = twCursor;
            return twCursor;
        }
        final int order;
        if (limitLoFunction != null) {
            rowsRemaining = readLimitLo(executionContext);
            // A NULL limit means "no limit", matching the unfiltered path (an unset LIMIT :lim
            // bind variable reaches here as NULL). Numbers.LONG_NULL is Long.MIN_VALUE, so it has
            // to be recognised before the sign flip below: negating it overflows back to a
            // negative value that then trips the max-negative-limit guard, turning a working
            // query into an error as soon as a WHERE clause is added.
            if (rowsRemaining == Numbers.LONG_NULL) {
                rowsRemaining = Long.MAX_VALUE;
                order = baseOrder;
            } else if (rowsRemaining > -1) {
                // on negative limit we will be looking for positive number of rows
                // while scanning table from the highest timestamp to the lowest
                order = baseOrder;
            } else {
                order = reverse(baseOrder);
                rowsRemaining = -rowsRemaining;
            }
        } else {
            if (fanOut != null) {
                final long fanOutRowLimit = AsyncFilteredRecordCursorFactory.getFanOutRowLimit(
                        fanOutLimitFunction,
                        frameSequence.getSymbolTableSource(),
                        executionContext,
                        maxNegativeLimit
                );
                if (fanOutRowLimit > 0) {
                    // Allocate negativeLimitRows before execute() so an OOM cannot leave frameSequence open
                    // and leak its TableReader or worker fan-out buffers.
                    final DirectLongList rows = getNegativeLimitRows();
                    atom.setFanOutRowLimit(fanOutRowLimit);
                    negativeLimitCursor.of(execute(executionContext, null, reverse(baseOrder)), fanOutRowLimit, rows, fanOut);
                    return negativeLimitCursor;
                }
            }
            rowsRemaining = Long.MAX_VALUE;
            order = baseOrder;
        }

        if (order != baseOrder && rowsRemaining != Long.MAX_VALUE) {
            // A negative limit is negated above; -Long.MIN_VALUE overflows back to a negative value,
            // so reject rowsRemaining < 0 too instead of letting it slip past the maxNegativeLimit
            // bound and produce an empty cursor.
            if (rowsRemaining < 0 || rowsRemaining > maxNegativeLimit) {
                throw SqlException.position(limitLoPos).put("absolute LIMIT value is too large, maximum allowed value: ").put(maxNegativeLimit);
            }
            // Allocate negativeLimitRows before execute() so an OOM cannot leave frameSequence open.
            final DirectLongList rows = getNegativeLimitRows();
            negativeLimitCursor.of(execute(executionContext, null, order), rowsRemaining, rows, null);
            return negativeLimitCursor;
        }

        cursor.of(execute(executionContext, null, order), rowsRemaining);
        return cursor;
    }

    /**
     * Returns the number of page frame tasks that the open cursor may keep in flight when it
     * fetches its next frame.
     */
    @TestOnly
    public int getDispatchLimit() {
        return cursor.getDispatchLimit();
    }

    /**
     * Returns the number of page frame tasks that the open negative LIMIT cursor may keep in flight when it
     * fetches its next frame.
     */
    @TestOnly
    public int getNegativeLimitDispatchLimit() {
        return negativeLimitCursor.getDispatchLimit();
    }

    /**
     * Returns the page frames that the open cursor dispatches, once it has fetched its first frame.
     */
    @TestOnly
    public int getFrameCount() {
        return frameSequence.getFrameCount();
    }

    /**
     * Returns the number of page frame tasks dispatched by the open cursor.
     */
    @TestOnly
    public int getDispatchedTaskCount() {
        return frameSequence.getDispatchedTaskCount();
    }

    /**
     * Returns the rows of the given page frame of the open cursor, once it has fetched its first frame.
     */
    @TestOnly
    public long getFrameRowCount(int frameIndex) {
        return frameSequence.getFrameRowCount(frameIndex);
    }

    @Override
    public @NotNull Function getFilter() {
        return filter;
    }

    // Stable iff the retained filter, any fused LIMIT expression, and the base are stable.
    @Override
    public boolean isNonDeterministic() {
        return filter.isNonDeterministic()
                || (limitLoFunction != null && limitLoFunction.isNonDeterministic())
                || base.isNonDeterministic();
    }

    @Override
    public boolean isStableAcrossRewinds() {
        return filter.isStableWithinExecution()
                && RecordCursorFactory.isFunctionStableWithinExecution(limitLoFunction)
                && RecordCursorFactory.isFunctionStableWithinExecution(fanOutLimitFunction)
                && RecordCursorFactory.areFunctionsStableWithinExecution(bindVarFunctions)
                && base.isStableAcrossRewinds();
    }

    @Override
    public boolean isLegacyStableWithinExecution() {
        return filter.isStableWithinExecution()
                && (limitLoFunction == null || limitLoFunction.isStableWithinExecution())
                && base.isLegacyStableWithinExecution();
    }

    @Override
    public int getScanDirection() {
        return base.getScanDirection();
    }

    @Override
    public ExpressionNode getStealFilterExpr() {
        return filterExpr;
    }

    @Override
    public TableToken getTableToken() {
        return base.getTableToken();
    }

    @Override
    public void halfClose() {
        // see AsyncFilteredRecordCursorFactory.halfClose()
        assert fanOutLimitFunction == null;
        Misc.free(frameSequence);
        Misc.free(compiledCountOnlyFilter);
        cursor.freeRecords();
        negativeLimitCursor.freeRecords();
        if (tailWindowCursor != null) {
            tailWindowCursor.freeRecords();
        }
    }

    /**
     * Returns true when the factory holds a fan-out limit that waits for its fan-out, see setFanOutLimit().
     */
    public boolean hasFanOutLimit() {
        return fanOutLimitFunction != null;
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
        return limitLoFunction != null;
    }

    /**
     * Makes the page frames of a read that a parent may stop early, as a LIMIT above announces with
     * RecordCursor#expectLimitedIteration(), start at cairo.sql.page.frame.ramp.start.rows rows and
     * ramp up to their regular size, see PageFrameCursor#rampUpFrameSizes(int). SqlCodeGenerator
     * calls it for the scan ahead of a RIGHT or FULL join, which takes no LIMIT of its own.
     * <p>
     * Skipped when the base produces metadata-only covering-index page frames
     * ({@code !base.producesMaterializedPageFrames()}): those cursors do not ramp frame sizes and
     * require all frames to be listed and their posting readers frozen before decode starts.
     */
    public void rampUpLimitedReads() {
        if (base.producesMaterializedPageFrames()) {
            cursor.rampUpLimitedReads();
        }
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return true;
    }

    /**
     * Hands over the rows above the scan that the fan-out limit counts, and a copy of them for each worker,
     * see AsyncFilteredRecordCursorFactory.setFanOut().
     */
    public void setFanOut(RecordFanOut fanOut, @Nullable AsyncFilterFanOut workerFanOut) {
        assert fanOutLimitFunction != null;
        this.fanOut = fanOut;
        AsyncFilteredRecordCursorFactory.setWorkerFanOut(frameSequence.getAtom(), workerFanOut, base);
    }

    /**
     * Takes over the LIMIT of the rows above the scan, for a factory without a LIMIT of its own, see
     * AsyncFilteredRecordCursorFactory.setFanOutLimit().
     */
    public void setFanOutLimit(@Nullable Function fanOutLimitFunction) {
        assert limitLoFunction == null || fanOutLimitFunction == null;
        this.fanOutLimitFunction = fanOutLimitFunction;
    }

    @Override
    public void releaseStolenFilter() {
        filter = null;
        compiledFilter = null;
        bindVarMemory = null;
        bindVarFunctions = null;
    }

    @Override
    public boolean supportsFilterStealing() {
        return limitLoFunction == null;
    }

    @Override
    public boolean supportsTailWindow() {
        return limitLoFunction == null && fanOutLimitFunction == null && base.supportsReversePageFrameCursor();
    }

    @Override
    public boolean supportsUpdateRowId(TableToken tableToken) {
        return base.supportsUpdateRowId(tableToken);
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Async JIT Filter");
        sink.meta("workers").val(sharedQueryWorkerCount);
        // calc order and limit if possible
        long rowsRemaining;
        int baseOrder = base.getScanDirection() == SCAN_DIRECTION_BACKWARD ? ORDER_DESC : ORDER_ASC;
        int order;
        if (limitLoFunction != null) {
            try {
                rowsRemaining = readLimitLo(sink.getExecutionContext());
            } catch (Exception e) {
                rowsRemaining = Long.MAX_VALUE;
            }
            // A NULL limit means "no limit", exactly as getCursor() treats it. Recognise it before the
            // sign flip: negating Numbers.LONG_NULL (Long.MIN_VALUE) overflows back to itself, which
            // would print a bogus "limit: null" line and reverse the scan direction the plan shows.
            if (rowsRemaining == Numbers.LONG_NULL) {
                rowsRemaining = Long.MAX_VALUE;
                order = baseOrder;
            } else if (rowsRemaining > -1) {
                order = baseOrder;
            } else {
                order = reverse(baseOrder);
                rowsRemaining = -rowsRemaining;
            }
        } else {
            rowsRemaining = Long.MAX_VALUE;
            order = baseOrder;
            final long fanOutRowLimit = AsyncFilteredRecordCursorFactory.getFanOutRowLimitForPlan(
                    fanOut,
                    fanOutLimitFunction,
                    frameSequence.getSymbolTableSource(),
                    sink,
                    maxNegativeLimit
            );
            if (fanOutRowLimit > 0) {
                sink.attr("fan-out limit").val(fanOutRowLimit);
                order = reverse(baseOrder);
            }
        }
        if (rowsRemaining != Long.MAX_VALUE) {
            sink.attr("limit").val(rowsRemaining);
        }
        sink.attr("filter").val(frameSequence.getAtom());
        sink.child(base, order);
    }

    @Override
    public boolean usesCompiledFilter() {
        return true;
    }

    private static void filter(
            int workerId,
            @NotNull PageFrameMemoryRecord record,
            @NotNull PageFrameReduceTask task,
            @NotNull SqlExecutionCircuitBreaker circuitBreaker,
            @Nullable PageFrameSequence<?> stealingFrameSequence
    ) {
        long frameRowCount = task.getFrameRowCount();
        final PageFrameSequence<AsyncJitFilterAtom> frameSequence = task.getFrameSequence(AsyncJitFilterAtom.class);
        final AsyncJitFilterAtom atom = frameSequence.getAtom();
        final DirectLongList rows = task.getFilteredRows();
        rows.clear();
        final boolean owner = stealingFrameSequence != null && stealingFrameSequence == task.getFrameSequence();
        final int filterId = atom.maybeAcquireFilter(workerId, owner, circuitBreaker);

        try {
            final boolean isParquetFrame = task.isParquetFrame();
            final boolean useLateMaterialization = atom.shouldUseLateMaterialization(filterId, isParquetFrame, task.isCountOnly());

            final PageFrameMemory frameMemory;
            if (useLateMaterialization) {
                frameMemory = task.populateFrameMemory(atom.getFilterUsedColumnIndexes());
                // A frame whose row count is inexact reports its decoded count once populated.
                frameRowCount = task.getFrameRowCount();
            } else {
                frameMemory = task.populateFrameMemory();
                // A frame whose row count is inexact reports its decoded count once populated.
                frameRowCount = task.getFrameRowCount();
            }
            record.init(frameMemory);

            if (frameMemory.hasColumnTops() || frameMemory.hasColumnTypeCasts()) {
                // Use Java-based filter in case of a page frame with column tops
                // or type-cast columns (fixed→var conversion not supported in JIT).
                final Function filter = atom.getFilter(filterId);

                if (task.isCountOnly()) {
                    long count = 0;
                    for (long r = 0; r < frameRowCount; r++) {
                        record.setRowIndex(r);
                        if (filter.getBool(record)) {
                            count++;
                        }
                    }
                    task.setFilteredRowCount(count);
                } else { // normal filter task
                    for (long r = 0; r < frameRowCount; r++) {
                        record.setRowIndex(r);
                        if (filter.getBool(record)) {
                            rows.add(r);
                        }
                    }

                    if (isParquetFrame) {
                        atom.getSelectivityStats(filterId).update(rows.size(), frameRowCount);
                    }
                    if (useLateMaterialization && task.populateRemainingColumns(atom.getLateMaterializationSkipColumnIndexes(), rows, true)) {
                        record.init(frameMemory);
                    }
                    task.setFilteredRowCount(rows.size());
                }
                return;
            }

            // Use JIT-compiled filter.
            task.populateJitData();
            final DirectLongList dataAddresses = task.getDataAddresses();
            final DirectLongList auxAddresses = task.getAuxAddresses();

            if (task.isCountOnly()) {
                final long filteredRowCount = atom.compiledCountOnlyFilter.call(
                        dataAddresses.getAddress(),
                        dataAddresses.size(),
                        auxAddresses.getAddress(),
                        atom.bindVarMemory.getAddress(),
                        atom.bindVarFunctions.size(),
                        frameRowCount
                );
                task.setFilteredRowCount(filteredRowCount);
            } else { // normal filter task
                final long filteredRowCount = atom.compiledFilter.call(
                        dataAddresses.getAddress(),
                        dataAddresses.size(),
                        auxAddresses.getAddress(),
                        atom.bindVarMemory.getAddress(),
                        atom.bindVarFunctions.size(),
                        rows.getAddress(),
                        frameRowCount
                );

                rows.setPos(filteredRowCount);
                if (isParquetFrame) {
                    atom.getSelectivityStats(filterId).update(filteredRowCount, frameRowCount);
                }
                if (useLateMaterialization && task.populateRemainingColumns(atom.getLateMaterializationSkipColumnIndexes(), rows, true)) {
                    record.init(frameMemory);
                }

                task.setFilteredRowCount(rows.size());

                // Pre-touch native columns, if asked.
                if (frameMemory.getFrameFormat() == PartitionFormat.NATIVE) {
                    atom.preTouchColumns(record, rows, frameRowCount);
                }
            }
        } finally {
            atom.releaseFilter(filterId);
        }
    }

    // see AsyncFilteredRecordCursorFactory.reduce()
    private static void reduce(
            int workerId,
            @NotNull PageFrameMemoryRecord record,
            @NotNull PageFrameReduceTask task,
            @NotNull SqlExecutionCircuitBreaker circuitBreaker,
            @Nullable PageFrameSequence<?> stealingFrameSequence
    ) {
        filter(workerId, record, task, circuitBreaker, stealingFrameSequence);
        final boolean owner = stealingFrameSequence != null && stealingFrameSequence == task.getFrameSequence();
        task.getFrameSequence(AsyncJitFilterAtom.class).getAtom().countFanOut(workerId, owner, record, task, circuitBreaker);
    }

    @Override
    protected void _close() {
        final RecordCursorFactory base = this.base;
        this.base = null;
        final ObjList<Function> bindVarFunctions = this.bindVarFunctions;
        this.bindVarFunctions = null;
        final MemoryCARW bindVarMemory = this.bindVarMemory;
        this.bindVarMemory = null;
        final CompiledCountOnlyFilter compiledCountOnlyFilter = this.compiledCountOnlyFilter;
        this.compiledCountOnlyFilter = null;
        final CompiledFilter compiledFilter = this.compiledFilter;
        this.compiledFilter = null;
        final AsyncFilteredRecordCursor cursor = this.cursor;
        this.cursor = null;
        final Function filter = this.filter;
        this.filter = null;
        final PageFrameSequence<AsyncJitFilterAtom> frameSequence = this.frameSequence;
        this.frameSequence = null;
        final AsyncFilteredNegativeLimitRecordCursor negativeLimitCursor = this.negativeLimitCursor;
        this.negativeLimitCursor = null;
        final DirectLongList negativeLimitRows = this.negativeLimitRows;
        this.negativeLimitRows = null;
        final AsyncTailWindowRecordCursor tailWindowCursor = this.tailWindowCursor;
        this.tailWindowCursor = null;
        this.openedTailWindowCursor = null;
        // The generator hands the LIMIT advice function over on construction and keeps no
        // reference, so this factory is its only owner. Nothing freed it before, which leaked
        // any LIMIT bound holding native memory on every successful compile.
        final Function limitLoFunction = this.limitLoFunction;
        this.limitLoFunction = null;
        final Function fanOutLimitFunction = this.fanOutLimitFunction;
        this.fanOutLimitFunction = null;
        fanOut = null;

        Throwable failure = Misc.freeBestEffort(null, base);
        failure = Misc.freeBestEffort(failure, negativeLimitRows);
        failure = Misc.freeBestEffort(failure, frameSequence);
        failure = Misc.freeBestEffort(failure, compiledCountOnlyFilter);
        failure = freeRecordsBestEffort(failure, cursor);
        failure = freeRecordsBestEffort(failure, negativeLimitCursor);
        failure = freeRecordsBestEffort(failure, tailWindowCursor);
        failure = Misc.freeBestEffort(failure, compiledFilter);
        failure = Misc.freeBestEffort(failure, filter);
        failure = Misc.freeBestEffort(failure, bindVarMemory);
        failure = Misc.freeObjListBestEffort(failure, bindVarFunctions);
        failure = Misc.freeBestEffort(failure, limitLoFunction);
        failure = Misc.freeBestEffort(failure, fanOutLimitFunction);
        CairoException.rethrowCleanupFailure(failure);
    }

    private DirectLongList getNegativeLimitRows() {
        if (negativeLimitRows == null) {
            negativeLimitRows = new DirectLongList(maxNegativeLimit, MemoryTag.NATIVE_OFFLOAD);
        }
        return negativeLimitRows;
    }

    private AsyncTailWindowRecordCursor getTailWindowCursor() {
        if (tailWindowCursor == null) {
            tailWindowCursor = new AsyncTailWindowRecordCursor(configuration, base.getScanDirection(), sharedQueryWorkerCount);
        }
        return tailWindowCursor;
    }

    // Each call reads the limit once, so it releases the function's cursor state as soon as it has
    // the value.
    private long readLimitLo(SqlExecutionContext executionContext) throws SqlException {
        try {
            limitLoFunction.init(frameSequence.getSymbolTableSource(), executionContext);
            return limitLoFunction.getLong(null);
        } finally {
            limitLoFunction.cursorClosed();
        }
    }

    private static Throwable freeRecordsBestEffort(
            Throwable failure,
            AsyncFilteredRecordCursorFactory.RecordFreer recordFreer
    ) {
        if (recordFreer != null) {
            try {
                recordFreer.freeRecords();
            } catch (Throwable th) {
                if (failure == null) {
                    return th;
                }
                if (failure != th) {
                    failure.addSuppressed(th);
                }
            }
        }
        return failure;
    }

    public static class AsyncJitFilterAtom extends AsyncFilterAtom {
        final ObjList<Function> bindVarFunctions;
        final MemoryCARW bindVarMemory;
        final CompiledCountOnlyFilter compiledCountOnlyFilter;
        final CompiledFilter compiledFilter;
        private boolean isBindVarsInitialized;

        public AsyncJitFilterAtom(
                CairoConfiguration configuration,
                Function filter,
                IntHashSet filterUsedColumnIndexes,
                ObjList<Function> perWorkerFilters,
                CompiledFilter compiledFilter,
                CompiledCountOnlyFilter compiledCountOnlyFilter,
                MemoryCARW bindVarMemory,
                ObjList<Function> bindVarFunctions,
                IntList columnTypes,
                boolean enablePreTouch
        ) {
            super(configuration, filter, filterUsedColumnIndexes, perWorkerFilters, columnTypes, enablePreTouch);
            this.compiledFilter = compiledFilter;
            this.compiledCountOnlyFilter = compiledCountOnlyFilter;
            this.bindVarMemory = bindVarMemory;
            this.bindVarFunctions = bindVarFunctions;
        }

        @Override
        public void clear() {
            Throwable failure = null;
            try {
                super.clear();
            } catch (Throwable th) {
                failure = th;
            }
            if (isBindVarsInitialized) {
                isBindVarsInitialized = false;
                failure = Function.cursorClosedBestEffort(failure, bindVarFunctions);
            }
            CairoException.rethrowCleanupFailure(failure);
        }

        @Override
        public void close() {
            isBindVarsInitialized = false;
            super.close();
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            super.init(symbolTableSource, executionContext);
            isBindVarsInitialized = true;
            try {
                Function.init(bindVarFunctions, symbolTableSource, executionContext, null);
                AsyncFilterUtils.prepareBindVarMemory(executionContext, symbolTableSource, bindVarFunctions, bindVarMemory);
            } catch (Throwable th) {
                try {
                    clear();
                } catch (Throwable cleanupTh) {
                    Misc.foldCleanupFailure(th, cleanupTh);
                }
                throw th;
            }
        }
    }
}
