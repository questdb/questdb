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
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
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

import java.io.Closeable;

import static io.questdb.cairo.sql.PartitionFrameCursorFactory.*;

public class AsyncFilteredRecordCursorFactory extends AbstractRecordCursorFactory implements LegacyRecordCursorFactory, TailWindowSource {
    @TestOnly
    private static volatile Runnable constructorFailureHookForTesting;
    private static final PageFrameReducer REDUCER = AsyncFilteredRecordCursorFactory::reduce;
    private final CairoConfiguration configuration;
    private final ExpressionNode filterExpr;
    private final int limitLoPos;
    private final int maxNegativeLimit;
    private final int workerCount;
    private RecordCursorFactory base;
    private AsyncFilteredRecordCursor cursor;
    // counts the rows above the scan for a fan-out limit, see setFanOut()
    private RecordFanOut fanOut;
    // the negative LIMIT of the rows above the scan, see setFanOutLimit()
    private Function fanOutLimitFunction;
    private Function filter;
    private PageFrameSequence<AsyncFilterAtom> frameSequence;
    private boolean isTailWindowArmed;
    private Function limitLoFunction;
    private AsyncFilteredNegativeLimitRecordCursor negativeLimitCursor;
    private DirectLongList negativeLimitRows;
    private AsyncTailWindowRecordCursor openedTailWindowCursor;
    private AsyncTailWindowRecordCursor tailWindowCursor;
    private long tailWindowNeed;

    public AsyncFilteredRecordCursorFactory(
            @NotNull CairoEngine engine,
            @NotNull CairoConfiguration configuration,
            @NotNull MessageBus messageBus,
            @NotNull RecordCursorFactory base,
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
        final Runnable constructorFailureHook = constructorFailureHookForTesting;
        if (constructorFailureHook != null) {
            constructorFailureHook.run();
        }
        assert !(base instanceof AsyncFilteredRecordCursorFactory);
        this.configuration = configuration;
        this.base = base;
        this.filter = filter;
        this.filterExpr = filterExpr;
        // A throw part-way through this constructor never returns the factory, so _close() never runs
        // and everything allocated up to that point is unreachable: the cursors hold native records
        // and page frame memory, and a per-worker filter can hold native memory of its own. The
        // caller frees what it passed in (the filter and the base factory), so build the rest into
        // locals and release them here.
        //
        // The caller retains the per-worker filter list until this constructor returns. Once the atom
        // takes the filters, its failure paths close them and null the list slots, so the caller can
        // safely close any remaining entries. The atom belongs to the frame sequence from the moment
        // the PageFrameSequence constructor is entered: that constructor closes the atom on its own
        // failure path, and close() closes it afterwards. Nothing that can throw sits between the two
        // calls, so isPerWorkerFiltersOwned covers the whole gap and every object below is closed
        // exactly once on every path.
        AsyncFilteredRecordCursor cursor = null;
        AsyncFilteredNegativeLimitRecordCursor negativeLimitCursor = null;
        PageFrameSequence<AsyncFilterAtom> frameSequence = null;
        final int maxNegativeLimit;
        boolean isPerWorkerFiltersOwned = true;
        try {
            cursor = new AsyncFilteredRecordCursor(configuration, filter, base.getScanDirection(), workerCount);
            negativeLimitCursor = new AsyncFilteredNegativeLimitRecordCursor(configuration, base.getScanDirection(), workerCount);
            final int columnCount = base.getMetadata().getColumnCount();
            final IntList columnTypes = new IntList(columnCount);
            for (int i = 0; i < columnCount; i++) {
                int columnType = base.getMetadata().getColumnType(i);
                columnTypes.add(columnType);
            }
            final AsyncFilterAtom atom = new AsyncFilterAtom(
                    configuration,
                    filter,
                    filterUsedColumnIndexes,
                    perWorkerFilters,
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
            if (isPerWorkerFiltersOwned) {
                Misc.freeObjList(perWorkerFilters, th);
            }
            // The cursors are not open yet, and close() frees their records only once they are, so
            // release the records directly - the same call halfClose() makes on the open factory.
            halfCloseBestEffort(th, frameSequence, cursor, negativeLimitCursor);
            throw th;
        }
        this.cursor = cursor;
        this.negativeLimitCursor = negativeLimitCursor;
        this.frameSequence = frameSequence;
        this.limitLoPos = limitLoPos;
        this.maxNegativeLimit = maxNegativeLimit;
        // Assigned last: _close() frees this field, so it must not be set before a statement that
        // can still throw, or the caller's own free would become a double free.
        this.limitLoFunction = limitLoFunction;
        this.workerCount = workerCount;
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
    public PageFrameSequence<AsyncFilterAtom> execute(SqlExecutionContext executionContext, SCSequence collectSubSeq, int order) throws SqlException {
        return frameSequence.of(base, executionContext, collectSubSeq, order);
    }

    @Override
    @TestOnly
    public AsyncFilterAtom getAtom() {
        return frameSequence.getAtom();
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return base;
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        // Consult the breaker at open, so a scan over an empty table still observes cancellation.
        executionContext.getCircuitBreaker().statefulThrowExceptionIfTrippedTimeThrottledOrYield();
        // Only the read of a fan-out limit counts the rows above the scan, see AsyncFilterFanOut. A read that
        // failed to open left its limit behind, as it cleared no state, so every read sets its own.
        final AsyncFilterAtom atom = frameSequence.getAtom();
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
                final long fanOutRowLimit = getFanOutRowLimit(fanOutLimitFunction, frameSequence.getSymbolTableSource(), executionContext, maxNegativeLimit);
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
        // A parent that steals the filter drops this factory. supportsFilterStealing() rules out the LIMIT,
        // and no parent that steals takes the filter of the first table of a level with UNNEST, the only one
        // with a fan-out limit, see SqlCodeGenerator.attachUnnestFanOut().
        assert fanOutLimitFunction == null;
        Throwable failure = halfCloseBestEffort(null, frameSequence, cursor, negativeLimitCursor);
        failure = freeRecordsBestEffort(failure, tailWindowCursor);
        CairoException.rethrowCleanupFailure(failure);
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
        // The async-filtered cursor services recordAt()/getRecordB() through its own
        // page-frame memory pool (PageFrameMemoryRecord), independent of the base's
        // record-cursor random-access capability. It therefore always supports random
        // access. Delegating to base.recordCursorSupportsRandomAccess() was only ever
        // correct because every page-frame base reported true; a base whose record
        // cursor reports false (e.g. CoveringIndex, whose row cursor throws on recordAt)
        // made this factory wrongly report false while its cursor still serviced
        // recordAt(), violating the cursor random-access contract.
        return true;
    }

    /**
     * Hands over the rows above the scan that the fan-out limit counts, see setFanOutLimit(), and a copy of
     * them for each worker, which the atom takes over: the workers count the rows of their frames with them,
     * see AsyncFilterFanOut. Without copies, the query thread counts the rows of the frames that it collects.
     */
    public void setFanOut(RecordFanOut fanOut, @Nullable AsyncFilterFanOut workerFanOut) {
        assert fanOutLimitFunction != null;
        this.fanOut = fanOut;
        setWorkerFanOut(frameSequence.getAtom(), workerFanOut, base);
    }

    /**
     * Takes over the LIMIT of the rows above the scan, for a factory without a LIMIT of its own. Once
     * setFanOut() hands over the rows above, a negative LIMIT makes the scan collect its last rows until they
     * return the LIMIT rows above, see AsyncFilteredNegativeLimitRecordCursor, and the Limit above takes the
     * last rows of those. Without a fan-out, or with a NULL, a positive, or a negative LIMIT beyond
     * cairo.sql.max.negative.limit, the scan reads every row.
     */
    public void setFanOutLimit(@Nullable Function fanOutLimitFunction) {
        assert limitLoFunction == null || fanOutLimitFunction == null;
        this.fanOutLimitFunction = fanOutLimitFunction;
    }

    @Override
    public void releaseStolenFilter() {
        filter = null;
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
        sink.type("Async Filter");
        sink.meta("workers").val(workerCount);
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
            final long fanOutRowLimit = getFanOutRowLimitForPlan(fanOut, fanOutLimitFunction, frameSequence.getSymbolTableSource(), sink, maxNegativeLimit);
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

    /**
     * Test-only entry point for exercising half-close failure handling without exposing concrete cursors.
     */
    @TestOnly
    public static void halfCloseForTesting(
            Closeable frameSequence,
            RecordFreer cursor,
            RecordFreer negativeLimitCursor
    ) {
        halfClose(frameSequence, cursor, negativeLimitCursor);
    }

    @TestOnly
    public static void setConstructorFailureHookForTesting(@Nullable Runnable hook) {
        constructorFailureHookForTesting = hook;
    }

    // Returns the rows above the scan that a negative fan-out limit asks for, or 0 when the scan reads every
    // row: a NULL or a positive LIMIT, which the Limit above stops through the factories above, or a negative
    // one beyond cairo.sql.max.negative.limit, the size of the buffer of the rows the scan keeps.
    static long getFanOutRowLimit(
            Function fanOutLimitFunction,
            SymbolTableSource symbolTableSource,
            SqlExecutionContext executionContext,
            int maxNegativeLimit
    ) throws SqlException {
        final long limit;
        try {
            fanOutLimitFunction.init(symbolTableSource, executionContext);
            limit = fanOutLimitFunction.getLong(null);
        } finally {
            fanOutLimitFunction.cursorClosed();
        }
        return limit < 0 && limit != Numbers.LONG_NULL && limit >= -maxNegativeLimit ? -limit : 0;
    }

    // getFanOutRowLimit() for the plan, which shows no fan-out limit for a LIMIT that does not evaluate yet,
    // such as an unset bind variable
    static long getFanOutRowLimitForPlan(
            @Nullable RecordFanOut fanOut,
            Function fanOutLimitFunction,
            SymbolTableSource symbolTableSource,
            PlanSink sink,
            int maxNegativeLimit
    ) {
        if (fanOut == null) {
            return 0;
        }
        try {
            return getFanOutRowLimit(fanOutLimitFunction, symbolTableSource, sink.getExecutionContext(), maxNegativeLimit);
        } catch (Exception e) {
            return 0;
        }
    }

    // Hands the copies that the workers count the rows above the scan with over to the atom, with the order of the
    // scan, see setFanOut()
    static void setWorkerFanOut(AsyncFilterAtom atom, @Nullable AsyncFilterFanOut workerFanOut, RecordCursorFactory base) {
        if (workerFanOut != null) {
            workerFanOut.setDescendingOrder(base.getScanDirection() == SCAN_DIRECTION_BACKWARD);
        }
        atom.setFanOut(workerFanOut);
    }

    private static void filter(
            int workerId,
            @NotNull PageFrameMemoryRecord record,
            @NotNull PageFrameReduceTask task,
            @NotNull SqlExecutionCircuitBreaker circuitBreaker,
            @Nullable PageFrameSequence<?> stealingFrameSequence
    ) {
        long frameRowCount = task.getFrameRowCount();
        final AsyncFilterAtom atom = task.getFrameSequence(AsyncFilterAtom.class).getAtom();

        final boolean isParquetFrame = task.isParquetFrame();
        final boolean owner = stealingFrameSequence != null && stealingFrameSequence == task.getFrameSequence();
        final int filterId = atom.maybeAcquireFilter(workerId, owner, circuitBreaker);
        // The slot is held from here on, so everything below belongs inside the try that releases
        // it: populateFrameMemory() navigates to the frame, which decodes parquet and can breach the
        // per-query memory limit. See PerWorkerLocks.acquireSlot().
        try {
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

            final DirectLongList rows = task.getFilteredRows();
            rows.clear();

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

                // Pre-touch native columns, if asked.
                if (frameMemory.getFrameFormat() == PartitionFormat.NATIVE) {
                    atom.preTouchColumns(record, rows, frameRowCount);
                }
            }
        } finally {
            atom.releaseFilter(filterId);
        }
    }

    private static void halfClose(
            Closeable frameSequence,
            RecordFreer cursor,
            RecordFreer negativeLimitCursor
    ) {
        CairoException.rethrowCleanupFailure(halfCloseBestEffort(null, frameSequence, cursor, negativeLimitCursor));
    }

    private static Throwable freeRecordsBestEffort(
            Throwable cleanupFailure,
            @Nullable RecordFreer recordFreer
    ) {
        if (recordFreer != null) {
            try {
                recordFreer.freeRecords();
            } catch (Throwable th) {
                if (cleanupFailure == null) {
                    return th;
                }
                if (cleanupFailure != th) {
                    cleanupFailure.addSuppressed(th);
                }
            }
        }
        return cleanupFailure;
    }

    private static Throwable halfCloseBestEffort(
            Throwable cleanupFailure,
            @Nullable Closeable frameSequence,
            @Nullable RecordFreer cursor,
            @Nullable RecordFreer negativeLimitCursor
    ) {
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, frameSequence);
        cleanupFailure = freeRecordsBestEffort(cleanupFailure, cursor);
        cleanupFailure = freeRecordsBestEffort(cleanupFailure, negativeLimitCursor);
        return cleanupFailure;
    }

    // Filters the frame, then counts the rows above the scan for the rows that the filter kept, when the read
    // counts them, see AsyncFilterFanOut.
    private static void reduce(
            int workerId,
            @NotNull PageFrameMemoryRecord record,
            @NotNull PageFrameReduceTask task,
            @NotNull SqlExecutionCircuitBreaker circuitBreaker,
            @Nullable PageFrameSequence<?> stealingFrameSequence
    ) {
        filter(workerId, record, task, circuitBreaker, stealingFrameSequence);
        final boolean owner = stealingFrameSequence != null && stealingFrameSequence == task.getFrameSequence();
        task.getFrameSequence(AsyncFilterAtom.class).getAtom().countFanOut(workerId, owner, record, task, circuitBreaker);
    }

    /**
     * Test-only abstraction for observable record cleanup in {@link #halfCloseForTesting}.
     */
    @FunctionalInterface
    @TestOnly
    public interface RecordFreer {
        void freeRecords();
    }

    @Override
    protected void _close() {
        final RecordCursorFactory base = this.base;
        this.base = null;
        final AsyncFilteredRecordCursor cursor = this.cursor;
        this.cursor = null;
        final Function filter = this.filter;
        this.filter = null;
        final PageFrameSequence<AsyncFilterAtom> frameSequence = this.frameSequence;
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

        Throwable cleanupFailure = Misc.freeBestEffort(null, base);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, negativeLimitRows);
        cleanupFailure = halfCloseBestEffort(cleanupFailure, frameSequence, cursor, negativeLimitCursor);
        cleanupFailure = freeRecordsBestEffort(cleanupFailure, tailWindowCursor);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, filter);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, limitLoFunction);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, fanOutLimitFunction);
        CairoException.rethrowCleanupFailure(cleanupFailure);
    }

    private DirectLongList getNegativeLimitRows() {
        if (negativeLimitRows == null) {
            negativeLimitRows = new DirectLongList(maxNegativeLimit, MemoryTag.NATIVE_OFFLOAD);
        }
        return negativeLimitRows;
    }

    private AsyncTailWindowRecordCursor getTailWindowCursor() {
        if (tailWindowCursor == null) {
            tailWindowCursor = new AsyncTailWindowRecordCursor(configuration, base.getScanDirection(), workerCount);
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
}
