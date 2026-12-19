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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.groupby.SimpleMapValue;
import io.questdb.griffin.engine.join.JoinRecord;
import io.questdb.griffin.engine.join.JoinSymbolTableSource;
import io.questdb.griffin.engine.window.WindowContextImpl;
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.engine.join.AbstractAsOfJoinFastRecordCursor.scaleTimestamp;
import static io.questdb.griffin.engine.join.AbstractAsOfJoinFastRecordCursor.timestampScale;
import static io.questdb.griffin.engine.join.AsyncWindowJoinRecordCursorFactory.addSaturating;
import static io.questdb.griffin.engine.join.AsyncWindowJoinRecordCursorFactory.computeEffectiveBound;
import static io.questdb.griffin.engine.join.AsyncWindowJoinRecordCursorFactory.subtractSaturating;

/**
 * A WINDOW JOIN step: each master row joins one output row, its columns and the aggregates of its window of slave rows,
 * the rows between the bounds of the window, in timestamp order, those of the key of the master row when the step is
 * keyed, those the filter keeps, and the prevailing row before them when the step includes it. The step reads its
 * windows row by row and hands the rows each takes to its {@link Windows}: the kernels of its calls, which reduce the
 * rows of a window from scratch, in slave order, as legacy does, batch by batch of slave rows, see
 * {@link KernelWindows}, or legacy's functions, which update with a row at a time, see {@link FunctionWindows}.
 */
final class BatchWindowJoin implements BatchOperator {
    private final AsyncQueryErrorState error = new AsyncQueryErrorState();
    private final @Nullable Function filter;
    private final Bound hi;
    private final boolean isEmpty;
    private final boolean isIncludePrevailing;
    private final JoinRecord joined;
    private final JoinSymbolTableSource joinedSymbols;
    private final @Nullable WindowKeyRows keyRows;
    private final Bound lo;
    private final int masterColumnCount;
    private final BatchRecord masterRecord = new BatchRecord();
    private final long masterScale;
    private final int masterTimestampIndex;
    private final @Nullable WindowPrevailingRows prevailing;
    private final BatchWindowInput slave;
    private final BatchRecord slaveRecord = new BatchRecord();
    private final long slaveScale;
    private final int slaveTimestampIndex;
    private final TimestampDriver timestampDriver;
    private final int valuePageSize;
    private final Windows windows;
    private boolean beginBatch;
    private int budget;
    private SqlExecutionCircuitBreaker circuitBreaker;
    private long end;
    private boolean filterStarted;
    private long first;
    private long from;
    private boolean hiStarted;
    private boolean indexed;
    private boolean loStarted;
    private SymbolTableSource master;
    private int masterRow;
    private long nextRow;
    private int outputStart;
    private BatchView pendingOutput;
    private Phase phase;
    private long start;
    private long to;

    /**
     * Takes {@code slave}, {@code windows}, {@code filter} and the bounds' functions {@code lo} and {@code hi}. With
     * {@code isEmpty}, the step reads no window and joins every master row to its aggregates over no row.
     */
    BatchWindowJoin(CairoConfiguration configuration, RecordMetadata master, BatchWindowInput slave, RecordMetadata slaveMetadata, Windows windows,
                    @Nullable Function filter, WindowJoinStep step, @Nullable Function lo, @Nullable Function hi, boolean isEmpty,
                    @Nullable WindowPrevailingRows prevailing, @Nullable WindowKeyRows keyRows) throws SqlException {
        this.slave = slave;
        this.windows = windows;
        this.filter = filter;
        this.isEmpty = isEmpty;
        this.prevailing = prevailing;
        this.keyRows = keyRows;
        this.valuePageSize = configuration.getSqlWindowStorePageSize();
        isIncludePrevailing = step.isIncludePrevailing();
        masterColumnCount = master.getColumnCount();
        masterTimestampIndex = master.getTimestampIndex();
        slaveTimestampIndex = slaveMetadata.getTimestampIndex();
        final int type = master.getTimestampType();
        timestampDriver = ColumnType.getTimestampDriver(type);
        masterScale = timestampScale(type, slaveMetadata.getTimestampType());
        slaveScale = timestampScale(slaveMetadata.getTimestampType(), type);
        this.lo = new Bound(lo, step.getLo(), step.getLoSign(), step.getLoTimeUnit(), type, step.getLoPosition(), "start");
        this.hi = new Bound(hi, step.getHi(), step.getHiSign(), step.getHiTimeUnit(), type, step.getHiPosition(), "end");
        joined = new JoinRecord(masterColumnCount);
        joined.of(masterRecord, slaveRecord);
        joinedSymbols = new JoinSymbolTableSource(masterColumnCount);
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
        master = input;
        circuitBreaker = open.getExecutionContext().getCircuitBreaker();
        slave.beginOpen(open);
        open.then(this::openAfterSlave);
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, windows);
        failure = Misc.freeBestEffort(failure, filter);
        failure = Misc.freeBestEffort(failure, lo.function);
        failure = Misc.freeBestEffort(failure, hi.function);
        Misc.free(masterRecord);
        Misc.free(slaveRecord);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, slave));
    }

    /**
     * A master row joins one output row, the aggregates of its window.
     */
    @Override
    public long demand(long outputRows) {
        return outputRows;
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        if (error.hasError()) {
            error.throwError();
        }
        masterRecord.of(input);
        final int count = input.getRowCount();
        if (pendingOutput == null) {
            outputStart = masterRow;
            for (int i = 0; i < masterColumnCount; i++) {
                output.getColumn(i).copyFrom(input.getColumn(i), outputStart);
            }
            windows.beginBatch(output, masterColumnCount);
        } else {
            assert pendingOutput == output;
        }
        if (beginBatch) {
            if (prevailing != null) {
                prevailing.beginBatch(masterRecord, count);
            }
            beginBatch = false;
        }
        budget = BatchRuntime.BATCH_ROW_COUNT;
        try {
            for (; masterRow < count && budget > 0; masterRow++) {
                if (phase == Phase.BOUNDS) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    windows.bindMaster(input, masterRow);
                }
                masterRecord.setRow(masterRow);
                if (!isEmpty && !aggregateWindow()) {
                    break;
                }
                windows.endWindow(masterRow - outputStart);
                phase = Phase.BOUNDS;
            }
        } catch (QueryPendingException e) {
            pendingOutput = output;
            throw e;
        } catch (RuntimeException e) {
            BatchOperator.deferRowError(error, masterRow - outputStart, e);
        }
        pendingOutput = null;
        windows.publish(output, masterColumnCount);
        output.setRowCount(masterRow - outputStart);
        if (masterRow == count) {
            masterRow = 0;
            beginBatch = true;
            return Progress.NEED_INPUT;
        }
        return Progress.HAVE_MORE_OUTPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return masterColumnCount + windows.size();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return columnIndex < masterColumnCount ? master.getSymbolTable(columnIndex) : windows.getSymbolTable(columnIndex - masterColumnCount);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return columnIndex < masterColumnCount ? master.newSymbolTable(columnIndex) : windows.newSymbolTable(columnIndex - masterColumnCount);
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        pendingOutput = null;
        if (master == null) {
            return failure;
        }
        error.clear();
        failure = windows.release(failure);
        failure = Function.cursorClosed(failure, filterStarted ? filter : null);
        failure = Function.cursorClosed(failure, loStarted ? lo.function : null);
        failure = Function.cursorClosed(failure, hiStarted ? hi.function : null);
        filterStarted = loStarted = hiStarted = false;
        Misc.free(keyRows);
        Misc.free(prevailing);
        joinedSymbols.of(null, null);
        master = null;
        try {
            slave.release();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        return failure;
    }

    @Override
    public long reportedSize(long inputSize) {
        return inputSize;
    }

    private void accept(long row) {
        windows.accept(row, joined, slaveRecord);
    }

    /**
     * Reads the window of the master row, as far as the budget of the call allows, and returns whether the window is
     * complete.
     */
    private boolean aggregateWindow() {
        if (phase == Phase.BOUNDS) {
            final long lower = lo.evaluate(masterRecord, timestampDriver);
            final long upper = hi.evaluate(masterRecord, timestampDriver);
            windows.clearSaved();
            if (lower == Numbers.LONG_NULL || upper == Numbers.LONG_NULL) {
                return true;
            }
            final long timestamp = masterRecord.getTimestamp(masterTimestampIndex);
            from = scaleTimestamp(subtractSaturating(timestamp, lower), masterScale);
            to = scaleTimestamp(addSaturating(timestamp, upper), masterScale);
            if (to < from) {
                return true;
            }
            phase = Phase.READ;
        }
        if (phase == Phase.READ) {
            if (!slave.readThrough(to, slaveRecord, slaveTimestampIndex, slaveScale)) {
                return false;
            }
            phase = Phase.LOWER;
        }
        if (phase == Phase.LOWER) {
            start = slave.bound(from, false, slaveRecord, slaveTimestampIndex, slaveScale);
            phase = Phase.UPPER;
        }
        if (phase == Phase.UPPER) {
            end = slave.bound(to, true, slaveRecord, slaveTimestampIndex, slaveScale);
            indexed = keyRows != null && keyRows.begin(start, end, masterRecord);
            first = start;
            phase = indexed ? Phase.INDEX : Phase.FIRST;
        }
        if (phase == Phase.INDEX) {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            final long row = keyRows.first(start, end, budget, slave, slaveRecord);
            budget = keyRows.remaining;
            if (row < 0) {
                return false;
            }
            first = row;
            phase = Phase.FIRST;
        }
        if (phase == Phase.FIRST) {
            while (first < end) {
                if (budget == 0) {
                    return false;
                }
                budget--;
                position(first);
                if (matches()) {
                    break;
                }
                first = indexed ? keyRows.next(first, end) : first + 1;
            }
            phase = isIncludePrevailing && (first == end || scaleTimestamp(slaveRecord.getTimestamp(slaveTimestampIndex), slaveScale) > from)
                    ? Phase.CANDIDATE : Phase.ROWS;
            nextRow = first;
        }
        if (phase == Phase.CANDIDATE) {
            nextRow = start - 1;
            if (prevailing != null) {
                nextRow = prevailing.candidate(start, masterRecord, slave, slaveRecord, budget);
                budget = prevailing.remaining;
                if (nextRow == Long.MIN_VALUE) {
                    return false;
                }
            }
            phase = Phase.PREVAILING;
        }
        if (phase == Phase.PREVAILING) {
            while (nextRow >= 0) {
                if (budget == 0) {
                    return false;
                }
                budget--;
                position(nextRow);
                if (windows.isInterrupted() || matches()) {
                    accept(nextRow);
                    break;
                }
                nextRow--;
            }
            nextRow = first;
            phase = Phase.ROWS;
        }
        if (filter == null && !indexed && windows.acceptsRanges()) {
            // every row of the range belongs to the window, batch by batch of slave rows
            while (nextRow < end && budget > 0) {
                position(nextRow);
                final BatchView batch = slaveRecord.getBatch();
                final int batchRow = slaveRecord.getLogicalRow();
                final int count = (int) Math.min(Math.min(end - nextRow, budget), batch.getRowCount() - batchRow);
                windows.acceptRange(nextRow, batch, batchRow, count, joined, slaveRecord);
                nextRow += count;
                budget -= count;
            }
            return nextRow == end;
        }
        while (nextRow < end) {
            if (budget == 0) {
                return false;
            }
            budget--;
            final long row = nextRow;
            position(row);
            if (row == first || windows.isInterrupted() || matches()) {
                accept(row);
            }
            nextRow = indexed ? keyRows.next(row, end) : row + 1;
        }
        return true;
    }

    /**
     * Whether the filter keeps the joined row; the rows the window took before it reduce first, so that a failure of
     * theirs fails the window before a failure of the filter at a later row, as legacy updates each row before it
     * filters the next.
     */
    private boolean matches() {
        if (filter == null) {
            return true;
        }
        final boolean matches;
        try {
            matches = filter.getBool(joined);
        } catch (RuntimeException e) {
            windows.flush();
            throw e;
        }
        windows.clearSaved();
        return matches;
    }

    private void openAfterSlave(BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        joinedSymbols.of(master, slave);
        if (prevailing != null) {
            prevailing.open(slave, executionContext);
        }
        windows.open(joinedSymbols, executionContext);
        if (filter != null) {
            filterStarted = true;
            filter.init(joinedSymbols, executionContext);
        }
        if (lo.function != null) {
            loStarted = true;
            lo.function.init(master, executionContext);
        }
        if (hi.function != null) {
            hiStarted = true;
            hi.function.init(master, executionContext);
        }
        if (keyRows != null) {
            keyRows.open(slave, executionContext.getMemoryTracker(), valuePageSize);
        }
        beginBatch = true;
        masterRow = 0;
        phase = Phase.BOUNDS;
    }

    private void position(long row) {
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        windows.beforePosition(row);
        slave.position(slaveRecord, row);
    }

    private enum Phase {BOUNDS, READ, LOWER, UPPER, INDEX, FIRST, CANDIDATE, PREVAILING, ROWS}

    /**
     * How a step aggregates the rows of its windows into the output columns of its calls, which follow the master's
     * columns: the step hands it the rows of a window in slave order, then ends the window, which appends the window's
     * results.
     */
    abstract static class Windows implements QuietCloseable {
        /**
         * Adds row {@code row} of the slave rows, which {@code slaveRecord} reads and {@code joined} reads joined to
         * the master row, to the window.
         */
        abstract void accept(long row, JoinRecord joined, BatchRecord slaveRecord);

        /**
         * Adds the {@code count} slave rows from row {@code row} on, the rows from {@code batchRow} on of
         * {@code batch}, to the window.
         */
        abstract void acceptRange(long row, BatchView batch, int batchRow, int count, JoinRecord joined, BatchRecord slaveRecord);

        /**
         * Starts the output buffers of the calls in {@code output}, from column {@code firstColumn} on.
         */
        abstract void beginBatch(BatchView output, int firstColumn);

        /** A range completes in one call. A resumable row update must advance nextRow after each successful row. */
        abstract boolean acceptsRanges();

        /** Binds the master row repeated by every joined row of the window. */
        void bindMaster(BatchView input, int row) {
        }

        /**
         * Prepares for the step to show slave row {@code row}, which may show another range of the slave rows, whose
         * batch the rows the window took do not outlive, see {@link RowAccess#canReference()}.
         */
        void beforePosition(long row) {
        }

        /**
         * Drops the values the arguments memoized for a wait, after the step evaluated them for anything but an update.
         */
        void clearSaved() {
        }

        /**
         * Appends the results of the window to the output buffers, as row {@code row} of the output, and starts the next
         * window.
         */
        abstract void endWindow(int row);

        /**
         * Aggregates the rows the window took so far, before the step evaluates anything that can fail at a later row.
         */
        void flush() {
        }

        abstract SymbolTable getSymbolTable(int call);

        /**
         * Whether a wait interrupted the update of the last row, which the step then gives again without testing it.
         */
        boolean isInterrupted() {
            return false;
        }

        abstract SymbolTable newSymbolTable(int call);

        abstract void open(SymbolTableSource joinedSymbols, SqlExecutionContext executionContext) throws SqlException;

        /**
         * Publishes the output buffers of the calls into the columns of {@code output} from {@code firstColumn} on.
         */
        abstract void publish(BatchView output, int firstColumn);

        abstract @Nullable Throwable release(@Nullable Throwable failure);

        abstract int size();
    }

    /**
     * The windows of a step whose calls reduce the joined rows on kernels, see
     * {@link WindowJoinDescriptor}: the rows a window takes gather by batch of slave rows, at most a batch at a time,
     * the arguments are computed for them, and the kernels reduce them into the window's states; a window ends with
     * its results, which the kernels finish into buffers of one result each, as they finish into buffers that hold no
     * row yet, and the output buffers copy with their errors, and with the heap of its variable-size states freed.
     */
    static final class KernelWindows extends Windows {
        private final ObjList<ColumnBuffer> buffers = new ObjList<>();
        private final AggregateKernelSet kernels;
        // the result of each call for one window
        private final ObjList<ColumnBuffer> results = new ObjList<>();
        private final ColumnView resultView = new ColumnView();
        private final LongList mappingKeys = new LongList();
        // the slave rows of the batch that the window took, by their places in the batch
        private final BatchView selected;
        private final int slaveColumnCount;
        private final IntList masterArgumentColumns;
        // the joined rows the kernels reduce, with the current master row repeated beside the selected slave rows
        private final BatchView rows;
        // the input column that the SYMBOL result of each call keeps the keys of, or -1
        private final IntList symbolColumns;
        private final int firstColumn;
        // the output column type of each call
        private final IntList types;
        // the batch of slave rows the rows taken belong to, and its first and past its last slave row
        private BatchView batch;
        private long batchHi;
        private long batchLo;
        private boolean isStarted;
        private SymbolTableSource joinedSymbols;
        private long state;
        // the rows the window took that the kernels did not reduce yet
        private int takenCount;
        private long token;
        private MemoryTracker tracker;

        /**
         * Takes {@code kernels}, the kernels of the calls over joined rows of {@code masterColumnCount} master and
         * {@code slaveColumnCount} slave columns, whose results have the column types {@code types};
         * {@code symbolColumns}: see the field.
         */
        KernelWindows(AggregateKernelSet kernels, int masterColumnCount, int slaveColumnCount, IntList masterArgumentColumns,
                      IntList types, IntList symbolColumns) {
            this.kernels = kernels;
            this.types = types;
            this.firstColumn = masterColumnCount;
            this.slaveColumnCount = slaveColumnCount;
            this.masterArgumentColumns = masterArgumentColumns;
            this.symbolColumns = symbolColumns;
            this.rows = new BatchView(masterColumnCount + slaveColumnCount);
            this.selected = new BatchView(slaveColumnCount);
            for (int i = 0; i < masterColumnCount; i++) {
                rows.getColumn(i).ofAbsent();
            }
            for (int i = 0, n = types.size(); i < n; i++) {
                results.add(new ColumnBuffer(types.getQuick(i), null, 0));
            }
        }

        @Override
        public void close() {
            Throwable failure = Misc.freeBestEffort(release(null), kernels);
            failure = Misc.freeBestEffort(failure, rows);
            failure = Misc.freeBestEffort(failure, selected);
            failure = Misc.freeObjListBestEffort(failure, results);
            results.clear();
            CairoException.rethrowCleanupFailure(failure);
        }

        @Override
        void accept(long row, JoinRecord joined, BatchRecord slaveRecord) {
            if (kernels.isRowByRow()) {
                kernels.updateRow(state, joined, token, !isStarted);
                token++;
                isStarted = true;
            } else {
                take(row, slaveRecord.getBatch(), slaveRecord.getLogicalRow(), 1);
            }
        }

        @Override
        void acceptRange(long row, BatchView batch, int batchRow, int count, JoinRecord joined, BatchRecord slaveRecord) {
            take(row, batch, batchRow, count);
        }

        @Override
        boolean acceptsRanges() {
            return !kernels.isRowByRow();
        }

        @Override
        void beforePosition(long row) {
            if (row < batchLo || row >= batchHi) {
                flush();
            }
        }

        @Override
        void beginBatch(BatchView output, int firstColumn) {
            for (int i = 0, n = kernels.size(); i < n; i++) {
                final ColumnBuffer buffer = output.getBuffer(firstColumn + i, types.getQuick(i));
                buffer.clear();
                buffers.setQuick(firstColumn + i, buffer);
            }
        }

        @Override
        void bindMaster(BatchView input, int row) {
            for (int i = 0, n = masterArgumentColumns.size(); i < n; i++) {
                final int index = masterArgumentColumns.getQuick(i);
                final ColumnView source = input.getColumn(index);
                final ColumnView target = rows.getColumn(index);
                target.copyFrom(source);
                target.mapIdentity((int) source.mappedRow(row), 0);
            }
        }

        @Override
        void clearSaved() {
            final AggregateRowUpdate update = kernels.getRowUpdate();
            if (update != null) {
                update.clearArguments();
            }
        }

        @Override
        void endWindow(int row) {
            flush();
            if (!isStarted) {
                kernels.empty(state);
            }
            final DirectLongList states = kernels.rowStates();
            states.clear();
            states.ensureCapacity(1);
            states.add(state);
            for (int i = 0, n = results.size(); i < n; i++) {
                results.getQuick(i).clear();
            }
            kernels.finish(1, results, 0);
            for (int i = 0, n = results.size(); i < n; i++) {
                results.getQuick(i).publish(resultView, null);
                buffers.getQuick(firstColumn + i).appendColumnKeepingErrors(resultView, 0, 1, row, false);
            }
            kernels.clearStates();
            isStarted = false;
            token = 0;
        }

        @Override
        void flush() {
            final int count = takenCount;
            if (count == 0) {
                return;
            }
            final BatchMapping taken = selected.getIntList(0);
            final int firstRow = taken.get(0);
            if (taken.get(count - 1) - firstRow == count - 1) {
                for (int i = 0; i < slaveColumnCount; i++) {
                    rows.getColumn(firstColumn + i).copyFrom(batch.getColumn(i), firstRow);
                }
            } else {
                BatchFilter.select(batch, taken, selected, mappingKeys);
                for (int i = 0; i < slaveColumnCount; i++) {
                    rows.getColumn(firstColumn + i).copyFrom(selected.getColumn(i));
                }
            }
            rows.setRowCount(count);
            kernels.prepare(rows, token, count);
            final int stop = kernels.reduce(state, !isStarted, count);
            isStarted |= stop > 0;
            token += count;
            taken.clear();
            takenCount = 0;
            if (stop < count) {
                kernels.raise();
            }
            kernels.measureSlice(count);
        }

        @Override
        SymbolTable getSymbolTable(int call) {
            return kernels.getResultSymbols(call);
        }

        @Override
        boolean isInterrupted() {
            final AggregateRowUpdate update = kernels.getRowUpdate();
            return update != null && update.isInterrupted();
        }

        @Override
        SymbolTable newSymbolTable(int call) {
            final int column = symbolColumns.getQuick(call);
            return column >= 0 ? joinedSymbols.newSymbolTable(column) : ((SymbolFunction) kernels.getResultSymbols(call)).newSymbolTable();
        }

        @Override
        void open(SymbolTableSource joinedSymbols, SqlExecutionContext executionContext) throws SqlException {
            this.joinedSymbols = joinedSymbols;
            tracker = executionContext.getMemoryTracker();
            selected.open(tracker);
            for (int i = 0, n = results.size(); i < n; i++) {
                results.getQuick(i).reopen(tracker, 1);
            }
            buffers.setPos(firstColumn + kernels.size());
            kernels.open(joinedSymbols, executionContext);
            if (state == 0) {
                // malloc(0) counts an allocation that free() does not
                state = Unsafe.malloc(Math.max(kernels.getStateSize(), Long.BYTES), MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
            }
            isStarted = false;
            token = 0;
            takenCount = 0;
            batch = null;
            batchLo = batchHi = 0;
        }

        @Override
        void publish(BatchView output, int firstColumn) {
            for (int i = 0, n = kernels.size(); i < n; i++) {
                buffers.getQuick(firstColumn + i).publish(output.getColumn(firstColumn + i), ColumnType.isSymbol(types.getQuick(i)) ? getSymbolTable(i) : null);
            }
        }

        @Override
        @Nullable Throwable release(@Nullable Throwable failure) {
            if (state != 0) {
                state = Unsafe.free(state, Math.max(kernels.getStateSize(), Long.BYTES), MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
            }
            failure = kernels.release(failure);
            for (int i = 0, n = masterArgumentColumns.size(); i < n; i++) {
                rows.getColumn(masterArgumentColumns.getQuick(i)).ofAbsent();
            }
            failure = selected.release(failure);
            for (int i = 0, n = results.size(); i < n; i++) {
                failure = Misc.freeBestEffort(failure, results.getQuick(i));
            }
            batch = null;
            joinedSymbols = null;
            buffers.setAll(buffers.size(), null);
            return failure;
        }

        @Override
        int size() {
            return kernels.size();
        }

        /**
         * Takes the {@code count} slave rows from row {@code row} on, the rows from {@code batchRow} on of
         * {@code batch}, into the window: the rows of another batch, or past a batch of rows, reduce the rows taken
         * before.
         */
        private void take(long row, BatchView batch, int batchRow, int count) {
            if (batch != this.batch || row - batchRow != batchLo) {
                flush();
                this.batch = batch;
                batchLo = row - batchRow;
                batchHi = batchLo + batch.getRowCount();
            }
            final BatchMapping taken = selected.getIntList(0);
            for (int i = 0; i < count; i++) {
                if (takenCount == kernels.getSliceRows()) {
                    flush();
                }
                taken.add(batchRow + i);
                takenCount++;
            }
        }
    }

    /**
     * The windows of a step whose calls cannot all use kernels, through legacy's functions,
     * which update with a row at a time. A step whose expressions wait memoizes the values they computed before a wait,
     * see {@link AggregateUpdate}.
     */
    static final class FunctionWindows extends Windows {
        private final ObjList<? extends Function> aggregates;
        private final AggregateFunctions functions;
        private final ObjList<ColumnBuffer> outputs;
        // the update of aggregates whose arguments, bounds or filter can wait, which memoizes their values, or null
        private final @Nullable AggregateUpdate update;
        private final int valueColumnCount;
        private SimpleMapValue empty;
        private boolean hasAggregate;
        private SimpleMapValue value;
        private boolean windowHasRows;

        /**
         * Takes the result functions of the compatibility implementation. Their state occupies
         * {@code valueColumnCount} columns. A saved update resumes at the call that was waiting.
         */
        FunctionWindows(AggregateFunctions functions, int valueColumnCount, @Nullable AggregateUpdate update) {
            this.functions = functions;
            this.aggregates = functions.getFunctions();
            this.valueColumnCount = Math.max(valueColumnCount, 1);
            this.update = update;
            this.outputs = new ObjList<>(aggregates.size());
        }

        @Override
        public void close() {
            Throwable failure = release(null);
            failure = Misc.freeObjListBestEffort(failure, aggregates);
            aggregates.clear();
            CairoException.rethrowCleanupFailure(failure);
        }

        @Override
        void accept(long row, JoinRecord joined, BatchRecord slaveRecord) {
            functions.updateWindow(value, joined, row, windowHasRows, hasAggregate, update);
            hasAggregate = true;
            windowHasRows = true;
        }

        @Override
        void acceptRange(long row, BatchView batch, int batchRow, int count, JoinRecord joined, BatchRecord slaveRecord) {
            for (int i = 0; i < count; i++) {
                slaveRecord.setRow(batchRow + i);
                accept(row + i, joined, slaveRecord);
            }
        }

        @Override
        boolean acceptsRanges() {
            return update == null;
        }

        @Override
        void beginBatch(BatchView output, int firstColumn) {
            outputs.clear();
            for (int i = 0, n = aggregates.size(); i < n; i++) {
                final ColumnBuffer buffer = output.getBuffer(firstColumn + i, aggregates.getQuick(i).getType());
                buffer.clear();
                outputs.add(buffer);
            }
        }

        @Override
        void clearSaved() {
            if (update != null) {
                update.clearArguments();
            }
        }

        @Override
        void endWindow(int row) {
            final SimpleMapValue result = windowHasRows ? value : empty;
            for (int i = 0, n = aggregates.size(); i < n; i++) {
                outputs.getQuick(i).append(aggregates.getQuick(i), result);
            }
            windowHasRows = false;
        }

        @Override
        SymbolTable getSymbolTable(int call) {
            return (SymbolTable) aggregates.getQuick(call);
        }

        @Override
        boolean isInterrupted() {
            return update != null && update.isInterrupted();
        }

        @Override
        SymbolTable newSymbolTable(int call) {
            return ((SymbolFunction) aggregates.getQuick(call)).newSymbolTable();
        }

        @Override
        void open(SymbolTableSource joinedSymbols, SqlExecutionContext executionContext) throws SqlException {
            functions.open(joinedSymbols, executionContext);
            empty = new SimpleMapValue(valueColumnCount);
            value = new SimpleMapValue(valueColumnCount);
            functions.updateEmpty(empty);
            hasAggregate = false;
            windowHasRows = false;
            if (update != null) {
                update.reset();
            }
        }

        @Override
        void publish(BatchView output, int firstColumn) {
            for (int i = 0, n = aggregates.size(); i < n; i++) {
                final Function function = aggregates.getQuick(i);
                outputs.getQuick(i).publish(output.getColumn(firstColumn + i), function instanceof SymbolFunction s ? s : null);
            }
        }

        @Override
        @Nullable Throwable release(@Nullable Throwable failure) {
            failure = functions.release(failure);
            empty = Misc.free(empty);
            value = Misc.free(value);
            return failure;
        }

        @Override
        int size() {
            return aggregates.size();
        }
    }

    private record Bound(@Nullable Function function, long constant, int sign, char unit) {
        private Bound(@Nullable Function function, long value, int sign, char unit, int type, int position, String side) throws SqlException {
            this(function, function == null && unit != 0 ? WindowContextImpl.toTimestampUnits(type, value, unit, position, side) : value, sign, unit);
        }

        private long evaluate(BatchRecord master, TimestampDriver driver) {
            return computeEffectiveBound(function, constant, master, sign, unit, driver);
        }
    }
}
