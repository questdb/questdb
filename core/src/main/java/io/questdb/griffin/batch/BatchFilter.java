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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.memoization.MemoizerFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.DirectIntList;
import io.questdb.std.IntHashSet;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Keeps the rows its predicate holds for: the rows a kernel selects, which a compiled filter selects instead where it
 * supports the batch, or the rows of a function the filter calls row by row. A gate evaluates its predicate, which the
 * plan proves has one value for the execution, once when it opens: true passes every row, false reads no input.
 */
public class BatchFilter implements BatchOperator, LiveViewWalInput.ScratchRetaining {
    private final int columnCount;
    private final @Nullable BatchCompiledFilter compiled;
    private final boolean waitsForWal;
    // raised after the rows kept before the row that failed are out, as a row-at-a-time execution raises it
    private final AsyncQueryErrorState error = new AsyncQueryErrorState();
    // the filter evaluates no row its consumer does not read: the predicate waits, so the consumer can observe the
    // evaluation of a row
    private final boolean isDemandBound;
    private final boolean isGate;
    // null for a filter that calls its predicate's function
    private final @Nullable BatchExpression kernel;
    // the rows the filter keeps of a window its source reads in two phases, or null
    private final @Nullable LateFilterRows configuredLateRows;
    private @Nullable LateFilterRows lateRows;
    private final LongList mappingKeys = new LongList();
    private final boolean isOpenWaiting;
    // null for a filter of a kernel
    private final @Nullable Function predicate;
    private final @Nullable ObjList<MemoizerFunction> saved;
    private final BatchTraits traits;
    // the rows the consumer still reads from the output, see BatchOperator#demand
    private long demand = Long.MAX_VALUE;
    // the row loop suspended at nextRow, after the rows it selected before it
    private boolean resuming;
    private final @Nullable BatchRecord record;
    private SymbolTableSource input;
    private boolean gatePending;
    private boolean isGateOpen;
    private boolean predicateStarted;
    private int nextRow;

    /**
     * A filter of rows of {@code metadata} that calls {@code predicate}, which waits for nothing, row by row, or with
     * {@code isGate} a gate over it.
     */
    BatchFilter(Function predicate, RecordMetadata metadata, boolean isGate) {
        this(new Config(metadata.getColumnCount(), isGate, false, false, null), predicate, null);
    }

    /**
     * A filter that calls {@code predicate} row by row, or a gate over it. {@code saved}: the memoized arguments of a
     * predicate that waits for WAL progress, which the filter clears before it evaluates another row, or null.
     */
    BatchFilter(Config config, Function predicate, @Nullable ObjList<MemoizerFunction> saved) {
        this(config, predicate, saved, null, null);
    }

    /**
     * A filter of the rows {@code kernel} selects, which {@code compiled}, or null, selects instead where it supports the
     * batch.
     */
    BatchFilter(Config config, BatchExpression kernel, @Nullable BatchCompiledFilter compiled) {
        this(config, null, null, kernel, compiled);
    }

    private BatchFilter(Config config, @Nullable Function predicate, @Nullable ObjList<MemoizerFunction> saved, @Nullable BatchExpression kernel,
                        @Nullable BatchCompiledFilter compiled) {
        // a predicate that waits evaluates row by row, and a gate evaluates its function once
        assert (kernel == null) != (predicate == null) && (kernel == null || !config.waitsForWal() && !config.isGate());
        this.kernel = kernel;
        this.isOpenWaiting = config.isOpenWaiting();
        this.saved = saved;
        this.waitsForWal = config.waitsForWal();
        this.compiled = compiled;
        this.predicate = predicate;
        this.columnCount = config.columnCount();
        this.isGate = config.isGate();
        this.record = !isGate && kernel == null ? new BatchRecord() : null;
        this.isDemandBound = !isGate && waitsForWal;
        this.traits = traits(isGate, kernel != null && canReadAhead(kernel.flags, kernel.canReadAhead()));
        this.configuredLateRows = config.lateColumns() != null ? new LateFilterRows(config.lateColumns()) : null;
    }

    /**
     * Whether a filter of a kernel can select a row before its consumer reads it: the predicate, of function flags
     * {@code flags}, is not volatile, and its kernel can evaluate a row ahead, see {@code kernelReadsAhead} and
     * {@link BatchExpression#canReadAhead()}. A filter that calls a function evaluates only the rows its consumer reads.
     */
    static boolean canReadAhead(int flags, boolean kernelReadsAhead) {
        return !BoundExpression.isVolatile(flags) && kernelReadsAhead;
    }

    /**
     * The traits of a filter, a gate with {@code isGate}, that can select a row before its consumer reads it with
     * {@code canReadAhead}, see {@link #canReadAhead(int, boolean)}: a selection entry per kept row.
     */
    static BatchTraits traits(boolean isGate, boolean canReadAhead) {
        return BatchTraits.subsetRows().selection().readAhead(canReadAhead).replay(canReadAhead).rowBytes(isGate ? 0 : Integer.BYTES)
                .demandTransparent().earlyEnd(isGate);
    }

    @Override
    public BatchTraits traits() {
        return traits;
    }

    @Override
    public boolean waitsAtOpen() {
        return isOpenWaiting;
    }

    @Override
    public void close() {
        Throwable failure = null;
        try {
            CairoException.rethrowCleanupFailure(release(null));
        } catch (Throwable th) {
            failure = th;
        }
        failure = Misc.freeBestEffort(failure, kernel);
        failure = Misc.freeBestEffort(failure, compiled);
        failure = Misc.freeBestEffort(failure, predicate);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, record));
    }

    @Override
    public long demand(long outputRows) {
        demand = outputRows;
        // the row that keeps the next output row may be any row of the input
        return isGate || outputRows == Long.MAX_VALUE ? outputRows : 1;
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        if (lateRows != null && lateRows.hasOutput()) {
            return emit(output);
        }
        if (error.hasError()) {
            error.throwError();
        }
        final int rowCount = input.getRowCount();
        if (isGate) {
            for (int i = 0; i < columnCount; i++) {
                output.getColumn(i).copyFrom(input.getColumn(i));
            }
            output.passRows(input);
            return Progress.NEED_INPUT;
        }
        final BatchMapping selection = output.getIntList(0);
        if (!resuming) {
            selection.clear();
        }
        final boolean isRowByRow = kernel == null;
        if (!isRowByRow && compiled != null && compiled.supports(input)) {
            compiled.select(input, selection);
        } else {
            try {
                if (!isRowByRow) {
                    kernel.select(input, selection);
                } else if (selectRows(input, rowCount, selection, isDemandBound ? demand : Long.MAX_VALUE)) {
                    select(input, selection, output, mappingKeys);
                    return Progress.HAVE_MORE_OUTPUT;
                }
            } catch (QueryPendingException pending) {
                resuming = isRowByRow;
                throw pending;
            } catch (RuntimeException e) {
                BatchOperator.deferRowError(error, selection.size() + (lateRows != null ? lateRows.pendingRows() : 0), e);
            }
        }
        nextRow = 0;
        if (lateRows != null && lateRows.collect(input, selection, error.hasError())) {
            return emit(output);
        }
        select(input, selection, output, mappingKeys);
        return error.hasError() ? Progress.HAVE_MORE_OUTPUT : Progress.NEED_INPUT;
    }

    /**
     * Selects the rows the predicate's function holds for, one after another from {@code nextRow}, and returns true when
     * it stops before the input ends because the selection holds {@code rows}, those the consumer still reads.
     */
    private boolean selectRows(BatchView input, int rowCount, DirectIntList selection, long rows) {
        assert record != null && predicate != null;
        record.of(input);
        for (int row = nextRow; row < rowCount; row++) {
            nextRow = row;
            if (saved != null && !resuming) {
                for (int i = 0, n = saved.size(); i < n; i++) {
                    saved.getQuick(i).clearMemo();
                }
            }
            resuming = false;
            record.setRow(row);
            if (predicate.getBool(record)) {
                selection.add(row);
                if (selection.size() >= rows && row + 1 < rowCount) {
                    nextRow = row + 1;
                    return true;
                }
            }
        }
        return false;
    }

    private Progress emit(BatchView output) {
        lateRows.emit(output);
        return lateRows.hasOutput() || error.hasError() ? Progress.HAVE_MORE_OUTPUT : Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return columnCount;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return input.getSymbolTable(columnIndex);
    }

    @Override
    public boolean prepareInput() {
        if (gatePending) {
            isGateOpen = predicate.getBool(null);
            gatePending = false;
        }
        return !isGate || isGateOpen;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return input.newSymbolTable(columnIndex);
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen batchOpen) throws SqlException {
        final SqlExecutionContext executionContext = batchOpen.getExecutionContext();
        this.input = input;
        // A single native frame already exposes all its columns. Only a morsel reader can defer payload reads.
        if (configuredLateRows != null && !(input instanceof PageFrameCursor)) {
            assert input instanceof MorselReader;
            lateRows = configuredLateRows;
            ((MorselReader) input).openLateFilter(lateRows, executionContext.getMemoryTracker());
        }
        if (kernel != null) {
            kernel.open(input, executionContext);
        } else {
            predicateStarted = true;
            predicate.init(input, executionContext);
        }
        if (compiled != null) {
            compiled.open(input, executionContext);
        }
        gatePending = isGate && waitsForWal;
        isGateOpen = isGate && !gatePending && predicate.getBool(null);
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        return releaseScratch(failure, false);
    }

    @Override
    public @Nullable Throwable releaseScratch(@Nullable Throwable failure, boolean retainScratch) {
        failure = kernel != null ? kernel.release(failure, retainScratch) : failure;
        nextRow = 0;
        demand = Long.MAX_VALUE;
        resuming = false;
        error.clear();
        mappingKeys.clear();
        lateRows = Misc.free(lateRows);
        input = null;
        if (compiled != null) {
            try {
                compiled.release(retainScratch);
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        if (predicateStarted) {
            predicateStarted = false;
            failure = Function.cursorClosed(failure, predicate);
        }
        return failure;
    }

    @Nullable
    @Override
    public boolean addSelectionColumns(IntHashSet columns) {
        if (configuredLateRows == null) {
            return false;
        }
        columns.addAll(configuredLateRows.columns);
        return true;
    }

    /**
     * Maps the columns of {@code output} to the rows of {@code input} that {@code selection}, the output's int list 0,
     * names; {@code mappingKeys} is scratch space.
     */
    public static void select(BatchView input, BatchMapping selection, BatchView output, LongList mappingKeys) {
        select(input, selection, output, mappingKeys, output.getColumnCount());
    }

    /** Selects the input columns before any values the operator appends to the output. */
    static void select(BatchView input, BatchMapping selection, BatchView output, LongList mappingKeys, int columns) {
        final int selected = (int) selection.size();
        // Bound the logical positions once before composing any column's physical index vector.
        ColumnView.checkIndexes(selection, selected, input.getRowCount());
        mappingKeys.clear();
        output.selectRows(input, selection, mappingKeys, 1);
        if (selected > 0) {
            for (int i = 0; i < columns; i++) {
                final ColumnView source = input.getColumn(i);
                final ColumnView target = output.getColumn(i);
                target.copyFrom(source);
                if (source.getLayout() == ColumnView.LAYOUT_ABSENT) {
                    target.mapIdentity(0);
                } else {
                    target.selectMapping(selection, output, mappingKeys, 1);
                }
            }
        }
    }

    /**
     * Reads the symbol keys that the symbol patterns of {@code first}, the filter of the first driver of the segment,
     * match, instead of matching them again.
     */
    void shareSymbolKeysFrom(BatchFilter first) {
        assert kernel != null && first.kernel != null;
        kernel.shareSymbolKeysFrom(first.kernel);
    }

    /**
     * What the plan decides of a filter, the same for each of its executions and drivers. {@code columnCount}: the
     * columns of its input. {@code isGate}: the predicate has one value for the execution, which the filter evaluates once.
     * {@code waitsForWal}: the predicate can wait for WAL progress, so the filter evaluates it row by row, for the rows its
     * consumer reads, and a gate evaluates it as its input is prepared. {@code isOpenWaiting}: the predicate can wait as
     * it initializes, see {@link #waitsAtOpen}. {@code lateColumns}: the input columns the filter reads to choose its
     * rows, which its input may read before its other columns, see {@link LateFilterSource}, or null.
     */
    record Config(int columnCount, boolean isGate, boolean waitsForWal, boolean isOpenWaiting, @Nullable IntHashSet lateColumns) {
        Config {
            // a gate ends its input, which no source reads in two phases for it
            assert !isGate || lateColumns == null;
        }
    }
}
