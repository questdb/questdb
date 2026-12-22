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
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.IntHashSet;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * Keeps the rows its predicate holds for, which a compiled filter selects where it supports the batch, and otherwise the
 * predicate itself. One that can wait for WAL progress evaluates no row its consumer does not read.
 */
public class BatchFilter implements BatchOperator, LiveViewWalInput.ScratchRetaining {
    private final int columnCount;
    private final @Nullable BatchCompiledFilter compiled;
    // the rows the filter keeps of a window its source reads in two phases, or null
    private final @Nullable LateFilterRows configuredLateRows;
    // raised after the rows kept before the row that failed are out, as a row-at-a-time execution raises it
    private final AsyncQueryErrorState error = new AsyncQueryErrorState();
    private final LongList mappingKeys = new LongList();
    private final BatchPredicate predicate;
    private final BatchTraits traits;
    // the rows the consumer still reads from the output, see BatchOperator#demand
    private long demand = Long.MAX_VALUE;
    private SymbolTableSource input;
    // a wait suspended the filter after the rows it selected before it
    private boolean isResuming;
    private @Nullable LateFilterRows lateRows;

    /**
     * A filter of rows of {@code columnCount} columns, which owns {@code predicate} and {@code compiled}.
     * {@code lateColumns}: the input columns the filter reads to choose its rows, which its input may read before its
     * other columns, see {@link LateFilterSource}, or null.
     */
    BatchFilter(int columnCount, BatchTraits traits, BatchPredicate predicate, @Nullable BatchCompiledFilter compiled,
                @Nullable IntHashSet lateColumns) {
        this.columnCount = columnCount;
        this.traits = traits;
        this.predicate = predicate;
        this.compiled = compiled;
        this.configuredLateRows = lateColumns != null ? new LateFilterRows(lateColumns) : null;
    }

    /**
     * The traits of a filter that can select a row before its consumer reads it with {@code canReadAhead}: a selection
     * entry per kept row.
     */
    static BatchTraits traits(boolean canReadAhead) {
        return BatchTraits.subsetRows().selection().readAhead(canReadAhead).replay(canReadAhead).rowBytes(Integer.BYTES).demandTransparent();
    }

    @Override
    public BatchTraits traits() {
        return traits;
    }

    @Override
    public boolean waitsAtOpen() {
        return predicate.isWaiting();
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeBestEffort(release(null), predicate), compiled));
    }

    @Override
    public long demand(long rows) {
        demand = rows;
        return BatchOperator.super.demand(rows);
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        if (lateRows != null && lateRows.hasOutput()) {
            return emit(output);
        }
        if (error.hasError()) {
            error.throwError();
        }
        final BatchMapping selection = output.getIntList(0);
        if (!isResuming) {
            selection.clear();
        }
        isResuming = false;
        boolean isInputPending = false;
        if (compiled != null && compiled.supports(input)) {
            compiled.select(input, selection);
        } else {
            try {
                isInputPending = predicate.select(input, selection, demand);
            } catch (QueryPendingException pending) {
                isResuming = true;
                throw pending;
            } catch (RuntimeException e) {
                BatchOperator.deferRowError(error, selection.size() + (lateRows != null ? lateRows.pendingRows() : 0), e);
            }
        }
        if (lateRows != null && lateRows.collect(input, selection, error.hasError())) {
            return emit(output);
        }
        select(input, selection, output, mappingKeys);
        return isInputPending || error.hasError() ? Progress.HAVE_MORE_OUTPUT : Progress.NEED_INPUT;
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
        predicate.open(input, executionContext);
        if (compiled != null) {
            compiled.open(input, executionContext);
        }
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        return releaseScratch(failure, false);
    }

    @Override
    public @Nullable Throwable releaseScratch(@Nullable Throwable failure, boolean retainScratch) {
        failure = predicate.releaseScratch(failure, retainScratch);
        demand = Long.MAX_VALUE;
        isResuming = false;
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
        return failure;
    }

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
}
