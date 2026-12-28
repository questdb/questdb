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

package io.questdb.griffin.batch.expr;

import io.questdb.griffin.batch.BatchCopier;
import io.questdb.griffin.batch.BatchMapping;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchRecord;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.memoization.MemoizerFunction;
import io.questdb.griffin.engine.join.JoinRecord;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Evaluates an order-sensitive projection together with the filters and projections that read it, row by row, as
 * legacy's chain of virtual records does: a value of the order-sensitive projection is computed when a stage above
 * first reads it for the row, the filters read only what they test, and a value nothing reads for a row is never
 * computed. The output columns are read left to right, as a consumer of the result reads them; an aggregate over the
 * chain reads them through {@link #getRecord()} instead. A projection whose columns read its earlier columns evaluates
 * as one level of its own, which computes each value once a row.
 */
final class BatchLazyProjection implements BatchView.DeferredProjection {
    private static final BatchTraits FILTERED_ROWS = BatchTraits.subsetRows().demandTransparent();
    private static final BatchTraits SAME_ROWS = BatchTraits.sameRows().demandTransparent();
    private final ObjList<ColumnBuffer> buffers = new ObjList<>();
    private final boolean isOpenWaiting;
    // a failure other than a value's, raised after the rows kept before the row that failed are out, as a
    // row-at-a-time execution raises it; a value that fails is an error of its cell, which a reader of the cell raises
    private final AsyncQueryErrorState error = new AsyncQueryErrorState();
    private final BatchRecord inputRecord = new BatchRecord();
    private final ObjList<Level> levels;
    private final LongList mappingKeys = new LongList();
    private Materialization materialization;
    private final ObjList<MemoizerFunction> memoizers;
    private final IntList predicateLevels;
    private final ObjList<Function> predicates;
    private final Level top;
    // WaitWalFunction and DeferredScalarPredicate instances to release on morsel exit, null on non-waiting chains
    private final @Nullable ObjList<Function> waitingFunctions;
    private boolean followsDemand;
    private int initializedPredicates;
    private int nextRow;
    private int nextPredicate;
    private int nextColumn;
    private int outputRows;
    private boolean resuming;
    private Record topInput;
    private BatchLazyProjection deferredInput;
    private BatchView projectedBase;
    private int projectedRow = -1;
    private Record predicateInput = inputRecord;
    private BatchCopier inputCopier;
    private BatchView inputBase;
    private int inputRowLo;

    /**
     * {@code levels}: the projections bottom up, the order-sensitive one first, each over the one before it.
     * {@code predicates}: the filters in evaluation order, each over the level at the same position of
     * {@code predicateLevels}. {@code memoizers}: the computed values of the first level and of the levels whose
     * columns read their earlier columns, which it holds. {@code isOpenWaiting}: a function can wait for WAL progress as
     * it initializes, see {@link #waitsAtOpen}.
     */
    BatchLazyProjection(ObjList<Level> levels, ObjList<Function> predicates, IntList predicateLevels, ObjList<MemoizerFunction> memoizers,
                        boolean emitOneRow, boolean isOpenWaiting) {
        this(levels, predicates, predicateLevels, memoizers, emitOneRow, isOpenWaiting, null);
    }

    BatchLazyProjection(ObjList<Level> levels, ObjList<Function> predicates, IntList predicateLevels, ObjList<MemoizerFunction> memoizers,
                        boolean emitOneRow, boolean isOpenWaiting, @Nullable ObjList<Function> waitingFunctions) {
        this.outputRows = emitOneRow ? 1 : Integer.MAX_VALUE;
        this.isOpenWaiting = isOpenWaiting;
        this.levels = levels;
        this.predicates = predicates;
        this.predicateLevels = predicateLevels;
        this.memoizers = memoizers;
        this.waitingFunctions = waitingFunctions;
        Record below = inputRecord;
        Record functionInput = inputRecord;
        for (int i = 0, n = levels.size(); i < n; i++) {
            final Level level = levels.getQuick(i);
            functionInput = level.bind(below);
            below = level.record;
        }
        this.top = levels.getLast();
        this.topInput = functionInput;
        buffers.setAll(top.functions.size(), null);
    }

    @Override
    public long demand(long rows) {
        if (followsDemand) {
            outputRows = Math.clamp(rows, 1, Integer.MAX_VALUE);
        }
        return BatchView.DeferredProjection.super.demand(rows);
    }

    @Override
    public boolean hasDeferredProjection(boolean hasDeferredInput) {
        return inputCopier != null;
    }

    @Override
    public boolean waitsAtOpen() {
        return isOpenWaiting;
    }

    /**
     * Has the projection put out no more rows at a time than its consumer demands.
     */
    void followDemand() {
        followsDemand = true;
    }

    /**
     * The traits of a lazy projection, which filters its rows with {@code hasPredicates}: an output row per input row,
     * unless a filter drops it.
     */
    static BatchTraits traits(boolean hasPredicates) {
        return hasPredicates ? FILTERED_ROWS : SAME_ROWS;
    }

    @Override
    public BatchTraits traits() {
        return traits(predicates.size() > 0);
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        for (int i = 0, n = levels.size(); i < n; i++) {
            failure = Misc.freeObjListBestEffort(failure, levels.getQuick(i).functions);
        }
        failure = Misc.freeObjListBestEffort(failure, predicates);
        failure = Misc.freeBestEffort(failure, inputRecord);
        if (materialization != null) {
            failure = Misc.freeBestEffort(failure, materialization.staged);
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        if (error.hasError()) {
            error.throwError();
        }
        final int rowCount = input.getRowCount();
        if (inputCopier != null) {
            if (predicates.size() > 0) {
                return nextSelected(input, output, rowCount);
            }
            projectedBase = null;
            output.defer(this, input, 0, rowCount);
            return Progress.NEED_INPUT;
        }
        if (!resuming) {
            of(input);
        }
        final int columnCount = top.functions.size();
        for (int i = 0; i < columnCount; i++) {
            if (deferredInput != null || top.inputIndexes.getQuick(i) < 0) {
                final ColumnBuffer buffer = output.getBuffer(i, top.metadata.getColumnType(i));
                if (!resuming) {
                    buffer.clear();
                }
                buffers.setQuick(i, buffer);
            }
        }
        final BatchMapping selection = output.getIntList(0);
        if (!resuming) {
            selection.clear();
        }
        int resumeAt = 0;
        try {
            for (int row = nextRow; row < rowCount; row++) {
                if (!resuming) {
                    position(row);
                    nextPredicate = 0;
                    nextColumn = 0;
                }
                nextRow = row;
                resuming = false;
                for (; nextPredicate < predicates.size(); nextPredicate++) {
                    if (!matches(nextPredicate)) {
                        break;
                    }
                }
                if (nextPredicate == predicates.size()) {
                    for (; nextColumn < columnCount; nextColumn++) {
                        if (deferredInput != null || top.inputIndexes.getQuick(nextColumn) < 0) {
                            buffers.getQuick(nextColumn).appendValue(top.functions.getQuick(nextColumn), topInput, (int) selection.size());
                        }
                    }
                    selection.add(row);
                    if (selection.size() >= outputRows && row + 1 < rowCount) {
                        resumeAt = row + 1;
                        break;
                    }
                }
            }
        } catch (QueryPendingException pending) {
            resuming = true;
            throw pending;
        } catch (RuntimeException e) {
            BatchOperator.deferRowError(error, selection.size(), e);
        }
        nextRow = resumeAt;
        final int selected = (int) selection.size();
        mappingKeys.clear();
        output.selectRows(input, selection, mappingKeys, 1);
        for (int i = 0; i < columnCount; i++) {
            final int inputIndex = top.inputIndexes.getQuick(i);
            if (deferredInput != null || inputIndex < 0) {
                buffers.getQuick(i).publish(output.getColumn(i), ColumnType.isSymbol(top.metadata.getColumnType(i)) ? top.getSymbolTable(i) : null);
            } else {
                final ColumnView source = input.getColumn(inputIndex);
                final ColumnView target = output.getColumn(i);
                target.copyFrom(source);
                if (selected < rowCount) {
                    target.selectMapping(selection, output, mappingKeys, 1);
                }
            }
        }
        return resumeAt != 0 || error.hasError() ? Progress.HAVE_MORE_OUTPUT : Progress.NEED_INPUT;
    }

    private Progress nextSelected(BatchView input, BatchView output, int rowCount) {
        if (nextRow == 0 && !resuming) {
            of(input);
        }
        while (nextRow < rowCount) {
            final int row = nextRow;
            if (!resuming) {
                position(row);
                nextPredicate = 0;
            }
            try {
                while (nextPredicate < predicates.size() && matches(nextPredicate)) {
                    nextPredicate++;
                }
            } catch (QueryPendingException e) {
                resuming = true;
                throw e;
            }
            resuming = false;
            nextRow++;
            if (nextPredicate == predicates.size()) {
                projectedBase = input;
                projectedRow = row;
                output.defer(this, input, row, 1);
                if (nextRow < rowCount) {
                    return Progress.HAVE_MORE_OUTPUT;
                }
                nextRow = 0;
                return Progress.NEED_INPUT;
            }
        }
        nextRow = 0;
        output.setRowCount(0);
        return Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return top.functions.size();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return top.getSymbolTable(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return top.newSymbolTable(columnIndex);
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen batchOpen) throws SqlException {
        final SqlExecutionContext executionContext = batchOpen.getExecutionContext();
        if (materialization != null) {
            materialization.staged.open(executionContext.getMemoryTracker());
        }
        for (int i = 0, n = levels.size(); i < n; i++) {
            final Level level = levels.getQuick(i);
            level.input = input;
            level.below = i == 0 ? input : levels.getQuick(i - 1);
            final SymbolTableSource symbols = level.isReferencing() ? level.scopeSymbols : level.below;
            for (int j = 0, count = level.functions.size(); j < count; j++) {
                level.initialized = j + 1;
                level.functions.getQuick(j).init(symbols, executionContext);
            }
        }
        for (int i = 0, n = predicates.size(); i < n; i++) {
            final int level = predicateLevels.getQuick(i);
            initializedPredicates = i + 1;
            predicates.getQuick(i).init(level < 0 ? input : levels.getQuick(level), executionContext);
        }
    }

    @Override
    public @Nullable Throwable leaveMorsel(@Nullable Throwable failure) {
        if (waitingFunctions != null) {
            failure = DeferredScalarPredicate.leaveWaitingFunctions(failure, waitingFunctions);
        }
        if (materialization != null) {
            materialization.clear();
        }
        projectedBase = null;
        projectedRow = -1;
        inputBase = null;
        nextRow = 0;
        nextPredicate = 0;
        nextColumn = 0;
        resuming = false;
        error.clear();
        for (int i = 0, n = memoizers.size(); i < n; i++) {
            memoizers.getQuick(i).clearMemo();
        }
        return failure;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        for (int i = 0, n = levels.size(); i < n; i++) {
            final Level level = levels.getQuick(i);
            failure = Function.cursorClosed(failure, level.functions, level.initialized);
            level.initialized = 0;
            level.input = null;
            level.below = null;
        }
        failure = Function.cursorClosed(failure, predicates, initializedPredicates);
        initializedPredicates = 0;
        if (materialization != null) {
            materialization.clear();
            try {
                materialization.staged.release();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        projectedBase = null;
        inputBase = null;
        nextRow = 0;
        resuming = false;
        error.clear();
        mappingKeys.clear();
        return failure;
    }

    @Override
    public long reportedSize(long inputSize) {
        return predicates.size() == 0 ? inputSize : -1;
    }

    /**
     * The output row, which computes the values it is read for; {@link #toRow} positions it.
     */
    Record getRecord() {
        return top.record;
    }

    @Override
    public Record recordAt(BatchView base, int row) {
        positionAt(base, row);
        return top.record;
    }

    private void positionAt(BatchView base, int row) {
        if (projectedBase != base || projectedRow != row) {
            if (projectedBase != base) {
                of(base);
            }
            position(row);
            projectedBase = base;
            projectedRow = row;
        }
    }

    /**
     * The symbol tables of the output columns, once open.
     */
    SymbolTableSource getSymbolTableSource() {
        return top;
    }

    @Override
    public boolean hasFilters() {
        return predicates.size() > 0;
    }

    void deferOutput(RecordMetadata inputMetadata) throws SqlException {
        inputCopier = BatchCopier.forExecution(inputMetadata);
        materialization = new Materialization();
    }

    /**
     * Appends the computed rows {@code [rowLo, rowHi)} of {@code source}, a batch of this projection's output, to
     * {@code target}, as {@link BatchCopier} appends rows: a value that fails is an error of its cell in the copy.
     */
    @Override
    public void materialize(BatchView source, int rowLo, int rowHi, BatchView target, BatchCopier copier, boolean ownSymbols) {
        materialization.append(source, rowLo, rowHi, target, copier, ownSymbols);
    }

    @Override
    public BatchCopier getInputCopier() {
        return inputCopier;
    }

    void of(BatchView input) {
        projectedBase = null;
        inputRecord.of(input);
        inputRowLo = input.deferredRowLo;
        inputBase = input.deferredBase;
        if (deferredInput != input.deferredProjection) {
            deferredInput = (BatchLazyProjection) input.deferredProjection;
            predicateInput = deferredInput != null ? deferredInput.getRecord() : inputRecord;
            final Record firstInput = levels.getQuick(0).bind(predicateInput);
            if (levels.size() == 1) {
                topInput = firstInput;
            }
        }
    }

    /**
     * Moves to the row of the input, dropping the values computed for the row before, and tests the filters: true
     * when they keep the row. After a wait in a filter, the next call, for the same row, resumes at that filter with
     * the values the row computed.
     */
    boolean toRow(int row) {
        if (!resuming) {
            position(row);
            nextPredicate = 0;
        }
        resuming = false;
        try {
            for (int n = predicates.size(); nextPredicate < n; nextPredicate++) {
                if (!matches(nextPredicate)) {
                    return false;
                }
            }
        } catch (QueryPendingException pending) {
            resuming = true;
            throw pending;
        }
        return true;
    }

    private boolean matches(int index) {
        final int level = predicateLevels.getQuick(index);
        return predicates.getQuick(index).getBool(level < 0 ? predicateInput : levels.getQuick(level).record);
    }

    private void position(int row) {
        projectedBase = null;
        if (deferredInput != null) {
            deferredInput.recordAt(inputBase, row + inputRowLo);
        }
        inputRecord.setRow(row);
        for (int i = 0, n = memoizers.size(); i < n; i++) {
            memoizers.getQuick(i).clearMemo();
        }
    }

    private final class Materialization {
        private final IntList evaluated = new IntList();
        private final IntList indexes = new IntList();
        private final BatchView staged = new BatchView(top.functions.size());
        private BatchView base;
        private int baseOffset;
        private int column;
        private int committed;
        private int firstRow;
        private int row;
        private BatchView suspendedSource;
        private BatchView suspendedTarget;

        void append(BatchView source, int lo, int hi, BatchView target, BatchCopier copier, boolean ownSymbols) {
            if (suspendedSource == null) {
                start(source, lo, copier);
            } else {
                assert suspendedSource == source && suspendedTarget == target && firstRow <= lo && lo <= committed && committed < hi;
            }
            if (evaluated.size() == 0) {
                row = hi;
            }
            try {
                for (; row < hi; row++) {
                    positionAt(source.deferredBase, row + source.deferredRowLo);
                    for (; column < evaluated.size(); column++) {
                        final int c = evaluated.getQuick(column);
                        staged.getBuffer(c, top.metadata.getColumnType(c)).appendValue(top.functions.getQuick(c), topInput, row - firstRow);
                    }
                    column = 0;
                }
            } catch (QueryPendingException pending) {
                publish(source, target, copier, ownSymbols);
                suspendedSource = source;
                suspendedTarget = target;
                throw pending;
            } catch (RuntimeException error) {
                BatchOperator.checkRowError(error);
                publish(source, target, copier, ownSymbols);
                clear();
                throw error;
            }
            publish(source, target, copier, ownSymbols);
            clear();
        }

        void clear() {
            base = null;
            suspendedSource = null;
            suspendedTarget = null;
        }

        private void start(BatchView source, int lo, BatchCopier copier) {
            firstRow = committed = row = lo;
            column = 0;
            base = source.deferredBase;
            baseOffset = source.deferredRowLo;
            indexes.clear();
            indexes.addAll(top.inputIndexes);
            final int count = copier.getColumnCount();
            while (base.deferredProjection != null) {
                final IntList inputs = ((BatchLazyProjection) base.deferredProjection).top.inputIndexes;
                for (int i = 0; i < count; i++) {
                    final int c = copier.getColumnIndex(i);
                    final int index = indexes.getQuick(c);
                    if (index >= 0) {
                        indexes.setQuick(c, inputs.getQuick(index));
                    }
                }
                baseOffset += base.deferredRowLo;
                base = base.deferredBase;
            }
            evaluated.clear();
            for (int i = 0; i < count; i++) {
                final int c = copier.getColumnIndex(i);
                final int index = indexes.getQuick(c);
                if (index < 0) {
                    staged.getBuffer(c, top.metadata.getColumnType(c)).clear();
                    evaluated.add(c);
                }
            }
        }

        private void publish(BatchView source, BatchView target, BatchCopier copier, boolean ownSymbols) {
            if (committed == row) {
                return;
            }
            final int first = target.getRowCount();
            for (int i = 0, n = copier.getColumnCount(); i < n; i++) {
                final int c = copier.getColumnIndex(i);
                final int index = indexes.getQuick(c);
                final int type = top.metadata.getColumnType(c);
                final ColumnBuffer buffer = target.getBuffer(c, type);
                final ColumnView input;
                if (index >= 0) {
                    input = base.getColumn(index);
                    buffer.appendColumnKeepingErrors(input, baseOffset + committed, baseOffset + row, first, ownSymbols);
                } else {
                    input = staged.getColumn(c);
                    staged.getBuffer(c, type).publish(input, ColumnType.isSymbol(type) ? top.getSymbolTable(c) : null);
                    buffer.appendColumnKeepingErrors(input, committed - firstRow, row - firstRow, first, ownSymbols);
                }
                final ColumnView out = target.getColumn(c);
                buffer.publish(out, input.getSymbolTable() != null ? input.getSymbolTable() : out.getSymbolTable());
            }
            target.appendRowIds(source, committed, row);
            target.setRowCount(target.getRowCount() + row - committed);
            committed = row;
        }
    }

    /**
     * A projection of the chain: the functions of its columns over the level below it, and the input column each
     * column passes through unchanged, or -1. A computed SYMBOL column serves the dictionary of its function. The
     * functions of a level whose columns read its earlier columns read the level's columns, then the level below.
     */
    static final class Level implements SymbolTableSource {
        private final ObjList<Function> functions;
        private final IntList inputIndexes;
        private final RecordMetadata metadata;
        private final VirtualRecord record;
        private final @Nullable JoinRecord scope;
        private final SymbolTableSource scopeSymbols = new SymbolTableSource() {
            @Override
            public SymbolTable getSymbolTable(int columnIndex) {
                final int count = functions.size();
                return columnIndex < count ? Level.this.getSymbolTable(columnIndex) : below.getSymbolTable(columnIndex - count);
            }

            @Override
            public SymbolTable newSymbolTable(int columnIndex) {
                final int count = functions.size();
                return columnIndex < count ? Level.this.newSymbolTable(columnIndex) : below.newSymbolTable(columnIndex - count);
            }
        };
        private SymbolTableSource below;
        private int initialized;
        private SymbolTableSource input;

        Level(RecordMetadata metadata, ObjList<Function> functions, IntList inputIndexes, boolean isReferencing) {
            this.metadata = metadata;
            this.functions = functions;
            this.inputIndexes = inputIndexes;
            this.record = new VirtualRecord(functions);
            this.scope = isReferencing ? new JoinRecord(functions.size()) : null;
        }

        ObjList<Function> getFunctions() {
            return functions;
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            final int inputIndex = inputIndexes.getQuick(columnIndex);
            return inputIndex >= 0 ? input.getSymbolTable(inputIndex) : (SymbolTable) functions.getQuick(columnIndex);
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            final int inputIndex = inputIndexes.getQuick(columnIndex);
            return inputIndex >= 0 ? input.newSymbolTable(inputIndex) : ((SymbolFunction) functions.getQuick(columnIndex)).newSymbolTable();
        }

        /**
         * Puts the level over the row of the level below, {@code below}, and returns the row its functions read.
         */
        private Record bind(Record below) {
            if (scope == null) {
                record.of(below);
                return below;
            }
            scope.of(record, below);
            record.of(scope);
            return scope;
        }

        private boolean isReferencing() {
            return scope != null;
        }
    }
}
