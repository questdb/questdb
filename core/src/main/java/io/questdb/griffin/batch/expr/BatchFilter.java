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

import io.questdb.griffin.batch.BatchMapping;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.LiveViewWalInput;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.scan.DictionaryConjuncts;
import io.questdb.griffin.batch.scan.LateFilterRows;
import io.questdb.griffin.batch.scan.MorselReader;
import io.questdb.griffin.batch.scan.MorselScan;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Chars;
import io.questdb.std.DirectIntList;
import io.questdb.std.IntHashSet;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.Nullable;

/**
 * Keeps the rows its predicate holds for. One that can wait for WAL progress evaluates no row its consumer does not read.
 */
class BatchFilter implements BatchOperator, LiveViewWalInput.ScratchRetaining {
    private final int columnCount;
    // the conjuncts that the dictionaries of the source can decide, or null
    private final @Nullable DictionaryConjuncts configuredDictionaries;
    // the rows the filter keeps of a window its source reads in two phases, or null
    private final @Nullable LateFilterRows configuredLateRows;
    // raised after the rows kept before the row that failed are out, as a row-at-a-time execution raises it
    private final AsyncQueryErrorState error = new AsyncQueryErrorState();
    private final boolean isDirectBackwardSymbolEq;
    private final boolean isSecondaryDictionaries;
    private final LongList mappingKeys = new LongList();
    private final @Nullable ObjList<MissingSymbolCheck> missingSymbolChecks;
    private final @Nullable StringSink missingSymbolSink;
    private final BatchPredicate predicate;
    private final BatchTraits traits;
    // the rows the consumer still reads from the output, see BatchOperator#demand
    private long demand = Long.MAX_VALUE;
    // the rows that are enough for downstream stages and consumer, see BatchOperator#enoughRows
    private long enoughRows = Long.MAX_VALUE;
    private @Nullable DictionaryConjuncts dictionaries;
    private int directSymbolColIndex = -1;
    private @Nullable SymbolMapReader directSymbolReader;
    private int directSymbolTargetKey = -1;
    private @Nullable SqlExecutionContext executionContext;
    private SymbolTableSource input;
    // whether beginOpen proved this filter rejects every row via a static SymbolMapReader lookup
    private boolean isAlwaysEmpty;
    // the filter has more rows of its input than its output holds, or an error that comes after them
    private boolean isInputPending;
    // whether predicate.open has completed (deferred for variable-size slot values until first non-empty batch)
    private boolean isPredicateOpen;
    // a wait suspended the filter after the rows it selected before it
    private boolean isResuming;
    // see resumeAfterErrors
    private boolean isResumingAfterErrors;
    // the rows of the input from rowLo on, or null before a row failed
    private @Nullable BatchView rest;
    // the first row of the input to test, the one behind the last that failed
    private int rowLo;
    private @Nullable LateFilterRows lateRows;

    /**
     * A filter of rows of {@code columnCount} columns, which owns {@code predicate}.
     * {@code lateColumns}: the input columns the filter reads to choose its rows, which its input may read before its
     * other columns, see {@link LateFilterRows}, or null. {@code dictionaries}: the conjuncts of {@code predicate} that
     * its input may test on dictionaries before it reads the rows, or null.
     */
    BatchFilter(int columnCount, BatchTraits traits, BatchPredicate predicate, @Nullable IntHashSet lateColumns,
                @Nullable IntHashSet lateAuxOnlyColumns, @Nullable IntHashSet lateConsumedColumns,
                @Nullable DictionaryConjuncts dictionaries,
                boolean isSecondaryDictionaries,
                @Nullable ObjList<MissingSymbolCheck> missingSymbolChecks, boolean isDirectBackwardSymbolEq) {
        this.columnCount = columnCount;
        this.traits = traits;
        this.predicate = predicate;
        this.configuredDictionaries = dictionaries;
        this.isSecondaryDictionaries = isSecondaryDictionaries;
        this.configuredLateRows = lateColumns != null ? new LateFilterRows(lateColumns, lateAuxOnlyColumns, lateConsumedColumns) : null;
        this.missingSymbolChecks = missingSymbolChecks;
        this.missingSymbolSink = missingSymbolChecks != null ? new StringSink() : null;
        this.isDirectBackwardSymbolEq = isDirectBackwardSymbolEq;
    }

    /**
     * The traits of a filter that evaluates its predicate as {@code evaluation} tells: a selection entry per kept row.
     * {@code canReplay}: a second evaluation of a row gives the value of the first.
     */
    static BatchTraits traits(BatchTraits.Evaluation evaluation, boolean canReplay) {
        return BatchTraits.subsetRows().selection().evaluation(evaluation).replay(canReplay)
                .rowBytes(Integer.BYTES).demandTransparent();
    }

    @Override
    public long estimateFilteredRows(MorselScan scan, long inputBound, SqlExecutionContext context) {
        if (isAlwaysEmpty) {
            return 0L;
        }
        if (inputBound <= 0) {
            return inputBound;
        }
        if (waitsAtOpen()
                || !traits.canReplay()
                || !(predicate instanceof NativePredicate np)
                || !np.isSelfContained()
                || !(scan instanceof TableScan tableScan)
                || tableScan.getPageFrameCursor() == null) {
            return -1L;
        }
        final IntHashSet readColumns = new IntHashSet();
        if (!predicate.addReadColumns(readColumns) || readColumns.size() == 0) {
            return -1L;
        }
        final boolean wasPipelineOpen = this.input != null;
        boolean openedTemporarily = false;
        try (DirectIntList selected = new DirectIntList(512, MemoryTag.NATIVE_DEFAULT)) {
            if (!isPredicateOpen) {
                if (wasPipelineOpen) {
                    ensureOpen();
                } else {
                    openedTemporarily = true;
                    np.open(tableScan.getPageFrameCursor(), context);
                }
            }
            final long[] matched = {0L};
            final long sampled = tableScan.sampleNativeSlices(readColumns, 8, 512, batch -> {
                selected.clear();
                np.select(batch, selected, Long.MAX_VALUE);
                matched[0] += selected.size();
            });
            if (sampled <= 0) {
                return -1L;
            }
            // Laplace-smoothed selectivity estimate avoids extreme 0 estimates from small samples.
            final long estimate = Math.round(((double) matched[0] + 0.5) / (sampled + 1.0) * inputBound);
            return Math.min(inputBound, Math.max(1L, estimate));
        } catch (CairoException e) {
            if (e.isInterruption()) {
                throw e;
            }
            return -1L;
        } catch (SqlException | RuntimeException ignored) {
            return -1L;
        } finally {
            if (openedTemporarily) {
                np.releaseScratch(null, false);
            }
        }
    }

    @Override
    public boolean hasDictionaryFilter() {
        return configuredDictionaries != null;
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
        final Throwable failure = release(null);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, predicate));
    }

    @Override
    public long demand(long rows) {
        demand = rows;
        return BatchOperator.super.demand(rows);
    }

    @Override
    public long enoughRows(long outputRows) {
        enoughRows = outputRows;
        return Long.MAX_VALUE;
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        if (isAlwaysEmpty) {
            output.setRowCount(0);
            return Progress.NEED_INPUT;
        }
        if (lateRows != null && lateRows.hasOutput()) {
            return emit(output);
        }
        if (error.hasError()) {
            error.throwError();
        }
        if (input.getRowCount() == 0) {
            output.setRowCount(0);
            return Progress.NEED_INPUT;
        }
        if (isDirectSymbolScan() && !isResuming
                && (lateRows == null || !lateRows.isKept())
                && (dictionaries == null || !dictionaries.isApplied())) {
            final Progress direct = tryExecuteDirectSymbolEq(input, output);
            if (direct != null) {
                return direct;
            }
        }
        ensureOpen();
        final boolean isTested = dictionaries != null && dictionaries.isApplied();
        if (isTested && dictionaries.isPassing()) {
            output.slice(input, 0, input.getRowCount());
            return Progress.NEED_INPUT;
        }
        final int totalRows = input.getRowCount();
        final int from = rowLo;
        final int remaining = totalRows - from;
        final int sliceRows = directSymbolTargetKey >= 0 && !predicate.readsLongBatches()
                && (lateRows == null || !lateRows.isKept()) && remaining > BatchRuntime.BATCH_ROW_COUNT
                ? BatchRuntime.BATCH_ROW_COUNT : remaining;
        final BatchMapping selection = output.getIntList(0, sliceRows);
        if (!isResuming) {
            selection.clear();
        }
        isResuming = false;
        isInputPending = false;
        try {
            final BatchView rows = from > 0 || sliceRows < totalRows ? restOf(input, from, sliceRows) : input;
            if (isTested) {
                dictionaries.select(rows, from, selection);
            } else {
                isInputPending = predicate.select(rows, selection, demand);
            }
        } catch (QueryPendingException pending) {
            isResuming = true;
            rowLo = from;
            throw pending;
        } catch (RuntimeException e) {
            if (isResumingAfterErrors) {
                BatchOperator.checkRowError(e);
                // the consumer drops the rows before the one that failed
                rowLo = from + ((NativePredicate) predicate).getLastFailedRow() + 1;
                if (lateRows != null) {
                    lateRows.dropRows();
                }
                throw e;
            }
            BatchOperator.deferRowError(error, selection.size() + (lateRows != null ? lateRows.pendingRows() : 0), e);
        }
        for (long i = 0, n = from > 0 ? selection.size() : 0; i < n; i++) {
            selection.set(i, from + selection.get(i));
        }
        if (isInputPending) {
            // predicate.select still has unread rows inside [from, from + sliceRows); keep rowLo at from.
            rowLo = from;
        } else if (!error.hasError() && from + sliceRows < totalRows) {
            // Current slice completed, advance to the next slice regardless of demand so unread rows are never dropped.
            rowLo = from + sliceRows;
            isInputPending = true;
        } else {
            rowLo = 0;
        }
        isInputPending |= error.hasError();
        if (lateRows != null && lateRows.collect(input, selection, error.hasError())) {
            return emit(output);
        }
        if (from == 0 && sliceRows == totalRows && selection.size() == totalRows) {
            output.slice(input, 0, totalRows);
        } else {
            BatchView.select(input, selection, output, mappingKeys);
        }
        return isInputPending ? Progress.HAVE_MORE_OUTPUT : Progress.NEED_INPUT;
    }

    private @Nullable Progress tryExecuteDirectSymbolEq(BatchView input, BatchView output) {
        final ColumnView col = input.getColumn(directSymbolColIndex);
        if (col.getLayout() != ColumnView.LAYOUT_FIXED || col.getIndexAddress() != 0 || col.hasRowErrors()) {
            return null;
        }
        final SymbolTable colSymbols = col.getSymbolTable();
        if (colSymbols != null && colSymbols.getBackingSymbolMapReader() != directSymbolReader) {
            return null;
        }
        final int step = col.getIdentityStep();
        final long base = col.getDataAddress();
        if (base == 0 || (step != -1 && step != 1)) {
            return null;
        }
        final int rows = input.getRowCount();
        final int from = rowLo;
        final int start = col.getIdentityStart();
        final int firstPhys = start + from * step;
        final int lastPhys = start + (rows - 1) * step;
        final int minPhys = Math.min(firstPhys, lastPhys);
        final int maxPhys = Math.max(firstPhys, lastPhys);
        if (minPhys < 0 || (((long) maxPhys + 1L) << 2) > col.getDataSize()) {
            return null;
        }
        rowLo = 0;
        final int target = directSymbolTargetKey;
        final long stride = (long) step << 2;
        long ptr = base + ((long) firstPhys << 2);
        int r = from;
        final int unrolledEnd = rows - 3;
        int firstHit = -1;
        for (; r < unrolledEnd; r += 4, ptr += stride << 2) {
            if (Unsafe.getInt(ptr) == target) {
                firstHit = r;
                break;
            }
            if (Unsafe.getInt(ptr + stride) == target) {
                firstHit = r + 1;
                ptr += stride;
                break;
            }
            if (Unsafe.getInt(ptr + (stride << 1)) == target) {
                firstHit = r + 2;
                ptr += stride << 1;
                break;
            }
            if (Unsafe.getInt(ptr + stride * 3) == target) {
                firstHit = r + 3;
                ptr += stride * 3;
                break;
            }
        }
        if (firstHit < 0) {
            for (; r < rows; r++, ptr += stride) {
                if (Unsafe.getInt(ptr) == target) {
                    firstHit = r;
                    break;
                }
            }
        }
        if (firstHit < 0) {
            isInputPending = false;
            output.setRowCount(0);
            return Progress.NEED_INPUT;
        }
        r = firstHit;
        final long cap = Math.max(1L, Math.min(Math.min(demand, enoughRows), BatchRuntime.BATCH_ROW_COUNT));
        final int initCap = (int) Math.min(rows - r, cap);
        final BatchMapping selection = output.getIntList(0, initCap);
        selection.clear();
        selection.add(r);
        r++;
        ptr += stride;
        int matched = 1;
        if (matched < cap) {
            for (; r < rows; r++, ptr += stride) {
                if (Unsafe.getInt(ptr) == target) {
                    selection.add(r);
                    if (++matched >= cap) {
                        r++;
                        break;
                    }
                }
            }
        }
        if (r < rows) {
            rowLo = r;
            isInputPending = true;
        } else {
            isInputPending = false;
        }
        if (from == 0 && !isInputPending && selection.size() == rows) {
            output.slice(input, 0, rows);
        } else {
            BatchView.select(input, selection, output, mappingKeys);
        }
        return isInputPending ? Progress.HAVE_MORE_OUTPUT : Progress.NEED_INPUT;
    }

    /**
     * The {@code count} rows of {@code input} from row {@code from} on.
     */
    private BatchView restOf(BatchView input, int from, int count) {
        if (rest == null) {
            rest = new BatchView(columnCount);
        }
        rest.slice(input, from, count);
        return rest;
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
    public long getDictionaryDroppedRows() {
        return dictionaries != null ? dictionaries.getDroppedRowCount() : 0;
    }

    @Override
    public boolean hasCostlyRows() {
        return predicate.hasCostlyRows();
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
    public boolean isAlwaysEmpty() {
        return isAlwaysEmpty;
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen batchOpen) throws SqlException {
        final SqlExecutionContext executionContext = batchOpen.getExecutionContext();
        this.input = input;
        this.directSymbolColIndex = -1;
        this.directSymbolReader = null;
        this.directSymbolTargetKey = -1;
        final boolean isDeferrableNative = !predicate.isWaiting()
                && predicate instanceof NativePredicate np
                && np.canDeferOpen();
        if (missingSymbolChecks != null) {
            // Initialize deferrable native slot functions once before reading bind values so
            // shared bind-variable Function instances are never initialized twice.
            if (isDeferrableNative) {
                ((NativePredicate) predicate).init(input, executionContext);
            }
            this.isAlwaysEmpty = checkAllMissingSymbols(input, executionContext);
            if (isAlwaysEmpty) {
                this.executionContext = executionContext;
                if (predicate instanceof NativePredicate np) {
                    if (np.hasOpenTimeInputs()) {
                        predicate.open(input, executionContext);
                        this.isPredicateOpen = true;
                    } else {
                        this.isPredicateOpen = false;
                    }
                } else {
                    predicate.open(input, executionContext);
                    this.isPredicateOpen = true;
                }
                return;
            }
        } else {
            this.isAlwaysEmpty = false;
        }
        // Only a morsel reader can defer payload reads: a single native frame exposes all its columns, and the preparation
        // that reads the first rows of a scan reads them whole.
        if (configuredLateRows != null && input instanceof MorselReader reader) {
            lateRows = configuredLateRows;
            reader.openLateFilter(lateRows, executionContext.getMemoryTracker());
        }
        if (configuredDictionaries == null && isDeferrableNative
                && (directSymbolTargetKey >= 0 || ((NativePredicate) predicate).shouldDeferFilterOpen())) {
            if (missingSymbolChecks == null) {
                ((NativePredicate) predicate).init(input, executionContext);
            }
            this.executionContext = executionContext;
            isPredicateOpen = false;
        } else {
            predicate.open(input, executionContext);
            isPredicateOpen = true;
        }
        if (configuredDictionaries != null && !executionContext.getCairoEngine().getBatchTestHooks().isDictionaryFilterDeclined()) {
            if (input instanceof MorselReader reader) {
                dictionaries = configuredDictionaries;
                dictionaries.open(executionContext.getMemoryTracker(), PlanAnalysis.metricsOf(executionContext));
                reader.openDictionaries(dictionaries);
            } else if (isSecondaryDictionaries && batchOpen.getInputSource() instanceof MorselReader reader) {
                dictionaries = configuredDictionaries;
                dictionaries.open(executionContext.getMemoryTracker(), PlanAnalysis.metricsOf(executionContext));
                reader.openSecondaryDictionaries(dictionaries);
            }
        }
    }

    @Override
    public @Nullable Throwable leaveMorsel(@Nullable Throwable failure) {
        isInputPending = false;
        isResuming = false;
        rowLo = 0;
        if (rest != null) {
            rest.clearViews();
        }
        if (lateRows != null) {
            lateRows.reset();
        }
        error.clear();
        try {
            predicate.leaveMorsel();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        return failure;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        return releaseScratch(failure, false);
    }

    @Override
    public @Nullable Throwable releaseScratch(@Nullable Throwable failure, boolean retainScratch) {
        if (dictionaries != null) {
            dictionaries.release();
            dictionaries = null;
        }
        failure = predicate.releaseScratch(failure, retainScratch);
        demand = Long.MAX_VALUE;
        enoughRows = Long.MAX_VALUE;
        directSymbolColIndex = -1;
        directSymbolReader = null;
        directSymbolTargetKey = -1;
        executionContext = null;
        isAlwaysEmpty = false;
        isInputPending = false;
        isPredicateOpen = false;
        isResuming = false;
        isResumingAfterErrors = false;
        rowLo = 0;
        if (rest != null) {
            rest.clearViews();
        }
        error.clear();
        mappingKeys.clear();
        lateRows = Misc.free(lateRows);
        input = null;
        return failure;
    }

    @Override
    public boolean addReadColumns(IntHashSet columns) {
        if (configuredLateRows == null) {
            return predicate.addReadColumns(columns);
        }
        configuredLateRows.addColumns(columns);
        return true;
    }

    @Override
    public void addTo(NativeRun run) {
        ensureOpen();
        run.addFilter(columnCount, ((NativePredicate) predicate).getState());
    }

    private void ensureOpen() {
        if (!isPredicateOpen) {
            ((NativePredicate) predicate).completeOpen(input, executionContext);
            isPredicateOpen = true;
        }
    }

    private boolean isDirectSymbolScan() {
        return directSymbolTargetKey >= 0 && Math.min(demand, enoughRows) < BatchRuntime.BATCH_ROW_COUNT;
    }

    private boolean checkAllMissingSymbols(SymbolTableSource source, SqlExecutionContext context) {
        assert missingSymbolChecks != null && missingSymbolSink != null;
        final int n = missingSymbolChecks.size();
        if (isDirectBackwardSymbolEq && n == 1 && missingSymbolChecks.getQuick(0).values.size() == 1) {
            final MissingSymbolCheck check = missingSymbolChecks.getQuick(0);
            final SymbolTable table = source.getSymbolTable(check.columnIndex);
            final SymbolMapReader reader = table != null ? table.getBackingSymbolMapReader() : null;
            if (reader == null) {
                return false;
            }
            final int key = check.resolveSingleKey(reader, context, missingSymbolSink);
            if (key == SymbolTable.VALUE_NOT_FOUND) {
                return true;
            }
            if (key >= 0) {
                directSymbolColIndex = check.columnIndex;
                directSymbolReader = reader;
                directSymbolTargetKey = key;
            }
            return false;
        }
        boolean hasAllMissing = false;
        for (int i = 0; i < n; i++) {
            final MissingSymbolCheck check = missingSymbolChecks.getQuick(i);
            final SymbolTable table = source.getSymbolTable(check.columnIndex);
            final SymbolMapReader reader = table != null ? table.getBackingSymbolMapReader() : null;
            if (reader == null) {
                if (check.hasUnboundBind(context)) {
                    return false;
                }
                continue;
            }
            final int status = check.checkValues(reader, context, missingSymbolSink);
            if (status == MissingSymbolCheck.STATUS_UNBOUND) {
                return false;
            }
            if (status == MissingSymbolCheck.STATUS_ALL_MISSING) {
                hasAllMissing = true;
            }
        }
        return hasAllMissing;
    }

    static final class MissingSymbolValue {
        static final int KEY_UNBOUND = Integer.MIN_VALUE;
        private final int bindIndex;
        private final @Nullable String bindName;
        private final @Nullable String constant;
        private final boolean isBindVariable;

        private MissingSymbolValue(boolean isBindVariable, int bindIndex, @Nullable String bindName, @Nullable String constant) {
            this.isBindVariable = isBindVariable;
            this.bindIndex = bindIndex;
            this.bindName = bindName;
            this.constant = constant;
        }

        static MissingSymbolValue constant(@Nullable CharSequence value) {
            return new MissingSymbolValue(false, -1, null, value != null ? Chars.toString(value) : null);
        }

        static MissingSymbolValue indexedBind(int bindIndex) {
            return new MissingSymbolValue(true, bindIndex, null, null);
        }

        static MissingSymbolValue namedBind(String bindName) {
            return new MissingSymbolValue(true, -1, bindName, null);
        }

        boolean isUnbound(SqlExecutionContext context) {
            if (!isBindVariable) {
                return false;
            }
            final BindVariableService vars = context.getBindVariableService();
            if (vars == null) {
                return true;
            }
            final Function fn = bindName != null ? vars.getFunction(bindName) : vars.getFunction(bindIndex);
            return fn == null;
        }

        int resolveKey(SymbolMapReader reader, SqlExecutionContext context, StringSink sink) {
            if (!isBindVariable) {
                return constant == null ? SymbolTable.VALUE_IS_NULL : reader.keyOf(constant);
            }
            final BindVariableService vars = context.getBindVariableService();
            if (vars == null) {
                return KEY_UNBOUND;
            }
            final Function fn = bindName != null ? vars.getFunction(bindName) : vars.getFunction(bindIndex);
            if (fn == null) {
                return KEY_UNBOUND;
            }
            final int tag = ColumnType.tagOf(fn.getType());
            return switch (tag) {
                case ColumnType.NULL -> SymbolTable.VALUE_IS_NULL;
                case ColumnType.VARCHAR -> {
                    final Utf8Sequence utf8 = fn.getVarcharA(null);
                    if (utf8 == null) {
                        yield SymbolTable.VALUE_IS_NULL;
                    }
                    sink.clear();
                    if (!Utf8s.utf8ToUtf16(utf8, sink)) {
                        yield SymbolTable.VALUE_IS_NULL;
                    }
                    yield reader.keyOf(sink);
                }
                case ColumnType.STRING, ColumnType.SYMBOL -> {
                    final CharSequence cs = fn.getStrA(null);
                    yield cs == null ? SymbolTable.VALUE_IS_NULL : reader.keyOf(cs);
                }
                case ColumnType.CHAR -> {
                    final char c = fn.getChar(null);
                    if (c == 0) {
                        yield SymbolTable.VALUE_IS_NULL;
                    }
                    sink.clear();
                    sink.put(c);
                    yield reader.keyOf(sink);
                }
                case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG -> {
                    final long v = switch (tag) {
                        case ColumnType.BYTE -> fn.getByte(null);
                        case ColumnType.SHORT -> fn.getShort(null);
                        case ColumnType.INT -> Numbers.intToLong(fn.getInt(null));
                        default -> fn.getLong(null);
                    };
                    if (v == Numbers.LONG_NULL) {
                        yield SymbolTable.VALUE_IS_NULL;
                    }
                    sink.clear();
                    sink.put(v);
                    yield reader.keyOf(sink);
                }
                default -> KEY_UNBOUND;
            };
        }
    }

    static final class MissingSymbolCheck {
        static final int STATUS_ALL_MISSING = 1;
        static final int STATUS_PRESENT = 0;
        static final int STATUS_UNBOUND = -1;
        final int columnIndex;
        final ObjList<MissingSymbolValue> values;

        MissingSymbolCheck(int columnIndex, ObjList<MissingSymbolValue> values) {
            this.columnIndex = columnIndex;
            this.values = values;
        }

        int checkValues(SymbolMapReader reader, SqlExecutionContext context, StringSink sink) {
            boolean isAllMissing = values.size() > 0;
            for (int i = 0, n = values.size(); i < n; i++) {
                final int key = values.getQuick(i).resolveKey(reader, context, sink);
                if (key == MissingSymbolValue.KEY_UNBOUND) {
                    return STATUS_UNBOUND;
                }
                if (key != SymbolTable.VALUE_NOT_FOUND) {
                    isAllMissing = false;
                }
            }
            return isAllMissing ? STATUS_ALL_MISSING : STATUS_PRESENT;
        }

        boolean hasUnboundBind(SqlExecutionContext context) {
            for (int i = 0, n = values.size(); i < n; i++) {
                if (values.getQuick(i).isUnbound(context)) {
                    return true;
                }
            }
            return false;
        }

        int resolveSingleKey(SymbolMapReader reader, SqlExecutionContext context, StringSink sink) {
            return values.getQuick(0).resolveKey(reader, context, sink);
        }
    }

    /**
     * A predicate that fails evaluates whole batches, unless it can wait, and tells the rows of a batch that failed.
     */
    @Override
    public boolean resumeAfterErrors() {
        if (predicate instanceof NativePredicate program && traits.evaluation() == BatchTraits.Evaluation.FROM_TAIL) {
            program.readFromTail();
            isResumingAfterErrors = true;
        }
        return isResumingAfterErrors;
    }

    /**
     * Whether the source tested the rows of the batch on dictionaries, reads its columns in two phases or samples the rows
     * the filter keeps, or the filter is in the middle of the batch.
     */
    @Override
    public boolean isApart() {
        return isDirectSymbolScan() || isInputPending || dictionaries != null && dictionaries.isApplied() || lateRows != null && lateRows.isKept();
    }

    @Override
    public boolean isDeferredOpen() {
        return !isAlwaysEmpty && !isPredicateOpen;
    }

    @Override
    public boolean isNative() {
        return !isAlwaysEmpty && (isPredicateOpen ? predicate.getKernelState() != 0 : predicate instanceof NativePredicate np && np.isSelfContained());
    }

    @Override
    public boolean readsLongBatches() {
        return isDirectSymbolScan() && configuredDictionaries == null || predicate.readsLongBatches();
    }

    @Override
    public boolean isInlineFilter() {
        return true;
    }

    @Override
    public boolean isInlineSafe() {
        return isNative() && !waitsAtOpen();
    }

    @Override
    public boolean isSingleFrameStage() {
        return !waitsAtOpen();
    }
}
