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

package io.questdb.cairo.lv;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.NoRandomAccessRecordCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchRecord;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.LiveViewWalInput;
import io.questdb.griffin.batch.window.LiveViewWindowKernels;
import io.questdb.griffin.batch.window.WindowAccumulatorGroup;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.columns.ColumnFunction;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

public final class BatchLiveViewWindow implements NoRandomAccessRecordCursor {
    private final ObjList<Function> columns;
    private final IntList computedColumns = new IntList();
    // the state address of each row a fold of the kernels reads, one long per row of a batch
    private final DirectLongList foldStates = new DirectLongList(BatchRuntime.BATCH_ROW_COUNT, MemoryTag.NATIVE_GROUP_BY_FUNCTION, true);
    private final int[] inputColumns;
    private final ObjList<WindowFunction> functions;
    private final BatchRecord record = new BatchRecord();
    private final BatchView windowBatch;
    private final SymbolTableSource windowSymbols = new SymbolTableSource() {
        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return (SymbolTable) columns.getQuick(columnIndex);
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return ((SymbolFunction) columns.getQuick(columnIndex)).newSymbolTable();
        }
    };
    private BatchView batch;
    private int batchRows;
    // the column of the results of each call when the view refreshes on kernels
    private IntList callColumns;
    // the state of each call when the view refreshes on kernels, else null, see LiveViewKernelCall
    private ObjList<LiveViewKernelCall> calls;
    private long emitFloor;
    private boolean advancedWindowState;
    // the input row of the first row of the batch the kernels fold
    private int foldBase;
    private BatchView foldInput;
    private RuntimeException foldFailure;
    private int foldedRow = -1;
    // The batch-relative row index [0, count) currently dispatched to LiveViewWindow.processRow()
    // for fused calls, or -1 outside the fused row loop.
    private int fusedRow = -1;
    private boolean hasStatefulCalls;
    private LiveViewWindowKernels kernels;
    // the rows [pendingLo, pendingHi) of the batch that passed the boundary freeze and the anchor dispatch and wait
    // for the kernels to fold them
    private int pendingHi;
    private int pendingLo;
    private BatchView projectedBatch;
    private BatchView visibleInput;
    private BatchOperator projection;
    private RecordMetadata outputMetadata;
    private boolean projecting;
    private boolean pendingProjection;
    private @Nullable BatchLiveViewWindowFactory resetOnClose;
    private boolean retainFixedColumns;
    private MemoryTracker tracker;
    private int row;
    private long skipWriteRows;
    private LiveViewBatchInput source;
    private int timestampIndex;

    public BatchLiveViewWindow(ObjList<Function> columns, ObjList<WindowFunction> functions) {
        this.columns = columns;
        this.inputColumns = new int[columns.size()];
        for (int i = 0; i < columns.size(); i++) {
            final ColumnFunction column = ColumnFunction.unwrap(columns.getQuick(i));
            inputColumns[i] = column == null ? -1 : column.getColumnIndex();
            if (column == null) {
                computedColumns.add(i);
            }
        }
        this.functions = functions;
        this.windowBatch = new BatchView(columns.size());
        this.batch = windowBatch;
    }

    @Override
    public void close() {
        final BatchLiveViewWindowFactory owner = resetOnClose;
        resetOnClose = null;
        final RecordCursor previous = source;
        source = null;
        clearPending();
        Throwable failure = Misc.freeBestEffort(null, previous);
        final boolean retainScratch = retainFixedColumns && owner == null;
        if (kernels != null) {
            failure = kernels.release(failure, retainScratch);
            if (!retainScratch) {
                failure = Misc.freeBestEffort(failure, foldStates);
            }
        }
        if (projecting || (!retainScratch && projection != null)) {
            try {
                final Throwable projectionFailure = projecting && retainScratch && projection instanceof LiveViewWalInput.ScratchRetaining retaining
                        ? retaining.releaseScratch(null, true)
                        : projection.release(null);
                CairoException.rethrowCleanupFailure(projectionFailure);
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            projecting = false;
        }
        failure = Misc.freeBestEffort(failure, record);
        try {
            windowBatch.release(retainScratch);
            if (projectedBatch != null) {
                projectedBatch.release(retainScratch);
                visibleInput.release(retainScratch);
            }
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        if (owner != null) {
            failure = Misc.freeBestEffort(failure, foldStates);
            foldStates.setMemoryTracker(null);
            tracker = null;
            failure = owner.resetState(failure);
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    public Throwable destroy(Throwable failure) {
        retainFixedColumns = false;
        failure = Misc.freeBestEffort(failure, this);
        failure = Misc.freeBestEffort(failure, foldStates);
        failure = Misc.freeBestEffort(failure, windowBatch);
        failure = Misc.freeBestEffort(failure, visibleInput);
        failure = Misc.freeBestEffort(failure, projectedBatch);
        return Misc.freeBestEffort(failure, projection);
    }

    @Override
    public Record getRecord() {
        return record;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return projecting ? projection.getSymbolTable(columnIndex) : windowSymbols.getSymbolTable(columnIndex);
    }

    @Override
    public boolean hasNext() {
        if (++row < batch.getRowCount()) {
            foldedRow++;
            record.setRow(row);
            return true;
        }
        if (!pendingProjection) {
            final int skip = foldWindow();
            if (skip < 0) {
                return false;
            }
            if (!projecting) {
                return publish(windowBatch);
            }
            final int visible = windowBatch.getRowCount() - skip;
            if (visible > 0) {
                for (int i = 0, n = columns.size(); i < n; i++) {
                    visibleInput.getColumn(i).copyFrom(windowBatch.getColumn(i), skip);
                }
                visibleInput.setRowCount(visible);
            }
            if (skip > 0) {
                pendingProjection = visible > 0;
                for (int i = 0, n = outputMetadata.getColumnCount(); i < n; i++) {
                    projectedBatch.getColumn(i).ofAbsent();
                }
                projectedBatch.getColumn(outputMetadata.getTimestampIndex()).copyFrom(windowBatch.getColumn(timestampIndex));
                projectedBatch.setRowCount(skip);
                return publish(projectedBatch);
            }
        }
        pendingProjection = projection.execute(visibleInput, projectedBatch) == BatchOperator.Progress.HAVE_MORE_OUTPUT;
        return publish(projectedBatch);
    }

    private int foldWindow() {
        final BatchView input = source.nextWindowInput();
        if (input == null) {
            foldInput = null;
            foldedRow = -1;
            return -1;
        }
        final int lo = source.nextRowIndex();
        int count = Math.min(batchRows, input.getRowCount() - lo);
        boolean hasFusedCalls = false;
        boolean hasUnfusedCalls = false;
        if (calls != null) {
            for (int i = 0, n = calls.size(); i < n; i++) {
                final LiveViewKernelCall call = calls.getQuick(i);
                if (call != null && call.isWindowStateOwned()) {
                    hasFusedCalls = true;
                } else {
                    hasUnfusedCalls = true;
                }
            }
        }
        // the rows before the first row whose argument fails fold, then the row raises its failure
        final int argumentStop = kernels != null && hasUnfusedCalls ? kernels.prepare(input, lo, count) : count;
        final boolean isArgumentFailing = argumentStop < count;
        count = argumentStop;
        for (int i = 0; i < inputColumns.length; i++) {
            if (inputColumns[i] >= 0) {
                windowBatch.getColumn(i).copyFrom(input.getColumn(inputColumns[i]), lo);
            }
        }
        for (int i = 0, n = computedColumns.size(); i < n; i++) {
            final int index = computedColumns.getQuick(i);
            windowBatch.getBuffer(index, columns.getQuick(index).getType()).clear();
        }
        final Record row = source.getRecord();
        clearPending();
        if (hasFusedCalls && count > 0) {
            for (int i = 0, n = calls.size(); i < n; i++) {
                final LiveViewKernelCall call = calls.getQuick(i);
                if (call != null && call.isWindowStateOwned()) {
                    call.setFusedOutput(appendOutput(i, count));
                }
            }
        }
        foldInput = input;
        foldBase = lo;
        int skip = 0;
        for (int r = 0; r < count; r++) {
            // a boundary that freezes before this row has the kernels fold the rows before it first, see foldPending,
            // and the anchor dispatch records the reset of this row's partition, see LiveViewKernelCall#resetPartition
            fusedRow = hasFusedCalls ? r : -1;
            try {
                source.advanceWindowRow();
            } catch (RuntimeException failure) {
                fusedRow = -1;
                BatchOperator.checkRowError(failure);
                // This row's anchor may fail while earlier window results are still pending.
                foldPending();
                throw failure;
            }
            if (calls != null) {
                if (hasUnfusedCalls) {
                    pendingHi = r + 1;
                }
            } else {
                int first = 0;
                if (!advancedWindowState && functions.size() > 0) {
                    // Fetching the first function's partition key can fail on an unavailable WAL
                    // dictionary before any state changes. A later function can fail after this one ran.
                    functions.getQuick(0).computeNext(row);
                    advancedWindowState = true;
                    first = 1;
                }
                WindowFunction.computeNext(functions, row, first);
                for (int i = 0, n = computedColumns.size(); i < n; i++) {
                    final int index = computedColumns.getQuick(i);
                    final Function column = columns.getQuick(index);
                    windowBatch.getBuffer(index, column.getType()).append(column, row);
                }
            }
            if (projecting && (skipWriteRows > 0 || emitFloor != Numbers.LONG_NULL
                    && columns.getQuick(timestampIndex).getTimestamp(row) < emitFloor)) {
                skip++;
                if (skipWriteRows > 0) {
                    skipWriteRows--;
                }
            }
        }
        fusedRow = -1;
        if (hasUnfusedCalls) {
            foldPending();
        }
        if (isArgumentFailing) {
            final int failingCall = kernels.firstArgumentFailure(argumentStop);
            // Legacy dispatches the row's boundary before any call reads it.
            source.advanceWindowRow();
            if (failingCall > 0) {
                pendingHi = argumentStop + 1;
                foldPending(failingCall);
            }
            final LiveViewKernelCall call = calls.getQuick(failingCall);
            if (call != null) {
                call.readKeyBeforeArgumentFailure(input, lo + argumentStop);
            }
            kernels.raise(argumentStop);
        }
        windowBatch.setRowCount(count);
        for (int i = 0, n = computedColumns.size(); i < n; i++) {
            final int index = computedColumns.getQuick(i);
            final Function column = columns.getQuick(index);
            windowBatch.getBuffer(index, column.getType()).publish(windowBatch.getColumn(index),
                    ColumnType.isSymbol(column.getType()) ? (SymbolTable) column : null);
        }
        return skip;
    }

    private long appendOutput(int call, int count) {
        final int column = callColumns.getQuick(call);
        return windowBatch.getBuffer(column, columns.getQuick(column).getType()).appendFixedRows(count);
    }

    private void clearPending() {
        pendingLo = pendingHi = 0;
        foldInput = null;
        foldFailure = null;
        foldedRow = -1;
        fusedRow = -1;
        if (calls != null) {
            for (int i = 0, n = calls.size(); i < n; i++) {
                final LiveViewKernelCall call = calls.getQuick(i);
                if (call != null) {
                    call.clearPending();
                }
            }
        }
    }

    private boolean publish(BatchView output) {
        batch = output;
        record.of(batch);
        row = 0;
        foldedRow++;
        return true;
    }

    long filteredScanRows() {
        return foldInput != null && foldedRow >= 0
                ? source.scanned(foldInput, foldBase + foldedRow)
                : source.scanned();
    }

    /**
     * Folds the rows of the batch that wait for the kernels, see {@link #pendingLo}, into the state of each call and
     * appends their results to the call's column; nothing when the view refreshes on legacy's functions.
     */
    void foldPending() {
        if (foldFailure != null) {
            throw foldFailure;
        }
        if (pendingLo < pendingHi) {
            try {
                foldPending(calls.size());
            } catch (RuntimeException failure) {
                BatchOperator.checkRowError(failure);
                // A boundary can request this fold inside advanceWindowRow(). Keep the original failure
                // until the batch closes so neither a boundary nor the enclosing dispatch replays its state.
                foldFailure = failure;
                throw failure;
            }
        }
    }

    private void foldPending(int callCount) {
        int stop = pendingHi - pendingLo;
        int failingCall = -1;
        for (int i = 0; i < callCount && stop > 0; i++) {
            final LiveViewKernelCall call = calls.getQuick(i);
            if (call != null && call.isWindowStateOwned()) {
                continue;
            }
            final WindowAccumulatorGroup group = kernels.getGroup(i);
            if (group != null && group.getContributorCall() != i) {
                continue;
            }
            final long output = appendOutput(i, stop);
            if (group != null) {
                for (int p = 0, m = group.getProjectionCount(); p < m; p++) {
                    group.setProjectionAddress(p, appendOutput(group.getProjectionCall(p), stop));
                }
            }
            final int completed;
            if (call == null) {
                completed = kernels.stream(i, pendingLo, stop, 0, output, 0, null);
            } else {
                foldStates.reopen();
                try {
                    completed = call.fold(foldInput, foldBase + pendingLo, pendingLo, stop, foldStates.getAddress(), output);
                } finally {
                    advancedWindowState |= call.hasFolded();
                }
            }
            // A later projection can fail on an earlier row. The first projection wins a tie on the same row.
            if (completed < stop) {
                stop = completed;
                failingCall = i;
            }
        }
        if (failingCall >= 0) {
            final LiveViewKernelCall call = calls.getQuick(failingCall);
            if (call != null) {
                call.raiseKeyFailure();
            }
            kernels.raiseKernelFailure(failingCall);
        }
        pendingLo = pendingHi;
    }

    /**
     * The row of the batch whose boundary freeze and anchor dispatch run, which folds once they ran.
     */
    int getDispatchedRow() {
        return pendingHi;
    }

    /**
     * The batch-relative row index [0, count) currently dispatched to {@link LiveViewWindow#processRow(Record)}
     * for fused calls, or -1 outside the fused row loop.
     */
    int getFusedRow() {
        return fusedRow;
    }

    boolean hasAdvancedWindowState() {
        return advancedWindowState;
    }

    void markAdvancedWindowState() {
        advancedWindowState = true;
    }

    public static boolean isFoldBoundary(RecordCursor cursor) {
        return !(cursor instanceof BatchLiveViewWindow window) || !window.pendingProjection && window.row + 1 == window.batch.getRowCount();
    }

    // The kernels advance the state of the entire fold before hasNext() returns its first row.
    void limitFoldRows(long remaining) {
        batchRows = (int) Math.min(batchRows, remaining);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return projecting ? projection.newSymbolTable(columnIndex) : windowSymbols.newSymbolTable(columnIndex);
    }

    void of(LiveViewBatchInput source, SqlExecutionContext context, long rowBudget) throws SqlException {
        this.advancedWindowState = false;
        this.source = source;
        final MemoryTracker nextTracker = context.getMemoryTracker();
        final boolean nextRetain = context.isLiveViewRefresh()
                && context.getCairoEngine().getConfiguration().getLiveViewRefreshMemoryLimitBytes() == 0
                && (nextTracker == null || !nextTracker.hasLimit());
        if (tracker != nextTracker || (retainFixedColumns && !nextRetain)) {
            Throwable cleanupFailure = null;
            windowBatch.release();
            if (projectedBatch != null) {
                projectedBatch.release();
                visibleInput.release();
            }
            if (projection != null) {
                cleanupFailure = projection.release(cleanupFailure);
            }
            if (kernels != null) {
                cleanupFailure = kernels.release(cleanupFailure, false);
            }
            cleanupFailure = Misc.freeBestEffort(cleanupFailure, foldStates);
            if (tracker != nextTracker) {
                foldStates.setMemoryTracker(nextTracker);
                tracker = nextTracker;
            }
            retainFixedColumns = nextRetain;
            CairoException.rethrowCleanupFailure(cleanupFailure);
        } else {
            retainFixedColumns = nextRetain;
        }
        this.batchRows = source.hasRowDrainBoundary()
                ? 1
                : (rowBudget > 0 ? (int) Math.min(rowBudget, BatchRuntime.BATCH_ROW_COUNT) : BatchRuntime.BATCH_ROW_COUNT);
        this.batch = windowBatch;
        this.foldInput = null;
        this.foldedRow = -1;
        this.pendingProjection = false;
        this.row = -1;
        batch.open(tracker);
        if (kernels != null) {
            if (hasStatefulCalls && hasUnfusedStatefulCalls()) {
                foldStates.reopen();
            }
            kernels.open(source, context);
        }
    }

    private boolean hasUnfusedStatefulCalls() {
        if (calls == null) {
            return false;
        }
        for (int i = 0, n = calls.size(); i < n; i++) {
            final LiveViewKernelCall call = calls.getQuick(i);
            if (call != null && !call.isWindowStateOwned()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Refreshes the view on {@code kernels}: each call folds batches into its state, {@code calls}, whose results go
     * to its column of {@code callColumns}.
     */
    void setKernels(LiveViewWindowKernels kernels, ObjList<LiveViewKernelCall> calls, IntList callColumns) {
        this.kernels = kernels;
        this.calls = calls;
        this.callColumns = callColumns;
        for (int i = 0, n = calls.size(); i < n; i++) {
            if (calls.getQuick(i) != null) {
                hasStatefulCalls = true;
                break;
            }
        }
    }

    void setResetOnClose(@Nullable BatchLiveViewWindowFactory owner) {
        this.resetOnClose = owner;
    }

    void setOutputProjection(BatchOperator projection, RecordMetadata metadata, int timestampIndex) {
        this.projection = projection;
        this.outputMetadata = metadata;
        this.timestampIndex = timestampIndex;
        this.projectedBatch = new BatchView(metadata.getColumnCount());
        this.visibleInput = new BatchView(columns.size());
    }

    void project(SqlExecutionContext context, long skipWriteRows, long emitFloor) throws SqlException {
        this.skipWriteRows = skipWriteRows;
        this.emitFloor = emitFloor;
        this.projecting = true;
        projectedBatch.open(tracker);
        visibleInput.open(tracker);
        BatchOpen.openInPlace(projection, windowSymbols, -1, context);
    }

    @Override
    public long preComputedStateSize() {
        return 0;
    }

    @Override
    public long size() {
        return -1;
    }

    @Override
    public void toTop() {
        throw new UnsupportedOperationException();
    }
}
