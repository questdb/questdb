/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

package io.questdb.griffin.batch.scan;

import io.questdb.cairo.CairoException;
import io.questdb.griffin.batch.BatchCopier;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.EmittedBatches;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.RetainedRows;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

/**
 * Reads the rows of an index read in key order. Each key returns to the frames of the keys before it, so the scan gives the
 * rows of Parquet frames their ids alone, see {@link TableScan#retainIndexRows()}, and this reads a batch of them at a time,
 * each frame once. The rows of native frames pass as they are.
 */
final class BatchIndexFetch implements BatchOperator {
    // a row per row id of the input, in input order, whose columns it reads from the table's frames itself
    static final BatchTraits TRAITS = BatchTraits.sameRows().fetch().replay();
    private final EmittedBatches emission = new EmittedBatches();
    private final RowFetch fetch;
    // buffered locators for the pending Parquet batch so an OOM can split and retry cleanly
    private final DirectLongList pendingIds = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT, true);
    private final ColumnView pendingView = new ColumnView();
    // the rows the scan defers, whose frames it records for the fetch
    private final ScanRows rows;
    private final TableScan scan;
    // the rows of the input that the fetch has
    private int inputRow;
    private boolean isRevisitDisabled;
    private boolean isRevisiting;
    private long maxCachedBytes;
    private int pendingPos;
    private long publishedRows;
    private SymbolTableSource symbols;
    private int targetBatchRows = BatchRuntime.BATCH_ROW_COUNT;

    /**
     * A fetch of the rows that the index read of {@code scan}, a scan of its own, defers. {@code memory}: that of the native
     * fetch and its descriptions, or null.
     */
    BatchIndexFetch(TableScan scan, @Nullable ExecutionMemory memory) {
        this.scan = scan;
        rows = scan.retainIndexRows();
        fetch = rows.newFetch(false, memory);
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
        symbols = input;
        inputRow = pendingPos = 0;
        isRevisiting = false;
        isRevisitDisabled = false;
        maxCachedBytes = 0;
        publishedRows = 0;
        targetBatchRows = BatchRuntime.BATCH_ROW_COUNT;
        pendingIds.clear();
        if (rows.isIndexRowsDeferred()) {
            final SqlExecutionContext context = open.getExecutionContext();
            rows.open(context);
            final MemoryTracker tracker = context.getMemoryTracker();
            final long configuredCache = context.getCairoEngine().getConfiguration().getSqlParquetCacheMemorySize();
            final long available = tracker != null ? tracker.getBudget().availableAheadBytes() : Long.MAX_VALUE;
            maxCachedBytes = Math.min(configuredCache, available == Long.MAX_VALUE ? Long.MAX_VALUE : Math.max(available, 0L) / 2);
            final long rowBound = scan.getIndexRowBound();
            final long firstNLimit = scan.getIndexFirstNLimit();
            if (firstNLimit > 0 && firstNLimit < BatchRuntime.BATCH_ROW_COUNT) {
                targetBatchRows = (int) firstNLimit;
            }
            // Cache whole decoded row groups upfront only when more than one batch of rows is expected
            // and no small first-N LIMIT can terminate early; smaller fetches use sparse row decode.
            if (maxCachedBytes > 0
                    && rowBound > BatchRuntime.BATCH_ROW_COUNT
                    && (firstNLimit < 0 || firstNLimit > BatchRuntime.BATCH_ROW_COUNT)) {
                rows.revisit(maxCachedBytes);
                isRevisiting = true;
            }
            pendingIds.setMemoryTracker(tracker);
            pendingIds.reopen();
            emission.open(tracker, BatchCopier.forExecution(scan.getMetadata()).fixedRowBytes(), fetch, PlanAnalysis.metricsOf(context));
        }
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(release(null));
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        output.setRowCount(0);
        final int rowCount = input.getRowCount();
        if (rowCount == 0) {
            return Progress.NEED_INPUT;
        }
        final int buffered = (int) (pendingIds.size() - pendingPos);
        if (!rows.isIndexRowsDeferred() || !rows.isAllIndexRowsDeferred() && rows.isNativeFrame(input.getRowId(0) + RetainedRows.LOCATOR_OFFSET)) {
            if (buffered > 0) {
                publish(output);
                return Progress.HAVE_MORE_OUTPUT;
            }
            for (int i = 0, n = getColumnCount(); i < n; i++) {
                output.getColumn(i).copyFrom(input.getColumn(i));
            }
            output.passRows(input);
            return Progress.NEED_INPUT;
        }
        final int target = Math.min(emission.getRows(), targetBatchRows);
        if (buffered >= target) {
            publish(output);
            return Progress.HAVE_MORE_OUTPUT;
        }
        if (pendingPos > 0) {
            compactPendingIds(buffered);
        }
        final int count = Math.min(rowCount - inputRow, target - buffered);
        for (int i = 0; i < count; i++) {
            pendingIds.add(input.getRowId(inputRow + i) + RetainedRows.LOCATOR_OFFSET);
        }
        inputRow += count;
        if ((int) (pendingIds.size() - pendingPos) >= target) {
            publish(output);
        }
        final int nextTarget = Math.min(emission.getRows(), targetBatchRows);
        if (pendingPos < pendingIds.size() && (int) (pendingIds.size() - pendingPos) >= nextTarget) {
            return Progress.HAVE_MORE_OUTPUT;
        }
        if (inputRow < rowCount) {
            return Progress.HAVE_MORE_OUTPUT;
        }
        inputRow = 0;
        return Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        output.setRowCount(0);
        if (pendingPos < pendingIds.size()) {
            publish(output);
            if (pendingPos < pendingIds.size()) {
                return Progress.HAVE_MORE_OUTPUT;
            }
            pendingPos = 0;
            pendingIds.clear();
        }
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return scan.getColumnCount();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return symbols.getSymbolTable(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return symbols.newSymbolTable(columnIndex);
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        symbols = null;
        isRevisiting = false;
        isRevisitDisabled = false;
        maxCachedBytes = 0;
        publishedRows = 0;
        targetBatchRows = BatchRuntime.BATCH_ROW_COUNT;
        pendingPos = 0;
        pendingView.ofAbsent();
        failure = Misc.freeBestEffort(failure, pendingIds);
        pendingIds.setMemoryTracker(null);
        return rows.release(failure);
    }

    @Override
    public long reportedSize(long inputSize) {
        return inputSize;
    }

    @Override
    public BatchTraits traits() {
        return TRAITS;
    }

    private void compactPendingIds(int buffered) {
        if (buffered > 0) {
            final long addr = pendingIds.getAddress();
            Vect.memmove(addr, addr + (long) pendingPos * Long.BYTES, (long) buffered * Long.BYTES);
            pendingIds.setPos(buffered);
        } else {
            pendingIds.clear();
        }
        pendingPos = 0;
    }

    private void publish(BatchView output) {
        if (!isRevisiting && !isRevisitDisabled && maxCachedBytes > 0 && publishedRows >= BatchRuntime.BATCH_ROW_COUNT) {
            rows.revisit(maxCachedBytes);
            isRevisiting = true;
        }
        int count = Math.min((int) (pendingIds.size() - pendingPos), Math.min(emission.getRows(), targetBatchRows));
        while (true) {
            pendingView.of(ColumnView.LAYOUT_FIXED, pendingIds.getAddress(), pendingIds.size() * Long.BYTES, 0, 0, null);
            pendingView.mapIdentity(0);
            try {
                fetch.add(pendingView, 0, pendingPos, count);
                fetch.fetch(output);
                break;
            } catch (CairoException e) {
                Throwable cleanup = null;
                try {
                    fetch.reset(output);
                } catch (Throwable th) {
                    cleanup = th;
                    Misc.foldCleanupFailure(e, th);
                }
                if (cleanup == null && e.isOutOfMemory()) {
                    if (isRevisiting) {
                        isRevisiting = false;
                        isRevisitDisabled = true;
                        rows.revisit(0);
                        continue;
                    }
                    if (count > 1) {
                        count = count >>> 1;
                        emission.capRows(count);
                        continue;
                    }
                }
                throw e;
            }
        }
        for (int i = 0, n = getColumnCount(); i < n; i++) {
            fetch.publish(i, output.getColumn(i));
        }
        emission.measure(count, output.getWrittenBytes(), fetch);
        publishedRows += count;
        if (targetBatchRows < BatchRuntime.BATCH_ROW_COUNT) {
            targetBatchRows = Math.min(BatchRuntime.BATCH_ROW_COUNT, targetBatchRows << 1);
        }
        pendingPos += count;
        final int remaining = (int) (pendingIds.size() - pendingPos);
        if (remaining <= 0) {
            pendingPos = 0;
            pendingIds.clear();
        } else if (pendingPos > 0) {
            compactPendingIds(remaining);
        }
    }
}
