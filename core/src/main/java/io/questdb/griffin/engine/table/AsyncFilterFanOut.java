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

package io.questdb.griffin.engine.table;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.PageFrameReduceTask;
import io.questdb.cairo.sql.async.PageFrameSequence;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.PerWorkerLocks;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * Counts, for a negative LIMIT over the rows that a query returns above a parallel filter, the rows above for each row
 * the filter keeps, on the thread that filters the page frame. The cursor of the last rows collects the counts and
 * stops at the row that completes the LIMIT, see {@link AsyncFilteredNegativeLimitRecordCursor}.
 * <p>
 * The query thread counts with the owner's counter, and the workers and the threads that steal work count with a
 * counter of their own, which they take with a slot of the locks. When the counters of the workers run out of memory,
 * the frames keep their filtered rows, and the query thread releases the workers' counters, see
 * {@link #stopWorkers()}, and counts those rows alone.
 */
public class AsyncFilterFanOut implements QuietCloseable {
    private static final int STOP_CHECK_ROW_MASK = 63;
    private final PerWorkerLocks locks;
    private final DirectLongList ownerCountedRows;
    private final RecordFanOut ownerFanOut;
    private final long[] workerCountedRowCounts;
    private final ObjList<DirectLongList> workerCountedRows;
    private final ObjList<RecordFanOut> workerFanOuts;
    private boolean hasDescendingOrder;
    private volatile boolean isMemoryExhausted;
    private long ownerCountedRowCount;
    private volatile long remainingRowLimit;
    // the rows above the scan that the read collects, 0 for a read that counts none
    private long rowLimit;

    /**
     * Takes the counters, one for each worker, and frees them when it throws.
     */
    public AsyncFilterFanOut(
            @NotNull CairoConfiguration configuration,
            @NotNull RecordFanOut ownerFanOut,
            @NotNull ObjList<RecordFanOut> workerFanOuts
    ) {
        this.ownerFanOut = ownerFanOut;
        this.workerFanOuts = workerFanOuts;
        try {
            final int workerCount = workerFanOuts.size();
            this.locks = new PerWorkerLocks(configuration, workerCount);
            this.workerCountedRowCounts = new long[workerCount];
            this.ownerCountedRows = new DirectLongList(16, MemoryTag.NATIVE_OFFLOAD, true);
            this.workerCountedRows = new ObjList<>(workerCount);
            for (int i = 0; i < workerCount; i++) {
                workerCountedRows.add(new DirectLongList(16, MemoryTag.NATIVE_OFFLOAD, true));
            }
        } catch (Throwable th) {
            Misc.free(ownerFanOut, th);
            Misc.freeObjList(workerFanOuts, th);
            throw th;
        }
    }

    /**
     * Ends the read and releases what it holds. No thread may count.
     */
    public void clear() {
        CairoException.rethrowCleanupFailure(clear(null));
    }

    @Override
    public void close() {
        Throwable failure = clear(null);
        failure = Misc.freeBestEffort(failure, ownerFanOut);
        failure = Misc.freeObjListBestEffort(failure, workerFanOuts);
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Replaces the filtered rows of the task with pairs of a row and the rows it returns above, in the order the cursor
     * collects them, without the rows that return none and the ones past the LIMIT. An error of a row ends the pairs
     * and stays on the task for the cursor, which reports it only when it needs a row past them. Leaves the filtered
     * rows when the counters of the workers ran out of memory.
     */
    public void countRows(
            int workerId,
            boolean owner,
            PageFrameMemoryRecord record,
            PageFrameReduceTask task,
            SqlExecutionCircuitBreaker circuitBreaker
    ) {
        if (rowLimit < 1) {
            return;
        }
        assert !task.isCountOnly();
        final DirectLongList rows = task.getFilteredRows();
        if (rows.size() == 0) {
            return;
        }
        if (remainingRowLimit < 1 || !task.getFrameSequence().isActive()) {
            rows.clear();
            task.setFilteredRowCount(0);
            return;
        }
        if (isMemoryExhausted) {
            return;
        }
        final int slot = workerId == -1 && owner ? -1 : locks.acquireSlot(workerId, circuitBreaker);
        final RecordFanOut fanOut = slot == -1 ? ownerFanOut : workerFanOuts.getQuick(slot);
        try {
            // the thread that released the slot may have cleared its counter
            if (!isMemoryExhausted) {
                countRows(slot, fanOut, record, task, circuitBreaker);
            }
        } finally {
            try {
                fanOut.releaseOversizedBuffers();
            } finally {
                locks.releaseSlot(slot);
            }
        }
    }

    @TestOnly
    public PerWorkerLocks getLocks() {
        return locks;
    }

    /**
     * The filtered rows the query thread counted on a page frame it filtered itself, since the read started.
     */
    @TestOnly
    public long getOwnerCountedRowCount() {
        return ownerCountedRowCount;
    }

    /**
     * The filtered rows the workers and the threads that steal work counted since the read started.
     */
    @TestOnly
    public long getWorkerCountedRowCount() {
        long count = 0;
        for (long slotCount : workerCountedRowCounts) {
            count += slotCount;
        }
        return count;
    }

    /**
     * Opens the counters of a read that {@link #setRowLimit} has count rows. Releases them when it throws.
     */
    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
        if (rowLimit < 1) {
            return;
        }
        final boolean current = executionContext.getCloneSymbolTables();
        try {
            ownerFanOut.init(symbolTableSource, executionContext);
            executionContext.setCloneSymbolTables(true);
            for (int i = 0, n = workerFanOuts.size(); i < n; i++) {
                workerFanOuts.getQuick(i).init(symbolTableSource, executionContext);
            }
        } catch (Throwable th) {
            clear(th);
            throw th;
        } finally {
            executionContext.setCloneSymbolTables(current);
        }
    }

    /**
     * Sets how many rows above the scan the cursor needs past the page frames it collected, which ends the count of a
     * later frame there.
     */
    public void setRemainingRowLimit(long remainingRowLimit) {
        this.remainingRowLimit = remainingRowLimit;
    }

    /**
     * Sets the rows above the scan that the next read collects, 0 for a read that counts none. Precedes {@link #init}
     * and the dispatch of the read.
     */
    public void setRowLimit(long rowLimit) {
        this.rowLimit = rowLimit;
        remainingRowLimit = rowLimit;
        isMemoryExhausted = false;
        if (rowLimit > 0) {
            ownerCountedRowCount = 0;
            for (int i = 0, n = workerCountedRowCounts.length; i < n; i++) {
                workerCountedRowCounts[i] = 0;
            }
        }
    }

    private static Throwable clearBestEffort(@Nullable Throwable failure, RecordFanOut fanOut) {
        try {
            fanOut.clear();
            return failure;
        } catch (Throwable th) {
            return Misc.foldCleanupFailure(failure, th);
        }
    }

    private static boolean isFatal(Throwable th) {
        return th instanceof Error || th instanceof CairoException ce && (ce.isInterruption() || ce.isCancellation() || ce.isCritical());
    }

    private static boolean isOutOfMemory(Throwable th) {
        return th instanceof CairoException ce && ce.isOutOfMemory();
    }

    private void countRows(
            int slot,
            RecordFanOut fanOut,
            PageFrameMemoryRecord record,
            PageFrameReduceTask task,
            SqlExecutionCircuitBreaker circuitBreaker
    ) {
        final DirectLongList countedRows = slot == -1 ? ownerCountedRows : workerCountedRows.getQuick(slot);
        final PageFrameSequence<?> frameSequence = task.getFrameSequence();
        final DirectLongList rows = task.getFilteredRows();
        final long rowCount = rows.size();
        long countedRowCount = 0;
        Throwable rowError = null;
        record.init(task.getFrameMemory());
        try {
            countedRows.reopen();
            countedRows.clear();
            long fanOutRowCount = 0;
            for (; countedRowCount < rowCount && fanOutRowCount < remainingRowLimit; countedRowCount++) {
                if ((countedRowCount & STOP_CHECK_ROW_MASK) == 0) {
                    if (!frameSequence.isActive()) {
                        break;
                    }
                    circuitBreaker.statefulThrowExceptionIfTripped();
                }
                final long row = rows.get(hasDescendingOrder ? countedRowCount : rowCount - 1 - countedRowCount);
                record.setRowIndex(row);
                final long rowFanOut = fanOut.getFanOut(record);
                if (rowFanOut > 0) {
                    countedRows.add(row);
                    countedRows.add(rowFanOut);
                    fanOutRowCount += rowFanOut;
                }
            }
        } catch (Throwable th) {
            if (isFatal(th)) {
                throw th;
            }
            if (isOutOfMemory(th)) {
                onOutOfMemory(slot, countedRows);
                return;
            }
            rowError = th;
        }
        final long countedSize = countedRows.size();
        if (countedSize > rows.getCapacity()) {
            try {
                rows.setCapacity(countedSize);
            } catch (CairoException e) {
                if (isFatal(e) || !e.isOutOfMemory()) {
                    throw e;
                }
                onOutOfMemory(slot, countedRows);
                return;
            }
        }
        rows.clear();
        if (countedSize > 0) {
            rows.addAll(countedRows);
        }
        task.setFilteredRowCount(countedSize);
        task.markFanOutCounted();
        if (slot == -1) {
            ownerCountedRowCount += countedRowCount;
        } else {
            workerCountedRowCounts[slot] += countedRowCount;
        }
        if (rowError != null) {
            task.setDeferredError(rowError);
        }
    }

    private void onOutOfMemory(int slot, DirectLongList countedRows) {
        isMemoryExhausted = true;
        countedRows.close();
        if (slot != -1) {
            workerFanOuts.getQuick(slot).clear();
        }
    }

    private Throwable stopWorkers(@Nullable Throwable failure) {
        rowLimit = 0;
        remainingRowLimit = 0;
        isMemoryExhausted = false;
        for (int i = 0, n = workerFanOuts.size(); i < n; i++) {
            failure = clearBestEffort(failure, workerFanOuts.getQuick(i));
            failure = Misc.freeBestEffort(failure, workerCountedRows.getQuick(i));
        }
        return failure;
    }

    /**
     * Ends the read as {@link #clear()} does, folding each failure into {@code failure}, which it returns.
     */
    Throwable clear(@Nullable Throwable failure) {
        failure = stopWorkers(failure);
        failure = clearBestEffort(failure, ownerFanOut);
        return Misc.freeBestEffort(failure, ownerCountedRows);
    }

    /**
     * The counter of the query thread, with which it counts the filtered rows that a task still holds after
     * {@link #stopWorkers()}.
     */
    RecordFanOut getOwnerFanOut() {
        return ownerFanOut;
    }

    /**
     * False for a read that counts no rows above the scan, and once {@link #stopWorkers()} ended the count.
     */
    boolean isCounting() {
        return rowLimit > 0;
    }

    /**
     * Sets whether the scan returns its rows in descending order: the cursor of the last rows then collects the rows
     * of a page frame from the first one on.
     */
    void setDescendingOrder(boolean hasDescendingOrder) {
        this.hasDescendingOrder = hasDescendingOrder;
    }

    /**
     * Releases the counters of the workers and has the frames filtered from now on keep their rows uncounted. No
     * thread may count.
     */
    void stopWorkers() {
        CairoException.rethrowCleanupFailure(stopWorkers(null));
    }
}
