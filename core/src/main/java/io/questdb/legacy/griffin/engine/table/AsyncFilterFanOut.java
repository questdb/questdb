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
import io.questdb.legacy.cairo.sql.RecordFanOut;
import io.questdb.legacy.griffin.engine.join.UnnestFanOut;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.TestOnly;

/**
 * Counts the rows that the factories above a scan return for the rows of a page frame that the filter of the scan
 * keeps, on the thread that filters the frame, for a negative LIMIT of the rows above the scan, see
 * AsyncFilteredNegativeLimitRecordCursor. The workers count the rows of their frames in parallel, so the query
 * thread only collects the counts. Without it, the query thread counts the rows of every frame that it collects,
 * which a read through empty arrays does for every row of the scan.
 * <p>
 * The owner of the query counts with the factories above themselves: it reads their rows only once it collected
 * the frames. A worker or a thread that steals work counts with a copy of its own, which it takes with a slot of
 * the locks, as it takes a per-worker filter. A read sets the LIMIT before the frame sequence dispatches a task,
 * see setRowLimit(), and the threads read it through the happens-before edge that the reduce queue provides.
 */
public class AsyncFilterFanOut implements QuietCloseable {
    private final PerWorkerLocks locks;
    private final DirectLongList ownerCountedRows;
    private final RecordFanOut ownerFanOut;
    // the rows that the copy of a slot counted since the start of the read, see getWorkerCountedRowCount()
    private final long[] workerCountedRowCounts;
    private final ObjList<DirectLongList> workerCountedRows;
    private final ObjList<UnnestFanOut> workerFanOuts;
    // the read collects the rows of a frame from its first row, see AsyncFilteredNegativeLimitRecordCursor
    private boolean hasDescendingOrder;
    private boolean initialized;
    private int initializedWorkerCount;
    // Becomes true when countRows() catches a recoverable OOM (such as per-worker JSON buffers
    // exceeding cairo.query.memory.limit.bytes). Workers then skip counting and leave raw
    // filtered row indexes on tasks so the owner can drain, free worker buffers, and count on
    // its single copy.
    private volatile boolean isWorkerOomFallback;
    // the rows that the owner counted since the start of the read, see getOwnerCountedRowCount()
    private long ownerCountedRowCount;
    // Monotonically non-increasing count of fan-out rows the owner still needs from uncollected frames.
    private volatile long remainingRowLimit;
    // the rows above the scan that the read collects, 0 for a read that counts none
    private long rowLimit;

    /**
     * Starts without copies, see addWorkerFanOut(), and allocates no native memory, so the caller frees nothing
     * when it throws.
     */
    public AsyncFilterFanOut(CairoConfiguration configuration, RecordFanOut ownerFanOut, int workerCount) {
        assert workerCount > 0;
        this.ownerFanOut = ownerFanOut;
        this.locks = new PerWorkerLocks(configuration, workerCount);
        this.workerCountedRowCounts = new long[workerCount];
        // a list allocates on its first frame, see countRows()
        this.ownerCountedRows = new DirectLongList(16, MemoryTag.NATIVE_OFFLOAD, true);
        this.workerCountedRows = new ObjList<>(workerCount);
        for (int i = 0; i < workerCount; i++) {
            workerCountedRows.add(new DirectLongList(16, MemoryTag.NATIVE_OFFLOAD, true));
        }
        this.workerFanOuts = new ObjList<>(workerCount);
    }

    /**
     * Takes over the copy for the next worker. A worker takes the copy of the slot that it holds, so every slot
     * needs a copy before the first read.
     */
    public void addWorkerFanOut(UnnestFanOut workerFanOut) {
        assert workerFanOuts.size() < workerCountedRowCounts.length;
        workerFanOuts.add(workerFanOut);
    }

    public void clear() {
        rowLimit = 0;
        remainingRowLimit = 0;
        isWorkerOomFallback = false;
        if (!initialized && initializedWorkerCount == 0) {
            return;
        }
        Throwable failure = null;
        final int initializedWorkers = initializedWorkerCount;
        initialized = false;
        initializedWorkerCount = 0;
        for (int i = 0; i < initializedWorkers; i++) {
            try {
                workerFanOuts.getQuick(i).clear();
            } catch (Throwable th) {
                failure = addFailure(failure, th);
            }
        }
        failure = Misc.freeBestEffort(failure, ownerCountedRows);
        for (int i = 0, n = workerCountedRows.size(); i < n; i++) {
            failure = Misc.freeBestEffort(failure, workerCountedRows.getQuick(i));
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public void close() {
        Throwable failure = null;
        try {
            clear();
        } catch (Throwable th) {
            failure = th;
        }
        failure = Misc.freeObjListBestEffort(failure, workerFanOuts);
        failure = Misc.freeObjListBestEffort(failure, workerCountedRows);
        failure = Misc.freeBestEffort(failure, ownerCountedRows);
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Keeps the rows of the frame that the filter kept and that return rows above the scan, until they return the
     * LIMIT rows, in the order that the read collects them, and replaces the filtered rows of the task with them,
     * as pairs of the row and the rows that it returns above, see
     * AsyncFilteredNegativeLimitRecordCursor.collectCountedFanOutRows(). The read never needs a row past the last
     * pair: it collects the frames in order, and stops once the rows that it keeps return the LIMIT rows, at the
     * last pair of the frame at the latest.
     */
    public void countRows(
            int workerId,
            boolean owner,
            PageFrameMemoryRecord record,
            PageFrameReduceTask task,
            SqlExecutionCircuitBreaker circuitBreaker
    ) {
        final long rowLimit = this.rowLimit;
        if (rowLimit < 1) {
            return;
        }
        // the read of a fan-out limit collects the rows of its frames, see AsyncFilteredNegativeLimitRecordCursor
        assert !task.isCountOnly();
        final DirectLongList rows = task.getFilteredRows();
        final long rowCount = rows.size();
        if (rowCount == 0) {
            return;
        }
        final PageFrameSequence<?> frameSequence = task.getFrameSequence();
        if (this.remainingRowLimit < 1 || !frameSequence.isActive()) {
            rows.clear();
            task.setFilteredRowCount(0);
            return;
        }
        if (this.isWorkerOomFallback) {
            return;
        }
        assert workerFanOuts.size() == workerCountedRowCounts.length;
        final int slot = workerId == -1 && owner ? -1 : locks.acquireSlot(workerId, circuitBreaker);
        // the slot is held from here on, so everything that can throw belongs inside the try that releases it,
        // see PerWorkerLocks.acquireSlot()
        try {
            // Re-check after acquiring the slot: a worker that hit OOM sets isWorkerOomFallback
            // before clearing and releasing its slot, so observing false guarantees an initialized slot.
            if (this.isWorkerOomFallback) {
                return;
            }
            final RecordFanOut fanOut = slot == -1 ? ownerFanOut : workerFanOuts.getQuick(slot);
            final DirectLongList countedRows = slot == -1 ? ownerCountedRows : workerCountedRows.getQuick(slot);
            record.init(task.getFrameMemory());
            long fanOutRowCount = 0;
            long countedRowCount = 0;
            Throwable fanOutError = null;
            // Defer non-fatal per-row evaluation errors onto the task instead of letting them
            // escape into PageFrameReduceJob: this frame may lie past the LIMIT window (either
            // because earlier frames already satisfy rowLimit, or because the valid rows counted
            // ahead of the failing row within this frame satisfy the remaining rows). Throwing
            // out of reduce() would cancel the whole sequence and discard earlier frames.
            try {
                // allocates the list on its first frame
                countedRows.reopen();
                countedRows.clear();
                if (hasDescendingOrder) {
                    for (long i = 0; i < rowCount && fanOutRowCount < this.remainingRowLimit; i++, countedRowCount++) {
                        if ((countedRowCount & 63) == 0 && !frameSequence.isActive()) {
                            break;
                        }
                        fanOutRowCount += countRow(fanOut, record, rows.get(i), countedRows);
                    }
                } else {
                    for (long i = rowCount - 1; i > -1 && fanOutRowCount < this.remainingRowLimit; i--, countedRowCount++) {
                        if ((countedRowCount & 63) == 0 && !frameSequence.isActive()) {
                            break;
                        }
                        fanOutRowCount += countRow(fanOut, record, rows.get(i), countedRows);
                    }
                }
            } catch (Throwable th) {
                if (isImmediateFailure(th)) {
                    throw th;
                }
                if (th instanceof CairoException ce && ce.isOutOfMemory()) {
                    onOomFallback(slot, countedRows);
                    return;
                }
                fanOutError = th;
            }
            // Grow rows before clearing it: if reallocation hits the global RSS limit, rows
            // keeps its raw filtered row indexes intact for the owner's sequential OOM fallback.
            if (countedRows.size() > rows.getCapacity()) {
                try {
                    rows.setCapacity(countedRows.size());
                } catch (CairoException ce) {
                    assert ce.isOutOfMemory() && !isImmediateFailure(ce);
                    onOomFallback(slot, countedRows);
                    return;
                }
            }
            rows.clear();
            if (countedRows.size() > 0) {
                rows.addAll(countedRows);
            }
            task.setFilteredRowCount(rows.size());
            task.markFanOutCounted();
            if (slot == -1) {
                ownerCountedRowCount += countedRowCount;
            } else {
                workerCountedRowCounts[slot] += countedRowCount;
            }
            if (fanOutError != null) {
                task.setDeferredError(fanOutError);
            }
        } finally {
            try {
                (slot == -1 ? ownerFanOut : workerFanOuts.getQuick(slot)).releaseOversizedBuffers();
            } finally {
                if (slot != -1) {
                    locks.releaseSlot(slot);
                }
            }
        }
    }

    /**
     * Returns the locks that the workers and the threads that steal work take a copy with.
     */
    @TestOnly
    public PerWorkerLocks getLocks() {
        return locks;
    }

    /**
     * Returns the rows that the owner of the query counted since the read started.
     */
    @TestOnly
    public long getOwnerCountedRowCount() {
        return ownerCountedRowCount;
    }

    /**
     * Returns the rows that the workers and the threads that steal work counted since the read started.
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
     * Initializes the worker fan-out copies with symbol tables of their own and binds the query's
     * memory tracker to their sources. Bounded counted-row staging lists stay on the global
     * {@link MemoryTag#NATIVE_OFFLOAD} counter (matching {@code negativeLimitRows} and
     * {@code TailWindowDriver}) because {@code cairo.sql.max.negative.limit} bounds their size.
     */
    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
        if (rowLimit < 1) {
            return;
        }
        initialized = true;
        initializedWorkerCount = 0;
        final boolean current = executionContext.getCloneSymbolTables();
        executionContext.setCloneSymbolTables(true);
        try {
            for (int i = 0, n = workerFanOuts.size(); i < n; i++) {
                workerFanOuts.getQuick(i).init(symbolTableSource, executionContext);
                initializedWorkerCount = i + 1;
            }
        } catch (Throwable th) {
            try {
                clear();
            } catch (Throwable cleanupTh) {
                if (cleanupTh != th) {
                    th.addSuppressed(cleanupTh);
                }
            }
            throw th;
        } finally {
            executionContext.setCloneSymbolTables(current);
        }
    }

    /**
     * Tells the order of the scan that the factory reads, at compile time: a descending scan collects the rows of
     * a frame from its first row.
     */
    public void setDescendingOrder(boolean hasDescendingOrder) {
        this.hasDescendingOrder = hasDescendingOrder;
    }

    /**
     * Publishes how many fan-out rows the owner still needs from frames not yet collected.
     * Workers stop counting once a frame covers this remaining budget, or skip counting at 0.
     */
    public void setRemainingRowLimit(long remaining) {
        this.remainingRowLimit = Math.max(0L, remaining);
    }

    /**
     * Sets the rows above the scan that the next read collects, 0 for a read that counts none. Must run before
     * the frame sequence dispatches a task of the read, and before it initializes the atom, see init().
     */
    public void setRowLimit(long rowLimit) {
        this.rowLimit = rowLimit;
        this.remainingRowLimit = rowLimit;
        this.isWorkerOomFallback = false;
        if (rowLimit > 0) {
            ownerCountedRowCount = 0;
            for (int i = 0, n = workerCountedRowCounts.length; i < n; i++) {
                workerCountedRowCounts[i] = 0;
            }
        }
    }

    private static Throwable addFailure(Throwable failure, Throwable th) {
        if (failure == null) {
            return th;
        }
        if (failure != th) {
            failure.addSuppressed(th);
        }
        return failure;
    }

    // Keeps the row when it returns rows above the scan, and returns how many.
    private static long countRow(RecordFanOut fanOut, PageFrameMemoryRecord record, long row, DirectLongList countedRows) {
        record.setRowIndex(row);
        final long rowFanOut = fanOut.getFanOut(record);
        if (rowFanOut > 0) {
            countedRows.add(row);
            countedRows.add(rowFanOut);
            return rowFanOut;
        }
        return 0;
    }

    private static boolean isImmediateFailure(Throwable th) {
        if (th instanceof Error) {
            return true;
        }
        if (th instanceof CairoException ce) {
            return ce.isInterruption() || ce.isCancellation() || ce.isCritical();
        }
        return false;
    }

    // Leave rows untouched as raw filtered row indexes so the owner can drain in-flight tasks,
    // free all worker fan-out buffers, and count sequentially on its single copy. If this frame
    // lies past the LIMIT window, the owner discards it without error.
    private void onOomFallback(int slot, DirectLongList countedRows) {
        this.isWorkerOomFallback = true;
        countedRows.close();
        if (slot != -1) {
            workerFanOuts.getQuick(slot).clear();
        }
    }
}
