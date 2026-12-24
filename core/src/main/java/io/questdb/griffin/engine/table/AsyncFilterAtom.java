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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StatefulAtom;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.PageFrameReduceTask;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.Plannable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.PerWorkerLockOwner;
import io.questdb.griffin.engine.PerWorkerLocks;
import io.questdb.jit.CompiledFilter;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Long256;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Vect;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.atomic.LongAdder;

/**
 * The {@link AsyncFilter} of a parallel filter, with the per-worker locks that hand its clones out, and the columns a
 * task decodes, or pre-touches, after filtering a frame.
 */
public class AsyncFilterAtom extends AsyncFilter implements StatefulAtom, PerWorkerLockOwner, Plannable {
    public static final LongAdder PRE_TOUCH_BLACK_HOLE = new LongAdder();
    private final IntList columnTypes;
    private final PerWorkerLocks perWorkerLocks;
    private final boolean preTouchEnabled;
    private final double preTouchThreshold;
    private AsyncFilterFanOut fanOut;
    private boolean isMaterializedRowLimitDescending;
    private IntHashSet lateMatSkipColumnIndexes;
    // Per-query native memory tracker captured from SqlExecutionContext on init.
    // Null when no per-query limit applies. Workers and operator code feed it to
    // tracker-aware Unsafe overloads to charge allocations to the active workload.
    private MemoryTracker memoryTracker;
    // The most filtered rows of a page frame whose columns the collector reads, see setMaterializedRowLimit().
    private long materializedRowLimit = Long.MAX_VALUE;

    /**
     * Takes the filter resources, which {@link #close()} frees, also when it throws. A thread-safe filter has no
     * clones and hands out no worker slots.
     */
    public AsyncFilterAtom(
            @NotNull CairoConfiguration configuration,
            @Nullable CompiledFilter compiledFilter,
            @Nullable MemoryCARW bindVarMemory,
            @Nullable ObjList<Function> bindVarFunctions,
            @NotNull Function filter,
            @NotNull IntHashSet filterUsedColumnIndexes,
            @Nullable ObjList<Function> perWorkerFilters,
            @Nullable Function residualFilter,
            @Nullable ObjList<Function> perWorkerResidualFilters,
            @NotNull IntList columnTypes,
            boolean preTouchEnabled
    ) {
        super(
                compiledFilter,
                bindVarMemory,
                bindVarFunctions,
                filter,
                filterUsedColumnIndexes,
                perWorkerFilters,
                residualFilter,
                perWorkerResidualFilters,
                perWorkerFilters != null ? perWorkerFilters.size() : 0
        );
        // the residual filter reads a subset of the conjuncts of the filter, so it is thread-safe when the filter is
        assert perWorkerResidualFilters == null || perWorkerFilters != null;
        try {
            perWorkerLocks = perWorkerFilters != null
                    ? new PerWorkerLocks(configuration, perWorkerFilters.size())
                    : null;
            this.columnTypes = columnTypes;
            this.preTouchEnabled = preTouchEnabled;
            this.preTouchThreshold = configuration.getSqlParallelFilterPreTouchThreshold();
        } catch (Throwable th) {
            close(th);
            throw th;
        }
    }

    @Override
    public void clear() {
        final Throwable failure = cursorClosed(null);
        memoryTracker = null;
        lateMatSkipColumnIndexes = null;
        setMaterializedRowLimit(Long.MAX_VALUE, false);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public Throwable close(@Nullable Throwable cleanupFailure) {
        return super.close(Misc.freeBestEffort(cleanupFailure, fanOut));
    }

    /**
     * Counts the rows above the scan for the rows of the frame that the filter kept, where the read counts them, see
     * {@link AsyncFilterFanOut#countRows}.
     */
    public void countFanOut(
            int workerId,
            boolean owner,
            PageFrameMemoryRecord record,
            PageFrameReduceTask task,
            SqlExecutionCircuitBreaker circuitBreaker
    ) {
        if (fanOut != null) {
            fanOut.countRows(workerId, owner, record, task, circuitBreaker);
        }
    }

    @Override
    public Throwable cursorClosed(@Nullable Throwable cleanupFailure) {
        cleanupFailure = super.cursorClosed(cleanupFailure);
        return fanOut != null ? fanOut.clear(cleanupFailure) : cleanupFailure;
    }

    /**
     * The counter of the rows above the scan, null when the filter counts its own rows alone.
     */
    public @Nullable AsyncFilterFanOut getFanOut() {
        return fanOut;
    }

    public @Nullable IntHashSet getLateMaterializationSkipColumnIndexes() {
        final IntHashSet skipSet = lateMatSkipColumnIndexes;
        return skipSet != null ? skipSet : getFilterUsedColumnIndexes();
    }

    public MemoryTracker getMemoryTracker() {
        return memoryTracker;
    }

    @Override
    @TestOnly
    public PerWorkerLocks getPerWorkerLocks() {
        return perWorkerLocks;
    }

    @Override
    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
        memoryTracker = executionContext.getMemoryTracker();
        initFilters(symbolTableSource, executionContext);
        if (fanOut != null) {
            try {
                fanOut.init(symbolTableSource, executionContext);
            } catch (Throwable th) {
                cursorClosed(th);
                throw th;
            }
        }
    }

    /**
     * Filters or counts the rows of the task's page frame, which {@code record} reads, with the Java filter.
     */
    public void filterWithJavaFilter(
            PageFrameReduceTask task,
            PageFrameMemoryRecord record,
            int filterId,
            boolean isLateMaterialization
    ) {
        final Function filter = getFilter(filterId);
        final PageFrameMemory frameMemory = task.getFrameMemory();
        final PageFrameMemoryPool frameMemoryPool = frameMemory.getPool();
        long rowLo = 0;
        if (task.isCountOnly()) {
            long count = 0;
            do {
                final long rowHi = frameMemory.getWindowRowHi();
                count += AsyncFilterUtils.countRows(filter, record, rowLo, rowHi);
                rowLo = rowHi;
            } while (frameMemoryPool.nextWindow());
            task.setFilteredRowCount(count);
            return;
        }
        final DirectLongList rows = task.getFilteredRows();
        do {
            final long rowHi = frameMemory.getWindowRowHi();
            final long filteredRowsLo = rows.size();
            AsyncFilterUtils.applyFilter(filter, rows, record, rowLo, rowHi);
            frameMemoryPool.retainWindowRows(rows, filteredRowsLo);
            rowLo = rowHi;
        } while (hasMoreRowsToFilter(task, rows.size()) && frameMemoryPool.nextWindow());
        materializeRows(task, record, filterId, rowLo, isLateMaterialization);
    }

    /**
     * Whether the collector reads rows of the task past the {@code filteredRowCount} first ones: not when it stopped
     * the sequence, nor when it reaches its LIMIT with these.
     */
    public boolean hasMoreRowsToFilter(PageFrameReduceTask task, long filteredRowCount) {
        return (filteredRowCount < materializedRowLimit || materializedRowLimit == 0 || isMaterializedRowLimitDescending)
                && task.getFrameSequence().isActive();
    }

    /**
     * Completes a task that filtered the first {@code scannedRowCount} rows of its page frame: keeps the filtered rows
     * that the collector reads, and with late materialization adds their remaining columns to the frame memory.
     */
    public void materializeRows(
            PageFrameReduceTask task,
            PageFrameMemoryRecord record,
            int filterId,
            long scannedRowCount,
            boolean isLateMaterialization
    ) {
        final DirectLongList rows = task.getFilteredRows();
        task.getFrameMemory().getPool().finishWindows();
        if (task.isParquetFrame()) {
            getSelectivityStats(filterId).update(rows.size(), scannedRowCount);
        }
        if (!task.getFrameSequence().isActive()) {
            // The collector drops the rows of the tasks in flight when it stops the sequence.
            rows.clear();
        } else if (materializedRowLimit > 0) {
            final long excessRowCount = rows.size() - materializedRowLimit;
            if (excessRowCount > 0) {
                if (isMaterializedRowLimitDescending) {
                    Vect.memmove(rows.getAddress(), rows.getAddress() + excessRowCount * Long.BYTES, materializedRowLimit * Long.BYTES);
                }
                rows.setPos(materializedRowLimit);
            }
            if (isLateMaterialization && task.populateRemainingColumns(getLateMaterializationSkipColumnIndexes(), rows, true)) {
                record.init(task.getFrameMemory());
            }
        }
        task.setFilteredRowCount(rows.size());
    }

    /**
     * Attempts to acquire a slot for the given worker thread.
     * On success, a {@link #releaseFilter(int)} call must follow.
     *
     * @throws io.questdb.cairo.CairoException when circuit breaker has tripped
     */
    public int maybeAcquireFilter(int workerId, boolean owner, SqlExecutionCircuitBreaker circuitBreaker) {
        if (perWorkerLocks == null) {
            return -1;
        }
        if (workerId == -1 && owner) {
            // Owner thread is free to use its own private filter anytime.
            return -1;
        }
        // All other threads, e.g. worker or work stealing threads, must always acquire a lock
        // to use shared resources.
        return perWorkerLocks.acquireSlot(workerId, circuitBreaker);
    }

    /**
     * Pre-touches column values for the filtered rows, if the feature is configured.
     * <p>
     * The idea is to access the memory to page fault and, thus, warm up the pages
     * in parallel, on multiple threads, instead of relying on the "query owner" thread
     * to do it later serially.
     *
     * @param record        record to use
     * @param rows          rows to pre-touch
     * @param frameRowCount total number of rows in the frame
     */
    public void preTouchColumns(PageFrameMemoryRecord record, DirectLongList rows, long frameRowCount) {
        // Only pre-touch if the filter selectivity is high, i.e. when reading the column values may involve random I/O.
        if (!preTouchEnabled || rows.size() > frameRowCount * preTouchThreshold) {
            return;
        }
        // We use a LongAdder as a black hole to make sure that the JVM JIT compiler keeps the load instructions in place.
        long sum = 0;
        for (long p = 0, n = rows.size(); p < n; p++) {
            long r = rows.get(p);
            record.setRowIndex(r);
            for (int i = 0; i < columnTypes.size(); i++) {
                int columnType = columnTypes.getQuick(i);
                switch (ColumnType.tagOf(columnType)) {
                    case ColumnType.BOOLEAN:
                        sum += record.getBool(i) ? 1 : 0;
                        break;
                    case ColumnType.BYTE:
                        sum += record.getByte(i);
                        break;
                    case ColumnType.SHORT:
                        sum += record.getShort(i);
                        break;
                    case ColumnType.CHAR:
                        sum += record.getChar(i);
                        break;
                    case ColumnType.INT:
                    case ColumnType.IPv4:
                    case ColumnType.SYMBOL: // We're interested in pre-touching pages, so we read the symbol key only.
                        sum += record.getInt(i);
                        break;
                    case ColumnType.LONG:
                    case ColumnType.DATE:
                    case ColumnType.TIMESTAMP:
                        sum += record.getLong(i);
                        break;
                    case ColumnType.FLOAT:
                        sum += (long) record.getFloat(i);
                        break;
                    case ColumnType.DOUBLE:
                        sum += (long) record.getDouble(i);
                        break;
                    case ColumnType.LONG256:
                        Long256 l256 = record.getLong256A(i);
                        // Touch only the first part of Long256.
                        sum += l256.getLong0();
                        break;
                    case ColumnType.GEOBYTE:
                        sum += record.getGeoByte(i);
                        break;
                    case ColumnType.GEOSHORT:
                        sum += record.getGeoShort(i);
                        break;
                    case ColumnType.GEOINT:
                        sum += record.getGeoInt(i);
                        break;
                    case ColumnType.GEOLONG:
                        sum += record.getGeoLong(i);
                        break;
                    case ColumnType.STRING:
                        // Touch only the first page of the string contents.
                        sum += record.getStrLen(i);
                        break;
                    case ColumnType.VARCHAR:
                        // Touch only the header of the varchar.
                        sum += record.getVarcharSize(i);
                        break;
                    case ColumnType.BINARY:
                        // Touch only the first page of the binary contents.
                        sum += record.getBinLen(i);
                        break;
                    case ColumnType.UUID:
                        // Touch only the first part of UUID.
                        sum += record.getLong128Lo(i);
                        break;
                }
            }
        }
        // Flush the accumulated sum to the black hole.
        PRE_TOUCH_BLACK_HOLE.add(sum);
    }

    public void releaseFilter(int filterId) {
        if (perWorkerLocks != null) {
            perWorkerLocks.releaseSlot(filterId);
        }
    }

    /**
     * Takes the counter of the rows above the scan, which {@link #close()} frees.
     */
    public void setFanOut(@Nullable AsyncFilterFanOut fanOut) {
        assert this.fanOut == null;
        this.fanOut = fanOut;
    }

    /**
     * Sets how many filtered rows of a page frame the collector reads the columns of: the first ones in scan order,
     * so the last ones of the frame when {@code isDescending} is set. Zero is for a collector that takes the row ids
     * of all filtered rows and reads no column through the task. {@link Long#MAX_VALUE}, the default, is for one that
     * reads every row.
     * <p>
     * Must run before the frame sequence dispatches any reduce task, as {@link #setParentUsedColumns}.
     */
    public void setMaterializedRowLimit(long rowLimit, boolean isDescending) {
        this.materializedRowLimit = rowLimit;
        this.isMaterializedRowLimitDescending = isDescending;
    }

    /**
     * Must run before the frame sequence dispatches any reduce task: workers read
     * {@link #getLateMaterializationSkipColumnIndexes()} without synchronization and
     * rely on the happens-before edge the reduce queue provides after dispatch.
     */
    public void setParentUsedColumns(@Nullable IntHashSet columns) {
        final IntHashSet filterUsedColumnIndexes = getFilterUsedColumnIndexes();
        if (columns == null || filterUsedColumnIndexes == null) {
            lateMatSkipColumnIndexes = null;
            return;
        }
        // Always a fresh set: a previously published one may still be visible to workers.
        final IntHashSet skipSet = new IntHashSet();
        for (int i = 0, n = columnTypes.size(); i < n; i++) {
            if (!columns.contains(i) || filterUsedColumnIndexes.contains(i)) {
                skipSet.add(i);
            }
        }
        lateMatSkipColumnIndexes = skipSet;
    }

    /**
     * As {@link #shouldUseLateMaterialization(int, boolean, boolean)}, for a collector that may read few of the rows
     * that pass the filter, see {@link #setMaterializedRowLimit}.
     */
    public boolean shouldUseLateMaterialization(int filterId, PageFrameReduceTask task) {
        return shouldUseLateMaterialization(
                filterId,
                task.isParquetFrame(),
                task.isCountOnly() || SelectivityStats.isSelective(materializedRowLimit, task.getFrameRowCount())
        );
    }

    @Override
    public void toPlan(PlanSink sink) {
        super.toPlan(sink);
        if (preTouchEnabled) {
            sink.val(" [pre-touch]");
        }
    }
}
