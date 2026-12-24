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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.PageFrameReduceTask;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.griffin.GenerationFault;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.jit.CompiledFilter;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The filter a parallel operator applies to its page frames: the filter function and its per-worker clones, see
 * {@link ClonedFunction}, the JIT-compiled filter with the memory and the functions of its bind variables, the
 * residual filter of a partial compiled filter and its clones, the columns the filter reads, and the selectivity
 * statistics that decide late materialization, one per worker slot. Owns all of them; the residual filters borrow the
 * conjuncts they evaluate from the filter and its clones, see
 * {@link io.questdb.griffin.engine.functions.bool.BorrowedConjunctsFunction}.
 * <p>
 * Without worker slots, the owner thread, every reducing worker and every work-stealing thread share one statistics
 * instance: a filter that hands out no slots has no per-thread identity to key them on, and {@link SelectivityStats}
 * tolerates concurrent updates.
 */
public class AsyncFilter implements QuietCloseable {
    private final @Nullable ObjList<Function> bindVarFunctions;
    private final @Nullable MemoryCARW bindVarMemory;
    private final @Nullable CompiledFilter compiledFilter;
    private final ClonedFunction filter = new ClonedFunction();
    private final @Nullable IntHashSet filterUsedColumnIndexes;
    private final SelectivityStats ownerSelectivityStats = new SelectivityStats();
    private final @Nullable ObjList<SelectivityStats> perWorkerSelectivityStats;
    private final ClonedFunction residualFilter = new ClonedFunction();
    private boolean isFiltersInitialized;

    /**
     * Takes the filter and bind variable resources of {@code resources}, as the constructor it delegates to does; a
     * consumer of the filter of its page frames reads no count-only filter.
     */
    public AsyncFilter(AsyncFilterResources resources, int slotCount) {
        this(
                resources.takeCompiledFilter(),
                resources.takeBindVarMemory(),
                resources.takeBindVarFunctions(),
                resources.takeFilter(),
                resources.getFilterUsedColumnIndexes(),
                resources.takePerWorkerFilters(),
                resources.takeResidualFilter(),
                resources.takePerWorkerResidualFilters(),
                slotCount
        );
    }

    /**
     * Takes the given resources, which {@link #close()} frees, and keeps statistics of their own for
     * {@code slotCount} worker slots. The residual filter, with its clones, is the filter of the conjuncts a partial
     * compiled filter leaves out, see {@link CompiledFilter#isPartial}, and is null for any other filter. Frees the resources when it throws, and its caller frees none of them: it then
     * calls {@link #close(Throwable)}, which also frees what a subclass assigned before calling this constructor. The
     * constructor of each subclass follows the same contract.
     */
    public AsyncFilter(
            @Nullable CompiledFilter compiledFilter,
            @Nullable MemoryCARW bindVarMemory,
            @Nullable ObjList<Function> bindVarFunctions,
            @Nullable Function filter,
            @Nullable IntHashSet filterUsedColumnIndexes,
            @Nullable ObjList<Function> perWorkerFilters,
            @Nullable Function residualFilter,
            @Nullable ObjList<Function> perWorkerResidualFilters,
            int slotCount
    ) {
        this.compiledFilter = compiledFilter;
        this.bindVarMemory = bindVarMemory;
        this.bindVarFunctions = bindVarFunctions;
        this.filter.setFunction(filter);
        this.filter.setPerWorkerFunctions(perWorkerFilters);
        this.residualFilter.setFunction(residualFilter);
        this.residualFilter.setPerWorkerFunctions(perWorkerResidualFilters);
        this.filterUsedColumnIndexes = filterUsedColumnIndexes;
        ObjList<SelectivityStats> stats = null;
        if (slotCount > 0) {
            try {
                assert GenerationFault.FILTER_STATS.isClear();
                stats = new ObjList<>(slotCount);
                for (int i = 0; i < slotCount; i++) {
                    stats.extendAndSet(i, new SelectivityStats());
                }
            } catch (Throwable th) {
                close(th);
                throw th;
            }
        }
        perWorkerSelectivityStats = stats;
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(close(null));
    }

    /**
     * Frees the compiled filter, the bind variables, the filter, the residual filter and their clones, folding each
     * failure into {@code cleanupFailure}, which it returns.
     */
    public Throwable close(@Nullable Throwable cleanupFailure) {
        isFiltersInitialized = false;
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, compiledFilter);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, bindVarMemory);
        cleanupFailure = Misc.freeObjListBestEffort(cleanupFailure, bindVarFunctions);
        cleanupFailure = residualFilter.close(cleanupFailure);
        return filter.close(cleanupFailure);
    }

    /**
     * Notifies the filter, the residual filter, their clones and the bind variable functions that the cursor has
     * closed and resets the
     * statistics for the next query, folding each failure into {@code cleanupFailure}, which it returns.
     */
    public Throwable cursorClosed(@Nullable Throwable cleanupFailure) {
        if (isFiltersInitialized) {
            isFiltersInitialized = false;
            cleanupFailure = filter.cursorClosed(cleanupFailure);
            cleanupFailure = residualFilter.cursorClosed(cleanupFailure);
            cleanupFailure = Function.cursorClosedBestEffort(cleanupFailure, bindVarFunctions);
        }
        ownerSelectivityStats.clear();
        Misc.clearObjList(perWorkerSelectivityStats);
        return cleanupFailure;
    }

    /**
     * Filters the frame memory of {@code task}, see
     * {@link #filterFrame(int, PageFrameMemory, PageFrameMemoryRecord, PageFrameAddressCache, DirectLongList, DirectLongList, DirectLongList, long)},
     * into its filtered rows with its column address lists, and sets its filtered row count.
     */
    public long filterFrame(int slotId, PageFrameMemoryRecord record, PageFrameReduceTask task) {
        final long filteredRowCount = filterFrame(
                slotId,
                task.getFrameMemory(),
                record,
                task.getFrameSequence().getPageFrameAddressCache(),
                task.getDataAddresses(),
                task.getAuxAddresses(),
                task.getFilteredRows(),
                task.getFrameRowCount()
        );
        task.setFilteredRowCount(filteredRowCount);
        return filteredRowCount;
    }

    public ObjList<Function> getBindVarFunctions() {
        return bindVarFunctions;
    }

    public MemoryCARW getBindVarMemory() {
        return bindVarMemory;
    }

    public CompiledFilter getCompiledFilter() {
        return compiledFilter;
    }

    /**
     * The filter function the worker in {@code slotId} evaluates, see {@link ClonedFunction#get}.
     */
    public Function getFilter(int slotId) {
        return filter.get(slotId);
    }

    public @Nullable IntHashSet getFilterUsedColumnIndexes() {
        return filterUsedColumnIndexes;
    }

    /**
     * The filter the worker in {@code slotId} evaluates on the rows a partial compiled filter keeps, see
     * {@link CompiledFilter#isPartial} and {@link ClonedFunction#get}: the residual filter of the conjuncts the JIT
     * declined, or the filter itself when the generator could not single them out. Null for a filter the JIT compiled
     * whole.
     */
    public @Nullable Function getResidualFilter(int slotId) {
        final Function residual = residualFilter.get(slotId);
        return residual == null && compiledFilter != null && compiledFilter.isPartial() ? filter.get(slotId) : residual;
    }

    public SelectivityStats getSelectivityStats(int slotId) {
        if (slotId == -1 || perWorkerSelectivityStats == null) {
            return ownerSelectivityStats;
        }
        return perWorkerSelectivityStats.getQuick(slotId);
    }

    /**
     * Initializes the filter, the residual filter and their clones, see {@link ClonedFunction#init}, and the bind
     * variable functions, whose values it then copies to the bind variable memory. Releases what the functions built when it throws.
     */
    public void initFilters(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
        isFiltersInitialized = true;
        try {
            filter.init(symbolTableSource, executionContext);
            residualFilter.init(symbolTableSource, executionContext);
            if (bindVarFunctions != null) {
                Function.init(bindVarFunctions, symbolTableSource, executionContext, null);
                AsyncFilterUtils.prepareBindVarMemory(executionContext, symbolTableSource, bindVarFunctions, bindVarMemory);
            }
        } catch (Throwable th) {
            cursorClosed(th);
            throw th;
        }
    }

    /**
     * Reports whether a task decodes only the filter columns of a frame before filtering it. Late materialization
     * pays off for a Parquet frame under a selective filter, and always for a task that only counts the rows that
     * pass.
     */
    public boolean shouldUseLateMaterialization(int slotId, boolean isParquetFrame, boolean isCountOnly) {
        if (!isParquetFrame || filterUsedColumnIndexes == null || filterUsedColumnIndexes.size() == 0) {
            return false;
        }
        return isCountOnly || getSelectivityStats(slotId).shouldUseLateMaterialization();
    }

    public void toPlan(PlanSink sink) {
        sink.val(filter.getFunction());
    }

    /**
     * Rewinds the filter, the residual filter and their clones. A cursor that dispatches its page frames again after its own {@code toTop()}
     * calls this; one that re-reads what its first pass built does not.
     */
    public void toTop() {
        filter.toTop();
        residualFilter.toTop();
    }

    /**
     * Leaves in {@code filteredRows} the rows of the frame in {@code frameMemory} that pass the filter, and returns
     * their number: the compiled filter, which reads the column addresses of the frame from {@code dataAddresses} and
     * {@code auxAddresses}, filters a frame it applies to, see {@link #isCompiledFilterApplicable}, and the filter
     * function of {@code slotId} reads every other frame through {@code record}, as its residual filter reads the rows
     * a partial compiled filter keeps, see {@link CompiledFilter#isPartial}. Updates the selectivity statistics of
     * {@code slotId} for a Parquet frame. The address lists are read only for a frame the compiled filter filters.
     */
    protected long filterFrame(
            int slotId,
            PageFrameMemory frameMemory,
            PageFrameMemoryRecord record,
            PageFrameAddressCache pageAddressCache,
            DirectLongList dataAddresses,
            DirectLongList auxAddresses,
            DirectLongList filteredRows,
            long frameRowCount
    ) {
        filteredRows.clear();
        filterRows(slotId, frameMemory, record, pageAddressCache, dataAddresses, auxAddresses, filteredRows, 0, frameRowCount);
        final long filteredRowCount = filteredRows.size();
        if (frameMemory.getFrameFormat() == PartitionFormat.PARQUET) {
            getSelectivityStats(slotId).update(filteredRowCount, frameRowCount);
        }
        return filteredRowCount;
    }

    /**
     * Navigates {@code pool} to a Parquet frame with the filter columns only and filters it as {@link #filterFrame}
     * does, a window at a time where the frame decodes in windows, see {@link PageFrameMemoryPool#navigateToWindow}.
     * The returned memory holds at least the filtered rows of the filter columns;
     * {@link PageFrameMemory#populateRemainingColumns} adds the other columns.
     */
    protected PageFrameMemory filterFrameWindows(
            int slotId,
            PageFrameMemoryPool pool,
            int frameIndex,
            PageFrameMemoryRecord record,
            PageFrameAddressCache pageAddressCache,
            DirectLongList dataAddresses,
            DirectLongList auxAddresses,
            DirectLongList filteredRows
    ) {
        filteredRows.clear();
        final PageFrameMemory frameMemory = pool.navigateToWindow(frameIndex, filterUsedColumnIndexes);
        record.init(frameMemory);
        long rowLo = 0;
        do {
            final long rowHi = frameMemory.getWindowRowHi();
            final long filteredRowsLo = filteredRows.size();
            filterRows(slotId, frameMemory, record, pageAddressCache, dataAddresses, auxAddresses, filteredRows, rowLo, rowHi);
            pool.retainWindowRows(filteredRows, filteredRowsLo);
            rowLo = rowHi;
        } while (pool.nextWindow());
        pool.finishWindows();
        if (frameMemory.getFrameFormat() == PartitionFormat.PARQUET) {
            getSelectivityStats(slotId).update(filteredRows.size(), rowLo);
        }
        return frameMemory;
    }

    /**
     * Adds to {@code filteredRows} the rows of {@code [rowLo, rowHi)} that pass the filter, see {@link #filterFrame}.
     */
    protected void filterRows(
            int slotId,
            PageFrameMemory frameMemory,
            PageFrameMemoryRecord record,
            PageFrameAddressCache pageAddressCache,
            DirectLongList dataAddresses,
            DirectLongList auxAddresses,
            DirectLongList filteredRows,
            long rowLo,
            long rowHi
    ) {
        if (rowLo >= rowHi) {
            return;
        }
        final long filteredRowsLo = filteredRows.size();
        if (isCompiledFilterApplicable(frameMemory)) {
            AsyncFilterUtils.applyCompiledFilter(
                    compiledFilter,
                    bindVarMemory,
                    bindVarFunctions,
                    frameMemory,
                    pageAddressCache,
                    dataAddresses,
                    auxAddresses,
                    filteredRows,
                    rowLo,
                    rowHi
            );
            if (compiledFilter.isPartial()) {
                AsyncFilterUtils.applyResidualFilter(getResidualFilter(slotId), filteredRows, record, filteredRowsLo);
            }
        } else {
            AsyncFilterUtils.applyFilter(filter.get(slotId), filteredRows, record, rowLo, rowHi);
        }
    }

    /**
     * Whether the compiled filter filters the frame: there is one, no filter column has a column top, and the frame has
     * no column type casts, which only the record resolves.
     */
    private boolean isCompiledFilterApplicable(PageFrameMemory frameMemory) {
        return compiledFilter != null
                && !frameMemory.hasColumnTops(filterUsedColumnIndexes)
                && !frameMemory.hasColumnTypeCasts();
    }
}
