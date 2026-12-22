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

import io.questdb.MessageBus;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.async.PageFrameReduceTask;
import io.questdb.cairo.sql.async.PageFrameReduceTaskFactory;
import io.questdb.cairo.sql.async.PageFrameReducer;
import io.questdb.cairo.sql.async.PageFrameSequence;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.jit.CompiledCountOnlyFilter;
import io.questdb.jit.CompiledFilter;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

public class AsyncJitFilteredRecordCursorFactory extends AbstractAsyncFilteredRecordCursorFactory<AsyncJitFilteredRecordCursorFactory.AsyncJitFilterAtom> {
    private static final PageFrameReducer REDUCER = AsyncJitFilteredRecordCursorFactory::reduce;

    /**
     * Takes the base, the filter resources, the LIMIT function and the fan-out, see
     * {@link AbstractAsyncFilteredRecordCursorFactory}, and frees all of them when it throws.
     */
    public AsyncJitFilteredRecordCursorFactory(
            @NotNull CairoEngine engine,
            @NotNull CairoConfiguration configuration,
            @NotNull MessageBus messageBus,
            @NotNull RecordCursorFactory base,
            @NotNull AsyncFilterResources filterResources,
            @NotNull PageFrameReduceTaskFactory reduceTaskFactory,
            @Nullable Function limitLoFunction,
            int limitLoPos,
            int workerCount,
            boolean enablePreTouch,
            @Nullable AsyncFilterFanOut fanOut
    ) {
        super(
                engine,
                configuration,
                messageBus,
                base,
                filterResources,
                AsyncJitFilteredRecordCursorFactory::newAtom,
                REDUCER,
                reduceTaskFactory,
                limitLoFunction,
                limitLoPos,
                workerCount,
                enablePreTouch,
                fanOut,
                "Async JIT Filter"
        );
        assert !(base instanceof FilteredRecordCursorFactory);
        assert !(base instanceof AsyncJitFilteredRecordCursorFactory);
    }

    @Override
    public boolean usesCompiledFilter() {
        return true;
    }

    private static void filter(
            int workerId,
            @NotNull PageFrameMemoryRecord record,
            @NotNull PageFrameReduceTask task,
            @NotNull SqlExecutionCircuitBreaker circuitBreaker,
            @Nullable PageFrameSequence<?> stealingFrameSequence
    ) {
        final PageFrameSequence<AsyncJitFilterAtom> frameSequence = task.getFrameSequence(AsyncJitFilterAtom.class);
        final AsyncJitFilterAtom atom = frameSequence.getAtom();
        final DirectLongList rows = task.getFilteredRows();
        rows.clear();
        final boolean owner = stealingFrameSequence != null && stealingFrameSequence == task.getFrameSequence();
        final int filterId = atom.maybeAcquireFilter(workerId, owner, circuitBreaker);

        try {
            final boolean isParquetFrame = task.isParquetFrame();
            final boolean useLateMaterialization = atom.shouldUseLateMaterialization(filterId, task);

            // The collector reads the rows of a task that is not count-only, so a frame decodes in windows only when
            // the task counts the rows, or adds the columns of the rows that pass once it has filtered them.
            final PageFrameMemory frameMemory;
            if (useLateMaterialization) {
                frameMemory = task.populateFrameMemoryWindow(atom.getFilterUsedColumnIndexes());
            } else {
                frameMemory = task.populateFrameMemory();
            }
            // A frame whose row count is inexact reports its decoded count once populated.
            final long frameRowCount = task.getFrameRowCount();
            record.init(frameMemory);
            final PageFrameMemoryPool frameMemoryPool = frameMemory.getPool();
            long rowLo = 0;

            if (frameMemory.hasColumnTops(atom.getFilterUsedColumnIndexes()) || frameMemory.hasColumnTypeCasts()) {
                // Fall back to the Java filter when a filter column has a column top
                // or the frame has type-cast columns, which the JIT does not handle.
                final Function filter = atom.getFilter(filterId);

                if (task.isCountOnly()) {
                    long count = 0;
                    do {
                        final long rowHi = frameMemory.getWindowRowHi();
                        for (long r = rowLo; r < rowHi; r++) {
                            record.setRowIndex(r);
                            if (filter.getBool(record)) {
                                count++;
                            }
                        }
                        rowLo = rowHi;
                    } while (frameMemoryPool.nextWindow());
                    task.setFilteredRowCount(count);
                } else { // normal filter task
                    do {
                        final long rowHi = frameMemory.getWindowRowHi();
                        final long filteredRowsLo = rows.size();
                        AsyncFilterUtils.applyFilter(filter, rows, record, rowLo, rowHi);
                        frameMemoryPool.retainWindowRows(rows, filteredRowsLo);
                        rowLo = rowHi;
                    } while (atom.hasMoreRowsToFilter(task, rows.size()) && frameMemoryPool.nextWindow());
                    frameMemoryPool.finishWindows();

                    if (isParquetFrame) {
                        atom.getSelectivityStats(filterId).update(rows.size(), rowLo);
                    }
                    atom.materializeRows(task, record, useLateMaterialization);
                }
                return;
            }

            // Use JIT-compiled filter.
            final PageFrameAddressCache addressCache = frameSequence.getPageFrameAddressCache();
            final DirectLongList dataAddresses = task.getDataAddresses();
            final DirectLongList auxAddresses = task.getAuxAddresses();
            final CompiledFilter compiledFilter = atom.getCompiledFilter();

            // A partial compiled filter has no count-only variant: the rows it keeps must pass the Java filter too.
            if (task.isCountOnly() && !compiledFilter.isPartial()) {
                long filteredRowCount = 0;
                do {
                    final long rowHi = frameMemory.getWindowRowHi();
                    PageFrameReduceTask.populateJitAddresses(frameMemory, addressCache, dataAddresses, auxAddresses, rowLo);
                    filteredRowCount += atom.compiledCountOnlyFilter.call(
                            dataAddresses.getAddress(),
                            dataAddresses.size(),
                            auxAddresses.getAddress(),
                            atom.getBindVarMemory().getAddress(),
                            atom.getBindVarFunctions().size(),
                            rowHi - rowLo
                    );
                    rowLo = rowHi;
                } while (frameMemoryPool.nextWindow());
                task.setFilteredRowCount(filteredRowCount);
            } else { // normal filter task, or a count-only task of a partial compiled filter
                do {
                    final long rowHi = frameMemory.getWindowRowHi();
                    final long filteredRowsLo = rows.size();
                    AsyncFilterUtils.applyCompiledFilter(
                            compiledFilter,
                            atom.getBindVarMemory(),
                            atom.getBindVarFunctions(),
                            frameMemory,
                            addressCache,
                            dataAddresses,
                            auxAddresses,
                            rows,
                            rowLo,
                            rowHi
                    );
                    if (compiledFilter.isPartial()) {
                        AsyncFilterUtils.applyResidualFilter(atom.getResidualFilter(filterId), rows, record, filteredRowsLo);
                    }
                    if (!task.isCountOnly()) {
                        frameMemoryPool.retainWindowRows(rows, filteredRowsLo);
                    }
                    rowLo = rowHi;
                } while ((task.isCountOnly() || atom.hasMoreRowsToFilter(task, rows.size())) && frameMemoryPool.nextWindow());
                if (task.isCountOnly()) {
                    task.setFilteredRowCount(rows.size());
                    return;
                }
                frameMemoryPool.finishWindows();
                if (isParquetFrame) {
                    atom.getSelectivityStats(filterId).update(rows.size(), rowLo);
                }
                atom.materializeRows(task, record, useLateMaterialization);

                // Pre-touch native columns, if asked.
                if (frameMemory.getFrameFormat() == PartitionFormat.NATIVE) {
                    atom.preTouchColumns(record, rows, frameRowCount);
                }
            }
        } finally {
            atom.releaseFilter(filterId);
        }
    }

    private static AsyncJitFilterAtom newAtom(
            CairoConfiguration configuration,
            AsyncFilterResources filterResources,
            IntList columnTypes,
            boolean enablePreTouch
    ) {
        final MemoryCARW bindVarMemory = Vm.getCARWInstance(
                configuration.getSqlJitBindVarsMemoryPageSize(),
                configuration.getSqlJitBindVarsMemoryMaxPages(),
                MemoryTag.NATIVE_JIT
        );
        return new AsyncJitFilterAtom(
                configuration,
                filterResources.takeFilter(),
                filterResources.getFilterUsedColumnIndexes(),
                filterResources.takePerWorkerFilters(),
                filterResources.takeResidualFilter(),
                filterResources.takePerWorkerResidualFilters(),
                filterResources.takeCompiledFilter(),
                filterResources.takeCompiledCountOnlyFilter(),
                bindVarMemory,
                filterResources.takeBindVarFunctions(),
                columnTypes,
                enablePreTouch
        );
    }

    private static void reduce(
            int workerId,
            @NotNull PageFrameMemoryRecord record,
            @NotNull PageFrameReduceTask task,
            @NotNull SqlExecutionCircuitBreaker circuitBreaker,
            @Nullable PageFrameSequence<?> stealingFrameSequence
    ) {
        filter(workerId, record, task, circuitBreaker, stealingFrameSequence);
        final boolean owner = stealingFrameSequence != null && stealingFrameSequence == task.getFrameSequence();
        task.getFrameSequence(AsyncJitFilterAtom.class).getAtom().countFanOut(workerId, owner, record, task, circuitBreaker);
    }

    public static class AsyncJitFilterAtom extends AsyncFilterAtom {
        final CompiledCountOnlyFilter compiledCountOnlyFilter;

        /**
         * Takes the filter resources, the count-only filter included, which {@link #close()} frees, also when it
         * throws.
         */
        public AsyncJitFilterAtom(
                CairoConfiguration configuration,
                Function filter,
                IntHashSet filterUsedColumnIndexes,
                ObjList<Function> perWorkerFilters,
                Function residualFilter,
                ObjList<Function> perWorkerResidualFilters,
                CompiledFilter compiledFilter,
                CompiledCountOnlyFilter compiledCountOnlyFilter,
                MemoryCARW bindVarMemory,
                ObjList<Function> bindVarFunctions,
                IntList columnTypes,
                boolean enablePreTouch
        ) {
            this.compiledCountOnlyFilter = compiledCountOnlyFilter;
            super(
                    configuration,
                    compiledFilter,
                    bindVarMemory,
                    bindVarFunctions,
                    filter,
                    filterUsedColumnIndexes,
                    perWorkerFilters,
                    residualFilter,
                    perWorkerResidualFilters,
                    columnTypes,
                    enablePreTouch
            );
        }

        @Override
        public Throwable close(@Nullable Throwable cleanupFailure) {
            return super.close(Misc.freeBestEffort(cleanupFailure, compiledCountOnlyFilter));
        }
    }
}
