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
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.jit.CompiledFilter;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

public class LatestByCompiledFilter extends BooleanFunction implements UnaryFunction {
    public static final int BATCH_SIZE = 2048;
    private static final ThreadLocal<BatchObserver> TEST_BATCH_OBSERVER = new ThreadLocal<>();
    private final DirectLongList auxAddresses;
    private final MemoryCARW bindVarMemory;
    private final DirectLongList dataAddresses;
    private final IntList filterColumnIndexes;
    private final DirectLongList filteredRows;
    private BatchObserver batchObserver;
    private ObjList<Function> bindVarFunctions;
    private CompiledFilter compiledFilter;
    private Function filter;
    private boolean isFrameCompiled;
    private int preparedFrameIndex = -1;

    public LatestByCompiledFilter(
            CairoConfiguration configuration,
            Function filter,
            CompiledFilter compiledFilter,
            ObjList<Function> bindVarFunctions,
            IntList filterColumnIndexes
    ) {
        this.filter = filter;
        this.compiledFilter = compiledFilter;
        this.bindVarFunctions = bindVarFunctions;
        this.filterColumnIndexes = filterColumnIndexes;
        MemoryCARW bindVarMemory = null;
        DirectLongList filteredRows = null;
        DirectLongList dataAddresses = null;
        DirectLongList auxAddresses = null;
        try {
            bindVarMemory = Vm.getCARWInstance(
                    configuration.getSqlJitBindVarsMemoryPageSize(),
                    configuration.getSqlJitBindVarsMemoryMaxPages(),
                    MemoryTag.NATIVE_JIT
            );
            filteredRows = new DirectLongList(
                    Math.min(BATCH_SIZE, configuration.getPageFrameReduceRowIdListCapacity()),
                    MemoryTag.NATIVE_OFFLOAD,
                    true
            );
            dataAddresses = new DirectLongList(
                    configuration.getPageFrameReduceColumnListCapacity(),
                    MemoryTag.NATIVE_OFFLOAD,
                    true
            );
            auxAddresses = new DirectLongList(
                    configuration.getPageFrameReduceColumnListCapacity(),
                    MemoryTag.NATIVE_OFFLOAD,
                    true
            );
        } catch (Throwable th) {
            Misc.free(auxAddresses, th);
            Misc.free(dataAddresses, th);
            Misc.free(filteredRows, th);
            Misc.free(bindVarMemory, th);
            throw th;
        }
        this.bindVarMemory = bindVarMemory;
        this.filteredRows = filteredRows;
        this.dataAddresses = dataAddresses;
        this.auxAddresses = auxAddresses;
    }

    public static @Nullable DirectLongList apply(
            Function filter,
            PageFrameMemoryPool memoryPool,
            PageFrameAddressCache addressCache,
            int frameIndex,
            long rowLo,
            long rowHi
    ) {
        assert rowHi > rowLo && rowHi - rowLo <= BATCH_SIZE;
        if (filter instanceof LatestByCompiledFilter jit) {
            try {
                PageFrameMemory memory = memoryPool.navigateTo(frameIndex);
                if (frameIndex != jit.preparedFrameIndex) {
                    jit.prepareFrame(memory, addressCache.getColumnCount());
                    jit.preparedFrameIndex = frameIndex;
                }
                if (jit.isFrameCompiled) {
                    if (jit.batchObserver != null) {
                        jit.batchObserver.onJitBatch();
                    }
                    jit.applyBatch(memory, addressCache, rowLo, rowHi - rowLo);
                    return jit.filteredRows;
                }
                if (jit.batchObserver != null) {
                    jit.batchObserver.onJavaFallbackFrame();
                }
            } finally {
                memoryPool.releaseFrameMemory();
            }
        }
        return null;
    }

    @TestOnly
    public static void clearBatchObserverForTesting() {
        TEST_BATCH_OBSERVER.remove();
    }

    @TestOnly
    public static void setBatchObserverForTesting(BatchObserver observer) {
        TEST_BATCH_OBSERVER.set(observer);
    }

    @Override
    public void close() {
        final Function filter = this.filter;
        this.filter = null;
        final CompiledFilter compiledFilter = this.compiledFilter;
        this.compiledFilter = null;
        final ObjList<Function> bindVarFunctions = this.bindVarFunctions;
        this.bindVarFunctions = null;
        Throwable failure = closeBuffers(null);
        failure = Misc.freeBestEffort(failure, compiledFilter);
        failure = Misc.freeObjListBestEffort(failure, bindVarFunctions);
        failure = Misc.freeBestEffort(failure, filter);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public void cursorClosed() {
        if (filter != null) {
            filter.cursorClosed();
        }
    }

    @Override
    public Function getArg() {
        return filter;
    }

    @Override
    public boolean getBool(Record record) {
        return filter.getBool(record);
    }

    @Override
    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
        batchObserver = TEST_BATCH_OBSERVER.get();
        preparedFrameIndex = -1;
        try {
            filteredRows.reopen();
            dataAddresses.reopen();
            auxAddresses.reopen();
            filter.init(symbolTableSource, executionContext);
            Function.init(bindVarFunctions, symbolTableSource, executionContext, null);
            AsyncFilterUtils.prepareBindVarMemory(executionContext, symbolTableSource, bindVarFunctions, bindVarMemory);
        } catch (Throwable th) {
            closeBuffers(th);
            throw th;
        }
    }

    @Override
    public boolean isThreadSafe() {
        return false;
    }

    @Override
    public void toPlan(PlanSink sink) {
        filter.toPlan(sink);
    }

    private void applyBatch(PageFrameMemory memory, PageFrameAddressCache addressCache, long rowLo, long rowCount) {
        final IntList columnTypes = addressCache.getColumnTypes();
        for (int i = 0, n = filterColumnIndexes.size(); i < n; i++) {
            final int columnIndex = filterColumnIndexes.getQuick(i);
            final int columnType = columnTypes.getQuick(columnIndex);
            if (ColumnType.isVarSize(columnType)) {
                dataAddresses.set(columnIndex, memory.getPageAddress(columnIndex));
                auxAddresses.set(columnIndex, memory.getAuxPageAddress(columnIndex)
                        + ColumnType.getDriver(columnType).getAuxVectorOffset(rowLo));
            } else {
                dataAddresses.set(columnIndex, memory.getPageAddress(columnIndex) + (rowLo << ColumnType.pow2SizeOf(columnType)));
            }
        }
        if (filteredRows.getCapacity() < rowCount) {
            filteredRows.setCapacity(rowCount);
        }
        long hi = compiledFilter.call(
                dataAddresses.getAddress(),
                dataAddresses.size(),
                auxAddresses.getAddress(),
                bindVarMemory.getAddress(),
                bindVarFunctions.size(),
                filteredRows.getAddress(),
                rowCount
        );
        filteredRows.setPos(hi);
    }

    private Throwable closeBuffers(Throwable failure) {
        failure = Misc.freeBestEffort(failure, filteredRows);
        failure = Misc.freeBestEffort(failure, dataAddresses);
        failure = Misc.freeBestEffort(failure, auxAddresses);
        return Misc.freeBestEffort(failure, bindVarMemory);
    }

    private void prepareFrame(PageFrameMemory memory, int columnCount) {
        isFrameCompiled = false;
        if (memory.hasColumnTypeCasts()) {
            return;
        }
        for (int i = 0, n = filterColumnIndexes.size(); i < n; i++) {
            final int columnIndex = filterColumnIndexes.getQuick(i);
            if (memory.getPageAddress(columnIndex) == 0 && memory.getAuxPageAddress(columnIndex) == 0) {
                return;
            }
        }
        // An allocation failure can leave only one address table complete.
        if (dataAddresses.size() != columnCount || auxAddresses.size() != columnCount) {
            dataAddresses.clear();
            auxAddresses.clear();
            for (int i = 0; i < columnCount; i++) {
                dataAddresses.add(0);
                auxAddresses.add(0);
            }
        }
        isFrameCompiled = true;
    }

    static void addJitAttr(PlanSink sink, Function filter) {
        if (filter instanceof LatestByCompiledFilter) {
            sink.attr("jit").val(true);
        }
    }

    public interface BatchObserver {
        void onJavaFallbackFrame();

        void onJitBatch();
    }
}
