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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.PageFrameReduceTask;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.bind.CompiledFilterSymbolBindVariable;
import io.questdb.jit.CompiledFilter;
import io.questdb.std.DirectLongList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.NotNull;

/**
 * Utils for filtering page frames.
 *
 * @see io.questdb.cairo.sql.async.PageFrameSequence
 */
public class AsyncFilterUtils {

    private AsyncFilterUtils() {
    }

    public static void applyCompiledFilter(
            @NotNull CompiledFilter compiledFilter,
            @NotNull MemoryCARW bindVarMemory,
            @NotNull ObjList<Function> bindVarFunctions,
            @NotNull PageFrameMemory frameMemory,
            @NotNull PageFrameAddressCache pageAddressCache,
            @NotNull DirectLongList dataAddresses,
            @NotNull DirectLongList auxAddresses,
            @NotNull DirectLongList filteredRows,
            long frameRowCount
    ) {
        PageFrameReduceTask.populateJitAddresses(frameMemory, pageAddressCache, dataAddresses, auxAddresses);

        if (filteredRows.getCapacity() < frameRowCount) {
            filteredRows.setCapacity(frameRowCount);
        }

        long hi = compiledFilter.call(
                dataAddresses.getAddress(),
                dataAddresses.size(),
                auxAddresses.getAddress(),
                bindVarMemory.getAddress(),
                bindVarFunctions.size(),
                filteredRows.getAddress(),
                frameRowCount
        );
        filteredRows.setPos(hi);
    }

    public static void applyFilter(
            @NotNull Function filter,
            @NotNull DirectLongList rows,
            @NotNull PageFrameMemoryRecord record,
            long frameRowCount
    ) {
        for (long r = 0; r < frameRowCount; r++) {
            record.setRowIndex(r);
            if (filter.getBool(record)) {
                rows.add(r);
            }
        }
    }

    /**
     * Keeps in {@code rows}, in their order, the rows of the frame {@code record} reads that {@code filter} passes as
     * well: the residual filter, over the rows a partial compiled filter kept, see {@link CompiledFilter#isPartial}.
     */
    public static void applyResidualFilter(
            @NotNull Function filter,
            @NotNull DirectLongList rows,
            @NotNull PageFrameMemoryRecord record
    ) {
        long kept = 0;
        for (long i = 0, n = rows.size(); i < n; i++) {
            final long row = rows.get(i);
            record.setRowIndex(row);
            if (filter.getBool(record)) {
                rows.set(kept++, row);
            }
        }
        rows.setPos(kept);
    }

    public static void prepareBindVarMemory(
            SqlExecutionContext executionContext,
            SymbolTableSource symbolTableSource,
            ObjList<Function> bindVarFunctions,
            MemoryCARW bindVarMemory
    ) throws SqlException {
        if (bindVarFunctions.size() > 0) {
            bindVarMemory.truncate();
            for (int i = 0, n = bindVarFunctions.size(); i < n; i++) {
                final Function function = bindVarFunctions.getQuick(i);
                if (ColumnType.tagOf(function.getType()) == ColumnType.SYMBOL) {
                    assert function instanceof CompiledFilterSymbolBindVariable;
                    function.init(symbolTableSource, executionContext);
                }
                CompiledFilter.appendBindVariable(bindVarMemory, function);
            }
        }
    }
}
