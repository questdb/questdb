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
import io.questdb.std.Unsafe;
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
        filteredRows.clear();
        applyCompiledFilter(
                compiledFilter,
                bindVarMemory,
                bindVarFunctions,
                frameMemory,
                pageAddressCache,
                dataAddresses,
                auxAddresses,
                filteredRows,
                0,
                frameRowCount
        );
    }

    /**
     * Adds to {@code filteredRows} the rows of {@code [rowLo, rowHi)} that pass the compiled filter.
     */
    public static void applyCompiledFilter(
            @NotNull CompiledFilter compiledFilter,
            @NotNull MemoryCARW bindVarMemory,
            @NotNull ObjList<Function> bindVarFunctions,
            @NotNull PageFrameMemory frameMemory,
            @NotNull PageFrameAddressCache pageAddressCache,
            @NotNull DirectLongList dataAddresses,
            @NotNull DirectLongList auxAddresses,
            @NotNull DirectLongList filteredRows,
            long rowLo,
            long rowHi
    ) {
        PageFrameReduceTask.populateJitAddresses(frameMemory, pageAddressCache, dataAddresses, auxAddresses, rowLo);

        final long rowsLo = filteredRows.size();
        final long rowCount = rowHi - rowLo;
        if (filteredRows.getCapacity() < rowsLo + rowCount) {
            filteredRows.setCapacity(Math.max(rowsLo + rowCount, frameMemory.getRowCount()));
        }

        final long rowsAddress = filteredRows.getAddress() + rowsLo * Long.BYTES;
        final long filteredRowCount = compiledFilter.call(
                dataAddresses.getAddress(),
                dataAddresses.size(),
                auxAddresses.getAddress(),
                bindVarMemory.getAddress(),
                bindVarFunctions.size(),
                rowsAddress,
                rowCount
        );
        if (rowLo > 0) {
            // The compiled filter counts rows from the addresses it reads.
            for (long p = rowsAddress, lim = rowsAddress + filteredRowCount * Long.BYTES; p < lim; p += Long.BYTES) {
                Unsafe.putLong(p, Unsafe.getLong(p) + rowLo);
            }
        }
        filteredRows.setPos(rowsLo + filteredRowCount);
    }

    public static void applyFilter(
            @NotNull Function filter,
            @NotNull DirectLongList rows,
            @NotNull PageFrameMemoryRecord record,
            long frameRowCount
    ) {
        applyFilter(filter, rows, record, 0, frameRowCount);
    }

    /**
     * Adds to {@code rows} the rows of {@code [rowLo, rowHi)} that pass the filter.
     */
    public static void applyFilter(
            @NotNull Function filter,
            @NotNull DirectLongList rows,
            @NotNull PageFrameMemoryRecord record,
            long rowLo,
            long rowHi
    ) {
        for (long r = rowLo; r < rowHi; r++) {
            record.setRowIndex(r);
            if (filter.getBool(record)) {
                rows.add(r);
            }
        }
    }

    /**
     * Counts the rows of {@code [rowLo, rowHi)} that pass the filter.
     */
    public static long countRows(
            @NotNull Function filter,
            @NotNull PageFrameMemoryRecord record,
            long rowLo,
            long rowHi
    ) {
        long count = 0;
        for (long r = rowLo; r < rowHi; r++) {
            record.setRowIndex(r);
            if (filter.getBool(record)) {
                count++;
            }
        }
        return count;
    }

    /**
     * Keeps in {@code rows} from position {@code rowsLo} on, in their order, the rows of the frame {@code record}
     * reads that {@code filter} passes as well: the residual filter, over the rows a partial compiled filter kept, see
     * {@link CompiledFilter#isPartial}.
     */
    public static void applyResidualFilter(
            @NotNull Function filter,
            @NotNull DirectLongList rows,
            @NotNull PageFrameMemoryRecord record,
            long rowsLo
    ) {
        long kept = rowsLo;
        for (long i = rowsLo, n = rows.size(); i < n; i++) {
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
        // don't trigger memory allocation if there are no variables
        if (bindVarFunctions.size() > 0) {
            bindVarMemory.truncate();
            for (int i = 0, n = bindVarFunctions.size(); i < n; i++) {
                Function function = bindVarFunctions.getQuick(i);
                writeBindVarFunction(bindVarMemory, function, symbolTableSource, executionContext);
            }
        }
    }

    private static void writeBindVarFunction(
            MemoryCARW bindVarMemory,
            Function function,
            SymbolTableSource symbolTableSource,
            SqlExecutionContext executionContext
    ) throws SqlException {
        // Each bind-variable slot is 16 bytes wide so UUIDs (i128) fit
        // alongside narrower types in the same fixed-stride layout that
        // the JIT-compiled filter expects (see read_vars_mem in jit/*.h).
        // Smaller types occupy the first 8 bytes; the second 8 bytes are
        // padding.
        final int columnType = function.getType();
        final int columnTypeTag = ColumnType.tagOf(columnType);
        switch (columnTypeTag) {
            case ColumnType.BOOLEAN:
                bindVarMemory.putLong(function.getBool(null) ? 1 : 0);
                break;
            case ColumnType.BYTE:
                bindVarMemory.putLong(function.getByte(null));
                break;
            case ColumnType.GEOBYTE:
                bindVarMemory.putLong(function.getGeoByte(null));
                break;
            case ColumnType.SHORT:
                bindVarMemory.putLong(function.getShort(null));
                break;
            case ColumnType.GEOSHORT:
                bindVarMemory.putLong(function.getGeoShort(null));
                break;
            case ColumnType.CHAR:
                bindVarMemory.putLong(function.getChar(null));
                break;
            case ColumnType.INT:
                bindVarMemory.putLong(function.getInt(null));
                break;
            case ColumnType.IPv4:
                bindVarMemory.putLong(function.getIPv4(null));
                break;
            case ColumnType.GEOINT:
                bindVarMemory.putLong(function.getGeoInt(null));
                break;
            case ColumnType.SYMBOL:
                assert function instanceof CompiledFilterSymbolBindVariable;
                function.init(symbolTableSource, executionContext);
                bindVarMemory.putLong(function.getInt(null));
                break;
            case ColumnType.FLOAT:
                bindVarMemory.putFloat(function.getFloat(null));
                bindVarMemory.putFloat(Float.NaN);
                break;
            case ColumnType.LONG:
                bindVarMemory.putLong(function.getLong(null));
                break;
            case ColumnType.GEOLONG:
                bindVarMemory.putLong(function.getGeoLong(null));
                break;
            case ColumnType.DATE:
                bindVarMemory.putLong(function.getDate(null));
                break;
            case ColumnType.TIMESTAMP:
                bindVarMemory.putLong(function.getTimestamp(null));
                break;
            case ColumnType.DOUBLE:
                bindVarMemory.putDouble(function.getDouble(null));
                break;
            case ColumnType.UUID:
                bindVarMemory.putLong128(function.getLong128Lo(null), function.getLong128Hi(null));
                return;
            default:
                throw SqlException.position(0).put("unsupported bind variable type: ").put(ColumnType.nameOf(columnTypeTag));
        }
        // Pad every non-UUID slot to a fixed 16-byte stride.
        bindVarMemory.putLong(0L);
    }
}
