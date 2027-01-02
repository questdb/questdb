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


package io.questdb.griffin.batch.agg;

import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The groups that a kernel returns to one thread, see {@link GroupSpec}, whose SYMBOL columns have the symbols of the rows
 * they group.
 */
final class GroupOutput {
    private final GroupSpec spec;
    // by column, null for one of another type than SYMBOL
    private final ObjList<SymbolTable> symbols = new ObjList<>();
    private SymbolTableSource input;

    GroupOutput(GroupSpec spec) {
        this.spec = spec;
    }

    SymbolTable getSymbolTable(int columnIndex) {
        return symbols.getQuick(columnIndex);
    }

    SymbolTable newSymbolTable(int columnIndex) {
        return input.newSymbolTable(spec.getSymbolColumn(columnIndex));
    }

    /**
     * Opens the output for groups of the rows of {@code input}.
     */
    void open(SymbolTableSource input) {
        this.input = input;
        for (int i = 0, n = spec.getMetadata().getColumnCount(); i < n; i++) {
            final int column = spec.getSymbolColumn(i);
            symbols.add(column >= 0 ? input.newSymbolTable(column) : null);
        }
    }

    /**
     * Makes the rows of {@code output} those that the kernel wrote to {@code groups}, groups of set {@code set} with
     * {@code columns}. Nobody reads any other column.
     */
    void publish(NativeOutputs groups, int set, GroupColumns columns, BatchView output) {
        final long batch = groups.getAddress();
        final int rowCount = NativeRowBatch.rowCount(batch);
        output.setRowCount(rowCount);
        if (rowCount == 0) {
            // the kernel describes no columns
            return;
        }
        for (int i = 0, n = symbols.size(); i < n; i++) {
            final ColumnView column = output.getColumn(i);
            final int nativeColumn = columns.getPlace(i);
            if (nativeColumn >= 0) {
                column.ofDescriptor(NativeRowBatch.column(batch, nativeColumn), groups.allocation, symbols.getQuick(i));
                continue;
            }
            final int grouping = spec.getGrouping(set, i);
            if (grouping < 0) {
                column.ofAbsent();
            } else {
                // one value for all rows
                final ColumnBuffer value = output.getBuffer(i, ColumnType.INT);
                value.clear();
                value.appendFixedBits(grouping);
                value.publish(column, null);
                column.mapIdentity(0, 0);
            }
        }
        output.clearRowIds();
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        input = null;
        failure = Misc.freeObjListIfCloseableBestEffort(failure, symbols);
        symbols.clear();
        return failure;
    }
}
