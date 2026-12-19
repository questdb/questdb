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

package io.questdb.griffin.batch;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/** Selected input rows and independent symbol readers for a concurrently updated group partition. */
class GroupPartitionInput implements SymbolTableSource, QuietCloseable {
    final BatchMapping rows = new BatchMapping(16, null);
    final BatchView view;
    private final LongList mappingKeys = new LongList();
    private final IntList symbolColumns = new IntList();
    private final ObjList<SymbolTable> symbolTables = new ObjList<>();
    private SymbolTableSource input;

    GroupPartitionInput(RecordMetadata metadata) {
        view = new BatchView(metadata.getColumnCount());
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (ColumnType.isSymbol(metadata.getColumnType(i))) {
                symbolColumns.add(i);
            }
        }
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(release(null), view));
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        final SymbolTable symbols = symbolTables.getQuiet(columnIndex);
        return symbols != null ? symbols : input.getSymbolTable(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return input.newSymbolTable(columnIndex);
    }

    void open(SymbolTableSource input, SqlExecutionContext context) {
        this.input = input;
        view.open(context.getMemoryTracker());
        rows.setMemoryTracker(context.getMemoryTracker());
        rows.reopen();
        for (int i = 0, n = symbolColumns.size(); i < n; i++) {
            final int column = symbolColumns.getQuick(i);
            symbolTables.extendAndSet(column, input.newSymbolTable(column));
        }
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        failure = Misc.freeObjListIfCloseableBestEffort(failure, symbolTables);
        symbolTables.clear();
        failure = view.release(failure);
        failure = Misc.freeBestEffort(failure, rows);
        input = null;
        return failure;
    }

    void select(BatchView batch) {
        assert batch.deferredProjection == null;
        BatchFilter.select(batch, rows, view, mappingKeys);
        for (int i = 0, n = symbolColumns.size(); i < n; i++) {
            final int column = symbolColumns.getQuick(i);
            view.getColumn(column).setSymbolTable(symbolTables.getQuick(column));
        }
    }
}
