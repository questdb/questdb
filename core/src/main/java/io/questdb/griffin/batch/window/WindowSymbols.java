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

package io.questdb.griffin.batch.window;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The symbol tables through which one thread resolves the keys of the rows of a window: a table of its own for each
 * SYMBOL column over the table of the input, whether the column is one of the input or the result of a call.
 */
final class WindowSymbols implements SymbolTableSource {
    private final WindowStep step;
    // by output column, null for a column of another type and for one that has no table
    private final ObjList<SymbolTable> tables;
    private SymbolTableSource source;

    WindowSymbols(WindowStep step) {
        this.step = step;
        this.tables = new ObjList<>(step.getMetadata().getColumnCount());
    }

    /**
     * Null for a column that is no SYMBOL.
     */
    @Override
    public @Nullable SymbolTable getSymbolTable(int columnIndex) {
        return tables.getQuick(columnIndex);
    }

    @Override
    public @Nullable SymbolTable newSymbolTable(int columnIndex) {
        return step.newSymbolTable(columnIndex, source);
    }

    /**
     * Takes the tables of {@code source}, the open input of the window.
     */
    void open(SymbolTableSource source) {
        this.source = source;
        final RecordMetadata metadata = step.getMetadata();
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            tables.add(ColumnType.isSymbol(metadata.getColumnType(i)) ? step.newSymbolTable(i, source) : null);
        }
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        failure = Misc.freeObjListIfCloseableBestEffort(failure, tables);
        tables.clear();
        source = null;
        return failure;
    }
}
