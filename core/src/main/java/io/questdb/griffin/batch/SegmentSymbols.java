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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Per-reader symbol tables opened from any {@link SymbolTableSource}, one table per column. Supports either
 * lazy creation on first {@link #getSymbolTable(int)} call (default) or eager creation via {@link #open(IntList)}
 * / {@link #open(RecordMetadata)}.
 */
public final class SegmentSymbols implements SymbolTableSource {
    private final boolean isLazy;
    private final SymbolTableSource source;
    private final ObjList<SymbolTable> tables = new ObjList<>(0);

    public SegmentSymbols(SymbolTableSource source) {
        this(source, true);
    }

    public SegmentSymbols(SymbolTableSource source, boolean isLazy) {
        this.source = source;
        this.isLazy = isLazy;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        SymbolTable table = tables.getQuiet(columnIndex);
        if (table == null && isLazy) {
            table = source.newSymbolTable(columnIndex);
            tables.extendAndSet(columnIndex, table);
        }
        return table;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return source.newSymbolTable(columnIndex);
    }

    /**
     * Attaches the opened symbol tables of {@code symbolColumns} to the corresponding columns of {@code view}.
     */
    void apply(BatchView view, IntList symbolColumns) {
        for (int i = 0, n = symbolColumns.size(); i < n; i++) {
            final int col = symbolColumns.getQuick(i);
            view.getColumn(col).setSymbolTable(tables.getQuick(col));
        }
    }

    public ObjList<SymbolTable> getTables() {
        return tables;
    }

    /**
     * Opens a reader-owned symbol table for each column index in {@code symbolColumns}.
     */
    public void open(IntList symbolColumns) {
        assert tables.size() == 0 : "SegmentSymbols opened without releasing previous execution";
        for (int i = 0, n = symbolColumns.size(); i < n; i++) {
            final int col = symbolColumns.getQuick(i);
            tables.extendAndSet(col, source.newSymbolTable(col));
        }
    }

    /**
     * Opens a reader-owned symbol table for each SYMBOL column of {@code metadata}, setting non-SYMBOL slots to null.
     */
    public void open(RecordMetadata metadata) {
        assert tables.size() == 0 : "SegmentSymbols opened without releasing previous execution";
        final int columnCount = metadata.getColumnCount();
        tables.setAll(columnCount, null);
        for (int i = 0; i < columnCount; i++) {
            if (ColumnType.isSymbol(metadata.getColumnType(i))) {
                tables.setQuick(i, source.newSymbolTable(i));
            }
        }
    }

    public @Nullable Throwable release(@Nullable Throwable failure) {
        failure = Misc.freeObjListIfCloseableBestEffort(failure, tables);
        tables.clear();
        return failure;
    }
}
