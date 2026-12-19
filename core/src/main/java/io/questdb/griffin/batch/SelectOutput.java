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

import io.questdb.cairo.sql.DelegatingRecord;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The output of a query: the pipeline's columns, directly or through the pipeline's deferred projection. The symbol
 * tables it hands out read the tables of the pipeline's current execution, so a consumer keeps them when its cursor
 * executes again, until the cursor closes.
 */
final class SelectOutput extends ResultBatch.Output {
    private final ObjList<CursorSymbolTable> symbolTables = new ObjList<>();

    SelectOutput(BatchPipeline pipeline) {
        super(pipeline, true, !pipeline.hasDeferredProjection());
    }

    @Override
    void clearSymbolTables() {
        symbolTables.clear();
    }

    @Override
    SymbolTable getSymbolTable(int columnIndex) {
        CursorSymbolTable view = symbolTables.getQuiet(columnIndex);
        if (view == null) {
            final SymbolTable table = pipeline.getSymbolTable(columnIndex);
            if (table == null) {
                return null;
            }
            view = staticTable(table) != null ? new CursorStaticSymbolTable() : new CursorSymbolTable();
            view.table = table;
            symbolTables.extendAndSet(columnIndex, view);
        }
        return view;
    }

    @Override
    Record newFacade(BatchRecord record) {
        return hasDirectColumns ? record : new DelegatingRecord();
    }

    @Override
    SymbolTable newSymbolTable(int columnIndex) {
        return pipeline.newSymbolTable(columnIndex);
    }

    @Override
    void open(SqlExecutionContext executionContext) {
        for (int i = 0, n = symbolTables.size(); i < n; i++) {
            final CursorSymbolTable view = symbolTables.getQuick(i);
            if (view != null) {
                view.table = pipeline.getSymbolTable(i);
            }
        }
    }

    // Group aggregates and projections can expose their input dictionary through a symbol function.
    private static @Nullable StaticSymbolTable staticTable(SymbolTable table) {
        if (table instanceof StaticSymbolTable symbols) {
            return symbols;
        }
        return table instanceof SymbolFunction symbol && symbol.isSymbolTableStatic() ? symbol.getStaticSymbolTable() : null;
    }

    private static class CursorSymbolTable implements SymbolTable {
        protected SymbolTable table;

        @Override
        public boolean supportsKeyValueAccess() {
            return table.supportsKeyValueAccess();
        }

        @Override
        public CharSequence valueBOf(int key) {
            return table.valueBOf(key);
        }

        @Override
        public CharSequence valueOf(int key) {
            return table.valueOf(key);
        }
    }

    private static final class CursorStaticSymbolTable extends CursorSymbolTable implements StaticSymbolTable {
        @Override
        public boolean containsNullValue() {
            return staticTable(table).containsNullValue();
        }

        @Override
        public int getSymbolCount() {
            return staticTable(table).getSymbolCount();
        }

        @Override
        public int keyOf(CharSequence value) {
            return staticTable(table).keyOf(value);
        }

        @Override
        public int keyOf(CharSequence value, int cachedKey) {
            return staticTable(table).keyOf(value, cachedKey);
        }
    }
}
