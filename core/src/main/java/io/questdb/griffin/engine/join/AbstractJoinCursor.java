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

package io.questdb.griffin.engine.join;

import io.questdb.cairo.sql.NoRandomAccessRecordCursor;
import io.questdb.cairo.sql.NullIncludingSymbolTable;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

public abstract class AbstractJoinCursor implements NoRandomAccessRecordCursor {
    protected final int columnSplit;
    protected RecordCursor masterCursor;
    protected RecordCursor slaveCursor;
    // Cached NullIncludingSymbolTable wrappers for columns on a null-extended join side.
    private ObjList<NullIncludingSymbolTable> nullSymbolTables;

    public AbstractJoinCursor(int columnSplit) {
        this.columnSplit = columnSplit;
    }

    static SymbolTable wrapNullExtendedNewSymbolTable(SymbolTable st) {
        if (st instanceof StaticSymbolTable staticTable) {
            return staticTable.containsNullValue() ? st : new NullIncludingSymbolTable(staticTable, true);
        }
        if (st instanceof SymbolFunction sf) {
            final StaticSymbolTable staticTable = sf.getStaticSymbolTable();
            if (staticTable != null && !staticTable.containsNullValue()) {
                return new NullIncludingSymbolTable(staticTable, false);
            }
        }
        return st;
    }

    static SymbolTable wrapNullExtendedSymbolTable(
            ObjList<NullIncludingSymbolTable> cache,
            int cacheIndex,
            SymbolTable st
    ) {
        final StaticSymbolTable staticTable = st instanceof StaticSymbolTable s ? s
                : st instanceof SymbolFunction sf ? sf.getStaticSymbolTable() : null;
        if (staticTable != null && !staticTable.containsNullValue()) {
            NullIncludingSymbolTable wrapped = cache.getQuiet(cacheIndex);
            if (wrapped == null || wrapped.getDelegate() != staticTable) {
                wrapped = new NullIncludingSymbolTable(staticTable, false);
                cache.extendAndSet(cacheIndex, wrapped);
            }
            return wrapped;
        }
        return st;
    }

    @Override
    public void close() {
        masterCursor = Misc.free(masterCursor);
        slaveCursor = Misc.free(slaveCursor);
        Misc.clear(nullSymbolTables);
    }

    @Override
    public void expectLimitedIteration() {
        masterCursor.expectLimitedIteration();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        if (columnIndex < columnSplit) {
            final SymbolTable st = masterCursor.getSymbolTable(columnIndex);
            return isMasterNullExtended() ? wrapNullExtendedSymbolTable(columnIndex, st) : st;
        }
        final SymbolTable st = slaveCursor.getSymbolTable(columnIndex - columnSplit);
        return isSlaveNullExtended() ? wrapNullExtendedSymbolTable(columnIndex, st) : st;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        if (columnIndex < columnSplit) {
            final SymbolTable st = masterCursor.newSymbolTable(columnIndex);
            return isMasterNullExtended() ? wrapNullExtendedNewSymbolTable(st) : st;
        }
        final SymbolTable st = slaveCursor.newSymbolTable(columnIndex - columnSplit);
        return isSlaveNullExtended() ? wrapNullExtendedNewSymbolTable(st) : st;
    }

    protected boolean isMasterNullExtended() {
        return false;
    }

    protected boolean isSlaveNullExtended() {
        return false;
    }

    protected final SymbolTable wrapNullExtendedSymbolTable(int columnIndex, SymbolTable st) {
        if (nullSymbolTables == null) {
            nullSymbolTables = new ObjList<>();
        }
        return wrapNullExtendedSymbolTable(nullSymbolTables, columnIndex, st);
    }
}
