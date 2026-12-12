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

import io.questdb.cairo.EmptyRowCursor;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.cairo.sql.RowCursorFactory;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

public class LatestByValueDeferredIndexedRowCursorFactory implements RowCursorFactory {
    private final int columnIndex;
    private final LatestByValueIndexedRowCursor cursor = new LatestByValueIndexedRowCursor();
    private final Function symbolFunc;
    private int symbolKey;

    public LatestByValueDeferredIndexedRowCursorFactory(int columnIndex, Function symbolFunc) {
        this.columnIndex = columnIndex;
        this.symbolFunc = symbolFunc;
        symbolKey = SymbolTable.VALUE_NOT_FOUND;
    }

    @Override
    public void close() {
        Misc.free(symbolFunc);
    }

    @Override
    public @Nullable Throwable cursorClosed(@Nullable Throwable failure) {
        return Function.cursorClosedBestEffort(failure, symbolFunc);
    }

    @Override
    public RowCursor getCursor(PageFrame pageFrame, PageFrameMemory pageFrameMemory) {
        if (symbolKey != SymbolTable.VALUE_NOT_FOUND) {
            try (RowCursor indexReaderCursor = pageFrame
                    .getIndexReader(columnIndex, IndexReader.DIR_BACKWARD)
                    .getCursor(
                            TableUtils.toIndexKey(symbolKey),
                            pageFrame.getIndexRowLo(),
                            pageFrame.getIndexRowHi() - 1,
                            null,
                            pageFrameMemory.getSourceRowResolver()
                    )) {
                if (indexReaderCursor.hasNext()) {
                    cursor.of(indexReaderCursor.next());
                    return cursor;
                }
            }
        }
        return EmptyRowCursor.INSTANCE;
    }

    @Override
    public void init(PageFrameCursor pageFrameCursor, SqlExecutionContext sqlExecutionContext) throws SqlException {
        // Rebind symbolFunc to the executing statement's bind variable service. Without this
        // a cached factory keeps the bind variable function of whichever execution compiled
        // it, so prepareCursor() below resolves a stale value into symbolKey and the query
        // returns the latest row of some previously queried key.
        symbolFunc.init(pageFrameCursor, sqlExecutionContext);
    }

    @Override
    public boolean isEntity() {
        return false;
    }

    @Override
    public boolean isUsingIndex() {
        return true;
    }

    @Override
    public void prepareCursor(PageFrameCursor pageFrameCursor) {
        symbolKey = pageFrameCursor.getSymbolTable(columnIndex).keyOf(symbolFunc.getStrA(null), symbolKey);
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Index ").type(IndexReader.NAME_BACKWARD).type(" scan").meta("on").putBaseColumnName(columnIndex).meta("deferred").val(true);
        sink.attr("filter").putBaseColumnName(columnIndex).val('=').val(symbolFunc);
    }
}
