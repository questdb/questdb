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

import io.questdb.cairo.TableUtils;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.cairo.sql.RowCursorFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

/**
 * Returns rows from current page frame in order of cursors list:
 * - first fetches and returns all records from first cursor
 * - then from second cursor, third, ...
 * until all cursors are exhausted.
 * <p>
 * That order holds within one page frame only. To walk each key across all page frames of the
 * scan, drive the per-key cursors through {@link KeyedRowCursorFactory} with a
 * {@link KeyMajorPageFrameRecordCursor}.
 */
public class SequentialRowCursorFactory implements KeyedRowCursorFactory {
    private final SequentialRowCursor cursor;
    private final ObjList<? extends RowCursorFactory> cursorFactories;
    private final int[] cursorFactoriesIdx;
    private final ObjList<RowCursor> cursors;
    private final int indexColumnIndex;
    private final int indexDirection;

    public SequentialRowCursorFactory(ObjList<? extends RowCursorFactory> cursorFactories, int[] cursorFactoriesIdx) {
        this(cursorFactories, cursorFactoriesIdx, -1, IndexReader.DIR_FORWARD);
    }

    /**
     * @param indexColumnIndex column the per-key cursors scan the index of, or -1 when the
     *                         factory is never driven key by key
     * @param indexDirection   index direction of every per-key cursor
     */
    public SequentialRowCursorFactory(
            ObjList<? extends RowCursorFactory> cursorFactories,
            int[] cursorFactoriesIdx,
            int indexColumnIndex,
            int indexDirection
    ) {
        this.cursorFactories = cursorFactories;
        cursors = new ObjList<>();
        cursor = new SequentialRowCursor();
        this.cursorFactoriesIdx = cursorFactoriesIdx;
        this.indexColumnIndex = indexColumnIndex;
        this.indexDirection = indexDirection;
    }

    @Override
    public void close() {
        Misc.free(cursor);
    }

    @Override
    public RowCursor getCursor(PageFrame pageFrame, PageFrameMemory pageFrameMemory) {
        try {
            Misc.freeObjListAndClear(cursors);
            final int activeCursors = cursorFactoriesIdx[0];
            cursors.setPos(activeCursors);
            for (int i = 0; i < activeCursors; i++) {
                cursors.setQuick(i, cursorFactories.getQuick(i).getCursor(pageFrame, pageFrameMemory));
            }
            cursor.init();
            return cursor;
        } catch (Throwable th) {
            // The factory owns each child before the aggregate cursor reaches its caller.
            Misc.freeObjList(cursors, th);
            cursors.clear();
            throw th;
        }
    }

    @Override
    public RowCursor getCursor(int keyIndex, PageFrame pageFrame, PageFrameMemory pageFrameMemory) {
        return cursorFactories.getQuick(keyIndex).getCursor(pageFrame, pageFrameMemory);
    }

    @Override
    public int getIndexColumnIndex() {
        return indexColumnIndex;
    }

    @Override
    public int getIndexDirection() {
        return indexDirection;
    }

    @Override
    public int getIndexKey(int keyIndex) {
        final RowCursorFactory factory = cursorFactories.getQuick(keyIndex);
        if (factory instanceof SymbolFunctionRowCursorFactory symbolFactory) {
            return TableUtils.toIndexKey(symbolFactory.getSymbolKey());
        }
        if (factory instanceof DeferredSymbolIndexRowCursorFactory deferredFactory) {
            return deferredFactory.getIndexKey();
        }
        return -1;
    }

    @Override
    public int getKeyCount() {
        return cursorFactoriesIdx[0];
    }

    @Override
    public void init(PageFrameCursor pageFrameCursor, SqlExecutionContext sqlExecutionContext) throws SqlException {
        RowCursorFactory.init(cursorFactories, pageFrameCursor, sqlExecutionContext);
    }

    @Override
    public boolean isPlainKeyScan(int keyIndex) {
        // the unfiltered per-symbol index scans, nothing derived from them
        final Class<?> factoryClass = cursorFactories.getQuick(keyIndex).getClass();
        return factoryClass == SymbolIndexRowCursorFactory.class || factoryClass == DeferredSymbolIndexRowCursorFactory.class;
    }

    @Override
    public boolean isEntity() {
        return false;
    }

    public boolean isUsingIndex() {
        return true;
    }

    @Override
    public void prepareCursor(PageFrameCursor pageFrameCursor) {
        RowCursorFactory.prepareCursor(cursorFactories, pageFrameCursor);
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Cursor-order scan"); // postgres uses 'Append' node
        for (int i = 0, n = cursorFactories.size(); i < n; i++) {
            sink.child(cursorFactories.getQuick(i));
        }
    }

    private class SequentialRowCursor implements RowCursor {
        private RowCursor currentCursor;
        private int cursorIndex = 0;

        @Override
        public void close() {
            Misc.freeObjListAndClear(cursors);
            currentCursor = null;
        }

        @Override
        public boolean hasNext() {
            // Guard against an empty key set (cursorFactoriesIdx[0] == 0): currentCursor is null.
            if (currentCursor == null) {
                return false;
            }
            boolean hasNext = currentCursor.hasNext();
            if (hasNext) {
                return true;
            }

            while (cursorIndex < cursorFactoriesIdx[0] - 1) {
                currentCursor = cursors.getQuick(++cursorIndex);
                if (currentCursor.hasNext()) {
                    return true;
                }
            }

            return false;
        }

        @Override
        public long next() {
            return currentCursor.next();
        }

        private void init() {
            cursorIndex = 0;
            if (cursorIndex < cursorFactoriesIdx[0]) {
                currentCursor = cursors.getQuick(cursorIndex);
            }
        }
    }
}
