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
import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.idx.BitmapIndexFwdReader;
import io.questdb.cairo.idx.IndexFwdNullReader;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.griffin.PlanSink;
import io.questdb.std.IntList;
import io.questdb.std.Misc;

public class SortedSymbolIndexRowCursorFactory implements KeyOrderedRowCursorFactory {
    private final int columnIndex;
    private final boolean columnOrderDirectionAsc;
    private final ListBasedSymbolIndexRowCursor cursor = new ListBasedSymbolIndexRowCursor();
    private final int indexDirection;
    // The symbol keys of the NULL key, which the list holds as -1, and of the symbols in the order of their values, so
    // that the index key of each is its symbol key plus one. A descending order reads the list from its end.
    private final IntList symbolKeys = new IntList();
    private int symbolKeyLimit;

    public SortedSymbolIndexRowCursorFactory(
            int columnIndex,
            boolean columnOrderDirectionAsc,
            int indexDirection
    ) {
        this.columnIndex = columnIndex;
        this.indexDirection = indexDirection;
        this.columnOrderDirectionAsc = columnOrderDirectionAsc;
    }

    @Override
    public int getColumnIndex() {
        return columnIndex;
    }

    @Override
    public RowCursor getCursor(PageFrame pageFrame, PageFrameMemory pageFrameMemory) {
        return getCursor(pageFrame, pageFrameMemory, 0, symbolKeyLimit);
    }

    @Override
    public RowCursor getCursor(PageFrame pageFrame, PageFrameMemory pageFrameMemory, int keyLo, int keyHi) {
        return getCursor(pageFrame, pageFrameMemory, keyLo, keyHi, indexDirection == IndexReader.DIR_BACKWARD ? pageFrame.getPartitionHi() - 1 : pageFrame.getPartitionLo());
    }

    @Override
    public RowCursor getCursor(PageFrame pageFrame, PageFrameMemory pageFrameMemory, int keyLo, int keyHi, long firstRow) {
        final IndexReader.SourceRowResolver sourceRows = pageFrameMemory == null
                ? IndexReader.SourceRowResolver.NONE : pageFrameMemory.getSourceRowResolver();
        cursor.of(pageFrame, keyLo, keyHi, firstRow, sourceRows);
        return cursor;
    }

    @Override
    public int getCursorKey() {
        return cursor.index - 1;
    }

    @Override
    public int getIndexDirection() {
        return indexDirection;
    }

    @Override
    public int getIndexKey(int keyIndex) {
        return symbolKeys.getQuick(columnOrderDirectionAsc ? keyIndex : symbolKeyLimit - 1 - keyIndex) + 1;
    }

    @Override
    public int getKeyCount() {
        return symbolKeyLimit;
    }

    @Override
    public long getRow(PageFrame pageFrame, int keyIndex, long rowLo, long rowHi, long rowIndex) {
        final IndexReader rawReader = pageFrame.getIndexReader(columnIndex, IndexReader.DIR_FORWARD);
        if (rawReader instanceof IndexFwdNullReader) {
            assert getIndexKey(keyIndex) == 0;
            return indexDirection == IndexReader.DIR_BACKWARD ? rowHi - rowIndex : rowLo + rowIndex;
        }
        final BitmapIndexFwdReader reader = (BitmapIndexFwdReader) rawReader;
        final long indexShift = pageFrame.getIndexRowLo() - pageFrame.getPartitionLo();
        return reader.getRow(getIndexKey(keyIndex), rowLo + indexShift, rowHi + indexShift, indexDirection, rowIndex) - indexShift;
    }

    @Override
    public long getRowCount(PageFrame pageFrame, int keyLo, int keyHi, long rowLo, long rowHi, long maxCount) {
        if (!pageFrame.isExactRowCount() || pageFrame.getPartitionFrameState() != 0) {
            return -1;
        }
        final IndexReader rawReader = pageFrame.getIndexReader(columnIndex, IndexReader.DIR_FORWARD);
        if (rawReader instanceof IndexFwdNullReader) {
            if (rowHi < rowLo) {
                return 0;
            }
            for (int i = keyLo; i < keyHi; i++) {
                if (getIndexKey(i) == 0) {
                    return rowHi - rowLo + 1;
                }
            }
            return 0;
        }
        if (!(rawReader instanceof BitmapIndexFwdReader reader)) {
            return -1;
        }
        final long indexShift = pageFrame.getIndexRowLo() - pageFrame.getPartitionLo();
        long count = 0;
        for (int i = keyLo; i < keyHi && count <= maxCount; i++) {
            count += reader.countRows(getIndexKey(i), rowLo + indexShift, rowHi + indexShift, maxCount - count);
        }
        return count;
    }

    @Override
    public boolean isEntity() {
        return false;
    }

    @Override
    public boolean isReadingEveryKey() {
        return true;
    }

    /**
     * Takes the order of the symbols of the column from the symbol map reader of the table, which sorts them by their
     * values once for every query that reads the table through it, see
     * {@link SymbolMapReader#copySortedKeysTo(IntList)}. The page frames of the access path come from
     * the partitions of a table reader, whose symbol tables are its symbol map readers.
     */
    @Override
    public void prepareCursor(PageFrameCursor pageFrameCursor) {
        final SymbolMapReader symbolMapReader = (SymbolMapReader) pageFrameCursor.getSymbolTable(columnIndex);
        symbolKeyLimit = symbolMapReader.getSymbolCount() + 1;
        symbolKeys.clear();
        symbolKeys.add(-1);
        symbolMapReader.copySortedKeysTo(symbolKeys);
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Index ").type(IndexReader.nameOf(indexDirection)).type(" scan").meta("on").putColumnName(columnIndex);
        sink.attr("symbolOrder").val(columnOrderDirectionAsc ? "asc" : "desc");
    }

    private class ListBasedSymbolIndexRowCursor implements RowCursor {
        private RowCursor current;
        private long firstRow;
        private int index;
        private int indexHi;
        private int indexLo;
        private PageFrame pageFrame;
        private long shift;
        private IndexReader.SourceRowResolver sourceRows;

        @Override
        public void close() {
            current = Misc.free(current);
            sourceRows = IndexReader.SourceRowResolver.NONE;
        }

        @Override
        public boolean hasNext() {
            return current.hasNext() || fetchNext();
        }

        @Override
        public long next() {
            return current.next() + shift;
        }

        private boolean fetchNext() {
            while (index < indexHi) {
                Misc.free(current);
                final long partitionLo = pageFrame.getPartitionLo();
                long rowLo = partitionLo;
                long rowHi = pageFrame.getPartitionHi() - 1;
                if (index == indexLo) {
                    if (indexDirection == IndexReader.DIR_BACKWARD) {
                        rowHi = firstRow;
                    } else {
                        rowLo = firstRow;
                    }
                }
                shift = rowLo - partitionLo;
                final long indexShift = pageFrame.getIndexRowLo() - partitionLo;
                current = pageFrame
                        .getIndexReader(columnIndex, indexDirection)
                        .getCursor(getIndexKey(index++), rowLo + indexShift, rowHi + indexShift, null, sourceRows);

                if (current.hasNext()) {
                    return true;
                }
            }
            return false;
        }

        private void of(PageFrame pageFrame, int indexLo, int indexHi, long firstRow, IndexReader.SourceRowResolver sourceRows) {
            this.pageFrame = pageFrame;
            this.index = indexLo;
            this.indexLo = indexLo;
            this.indexHi = indexHi;
            this.firstRow = firstRow;
            this.sourceRows = sourceRows;
            Misc.free(current);
            this.current = EmptyRowCursor.INSTANCE;
        }
    }
}
