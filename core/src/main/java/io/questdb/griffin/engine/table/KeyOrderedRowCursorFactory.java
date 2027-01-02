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

import io.questdb.cairo.idx.BitmapIndexFwdReader;
import io.questdb.cairo.idx.IndexFwdNullReader;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.cairo.sql.RowCursorFactory;
import org.jetbrains.annotations.Nullable;

/**
 * A row cursor factory whose cursors emit the rows of a page frame key by key, in the key order a query requires, and
 * the rows of each key in its index direction. The record cursor reads such a factory key by key over all page frames,
 * so the keys stay ordered when the scan reads more than one page frame. When the Parquet page frames of the scan do
 * not stay decoded across the passes of the keys, the record cursor instead gathers the rows of the keys window by
 * window, each in one pass over the page frames, and returns them key by key, and a filtered read collects the rows of
 * its keys in one pass over the page frames.
 */
interface KeyOrderedRowCursorFactory extends RowCursorFactory {

    /**
     * The index of the symbol column whose keys the factory reads.
     */
    int getColumnIndex();

    /**
     * The cursor over the rows in the page frame of the keys at {@code keyLo}, inclusive, to {@code keyHi}, exclusive,
     * in key order. An unfiltered cursor accepts null memory so the caller can check the index before decoding.
     */
    RowCursor getCursor(PageFrame pageFrame, @Nullable PageFrameMemory pageFrameMemory, int keyLo, int keyHi);

    /**
     * The cursor over the rows in the page frame of the keys at {@code keyLo}, inclusive, to {@code keyHi}, exclusive,
     * in key order, where the rows of the key at {@code keyLo} start at the row {@code firstRow} of the partition in the
     * index direction. Rows keep their numbering from the start of the page frame.
     */
    RowCursor getCursor(PageFrame pageFrame, PageFrameMemory pageFrameMemory, int keyLo, int keyHi, long firstRow);

    /**
     * The key whose rows the cursor of the last {@code getCursor} call returns, which is the key of the row it returned
     * last.
     */
    int getCursorKey();

    /**
     * The direction the cursors read the rows of each key in, {@link io.questdb.cairo.idx.IndexReader#DIR_FORWARD} or
     * {@link io.questdb.cairo.idx.IndexReader#DIR_BACKWARD}.
     */
    int getIndexDirection();

    /**
     * The key of the index that records of the key at {@code keyIndex} hold in the column, the keys counted in key
     * order: 0 for NULL, or -1 when the symbol table lacks the value, so that no record holds the key.
     */
    int getIndexKey(int keyIndex);

    /**
     * The number of keys, known once the cursors are prepared.
     */
    int getKeyCount();

    /**
     * The number of rows the index holds for the keys at {@code keyLo}, inclusive, to {@code keyHi}, exclusive, among
     * the rows {@code rowLo} to {@code rowHi}, inclusive, of the partition of the page frame, which bounds the rows the
     * cursors of the keys return there, or any number above {@code maxCount} once the count passes it, or -1 when the
     * index cannot count them.
     */
    default long getIndexRowCount(PageFrame pageFrame, int keyLo, int keyHi, long rowLo, long rowHi, long maxCount) {
        if (!pageFrame.isExactRowCount() || pageFrame.getPartitionFrameState() != 0) {
            return -1;
        }
        final IndexReader rawReader = pageFrame.getIndexReader(getColumnIndex(), IndexReader.DIR_FORWARD);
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
            final int indexKey = getIndexKey(i);
            if (indexKey >= 0) {
                count += reader.countRows(indexKey, rowLo + indexShift, rowHi + indexShift, maxCount - count);
            }
        }
        return count;
    }

    /**
     * The row the cursor of the key at {@code keyIndex} returns after it skips {@code rowIndex} of the rows
     * {@code rowLo} to {@code rowHi}, inclusive, of the partition of the page frame. A count of those rows from
     * {@link #getRowCount} must have shown that the key has more than {@code rowIndex} of them.
     */
    long getRow(PageFrame pageFrame, int keyIndex, long rowLo, long rowHi, long rowIndex);

    /**
     * The number of rows of the keys at {@code keyLo}, inclusive, to {@code keyHi}, exclusive, among the rows
     * {@code rowLo} to {@code rowHi}, inclusive, of the partition of the page frame, or any number above
     * {@code maxCount} once the count passes it, or -1 when the factory cannot tell without reading the rows. The
     * count reads the index outside those rows only on the shorter way to them from an end of each posting list, and
     * stops after {@code maxCount} rows.
     */
    long getRowCount(PageFrame pageFrame, int keyLo, int keyHi, long rowLo, long rowHi, long maxCount);

    /**
     * True when the keys are every key of the column, NULL included, so that the cursors of all keys return every row
     * of a page frame.
     */
    boolean isReadingEveryKey();
}
