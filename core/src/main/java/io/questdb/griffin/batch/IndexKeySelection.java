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

import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The claimed rows of keys {@code [keyLo, keyHi)} of an index read, from the published bitmap index snapshot of the
 * partition or through its frozen posting reader. The cursors of the keys of a native frame, or of a deferred read,
 * merge into one key cursor, whose batches each take their rows into storage of their own; the rows of a decoded frame
 * merge into a {@link MergedRowsSelection}.
 */
final class IndexKeySelection extends RowSelection {
    private final BitmapSnapshot bitmap;
    private long indexRowLo;
    private int keyHi;
    private int keyLo;
    private IntList keys;
    private @Nullable MergedIndexRows mergedCursors;
    // the frozen posting reader of the partition, or null for its bitmap index snapshot
    private @Nullable IndexReader postingReader;

    IndexKeySelection(MorselSource source) {
        super(source);
        bitmap = new BitmapSnapshot(source);
    }

    @Override
    @Nullable BatchView next() {
        // the open hands the read over
        throw new AssertionError();
    }

    /**
     * Reads the claimed rows of keys {@code [keyLo, keyHi)} of {@code keys} from the published bitmap index snapshot
     * at {@code slot} of {@code snapshots} when the morsel opens.
     */
    IndexKeySelection ofBitmap(LongList snapshots, int slot, IntList keys, int keyLo, int keyHi, long indexRowLo) {
        bitmap.of(snapshots, slot, indexRowLo);
        postingReader = null;
        return of(keys, keyLo, keyHi, indexRowLo);
    }

    /**
     * Reads the claimed rows of keys {@code [keyLo, keyHi)} of {@code keys} through the frozen posting reader
     * {@code reader} when the morsel opens.
     */
    IndexKeySelection ofPosting(IndexReader reader, IntList keys, int keyLo, int keyHi, long indexRowLo) {
        postingReader = reader;
        return of(keys, keyLo, keyHi, indexRowLo);
    }

    @Override
    void open() {
        final MorselSource source = this.source;
        // the batches of a native frame, or the row ids of a deferred read, take the rows the index cursors stream
        if ((!source.isDecoded || source.isDeferredRows()) && !source.isWholeFrameRequired()) {
            source.streamRows(openCursors());
            return;
        }
        final MergedRowsSelection merged = source.merged;
        if (postingReader != null) {
            merged.readRows(postingReader, keys, keyLo, keyHi, indexRowLo);
        } else {
            merged.beginRows(keyHi - keyLo);
            final int rowLo = source.claimedRowLo;
            for (int i = keyLo; i < keyHi; i++) {
                final RowCursor rows = bitmap.cursor(0, keys.getQuick(i), false);
                while (rows.hasNext()) {
                    merged.addRow(rowLo + (int) rows.next());
                }
            }
            merged.endRows(true);
        }
        merged.deliver();
    }

    @Override
    @Nullable Throwable release(@Nullable Throwable failure) {
        keys = null;
        postingReader = null;
        return failure;
    }

    private RowCursor cursor(int keyIndex) {
        final int key = keys.getQuick(keyIndex);
        if (postingReader == null) {
            return bitmap.cursor(keyIndex - keyLo, key, source.scan.isRowBackward());
        }
        final MorselSource source = this.source;
        return postingReader.getDetachedCursor(key, indexRowLo + source.claimedRowLo, indexRowLo + source.claimedRowHi - 1, null);
    }

    private IndexKeySelection of(IntList keys, int keyLo, int keyHi, long indexRowLo) {
        this.keys = keys;
        this.keyLo = keyLo;
        this.keyHi = keyHi;
        this.indexRowLo = indexRowLo;
        return this;
    }

    /**
     * The cursor of the rows of the keys, in delivery order: the cursors of several keys merge into row order.
     */
    private RowCursor openCursors() {
        final int keyCount = keyHi - keyLo;
        if (keyCount == 1) {
            return cursor(keyLo);
        }
        if (mergedCursors == null) {
            mergedCursors = new MergedIndexRows();
        }
        mergedCursors.of(keyCount, source.scan.isRowBackward());
        try {
            for (int i = keyLo; i < keyHi; i++) {
                mergedCursors.add(cursor(i));
            }
        } catch (Throwable th) {
            Misc.free(mergedCursors, th);
            throw th;
        }
        return mergedCursors;
    }
}
