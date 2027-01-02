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

package io.questdb.griffin.batch.scan;

import io.questdb.griffin.batch.BatchView;
import io.questdb.cairo.idx.AbstractPostingIndexReader;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.std.DirectIntList;
import io.questdb.std.LongList;
import org.jetbrains.annotations.Nullable;

/**
 * The claimed rows of keys {@code [keyLo, keyHi)} of an index read, from the published bitmap index snapshot of the
 * partition or through its frozen posting reader, when the morsel opens, or through a reader that needs a single owner, as
 * the claim holds it.
 */
final class IndexKeySelection extends RowSelection {
    private final BitmapSnapshot bitmap;
    private final KeySelections selections;
    private long indexRowLo;
    private int keyHi;
    private int keyLo;
    // null once the claim has read the rows
    private @Nullable DirectIntList keys;
    // the frozen posting reader of the partition, or null for its bitmap index snapshot
    private @Nullable AbstractPostingIndexReader postingReader;

    IndexKeySelection(MorselSource source, KeySelections selections) {
        super(source);
        this.selections = selections;
        bitmap = new BitmapSnapshot(source.configuration);
    }

    @Override
    @Nullable BatchView next() {
        // the open hands the read over
        throw new AssertionError();
    }

    @Override
    void open() {
        final MorselSource source = this.source;
        final boolean isBackward = source.scan.isRowBackward();
        if (keys == null) {
            // the claim began the rows
            source.readKeyRows();
            return;
        }
        if (postingReader != null) {
            selections.keyRows.beginPosting(postingReader, keys, keyLo, keyHi, indexRowLo, source.claimedRowLo, source.claimedRowHi, isBackward);
        } else {
            selections.keyRows.beginBitmap(bitmap, keys, keyLo, keyHi, source.claimedRowLo, source.claimedRowHi, isBackward);
        }
        source.readKeyRows();
    }

    @Override
    @Nullable Throwable release(@Nullable Throwable failure) {
        bitmap.close();
        keys = null;
        postingReader = null;
        return failure;
    }

    /**
     * Reads the claimed rows of keys {@code [keyLo, keyHi)} of {@code keys} from the published bitmap index snapshot
     * at {@code slot} of {@code snapshots} when the morsel opens.
     */
    IndexKeySelection ofBitmap(LongList snapshots, int slot, DirectIntList keys, int keyLo, int keyHi, long indexRowLo) {
        bitmap.of(snapshots, slot, indexRowLo);
        return of(null, keys, keyLo, keyHi, indexRowLo);
    }

    /**
     * Reads the claimed rows of keys {@code [keyLo, keyHi)} of {@code keys} through the frozen posting reader
     * {@code reader} when the morsel opens.
     */
    IndexKeySelection ofPosting(AbstractPostingIndexReader reader, DirectIntList keys, int keyLo, int keyHi, long indexRowLo) {
        return of(reader, keys, keyLo, keyHi, indexRowLo);
    }

    /**
     * Reads the claimed rows of keys {@code [keyLo, keyHi)} of {@code keys} through {@code reader} now.
     */
    IndexKeySelection readNow(IndexReader reader, DirectIntList keys, int keyLo, int keyHi, long indexRowLo) {
        selections.keyRows.beginReader(reader, keys, keyLo, keyHi, indexRowLo, source.claimedRowLo, source.claimedRowHi, source.scan.isRowBackward());
        return of(null, null, keyLo, keyHi, indexRowLo);
    }

    private IndexKeySelection of(@Nullable AbstractPostingIndexReader reader, @Nullable DirectIntList keys, int keyLo, int keyHi, long indexRowLo) {
        postingReader = reader;
        this.keys = keys;
        this.keyLo = keyLo;
        this.keyHi = keyHi;
        this.indexRowLo = indexRowLo;
        return this;
    }
}
