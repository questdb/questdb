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

import io.questdb.std.IntList;
import org.jetbrains.annotations.Nullable;

/**
 * The claimed rows of keys {@code [keyLo, keyHi)} of an index read over a partition without an index, whose rows all
 * have the NULL key: every claimed row when the keys include the NULL key, none otherwise, in the direction of the
 * index. The batches of a native frame read its pages; the rows of a decoded frame read through a
 * {@link MergedRowsSelection}, which decodes them packed in windows.
 */
final class ImplicitNullSelection extends RowSelection {
    private int keyHi;
    private int keyLo;
    private IntList keys;
    // the claimed rows of a native frame the source has not published yet
    private int row;
    private int rowHi;

    ImplicitNullSelection(MorselSource source) {
        super(source);
    }

    @Override
    @Nullable BatchView next() {
        if (row == rowHi) {
            return null;
        }
        final MorselSource source = this.source;
        final boolean isBackward = source.scan.isRowBackward();
        final int rowCount = Math.min(source.batchRows, rowHi - row);
        source.servedRows += rowCount;
        source.publishRange(isBackward ? rowHi - 1 : row, isBackward ? -1 : 1, rowCount, source.claimedRowHi, false);
        if (isBackward) {
            rowHi -= rowCount;
        } else {
            row += rowCount;
        }
        return source.batch;
    }

    ImplicitNullSelection of(IntList keys, int keyLo, int keyHi) {
        this.keys = keys;
        this.keyLo = keyLo;
        this.keyHi = keyHi;
        return this;
    }

    @Override
    void open() {
        final MorselSource source = this.source;
        final boolean hasNullKey = hasNullKey();
        if (!source.isDecoded) {
            row = rowHi = source.claimedRowLo;
            if (hasNullKey) {
                source.frameMemory = source.morselFrame;
                rowHi = source.claimedRowHi;
            }
            return;
        }
        final MergedRowsSelection merged = source.merged;
        merged.beginRows(keyHi - keyLo);
        if (hasNullKey) {
            for (int r = source.claimedRowLo, n = source.claimedRowHi; r < n; r++) {
                merged.addRow(r);
            }
        }
        merged.endRows(true);
        merged.deliver();
    }

    @Override
    @Nullable Throwable release(@Nullable Throwable failure) {
        keys = null;
        row = rowHi = 0;
        return failure;
    }

    private boolean hasNullKey() {
        for (int i = keyLo; i < keyHi; i++) {
            if (keys.getQuick(i) == 0) {
                return true;
            }
        }
        return false;
    }
}
