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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.std.IntLongSortedList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

final class MergedIndexRows implements RowCursor {
    private final ObjList<RowCursor> cursors = new ObjList<>();
    private final IntLongSortedList rows = new IntLongSortedList();
    private long directionMask;

    @Override
    public void close() {
        final Throwable failure = Misc.freeObjListBestEffort(null, cursors);
        cursors.clear();
        rows.clear();
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public boolean hasNext() {
        return rows.hasNext();
    }

    @Override
    public long next() {
        final int index = rows.peekIndex();
        final RowCursor cursor = cursors.getQuick(index);
        if (cursor.hasNext()) {
            return rows.pollAndReplace(index, cursor.next() ^ directionMask) ^ directionMask;
        }
        cursors.setQuick(index, null);
        cursor.close();
        return rows.pollValue() ^ directionMask;
    }

    void add(RowCursor cursor) {
        final int index = cursors.size();
        cursors.add(cursor);
        if (cursor.hasNext()) {
            rows.add(index, cursor.next() ^ directionMask);
        }
    }

    void of(int keyCount, boolean backward) {
        assert cursors.size() == 0;
        directionMask = backward ? -1L : 0;
        cursors.checkCapacity(keyCount);
    }
}
