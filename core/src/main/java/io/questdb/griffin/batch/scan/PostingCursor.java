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

import io.questdb.cairo.idx.AbstractPostingIndexReader;
import io.questdb.cairo.idx.CoveringRowCursor;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The cursor through which a driver reads the keys of the frozen posting index readers of a scan or join, one key at a
 * time. One detached cursor is rebound across partitions and readers of the same direction, avoiding per-partition cursor
 * allocation.
 */
public final class PostingCursor implements QuietCloseable {
    private @Nullable CoveringRowCursor cursor;
    private boolean isLastMode;
    private @Nullable int[] lastIncludes;
    private @Nullable AbstractPostingIndexReader reader;

    @Override
    public void close() {
        cursor = Misc.free(cursor);
        reader = null;
        isLastMode = false;
        lastIncludes = null;
    }

    public CoveringRowCursor current() {
        return cursor;
    }

    /**
     * The rows of {@code key} in index rows {@code [lo, hi]} of {@code reader}, and their values of {@code requiredIncludes}
     * unless null, until the next call.
     */
    public CoveringRowCursor of(AbstractPostingIndexReader reader, int key, long lo, long hi, @Nullable int[] requiredIncludes) {
        this.reader = reader;
        isLastMode = false;
        lastIncludes = null;
        final CoveringRowCursor next = reader.getDetachedCursor(key, lo, hi, requiredIncludes, cursor);
        if (next != cursor) {
            Misc.free(cursor);
            cursor = next;
        }
        return next;
    }

    /**
     * Single-row specialization of {@link #of} for callers that read only the first matching row of {@code key}.
     */
    public CoveringRowCursor ofLast(AbstractPostingIndexReader reader, int key, long lo, long hi, @Nullable int[] requiredIncludes) {
        this.reader = reader;
        final CoveringRowCursor next = reader.getDetachedLastCursor(key, lo, hi, requiredIncludes, cursor);
        if (next != cursor) {
            Misc.free(cursor);
            cursor = next;
        }
        isLastMode = true;
        lastIncludes = requiredIncludes;
        return next;
    }

    /**
     * Reads the single newest row of {@code key} in {@code [lo, hi]} of {@code reader}, reusing the configured
     * detached single-row cursor directly without resetting per-key state.
     */
    public int readLast(AbstractPostingIndexReader reader, int key, long lo, long hi, @Nullable int[] requiredIncludes) {
        if (this.reader == reader && isLastMode && lastIncludes == requiredIncludes && cursor != null
                && !(key == 0 && reader.getColumnTop() > lo)) {
            return cursor.readSingleForKey(key, lo, hi);
        }
        return ofLast(reader, key, lo, hi, requiredIncludes).readSingle();
    }
}
