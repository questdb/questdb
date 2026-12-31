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

import io.questdb.std.DirectLongList;

/**
 * The master rows of a join that a negative LIMIT over the join reads through the cursor over the last rows of the
 * master scan. The LIMIT has that cursor return older master rows under the open join until the join emits as many rows
 * as it selects, then return only the master rows those rows join.
 */
public final class MasterSuffixRows {
    private final long maxRowCount;
    private LastRowsCursor lastRows;

    public MasterSuffixRows(long maxRowCount) {
        this.maxRowCount = maxRowCount;
    }

    /**
     * The master row the cursor returned last.
     */
    public long getRowId() {
        return lastRows.getRowId();
    }

    /**
     * True when the master cursor returns the last master rows in this execution, the join read them, and the master
     * may hold older ones, so the LIMIT can read those and keep up to {@code lastRowCount} of them. A join that read no
     * master row, over an empty slave, emits no rows whichever rows its master holds.
     */
    public boolean hasOlderRows(long lastRowCount) {
        return isWithinCapacity(lastRowCount) && lastRows != null && lastRows.isOpen() && lastRows.isRead() && lastRows.hasOlderRows();
    }

    /**
     * False when the master cursor holds no row in this execution, so the join, each of whose rows belongs to a master
     * row, emits none. Reads the last master rows as the join's first read would, without counting as the join's
     * read, see {@link #hasOlderRows}.
     */
    public boolean hasRows() {
        return lastRows == null || !lastRows.isOpen() || lastRows.hasRows();
    }

    /**
     * True when the master cursor counted the rows UNNEST returns for its master rows and stopped once they reached the
     * rows the LIMIT keeps, so that it reads no older master rows; see
     * {@link AsyncFilteredNegativeLimitRecordCursor#isFanOutCountReached()}.
     */
    public boolean isFanOutCountReached() {
        return lastRows != null && lastRows.isOpen() && lastRows.isRead() && lastRows.isFanOutCountReached();
    }

    /**
     * Has the master cursor return, from its next toTop(), master rows before the ones it returned. Returns false,
     * changing nothing, when there are none.
     */
    public boolean readOlderRows() {
        return lastRows.readOlderRows();
    }

    /**
     * Has the master cursor return, from its next toTop(), the listed master rows, which the list holds newest first.
     */
    public void readRows(DirectLongList rowIds) {
        lastRows.readRows(rowIds);
    }

    /**
     * True when the LIMIT keeps the last {@code lastRowCount} rows, which is negative when it keeps none, and can hold
     * as many master rows.
     */
    boolean isWithinCapacity(long lastRowCount) {
        return lastRowCount > -1 && lastRowCount <= maxRowCount;
    }

    void of(LastRowsCursor lastRows) {
        this.lastRows = lastRows;
    }
}
