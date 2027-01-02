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


package io.questdb.cairo.sql;

import io.questdb.std.IntList;
import io.questdb.std.Mutable;

/**
 * The order in which the storage keeps the rows of a table: lexicographic by its keys, each a column of the table,
 * ascending or descending, as ORDER BY compares the column's values, NULL included. A table whose storage keeps no
 * order has no keys. The order is global when it holds across the rows of the whole table, read in partition order,
 * and partition-local when it holds only among the rows of each partition. A column index is the column's position in
 * the table's metadata.
 * <p>
 * A table with a designated timestamp keeps its rows ascending by the timestamp first, across the table, see
 * {@link #isTimeSeriesOrder}: the time series operators read the direction of a scan as the direction of its
 * timestamp. Its storage may order the rows of one timestamp by further keys.
 */
public final class StorageOrder implements Mutable {
    private static final int DESCENDING = 1;
    // per key, the column index shifted left by one, with the descending flag in the lowest bit
    private final IntList keys = new IntList();
    private boolean isGlobal = true;

    /**
     * Appends a key that orders the rows that all earlier keys tie.
     */
    public void add(int columnIndex, boolean isDescending) {
        assert columnIndex >= 0;
        keys.add(columnIndex << 1 | (isDescending ? DESCENDING : 0));
    }

    /**
     * Makes the order no order: no keys, global.
     */
    @Override
    public void clear() {
        keys.clear();
        isGlobal = true;
    }

    public void copyFrom(StorageOrder other) {
        keys.clear();
        keys.addAll(other.keys);
        isGlobal = other.isGlobal;
    }

    public int getColumnIndex(int key) {
        return keys.getQuick(key) >>> 1;
    }

    public int getKeyCount() {
        return keys.size();
    }

    /**
     * The keys, packed as {@link #add} packs them, for a recorder of plan facts.
     */
    public IntList getPackedKeys() {
        return keys;
    }

    /**
     * The position of the key over the column, -1 when no key orders by it.
     */
    public int indexOf(int columnIndex) {
        for (int i = 0, n = keys.size(); i < n; i++) {
            if (getColumnIndex(i) == columnIndex) {
                return i;
            }
        }
        return -1;
    }

    public boolean isDescending(int key) {
        return (keys.getQuick(key) & DESCENDING) != 0;
    }

    /**
     * Whether the order holds across the rows of the whole table, read in partition order, rather than only among the
     * rows of each partition.
     */
    public boolean isGlobal() {
        return isGlobal;
    }

    /**
     * Whether the order is one a table with the designated timestamp at {@code timestampIndex} may keep: ascending by
     * the timestamp first, across the table, see {@link StorageOrder}; any order for a table without one, -1.
     */
    public boolean isTimeSeriesOrder(int timestampIndex) {
        return timestampIndex < 0 || isGlobal && keys.size() > 0 && getColumnIndex(0) == timestampIndex && !isDescending(0);
    }

    /**
     * Makes the order the one of a table with the designated timestamp at {@code timestampIndex}, ascending across the
     * table, or no order for a table without one, -1.
     */
    public void ofDesignatedTimestamp(int timestampIndex) {
        clear();
        if (timestampIndex >= 0) {
            add(timestampIndex, false);
        }
    }

    public void setGlobal(boolean isGlobal) {
        this.isGlobal = isGlobal;
    }
}
