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

import io.questdb.griffin.batch.scan.RowFetch;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import org.jetbrains.annotations.Nullable;

/**
 * How a consumer keeps rows of a scan by locator and publishes their columns once it emits them, rather than keeping
 * their values: the scan names each row it serves with a row id while a consumer retains its rows, see
 * {@link RetainedRows#LOCATOR_OFFSET}, and reads the columns of the rows back on request, see
 * {@link RowFetch}. A scan of mapped frames keeps the frame of each row, see {@link TableScan#retainRows}; a scan of
 * explicit reads reads the rows back from the column files of the snapshot of its execution.
 */
public interface RowRetention {
    /**
     * Keeps the rows of the scan for one consumer, which names them by locator and publishes the {@code columns} of
     * them later; the scan owns the returned rows and frees them as it closes. A scan keeps the rows of one consumer,
     * so a second consumer that asks fails: the planner shares the rows of one consumer or retains none.
     *
     * @param columns      the scan column each published column reads, in order, null for every column of the scan
     * @param earlyColumns the scan columns the scan reads first, which a consumer reads to choose and order its rows,
     *                     the others reading as the consumer publishes, or null for every column, see
     *                     {@link RetainedRows#getEarlyColumns()}
     * @param publishing   which of the rows the consumer publishes, and in which order
     */
    RetainedRows retainRows(@Nullable IntList columns, @Nullable IntHashSet earlyColumns, Publishing publishing);

    /**
     * As {@link #retainRows(IntList, IntHashSet, Publishing)}, where {@code toldColumns} lists the published column
     * indices whose values the consumer already holds in its sort entries and reads back from there rather than
     * storing or locating.
     */
    default RetainedRows retainRows(@Nullable IntList columns, @Nullable IntHashSet earlyColumns, Publishing publishing, @Nullable IntHashSet toldColumns) {
        return retainRows(columns, earlyColumns, publishing);
    }

    /**
     * As {@link #retainRows(IntList, IntHashSet, Publishing, IntHashSet)}, where {@code decidedEarlyColumns} lists the
     * scan columns needed when a dictionary filter decides the segment's filter predicate (omitting columns read only by
     * that filter), or null to use {@code earlyColumns}.
     */
    default RetainedRows retainRows(@Nullable IntList columns, @Nullable IntHashSet earlyColumns, @Nullable IntHashSet decidedEarlyColumns,
                                    Publishing publishing, @Nullable IntHashSet toldColumns) {
        return retainRows(columns, earlyColumns, publishing, toldColumns);
    }

    /**
     * Whether {@link #retainRows} accepts {@link BatchTraits#COMPUTED} entries in {@code columns}, locating only
     * pass-through scan columns while the consumer copies computed ones.
     */
    default boolean supportsComputedColumns() {
        return false;
    }

    /**
     * How a consumer publishes the rows that it keeps.
     */
    enum Publishing {
        /**
         * In any order, and maybe few of them or those that lie together one after the other.
         */
        ANY_ORDER,
        /**
         * In scan order, once the consumer took them all.
         */
        SCAN_ORDER,
        /**
         * Every row once, in an order that scatters them over the scan.
         */
        SORTED
    }
}
