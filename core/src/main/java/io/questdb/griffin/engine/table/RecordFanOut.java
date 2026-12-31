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

import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.QuietCloseable;

/**
 * Counts the rows that a query returns above a scan for one row of the scan, as UNNEST does for the elements of its
 * arrays. The last rows of a scan that add up to N rows return at least N rows above it, see {@link AsyncFilterFanOut}.
 */
@FunctionalInterface
public interface RecordFanOut extends QuietCloseable {
    /**
     * Releases what the read holds and leaves the counter ready for the next {@link #init}; does nothing between reads.
     */
    default void clear() {
    }

    @Override
    default void close() {
    }

    /**
     * Returns at most as many rows as the query returns above the scan for the row, and 0 only when it returns none.
     */
    long getFanOut(Record scanRecord);

    /**
     * Opens a read. Releases what it holds when it throws.
     */
    default void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
    }

    /**
     * Releases the buffers that a large value grew, between two page frames of a read.
     */
    default void releaseOversizedBuffers() {
    }
}
