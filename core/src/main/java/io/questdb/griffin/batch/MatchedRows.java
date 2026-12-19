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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The rows of the input a RIGHT or FULL step keeps, a hash build or a block join's copy, with the {@link MatchFlags}
 * its probes store. Once every probe finished, the drivers of a segment of their own read ranges of them for the rows
 * nothing matched, each through a reader of its own, see {@link UnmatchedRows}.
 */
interface MatchedRows {
    /**
     * The rows the ranges of the scan for the rows nothing matched cover, once every probe finished.
     */
    long getUnmatchedScanRows();

    /**
     * A reader for the driver of an {@link UnmatchedRows} whose output has {@code columnCount} columns: those of these
     * rows, and NULL in the others.
     */
    Reader newUnmatchedReader(CairoConfiguration configuration, int columnCount);

    /**
     * One driver's reader of the rows nothing matched: it selects them from a range and publishes their columns.
     */
    interface Reader extends QuietCloseable {
        /**
         * The columns of the output the rows publish, from {@link #getColumnOffset()} on, once the reader opened.
         */
        int getColumnCount();

        int getColumnOffset();

        /**
         * The symbol table of column {@code column} of the rows, which the reader keeps for its driver.
         */
        SymbolTable getSymbolTable(int column);

        SymbolTable newSymbolTable(int column);

        void open(SqlExecutionContext executionContext) throws SqlException;

        /**
         * Publishes the columns of the rows {@link #selectUnmatched} selected into the output.
         */
        void publish(BatchMapping rows, BatchView output);

        @Nullable Throwable release(@Nullable Throwable failure);

        /**
         * Adds the rows from {@code row} on, below {@code hi}, that no probe row matched to {@code rows}, until they
         * hold a batch or as many as one {@link #publish} takes, and returns the row after the last it read.
         */
        long selectUnmatched(long row, long hi, BatchMapping rows);
    }
}
