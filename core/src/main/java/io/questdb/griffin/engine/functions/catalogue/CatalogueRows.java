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

package io.questdb.griffin.engine.functions.catalogue;

import io.questdb.cairo.sql.Record;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.QuietCloseable;

/**
 * The rows of a catalogue function, read directly from the catalogue or a table's metadata. The function's record
 * cursor and its batch source walk them alike, so both engines return the same rows.
 */
public interface CatalogueRows extends QuietCloseable {

    /**
     * Frees what the rows keep across executions.
     */
    @Override
    default void close() {
        release();
    }

    /**
     * The current row, valid until the next call to {@link #next()}.
     */
    Record getRow();

    boolean next();

    /**
     * Reads the catalogue anew, positioned before the first row.
     */
    void open(SqlExecutionContext executionContext) throws SqlException;

    /**
     * Frees what {@link #open} acquired.
     */
    void release();

    /**
     * The row count when {@link #open} knows it, or -1.
     */
    default long size() {
        return -1;
    }

    /**
     * Positions before the first of the rows {@link #open} read, for the record cursor's rewind.
     */
    void toTop();
}
