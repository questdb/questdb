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

import io.questdb.cairo.sql.NoRandomAccessRecordCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;

/**
 * The record cursor of a catalogue function, over the rows its batch source reads as well.
 */
public final class CatalogueRecordCursor implements NoRandomAccessRecordCursor {
    private final CatalogueRows rows;
    private SqlExecutionCircuitBreaker circuitBreaker;

    public CatalogueRecordCursor(CatalogueRows rows) {
        this.rows = rows;
    }

    @Override
    public void close() {
        rows.release();
    }

    /**
     * Frees what the rows keep across executions.
     */
    public void free() {
        rows.close();
    }

    @Override
    public Record getRecord() {
        return rows.getRow();
    }

    @Override
    public boolean hasNext() {
        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
        return rows.next();
    }

    public CatalogueRecordCursor of(SqlExecutionContext executionContext) throws SqlException {
        rows.open(executionContext);
        circuitBreaker = executionContext.getCircuitBreaker();
        return this;
    }

    @Override
    public long preComputedStateSize() {
        return 0;
    }

    @Override
    public long size() {
        return rows.size();
    }

    @Override
    public void toTop() {
        rows.toTop();
    }
}
