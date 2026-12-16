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

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;

/**
 * The first rows a filter passes, for a LIMIT n of zero or more, in the scan order of the base. Each read, the first
 * and every one after a rewind, evaluates the filter once per row until n rows passed.
 */
class FilteredLimitRecordCursor extends FilteredRecordCursor {
    private SqlExecutionCircuitBreaker circuitBreaker;
    private long limit;
    private long remaining;

    FilteredLimitRecordCursor(Function filter) {
        super(filter);
    }

    @Override
    public boolean hasNext() {
        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
        if (remaining > 0 && super.hasNext()) {
            remaining--;
            return true;
        }
        return false;
    }

    @Override
    public void toTop() {
        super.toTop();
        remaining = limit;
    }

    void of(RecordCursor base, SqlExecutionContext executionContext, long limit) throws SqlException {
        this.circuitBreaker = executionContext.getCircuitBreaker();
        this.limit = limit;
        this.remaining = limit;
        super.of(base, executionContext);
    }
}
