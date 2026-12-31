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

package io.questdb.legacy.griffin.engine.union;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

public abstract class AbstractSetRecordCursor implements RecordCursor {
    protected SqlExecutionCircuitBreaker circuitBreaker;
    protected RecordCursor cursorA;
    protected RecordCursor cursorB;

    @Override
    public void close() {
        final RecordCursor a = this.cursorA;
        this.cursorA = null;
        final RecordCursor b = this.cursorB;
        this.cursorB = null;
        this.circuitBreaker = null;
        Throwable failure = Misc.freeBestEffort(null, a);
        failure = Misc.freeBestEffort(failure, b);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public void collectFrameMemoryPools(ObjList<PageFrameMemoryPool> out) {
        if (cursorA != null) {
            cursorA.collectFrameMemoryPools(out);
        }
    }

    @Override
    public long resolveBaseRowId(long rowId) {
        return cursorA != null ? cursorA.resolveBaseRowId(rowId) : rowId;
    }

    @Override
    public void setParquetDecodeHint(ParquetDecodeHint hint) {
        if (cursorA != null) {
            cursorA.setParquetDecodeHint(hint);
        }
        if (cursorB != null) {
            cursorB.setParquetDecodeHint(hint);
        }
    }

    void of(RecordCursor cursorA, RecordCursor cursorB, SqlExecutionContext executionContext) throws SqlException {
        this.cursorA = cursorA;
        this.cursorB = cursorB;
        this.circuitBreaker = executionContext.getCircuitBreaker();
    }

    protected long sumBranchSizes() {
        final long sizeA = cursorA.size();
        final long sizeB = cursorB.size();
        if (sizeA == -1 || sizeB == -1) {
            return -1;
        }
        return sizeA + sizeB;
    }
}
