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

package io.questdb.griffin.engine.join;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordFanOut;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;

/**
 * Counts the rows that UNNEST returns for a row of the scan below it, as UnnestRecordCursorFactory.getFanOut()
 * does, on a thread that filters the page frames of the scan: a worker, or a thread that steals work, see
 * io.questdb.griffin.engine.table.AsyncFilterFanOut. Each such thread counts with a copy of its own: the sources
 * keep the state of the row that they read, and a function can keep state of its own, as json_extract() keeps
 * its parser. The copy owns its functions, which SqlCodeGenerator compiles from the UNNEST expressions once per
 * copy, and its sources.
 */
public class UnnestFanOut implements RecordFanOut, QuietCloseable {
    private final ObjList<Function> functions;
    private final ObjList<UnnestSource> sources;

    public UnnestFanOut(ObjList<Function> functions, ObjList<UnnestSource> sources) {
        this.functions = functions;
        this.sources = sources;
    }

    @Override
    public void close() {
        Throwable failure = Misc.freeObjListIfCloseableBestEffort(null, sources);
        failure = Misc.freeObjListBestEffort(failure, functions);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public long getFanOut(Record scanRecord) {
        return UnnestRecordCursorFactory.initSources(sources, scanRecord);
    }

    /**
     * Initializes the functions for a read. The caller clones the symbol tables, as the copy reads them on
     * another thread than the query.
     */
    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
        Function.init(functions, symbolTableSource, executionContext, null);
    }
}
