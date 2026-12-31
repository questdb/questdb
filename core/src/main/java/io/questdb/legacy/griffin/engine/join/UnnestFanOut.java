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

package io.questdb.legacy.griffin.engine.join;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.join.UnnestSource;
import io.questdb.legacy.cairo.sql.RecordFanOut;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;

/**
 * Counts the rows that UNNEST returns for a row of the scan below it, as UnnestRecordCursorFactory.getFanOut()
 * does, on a thread that filters the page frames of the scan: a worker, or a thread that steals work, see
 * io.questdb.legacy.griffin.engine.table.AsyncFilterFanOut. Each such thread counts with a copy of its own: the sources
 * keep the state of the row that they read, and a function can keep state of its own, as json_extract() keeps
 * its parser. The copy owns its functions, which SqlCodeGenerator compiles from the UNNEST expressions once per
 * copy, and its sources.
 */
public class UnnestFanOut implements RecordFanOut, QuietCloseable {
    private final ObjList<Function> functions;
    private final ObjList<UnnestSource> sources;
    private int initializedFunctionCount;
    private long maxRetainedBufferBytes = UnnestRecordCursorFactory.DEFAULT_MAX_RETAINED_FAN_OUT_BUFFER_BYTES;

    public UnnestFanOut(ObjList<Function> functions, ObjList<UnnestSource> sources) {
        this.functions = functions;
        this.sources = sources;
    }

    /**
     * Releases cursor-scoped runtime buffers of the sources and notifies initialized functions
     * that the cursor closed, leaving this copy reusable for the next execution.
     */
    public void clear() {
        Throwable failure = null;
        for (int i = 0, n = sources.size(); i < n; i++) {
            try {
                sources.getQuick(i).clear();
            } catch (Throwable th) {
                failure = addFailure(failure, th);
            }
        }
        final int initialized = initializedFunctionCount;
        initializedFunctionCount = 0;
        for (int i = 0; i < initialized; i++) {
            try {
                functions.getQuick(i).cursorClosed();
            } catch (Throwable th) {
                failure = addFailure(failure, th);
            }
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public void close() {
        Throwable failure = null;
        try {
            clear();
        } catch (Throwable th) {
            failure = th;
        }
        failure = Misc.freeObjListIfCloseableBestEffort(failure, sources);
        failure = Misc.freeObjListBestEffort(failure, functions);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public long getFanOut(Record scanRecord) {
        return UnnestRecordCursorFactory.countSources(sources, scanRecord);
    }

    /**
     * Initializes the functions and binds the query's memory tracker to the sources for a read.
     * The caller clones the symbol tables, as the copy reads them on another thread than the query.
     */
    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
        final MemoryTracker memoryTracker = executionContext.getMemoryTracker();
        maxRetainedBufferBytes = UnnestRecordCursorFactory.maxRetainedFanOutBufferBytes(
                memoryTracker,
                executionContext.getSharedQueryWorkerCount() + 1
        );
        for (int i = 0, n = sources.size(); i < n; i++) {
            sources.getQuick(i).setMemoryTracker(memoryTracker);
        }
        initializedFunctionCount = 0;
        try {
            for (int i = 0, n = functions.size(); i < n; i++) {
                functions.getQuick(i).init(symbolTableSource, executionContext);
                initializedFunctionCount = i + 1;
            }
        } catch (Throwable th) {
            try {
                clear();
            } catch (Throwable cleanupTh) {
                if (cleanupTh != th) {
                    th.addSuppressed(cleanupTh);
                }
            }
            throw th;
        }
    }

    @Override
    public void releaseOversizedBuffers() {
        UnnestRecordCursorFactory.releaseOversizedSourcesAndFunctions(
                sources,
                functions,
                initializedFunctionCount,
                maxRetainedBufferBytes
        );
    }

    private static Throwable addFailure(Throwable failure, Throwable th) {
        if (failure == null) {
            return th;
        }
        if (failure != th) {
            failure.addSuppressed(th);
        }
        return failure;
    }
}
