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
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.RecordFanOut;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Counts the rows UNNEST returns for a row of the scan below it. The sources and the functions keep the state of the
 * row they read, so each thread counts with an instance of its own, which owns them.
 */
public class UnnestFanOut implements RecordFanOut {
    private static final long MAX_RETAINED_BUFFER_BYTES = 2 * 1024 * 1024L;
    // Under a tight memory limit, the buffers shrink between frames rather than starve the Parquet decoder and the
    // other threads.
    private static final long MIN_RETAINED_BUFFER_BYTES = 64 * 1024L;
    // A source retains up to 3 buffers, so all the instances of a query retain about 3/32 of its memory limit.
    private static final long RETENTION_LIMIT_DIVISOR = 32L;
    private final ObjList<Function> functions;
    private final ObjList<UnnestSource> sources;
    private boolean isInitialized;
    private long maxRetainedBufferBytes = MAX_RETAINED_BUFFER_BYTES;

    /**
     * {@code functions}: the arguments of UNNEST, which {@code sources} read, one source for each.
     */
    public UnnestFanOut(ObjList<Function> functions, ObjList<UnnestSource> sources) {
        this.functions = functions;
        this.sources = sources;
    }

    @Override
    public void clear() {
        CairoException.rethrowCleanupFailure(clear(null));
    }

    @Override
    public void close() {
        Throwable failure = clear(null);
        failure = Misc.freeObjListIfCloseableBestEffort(failure, sources);
        failure = Misc.freeObjListBestEffort(failure, functions);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public long getFanOut(Record scanRecord) {
        return UnnestRecordCursorFactory.countSources(sources, scanRecord);
    }

    @Override
    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
        final MemoryTracker memoryTracker = executionContext.getMemoryTracker();
        maxRetainedBufferBytes = maxRetainedBufferBytes(memoryTracker, executionContext.getSharedQueryWorkerCount() + 1);
        isInitialized = true;
        try {
            for (int i = 0, n = sources.size(); i < n; i++) {
                sources.getQuick(i).setMemoryTracker(memoryTracker);
            }
            Function.init(functions, symbolTableSource, executionContext, null);
        } catch (Throwable th) {
            clear(th);
            throw th;
        }
    }

    @Override
    public void releaseOversizedBuffers() {
        for (int i = 0, n = sources.size(); i < n; i++) {
            sources.getQuick(i).releaseOversizedBuffers(maxRetainedBufferBytes);
        }
        Function.releaseOversizedBuffers(functions, maxRetainedBufferBytes);
    }

    private static long maxRetainedBufferBytes(@Nullable MemoryTracker memoryTracker, int instanceCount) {
        final long limit = memoryTracker != null ? memoryTracker.getEffectiveLimit() : 0;
        return limit > 0
                ? Math.clamp(limit / (RETENTION_LIMIT_DIVISOR * instanceCount), MIN_RETAINED_BUFFER_BYTES, MAX_RETAINED_BUFFER_BYTES)
                : MAX_RETAINED_BUFFER_BYTES;
    }

    private Throwable clear(@Nullable Throwable failure) {
        if (isInitialized) {
            isInitialized = false;
            failure = UnnestRecordCursorFactory.clearSourcesBestEffort(failure, sources);
            failure = Function.cursorClosedBestEffort(failure, functions);
        }
        return failure;
    }
}
