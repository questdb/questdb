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

import io.questdb.cairo.CairoException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The executions of a cached plan, not the plan: idle executions belong to the plan, and a checked-out execution belongs
 * to the consumer of its cursor until that consumer closes the cursor, and survives eviction until then. An execution
 * that failed after it opened, or whose cleanup failed, never returns to the pool: it is discarded, and a failed first
 * execution, the one the plan's compilation built, is retired until the pool closes. An open that fails releases what
 * it opened, so its execution returns. An open takes an idle execution that fits its context, see {@link #isFit}, and
 * a new one when none does.
 */
public abstract class BatchExecutionPool<T> implements QuietCloseable {
    private final T primary;
    private boolean isClosed;
    private boolean isPrimaryIdle = true;
    private boolean isPrimaryRetired;
    private T spare;

    protected BatchExecutionPool(T first) {
        primary = first;
    }

    public T acquire(SqlExecutionContext context) throws SqlException {
        synchronized (this) {
            if (isClosed) {
                throw new IllegalStateException("query plan is closed");
            }
            if (isPrimaryIdle && isFit(primary, context)) {
                isPrimaryIdle = false;
                return primary;
            }
            if (spare != null && isFit(spare, context)) {
                final T execution = spare;
                spare = null;
                return execution;
            }
        }
        return newExecution(context);
    }

    @Override
    public void close() {
        final T first;
        final T second;
        synchronized (this) {
            if (isClosed) {
                return;
            }
            isClosed = true;
            first = isPrimaryIdle || isPrimaryRetired ? primary : null;
            second = spare;
            spare = null;
        }
        final Throwable failure = discardIdle(first, null);
        CairoException.rethrowCleanupFailure(discardIdle(second, failure));
    }

    public void release(T execution) {
        CairoException.rethrowCleanupFailure(release(execution, false, null));
    }

    /**
     * Takes back an execution whose consumer closed its cursor. Returns {@code cleanupFailure} with the failure of a
     * discard folded in.
     */
    public @Nullable Throwable release(T execution, boolean isFailed, @Nullable Throwable cleanupFailure) {
        final boolean isReusable = !isFailed && cleanupFailure == null;
        synchronized (this) {
            if (!isClosed) {
                if (execution == primary) {
                    if (isReusable) {
                        isPrimaryIdle = true;
                    } else {
                        isPrimaryRetired = true;
                    }
                    return cleanupFailure;
                }
                if (isReusable && spare == null) {
                    spare = execution;
                    return cleanupFailure;
                }
            }
        }
        return discardIdle(execution, cleanupFailure);
    }

    protected abstract void discard(T execution);

    /**
     * Whether the idle {@code execution} may serve an open for {@code context}; every execution may unless the plan's
     * executions differ by the context they were built for.
     */
    protected boolean isFit(T execution, SqlExecutionContext context) {
        return true;
    }

    protected abstract T newExecution(SqlExecutionContext context) throws SqlException;

    private @Nullable Throwable discardIdle(@Nullable T execution, @Nullable Throwable failure) {
        if (execution != null) {
            try {
                discard(execution);
            } catch (Throwable th) {
                return Misc.foldCleanupFailure(failure, th);
            }
        }
        return failure;
    }
}
