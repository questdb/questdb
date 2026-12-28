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
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The executions of a cached plan, not the plan: idle executions belong to the plan, and a checked-out execution belongs
 * to the consumer of its cursor until that consumer closes the cursor, and survives eviction until then. An execution
 * that failed after it opened, or whose cleanup failed, never returns to the pool, which discards it, also the first one,
 * which the plan's compilation built. An open that fails releases what it opened, so its execution returns. An open takes
 * the most recently returned idle execution that fits its context, see {@link #isFit}, and creates a new one when none
 * does. Retained idle executions are bounded by count ({@code maxIdle}) and cumulative idle memory bytes
 * ({@code maxIdleBytes}).
 */
public abstract class BatchExecutionPool<T> implements QuietCloseable {
    public static final int DEFAULT_MAX_IDLE = 16;
    public static final long DEFAULT_MAX_IDLE_BYTES = 4L * 1024 * 1024;
    private final ObjList<T> idle;
    private final LongList idleBytes;
    private final int maxIdle;
    private final long maxIdleBytes;
    private long idleMemoryBytes;
    private boolean isClosed;
    private boolean isFirstUnmeasured;

    protected BatchExecutionPool(T first) {
        this(first, DEFAULT_MAX_IDLE, DEFAULT_MAX_IDLE_BYTES);
    }

    protected BatchExecutionPool(T first, int maxIdle, long maxIdleBytes) {
        this.maxIdle = Math.max(1, maxIdle);
        this.maxIdleBytes = Math.max(0L, maxIdleBytes);
        this.idle = new ObjList<>(Math.min(this.maxIdle, 8));
        this.idleBytes = new LongList(Math.min(this.maxIdle, 8));
        // Defer calling overridable idleBytes(first) until after subclass construction completes.
        this.idle.add(first);
        this.idleBytes.add(0L);
        this.isFirstUnmeasured = true;
    }

    public T acquire(SqlExecutionContext context) throws SqlException {
        synchronized (this) {
            if (isClosed) {
                throw new IllegalStateException("query plan is closed");
            }
            for (int i = idle.size() - 1; i >= 0; i--) {
                final T execution = idle.getQuick(i);
                if (isFit(execution, context)) {
                    idle.remove(i);
                    idleMemoryBytes -= idleBytes.getQuick(i);
                    idleBytes.removeIndex(i);
                    if (i == 0 && isFirstUnmeasured) {
                        isFirstUnmeasured = false;
                    }
                    return execution;
                }
            }
        }
        return newExecution(context);
    }

    @Override
    public void close() {
        final ObjList<T> toDiscard;
        synchronized (this) {
            if (isClosed) {
                return;
            }
            isClosed = true;
            isFirstUnmeasured = false;
            if (idle.size() == 0) {
                return;
            }
            toDiscard = new ObjList<>(idle.size());
            toDiscard.addAll(idle);
            idle.clear();
            idleBytes.clear();
            idleMemoryBytes = 0;
        }
        Throwable failure = null;
        for (int i = 0, n = toDiscard.size(); i < n; i++) {
            failure = discardIdle(toDiscard.getQuick(i), failure);
        }
        CairoException.rethrowCleanupFailure(failure);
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
        final long bytes = isReusable ? Math.max(0L, idleBytes(execution)) : 0L;
        synchronized (this) {
            if (isFirstUnmeasured) {
                isFirstUnmeasured = false;
                if (idle.size() > 0) {
                    final long firstBytes = Math.max(0L, idleBytes(idle.getQuick(0)));
                    idleBytes.setQuick(0, firstBytes);
                    idleMemoryBytes = firstBytes;
                }
            }
            if (!isClosed
                    && isReusable
                    && idle.size() < maxIdle
                    && idleMemoryBytes <= maxIdleBytes
                    && bytes <= maxIdleBytes - idleMemoryBytes) {
                idle.add(execution);
                idleBytes.add(bytes);
                idleMemoryBytes += bytes;
                return cleanupFailure;
            }
        }
        return discardIdle(execution, cleanupFailure);
    }

    protected abstract void discard(T execution);

    /**
     * Idle memory bytes held by {@code execution} while pooled. Subclasses with native retained memory override this
     * so the pool enforces {@code maxIdleBytes}.
     */
    protected long idleBytes(T execution) {
        return 0L;
    }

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
