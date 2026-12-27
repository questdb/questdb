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


package io.questdb.griffin;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.async.AbstractPageFrameSequence;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * The resources that functions and parallel page-frame sequences registered with one execution.
 * {@link #close()} drains any remaining parallel sequences before releasing registered resources
 * when the execution ends; the instance is then empty and reusable.
 */
public final class SqlExecutionResources implements QuietCloseable {
    private final ObjList<AbstractPageFrameSequence> activePageFrameSequences = new ObjList<>();
    private final ObjList<SqlExecutionResource> resources = new ObjList<>();
    private long queryId = -1;

    @TestOnly
    public int activePageFrameSequenceCount() {
        return activePageFrameSequences.size();
    }

    /**
     * Cancels and awaits every parallel page-frame sequence still active on this execution.
     * Normal cursor closes unregister their sequences before execution teardown, so this is
     * a zero-cost empty check on the hot path and acts as a safety net whenever a leaking
     * cursor fails to close a parallel child before resources or readers are torn down.
     */
    public @Nullable Throwable cancelAndAwaitPageFrameSequences(@Nullable Throwable failure) {
        while (activePageFrameSequences.size() > 0) {
            final int last = activePageFrameSequences.size() - 1;
            final AbstractPageFrameSequence sequence = activePageFrameSequences.getQuick(last);
            activePageFrameSequences.remove(last);
            sequence.clearRegisteredResources(this);
            try {
                sequence.cancel(SqlExecutionCircuitBreaker.STATE_CANCELLED);
                sequence.await();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            } finally {
                try {
                    sequence.onExecutionResourcesDrain();
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
        }
        return failure;
    }

    @Override
    public void close() {
        Throwable failure = cancelAndAwaitPageFrameSequences(null);
        for (int i = resources.size() - 1; i >= 0; i--) {
            try {
                resources.getQuick(i).release(this);
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        resources.clear();
        queryId = -1;
        CairoException.rethrowCleanupFailure(failure);
    }

    public long getQueryId() {
        return queryId;
    }

    @TestOnly
    public boolean hasOnlyNullsBeyondSizeForTesting() {
        return resources.hasOnlyNullsBeyondSizeForTesting();
    }

    public void registerPageFrameSequence(AbstractPageFrameSequence sequence) {
        activePageFrameSequences.add(sequence);
    }

    public @Nullable Throwable releaseFrom(int from, @Nullable Throwable failure) {
        for (int i = resources.size() - 1; i >= from; i--) {
            final SqlExecutionResource resource = resources.getQuick(i);
            resources.setQuick(i, null);
            try {
                resource.release(this);
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        resources.setPos(from);
        return failure;
    }

    public int resourceCount() {
        return resources.size();
    }

    @TestOnly
    public int size() {
        return resources.size();
    }

    public void unregisterPageFrameSequence(AbstractPageFrameSequence sequence) {
        for (int i = activePageFrameSequences.size() - 1; i >= 0; i--) {
            if (activePageFrameSequences.getQuick(i) == sequence) {
                activePageFrameSequences.remove(i);
                return;
            }
        }
    }

    void add(SqlExecutionResource resource) {
        resources.add(resource);
    }

    void setQueryId(long queryId) {
        this.queryId = queryId;
    }
}
