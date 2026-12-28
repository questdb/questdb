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
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The outputs of the stages of a driver's pipeline, one view per stage, whose buffers come from the pool of the
 * driver's segment: a batch the driver publishes holds the buffers it reads, and the stages write the next batch into
 * others.
 */
final class StageOutputs implements QuietCloseable {
    private final BufferPool.LocalCache localCache = new BufferPool.LocalCache();
    private final ObjList<BatchView> views;

    StageOutputs(BufferPool pool, ObjList<BatchOperator> operators) {
        views = new ObjList<>(operators.size());
        for (int i = 0, n = operators.size(); i < n; i++) {
            views.add(new BatchView(operators.getQuick(i).getColumnCount(), BatchRuntime.BATCH_ROW_COUNT, pool, localCache));
        }
    }

    @Override
    public void close() {
        Throwable failure = localCache.flush(null);
        failure = Misc.freeObjListBestEffort(failure, views);
        views.clear();
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Ends the publication of a batch. With no stage left to resume, the views give up their buffers: the published
     * batch keeps those it reads until it is released, and the pool (or this driver's local cache) takes the others.
     */
    void finishPublish(boolean canDiscard) {
        if (canDiscard) {
            Throwable failure = null;
            for (int i = 0, n = views.size(); i < n; i++) {
                failure = views.getQuick(i).releasePublished(failure);
            }
            CairoException.rethrowCleanupFailure(failure);
        }
    }

    @Nullable Throwable flushLocalCache(@Nullable Throwable failure) {
        return localCache.flush(failure);
    }

    ObjList<BatchView> getViews() {
        return views;
    }

    void open(@Nullable MemoryTracker memoryTracker) {
        localCache.open(memoryTracker);
        for (int i = 0, n = views.size(); i < n; i++) {
            views.getQuick(i).open(memoryTracker);
        }
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        for (int i = 0, n = views.size(); i < n; i++) {
            failure = views.getQuick(i).release(failure);
        }
        return localCache.flush(failure);
    }
}
