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

package io.questdb.cutlass;

import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.engine.QueryProgress;
import io.questdb.std.AssociativeCache;

/**
 * The select cache rule for every protocol. A request polls a plan before compiling and, when its execution ends,
 * returns it through {@link #release}: a plan the request may cache enters or re-enters the cache only then, and one
 * it may not cache, after a compilation-class error as legacy decides, is closed and leaves the cache. A shared plan
 * stays in the cache while requests execute it, so leaving the cache removes the entries that share it.
 */
public final class SelectCache {
    private SelectCache() {
    }

    public static RecordCursorFactory poll(AssociativeCache<RecordCursorFactory> cache, CharSequence key) {
        return cache.poll(key, QueryProgress::acquireSharedPlan);
    }

    public static RecordCursorFactory pollIf(
            AssociativeCache<RecordCursorFactory> cache,
            CharSequence key,
            java.util.function.Predicate<RecordCursorFactory> filter
    ) {
        return cache.pollIf(key, QueryProgress::acquireSharedPlan, filter);
    }

    public static void release(
            AssociativeCache<RecordCursorFactory> cache,
            CharSequence key,
            RecordCursorFactory factory,
            boolean isCacheable
    ) {
        final boolean isShared = QueryProgress.isSharedPlan(factory);
        if (isCacheable) {
            if (isShared) {
                cache.putShared(key, factory);
            } else {
                cache.put(key, factory);
            }
            return;
        }
        try {
            if (isShared) {
                cache.invalidate(key, entry -> QueryProgress.sharesPlan(entry, factory));
            }
        } finally {
            factory.close();
        }
    }
}
