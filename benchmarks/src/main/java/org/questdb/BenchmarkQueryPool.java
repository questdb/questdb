/*******************************************************************************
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

package org.questdb;

import io.questdb.cairo.CairoEngine;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolConfiguration;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.std.Misc;

/**
 * The worker pool a query benchmark runs its parallel work on, shaped as the server's shared query pool: its workers host
 * fibers, on which the engine runs the batch engine's drivers and legacy's parallel tasks through the fiber dispatchers,
 * see {@link WorkerPoolUtils#setupQueryJobs(WorkerPool, CairoEngine, boolean)}. A pool that hosts no fibers leaves the
 * engine without them: the batch engine then runs the drivers of a parallel plan one at a time, on the consumer.
 */
final class BenchmarkQueryPool {
    private BenchmarkQueryPool() {
    }

    /**
     * Starts a pool named {@code name} of {@code workers} workers that run the query jobs of {@code engine}, or returns
     * null for no workers.
     */
    static WorkerPool start(String name, int workers, CairoEngine engine) {
        if (workers == 0) {
            return null;
        }
        final WorkerPool pool = new WorkerPool(new WorkerPoolConfiguration() {
            @Override
            public String getPoolName() {
                return name;
            }

            @Override
            public int getWorkerCount() {
                return workers;
            }

            @Override
            public WorkerPoolMode getWorkerPoolMode() {
                return WorkerPoolMode.FIBER_HOST;
            }
        });
        try {
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start();
        } catch (Throwable th) {
            Misc.free(pool);
            throw th;
        }
        return pool;
    }
}
