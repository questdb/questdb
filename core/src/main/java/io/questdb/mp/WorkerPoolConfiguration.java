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

package io.questdb.mp;

import io.questdb.Metrics;
import io.questdb.mp.continuation.FiberDispatchController;
import org.jetbrains.annotations.Nullable;

public interface WorkerPoolConfiguration {
    long DEFAULT_NAP_THRESHOLD = 7_000L;
    long FIBER_QUERY_DEFAULT_NAP_THRESHOLD = 50L;

    default @Nullable FiberDispatchController getFiberDispatchController() {
        return null;
    }

    default int getFiberMaxLiveCount() {
        return Math.max(64, 8 * getWorkerCount());
    }

    default int getFiberMountBudget() {
        return 64;
    }

    default int getFiberRetainedCount() {
        return Math.min(getFiberMaxLiveCount(), Math.max(16, 2 * getWorkerCount()));
    }

    /**
     * The number of groups the pool's workers split into, in contiguous blocks. A server on the
     * pool gives each group a dispatcher of its own.
     */
    default int getGroupCount() {
        return 1;
    }

    /**
     * Per group, the CPUs its workers may run on, or null to leave placement to
     * {@link #getWorkerAffinity()}.
     */
    default @Nullable int[][] getGroupCpus() {
        return null;
    }

    default Metrics getMetrics() {
        return Metrics.ENABLED;
    }

    default long getNapThreshold() {
        return DEFAULT_NAP_THRESHOLD;
    }

    default String getPoolName() {
        return "worker";
    }

    default long getSleepThreshold() {
        return 10000;
    }

    default long getSleepTimeout() {
        return 10;
    }

    default int[] getWorkerAffinity() {
        return null;
    }

    int getWorkerCount();

    default WorkerPoolMode getWorkerPoolMode() {
        return WorkerPoolMode.LEGACY;
    }

    default long getYieldThreshold() {
        return 10;
    }

    default boolean haltOnError() {
        return false;
    }

    default boolean isDaemonPool() {
        return false;
    }

    default boolean isEnabled() {
        return true;
    }

    /**
     * @deprecated use {@link #getWorkerPoolMode()}
     */
    @Deprecated
    default boolean isLegacy() {
        return getWorkerPoolMode() == WorkerPoolMode.LEGACY;
    }

    default int workerPoolPriority() {
        return Thread.NORM_PRIORITY;
    }
}
