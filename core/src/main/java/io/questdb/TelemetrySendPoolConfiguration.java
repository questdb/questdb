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

package io.questdb;

import io.questdb.mp.WorkerPoolConfiguration;
import org.jetbrains.annotations.NotNull;

/**
 * The single low-priority daemon worker that sends telemetry. Its job blocks on network I/O,
 * so it must not run on a shared pool; it sleeps briefly between idle runs so shutdown is not
 * delayed.
 */
public final class TelemetrySendPoolConfiguration implements WorkerPoolConfiguration {
    private final Metrics metrics;

    public TelemetrySendPoolConfiguration(@NotNull Metrics metrics) {
        this.metrics = metrics;
    }

    @Override
    public Metrics getMetrics() {
        return metrics;
    }

    @Override
    public String getPoolName() {
        return "telemetry-send";
    }

    @Override
    public long getSleepThreshold() {
        return 1;
    }

    @Override
    public long getSleepTimeout() {
        return 50;
    }

    @Override
    public int getWorkerCount() {
        return 1;
    }

    @Override
    public boolean isDaemonPool() {
        return true;
    }

    @Override
    public int workerPoolPriority() {
        return Thread.MIN_PRIORITY;
    }
}
