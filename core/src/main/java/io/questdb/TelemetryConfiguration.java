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

import io.questdb.std.datetime.microtime.Micros;
import org.jetbrains.annotations.Nullable;

public interface TelemetryConfiguration {
    String DEFAULT_SEND_ENDPOINT = "https://fara.questdb.io";

    long getDbSizeEstimateTimeout();

    boolean getDisableCompletely();

    boolean getEnabled();

    int getQueueCapacity();

    default int getSendConnectTimeoutMillis() {
        return 10_000;
    }

    default long getSendConsoleWindowMicros() {
        return 75 * Micros.MINUTE_MICROS;
    }

    /**
     * Returns the collector the server sends telemetry to, or null when the server sends none.
     */
    default @Nullable TelemetryEndpoint getSendEndpoint() {
        return null;
    }

    default long getSendFirstDelayMaxMicros() {
        return 5 * Micros.MINUTE_MICROS;
    }

    default long getSendFirstDelayMinMicros() {
        return 2 * Micros.MINUTE_MICROS;
    }

    default long getSendHeartbeatIntervalMicros() {
        return 24 * Micros.HOUR_MICROS;
    }

    default long getSendInitialBackoffMicros() {
        return 60 * Micros.MINUTE_MICROS;
    }

    default long getSendIntervalJitterMicros() {
        return 5 * Micros.MINUTE_MICROS;
    }

    default long getSendIntervalMicros() {
        return 60 * Micros.MINUTE_MICROS;
    }

    default long getSendMaxBackoffMicros() {
        return 24 * Micros.HOUR_MICROS;
    }

    default int getSendMaxRequestBodyBytes() {
        return 1024 * 1024;
    }

    default int getSendMaxResponseBodyBytes() {
        return 64 * 1024;
    }

    default long getSendQueryTimeoutMillis() {
        return 10_000L;
    }

    default int getSendRequestTimeoutMillis() {
        return 10_000;
    }

    default int getSendStopCheckIntervalMillis() {
        return 200;
    }

    default int getSendTlsTimeoutMillis() {
        return 10_000;
    }

    long getThrottleIntervalMicros();

    int getTtlWeeks();

    boolean hideTables();
}
