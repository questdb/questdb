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

import io.questdb.std.datetime.MicrosecondClock;
import org.jetbrains.annotations.NotNull;

/**
 * Remembers when the web console last reported that it delivered telemetry itself.
 */
public class ConsoleActivity {
    private final MicrosecondClock clock;
    private volatile long lastDeliveryMicros = Long.MIN_VALUE;

    public ConsoleActivity(@NotNull MicrosecondClock clock) {
        this.clock = clock;
    }

    /**
     * Returns true when a delivery at lastDeliveryMicros lies within windowMicros of nowMicros,
     * in either direction. A backward step of the wall clock (an NTP correction) keeps the
     * console active only while the step is within the window, so a large jump back does not
     * silence telemetry. Long.MIN_VALUE means no delivery was recorded.
     */
    public static boolean isWithinWindow(long lastDeliveryMicros, long nowMicros, long windowMicros) {
        if (lastDeliveryMicros == Long.MIN_VALUE || windowMicros < 0) {
            return false;
        }
        if (nowMicros >= lastDeliveryMicros) {
            // the difference overflows to a negative value when the two are more than Long.MAX_VALUE apart
            final long elapsed = nowMicros - lastDeliveryMicros;
            return elapsed >= 0 && elapsed <= windowMicros;
        }
        final long skew = lastDeliveryMicros - nowMicros;
        return skew >= 0 && skew <= windowMicros;
    }

    public long getLastDeliveryMicros() {
        return lastDeliveryMicros;
    }

    public void recordDelivery() {
        lastDeliveryMicros = clock.getTicks();
    }
}
