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

package io.questdb.cairo.sql.async;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Defines work stealing behavior of the owner thread for queries processed in parallel,
 * such as queries with parallel filters (WHERE) and GROUP BY queries.
 */
public interface WorkStealingStrategy {

    /**
     * Returns true when {@link #onBeforeOwnerStep()} may hold the owner back until a worker claims
     * a frame, so a dispatch cannot reserve a frame for the owner and must offer workers every
     * unclaimed frame.
     */
    default boolean isOwnerDeferred() {
        return false;
    }

    WorkStealingStrategy of(AtomicInteger startedCounter);

    /**
     * The query owner calls this before each step of an active dispatch: before it claims one of
     * its own frames, and before each wait for frames that workers claimed. Cleanup drains bypass
     * this callback so that cancellation cannot prevent claimed work from completing.
     */
    default void onBeforeOwnerStep() {
    }

    /**
     * Returns true if the query owner thread should try to pick up one of
     * the published tasks instead of spinning.
     *
     * @param finishedCount number of tasks that have finished so far; never negative.
     *                      A caller that reads it from a {@code SOUnboundedCountDownLatch},
     *                      which counts down from zero, has to negate the latch count.
     */
    boolean shouldSteal(int finishedCount);
}
