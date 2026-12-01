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

    WorkStealingStrategy of(AtomicInteger startedCounter);

    /**
     * The query owner calls this before direct work-stealing attempts in an active dispatch.
     * Cleanup drains bypass this callback so that cancellation cannot prevent queued work from
     * completing.
     */
    default void onBeforeDirectSteal() {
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

    /**
     * Returns true if the query owner, while it waits for a task of its own that is not reduced yet,
     * should take one of the published tasks now. Unlike {@link #shouldSteal(int)}, it answers at once
     * and never waits for an idle worker to pick a task up: the owner reduces the task it waits for
     * sooner itself, and such a wait adds to the latency of every short query. A strategy that does
     * not wait in {@link #shouldSteal(int)} need not override it.
     *
     * @param finishedCount number of tasks that have finished so far; never negative.
     */
    default boolean shouldStealNow(int finishedCount) {
        return shouldSteal(finishedCount);
    }
}
