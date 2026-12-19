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

import io.questdb.griffin.SqlExecutionContext;
import org.jetbrains.annotations.Nullable;

/**
 * The drivers a generation plans the parallel stages of its plan for, which it computes once from the context that
 * prepares the plan and its planners read instead of the context: those an execution for that context runs, see
 * {@link BatchRuntime#executionDriverCount}, one under WAL application, as a WAL transaction applies in one thread. A
 * stage that runs on one driver where the context offers several says why, see {@link #serial}.
 */
final class Parallelism {
    private static final String WAL_REASON = "applies a WAL transaction in one thread";
    private final int drivers;
    // the context offers several drivers, so EXPLAIN notes why a stage runs on one
    private final boolean isSerialNoted;
    private final @Nullable String walReason;

    private Parallelism(int drivers, boolean isSerialNoted, @Nullable String walReason) {
        this.drivers = drivers;
        this.isSerialNoted = isSerialNoted;
        this.walReason = walReason;
    }

    static Parallelism of(SqlExecutionContext context) {
        return new Parallelism(BatchRuntime.executionDriverCount(context), BatchRuntime.driverCount(context) > 1,
                context.isWalApplication() ? WAL_REASON : null);
    }

    /**
     * The drivers of a parallel stage, at least one.
     */
    int getDrivers() {
        return drivers;
    }

    /**
     * Why every stage runs on one driver: the plan applies a WAL transaction; null otherwise.
     */
    @Nullable String getWalReason() {
        return walReason;
    }

    boolean isParallel() {
        return drivers > 1;
    }

    /**
     * Whether EXPLAIN notes why a stage runs on one driver: the context offers several.
     */
    boolean isSerialNoted() {
        return isSerialNoted;
    }

    /**
     * The choice of a stage that runs on the drivers of the plan, whose EXPLAIN notes {@code note} unless it is null.
     */
    StageChoice parallel(@Nullable String note) {
        return new StageChoice(drivers, note);
    }

    /**
     * The choice of a stage that runs on one driver as it {@code reason}, which EXPLAIN notes where the context offers
     * several drivers.
     */
    StageChoice serial(String reason) {
        return isSerialNoted ? new StageChoice(1, "runs on one driver as it " + reason) : StageChoice.SERIAL;
    }
}
