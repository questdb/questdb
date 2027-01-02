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

package io.questdb.griffin.batch.plan;

import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlHints;
import org.jetbrains.annotations.Nullable;

/**
 * The drivers a generation plans the parallel stages of its plan for, which it computes once from the context that
 * prepares the plan and its planners read instead of the context: those an execution for that context runs, see
 * {@link BatchRuntime#executionDriverCount}, one under WAL application, as a WAL transaction applies in one thread, and
 * at most as many as the statement's hint allows. A plan of one driver has no stage that hands rows out to drivers or
 * merges theirs, and its executions run whole on their consumer's thread, see {@code QueryTaskGroup#bind}. A stage that
 * runs on one driver where the plan has several says why, see {@link #serial}.
 */
public final class Parallelism {
    private static final String WAL_REASON = "applies a WAL transaction in one thread";
    private final int drivers;
    private final boolean isLimited;
    // the plan could run several drivers, so EXPLAIN notes why a stage runs on one
    private final boolean isSerialNoted;
    private final @Nullable String walReason;

    private Parallelism(int drivers, boolean isLimited, boolean isSerialNoted, @Nullable String walReason) {
        this.drivers = drivers;
        this.isLimited = isLimited;
        this.isSerialNoted = isSerialNoted;
        this.walReason = walReason;
    }

    /**
     * The drivers of a plan that {@code context} prepares for a statement that at most {@code workerLimit} workers help.
     */
    static Parallelism of(SqlExecutionContext context, int workerLimit) {
        final int drivers = BatchRuntime.executionDriverCount(context, workerLimit);
        final boolean isOffered = BatchRuntime.workerCount(context) > 0;
        final boolean isLimited = workerLimit == 1 && isOffered;
        return new Parallelism(drivers, isLimited, isOffered && !isLimited, context.isWalApplication() ? WAL_REASON : null);
    }

    /**
     * The drivers of a parallel stage, at least one.
     */
    int getDrivers() {
        return drivers;
    }

    /**
     * What EXPLAIN notes once of a plan whose stages all run on one driver because the statement's hint says so, or null.
     */
    @Nullable String getLimitNote() {
        return isLimited ? "runs on one thread as " + SqlHints.PARALLEL_HINT + "(1) says" : null;
    }

    /**
     * Why every stage runs on one driver: the plan applies a WAL transaction; null otherwise.
     */
    public @Nullable String getWalReason() {
        return walReason;
    }

    public boolean isParallel() {
        return drivers > 1;
    }

    /**
     * Whether EXPLAIN notes why a stage runs on one driver: the context offers several, and the statement's hint does not
     * keep the plan to one.
     */
    boolean isSerialNoted() {
        return isSerialNoted;
    }

    /**
     * The choice of a stage that runs on the drivers of the plan, whose EXPLAIN notes {@code note} unless it is null.
     */
    public StageChoice parallel(@Nullable String note) {
        return new StageChoice(drivers, note);
    }

    /**
     * The choice of a stage that runs on one driver as it {@code reason}, which EXPLAIN notes, see
     * {@link #isSerialNoted()}.
     */
    public StageChoice serial(String reason) {
        return isSerialNoted ? new StageChoice(1, "runs on one driver as it " + reason) : StageChoice.SERIAL;
    }
}
