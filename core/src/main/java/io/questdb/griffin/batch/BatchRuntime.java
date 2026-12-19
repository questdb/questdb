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
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

/**
 * The sizes the batch runtime works in, which the planner reads: the rows of a batch and the drivers of an execution.
 */
public final class BatchRuntime {
    public static final int BATCH_ROW_COUNT = 2048;

    private BatchRuntime() {
    }

    /**
     * The drivers the context offers a parallel segment, which run at once, and for which a scan cuts the frames of a
     * partition: its shared query worker count, capped by the driver limit of its engine's query dispatcher, which is
     * one without workers; zero without a dispatcher, as the owner would run the drivers of a segment in turn. An
     * execution that applies a WAL transaction runs one of them, see {@link #executionDriverCount}.
     */
    static int driverCount(SqlExecutionContext context) {
        final var dispatcher = context.getCairoEngine().getMessageBus().getQueryParallelFiberDispatcher();
        return dispatcher == null ? 0 : Math.min(context.getSharedQueryWorkerCount(), dispatcher.getDriverLimit());
    }

    /**
     * The drivers each parallel segment of an execution for {@code context} runs: those the context offers, at least
     * one, and one under WAL application, which applies a transaction in one thread. The plan's description decides
     * which segments are parallel, with the drivers of the context that prepares the plan, see {@link Parallelism}, and
     * each execution how many drivers they run, see {@link ExecutionScope#getDriverCount()}.
     */
    static int executionDriverCount(SqlExecutionContext context) {
        return context.isWalApplication() ? 1 : Math.max(1, driverCount(context));
    }

    /**
     * Frees the operators of each driver of a segment that failed to take them.
     */
    static void freeDriverOperators(ObjList<ObjList<BatchOperator>> drivers, Throwable th) {
        for (int i = 0, n = drivers.size(); i < n; i++) {
            Misc.freeObjList(drivers.getQuick(i), th);
        }
    }
}
