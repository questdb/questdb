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

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.batch.plan.Parallelism;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlHints;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;

/**
 * The sizes the batch runtime works in, which the planner reads: the rows of a batch and the drivers of an execution.
 */
public final class BatchRuntime {
    public static final int BATCH_ROW_COUNT = 2048;
    // the most rows of a long batch, see BatchOperator#readsLongBatches
    public static final int LONG_BATCH_ROW_COUNT = 32 * BATCH_ROW_COUNT;

    private BatchRuntime() {
    }

    /**
     * The workers the context offers a parallel segment beside the thread that runs the query: its shared query worker
     * count, capped by the workers of its engine's query dispatcher; zero without any.
     */
    public static int workerCount(SqlExecutionContext context) {
        final var dispatcher = context.getCairoEngine().getMessageBus().getQueryParallelFiberDispatcher();
        return dispatcher == null || !dispatcher.hasWorkers() ? 0 : Math.min(context.getSharedQueryWorkerCount(), dispatcher.getDriverLimit());
    }

    /**
     * The drivers each parallel segment of an execution for {@code context} runs, for which a scan cuts the frames of a
     * partition too: one for each worker the context offers and one for the thread that runs the query, which helps them,
     * see {@link QueryTaskGroup#help()}; one without workers, and one under WAL application, which applies a transaction
     * in one thread. The plan's description decides
     * which segments are parallel, with the drivers of the context that prepares the plan, see {@link Parallelism}, and
     * each execution how many drivers they run, see {@link ExecutionScope#getDriverCount()}.
     */
    public static int executionDriverCount(SqlExecutionContext context) {
        return executionDriverCount(context, Integer.MAX_VALUE);
    }

    /**
     * As above, of a statement that at most {@code workerLimit} workers run beside the thread of the query, or that one
     * thread runs when that is one, see {@link SqlHints#PARALLEL_HINT}.
     */
    public static int executionDriverCount(SqlExecutionContext context, int workerLimit) {
        if (workerLimit == 1 || context.isWalApplication()) {
            return 1;
        }
        final int planned = context.getCairoEngine().getBatchTestHooks().getPlannedDrivers();
        return planned > 0 ? Math.min(planned, workerLimit) : Math.min(workerCount(context), workerLimit) + 1;
    }

    /**
     * Whether parallel execution can currently run multiple drivers for {@code context} capped at {@code maxDrivers}.
     */
    public static boolean hasActiveWorkers(SqlExecutionContext context, int maxDrivers) {
        if (maxDrivers <= 1) {
            return false;
        }
        final var dispatcher = context.getCairoEngine().getMessageBus().getQueryParallelFiberDispatcher();
        return dispatcher != null && dispatcher.hasWorkers() && !dispatcher.isQuiescing()
                && dispatcher.getDriverLimit() > 0 && executionDriverCount(context, maxDrivers) > 1;
    }

    /**
     * Whether {@code type} is an integer column type ({@code BYTE}, {@code SHORT}, {@code INT}, or {@code LONG}).
     */
    public static boolean isIntegral(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG -> true;
            default -> false;
        };
    }

    /**
     * Whether {@code rowBound} rows, a bound as {@link BatchSource#rowBound()} tells it, fit one batch: one thread reads
     * them sooner than others start.
     */
    public static boolean isSmall(long rowBound) {
        return rowBound >= 0 && rowBound <= BATCH_ROW_COUNT;
    }

    /**
     * Writes the elements of {@code values} as contiguous 32-bit integers starting at {@code address}, returning the
     * address immediately following the last written integer.
     */
    public static long putInts(long address, IntList values) {
        for (int i = 0, n = values.size(); i < n; i++) {
            Unsafe.putInt(address + (long) i * Integer.BYTES, values.getQuick(i));
        }
        return address + (long) values.size() * Integer.BYTES;
    }

    /**
     * {@code rows} rounded up to whole batches, from {@code minRows} to {@code maxRows}, and at least {@code minRows}.
     */
    public static int toBatches(long rows, int minRows, int maxRows) {
        final int upper = Math.max(minRows, maxRows);
        if (rows <= 0) {
            return minRows;
        }
        if (rows >= upper) {
            return upper;
        }
        final long aligned = Numbers.ceilDiv(rows, BATCH_ROW_COUNT) * BATCH_ROW_COUNT;
        return Math.clamp(aligned, minRows, upper);
    }

    /**
     * Frees the operators of each driver of a segment that failed to take them.
     */
    public static void freeDriverOperators(ObjList<ObjList<BatchOperator>> drivers, Throwable th) {
        for (int i = 0, n = drivers.size(); i < n; i++) {
            Misc.freeObjList(drivers.getQuick(i), th);
        }
    }
}
