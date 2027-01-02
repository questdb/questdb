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

import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.batch.expr.NativeRun;
import io.questdb.griffin.batch.scan.ScanPrefilter;
import org.jetbrains.annotations.Nullable;

/**
 * The end of a parallel pipeline: the drivers of a {@link DriverSegment} keep the rows they produce in it, each in a
 * state of its own, and then complete its result together, see {@link LocalSinks}. Only {@link #combine} runs alone;
 * every other call overlaps with those of the other drivers.
 * <ol>
 *     <li>{@link #push} takes a batch into the state of its driver, which no other driver touches.</li>
 *     <li>{@link #finish} ends the state of a driver, whose input ended.</li>
 *     <li>{@link #combine} runs once all of them did, on the last one, and cuts the work left into parts.</li>
 *     <li>{@link #merge} completes one part, which any driver claims. The parts of a round wait for nothing: work that
 *     needs their result is a part of a later round, which {@link #combine} cuts once every part completed, until
 *     nothing is left.</li>
 * </ol>
 * A driver checks for a cancel and gives its worker to other queries between two calls, so none takes long: work without
 * a bound goes on with the next call. The pipeline that reads the result starts after the last round.
 */
public interface PipelineSink {
    /**
     * Returns the fused native group-push target when this sink accepts batches directly from a trailing
     * {@link NativeRun} step, or null to receive batches through {@link #push}.
     */
    default NativeRun.@Nullable GroupPushTarget asGroupPushTarget() {
        return null;
    }

    /**
     * Whether a push can end the input of all drivers, see {@link DriverSegment#endInput}, long before its last row. The
     * failure of a morsel then counts only if the input ends after it and the sink {@link #needsMorsel needs} it.
     */
    default boolean canEndInput() {
        return false;
    }

    /**
     * How many input rows may be enough for this sink to end input early (for example, a single-key LATEST ON),
     * or {@link Long#MAX_VALUE} when unbounded.
     */
    default long enoughRows() {
        return Long.MAX_VALUE;
    }

    /**
     * Cuts the work of the next round into parts, and returns their number, 0 when the result is complete. The other
     * drivers wait meanwhile, so it only plans.
     */
    default int combine() {
        return 0;
    }

    /**
     * Completes the result on the calling thread alone, for {@code driverCount} drivers none of which runs.
     */
    default void completeAlone(int driverCount, SqlExecutionCircuitBreaker circuitBreaker) {
        for (int i = 0; i < driverCount; i++) {
            while (!finish(i)) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
        }
        for (int parts = combine(); parts > 0; parts = combine()) {
            for (int i = 0; i < parts; i++) {
                do {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                } while (!merge(i, 0));
            }
        }
    }

    /**
     * Ends a sink-requested driver-0 lead phase early when the segment decides to launch peer drivers.
     */
    default void endLead() {
    }

    /**
     * Ends the state of driver {@code driver}, on that driver: false when the driver must call again to go on.
     */
    default boolean finish(int driver) {
        return true;
    }

    /**
     * Whether a sink-requested driver-0 lead phase has reached its decision so peer drivers can launch immediately.
     */
    default boolean isLeadComplete() {
        return true;
    }

    /**
     * Returns an immutable, thread-safe single-column scan prefilter once a sink-requested lead
     * phase freezes its key set, or null when none applies.
     */
    default @Nullable ScanPrefilter getScanPrefilter() {
        return null;
    }

    /**
     * Completes part {@code part} on driver {@code driver}, which runs one part at a time and claims them in ascending
     * order, so the largest come first: false when the driver must call again to go on.
     */
    default boolean merge(int part, int driver) {
        throw new UnsupportedOperationException();
    }

    /**
     * Whether the result needs a row in the open execution, as that under a LIMIT 0 does not: the sink takes no batch then.
     */
    default boolean needsInput() {
        return true;
    }

    /**
     * Whether the result needs the rows of morsel {@code ordinal}, which failed, that no driver pushed. It runs alone, once
     * every driver ended its state.
     */
    default boolean needsMorsel(int ordinal) {
        return true;
    }

    /**
     * Takes a batch that driver {@code driver} produced from morsel {@code ordinal}. When a value of the batch fails, the
     * other calls go on without some of its rows or with them, as the query may need none of them.
     */
    void push(int driver, int ordinal, BatchView batch);

    /**
     * Whether {@link #push} takes batches of up to {@link BatchRuntime#LONG_BATCH_ROW_COUNT} rows, as
     * {@link BatchOperator#readsLongBatches} says it of a stage: a kernel that cuts a batch into parts by itself, each for
     * less than a call of its own costs.
     */
    default boolean readsLongBatches() {
        return false;
    }

    /**
     * Whether {@link #push} reads only the batch's row count and no column values (e.g. {@code SELECT count(*)}),
     * allowing trailing filters to count matching rows via popcnt without materializing selection indices.
     */
    default boolean readsNoColumns() {
        return false;
    }

    /**
     * Whether driver 0 should lead alone before peer drivers start (e.g. probe-only admission capping).
     */
    default boolean wantsLead() {
        return false;
    }
}
