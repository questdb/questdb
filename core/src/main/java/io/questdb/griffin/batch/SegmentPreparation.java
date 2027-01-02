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

import io.questdb.griffin.batch.join.RuntimeFilter;
import io.questdb.griffin.batch.scan.MorselScan;
import io.questdb.griffin.SqlException;
import org.jetbrains.annotations.Nullable;

/**
 * Work that completes before the drivers of a segment read their first row: the build of a hash step, the copy of a
 * block join step, or the input that other drivers produce. {@link SegmentScheduler} decides when it runs, on the
 * consumer of the segment.
 */
public interface SegmentPreparation {

    /**
     * Whether drivers do the work, which then runs beside other preparations. Any other work runs on the consumer, once
     * every preparation before it completed.
     */
    default boolean canOverlap() {
        return false;
    }

    /**
     * The memory the preparation takes at most in this execution under query memory limit {@code limit}, or -1 when it
     * cannot tell.
     */
    default long estimateBytes(long limit) {
        return -1;
    }

    /**
     * The drivers that work for a preparation that has begun and is not complete.
     */
    default int getBusyDriverCount() {
        return 0;
    }

    /**
     * The rows a completed preparation read itself, for EXPLAIN ANALYZE, or -1 for one that reads none or reads them
     * through a pipeline, which counts them.
     */
    default long getReadRowCount() {
        return -1;
    }

    /**
     * Whether this preparation has work to do in the open execution: false when a dynamic choice (such as
     * {@link EitherInput}) picked a branch that needs no preparation, so {@link SegmentScheduler} does not
     * treat it as sibling work.
     */
    default boolean isNeeded() {
        return true;
    }

    /**
     * Whether rows are certain to pass the step of the preparation, which may tell so before it completes: a later
     * preparation that runs meanwhile does no work that nothing reads.
     */
    default boolean isPassable() {
        return false;
    }

    /**
     * Appends every still-unbuilt {@link RuntimeFilter} produced inside this preparation's subtree to {@code out}.
     */
    default void collectUnbuiltProducedFilters(io.questdb.std.ObjList<RuntimeFilter> out) {
    }

    /**
     * Whether any still-unbuilt {@link RuntimeFilter} in {@code candidates} is consumed inside this preparation's
     * subtree. Prevents {@link SegmentScheduler} from overlapping this preparation with another unfinished preparation
     * in the same scheduler that produces its filter without blocking on filters produced inside this preparation itself.
     */
    default boolean hasUnreadyRuntimeFilter(io.questdb.std.ObjList<RuntimeFilter> candidates) {
        return false;
    }

    /**
     * Whether nothing else of the execution waits for what the preparation computes, so that its consumer may do any
     * other work while the preparation waits: a sub-query with several readers has the first one compute its rows, and
     * the others wait for that one.
     */
    default boolean isSelfContained() {
        return false;
    }

    /**
     * Has the preparation call {@code listener}, on any thread, once it becomes {@link #isPassable() passable}.
     */
    default void onPassable(Runnable listener) {
    }

    /**
     * Starts the preparation of an execution, forgetting the previous one's, once the input of the segment opened and
     * before its drivers do: opens what the preparation reads, as steps of {@code open}.
     */
    default void open(BatchOpen open) throws SqlException {
    }

    /**
     * Completes the preparation, and returns whether a row can pass its step. It may return with saved state after
     * registering a task wait, and the next call goes on. {@code host}: the execution the drivers belong to.
     */
    boolean prepare(Host host);

    /**
     * Upstream {@link DriverSegment} whose last finishing driver may directly hand off execution to the
     * downstream segment, or null when direct handoff is not supported.
     */
    default @Nullable DriverSegment getHandoffSegment() {
        return null;
    }

    /**
     * Finalizes preparation state on the last finishing driver of {@link #getHandoffSegment()} before
     * launching the downstream segment directly. Returns {@code true} if downstream drivers can start
     * immediately in parallel, or {@code false} to fall back to the owner path.
     */
    default boolean finishForDirectHandoff() {
        return false;
    }

    /**
     * Lets go of what the preparation of the execution holds, which it may have let go of already.
     */
    default @Nullable Throwable release(@Nullable Throwable failure) {
        return failure;
    }

    /**
     * Stops a preparation that has begun and that nothing reads. The release waits for its drivers and tasks.
     */
    default void stop() {
    }

    /**
     * The execution that rows belong to, as their preparations see it before its drivers read them.
     */
    interface Host {
        /**
         * Whether the drivers read every row there is, whatever they find in the first ones, and nothing keeps the
         * execution from preparing rows before it needs them.
         */
        boolean canPrepareAhead();

        int getActiveDriverCount();

        /**
         * The latest designated timestamp that a row of the drivers' open input can have, {@link Long#MIN_VALUE} for
         * an input without rows, or {@link Long#MAX_VALUE} when unknown.
         */
        default long getDriverMaxTimestamp() {
            final MorselScan scan = getDriverScan();
            return scan != null ? scan.getMaxTimestamp() : Long.MAX_VALUE;
        }

        /**
         * The open scan that the drivers read, or null when they read none.
         */
        @Nullable MorselScan getDriverScan();

        /**
         * Has one driver alone read the rows, as they cannot be shared.
         */
        void useOneDriver();

        /**
         * The rows are one morsel, so an execution that reads no others runs on the consumer alone.
         */
        void useOwner();
    }
}
