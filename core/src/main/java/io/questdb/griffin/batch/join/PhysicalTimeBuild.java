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

package io.questdb.griffin.batch.join;

import io.questdb.std.QuietCloseable;
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.SegmentScheduler;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalNode;
import io.questdb.griffin.batch.plan.PhysicalPipeline;
import io.questdb.griffin.batch.plan.PipelineGraph;
import io.questdb.griffin.batch.plan.Subplan;
import io.questdb.cairo.ColumnType;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.std.datetime.nanotime.Nanos;
import org.jetbrains.annotations.Nullable;

/**
 * The description of a {@link TimeBuild}: the rows that it collects, and the drivers of theirs that do.
 * Each execution puts the build in its scope under {@link #getHandle()}, where the drivers of the join find it.
 */
public final class PhysicalTimeBuild extends PhysicalNode<QuietCloseable> {
    private final @Nullable Bound bound;
    private final Handle<TimeBuild> handle = new Handle<>("time build");
    private final PhysicalPipeline input;
    private final TimeRight right;
    private final @Nullable Handle<DriverSegment> segment;
    private final @Nullable WindowJoinLayout window;

    /**
     * The build of the rows of {@code input}, which {@code right} describes, by the drivers of its last segment, unless
     * one driver puts them out. {@code window}: the WINDOW JOIN that reads them, or null for another join. {@code bound}:
     * the last of the rows that can match, or null when any can. Takes {@code input}.
     */
    public PhysicalTimeBuild(Subplan input, TimeRight right, @Nullable WindowJoinLayout window, @Nullable Bound bound) {
        this.bound = bound;
        this.input = input.pipeline();
        this.segment = input.localBuild() != null ? input.localBuild().getHandle() : null;
        this.right = right;
        this.window = window;
    }

    /**
     * Adds the pipelines that fill the build to {@code graph}, where pipeline {@code reader} reads the build.
     */
    public void addTo(PipelineGraph graph, int reader) {
        input.addTo(graph, reader);
    }

    /**
     * What EXPLAIN shows of the build: its label over the rows it collects.
     */
    ExplainNode explain() {
        final ExplainNode built = input.explain();
        if (segment != null) {
            built.joinSegment();
        }
        return explainOver(built, null).startSegment();
    }

    @Override
    protected void freeOwned() {
        Misc.free(input);
    }

    @Override
    protected TimeBuild build(ExecutionScope scope, int driver) throws SqlException {
        final BatchPipeline rows = input.instantiate(scope);
        TimeRows timeRows = null;
        TimeBuild build = null;
        try {
            final DriverSegment drivers = segment != null ? scope.get(segment) : null;
            timeRows = TimeRows.of(right, window, drivers != null ? drivers.getDriverCount() : 1, scope);
            build = new TimeBuild(rows, drivers, timeRows, bound);
            timeRows = null;
            scope.put(handle, build);
            return build;
        } catch (Throwable th) {
            if (build != null) {
                Misc.free(build, th);
            } else {
                Misc.free(timeRows, th);
                Misc.free(rows, th);
            }
            throw th;
        }
    }

    Handle<TimeBuild> getHandle() {
        return handle;
    }

    /**
     * Whether several drivers collect the rows.
     */
    public boolean isParallel() {
        return segment != null;
    }

    public void schedule(ExecutionScope scope, SegmentScheduler scheduler, int step) {
        scheduler.add(scope.get(handle), step);
    }

    /**
     * How late a right row that matches a left one can be, where both the scan of the left rows and the right rows are in
     * time order: {@code lead} after it, in the unit of {@code leftType}, the type of the left timestamp. {@code rightType}:
     * that of the right one.
     */
    public record Bound(long lead, int leftType, int rightType) {

        /**
         * The last time, in the unit of the right side, that can match when {@code leftTime} is the last one of the left side,
         * or the greatest long when that leaves no bound.
         */
        long last(long leftTime) {
            final long last = leftTime + lead;
            if (leftTime == Long.MAX_VALUE || ((leftTime ^ last) & (lead ^ last)) < 0) {
                return Long.MAX_VALUE;
            }
            if (leftType == rightType) {
                return last;
            }
            if (ColumnType.isTimestampMicro(rightType)) {
                return Math.floorDiv(last, Nanos.MICRO_NANOS);
            }
            return last <= Long.MAX_VALUE / Nanos.MICRO_NANOS ? Math.max(last, Long.MIN_VALUE / Nanos.MICRO_NANOS) * Nanos.MICRO_NANOS : Long.MAX_VALUE;
        }
    }
}
