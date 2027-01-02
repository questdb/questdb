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

package io.questdb.griffin.batch.agg;

import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.plan.BatchAggregatePlanner;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.groupby.TimestampSamplerFactory;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.CommonUtils;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.batch.plan.BatchAggregatePlanner.gridFunction;
import static io.questdb.griffin.batch.plan.BatchAggregatePlanner.utcBound;

/**
 * The buckets of a SAMPLE BY as its plan describes them. Each execution builds the functions of the TIME ZONE, OFFSET,
 * FROM and TO of their grid anew.
 */
public final class SampleBySpec {
    private final boolean canPeekScanOrigin;
    private final @Nullable Handle<FirstObservation> first;
    private final SampleByPlan plan;
    private final int timestampIndex;
    private final int timestampType;

    /**
     * The buckets that {@code plan} has for the timestamps in column {@code timestampIndex} of its rows, of
     * {@code timestampType}. {@code first}: the handle of the first observation, which the drivers of a segment share when
     * it anchors their grid, or null. {@code canPeekScanOrigin}: whether the segment may seed {@code first} directly from
     * the scan's first timestamp without scanning rows.
     */
    public SampleBySpec(SampleByPlan plan, int timestampIndex, int timestampType, @Nullable Handle<FirstObservation> first, boolean canPeekScanOrigin) {
        assert !canPeekScanOrigin || first != null;
        this.plan = plan;
        this.timestampIndex = timestampIndex;
        this.timestampType = timestampType;
        this.first = first;
        this.canPeekScanOrigin = canPeekScanOrigin;
    }

    /**
     * Whether a function of the grid of {@code plan} can wait for WAL progress as the grid opens.
     */
    static boolean isGridWaiting(SampleByPlan plan) {
        return BatchAggregatePlanner.isGridWaiting(plan.getTimezone(), plan.getOffset(), plan.getFrom(), readsTo(plan) ? plan.getTo() : null);
    }

    /**
     * The grid of {@code plan} over timestamps of {@code timestampType}, which the caller owns.
     */
    static SampleByGrid newGrid(SampleByPlan plan, int timestampType, ExecutionScope scope) throws SqlException {
        final FunctionInstantiator instantiator = scope.getFunctionInstantiator();
        final SqlExecutionContext context = scope.getExecutionContext();
        final boolean isInterpolated = plan.isLinearFill();
        final OutputSchema input = plan.getChild().getOutput();
        final TimestampDriver timestampDriver = ColumnType.getTimestampDriver(timestampType);
        // the grid takes them; none of them reads a column of the input
        final ObjList<Function> temporal = new ObjList<>(4);
        try {
            final boolean isGridWaiting = isGridWaiting(plan);
            final Function timezone = gridFunction(plan.getTimezone(), StrConstant.NULL, ColumnType.STRING, input, null, temporal, isGridWaiting,
                    instantiator, context);
            final Function offset = gridFunction(plan.getOffset(), StrConstant.NULL, ColumnType.STRING, input, null, temporal, isGridWaiting,
                    instantiator, context);
            Function from = gridFunction(plan.getFrom(), timestampDriver.getTimestampConstantNull(), timestampType, input, null, temporal, isGridWaiting,
                    instantiator, context);
            if (!isInterpolated && plan.getTimezone() != null && from != timestampDriver.getTimestampConstantNull() && CommonUtils.isSubDayUnit(plan.getPeriodUnit())) {
                from = utcBound(plan, from, timezone, timestampDriver, timestampType, input, null, temporal, isGridWaiting, instantiator, context);
            }
            Function to = timestampDriver.getTimestampConstantNull();
            if (readsTo(plan)) {
                to = gridFunction(plan.getTo(), to, timestampType, input, null, temporal, isGridWaiting, instantiator, context);
                if (plan.getTimezone() != null && CommonUtils.isSubDayUnit(plan.getPeriodUnit())) {
                    to = utcBound(plan, to, timezone, timestampDriver, timestampType, input, null, temporal, isGridWaiting, instantiator, context);
                }
            }
            return new SampleByGrid(timestampType,
                    TimestampSamplerFactory.getInstance(timestampDriver, plan.getStride(), plan.getPeriodUnit(), plan.getPeriodUnitPosition()),
                    plan.getStride(), plan.getPeriodUnit(), timezone, plan.getTimezonePosition(), offset, plan.getOffsetPosition(), from, to, temporal,
                    isInterpolated);
        } catch (Throwable th) {
            Misc.freeObjList(temporal, th);
            throw th;
        }
    }

    public static boolean readsTo(SampleByPlan plan) {
        return !plan.isFillNone() && !plan.isLinearFill() && plan.getTo() != null;
    }

    boolean canPeekScanOrigin() {
        return canPeekScanOrigin;
    }

    @Nullable Handle<FirstObservation> getFirstObservationHandle() {
        return first;
    }

    int getTimestampIndex() {
        return timestampIndex;
    }

    int getTimestampType() {
        return timestampType;
    }

    /**
     * The buckets of the rows of one driver, which the caller owns.
     */
    SampleByBuckets newBuckets(ExecutionScope scope) throws SqlException {
        final BatchTestHooks.CompileObserver observer = scope.getExecutionContext().getCairoEngine().getBatchTestHooks().getCompileObserver();
        if (observer != null) {
            observer.onSampleByBucket();
        }
        final SampleByGrid grid = newGrid(plan, timestampType, scope);
        try {
            return new SampleByBuckets(grid, timestampIndex, timestampType, plan.isLinearFill(), !plan.isFillNone() || plan.isFillInput(), isGridWaiting(plan),
                    first != null ? scope.shared(first, FirstObservation::new) : null, scope.getMemory());
        } catch (Throwable th) {
            Misc.free(grid, th);
            throw th;
        }
    }
}
