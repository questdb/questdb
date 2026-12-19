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
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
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

import static io.questdb.griffin.batch.BatchAggregatePlanner.gridFunction;
import static io.questdb.griffin.batch.BatchAggregatePlanner.utcBound;

/**
 * The description of the {@link BatchSampleByBucket} of a SAMPLE BY over rows of {@code base}: the plan's grid, which
 * each execution builds the functions of its TIME ZONE, OFFSET, FROM and TO for again. The stage of each driver joins
 * the list the execution holds under {@code buckets}, in driver order: the fill over a SAMPLE BY reads the grid of the
 * one stage of its execution, and the preparation of a segment's first observation anchors the grid of each driver's
 * stage.
 */
final class SampleByBucketDescriptor extends OperatorDescriptor<BatchSampleByBucket> {
    private final RecordMetadata base;
    private final Handle<ObjList<BatchSampleByBucket>> buckets;
    private final boolean hasInputBuckets;
    private final SampleByPlan plan;
    private final int timestampIndex;

    /**
     * {@code hasInputBuckets}: the input rows carry their buckets, which the partial aggregates of the drivers of a
     * segment appended, see {@link BatchSampleByBucket}. {@code buckets}: the list of the stages of the execution's
     * drivers, which the copies of the stage of each driver of a segment share.
     */
    SampleByBucketDescriptor(SampleByPlan plan, RecordMetadata base, int timestampIndex, boolean hasInputBuckets,
                             Handle<ObjList<BatchSampleByBucket>> buckets) {
        super(BatchSampleByBucket.TRAITS);
        this.plan = plan;
        this.base = base;
        this.timestampIndex = timestampIndex;
        this.hasInputBuckets = hasInputBuckets;
        this.buckets = buckets;
    }

    Handle<ObjList<BatchSampleByBucket>> getBuckets() {
        return buckets;
    }

    static boolean readsTo(SampleByPlan plan) {
        return !plan.isFillNone() && !plan.isLinearFill() && plan.getTo() != null;
    }

    @Override
    BatchSampleByBucket build(ExecutionScope scope, int driver) throws SqlException {
        final FunctionInstantiator instantiator = scope.getFunctionInstantiator();
        final SqlExecutionContext context = scope.getExecutionContext();
        final BatchTestHooks.CompileObserver observer = context.getCairoEngine().getBatchTestHooks().getCompileObserver();
        if (observer != null) {
            observer.onSampleByBucket(hasInputBuckets);
        }
        final boolean isInterpolated = plan.isLinearFill();
        final OutputSchema input = plan.getChild().getOutput();
        final int timestampType = base.getColumnType(timestampIndex);
        final TimestampDriver timestampDriver = ColumnType.getTimestampDriver(timestampType);
        // what the build still owns, which the bucket takes
        ObjList<Function> temporal = new ObjList<>(4);
        try {
            final boolean hasTo = readsTo(plan);
            final boolean isGridWaiting = BatchAggregatePlanner.isGridWaiting(plan.getTimezone(), plan.getOffset(), plan.getFrom(), hasTo ? plan.getTo() : null);
            final Function timezone = gridFunction(plan.getTimezone(), StrConstant.NULL, ColumnType.STRING, input, base, temporal, isGridWaiting,
                    instantiator, context);
            final Function offset = gridFunction(plan.getOffset(), StrConstant.NULL, ColumnType.STRING, input, base, temporal, isGridWaiting,
                    instantiator, context);
            Function from = gridFunction(plan.getFrom(), timestampDriver.getTimestampConstantNull(), timestampType, input, base, temporal, isGridWaiting,
                    instantiator, context);
            if (!isInterpolated && plan.getTimezone() != null && from != timestampDriver.getTimestampConstantNull() && CommonUtils.isSubDayUnit(plan.getPeriodUnit())) {
                from = utcBound(plan, from, timezone, timestampDriver, timestampType, input, base, temporal, isGridWaiting, instantiator, context);
            }
            Function to = timestampDriver.getTimestampConstantNull();
            if (hasTo) {
                to = gridFunction(plan.getTo(), to, timestampType, input, base, temporal, isGridWaiting, instantiator, context);
                if (plan.getTimezone() != null && CommonUtils.isSubDayUnit(plan.getPeriodUnit())) {
                    to = utcBound(plan, to, timezone, timestampDriver, timestampType, input, base, temporal, isGridWaiting, instantiator, context);
                }
            }
            final BatchSampleByBucket bucket = new BatchSampleByBucket(base.getColumnCount(), timestampIndex, timestampType,
                    TimestampSamplerFactory.getInstance(timestampDriver, plan.getStride(), plan.getPeriodUnit(), plan.getPeriodUnitPosition()),
                    plan.getPeriodUnit(), timezone, plan.getTimezonePosition(), offset, plan.getOffsetPosition(), from, to, temporal,
                    isInterpolated, hasInputBuckets, isGridWaiting, hasInputBuckets && BatchAggregatePlanner.streamsSampleStates(plan));
            temporal = null;
            try {
                scope.shareByDriver(buckets, driver, bucket);
            } catch (Throwable th) {
                Misc.free(bucket, th);
                throw th;
            }
            return bucket;
        } catch (Throwable th) {
            Misc.freeObjList(temporal, th);
            throw th;
        }
    }

    /**
     * The stage of the one driver of the execution of {@code scope} that {@code buckets} names, which a fill reads the
     * grid of.
     */
    static BatchSampleByBucket single(ExecutionScope scope, Handle<ObjList<BatchSampleByBucket>> buckets) {
        final ObjList<BatchSampleByBucket> stages = scope.get(buckets);
        assert stages.size() == 1;
        return stages.getQuick(0);
    }
}
