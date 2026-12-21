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

package io.questdb.griffin.model;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TimestampDriver;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Widens an outer timestamp interval model to {@code [minLo, Long.MAX_VALUE]} (or empty when the
 * outer intervals are empty) so a {@code LATEST ON} backward scan can stop at {@code minLo}
 * without skipping rows newer than an upper bound. Optionally intersects with a base interval
 * model already present on the {@code LATEST ON} table scan.
 */
public final class LowerBoundRuntimeIntervalModel implements RuntimeIntrinsicIntervalModel {
    private static final Log LOG = LogFactory.getLog(LowerBoundRuntimeIntervalModel.class);
    private final @Nullable RuntimeIntrinsicIntervalModel baseModel;
    private final RuntimeIntrinsicIntervalModel lowerBoundSource;
    private final int partitionBy;
    private final TimestampDriver timestampDriver;
    private SqlExecutionContext intervalPlanContext;
    private long intervalPlanGeneration;
    private LongList outIntervals;

    public LowerBoundRuntimeIntervalModel(
            @NotNull RuntimeIntrinsicIntervalModel lowerBoundSource,
            @Nullable RuntimeIntrinsicIntervalModel baseModel,
            int partitionBy
    ) {
        this.lowerBoundSource = lowerBoundSource;
        this.baseModel = baseModel;
        this.timestampDriver = lowerBoundSource.getTimestampDriver();
        this.partitionBy = partitionBy;
    }

    @Override
    public boolean allIntervalsHitOnePartition() {
        return !PartitionBy.isPartitioned(partitionBy)
                || (baseModel != null && baseModel.allIntervalsHitOnePartition());
    }

    @Override
    public LongList calculateIntervals(SqlExecutionContext sqlExecutionContext) throws SqlException {
        final long currentIntervalPlanGeneration = sqlExecutionContext.getIntervalPlanGeneration();
        intervalPlanContext = null;
        intervalPlanGeneration = 0;
        if (outIntervals == null) {
            outIntervals = new LongList();
        } else {
            outIntervals.clear();
        }

        // Advisory lower-bound source may widen a TIMESTAMP_MICRO/DATE bound onto TIMESTAMP_NS;
        // if that conversion overflows at runtime, fall back to the un-narrowed base scan so the
        // retained outer WHERE filter handles short-circuiting and errors with exact semantics.
        LongList srcIntervals;
        try {
            srcIntervals = lowerBoundSource.calculateIntervals(sqlExecutionContext);
        } catch (ImplicitCastException ignored) {
            srcIntervals = null;
        } finally {
            lowerBoundSource.clearIntervalPlanState();
        }
        if (srcIntervals == null) {
            if (baseModel != null) {
                try {
                    outIntervals.add(baseModel.calculateIntervals(sqlExecutionContext));
                } finally {
                    baseModel.clearIntervalPlanState();
                }
            } else {
                outIntervals.add(Numbers.LONG_NULL, Long.MAX_VALUE);
            }
        } else if (srcIntervals.size() > 0) {
            final long minLo = srcIntervals.getQuick(0);
            if (baseModel != null) {
                final LongList baseIntervals;
                try {
                    baseIntervals = baseModel.calculateIntervals(sqlExecutionContext);
                } finally {
                    baseModel.clearIntervalPlanState();
                }
                if (baseIntervals.size() > 0) {
                    outIntervals.add(baseIntervals);
                    if (minLo > Numbers.LONG_NULL) {
                        final int divider = outIntervals.size();
                        outIntervals.add(minLo, Long.MAX_VALUE);
                        IntervalUtils.intersectInPlace(outIntervals, divider);
                    }
                }
            } else {
                outIntervals.add(minLo, Long.MAX_VALUE);
            }
        }

        if (currentIntervalPlanGeneration < 0) {
            intervalPlanContext = sqlExecutionContext;
            intervalPlanGeneration = -currentIntervalPlanGeneration;
        }
        return outIntervals;
    }

    @Override
    public void clearIntervalPlanState() {
        intervalPlanContext = null;
        intervalPlanGeneration = 0;
    }

    @Override
    public void close() {
        clearIntervalPlanState();
        Throwable failure = Misc.freeBestEffort(null, lowerBoundSource);
        failure = Misc.freeBestEffort(failure, baseModel);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public TimestampDriver getTimestampDriver() {
        return timestampDriver;
    }

    @Override
    public boolean isLegacyStableWithinExecution() {
        return lowerBoundSource.isLegacyStableWithinExecution()
                && (baseModel == null || baseModel.isLegacyStableWithinExecution());
    }

    @Override
    public boolean isNonDeterministic() {
        return lowerBoundSource.isNonDeterministic() || (baseModel != null && baseModel.isNonDeterministic());
    }

    @Override
    public boolean isStatic() {
        return false;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.val('[');
        final SqlExecutionContext executionContext = sink.getExecutionContext();
        try {
            final LongList planIntervals = intervalPlanContext == executionContext
                    && intervalPlanGeneration != 0
                    && intervalPlanGeneration == executionContext.getIntervalPlanGeneration()
                    ? outIntervals
                    : calculateIntervals(executionContext);
            for (int i = 0, n = planIntervals.size(); i < n; i += 2) {
                if (i > 0) {
                    sink.val(',');
                }
                sink.val("(\"");
                RuntimeIntervalModel.valTs(sink, timestampDriver, planIntervals.getQuick(i));
                sink.val("\",\"");
                RuntimeIntervalModel.valTs(sink, timestampDriver, planIntervals.getQuick(i + 1));
                sink.val("\")");
            }
        } catch (SqlException e) {
            LOG.error().$("Can't calculate intervals: ").$safe(e.getFlyweightMessage()).$();
        } finally {
            intervalPlanContext = null;
            intervalPlanGeneration = 0;
        }
        sink.val(']');
    }
}
