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


package io.questdb.griffin;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunction;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.constants.TimestampConstant;
import io.questdb.griffin.model.RuntimeIntervalModel;
import io.questdb.griffin.model.RuntimeIntervalModelBuilder;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.std.Interval;
import io.questdb.std.LongList;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;

/**
 * The timestamp intervals a scan predicate implies, computed from the bound plan without instantiating any function.
 * Access path planning records static intervals on the scan, from which codegen builds the {@link RuntimeIntervalModel};
 * codegen extracts intervals that runtime values bound from the same predicate again, with the functions of those values.
 */
public final class IntervalAnalysis implements Mutable {
    private final PlaceholderBounds bounds = new PlaceholderBounds();
    private final IntervalExtractor extractor;
    private BoundExpression residual;

    public IntervalAnalysis(CairoConfiguration configuration) {
        extractor = new IntervalExtractor(configuration);
    }

    /**
     * Whether the intervals read at most one partition of a table partitioned by {@code partitionBy}.
     */
    public boolean allIntervalsHitOnePartition(int partitionBy) {
        final RuntimeIntervalModelBuilder intervals = extractor.getIntervals();
        return RuntimeIntervalModel.allIntervalsHitOnePartition(ColumnType.getTimestampDriver(extractor.getTimestampType()), partitionBy,
                intervals.getStaticIntervals(), intervals.isStatic());
    }

    /**
     * Analyses the predicate over the designated timestamp; raises the error extraction raises for the predicate.
     *
     * @param hasParquetPartitions whether the table has Parquet partitions, whose pages a long list of timestamps reads
     *                             many times
     * @param depth                the generation depth of the scan's query level, which caps sub-query bound speculation
     */
    public void analyse(BoundExpression predicate, int timestampColumnId, int timestampType, boolean hasParquetPartitions, int depth,
                        BoundExpressionRewriter rewriter) throws SqlException {
        analyse(predicate, timestampColumnId, timestampType, hasParquetPartitions, depth, rewriter, false);
    }

    public void analyse(BoundExpression predicate, int timestampColumnId, int timestampType, boolean hasParquetPartitions, int depth,
                        BoundExpressionRewriter rewriter, boolean isBatch) throws SqlException {
        bounds.clear();
        residual = extractor.analyse(predicate, timestampColumnId, timestampType, hasParquetPartitions, depth, bounds, rewriter, isBatch);
    }

    @Override
    public void clear() {
        bounds.clear();
        residual = null;
        extractor.clear();
    }

    /**
     * Adds to the empty {@code target} the intervals known before execution that bound the analysed ones, see
     * {@link RuntimeIntervalModelBuilder#copyStaticBounds}.
     */
    public void copyStaticBounds(LongList target) {
        extractor.getIntervals().copyStaticBounds(target);
    }

    /**
     * How a scan reads its partitions through the intervals, see {@link IntervalExtractor#getIntervalScan()}.
     */
    public ScanPlan.IntervalScan getIntervalScan() {
        return extractor.getIntervalScan();
    }

    /**
     * The conjuncts of the analysed predicate the intervals do not implement, null when they implement all.
     */
    public BoundExpression getResidual() {
        return residual;
    }

    /**
     * The static intervals as sorted [lo, hi] pairs; valid only when {@link #isStatic()}.
     */
    public LongList getStaticIntervals() {
        return extractor.getIntervals().getStaticIntervals();
    }

    /**
     * The type of the designated timestamp the last analysis read.
     */
    public int getTimestampType() {
        return extractor.getTimestampType();
    }

    /**
     * Whether the predicate constrains the timestamp at all; codegen builds no interval model otherwise.
     */
    public boolean hasIntervalFilters() {
        return extractor.getIntervals().hasIntervalFilters();
    }

    /**
     * Whether the intervals read {@code conjunct}, a conjunct of the analysed predicate: they implement it, or narrow
     * the rows by it while the residual keeps it, see {@link IntervalExtractor#isIntervalBound}.
     */
    public boolean isIntervalBound(BoundExpression conjunct) {
        return extractor.isIntervalBound(conjunct);
    }

    /**
     * Whether the intervals are an empty set, so the scan reads no row.
     */
    public boolean isIntrinsicFalse() {
        return extractor.isIntrinsicFalse();
    }

    /**
     * Whether the intervals are known before execution: no bind variable, runtime function or sub-query bounds them.
     */
    public boolean isStatic() {
        return extractor.getIntervals().isStatic();
    }

    /**
     * Whether the intervals are known before execution and each is a single timestamp.
     */
    public boolean isStaticPoints() {
        return extractor.getIntervals().isStaticPoints();
    }

    /**
     * Narrows the intervals to the static intervals of a window join master expanded by the window, as the scan of
     * the slave does.
     */
    public void merge(LongList masterIntervals, long lo, long hi) {
        extractor.merge(masterIntervals, lo, hi);
    }

    /**
     * Starts an analysis that constrains nothing, for a scan without a predicate over the designated timestamp.
     */
    public void of(int timestampType) {
        residual = null;
        extractor.of(timestampType);
    }

    /**
     * Intersects the timestamp range the execution context imposes on the table, see
     * {@link SqlExecutionContext#overrideWhereIntervals}.
     */
    public void override(TableToken tableToken, SqlExecutionContext executionContext) {
        extractor.override(tableToken, executionContext);
    }

    /**
     * Stands in for each runtime bound with a distinct inert function, since the builder tracks bound ownership by
     * identity, and resolves monotonic operands through the timestamp arguments the binder records on them, see
     * {@link FunctionExpression#getTimestampArgumentIndex}, and the inversions their factories declare.
     */
    private static final class PlaceholderBounds implements IntervalBoundSource {
        private final MonotonicTimestampFunctionFactory.ConstantArguments arguments = new MonotonicTimestampFunctionFactory.ConstantArguments();
        private final ObjList<Function> placeholders = new ObjList<>();
        private int placeholderCount;

        @Override
        public Function instantiate(BoundExpression expression, OutputSchema input, SqlExecutionContext executionContext) {
            return placeholder();
        }

        @Override
        public Function instantiateTimestampCursor(CursorExpression cursor, OutputSchema input, SqlExecutionContext executionContext) {
            return placeholder();
        }

        @Override
        public int invertMonotonic(BoundExpression operand, Function head, Interval io) throws SqlException {
            int soundness = MonotonicTimestampFunction.EXACT;
            BoundExpression layer = LogicalPlans.skipIdentities(operand);
            int index;
            while ((index = timestampArgumentIndex(layer)) >= 0) {
                final FunctionExpression call = (FunctionExpression) layer;
                final BoundExpression argument = LogicalPlans.skipIdentities(call.argumentAt(index));
                final int grade = MonotonicTimestampFunctionFactory.of(call).invertTimestampInterval(call, io, timestampArgumentIndex(argument) >= 0, arguments);
                if (grade == MonotonicTimestampFunction.NONE) {
                    return grade;
                }
                soundness = Math.min(soundness, grade);
                if (io.getLo() > io.getHi()) {
                    break;
                }
                layer = argument;
            }
            return soundness;
        }

        @Override
        public int monotonicColumnId(BoundExpression operand, Function head) throws SqlException {
            BoundExpression layer = operand;
            int index;
            while ((index = timestampArgumentIndex(layer)) >= 0) {
                layer = ((FunctionExpression) layer).argumentAt(index);
            }
            return layer instanceof ColumnExpression column && ColumnType.isTimestamp(column.getDataType()) ? column.getColumnId() : -1;
        }

        @Override
        public Function newMonotonicInverter(Function head, Function lo, short loAdjustment, long loValue, Function hi, short hiAdjustment,
                                             long hiValue, boolean isBetween, boolean isNullBoundMatching, TimestampDriver timestampDriver) {
            return placeholder();
        }

        @Override
        public Function parkDeclinedBound(BoundExpression bound, OutputSchema input, Function function) {
            return function;
        }

        @Override
        public void publishScalarBound(BoundExpression bound, OutputSchema input, Function function) {
        }

        private void clear() {
            if (placeholders.size() > OutputSchema.MAX_RETAINED_CAPACITY) {
                placeholders.restoreInitialCapacity();
            }
            placeholderCount = 0;
        }

        private Function placeholder() {
            if (placeholderCount == placeholders.size()) {
                placeholders.add(new TimestampConstant(Numbers.LONG_NULL, ColumnType.TIMESTAMP_MICRO));
            }
            return placeholders.getQuick(placeholderCount++);
        }

        private static int timestampArgumentIndex(BoundExpression expression) {
            return expression instanceof FunctionExpression call ? call.getTimestampArgumentIndex() : -1;
        }
    }
}
