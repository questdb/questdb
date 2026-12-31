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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.ScalarSubQueryTimestampFunction;
import io.questdb.griffin.engine.functions.ScalarSubQueryUtils;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.model.IntervalUtils.STATIC_LONGS_PER_DYNAMIC_INTERVAL;

public class RuntimeIntervalModel implements RuntimeIntrinsicIntervalModel {
    private static final Log LOG = LogFactory.getLog(RuntimeIntervalModel.class);
    private final ComparedInstant comparedInstant = new ComparedInstant();
    private final @Nullable CairoConfiguration configuration;
    private final ObjList<Function> dynamicRangeList;
    // Parse positions of cursor functions and interval text, in encounter order: a cursor scalar
    // function reports a multi-row error at its position, and text one that spells no interval.
    private final IntList functionPositions;
    private final @Nullable IntervalExpr intervalExpr;
    // These 2 are incoming model
    private final LongList intervals;
    private final int partitionBy;
    private final StringSink sink = new StringSink();
    private final TimestampDriver timestampDriver;
    // the first and the last value not before and not after the dynamic bound read last, see readDynamicBoundAtPosition()
    long dynamicCeil;
    long dynamicFloor;
    private SqlExecutionContext intervalPlanContext;
    private long intervalPlanGeneration;
    private boolean isClosed;
    // This used to assemble the result
    private LongList outIntervals;

    public RuntimeIntervalModel(TimestampDriver timestampDriver, int partitionBy, LongList intervals) {
        this(timestampDriver, partitionBy, intervals, null, null);
    }

    public RuntimeIntervalModel(TimestampDriver timestampDriver, int partitionBy, LongList staticIntervals, ObjList<Function> dynamicRangeList) {
        this(timestampDriver, partitionBy, staticIntervals, dynamicRangeList, null);
    }

    public RuntimeIntervalModel(
            TimestampDriver timestampDriver,
            int partitionBy,
            LongList staticIntervals,
            ObjList<Function> dynamicRangeList,
            IntList functionPositions
    ) {
        this.configuration = null;
        this.intervals = staticIntervals;
        this.functionPositions = functionPositions;
        this.dynamicRangeList = dynamicRangeList;
        this.intervalExpr = null;
        this.timestampDriver = timestampDriver;
        this.partitionBy = partitionBy;
    }

    RuntimeIntervalModel(
            TimestampDriver timestampDriver,
            int partitionBy,
            IntervalExpr intervalExpr,
            @Nullable CairoConfiguration configuration
    ) {
        this.configuration = configuration;
        this.intervals = null;
        this.functionPositions = null;
        this.dynamicRangeList = null;
        this.intervalExpr = intervalExpr;
        this.timestampDriver = timestampDriver;
        this.partitionBy = partitionBy;
    }

    /**
     * Whether a model with these intervals reads at most one partition; a model with dynamic intervals never claims it.
     */
    public static boolean allIntervalsHitOnePartition(TimestampDriver timestampDriver, int partitionBy, LongList intervals, boolean isStatic) {
        if (!PartitionBy.isPartitioned(partitionBy)) {
            return true;
        }
        if (!isStatic) {
            return false;
        }
        return allIntervalsHitOnePartition(timestampDriver, partitionBy, intervals, intervals.size());
    }

    /**
     * Whether the sorted, non-overlapping static upper bound in {@code upperBound[0..limit)} reads at most one
     * partition. Returns {@code false} when {@code upperBound} is null (no static upper bound).
     */
    public static boolean allIntervalsHitOnePartition(
            TimestampDriver timestampDriver,
            int partitionBy,
            @Nullable LongList upperBound,
            int limit
    ) {
        if (!PartitionBy.isPartitioned(partitionBy)) {
            return true;
        }
        if (upperBound == null) {
            return false;
        }
        if (limit == 0) {
            return true;
        }
        final TimestampDriver.TimestampFloorMethod floorMethod = timestampDriver.getPartitionFloorMethod(partitionBy);
        return floorMethod.floor(upperBound.getQuick(0)) == floorMethod.floor(upperBound.getQuick(limit - 1));
    }

    @Override
    public boolean allIntervalsHitOnePartition() {
        final LongList upperBound = getStaticUpperBoundIntervals();
        return allIntervalsHitOnePartition(
                timestampDriver,
                partitionBy,
                upperBound,
                upperBound != null ? staticUpperBoundLimit(upperBound) : 0
        );
    }

    @Override
    public LongList calculateIntervals(SqlExecutionContext sqlExecutionContext) throws SqlException {
        if (isStatic()) {
            return intervals;
        }

        final long currentIntervalPlanGeneration = sqlExecutionContext.getIntervalPlanGeneration();
        intervalPlanContext = null;
        intervalPlanGeneration = 0;
        if (outIntervals == null) {
            outIntervals = new LongList();
        } else {
            outIntervals.clear();
        }

        if (intervalExpr != null) {
            int oldIntervalType = sqlExecutionContext.getIntervalFunctionType();
            try {
                sqlExecutionContext.setIntervalFunctionType(IntervalUtils.getIntervalType(timestampDriver.getTimestampType()));
                intervalExpr.evaluate(this, outIntervals, sqlExecutionContext);
            } finally {
                sqlExecutionContext.setIntervalFunctionType(oldIntervalType);
                intervalExpr.cursorClosed();
            }
            if (currentIntervalPlanGeneration < 0) {
                intervalPlanContext = sqlExecutionContext;
                intervalPlanGeneration = -currentIntervalPlanGeneration;
            }
            return outIntervals;
        }

        // Copy static part
        int dynamicStart = intervals.size() - dynamicRangeList.size() * STATIC_LONGS_PER_DYNAMIC_INTERVAL;
        outIntervals.add(intervals, 0, dynamicStart);

        // Evaluate intervals involving functions
        int oldIntervalType = sqlExecutionContext.getIntervalFunctionType();
        try {
            sqlExecutionContext.setIntervalFunctionType(IntervalUtils.getIntervalType(timestampDriver.getTimestampType()));
            addEvaluateDynamicIntervals(outIntervals, sqlExecutionContext);
        } finally {
            sqlExecutionContext.setIntervalFunctionType(oldIntervalType);
            // outIntervals keeps the values that the dynamic functions produced, so calculateIntervals()
            // releases their cursor state right after it evaluates them
            for (int i = 0, n = dynamicRangeList.size(); i < n; i++) {
                final Function function = dynamicRangeList.getQuick(i);
                if (function != null) {
                    function.cursorClosed();
                }
            }
        }

        if (currentIntervalPlanGeneration < 0) {
            intervalPlanContext = sqlExecutionContext;
            intervalPlanGeneration = -currentIntervalPlanGeneration;
        }
        return outIntervals;
    }

    @Override
    public void close() {
        if (isClosed) {
            return;
        }
        isClosed = true;
        Throwable failure = Misc.freeObjListBestEffort(null, dynamicRangeList);
        if (intervalExpr != null) {
            failure = intervalExpr.closeBestEffort(failure);
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    public ObjList<Function> getDynamicRangeList() {
        return dynamicRangeList;
    }

    public LongList getStaticIntervals() {
        return intervals;
    }

    /**
     * Returns a sorted, non-overlapping static interval list that is a sound upper bound (superset)
     * of every interval {@link #calculateIntervals} can produce at runtime, or {@code null} when
     * no static upper bound exists. Callers must read only the prefix {@code [0, getStaticUpperBoundLimit())}.
     */
    public @Nullable LongList getStaticUpperBoundIntervals() {
        if (isStatic()) {
            return intervals;
        }
        if (intervalExpr != null) {
            if (intervalExpr instanceof IntervalExpr.AndExpr andExpr) {
                return andExpr.staticIntervals;
            }
            if (intervalExpr instanceof IntervalExpr.StaticIntervalsExpr staticExpr) {
                return staticExpr.intervals;
            }
            return null;
        }
        if (intervals == null) {
            return null;
        }
        final int dynamicStart = intervals.size() - dynamicRangeList.size() * STATIC_LONGS_PER_DYNAMIC_INTERVAL;
        if (dynamicStart <= 0) {
            return null;
        }
        for (int i = dynamicStart, n = intervals.size(); i < n; i += STATIC_LONGS_PER_DYNAMIC_INTERVAL) {
            if (IntervalUtils.getEncodedOperation(intervals, i) == IntervalOperation.UNION) {
                return null;
            }
        }
        return intervals;
    }

    /**
     * Returns the prefix length of {@link #getStaticUpperBoundIntervals()} to read, or {@code 0}
     * when no static upper bound exists (or when the static upper bound is the empty set).
     */
    public int getStaticUpperBoundLimit() {
        final LongList upperBound = getStaticUpperBoundIntervals();
        return upperBound != null ? staticUpperBoundLimit(upperBound) : 0;
    }

    @Override
    public TimestampDriver getTimestampDriver() {
        return timestampDriver;
    }

    // Static placeholders align encoded intervals with dynamic functions and contribute no
    // instability of their own. Classify only the functions stored in non-null slots.
    @Override
    public boolean isNonDeterministic() {
        if (isStatic()) {
            return false;
        }
        if (intervalExpr != null) {
            return intervalExpr.isNonDeterministic();
        }
        for (int i = 0, n = dynamicRangeList.size(); i < n; i++) {
            final Function function = dynamicRangeList.getQuick(i);
            if (function != null && function.isNonDeterministic()) {
                return true;
            }
        }
        return false;
    }

    @Override
    public boolean isStatic() {
        return intervalExpr == null && (dynamicRangeList == null || dynamicRangeList.size() == 0);
    }

    @Override
    public void toPlan(PlanSink sink) {
        if (intervalExpr != null || (intervals != null && intervals.size() > 0)) {
            sink.val('[');
            final SqlExecutionContext executionContext = sink.getExecutionContext();
            try {
                // EXPLAIN may reuse intervals calculated by its immediately preceding base-cursor open.
                // Context identity and generation prevent normal execution or another render from
                // publishing state that this render can consume.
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
                    valTs(sink, timestampDriver, planIntervals.getQuick(i));
                    sink.val("\",\"");
                    valTs(sink, timestampDriver, planIntervals.getQuick(i + 1));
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

    private static void mergePendingUnionRun(LongList outIntervals, int runStart) {
        if (outIntervals.size() == runStart) {
            // every union leaf in the run evaluated to the empty set
            return;
        }
        IntervalUtils.sortAndUnionInPlace(outIntervals, runStart);
        if (runStart > 0) {
            IntervalUtils.unionInPlace(outIntervals, runStart);
        }
    }

    private static void valTs(PlanSink sink, TimestampDriver driver, long l) {
        if (l == Numbers.LONG_NULL) {
            sink.val("MIN");
        } else if (l == Long.MAX_VALUE) {
            sink.val("MAX");
        } else {
            sink.valISODate(driver, l);
        }
    }

    private void addEvaluateDynamicIntervals(LongList outIntervals, SqlExecutionContext sqlExecutionContext) throws SqlException {
        int size = intervals.size();
        int dynamicStart = size - dynamicRangeList.size() * STATIC_LONGS_PER_DYNAMIC_INTERVAL;
        int positionIndex = 0;
        int dynamicIndex = 0;
        boolean firstFuncApplied = false;
        // Start index of a pending run of batched UNION leaves, or -1 when no run is open.
        int unionRunStart = -1;

        for (int i = dynamicStart; i < size; i += STATIC_LONGS_PER_DYNAMIC_INTERVAL) {
            Function dynamicFunction = dynamicRangeList.getQuick(dynamicIndex);
            dynamicIndex++;
            short operation = IntervalUtils.getEncodedOperation(intervals, i);
            boolean negated = operation > IntervalOperation.NEGATED_BORDERLINE;
            if (unionRunStart >= 0 && operation != IntervalOperation.UNION) {
                // A non-union operation is about to read the accumulated result: fold the pending
                // union run into it first, in one pass.
                mergePendingUnionRun(outIntervals, unionRunStart);
                unionRunStart = -1;
            }
            int divider = outIntervals.size();

            switch (dynamicFunction) {
                case null -> {
                    if (operation == IntervalOperation.INTERSECT_INTERVALS) {
                        // A static interval union uses one encoded slot per range. The first slot
                        // carries the range count so the evaluator can append the complete union
                        // before applying one atomic intersection with the preceding expression.
                        final int intervalCount = IntervalUtils.decodePeriod(intervals, i);
                        assert intervalCount > 0;
                        assert i + intervalCount * STATIC_LONGS_PER_DYNAMIC_INTERVAL <= size;
                        for (int k = 0; k < intervalCount; k++) {
                            final int intervalIndex = i + k * STATIC_LONGS_PER_DYNAMIC_INTERVAL;
                            outIntervals.add(
                                    IntervalUtils.decodeIntervalLo(intervals, intervalIndex),
                                    IntervalUtils.decodeIntervalHi(intervals, intervalIndex)
                            );
                        }
                        i += (intervalCount - 1) * STATIC_LONGS_PER_DYNAMIC_INTERVAL;
                        dynamicIndex += intervalCount - 1;
                    } else {
                        // copy 4 longs to output and apply the operation
                        outIntervals.add(intervals, i, i + STATIC_LONGS_PER_DYNAMIC_INTERVAL);
                        IntervalUtils.applyLastEncodedInterval(timestampDriver, outIntervals);
                    }
                }
                case CompiledTickExpression compiled -> {
                    // Compiled tick expression with date variables ($now, $today, etc.), which an interval search may
                    // share: re-evaluates it with the current "now" without changing it
                    compiled.evaluate(outIntervals, sqlExecutionContext.getNow(timestampDriver.getTimestampType()));
                    if (operation == IntervalOperation.SUBTRACT_INTERVALS) {
                        if (outIntervals.size() == divider) {
                            // Subtracting an empty range preserves the accumulated set.
                            negatedNothing(outIntervals, divider, firstFuncApplied);
                            continue;
                        }
                        IntervalUtils.invert(outIntervals, divider);
                    }
                }
                case TimestampMonotonicInverter inverter -> {
                    inverter.init(null, sqlExecutionContext);
                    inverter.evaluate(outIntervals);
                }
                default -> {
                    long lo = IntervalUtils.decodeIntervalLo(intervals, i);
                    long hi = IntervalUtils.decodeIntervalHi(intervals, i);
                    short adjustment = IntervalUtils.getEncodedAdjustment(intervals, i);
                    short dynamicHiLo = IntervalUtils.getEncodedDynamicIndicator(intervals, i);

                    dynamicFunction.init(null, sqlExecutionContext);
                    final int functionType = dynamicFunction.getType();

                    if (operation != IntervalOperation.INTERSECT_INTERVALS && operation != IntervalOperation.SUBTRACT_INTERVALS) {
                        readDynamicBound(dynamicFunction, functionType, sqlExecutionContext, positionIndex);
                        if (functionType == ColumnType.CURSOR) {
                            positionIndex++;
                        }
                        final long dynamicValue = dynamicFloor;
                        final long ceil = dynamicCeil;
                        final long floor = dynamicFloor;
                        long dynamicValue2 = 0;
                        if (dynamicHiLo == IntervalDynamicIndicator.IS_LO_SEPARATE_DYNAMIC) {
                            // Both ends of BETWEEN are dynamic and different values. Take the next dynamic point.
                            i += STATIC_LONGS_PER_DYNAMIC_INTERVAL;
                            dynamicFunction = dynamicRangeList.getQuick(dynamicIndex);
                            dynamicIndex++;
                            dynamicFunction.init(null, sqlExecutionContext);
                            final int functionType2 = dynamicFunction.getType();
                            readDynamicBound(dynamicFunction, functionType2, sqlExecutionContext, positionIndex);
                            if (functionType2 == ColumnType.CURSOR) {
                                positionIndex++;
                            }
                            dynamicValue2 = dynamicFloor;
                            lo = Math.min(ceil, dynamicCeil);
                            hi = Math.max(floor, dynamicFloor);
                        } else if (operation == IntervalOperation.INTERSECT_BETWEEN || operation == IntervalOperation.SUBTRACT_BETWEEN) {
                            // The static end of BETWEEN sits in lo and hi, rounded up and down; the dynamic
                            // end may lie on either side of it.
                            lo = Math.min(lo, ceil);
                            hi = Math.max(hi, floor);
                        } else {
                            if ((dynamicHiLo & IntervalDynamicIndicator.IS_HI_DYNAMIC) != 0) {
                                hi = (adjustment < 0 ? ceil : floor) + adjustment;
                            }
                            if ((dynamicHiLo & IntervalDynamicIndicator.IS_LO_DYNAMIC) != 0) {
                                lo = (adjustment > 0 ? floor : ceil) + adjustment;
                            }
                        }

                        if (dynamicValue == Numbers.LONG_NULL || dynamicValue2 == Numbers.LONG_NULL || lo > hi) {
                            // functions evaluated to null
                            if (operation == IntervalOperation.UNION) {
                                // A NULL/empty bound under UNION is the empty-set identity: it
                                // contributes no interval, so leave the accumulated union untouched
                                // and drop this disjunct. Unlike INTERSECT, a NULL union leaf must
                                // NOT collapse the whole set, or `ts = (empty sub) OR ts = x` would
                                // wrongly drop x's rows.
                                outIntervals.setPos(divider);
                                // The union expression still counts as applied: when every leaf of
                                // the run is empty its value is the empty set, and a following
                                // INTERSECT/SUBTRACT must combine with that empty result (yielding
                                // the empty set) instead of seeding the intervals as if it were
                                // the first expression.
                                firstFuncApplied = true;
                                continue;
                            }
                            if (!negated) {
                                // return an empty set if it's not negated, but publish any later
                                // shared scalar-subquery bounds so retained residual filters do not
                                // observe an unpublished holder on init()
                                outIntervals.clear();
                                initRemainingSharedBoundHolders(dynamicIndex, sqlExecutionContext);
                                return;
                            } else {
                                // or full set
                                negatedNothing(outIntervals, divider, firstFuncApplied);
                                continue;
                            }
                        }

                        if (adjustment > 0 && floor == Long.MAX_VALUE) {
                            // a strict bound just past the timestamp domain matches nothing;
                            // the adjustment would wrap around to Long.MIN_VALUE and select every row
                            if (!negated) {
                                outIntervals.clear();
                                initRemainingSharedBoundHolders(dynamicIndex, sqlExecutionContext);
                                return;
                            } else {
                                negatedNothing(outIntervals, divider, firstFuncApplied);
                                continue;
                            }
                        }

                        outIntervals.extendAndSet(divider + 1, hi);
                        outIntervals.setQuick(divider, lo);
                        if (divider == 0 && negated && operation != IntervalOperation.UNION) {
                            // Divider == 0 means it's the first interval applied
                            // Invert the interval, since it will not be applied negated to anything.
                            // UNION shares the negated encoding range but is not a subtraction: a
                            // union anchor must seed the interval verbatim, not its complement.
                            IntervalUtils.invert(outIntervals, divider);
                        }
                    } else {
                        if (ColumnType.isInterval(functionType)) {
                            // This is subtraction or intersection with an Interval (not a single timestamp)
                            final Interval interval = timestampDriver.fixInterval(dynamicFunction.getInterval(null), functionType);
                            applyInterval(outIntervals, interval);
                            if (operation == IntervalOperation.SUBTRACT_INTERVALS) {
                                IntervalUtils.invert(outIntervals, divider);
                            }
                        } else {
                            // Subtraction or intersection with text that spells intervals, read as the filter reads it,
                            // see IntervalSearch.parseIntervals(), which fails at the text's position as the filter does;
                            // NULL text matches no designated timestamp.
                            final CharSequence strInterval = dynamicFunction.getStrA(null);
                            final int position = getFunctionPosition(positionIndex++);
                            if (strInterval == null) {
                                if (operation == IntervalOperation.INTERSECT_INTERVALS) {
                                    outIntervals.clear();
                                    initRemainingSharedBoundHolders(dynamicIndex, sqlExecutionContext);
                                    return;
                                }
                                negatedNothing(outIntervals, divider, firstFuncApplied);
                                continue;
                            }
                            parseRuntimeIntervals(strInterval, position, sqlExecutionContext, outIntervals);
                            if (operation == IntervalOperation.SUBTRACT_INTERVALS) {
                                IntervalUtils.invert(outIntervals, divider);
                            }
                        }
                    }
                }
            }

            if (operation == IntervalOperation.UNION) {
                // Union leaves (OR-ed disjuncts, bracket expansion) are batched: each leaf appends
                // its intervals verbatim in SQL evaluation order (preserving deterministic errors
                // and side effects) and the whole run is merged once when it ends. D disjuncts
                // then cost one O(D log D) sort-and-coalesce instead of D incremental merges
                // against a growing accumulator costing O(D^2).
                if (unionRunStart < 0) {
                    unionRunStart = divider;
                }
            } else if (firstFuncApplied || divider > 0) {
                // Do not apply operation (intersection, subtraction).
                // If this is the first element and no pre-calculated static intervals exist.
                switch (operation) {
                    case IntervalOperation.INTERSECT, IntervalOperation.INTERSECT_BETWEEN,
                         IntervalOperation.INTERSECT_INTERVALS, IntervalOperation.SUBTRACT_INTERVALS ->
                            IntervalUtils.intersectInPlace(outIntervals, divider);
                    case IntervalOperation.SUBTRACT, IntervalOperation.SUBTRACT_BETWEEN ->
                            IntervalUtils.subtract(outIntervals, divider);
                    default ->
                            throw new UnsupportedOperationException("Interval operation " + operation + " is not supported");
                }
            }
            firstFuncApplied = true;
        }

        if (unionRunStart >= 0) {
            mergePendingUnionRun(outIntervals, unionRunStart);
        }
    }

    void applyInterval(LongList outIntervals, Interval interval) {
        IntervalUtils.encodeInterval(interval, IntervalOperation.INTERSECT, outIntervals);
        IntervalUtils.applyLastEncodedInterval(timestampDriver, outIntervals);
    }

    @Nullable CairoConfiguration getConfiguration(@Nullable SqlExecutionContext executionContext) {
        if (configuration != null) {
            return configuration;
        }
        if (executionContext != null && executionContext.getCairoEngine() != null) {
            return executionContext.getCairoEngine().getConfiguration();
        }
        return null;
    }

    private int getFunctionPosition(int positionIndex) {
        return functionPositions != null && positionIndex < functionPositions.size()
                ? functionPositions.getQuick(positionIndex)
                : 0;
    }

    private void initRemainingSharedBoundHolders(
            int fromDynamicIndex,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        for (int j = fromDynamicIndex, n = dynamicRangeList.size(); j < n; j++) {
            initFunctionSharedHolders(dynamicRangeList.getQuick(j), sqlExecutionContext);
        }
    }

    static void initFunctionSharedHolders(
            @Nullable Function fn,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        if (fn instanceof ScalarSubQueryTimestampFunction ssf && ssf.hasPublishHolder()) {
            ssf.init(null, sqlExecutionContext);
        } else if (fn instanceof TimestampMonotonicInverter inv) {
            inv.initSharedBoundHolders(sqlExecutionContext);
        }
    }

    boolean evaluateIntervalProducer(
            Function func,
            short operation,
            LongList outIntervals,
            int base,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        switch (func) {
            case CompiledTickExpression compiled -> {
                // Compiled tick expression with date variables ($now, $today, etc.), which an interval search may
                // share: re-evaluates it with the current "now" without changing it.
                compiled.evaluate(outIntervals, sqlExecutionContext.getNow(timestampDriver.getTimestampType()));
                if (operation == IntervalOperation.SUBTRACT_INTERVALS) {
                    IntervalUtils.invert(outIntervals, base);
                }
                return true;
            }
            case TimestampMonotonicInverter inverter -> {
                inverter.init(null, sqlExecutionContext);
                inverter.evaluate(outIntervals);
                return true;
            }
            default -> {
                return false;
            }
        }
    }

    private void negatedNothing(LongList outIntervals, int divider, boolean firstFuncApplied) {
        outIntervals.setPos(divider);
        // divider == 0 is ambiguous on its own: it means either "nothing has been applied yet"
        // (this negated term is the anchor, so subtracting nothing leaves the full domain) or
        // "a previous expression already evaluated to the empty set" (an all-NULL union run, or
        // an intersection that produced no overlap). Only the former may seed the full domain;
        // in the latter case the accumulator is an established empty set and must stay empty,
        // because the residual predicate has already been removed from the filter.
        if (divider == 0 && !firstFuncApplied) {
            outIntervals.extendAndSet(1, Long.MAX_VALUE);
            outIntervals.extendAndSet(0, Long.MIN_VALUE);
        }
    }

    void parseRuntimeIntervals(
            CharSequence strInterval,
            int position,
            SqlExecutionContext sqlExecutionContext,
            LongList outIntervals
    ) throws SqlException {
        IntervalSearch.parseIntervals(
                timestampDriver.getTimestampType(),
                getConfiguration(sqlExecutionContext),
                strInterval,
                position,
                comparedInstant,
                outIntervals,
                sink
        );
    }

    private void readDynamicBound(Function dynamicFunction, int functionType, SqlExecutionContext sqlExecutionContext, int positionIndex)
            throws SqlException {
        readDynamicBoundAtPosition(
                dynamicFunction,
                functionType,
                sqlExecutionContext,
                functionType == ColumnType.CURSOR ? getFunctionPosition(positionIndex) : 0
        );
    }

    /**
     * Reads a dynamic bound at the precision of the intervals into {@link #dynamicCeil} and {@link #dynamicFloor}, the
     * first and the last value of that precision not before and not after the instant the bound spells: a sub-query's
     * timestamp, or a function's from its ceiling to its value, see {@link TimestampDriver#ceilOf}, as text a comparison
     * reads at the precision of the designated timestamp spells them.
     */
    void readDynamicBoundAtPosition(
            Function dynamicFunction,
            int functionType,
            SqlExecutionContext sqlExecutionContext,
            int position
    ) throws SqlException {
        if (functionType == ColumnType.CURSOR) {
            // special case for ts = (<subquery>) and similar cases
            final RecordCursorFactory factory = dynamicFunction.getRecordCursorFactory();
            assert factory != null;
            final int valueType = ColumnType.getTimestampType(factory.getMetadata().getColumnType(0));
            final long value = ScalarSubQueryUtils.readTimestamp(factory, sqlExecutionContext, position);
            dynamicCeil = timestampDriver.ceilFrom(value, valueType);
            dynamicFloor = timestampDriver.floorFrom(value, valueType);
            return;
        }
        final int valueType = ColumnType.getTimestampType(functionType);
        final long value = dynamicFunction.getTimestamp(null);
        dynamicCeil = timestampDriver.ceilOf(dynamicFunction, value, valueType);
        dynamicFloor = timestampDriver.floorFrom(value, valueType);
    }

    int staticUpperBoundLimit(LongList upperBound) {
        return intervalExpr == null && !isStatic()
                ? intervals.size() - dynamicRangeList.size() * STATIC_LONGS_PER_DYNAMIC_INTERVAL
                : upperBound.size();
    }
}
