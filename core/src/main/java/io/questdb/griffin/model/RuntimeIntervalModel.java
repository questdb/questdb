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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.ScalarSubQueryUtils;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;

import static io.questdb.griffin.model.IntervalUtils.STATIC_LONGS_PER_DYNAMIC_INTERVAL;

public class RuntimeIntervalModel implements RuntimeIntrinsicIntervalModel {
    private static final Log LOG = LogFactory.getLog(RuntimeIntervalModel.class);
    // Parse positions of cursor functions, in cursor encounter order. Only cursor scalar functions
    // consume these positions when reporting a multi-row error.
    private final IntList cursorFunctionPositions;
    private final ObjList<Function> dynamicRangeList;
    // These 2 are incoming model
    private final LongList intervals;
    private final int partitionBy;
    private final StringSink sink = new StringSink();
    private final TimestampDriver timestampDriver;
    private SqlExecutionContext intervalPlanContext;
    private long intervalPlanGeneration;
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
            IntList cursorFunctionPositions
    ) {
        this.intervals = staticIntervals;
        this.cursorFunctionPositions = cursorFunctionPositions;
        this.dynamicRangeList = dynamicRangeList;
        this.timestampDriver = timestampDriver;
        this.partitionBy = partitionBy;
    }

    @Override
    public boolean allIntervalsHitOnePartition() {
        return !PartitionBy.isPartitioned(partitionBy) || allIntervalsHitOnePartition(timestampDriver.getPartitionFloorMethod(partitionBy));
    }

    @Override
    public LongList calculateIntervals(SqlExecutionContext sqlExecutionContext) throws SqlException {
        return calculateIntervals(sqlExecutionContext, true);
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(null, dynamicRangeList));
    }

    public ObjList<Function> getDynamicRangeList() {
        return dynamicRangeList;
    }

    public LongList getStaticIntervals() {
        return intervals;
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
        for (int i = 0, n = dynamicRangeList.size(); i < n; i++) {
            final Function function = dynamicRangeList.getQuick(i);
            if (function != null && function.isNonDeterministic()) {
                return true;
            }
        }
        return false;
    }

    @Override
    public boolean isStableWithinExecution() {
        if (isStatic()) {
            return true;
        }
        for (int i = 0, n = dynamicRangeList.size(); i < n; i++) {
            final Function function = dynamicRangeList.getQuick(i);
            if (function != null && !function.isStableWithinExecution()) {
                return false;
            }
        }
        return true;
    }

    @Override
    public boolean isStatic() {
        return dynamicRangeList == null || dynamicRangeList.size() == 0;
    }

    @Override
    public void toPlan(PlanSink sink) {
        if (intervals != null && intervals.size() > 0) {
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
                        : calculateIntervals(executionContext, false);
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

    private static void valTs(PlanSink sink, TimestampDriver driver, long l) {
        if (l == Numbers.LONG_NULL) {
            sink.val("MIN");
        } else if (l == Long.MAX_VALUE) {
            sink.val("MAX");
        } else {
            sink.valISODate(driver, l);
        }
    }

    private void addEvaluateDynamicIntervals(
            LongList outIntervals,
            SqlExecutionContext sqlExecutionContext,
            boolean canPublish
    ) throws SqlException {
        int size = intervals.size();
        int dynamicStart = size - dynamicRangeList.size() * STATIC_LONGS_PER_DYNAMIC_INTERVAL;
        int cursorFunctionIndex = 0;
        int dynamicIndex = 0;
        boolean firstFuncApplied = false;
        // Start index of a pending run of batched UNION leaves, or -1 when no run is open.
        int unionRunStart = -1;
        // A tick expression resolves against the "now" of the query, which WAL apply fixes to the
        // commit time of the transaction. An engine job, and a cursor that the compiler holds to
        // inspect a query, do not fail on it, see IntervalUtils.isTickEvaluationLenient(),
        // CompiledTickExpression and parseStrInterval()
        final long now = sqlExecutionContext.getNow(timestampDriver.getTimestampType());
        final boolean isLenient = IntervalUtils.isTickEvaluationLenient(sqlExecutionContext);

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
                    // Compiled tick expression with date variables ($now, $today, etc.)
                    // Re-evaluates the expression with the current "now" timestamp
                    compiled.evaluate(outIntervals, sqlExecutionContext);
                    if (operation == IntervalOperation.SUBTRACT_INTERVALS) {
                        if (outIntervals.size() == divider) {
                            // Subtracting an empty range preserves the accumulated set.
                            negatedNothing(outIntervals, divider, firstFuncApplied);
                            continue;
                        }
                        IntervalUtils.invert(outIntervals, divider);
                    }
                }
                case TimestampMonotonicInverter inverter ->
                        inverter.evaluate(outIntervals, sqlExecutionContext, canPublish);
                default -> {
                    long lo = IntervalUtils.decodeIntervalLo(intervals, i);
                    long hi = IntervalUtils.decodeIntervalHi(intervals, i);
                    short adjustment = IntervalUtils.getEncodedAdjustment(intervals, i);
                    short dynamicHiLo = IntervalUtils.getEncodedDynamicIndicator(intervals, i);

                    dynamicFunction.init(null, sqlExecutionContext);
                    final int functionType = dynamicFunction.getType();

                    if (operation != IntervalOperation.INTERSECT_INTERVALS && operation != IntervalOperation.SUBTRACT_INTERVALS) {
                        long dynamicValue = getTimestamp(dynamicFunction, functionType, sqlExecutionContext, cursorFunctionIndex);
                        if (functionType == ColumnType.CURSOR) {
                            cursorFunctionIndex++;
                        }
                        long dynamicValue2 = 0;
                        if (dynamicHiLo == IntervalDynamicIndicator.IS_LO_SEPARATE_DYNAMIC) {
                            // Both ends of BETWEEN are dynamic and different values. Take the next dynamic point.
                            i += STATIC_LONGS_PER_DYNAMIC_INTERVAL;
                            dynamicFunction = dynamicRangeList.getQuick(dynamicIndex);
                            dynamicIndex++;
                            dynamicFunction.init(null, sqlExecutionContext);
                            final int functionType2 = dynamicFunction.getType();
                            dynamicValue2 = hi = getTimestamp(
                                    dynamicFunction,
                                    functionType2,
                                    sqlExecutionContext,
                                    cursorFunctionIndex
                            );
                            if (functionType2 == ColumnType.CURSOR) {
                                cursorFunctionIndex++;
                            }
                            lo = dynamicValue;
                        } else {
                            if ((dynamicHiLo & IntervalDynamicIndicator.IS_HI_DYNAMIC) != 0) {
                                hi = dynamicValue + adjustment;
                            }
                            if ((dynamicHiLo & IntervalDynamicIndicator.IS_LO_DYNAMIC) != 0) {
                                lo = dynamicValue + adjustment;
                            }
                        }

                        if (dynamicValue == Numbers.LONG_NULL || dynamicValue2 == Numbers.LONG_NULL) {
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
                                // return an empty set if it's not negated
                                disarmRemainingTickInverters(dynamicIndex);
                                outIntervals.clear();
                                return;
                            } else {
                                // or full set
                                negatedNothing(outIntervals, divider, firstFuncApplied);
                                continue;
                            }
                        }

                        if (adjustment > 0 && dynamicValue == Long.MAX_VALUE) {
                            // a strict bound just past the timestamp domain matches nothing;
                            // the adjustment would wrap around to Long.MIN_VALUE and select every row
                            if (!negated) {
                                disarmRemainingTickInverters(dynamicIndex);
                                outIntervals.clear();
                                return;
                            } else {
                                negatedNothing(outIntervals, divider, firstFuncApplied);
                                continue;
                            }
                        }

                        if (operation == IntervalOperation.INTERSECT_BETWEEN || operation == IntervalOperation.SUBTRACT_BETWEEN) {
                            long tempHi = Math.max(hi, lo);
                            lo = Math.min(hi, lo);
                            hi = tempHi;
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
                            // This is subtraction or intersection with a string interval (not a single timestamp)
                            final CharSequence strInterval = dynamicFunction.getStrA(null);
                            if (strInterval == null || !parseStrInterval(strInterval, outIntervals, i, sqlExecutionContext, now, isLenient)) {
                                // A null interval, or, where the evaluation is lenient, one that does
                                // not parse, see parseStrInterval()
                                if (operation == IntervalOperation.INTERSECT_INTERVALS) {
                                    // a null interval matches nothing: return an empty set
                                    disarmRemainingTickInverters(dynamicIndex);
                                    outIntervals.clear();
                                    return;
                                }
                                // nothing to subtract: full set
                                negatedNothing(outIntervals, divider, firstFuncApplied);
                                continue;
                            }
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

    private boolean allIntervalsHitOnePartition(TimestampDriver.TimestampFloorMethod floorMethod) {
        if (!isStatic()) {
            return false;
        }
        if (intervals.size() == 0) {
            return true;
        }

        return floorMethod.floor(intervals.getQuick(0)) == floorMethod.floor(intervals.getLast());
    }

    private void applyInterval(LongList outIntervals, Interval interval) {
        IntervalUtils.encodeInterval(interval, IntervalOperation.INTERSECT, outIntervals);
        IntervalUtils.applyLastEncodedInterval(timestampDriver, outIntervals);
    }

    private LongList calculateIntervals(SqlExecutionContext sqlExecutionContext, boolean canPublish) throws SqlException {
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

        // Copy static part
        int dynamicStart = intervals.size() - dynamicRangeList.size() * STATIC_LONGS_PER_DYNAMIC_INTERVAL;
        outIntervals.add(intervals, 0, dynamicStart);

        // Evaluate intervals involving functions
        int oldIntervalType = sqlExecutionContext.getIntervalFunctionType();
        try {
            sqlExecutionContext.setIntervalFunctionType(IntervalUtils.getIntervalType(timestampDriver.getTimestampType()));
            addEvaluateDynamicIntervals(outIntervals, sqlExecutionContext, canPublish);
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

    private void disarmRemainingTickInverters(int fromDynamicIndex) {
        for (int j = fromDynamicIndex, n = dynamicRangeList.size(); j < n; j++) {
            if (dynamicRangeList.getQuick(j) instanceof TimestampMonotonicInverter inverter) {
                inverter.clearPublishedRaw();
            }
        }
    }

    private int getCursorFunctionPosition(int cursorFunctionIndex) {
        return cursorFunctionPositions != null && cursorFunctionIndex < cursorFunctionPositions.size()
                ? cursorFunctionPositions.getQuick(cursorFunctionIndex)
                : 0;
    }

    private long getTimestamp(
            Function dynamicFunction,
            int functionType,
            SqlExecutionContext sqlExecutionContext,
            int cursorFunctionIndex
    ) throws SqlException {
        if (ColumnType.isString(functionType)) {
            final CharSequence value = dynamicFunction.getStrA(null);
            if (value != null) {
                try {
                    return timestampDriver.parseFloorLiteral(value);
                } catch (NumericException e) {
                    return Numbers.LONG_NULL;
                }
            }
            return Numbers.LONG_NULL;
        } else if (functionType == ColumnType.CURSOR) {
            // special case for ts = (<subquery>) and similar cases
            final RecordCursorFactory factory = dynamicFunction.getRecordCursorFactory();
            assert factory != null;
            final long value = ScalarSubQueryUtils.readTimestamp(
                    factory,
                    sqlExecutionContext,
                    getCursorFunctionPosition(cursorFunctionIndex)
            );
            return value == Numbers.LONG_NULL
                    ? Numbers.LONG_NULL
                    : timestampDriver.from(
                    value,
                    ColumnType.getTimestampType(factory.getMetadata().getColumnType(0))
            );
        } else {
            return timestampDriver.from(dynamicFunction.getTimestamp(null), ColumnType.getTimestampType(functionType));
        }
    }

    /**
     * Folds a batched run of union leaves into the accumulated intervals. The run's leaves sit
     * unmerged at {@code [runStart, size)} in SQL evaluation order; they are sorted, coalesced
     * and merged with the preceding result {@code [0, runStart)} in one pass. Both stages use
     * the same coalescing rule, so the outcome is identical to merging each leaf incrementally.
     */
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

    /**
     * Parses the tick expression of a bind variable or another function against the "now" of the
     * query, as a literal resolves against it, and fails the query the way a literal does, with
     * the parser's message at the position of the function, which the entry at {@code index}
     * carries in its lo.
     * <p>
     * An engine job has no caller to report a failure to, and WAL apply would suspend the table on
     * an UPDATE that the client was told succeeded. A cursor that the compiler holds to inspect a
     * query hands nobody its results, and its "now" need not be the one the query runs at. In both,
     * see {@link IntervalUtils#isTickEvaluationLenient}, a range that starts after it ends adds no
     * interval, as in a literal, and a value that does not parse, or that has more intervals than
     * the limit, which nothing checked before, acts as a null value: the method returns false. Null
     * is the only answer that NOT IN agrees with in every plan, since a row filter computes NOT IN
     * as the negation of IN. A value of an EXPIRE ROWS policy evaluates that way in every context:
     * the hi of its entry is 1, see
     * {@link RuntimeIntervalModelBuilder#intersectRuntimeIntervals(Function, int, boolean)} and
     * {@link RuntimeIntervalModelBuilder#subtractRuntimeIntervals(Function, int, boolean)}.
     */
    private boolean parseStrInterval(
            CharSequence strInterval,
            LongList outIntervals,
            int index,
            SqlExecutionContext sqlExecutionContext,
            long now,
            boolean isLenient
    ) throws SqlException {
        final int outStart = outIntervals.size();
        final int functionPosition = (int) IntervalUtils.decodeIntervalLo(intervals, index);
        final boolean isExpiryPolicy = IntervalUtils.decodeIntervalHi(intervals, index) != 0;
        final boolean isFunctionLenient = isLenient || isExpiryPolicy;
        final int disallowDateVars = !isExpiryPolicy && !sqlExecutionContext.allowNonDeterministicFunctions()
                ? IntervalUtils.TICK_CHECK_NO_DATE_VARIABLES
                : 0;
        try {
            IntervalUtils.parseTickExprAndIntersect(
                    timestampDriver,
                    sqlExecutionContext.getCairoEngine().getConfiguration(),
                    strInterval,
                    outIntervals,
                    functionPosition,
                    sink,
                    now,
                    (isFunctionLenient ? IntervalUtils.TICK_CHECK_INTERVAL_LIMIT : IntervalUtils.TICK_CHECK_ALL) | disallowDateVars,
                    sqlExecutionContext.getCircuitBreaker()
            );
            return true;
        } catch (SqlException e) {
            if (isFunctionLenient) {
                outIntervals.setPos(outStart);
                return false;
            }
            // the parser can point into the value, which is not part of the SQL text
            e.setPosition(functionPosition);
            throw e;
        }
    }
}
