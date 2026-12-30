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

import io.questdb.ParanoiaState;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunction;
import io.questdb.griffin.engine.functions.TemporalTextFunctionFactory;
import io.questdb.griffin.engine.functions.TimestampOffsetFunctionFactory;
import io.questdb.griffin.model.CompiledTickExpression;
import io.questdb.griffin.model.IntervalSearch;
import io.questdb.griffin.model.RuntimeIntervalModelBuilder;
import io.questdb.griffin.model.RuntimeIntrinsicIntervalModel;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.std.Interval;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Trimmable;
import io.questdb.std.datetime.microtime.Micros;
import org.jetbrains.annotations.Nullable;

/**
 * Timestamp bounds for a single generated scan occurrence.
 */
public final class IntervalExtractor implements Mutable {
    // Each timestamp of a union decodes a page of every column of a Parquet partition, however many of them share the
    // page, so a longer union costs more than a filter over the rows the other conjuncts leave.
    private static final int MAX_PARQUET_UNION_SIZE = 50;
    private static final int MAX_SPECULATIVE_SCALAR_BOUND_DEPTH = 4;
    // the conjuncts of the extracted predicate that the intervals read, see #isIntervalBound
    private final ObjList<BoundExpression> boundConjuncts = new ObjList<>();
    private final CairoConfiguration configuration;
    private final ObjList<BoundExpression> conjuncts = new ObjList<>();
    private final ColumnExpression identityColumn = new ColumnExpression();
    private final Interval interval;
    private final RuntimeIntervalModelBuilder intervals = new RuntimeIntervalModelBuilder();
    private final boolean isNestedOffset;
    private final LongList points = new LongList();
    private IntervalAnalysis analysis;
    private IntervalBoundSource bounds;
    private boolean hasParquetPartitions;
    private boolean isBatch;
    private boolean isBoundSpeculationAllowed;
    private boolean isIntrinsicFalse;
    // the conjunct being extracted narrows the intervals, which do not implement it, see #keepNarrowing
    private boolean isNarrowing;
    private IntervalExtractor offsetIntervals;
    private int timestampType;

    public IntervalExtractor(CairoConfiguration configuration) {
        this(configuration, new Interval(), false);
    }

    private IntervalExtractor(CairoConfiguration configuration, Interval interval,
                              boolean isNestedOffset) {
        this.configuration = configuration;
        this.interval = interval;
        this.isNestedOffset = isNestedOffset;
    }

    public RuntimeIntrinsicIntervalModel build(int partitionBy) {
        assert timestampType != 0 : "interval extractor not initialized";
        intervals.of(timestampType, partitionBy, configuration);
        return intervals.hasIntervalFilters() ? intervals.build() : null;
    }

    @Override
    public void clear() {
        hasParquetPartitions = false;
        isBatch = false;
        isIntrinsicFalse = false;
        boundConjuncts.clear();
        bounds = null;
        isBoundSpeculationAllowed = false;
        timestampType = 0;
        conjuncts.clearAndTrim(Trimmable.MAX_RETAINED_CAPACITY);
        identityColumn.clear();
        points.clearAndTrim(Trimmable.MAX_RETAINED_CAPACITY);
        Throwable failure = Misc.clearBestEffort(null, offsetIntervals);
        failure = Misc.clearBestEffort(failure, intervals);
        failure = Misc.clearBestEffort(failure, analysis);
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Returns only the conjuncts the intervals do not implement.
     *
     * @param hasParquetPartitions whether the table has Parquet partitions, see {@link #extractUnion}
     * @param depth                the generation depth of the scan's query level, which caps sub-query bound speculation
     */
    public BoundExpression extract(BoundExpression predicate, int timestampColumnId, OutputSchema input, boolean hasParquetPartitions,
                                   IntervalBoundSource bounds, BoundExpressionRewriter rewriter, int depth,
                                   SqlExecutionContext executionContext) throws SqlException {
        return extract(predicate, timestampColumnId, input.getColumnType(input.getColumnIndexById(timestampColumnId)),
                input, hasParquetPartitions, bounds, rewriter, depth, executionContext);
    }

    public BoundExpression extract(BoundExpression predicate, int timestampColumnId, int timestampType, OutputSchema input,
                                   boolean hasParquetPartitions, IntervalBoundSource bounds, BoundExpressionRewriter rewriter,
                                   int depth, SqlExecutionContext executionContext) throws SqlException {
        final boolean isBatch = executionContext != null && executionContext.getQueryEngine() == QueryEngine.BATCH;
        final BoundExpression residual = extract(predicate, timestampColumnId, timestampType, hasParquetPartitions,
                depth < MAX_SPECULATIVE_SCALAR_BOUND_DEPTH, isBatch, bounds, input, rewriter, executionContext);
        if (ParanoiaState.PLAN_PARANOIA_MODE) {
            verifyAnalysis(predicate, timestampColumnId, timestampType, hasParquetPartitions, depth, isBatch, rewriter, residual);
        }
        return residual;
    }

    /**
     * How a scan reads its partitions through the extracted intervals: through none without an interval filter, and
     * through static ones when no runtime value bounds them.
     */
    public ScanPlan.IntervalScan getIntervalScan() {
        if (!intervals.hasIntervalFilters()) {
            return ScanPlan.IntervalScan.NONE;
        }
        return intervals.isStatic() ? ScanPlan.IntervalScan.STATIC : ScanPlan.IntervalScan.RUNTIME;
    }

    /**
     * The extracted intervals as sorted [lo, hi] pairs; valid only for a {@link ScanPlan.IntervalScan#STATIC static}
     * {@link #getIntervalScan() interval scan}.
     */
    public LongList getStaticIntervals() {
        return intervals.getStaticIntervals();
    }

    public boolean isIntrinsicFalse() {
        return isIntrinsicFalse;
    }

    /**
     * Merges the static intervals of a window join master with the same timestamp type, see
     * {@link RuntimeIntervalModelBuilder#merge(TimestampDriver, LongList, long, long)}.
     */
    public void merge(LongList masterIntervals, long lo, long hi) {
        assert timestampType != 0 : "interval extractor not initialized";
        intervals.merge(ColumnType.getTimestampDriver(timestampType), masterIntervals, lo, hi);
        isIntrinsicFalse |= intervals.isEmptySet();
    }

    public void of(int timestampType) {
        clear();
        this.timestampType = timestampType;
        intervals.of(timestampType, PartitionBy.NONE, configuration);
    }

    /**
     * Intersects the timestamp range the execution context imposes on the table, such as a mat view refresh range.
     */
    public void override(TableToken tableToken, SqlExecutionContext executionContext) {
        assert timestampType != 0 : "interval extractor not initialized";
        executionContext.overrideWhereIntervals(tableToken, intervals, timestampType);
        isIntrinsicFalse |= intervals.isEmptySet();
    }

    private static long constantBoundValue(ConstantExpression constant, TimestampDriver driver) {
        final int type = constant.getDataType();
        if (ColumnType.isTimestamp(type)) {
            // A value typed from text rounds down; a typed negative epoch truncates toward zero.
            final int timestampType = ColumnType.getTimestampType(type);
            return constant.getTimestampText() != null ? driver.floorFrom(constant.getLongValue(), timestampType)
                    : driver.from(constant.getLongValue(), timestampType);
        }
        return pointValue(constant);
    }

    private static FunctionExpression findProjectedOffset(BoundExpression expression) {
        if (!(expression instanceof FunctionExpression call)) {
            return null;
        }
        if (call.isProjectedOffset()) {
            return call;
        }
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            final FunctionExpression offset = findProjectedOffset(call.argumentAt(i));
            if (offset != null) {
                return offset;
            }
        }
        return null;
    }

    private static boolean hasMixedProjectedOffsets(BoundExpression expression, FunctionExpression offset) {
        if (!(expression instanceof FunctionExpression call)) {
            return false;
        }
        if (call.isProjectedOffset()) {
            return !isSameOffset(call, offset);
        }
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            if (hasMixedProjectedOffsets(call.argumentAt(i), offset)) {
                return true;
            }
        }
        return false;
    }

    /**
     * A constant BETWEEN bound finer than a computed operand: binding rounds such a bound only when the
     * other bound is a constant too, so this one stays in the filter, which compares it exactly.
     */
    private static boolean isFinerBound(BoundExpression bound, int operandType) {
        return bound instanceof ConstantExpression && ColumnType.isTimestampNano(bound.getDataType())
                && !ColumnType.isTimestampNano(operandType);
    }

    private static boolean isIntegralType(int type) {
        final int tag = ColumnType.tagOf(type);
        return tag == ColumnType.INT || tag == ColumnType.LONG || tag == ColumnType.SHORT || tag == ColumnType.BYTE;
    }

    private static boolean isLosslessPrecisionBound(ColumnExpression column, ConstantExpression constant, int timestampType) {
        if (!column.isDirectReference() || column.getDataType() != timestampType
                || !ColumnType.isTimestamp(constant.getDataType()) || constant.getDataType() == timestampType
                || constant.getTimestampText() != null || constant.getLongValue() == Numbers.LONG_NULL) {
            return false;
        }
        final long value = constant.getLongValue();
        return ColumnType.isTimestampNano(timestampType)
                ? value > Long.MIN_VALUE / Micros.MICRO_NANOS && value < Long.MAX_VALUE / Micros.MICRO_NANOS
                : value % Micros.MICRO_NANOS == 0;
    }

    private static boolean isMonotonicOperand(BoundExpression expression) {
        return expression instanceof FunctionExpression
                || expression instanceof ColumnExpression column && !column.isDirectReference();
    }

    private static boolean isMonotonicTimestampOperand(BoundExpression operand, int timestampColumnId) {
        BoundExpression layer = LogicalPlans.skipIdentities(operand);
        while (layer instanceof FunctionExpression call) {
            final int index = call.getTimestampArgumentIndex();
            if (index < 0) {
                return false;
            }
            layer = LogicalPlans.skipIdentities(call.argumentAt(index));
        }
        return layer instanceof ColumnExpression column && column.getColumnId() == timestampColumnId;
    }

    /**
     * A runtime DATE bound of a comparison, which the runtime interval model reads at the timestamp's precision at
     * execution. Runtime text a comparison of the timestamp reads arrives converted to the timestamp's type, see
     * {@link TemporalTextFunctionFactory}, so it is a runtime point, see {@link #isRuntimePoint}.
     */
    private static boolean isRuntimeDateBound(BoundExpression bound) {
        return bound.getDataType() == ColumnType.DATE && (bound.getFunctionFlags() & BoundExpression.RUNTIME_CONSTANT) != 0;
    }

    /**
     * A runtime bound the interval model reads with {@code getTimestamp()}, which SHORT and BYTE functions do not
     * implement.
     */
    private static boolean isRuntimePoint(BoundExpression bound) {
        final int type = bound.getDataType();
        return (ColumnType.isTimestamp(type) || type == ColumnType.INT || type == ColumnType.LONG)
                && (bound.getFunctionFlags() & BoundExpression.RUNTIME_CONSTANT) != 0;
    }

    private static boolean isSameOffset(BoundExpression left, BoundExpression right) {
        if (left instanceof ColumnExpression l && right instanceof ColumnExpression r) {
            return l.getColumnId() == r.getColumnId();
        }
        return left instanceof FunctionExpression l && right instanceof FunctionExpression r
                && l.isProjectedOffset() && r.isProjectedOffset()
                && offsetUnit(l) == offsetUnit(r) && offsetStride(l) == offsetStride(r)
                && isSameOffset(offsetTimestamp(l), offsetTimestamp(r));
    }

    private static TimestampOffsetFunctionFactory offsetLayout(FunctionExpression offset) {
        final TimestampOffsetFunctionFactory layout = TimestampOffsetFunctionFactory.of(offset);
        assert layout != null : "projected offset of a call that declares no timestamp offset";
        return layout;
    }

    private static long offsetStride(FunctionExpression offset) {
        return ((ConstantExpression) offset.argumentAt(offsetLayout(offset).getOffsetStrideIndex())).getLongValue();
    }

    private static BoundExpression offsetTimestamp(FunctionExpression offset) {
        return offset.argumentAt(offsetLayout(offset).getOffsetTimestampIndex());
    }

    private static char offsetUnit(FunctionExpression offset) {
        return (char) ((ConstantExpression) offset.argumentAt(offsetLayout(offset).getOffsetUnitIndex())).getLongValue();
    }

    /**
     * Whether the residuals are the same expression: a rewrite may copy a conjunct that is left alone, and the copy
     * shares the sub-queries of the original.
     */
    private static boolean isSameResidual(BoundExpression residual, BoundExpression other) {
        if (residual == other) {
            return true;
        }
        if (residual == null || other == null) {
            return false;
        }
        if (!(residual instanceof FunctionExpression call) || !(other instanceof FunctionExpression that)) {
            return LogicalPlans.isSameExpression(residual, other);
        }
        if (call.getOverload() != that.getOverload() || call.getArgumentCount() != that.getArgumentCount()) {
            return false;
        }
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            if (!isSameResidual(call.argumentAt(i), that.argumentAt(i))) {
                return false;
            }
        }
        return true;
    }

    private static boolean isTimestampCursor(CursorExpression cursor) {
        final OutputSchema output = cursor.getPlan().getOutput();
        return !cursor.isBoolean() && output.getColumnCount() == 1 && ColumnType.isTimestamp(output.getColumnType(0));
    }

    /**
     * Whether the conjunct is an OR or an IN of several elements, which alone add a union to the model. One over a
     * projected timestamp offset narrows the model instead, see {@link #intersectOffset}.
     */
    private static boolean isUnionShaped(BoundExpression conjunct) {
        return conjunct instanceof FunctionExpression call && (call.isOr() || call.isMembershipTest() && call.getArgumentCount() > 2)
                && findProjectedOffset(call) == null;
    }

    private static long pointValue(ConstantExpression constant) {
        return switch (ColumnType.tagOf(constant.getDataType())) {
            case ColumnType.NULL -> Numbers.LONG_NULL;
            case ColumnType.INT, ColumnType.SHORT, ColumnType.BYTE -> Numbers.intToLong((int) constant.getLongValue());
            default -> constant.getLongValue();
        };
    }

    /**
     * The number of timestamps and intervals the union tests.
     */
    private static int unionSize(BoundExpression union) {
        if (union instanceof FunctionExpression call) {
            if (call.isMembershipTest()) {
                return call.getArgumentCount() - 1;
            }
            if (call.isOr()) {
                int size = 0;
                for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                    size += unionSize(call.argumentAt(i));
                }
                return size;
            }
        }
        return 1;
    }

    // A literal bound must parse as a date; any other bound must have a type that reads as a timestamp, however the
    // query spells it: a literal, a folded constant, a cast or a bind variable.
    private static void validateRangeBound(BoundExpression bound) throws SqlException {
        if (bound instanceof ConstantExpression constant && constant.getSource() == null && constant.getLiteralText() != null) {
            throw SqlException.invalidDate(constant.getLiteralText(), bound.getPosition());
        }
        if (bound instanceof ColumnExpression || bound instanceof CursorExpression) {
            return;
        }
        switch (ColumnType.tagOf(bound.getDataType())) {
            case ColumnType.UNDEFINED, ColumnType.NULL, ColumnType.TIMESTAMP, ColumnType.DATE, ColumnType.STRING,
                 ColumnType.SYMBOL,
                 ColumnType.INT, ColumnType.LONG, ColumnType.VARCHAR -> {
            }
            default -> throw SqlException.invalidDate(bound.getPosition());
        }
    }

    private Function boundFunction(BoundExpression bound, OutputSchema input, SqlExecutionContext executionContext) throws SqlException {
        return bound instanceof CursorExpression cursor ? bounds.instantiateTimestampCursor(cursor, input, executionContext)
                : runtimeBound(bound, input, executionContext);
    }

    private BoundExpression extract(BoundExpression predicate, int timestampColumnId, int timestampType, boolean hasParquetPartitions,
                                    boolean isBoundSpeculationAllowed, boolean isBatch, IntervalBoundSource bounds, OutputSchema input,
                                    BoundExpressionRewriter rewriter, SqlExecutionContext executionContext) throws SqlException {
        of(timestampType);
        this.hasParquetPartitions = hasParquetPartitions;
        this.isBatch = isBatch;
        this.isBoundSpeculationAllowed = isBoundSpeculationAllowed;
        this.bounds = bounds;
        if (!(predicate instanceof FunctionExpression call) || !call.isAnd()) {
            return intersect(predicate, timestampColumnId, input, rewriter, executionContext);
        }
        LogicalPlans.collectConjuncts(call, conjuncts);
        // Only the first intervals of the model can be a union: a union does not narrow intervals it finds there, while
        // every other conjunct narrows those of the union.
        final int unionIndex = extractUnion(timestampColumnId, input, rewriter, executionContext);
        boolean isChanged = unionIndex > -1;
        for (int i = conjuncts.size() - 1; i > -1; i--) {
            if (i == unionIndex) {
                continue;
            }
            final BoundExpression conjunct = conjuncts.getQuick(i);
            final BoundExpression residual = intersect(conjunct, timestampColumnId, input, rewriter, executionContext);
            conjuncts.setQuick(i, residual);
            isChanged |= residual != conjunct;
        }
        // Rewrite descriptions only. The original preparation still owns its
        // complete closure; generation independently instantiates the residual.
        return isChanged ? rewriter.replaceConjuncts(call, conjuncts) : call;
    }

    /**
     * Makes the best of the {@link #conjuncts} that is a union of timestamps the first intervals of the model, drops it
     * from the list and returns its index, or -1 when the model takes none. Prefers bounded/point unions (such as
     * {@code IN} lists or bounded {@code OR} branches) over open-ended range unions ({@code ts < a OR ts > b}), and
     * passes over a long union when the table has Parquet partitions, see {@link #MAX_PARQUET_UNION_SIZE}.
     */
    private int extractUnion(int timestampColumnId, OutputSchema input, BoundExpressionRewriter rewriter,
                             SqlExecutionContext executionContext) throws SqlException {
        if (!isBatch) {
            for (int i = conjuncts.size() - 1; i > -1; i--) {
                final BoundExpression conjunct = conjuncts.getQuick(i);
                if (!isUnionShaped(conjunct) || (hasParquetPartitions && unionSize(conjunct) > MAX_PARQUET_UNION_SIZE)) {
                    continue;
                }
                if (intersect(conjunct, timestampColumnId, input, rewriter, executionContext) == null) {
                    conjuncts.setQuick(i, null);
                    return i;
                }
            }
            return -1;
        }
        for (int pass = 0; pass < 2; pass++) {
            final boolean isBoundedOnly = pass == 0;
            for (int i = conjuncts.size() - 1; i > -1; i--) {
                final BoundExpression conjunct = conjuncts.getQuick(i);
                if (!isUnionShaped(conjunct) || (hasParquetPartitions && unionSize(conjunct) > MAX_PARQUET_UNION_SIZE)) {
                    continue;
                }
                if (isBoundedOnly == hasOpenEndedRangeBranch(conjunct, timestampColumnId, timestampType)) {
                    continue;
                }
                if (intersect(conjunct, timestampColumnId, input, rewriter, executionContext) == null) {
                    conjuncts.setQuick(i, null);
                    return i;
                }
            }
        }
        return -1;
    }

    private boolean hasOpenEndedRangeBranch(BoundExpression expression, int timestampColumnId, int timestampType) {
        if (!(expression instanceof FunctionExpression call)) {
            return false;
        }
        if (call.isOr() && call.getArgumentCount() == 2) {
            return hasOpenEndedRangeBranch(call.argumentAt(0), timestampColumnId, timestampType)
                    || hasOpenEndedRangeBranch(call.argumentAt(1), timestampColumnId, timestampType);
        }
        if (call.isAnd() && call.getArgumentCount() == 2) {
            if (!isStaticTimestampRangeBranch(call, timestampColumnId, timestampType)) {
                return false;
            }
            interval.of(Long.MIN_VALUE, Long.MAX_VALUE);
            return !narrowStaticRangeBranch(call, timestampColumnId, interval)
                    || interval.getLo() == Long.MIN_VALUE
                    || interval.getHi() == Long.MAX_VALUE;
        }
        return isStaticTimestampRangeComparison(call, timestampColumnId, timestampType);
    }

    /**
     * Intersects the intervals with those of the conjunct and returns what they leave of it.
     */
    private BoundExpression intersect(BoundExpression conjunct, int timestampColumnId, OutputSchema input,
                                      BoundExpressionRewriter rewriter, SqlExecutionContext executionContext) throws SqlException {
        isNarrowing = false;
        final BoundExpression residual = intersectConjunct(conjunct, timestampColumnId, input, rewriter, executionContext);
        if (residual == null || isNarrowing) {
            boundConjuncts.add(conjunct);
        }
        return residual;
    }

    private BoundExpression intersectConjunct(BoundExpression conjunct, int timestampColumnId, OutputSchema input,
                                              BoundExpressionRewriter rewriter, SqlExecutionContext executionContext) throws SqlException {
        if (!(conjunct instanceof FunctionExpression call)) {
            return conjunct;
        }
        if (!call.isAnd()) {
            final FunctionExpression offset = findProjectedOffset(call);
            if (offset != null) {
                return intersectOffset(call, offset, timestampColumnId, input, rewriter, executionContext);
            }
        }
        final String operator = call.getIntrinsicName();
        if ("between".equals(operator) && call.getArgumentCount() == 3) {
            return intersectBetween(call, false, timestampColumnId, input, executionContext);
        }
        if (call.isMembershipTest() && call.getArgumentCount() >= 2) {
            return intersectIn(call, false, timestampColumnId, input, executionContext);
        }
        if ("not".equals(operator) && call.getArgumentCount() == 1
                && call.argumentAt(0) instanceof FunctionExpression negated) {
            final BoundExpression remaining;
            if ("between".equals(negated.getIntrinsicName()) && negated.getArgumentCount() == 3) {
                remaining = intersectBetween(negated, true, timestampColumnId, input, executionContext);
            } else if (negated.isMembershipTest() && negated.getArgumentCount() >= 2) {
                remaining = intersectIn(negated, true, timestampColumnId, input, executionContext);
            } else if (negated.getArgumentCount() == 2 && FunctionResolver.isOrderingOperator(negated.getIntrinsicName())) {
                remaining = intersectComparison(negated, true, timestampColumnId, input, executionContext);
            } else {
                return conjunct;
            }
            return remaining == null ? null : conjunct;
        }
        if (call.getArgumentCount() != 2) {
            return conjunct;
        }
        if (call.isOr()) {
            // A union must not widen bounds already extracted from another conjunct.
            if (!intervals.hasIntervalFilters() && isTimestampUnion(call, timestampColumnId, timestampType)) {
                unionTimestampPredicates(call, timestampColumnId, input, executionContext);
                if (!intervals.hasIntervalFilters()) {
                    intersectEmpty();
                }
                isIntrinsicFalse |= intervals.isEmptySet();
                return null;
            }
            return conjunct;
        }
        return intersectComparison(call, false, timestampColumnId, input, executionContext);
    }

    private BoundExpression intersectBetween(
            FunctionExpression predicate,
            boolean negated,
            int timestampColumnId,
            OutputSchema input,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final BoundExpression operand = predicate.argumentAt(0);
        final BoundExpression lo = predicate.argumentAt(1);
        final BoundExpression hi = predicate.argumentAt(2);
        if (isUnusableTimestampBound(lo) || isUnusableTimestampBound(hi)) {
            return predicate;
        }
        if (operand instanceof ColumnExpression column && column.getColumnId() != timestampColumnId) {
            return predicate;
        }
        if (!(operand instanceof ColumnExpression column) || !column.isDirectReference()) {
            if (negated || !isScalarBound(lo) || !isScalarBound(hi)
                    || isFinerBound(lo, operand.getDataType()) || isFinerBound(hi, operand.getDataType())) {
                return predicate;
            }
            return intersectMonotonicRange(predicate, operand, lo, hi, (short) 0, (short) 0,
                    true, false, timestampColumnId, input, executionContext);
        }
        Throwable failure = null;
        try {
            intervals.setBetweenNegated(negated);
            setBetweenBoundary(lo, input, executionContext);
            setBetweenBoundary(hi, input, executionContext);
            isIntrinsicFalse |= intervals.isEmptySet();
            return null;
        } catch (Throwable th) {
            failure = th;
            throw th;
        } finally {
            final Throwable closeFailure = intervals.clearBetweenParsing(failure);
            if (failure == null) {
                CairoException.rethrowCleanupFailure(closeFailure);
            }
        }
    }

    private void intersectBound(long value, boolean isLower, boolean isStrict) {
        if (isLower) {
            if (isStrict && value == Long.MAX_VALUE) {
                intersectEmpty();
            } else {
                intervals.intersect(isStrict ? value + 1 : value, Long.MAX_VALUE);
            }
        } else {
            // LONG_NULL was excluded before arithmetic; subtracting one cannot wrap.
            intervals.intersect(Long.MIN_VALUE, isStrict ? value - 1 : value);
        }
    }

    /**
     * A negated range comparison implements its complement: the designated timestamp is never NULL, so only a
     * NULL bound, which makes the comparison false and its negation true, separates the two.
     */
    private BoundExpression intersectComparison(
            FunctionExpression predicate,
            boolean negated,
            int timestampColumnId,
            OutputSchema input,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final String operator = predicate.getIntrinsicName();
        final BoundExpression left = predicate.argumentAt(0);
        final BoundExpression right = predicate.argumentAt(1);
        final BoundExpression bound;
        final boolean isReversed;
        ColumnExpression column;
        if (left instanceof ColumnExpression l && l.getColumnId() == timestampColumnId) {
            column = l;
            bound = right;
            isReversed = false;
        } else if (right instanceof ColumnExpression r && r.getColumnId() == timestampColumnId) {
            column = r;
            bound = left;
            isReversed = true;
        } else if ((column = timestampIdentity(left, timestampColumnId)) != null) {
            bound = right;
            isReversed = false;
        } else if ((column = timestampIdentity(right, timestampColumnId)) != null) {
            bound = left;
            isReversed = true;
        } else {
            return intersectMonotonic(predicate, negated, timestampColumnId, input, executionContext);
        }
        if (left instanceof ColumnExpression l && right instanceof ColumnExpression r
                && l.getColumnId() == r.getColumnId() && l.isDirectReference() && r.isDirectReference()) {
            switch (operator) {
                case "=" -> {
                    return null;
                }
                case "!=", "<>" -> {
                    intersectEmpty();
                    return null;
                }
                default -> {
                    return predicate;
                }
            }
        }
        if (!predicate.isPolicyPredicate() && column.isDirectReference() && column.getDataType() == timestampType
                && FunctionResolver.isOrderingOperator(operator)) {
            validateRangeBound(bound);
        }
        final boolean isIntegralBound = bound instanceof ConstantExpression && column.isDirectReference()
                && column.getDataType() == timestampType && isIntegralType(bound.getDataType());
        final boolean isCursorBound = bound instanceof CursorExpression cursor && isTimestampCursor(cursor)
                && column.getDataType() == timestampType;
        final boolean isRuntimeTimestampBound = isCursorBound || !(bound instanceof ConstantExpression) && column.isDirectReference()
                && column.getDataType() == timestampType && (isRuntimePoint(bound) || isRuntimeDateBound(bound));
        final long convertedBound = bound instanceof ConstantExpression constantBound && isLosslessPrecisionBound(column, constantBound, timestampType)
                ? ColumnType.getTimestampDriver(timestampType).from(constantBound.getLongValue(), ColumnType.getTimestampType(bound.getDataType()))
                : Numbers.LONG_NULL;
        // Precision conversion can round or overflow; retain those constant bounds in the filter.
        if (!isIntegralBound && !isRuntimeTimestampBound && convertedBound == Numbers.LONG_NULL
                && (left.getDataType() != timestampType || right.getDataType() != timestampType)) {
            return column.isDirectReference() ? predicate : intersectMonotonic(predicate, negated, timestampColumnId, input, executionContext);
        }
        final boolean isEquality = predicate.isEquality();
        final boolean isExclusion = "!=".equals(operator) || "<>".equals(operator);
        final boolean isLower;
        final boolean isStrict;
        switch (operator) {
            case "=", "<", "<=" -> {
                isLower = isReversed;
                isStrict = "<".equals(operator);
            }
            case ">", ">=" -> {
                isLower = !isReversed;
                isStrict = ">".equals(operator);
            }
            case "!=", "<>" -> {
                isLower = false;
                isStrict = false;
            }
            default -> {
                return predicate;
            }
        }
        if (bound instanceof ConstantExpression constant) {
            final long value = convertedBound != Numbers.LONG_NULL ? convertedBound : pointValue(constant);
            if (value == Numbers.LONG_NULL && !isExclusion) {
                if (isNestedOffset && !negated) {
                    intersectEmpty();
                    return null;
                }
                return predicate;
            }
            if (isExclusion) {
                intervals.subtractInterval(value, value);
                isIntrinsicFalse |= intervals.isEmptySet();
            } else if (isEquality) {
                intervals.intersect(value, value);
                if (!isIntegralBound && constant.getTimestampText() != null) {
                    isIntrinsicFalse |= intervals.isEmptySet();
                }
            } else {
                intersectBound(value, isLower != negated, isStrict != negated);
            }
        } else if (isCursorBound || (bound.getFunctionFlags() & BoundExpression.RUNTIME_CONSTANT) != 0) {
            final Function function = isCursorBound ? bounds.instantiateTimestampCursor((CursorExpression) bound, input, executionContext)
                    : runtimeBound(bound, input, executionContext);
            if (isExclusion) {
                intervals.subtractEquals(function, bound.getPosition());
            } else if (isEquality) {
                intervals.intersectRuntimeTimestamp(function, bound.getPosition());
            } else if (isLower) {
                final short adjustment = (short) (isStrict ? 1 : 0);
                if (negated) {
                    intervals.subtract(function, Long.MAX_VALUE, adjustment, bound.getPosition());
                } else {
                    intervals.intersect(function, Long.MAX_VALUE, adjustment, bound.getPosition());
                }
            } else {
                final short adjustment = (short) (isStrict ? -1 : 0);
                if (negated) {
                    intervals.subtract(Long.MIN_VALUE, function, adjustment, bound.getPosition());
                } else {
                    intervals.intersect(Long.MIN_VALUE, function, adjustment, bound.getPosition());
                }
            }
        } else {
            return predicate;
        }
        return null;
    }

    private void intersectEmpty() {
        intervals.intersectEmpty();
        isIntrinsicFalse = true;
    }

    private BoundExpression intersectIn(
            FunctionExpression predicate,
            boolean negated,
            int timestampColumnId,
            OutputSchema input,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final ColumnExpression column = predicate.argumentAt(0) instanceof ColumnExpression c ? c
                : timestampIdentity(predicate.argumentAt(0), timestampColumnId);
        if (column == null || column.getColumnId() != timestampColumnId || column.getDataType() != timestampType
                || negated && !column.isDirectReference()) {
            return negated ? predicate : intersectMonotonicIn(predicate, timestampColumnId, input, executionContext);
        }
        final int count = predicate.getArgumentCount();
        if (count == 2) {
            final BoundExpression bound = predicate.argumentAt(1);
            if (ColumnType.isInterval(bound.getDataType())) {
                return intersectInterval(predicate, bound, negated, input, executionContext);
            }
            if (isUnusableTimestampBound(bound) || bound instanceof CursorExpression) {
                return predicate;
            }
            if (bound instanceof ConstantExpression constant) {
                if (IntervalSearch.isSingleIntervalText(count, bound.getDataType())) {
                    final IntervalSearch search = intervalSearch(constant);
                    if (search == null) {
                        return predicate;
                    }
                    intersectSearch(search, negated);
                    isIntrinsicFalse |= intervals.isEmptySet();
                } else {
                    final LongList elementIntervals = elementIntervals(constant);
                    if (elementIntervals != null) {
                        if (negated) {
                            intervals.subtractIntervals(elementIntervals);
                        } else {
                            intervals.intersectIntervals(elementIntervals);
                        }
                        isIntrinsicFalse |= intervals.isEmptySet();
                        return null;
                    }
                    if (!isExactTimestampElement(constant)) {
                        if (!negated) {
                            intersectEmpty();
                        }
                        return null;
                    }
                    final long value = timestampValue(constant);
                    if (negated) {
                        intervals.subtractInterval(value, value);
                        isIntrinsicFalse |= intervals.isEmptySet();
                    } else if (value == Numbers.LONG_NULL && ColumnType.isTimestamp(constant.getDataType())) {
                        intersectEmpty();
                    } else {
                        intervals.intersect(value, value);
                    }
                }
            } else {
                if (predicate.isPolicyPredicate() && ColumnType.isVarcharOrString(bound.getDataType())) {
                    // a policy reads runtime-constant text that spells no interval as NULL text, which its filter
                    // does and the runtime intervals, which fail on such text, do not
                    return predicate;
                }
                final Function function = bounds.instantiate(bound, input, executionContext);
                if (ColumnType.isVarcharOrString(bound.getDataType())) {
                    if (negated) {
                        intervals.subtractRuntimeIntervals(function, bound.getPosition());
                    } else {
                        intervals.intersectRuntimeIntervals(function, bound.getPosition());
                    }
                } else if (negated) {
                    intervals.subtractEquals(function, bound.getPosition());
                } else {
                    intervals.intersectRuntimeTimestamp(function, bound.getPosition());
                }
                isIntrinsicFalse |= intervals.isEmptySet();
            }
            return null;
        }
        if (!negated && intervals.hasIntervalFilters()) {
            return predicate;
        }
        for (int i = 1; i < count; i++) {
            if (!(predicate.argumentAt(i) instanceof ConstantExpression) || isUnusableTimestampBound(predicate.argumentAt(i))) {
                return predicate;
            }
        }
        points.clear();
        boolean hasMatchable = false;
        for (int i = count - 1; i > 0; i--) {
            final ConstantExpression constant = (ConstantExpression) predicate.argumentAt(i);
            final LongList elementIntervals = elementIntervals(constant);
            final boolean isInterval = elementIntervals != null;
            if (!isInterval && !isExactTimestampElement(constant)) {
                continue;
            }
            hasMatchable = true;
            if (negated) {
                if (isInterval) {
                    intervals.subtractIntervals(elementIntervals);
                } else {
                    final long value = timestampValue(constant);
                    intervals.subtractInterval(value, value);
                }
            } else if (isInterval) {
                intervals.unionPoints(points);
                points.clear();
                intervals.unionIntervals(elementIntervals);
            } else {
                points.add(timestampValue(constant));
            }
        }
        if (!negated) {
            if (!hasMatchable) {
                intersectEmpty();
            } else {
                intervals.unionPoints(points);
            }
        }
        isIntrinsicFalse |= intervals.isEmptySet();
        return null;
    }

    private BoundExpression intersectInterval(
            FunctionExpression predicate,
            BoundExpression bound,
            boolean negated,
            OutputSchema input,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (bound instanceof ConstantExpression constant) {
            final Interval fixed;
            try {
                fixed = ColumnType.getTimestampDriver(timestampType)
                        .fixInterval(interval.of(constant.getLongValue(), constant.getIntervalHi()), constant.getDataType());
            } catch (ImplicitCastException e) {
                // the filter compares each row with the bound the timestamp cannot hold, and fails as that comparison
                // fails
                return predicate;
            }
            if (negated) {
                intervals.subtractInterval(fixed.getLo(), fixed.getHi());
            } else {
                intervals.intersect(fixed.getLo(), fixed.getHi());
            }
        } else if ((bound.getFunctionFlags() & BoundExpression.RUNTIME_CONSTANT) != 0) {
            final Function function = bounds.instantiate(bound, input, executionContext);
            if (negated) {
                intervals.subtractRuntimeIntervals(function, bound.getPosition());
            } else {
                intervals.intersectRuntimeIntervals(function, bound.getPosition());
            }
        } else {
            return predicate;
        }
        isIntrinsicFalse |= intervals.isEmptySet();
        return null;
    }

    private BoundExpression intersectMonotonic(
            FunctionExpression predicate,
            boolean negated,
            int timestampColumnId,
            OutputSchema input,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final String operator = predicate.getIntrinsicName();
        final boolean isEquality = predicate.isEquality();
        final boolean isLess = "<".equals(operator) || "<=".equals(operator);
        final boolean isGreater = ">".equals(operator) || ">=".equals(operator);
        if (!isEquality && !isLess && !isGreater) {
            return predicate;
        }
        final BoundExpression operand;
        final BoundExpression bound;
        final boolean isReversed;
        if (isMonotonicOperand(predicate.argumentAt(0)) && isScalarBound(predicate.argumentAt(1))) {
            operand = predicate.argumentAt(0);
            bound = predicate.argumentAt(1);
            isReversed = false;
        } else if (isMonotonicOperand(predicate.argumentAt(1)) && isScalarBound(predicate.argumentAt(0))) {
            operand = predicate.argumentAt(1);
            bound = predicate.argumentAt(0);
            isReversed = true;
        } else {
            return predicate;
        }
        if (isEquality && bound instanceof CursorExpression) {
            return predicate;
        }
        // A monotonic function of the designated timestamp is never NULL, so a negated comparison keeps the
        // complementary range of its bound, and every row for a NULL one.
        final boolean isLower = isGreater != isReversed != negated;
        final boolean isStrict = "<".equals(operator) || ">".equals(operator);
        final short adjustment = isStrict != negated ? (short) (isLower ? 1 : -1) : 0;
        return intersectMonotonicRange(predicate, operand, isEquality || isLower ? bound : null,
                isEquality || !isLower ? bound : null, isLower ? adjustment : 0, !isLower ? adjustment : 0,
                false, negated, timestampColumnId, input, executionContext);
    }

    /**
     * A one-element IN list over a monotonic operand: a scalar element bounds an INT or LONG operand as equality does,
     * and text bounds a TIMESTAMP operand to the intervals it spells.
     */
    private BoundExpression intersectMonotonicIn(
            FunctionExpression predicate,
            int timestampColumnId,
            OutputSchema input,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (predicate.getArgumentCount() != 2 || !isMonotonicOperand(predicate.argumentAt(0))) {
            return predicate;
        }
        final BoundExpression element = predicate.argumentAt(1);
        if (!ColumnType.isTimestamp(predicate.argumentAt(0).getDataType())) {
            return element instanceof CursorExpression || !isScalarBound(element) ? predicate
                    : intersectMonotonicRange(predicate, predicate.argumentAt(0), element, element, (short) 0, (short) 0,
                    false, false, timestampColumnId, input, executionContext);
        }
        if (!(element instanceof ConstantExpression constant)) {
            return predicate;
        }
        final IntervalSearch search = constant.getIntervalSearch();
        final LongList searched = search != null ? search.getIntervals() : null;
        // a monotonic function of the designated timestamp is never NULL, which NULL text searches
        if (searched == null || searched.size() != 2 || searched.getQuick(0) == Numbers.LONG_NULL) {
            return predicate;
        }
        if (!isMonotonicTimestampOperand(predicate.argumentAt(0), timestampColumnId)) {
            return predicate;
        }
        final Function head = bounds.instantiate(predicate.argumentAt(0), monotonicInput(input, timestampColumnId), executionContext);
        Throwable failure = null;
        try {
            if (bounds.monotonicColumnId(predicate.argumentAt(0), head) != timestampColumnId) {
                return predicate;
            }
            interval.of(searched.getQuick(0), searched.getQuick(1));
            final int soundness;
            try {
                soundness = bounds.invertMonotonic(predicate.argumentAt(0), head, interval);
            } catch (CairoException e) {
                return predicate;
            }
            if (soundness == MonotonicTimestampFunction.NONE) {
                return predicate;
            }
            if (interval.getLo() > interval.getHi()) {
                intersectEmpty();
                return null;
            }
            intervals.intersect(interval.getLo(), interval.getHi());
            return soundness == MonotonicTimestampFunction.EXACT ? null : keepNarrowing(predicate);
        } catch (Throwable th) {
            failure = th;
            throw th;
        } finally {
            final Throwable closeFailure = Misc.freeBestEffort(failure, head);
            if (failure == null) {
                CairoException.rethrowCleanupFailure(closeFailure);
            }
        }
    }

    private BoundExpression intersectMonotonicRange(
            FunctionExpression predicate,
            BoundExpression operand,
            BoundExpression lo,
            BoundExpression hi,
            short loAdjustment,
            short hiAdjustment,
            boolean isBetween,
            boolean negated,
            int timestampColumnId,
            OutputSchema input,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final int outputType = operand.getDataType();
        final boolean isTimestamp = ColumnType.isTimestamp(outputType);
        if (!isTimestamp && outputType != ColumnType.INT && outputType != ColumnType.LONG
                || !isTimestamp && (lo != null && (ColumnType.isTimestamp(lo.getDataType()) || lo instanceof CursorExpression)
                || hi != null && (ColumnType.isTimestamp(hi.getDataType()) || hi instanceof CursorExpression))) {
            return predicate;
        }
        if (!isMonotonicTimestampOperand(operand, timestampColumnId)) {
            return predicate;
        }
        Function head = bounds.instantiate(operand, monotonicInput(input, timestampColumnId), executionContext);
        Function loFunction = null;
        Function hiFunction = null;
        Throwable failure = null;
        try {
            if (bounds.monotonicColumnId(operand, head) != timestampColumnId) {
                return predicate;
            }
            final TimestampDriver driver = ColumnType.getTimestampDriver(isTimestamp ? outputType : timestampType);
            long loValue = Long.MIN_VALUE;
            long hiValue = Long.MAX_VALUE;
            if (lo instanceof ConstantExpression constant) {
                loValue = constantBoundValue(constant, driver);
                if (loValue == Numbers.LONG_NULL && negated) {
                    return predicate;
                }
                if (loValue == Numbers.LONG_NULL || loAdjustment > 0 && loValue == Long.MAX_VALUE) {
                    intersectEmpty();
                    return null;
                }
                loValue += loAdjustment;
            } else if (lo != null) {
                loFunction = boundFunction(lo, input, executionContext);
            }
            if (hi instanceof ConstantExpression constant) {
                hiValue = constantBoundValue(constant, driver);
                if (hiValue == Numbers.LONG_NULL && negated) {
                    return predicate;
                }
                if (hiValue == Numbers.LONG_NULL) {
                    intersectEmpty();
                    return null;
                }
                hiValue += hiAdjustment;
            } else if (hi != null) {
                hiFunction = hi == lo ? loFunction : boundFunction(hi, input, executionContext);
            }
            if (loFunction == null && hiFunction == null) {
                interval.of(isBetween ? Math.min(loValue, hiValue) : loValue,
                        isBetween ? Math.max(loValue, hiValue) : hiValue);
                final int soundness = bounds.invertMonotonic(operand, head, interval);
                if (soundness == MonotonicTimestampFunction.NONE) {
                    return predicate;
                }
                if (interval.getLo() > interval.getHi()) {
                    intersectEmpty();
                    return null;
                }
                intervals.intersect(interval.getLo(), interval.getHi());
                return soundness == MonotonicTimestampFunction.EXACT ? null : keepNarrowing(predicate);
            }
            interval.of(Long.MIN_VALUE, Long.MAX_VALUE);
            if (bounds.invertMonotonic(operand, head, interval) == MonotonicTimestampFunction.NONE) {
                return predicate;
            }
            // the bounds publish before the inverter takes them, so that a template records the published bounds
            bounds.publishScalarBound(lo, input, loFunction);
            if (hi != lo) {
                bounds.publishScalarBound(hi, input, hiFunction);
            }
            final Function inverter = bounds.newMonotonicInverter(
                    head, loFunction, loFunction != null ? loAdjustment : 0, loValue,
                    hiFunction, hiFunction != null ? hiAdjustment : 0, hiValue, isBetween, negated, driver
            );
            head = loFunction = hiFunction = null;
            intervals.intersectMonotonicTimestamp(inverter);
            isIntrinsicFalse |= intervals.isEmptySet();
            // A runtime value can make inversion decline at cursor open.
            return keepNarrowing(predicate);
        } catch (NumericException e) {
            return predicate;
        } catch (Throwable th) {
            failure = th;
            throw th;
        } finally {
            Throwable closeFailure = Misc.freeBestEffort(failure, head);
            // The retained residual adopts a declined sub-query bound instead of generating it again.
            if (failure == null) {
                loFunction = bounds.parkDeclinedBound(lo, input, loFunction);
                hiFunction = hi == lo ? null : bounds.parkDeclinedBound(hi, input, hiFunction);
            }
            closeFailure = Misc.freeBestEffort(closeFailure, loFunction);
            if (hiFunction != loFunction) {
                closeFailure = Misc.freeBestEffort(closeFailure, hiFunction);
            }
            if (failure == null) {
                CairoException.rethrowCleanupFailure(closeFailure);
            }
        }
    }

    /**
     * Extracts the intervals of the predicate with the innermost offset removed, then shifts them
     * back by that offset, so a chain inverts outermost first. Calendar units clamp the day of month, so their shifted intervals widen and the
     * predicate stays as a residual.
     */
    private BoundExpression intersectOffset(
            FunctionExpression predicate,
            FunctionExpression outerOffset,
            int timestampColumnId,
            OutputSchema input,
            BoundExpressionRewriter rewriter,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (hasMixedProjectedOffsets(predicate, outerOffset)) {
            return predicate;
        }
        FunctionExpression offset = outerOffset;
        while (offsetTimestamp(offset) instanceof FunctionExpression inner) {
            offset = inner;
        }
        final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
        final char unit = offsetUnit(offset);
        final int stride = (int) offsetStride(offset);
        final TimestampDriver.TimestampAddMethod addMethod = driver.getAddMethod(unit);
        if (addMethod == null || stride == Numbers.INT_NULL) {
            return predicate;
        }
        if (offsetIntervals == null) {
            offsetIntervals = new IntervalExtractor(configuration, interval, true);
        }
        final IntervalExtractor source = offsetIntervals;
        final BoundExpression residual;
        try {
            residual = source.extract(rewriter.unwrapProjectedOffsets(predicate), timestampColumnId, timestampType,
                    hasParquetPartitions, isBoundSpeculationAllowed, isBatch, bounds, input, rewriter, executionContext);
        } catch (Throwable th) {
            Misc.clearBestEffort(th, source);
            throw th;
        }
        if (source.isIntrinsicFalse) {
            source.intervals.freeAndClear();
            intersectEmpty();
            return null;
        }
        if (!source.intervals.hasIntervalFilters()) {
            source.intervals.freeAndClear();
            return residual == null ? null : predicate;
        }
        final boolean isInjective = stride == 0 || unit != 'M' && unit != 'y';
        final long ceiling = isNestedOffset ? Long.MAX_VALUE : driver.getMaxDesignatedTimestamp();
        final boolean isConsumed = intervals.mergeWithAddMethod(source.intervals, addMethod, -stride, isInjective, ceiling);
        isIntrinsicFalse |= intervals.isEmptySet();
        if (!isConsumed) {
            source.intervals.freeAndClear();
            return predicate;
        }
        return residual == null && isInjective ? null : keepNarrowing(predicate);
    }

    /**
     * The intervals the binder parsed from the text of an interval IN over the scan's timestamp, see
     * {@link io.questdb.griffin.FunctionFactory#isIntervalSearch()}. The binder parses every constant text of such an
     * IN, and no rewrite puts constant text in place of a column under one, so a text without them is a defect,
     * which the filter covers by keeping the predicate.
     */
    private @Nullable IntervalSearch intervalSearch(ConstantExpression text) {
        final IntervalSearch search = text.getIntervalSearch();
        assert search != null : "interval IN text bound without its interval search";
        assert search.getTimestampType() == timestampType : "interval search parsed at another precision";
        return search;
    }

    /**
     * Intersects the scan with the intervals of an interval IN, or with their complement for NOT IN.
     */
    private void intersectSearch(IntervalSearch search, boolean negated) {
        final CompiledTickExpression compiledExpr = search.getCompiledExpr();
        if (compiledExpr != null) {
            if (negated) {
                intervals.subtractCompiledTickExpr(compiledExpr);
            } else {
                intervals.intersectCompiledTickExpr(compiledExpr);
            }
        } else if (negated) {
            intervals.subtractIntervals(search.getIntervals());
        } else {
            intervals.intersectIntervals(search.getIntervals());
        }
    }

    private boolean isScalarBound(BoundExpression expression) {
        if (expression instanceof CursorExpression cursor) {
            return isBoundSpeculationAllowed && isTimestampCursor(cursor);
        }
        final int type = ColumnType.tagOf(expression.getDataType());
        return (expression instanceof ConstantExpression || (expression.getFunctionFlags() & BoundExpression.RUNTIME_CONSTANT) != 0)
                && (type == ColumnType.TIMESTAMP || type == ColumnType.INT || type == ColumnType.LONG
                || type == ColumnType.SHORT || type == ColumnType.BYTE || type == ColumnType.NULL);
    }

    private boolean isExactTimestampElement(ConstantExpression constant) {
        final int type = constant.getDataType();
        if (!ColumnType.isTimestamp(type) || type == timestampType || constant.getLongValue() == Numbers.LONG_NULL) {
            return true;
        }
        final long value = constant.getLongValue();
        return ColumnType.isTimestampNano(timestampType)
                ? value >= Long.MIN_VALUE / Micros.MICRO_NANOS && value <= Long.MAX_VALUE / Micros.MICRO_NANOS
                : value % Micros.MICRO_NANOS == 0;
    }

    private boolean isTimestampPoint(ColumnExpression column, BoundExpression bound, int timestampColumnId, int timestampType) {
        if (column.getColumnId() != timestampColumnId || column.getDataType() != timestampType) {
            return false;
        }
        if (bound instanceof ConstantExpression) {
            final int type = bound.getDataType();
            return type == timestampType || type == ColumnType.NULL || isIntegralType(type);
        }
        if (bound instanceof CursorExpression cursor) {
            return isBoundSpeculationAllowed && isTimestampCursor(cursor);
        }
        return isRuntimePoint(bound);
    }

    private boolean isStaticTimestampBound(ColumnExpression column, BoundExpression bound, int timestampType) {
        if (!(bound instanceof ConstantExpression constant)) {
            return false;
        }
        if (constant.getSource() == null && constant.getLiteralText() != null) {
            return false;
        }
        final int type = constant.getDataType();
        final int tag = ColumnType.tagOf(type);
        final boolean isSupported = type == timestampType
                || tag == ColumnType.INT
                || tag == ColumnType.LONG
                || isLosslessPrecisionBound(column, constant, timestampType);
        if (!isSupported) {
            return false;
        }
        final long value = staticTimestampBoundValue(column, constant, timestampType);
        return value != Numbers.LONG_NULL;
    }

    private long staticTimestampBoundValue(ColumnExpression column, ConstantExpression constant, int timestampType) {
        if (isLosslessPrecisionBound(column, constant, timestampType)) {
            return ColumnType.getTimestampDriver(timestampType).from(
                    constant.getLongValue(),
                    ColumnType.getTimestampType(constant.getDataType())
            );
        }
        return pointValue(constant);
    }

    private boolean isStaticTimestampRangeComparison(FunctionExpression call, int timestampColumnId, int timestampType) {
        if (call.getArgumentCount() != 2 || !FunctionResolver.isOrderingOperator(call.getIntrinsicName())) {
            return false;
        }
        final BoundExpression left = call.argumentAt(0);
        final BoundExpression right = call.argumentAt(1);
        if (left instanceof ColumnExpression col && col.isDirectReference()
                && col.getColumnId() == timestampColumnId && col.getDataType() == timestampType) {
            return isStaticTimestampBound(col, right, timestampType);
        }
        return right instanceof ColumnExpression col && col.isDirectReference()
                && col.getColumnId() == timestampColumnId && col.getDataType() == timestampType
                && isStaticTimestampBound(col, left, timestampType);
    }

    private boolean isStaticTimestampBetween(FunctionExpression call, int timestampColumnId, int timestampType) {
        if (!"between".equals(call.getIntrinsicName()) || call.getArgumentCount() != 3) {
            return false;
        }
        if (!(call.argumentAt(0) instanceof ColumnExpression col) || !col.isDirectReference()
                || col.getColumnId() != timestampColumnId || col.getDataType() != timestampType) {
            return false;
        }
        return isStaticTimestampBound(col, call.argumentAt(1), timestampType)
                && isStaticTimestampBound(col, call.argumentAt(2), timestampType);
    }

    private boolean isStaticTimestampRangeBranch(BoundExpression expression, int timestampColumnId, int timestampType) {
        if (!(expression instanceof FunctionExpression call)) {
            return false;
        }
        if (call.isAnd() && call.getArgumentCount() == 2) {
            return isStaticTimestampRangeBranch(call.argumentAt(0), timestampColumnId, timestampType)
                    && isStaticTimestampRangeBranch(call.argumentAt(1), timestampColumnId, timestampType);
        }
        return isStaticTimestampRangeComparison(call, timestampColumnId, timestampType)
                || isStaticTimestampBetween(call, timestampColumnId, timestampType);
    }

    private boolean isTimestampUnion(BoundExpression expression, int timestampColumnId, int timestampType) {
        if (!(expression instanceof FunctionExpression call)) {
            return false;
        }
        if (call.isOr() && call.getArgumentCount() == 2) {
            return isTimestampUnion(call.argumentAt(0), timestampColumnId, timestampType)
                    && isTimestampUnion(call.argumentAt(1), timestampColumnId, timestampType);
        }
        if (call.isAnd() && call.getArgumentCount() == 2) {
            return isStaticTimestampRangeBranch(call, timestampColumnId, timestampType);
        }
        if (isStaticTimestampBetween(call, timestampColumnId, timestampType)
                || isStaticTimestampRangeComparison(call, timestampColumnId, timestampType)) {
            return true;
        }
        if (call.isMembershipTest() && call.getArgumentCount() >= 2) {
            if (!(call.argumentAt(0) instanceof ColumnExpression column) || !column.isDirectReference()
                    || column.getColumnId() != timestampColumnId || column.getDataType() != timestampType) {
                return false;
            }
            for (int i = 1, n = call.getArgumentCount(); i < n; i++) {
                final BoundExpression bound = call.argumentAt(i);
                if (bound instanceof ConstantExpression constant) {
                    if (isUnusableTimestampBound(bound) || ColumnType.isTimestamp(bound.getDataType()) && bound.getDataType() != timestampType
                            || IntervalSearch.isSingleIntervalText(n, bound.getDataType()) && intervalSearch(constant) == null) {
                        return false;
                    }
                } else if (bound instanceof CursorExpression || !isRuntimePoint(bound)) {
                    return false;
                }
            }
            return true;
        }
        if (!call.isEquality()) {
            return false;
        }
        final BoundExpression left = call.argumentAt(0);
        final BoundExpression right = call.argumentAt(1);
        if (left instanceof ColumnExpression column) {
            return isTimestampPoint(column, right, timestampColumnId, timestampType);
        }
        return right instanceof ColumnExpression column
                && isTimestampPoint(column, left, timestampColumnId, timestampType);
    }

    private boolean isUnusableTimestampBound(BoundExpression expression) {
        final int type = ColumnType.tagOf(expression.getDataType());
        return !isScalarBound(expression) && (!(expression instanceof ConstantExpression)
                && (expression.getFunctionFlags() & BoundExpression.RUNTIME_CONSTANT) == 0
                || type != ColumnType.STRING && type != ColumnType.VARCHAR && type != ColumnType.SYMBOL && type != ColumnType.DATE);
    }

    /**
     * The intervals of an IN list element that is text spelling intervals rather than a timestamp, which the binder
     * parsed and attached to it, see {@link IntervalSearch#parseElement}; null for any other element. The binder
     * rejects text that spells neither.
     */
    private @Nullable LongList elementIntervals(ConstantExpression constant) {
        final IntervalSearch search = constant.getIntervalSearch();
        if (search == null) {
            return null;
        }
        assert search.getTimestampType() == timestampType : "interval search parsed at another precision";
        return search.getIntervals();
    }

    /**
     * Keeps {@code predicate} in the residual, although the intervals narrow the rows by it.
     */
    private BoundExpression keepNarrowing(BoundExpression predicate) {
        isNarrowing = true;
        return predicate;
    }

    /**
     * Returns an input schema that includes {@code timestampColumnId} so monotonic operands can instantiate
     * even after {@link io.questdb.griffin.optimiser.AccessPathPlanning} pruned the unused designated timestamp
     * from the scan's output. Allocates a fresh schema on that cold path so {@link IntervalModelTemplate} can
     * safely retain it across cached executions.
     */
    private @Nullable OutputSchema monotonicInput(@Nullable OutputSchema input, int timestampColumnId) {
        if (input == null || input.getColumnIndexById(timestampColumnId) >= 0) {
            return input;
        }
        final OutputSchema augmented = new OutputSchema();
        augmented.addColumnsFrom(input);
        augmented.add(timestampColumnId, "ts", timestampType, false);
        return augmented;
    }

    /**
     * The function of a runtime bound. The bound tree records the conversion of the text a comparison of the timestamp
     * reads, see {@link TemporalTextFunctionFactory}, so text arrives converted at the precision of the timestamp, read
     * as the comparison declares, which the runtime interval model reads from its ceiling to its value, see
     * {@link Function#getTimestampCeil}.
     */
    private Function runtimeBound(BoundExpression bound, OutputSchema input, SqlExecutionContext executionContext) throws SqlException {
        final Function function = bounds.instantiate(bound, input, executionContext);
        assert !ColumnType.isVarcharOrString(function.getType()) : "runtime bound of unconverted text";
        return function;
    }

    private void setBetweenBoundary(BoundExpression bound, OutputSchema input, SqlExecutionContext executionContext)
            throws SqlException {
        if (bound instanceof ConstantExpression constant) {
            final int type = constant.getDataType();
            if (ColumnType.isTimestamp(type) && type != timestampType) {
                final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
                final int constantType = ColumnType.getTimestampType(type);
                intervals.setBetweenBoundary(driver.ceilFrom(constant.getLongValue(), constantType),
                        driver.floorFrom(constant.getLongValue(), constantType));
            } else {
                final long value = timestampValue(constant);
                intervals.setBetweenBoundary(value, value);
            }
            return;
        }
        final Function function = boundFunction(bound, input, executionContext);
        try {
            intervals.setBetweenBoundary(function, bound.getPosition());
        } catch (Throwable th) {
            if (!intervals.isBetweenBoundaryFunctionConsumed()) {
                Misc.free(function, th);
            }
            throw th;
        }
    }

    /**
     * The designated timestamp a call reads as itself, through calls the binder records as their timestamp argument
     * itself, see {@link FunctionExpression#isOrderIdentity}: the column as a reference that is not direct, as the binder
     * binds an identity cast. Null for any other operand.
     */
    private ColumnExpression timestampIdentity(BoundExpression operand, int timestampColumnId) {
        return operand instanceof FunctionExpression
                && LogicalPlans.skipIdentities(operand) instanceof ColumnExpression column
                && column.getColumnId() == timestampColumnId
                ? identityColumn.of(column.getColumnId(), column.getDataType(), operand.getPosition(), false, true) : null;
    }

    /**
     * The value of a constant compared with the scan's timestamp at its precision. The binder reads text compared with
     * a timestamp into a TIMESTAMP constant, or into the intervals it spells, see {@link #elementIntervals}, so no text
     * reaches here.
     */
    private long timestampValue(ConstantExpression constant) {
        final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
        return switch (ColumnType.tagOf(constant.getDataType())) {
            case ColumnType.STRING, ColumnType.SYMBOL, ColumnType.VARCHAR ->
                    throw new IllegalStateException("text compared with the timestamp that the binder did not read");
            case ColumnType.DATE -> driver.fromDate(constant.getLongValue());
            default -> constantBoundValue(constant, driver);
        };
    }

    /**
     * Unions an IN list element: the intervals it spells when it is {@link #elementIntervals interval text},
     * otherwise the timestamp it spells.
     */
    private void unionElement(ConstantExpression constant) throws SqlException {
        final LongList elementIntervals = elementIntervals(constant);
        if (elementIntervals != null) {
            intervals.unionIntervals(elementIntervals);
        } else {
            final long value = timestampValue(constant);
            intervals.union(value, value);
        }
    }

    /**
     * Unions the intervals of an interval IN, see {@link #intersectSearch}.
     */
    private void unionSearch(IntervalSearch search) {
        if (search.getCompiledExpr() != null) {
            intervals.unionCompiledTickExpr(search.getCompiledExpr());
        } else {
            intervals.unionIntervals(search.getIntervals());
        }
    }

    private boolean narrowStaticRangeBranch(FunctionExpression call, int timestampColumnId, Interval target) {
        if (call.isAnd() && call.getArgumentCount() == 2) {
            return narrowStaticRangeBranch((FunctionExpression) call.argumentAt(0), timestampColumnId, target)
                    && narrowStaticRangeBranch((FunctionExpression) call.argumentAt(1), timestampColumnId, target);
        }
        if ("between".equals(call.getIntrinsicName()) && call.getArgumentCount() == 3) {
            final ColumnExpression col = (ColumnExpression) call.argumentAt(0);
            final long a = staticTimestampBoundValue(col, (ConstantExpression) call.argumentAt(1), timestampType);
            final long b = staticTimestampBoundValue(col, (ConstantExpression) call.argumentAt(2), timestampType);
            final long lo = Math.min(a, b);
            final long hi = Math.max(a, b);
            final long newLo = Math.max(target.getLo(), lo);
            final long newHi = Math.min(target.getHi(), hi);
            if (newLo > newHi) {
                return false;
            }
            target.of(newLo, newHi);
            return true;
        }
        final String op = call.getIntrinsicName();
        final BoundExpression left = call.argumentAt(0);
        final BoundExpression right = call.argumentAt(1);
        final boolean isReversed = !(left instanceof ColumnExpression l && l.getColumnId() == timestampColumnId);
        final ColumnExpression col = (ColumnExpression) (isReversed ? right : left);
        final long value = staticTimestampBoundValue(col, (ConstantExpression) (isReversed ? left : right), timestampType);
        final boolean isLower;
        final boolean isStrict;
        switch (op) {
            case "<", "<=" -> {
                isLower = isReversed;
                isStrict = "<".equals(op);
            }
            case ">", ">=" -> {
                isLower = !isReversed;
                isStrict = ">".equals(op);
            }
            default -> {
                return false;
            }
        }
        final long lo;
        final long hi;
        if (isLower) {
            if (isStrict && value == Long.MAX_VALUE) {
                return false;
            }
            lo = isStrict ? value + 1 : value;
            hi = Long.MAX_VALUE;
        } else {
            lo = Long.MIN_VALUE;
            hi = isStrict ? value - 1 : value;
        }
        final long newLo = Math.max(target.getLo(), lo);
        final long newHi = Math.min(target.getHi(), hi);
        if (newLo > newHi) {
            return false;
        }
        target.of(newLo, newHi);
        return true;
    }

    private void unionTimestampPredicates(FunctionExpression call, int timestampColumnId, OutputSchema input, SqlExecutionContext executionContext) throws SqlException {
        if (call.isOr()) {
            unionTimestampPredicates((FunctionExpression) call.argumentAt(0), timestampColumnId, input, executionContext);
            unionTimestampPredicates((FunctionExpression) call.argumentAt(1), timestampColumnId, input, executionContext);
        } else if (call.isAnd() || "between".equals(call.getIntrinsicName()) || FunctionResolver.isOrderingOperator(call.getIntrinsicName())) {
            interval.of(Long.MIN_VALUE, Long.MAX_VALUE);
            if (narrowStaticRangeBranch(call, timestampColumnId, interval)) {
                intervals.union(interval.getLo(), interval.getHi());
            }
        } else if (call.isMembershipTest()) {
            if (call.argumentAt(1) instanceof ConstantExpression constant
                    && IntervalSearch.isSingleIntervalText(call.getArgumentCount(), constant.getDataType())) {
                final IntervalSearch search = intervalSearch(constant);
                assert search != null : "union of text without its interval search";
                unionSearch(search);
            } else {
                for (int i = call.getArgumentCount() - 1; i > 0; i--) {
                    final BoundExpression bound = call.argumentAt(i);
                    if (bound instanceof ConstantExpression constant) {
                        unionElement(constant);
                    } else {
                        intervals.unionRuntimeTimestamp(bounds.instantiate(bound, input, executionContext), bound.getPosition());
                    }
                }
            }
        } else {
            final BoundExpression bound = call.argumentAt(0) instanceof ColumnExpression ? call.argumentAt(1) : call.argumentAt(0);
            if (bound instanceof ConstantExpression constant) {
                final long value = pointValue(constant);
                intervals.union(value, value);
            } else {
                intervals.unionRuntimeTimestamp(boundFunction(bound, input, executionContext), bound.getPosition());
            }
        }
    }

    private void verifyAnalysis(BoundExpression predicate, int timestampColumnId, int timestampType, boolean hasParquetPartitions, int depth,
                                boolean isBatch, BoundExpressionRewriter rewriter, BoundExpression residual) {
        if (analysis == null) {
            analysis = new IntervalAnalysis(configuration);
        }
        try {
            analysis.analyse(predicate, timestampColumnId, timestampType, hasParquetPartitions, depth, rewriter, isBatch);
        } catch (SqlException | CairoException e) {
            throw new AssertionError("interval analysis fails where extraction succeeds", e);
        }
        if (analysis.hasIntervalFilters() != intervals.hasIntervalFilters() || analysis.isStatic() != intervals.isStatic()
                || !analysis.getStaticIntervals().equals(intervals.getStaticIntervals())
                || !isSameResidual(analysis.getResidual(), residual)) {
            throw new AssertionError("interval analysis differs from the extracted intervals");
        }
    }

    /**
     * The residual of the predicate; throws as {@link #extract} would.
     */
    BoundExpression analyse(BoundExpression predicate, int timestampColumnId, int timestampType, boolean hasParquetPartitions, int depth,
                            IntervalBoundSource bounds, BoundExpressionRewriter rewriter, boolean isBatch) throws SqlException {
        return extract(predicate, timestampColumnId, timestampType, hasParquetPartitions, depth < MAX_SPECULATIVE_SCALAR_BOUND_DEPTH, isBatch, bounds, null, rewriter, null);
    }

    RuntimeIntervalModelBuilder getIntervals() {
        return intervals;
    }

    int getTimestampType() {
        return timestampType;
    }

    /**
     * Whether the intervals read {@code conjunct}, a conjunct of the predicate the last extraction read: they implement
     * it, or narrow the rows by it while the residual keeps it, as for a monotonic function of the timestamp, whose
     * inversion a runtime bound can decline.
     */
    boolean isIntervalBound(BoundExpression conjunct) {
        for (int i = 0, n = boundConjuncts.size(); i < n; i++) {
            if (boundConjuncts.getQuick(i) == conjunct) {
                return true;
            }
        }
        return false;
    }
}
