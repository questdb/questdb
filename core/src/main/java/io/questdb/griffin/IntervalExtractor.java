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
import io.questdb.griffin.model.IntervalUtils;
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
import io.questdb.std.IntList;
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
    private static final int BRANCH_EMPTY_EXACT = 1;
    private static final int BRANCH_EMPTY_INEXACT = 2;
    private static final int BRANCH_EXACT = 3;
    private static final int BRANCH_SUPERSET = 4;
    private static final int BRANCH_TAUTOLOGY_EXACT = 5;
    private static final int BRANCH_UNCONSTRAINED = 0;
    private static final int MAX_OR_TREE_DEPTH = 64;
    // Each timestamp of a union decodes a page of every column of a Parquet partition, however many of them share the
    // page, so a longer union costs more than a filter over the rows the other conjuncts leave.
    private static final int MAX_PARQUET_UNION_SIZE = 50;
    private static final int MAX_RETAINED_BUILDERS = 64;
    private static final int MAX_RETAINED_SCRATCH_CAPACITY = 1024;
    private static final int MAX_SPECULATIVE_SCALAR_BOUND_DEPTH = 4;
    private final ObjList<RuntimeIntervalModelBuilder> builderPool = new ObjList<>();
    private final CairoConfiguration configuration;
    private final ObjList<BoundExpression> conjuncts = new ObjList<>();
    private final ObjList<BoundExpression> flattenStack = new ObjList<>();
    private final ColumnExpression identityColumn = new ColumnExpression();
    private final Interval interval;
    private final boolean isNestedOffset;
    private final ObjList<BoundExpression> orTreeNodes = new ObjList<>();
    private final LongList points = new LongList();
    private final RuntimeIntervalModelBuilder rootIntervals = new RuntimeIntervalModelBuilder();
    private final LongList tempInvertedIntervals = new LongList();
    private final IntList traverseArgIndices = new IntList();
    private IntervalAnalysis analysis;
    private IntervalBoundSource bounds;
    private boolean hasParquetPartitions;
    private RuntimeIntervalModelBuilder intervals = rootIntervals;
    private boolean isBoundSpeculationAllowed;
    private boolean isInOrSubtree;
    private boolean isIntrinsicFalse;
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
        isIntrinsicFalse = false;
        isInOrSubtree = false;
        bounds = null;
        isBoundSpeculationAllowed = false;
        timestampType = 0;
        intervals = rootIntervals;
        conjuncts.clearAndTrim(Trimmable.MAX_RETAINED_CAPACITY);
        identityColumn.clear();
        points.clearAndTrim(Trimmable.MAX_RETAINED_CAPACITY);
        tempInvertedIntervals.clearAndTrim(MAX_RETAINED_SCRATCH_CAPACITY);
        flattenStack.clear();
        if (flattenStack.capacity() > MAX_RETAINED_SCRATCH_CAPACITY) {
            flattenStack.restoreInitialCapacity();
        }
        orTreeNodes.clear();
        if (orTreeNodes.capacity() > MAX_RETAINED_SCRATCH_CAPACITY) {
            orTreeNodes.restoreInitialCapacity();
        }
        traverseArgIndices.clear();
        if (traverseArgIndices.capacity() > MAX_RETAINED_SCRATCH_CAPACITY) {
            traverseArgIndices.restoreInitialCapacity();
        }
        Throwable failure = Misc.clearBestEffort(null, offsetIntervals);
        for (int i = 0, n = builderPool.size(); i < n; i++) {
            failure = Misc.clearBestEffort(failure, builderPool.getQuick(i));
        }
        if (builderPool.size() > MAX_RETAINED_BUILDERS) {
            builderPool.setPos(MAX_RETAINED_BUILDERS);
        }
        failure = Misc.clearBestEffort(failure, rootIntervals);
        failure = Misc.clearBestEffort(failure, analysis);
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Returns only the conjuncts the intervals do not implement.
     *
     * @param hasParquetPartitions whether the table has Parquet partitions, see {@link #isOversizedParquetUnion}
     * @param depth                the generation depth of the scan's query level, which caps sub-query bound speculation
     */
    public BoundExpression extract(BoundExpression predicate, int timestampColumnId, OutputSchema input, boolean hasParquetPartitions,
                                   IntervalBoundSource bounds, BoundExpressionRewriter rewriter, int depth,
                                   SqlExecutionContext executionContext) throws SqlException {
        final int timestampType = input.getColumnType(input.getColumnIndexById(timestampColumnId));
        final BoundExpression residual = extract(predicate, timestampColumnId, timestampType, hasParquetPartitions,
                depth < MAX_SPECULATIVE_SCALAR_BOUND_DEPTH, bounds, input, rewriter, executionContext);
        if (ParanoiaState.PLAN_PARANOIA_MODE) {
            verifyAnalysis(predicate, timestampColumnId, timestampType, hasParquetPartitions, depth, rewriter, residual);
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

    private static boolean isSameStaticUpperBound(IntervalAnalysis analysis, RuntimeIntervalModelBuilder intervals) {
        final LongList expected = analysis.getStaticUpperBoundIntervals();
        final LongList actual = intervals.getStaticUpperBoundIntervals();
        if (expected == null || actual == null) {
            return expected == actual;
        }
        final int limit = analysis.getStaticUpperBoundLimit();
        if (limit != intervals.getStaticUpperBoundLimit()) {
            return false;
        }
        for (int i = 0; i < limit; i++) {
            if (expected.getQuick(i) != actual.getQuick(i)) {
                return false;
            }
        }
        return true;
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

    private static boolean isSameOffset(FunctionExpression leftOffset, FunctionExpression rightOffset) {
        BoundExpression left = leftOffset;
        BoundExpression right = rightOffset;
        while (left instanceof FunctionExpression l && right instanceof FunctionExpression r) {
            if (!l.isProjectedOffset()) {
                return false;
            }
            // hasMixedProjectedOffsets() validates the reference offset against itself first, so every
            // inner call along rightOffset already passed the isProjectedOffset() check above.
            assert r.isProjectedOffset() : "non-projected call inside validated reference offset chain";
            if (offsetUnit(l) != offsetUnit(r) || offsetStride(l) != offsetStride(r)) {
                return false;
            }
            left = offsetTimestamp(l);
            right = offsetTimestamp(r);
        }
        return left instanceof ColumnExpression l && right instanceof ColumnExpression r
                && l.getColumnId() == r.getColumnId();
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

    private static long pointValue(ConstantExpression constant) {
        return switch (ColumnType.tagOf(constant.getDataType())) {
            case ColumnType.NULL -> Numbers.LONG_NULL;
            case ColumnType.INT, ColumnType.SHORT, ColumnType.BYTE -> Numbers.intToLong((int) constant.getLongValue());
            default -> constant.getLongValue();
        };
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

    private RuntimeIntervalModelBuilder borrowBuilder() {
        final RuntimeIntervalModelBuilder builder = builderPool.size() > 0
                ? builderPool.popLast()
                : new RuntimeIntervalModelBuilder();
        builder.of(timestampType, PartitionBy.NONE, configuration);
        return builder;
    }

    private Function boundFunction(BoundExpression bound, OutputSchema input, SqlExecutionContext executionContext) throws SqlException {
        return bound instanceof CursorExpression cursor ? bounds.instantiateTimestampCursor(cursor, input, executionContext)
                : runtimeBound(bound, input, executionContext);
    }

    private BoundExpression extract(BoundExpression predicate, int timestampColumnId, int timestampType, boolean hasParquetPartitions,
                                    boolean isBoundSpeculationAllowed, IntervalBoundSource bounds, OutputSchema input,
                                    BoundExpressionRewriter rewriter, SqlExecutionContext executionContext) throws SqlException {
        of(timestampType);
        this.hasParquetPartitions = hasParquetPartitions;
        this.isBoundSpeculationAllowed = isBoundSpeculationAllowed;
        this.bounds = bounds;
        final int sharedMark = bounds.getSharedBoundMark();
        boolean isSucceeded = false;
        try {
            final BoundExpression residual;
            if (!(predicate instanceof FunctionExpression call) || !call.isAnd()) {
                residual = intersect(predicate, timestampColumnId, input, rewriter, executionContext);
            } else {
                LogicalPlans.collectConjuncts(call, conjuncts);
                boolean isChanged = false;
                for (int i = conjuncts.size() - 1; i > -1; i--) {
                    final BoundExpression conjunct = conjuncts.getQuick(i);
                    // On Parquet partitions, pass over a long union once a conjunct after it bounds the timestamp.
                    if (intervals.hasIntervalFilters() && isOversizedParquetUnion(conjunct)) {
                        continue;
                    }
                    final BoundExpression remaining = intersect(conjunct, timestampColumnId, input, rewriter, executionContext);
                    conjuncts.setQuick(i, remaining);
                    isChanged |= remaining != conjunct;
                }
                // Rewrite descriptions only. The original preparation still owns its
                // complete closure; generation independently instantiates the residual.
                residual = isChanged ? rewriter.replaceConjuncts(call, conjuncts) : call;
            }
            if (!isNestedOffset) {
                final boolean isLiveModel = intervals.hasIntervalFilters() && !intervals.isEmptySet() && !isIntrinsicFalse;
                bounds.reconcileSharedBounds(sharedMark, isLiveModel);
            }
            isSucceeded = true;
            return residual;
        } finally {
            if (!isSucceeded) {
                bounds.rollbackSharedBounds(sharedMark, false);
            }
        }
    }

    private int extractSubtree(
            BoundExpression node,
            int timestampColumnId,
            OutputSchema input,
            BoundExpressionRewriter rewriter,
            SqlExecutionContext executionContext,
            int orDepth
    ) throws SqlException {
        if (node == null || orDepth > MAX_OR_TREE_DEPTH) {
            return BRANCH_UNCONSTRAINED;
        }
        if (node instanceof FunctionExpression call && call.getArgumentCount() >= 2) {
            if (call.isAnd()) {
                final int sliceStart = orTreeNodes.size();
                final int sharedMark = bounds.getSharedBoundMark();
                flattenSameOperatorChain(call, false);
                final int sliceEnd = orTreeNodes.size();
                try {
                    boolean isAllExact = true;
                    boolean isAnyEmpty = false;
                    boolean isAnyConstrained = false;
                    boolean isAnyTautology = false;
                    for (int i = sliceStart; i < sliceEnd; i++) {
                        final BoundExpression conjunct = orTreeNodes.getQuick(i);
                        final int outcome = extractSubtree(conjunct, timestampColumnId, input, rewriter, executionContext, orDepth + 1);
                        switch (outcome) {
                            case BRANCH_EXACT -> isAnyConstrained = true;
                            case BRANCH_SUPERSET -> {
                                isAnyConstrained = true;
                                isAllExact = false;
                            }
                            case BRANCH_EMPTY_EXACT -> isAnyEmpty = true;
                            case BRANCH_EMPTY_INEXACT -> {
                                isAnyEmpty = true;
                                isAllExact = false;
                            }
                            case BRANCH_TAUTOLOGY_EXACT -> isAnyTautology = true;
                            default -> isAllExact = false;
                        }
                        if (intervals.isEmptySet() || isIntrinsicFalse) {
                            isAnyEmpty = true;
                        }
                    }
                    if (isAnyEmpty || intervals.isEmptySet()) {
                        bounds.rollbackSharedBounds(sharedMark, true);
                        intervals.freeAndClear();
                        intervals.intersectEmpty();
                        isIntrinsicFalse = true;
                        return isAllExact ? BRANCH_EMPTY_EXACT : BRANCH_EMPTY_INEXACT;
                    }
                    if (!isAnyConstrained || !intervals.hasIntervalFilters()) {
                        bounds.rollbackSharedBounds(sharedMark, true);
                        intervals.freeAndClear();
                        return (isAllExact && isAnyTautology) ? BRANCH_TAUTOLOGY_EXACT : BRANCH_UNCONSTRAINED;
                    }
                    return isAllExact ? BRANCH_EXACT : BRANCH_SUPERSET;
                } catch (Throwable th) {
                    bounds.rollbackSharedBounds(sharedMark, false);
                    throw th;
                } finally {
                    orTreeNodes.setPos(sliceStart);
                }
            }

            if (call.isOr()) {
                final int sliceStart = orTreeNodes.size();
                flattenSameOperatorChain(call, true);
                final int sliceEnd = orTreeNodes.size();
                // Bail out early if any branch does not reference the designated timestamp at all.
                for (int i = sliceStart; i < sliceEnd; i++) {
                    if (!referencesTimestamp(orTreeNodes.getQuick(i), timestampColumnId)) {
                        orTreeNodes.setPos(sliceStart);
                        return BRANCH_UNCONSTRAINED;
                    }
                }
                final int sharedMark = bounds.getSharedBoundMark();
                final RuntimeIntervalModelBuilder prevIntervals = intervals;
                final boolean prevIntrinsicFalse = isIntrinsicFalse;
                final RuntimeIntervalModelBuilder orBuilder = borrowBuilder();
                final RuntimeIntervalModelBuilder branchBuilder = borrowBuilder();
                boolean isMerged = false;
                Throwable primaryFailure = null;
                try {
                    boolean isAllExact = true;
                    boolean isAnyNonEmpty = false;
                    boolean isAnyTautology = false;
                    for (int i = sliceStart; i < sliceEnd; i++) {
                        final BoundExpression branch = orTreeNodes.getQuick(i);
                        branchBuilder.freeAndClear();
                        intervals = branchBuilder;
                        isIntrinsicFalse = false;
                        final int branchSharedMark = bounds.getSharedBoundMark();
                        final int outcome = extractSubtree(branch, timestampColumnId, input, rewriter, executionContext, orDepth + 1);
                        switch (outcome) {
                            case BRANCH_EMPTY_EXACT -> branchBuilder.freeAndClear();
                            case BRANCH_EMPTY_INEXACT -> {
                                branchBuilder.freeAndClear();
                                isAllExact = false;
                            }
                            case BRANCH_TAUTOLOGY_EXACT -> {
                                branchBuilder.freeAndClear();
                                isAnyTautology = true;
                            }
                            case BRANCH_EXACT -> {
                                isAnyNonEmpty = true;
                                if (isAnyTautology) {
                                    bounds.rollbackSharedBounds(branchSharedMark, false);
                                    branchBuilder.freeAndClear();
                                } else {
                                    orBuilder.appendOrBranch(branchBuilder, call.getPosition());
                                }
                            }
                            case BRANCH_SUPERSET -> {
                                isAnyNonEmpty = true;
                                isAllExact = false;
                                if (isAnyTautology) {
                                    bounds.rollbackSharedBounds(branchSharedMark, true);
                                    branchBuilder.freeAndClear();
                                } else {
                                    orBuilder.appendOrBranch(branchBuilder, call.getPosition());
                                }
                            }
                            default -> {
                                assert outcome == BRANCH_UNCONSTRAINED;
                                bounds.rollbackSharedBounds(sharedMark, true);
                                return BRANCH_UNCONSTRAINED;
                            }
                        }
                    }

                    intervals = prevIntervals;
                    isIntrinsicFalse = prevIntrinsicFalse;

                    if (isAnyTautology) {
                        bounds.rollbackSharedBounds(sharedMark, !isAllExact);
                        return isAllExact ? BRANCH_TAUTOLOGY_EXACT : BRANCH_UNCONSTRAINED;
                    }

                    if (!isAnyNonEmpty) {
                        bounds.rollbackSharedBounds(sharedMark, !isAllExact);
                        intervals.intersectEmpty();
                        isIntrinsicFalse = true;
                        return isAllExact ? BRANCH_EMPTY_EXACT : BRANCH_EMPTY_INEXACT;
                    }

                    orBuilder.finishOrUnion();

                    if (orBuilder.isFullDomain()) {
                        bounds.rollbackSharedBounds(sharedMark, !isAllExact);
                        orBuilder.freeAndClear();
                        isMerged = true;
                        return isAllExact ? BRANCH_TAUTOLOGY_EXACT : BRANCH_UNCONSTRAINED;
                    }

                    intervals.intersectBuilder(orBuilder);
                    isMerged = true;
                    if (intervals.isEmptySet()) {
                        bounds.rollbackSharedBounds(sharedMark, !isAllExact);
                        isIntrinsicFalse = true;
                        return isAllExact ? BRANCH_EMPTY_EXACT : BRANCH_EMPTY_INEXACT;
                    }
                    return isAllExact ? BRANCH_EXACT : BRANCH_SUPERSET;
                } catch (Throwable th) {
                    primaryFailure = th;
                    throw th;
                } finally {
                    intervals = prevIntervals;
                    isIntrinsicFalse = prevIntrinsicFalse;
                    orTreeNodes.setPos(sliceStart);
                    if (!isMerged) {
                        bounds.rollbackSharedBounds(sharedMark, primaryFailure == null);
                    }
                    Throwable failure = branchBuilder.freeAndClearBestEffort(primaryFailure);
                    failure = orBuilder.freeAndClearBestEffort(failure);
                    releaseBuilder(branchBuilder);
                    releaseBuilder(orBuilder);
                    if (primaryFailure == null) {
                        CairoException.rethrowCleanupFailure(failure);
                    }
                }
            }
        }

        // Leaf predicate
        if (!(node instanceof FunctionExpression call)) {
            return BRANCH_UNCONSTRAINED;
        }
        final boolean hadIntervalsBefore = intervals.hasIntervalFilters();
        final BoundExpression remaining = intersectLeaf(call, timestampColumnId, input, rewriter, executionContext);
        if (intervals.isEmptySet() || isIntrinsicFalse) {
            intervals.intersectEmpty();
            isIntrinsicFalse = true;
            return remaining == null ? BRANCH_EMPTY_EXACT : BRANCH_EMPTY_INEXACT;
        }
        if (remaining == null) {
            return intervals.hasIntervalFilters() ? BRANCH_EXACT : BRANCH_TAUTOLOGY_EXACT;
        }
        return (!hadIntervalsBefore && intervals.hasIntervalFilters()) ? BRANCH_SUPERSET : BRANCH_UNCONSTRAINED;
    }

    private @Nullable FunctionExpression findProjectedOffset(FunctionExpression root) {
        final int stackMark = flattenStack.size();
        final int indexMark = traverseArgIndices.size();
        FunctionExpression call = root;
        int argIndex = 0;
        try {
            while (true) {
                if (argIndex == 0 && call.isProjectedOffset()) {
                    return call;
                }
                final int count = call.getArgumentCount();
                if (argIndex < count) {
                    final BoundExpression arg = call.argumentAt(argIndex++);
                    if (arg instanceof FunctionExpression child) {
                        if (argIndex < count) {
                            flattenStack.add(call);
                            traverseArgIndices.add(argIndex);
                        }
                        call = child;
                        argIndex = 0;
                    }
                } else if (flattenStack.size() > stackMark) {
                    final int top = flattenStack.size() - 1;
                    call = (FunctionExpression) flattenStack.getQuick(top);
                    flattenStack.setPos(top);
                    final int indexTop = traverseArgIndices.size() - 1;
                    argIndex = traverseArgIndices.getQuick(indexTop);
                    traverseArgIndices.setPos(indexTop);
                } else {
                    return null;
                }
            }
        } finally {
            flattenStack.setPos(stackMark);
            traverseArgIndices.setPos(indexMark);
        }
    }

    private void flattenSameOperatorChain(BoundExpression root, boolean isOr) {
        final int stackMark = flattenStack.size();
        flattenStack.add(root);
        try {
            while (flattenStack.size() > stackMark) {
                final int top = flattenStack.size() - 1;
                final BoundExpression cur = flattenStack.getQuick(top);
                flattenStack.setPos(top);
                if (cur instanceof FunctionExpression call
                        && call.getArgumentCount() >= 2
                        && (isOr ? call.isOr() : call.isAnd())) {
                    // Push right-to-left so operands are processed in left-to-right SQL order.
                    for (int i = call.getArgumentCount() - 1; i >= 0; i--) {
                        flattenStack.add(call.argumentAt(i));
                    }
                } else {
                    orTreeNodes.add(cur);
                }
            }
        } finally {
            flattenStack.setPos(stackMark);
        }
    }

    private boolean hasMixedProjectedOffsets(FunctionExpression predicate, FunctionExpression offset, int timestampColumnId) {
        final int stackMark = flattenStack.size();
        final int indexMark = traverseArgIndices.size();
        FunctionExpression call = predicate;
        int argIndex = 0;
        try {
            while (true) {
                if (argIndex == 0 && call.isProjectedOffset()) {
                    if (!isSameOffset(call, offset)) {
                        return true;
                    }
                    argIndex = call.getArgumentCount();
                }
                final int count = call.getArgumentCount();
                if (argIndex < count) {
                    final BoundExpression arg = call.argumentAt(argIndex++);
                    if (arg instanceof ColumnExpression column) {
                        if (column.getColumnId() == timestampColumnId) {
                            return true;
                        }
                    } else if (arg instanceof FunctionExpression child) {
                        if (argIndex < count) {
                            flattenStack.add(call);
                            traverseArgIndices.add(argIndex);
                        }
                        call = child;
                        argIndex = 0;
                    }
                } else if (flattenStack.size() > stackMark) {
                    final int top = flattenStack.size() - 1;
                    call = (FunctionExpression) flattenStack.getQuick(top);
                    flattenStack.setPos(top);
                    final int indexTop = traverseArgIndices.size() - 1;
                    argIndex = traverseArgIndices.getQuick(indexTop);
                    traverseArgIndices.setPos(indexTop);
                } else {
                    return false;
                }
            }
        } finally {
            flattenStack.setPos(stackMark);
            traverseArgIndices.setPos(indexMark);
        }
    }

    /**
     * Intersects the intervals with those of the conjunct and returns what they leave of it.
     */
    private BoundExpression intersect(BoundExpression conjunct, int timestampColumnId, OutputSchema input,
                                      BoundExpressionRewriter rewriter, SqlExecutionContext executionContext) throws SqlException {
        if (!(conjunct instanceof FunctionExpression call)) {
            return conjunct;
        }
        if (call.isOr() && call.getArgumentCount() >= 2) {
            return intersectOr(call, timestampColumnId, input, rewriter, executionContext);
        }
        return intersectLeaf(call, timestampColumnId, input, rewriter, executionContext);
    }

    private BoundExpression intersectLeaf(FunctionExpression call, int timestampColumnId, OutputSchema input,
                                          BoundExpressionRewriter rewriter, SqlExecutionContext executionContext) throws SqlException {
        final FunctionExpression offset = findProjectedOffset(call);
        if (offset != null) {
            return intersectOffset(call, offset, timestampColumnId, input, rewriter, executionContext);
        }
        final String operator = call.getName();
        if ("between".equals(operator) && call.getArgumentCount() == 3) {
            return intersectBetween(call, false, timestampColumnId, input, executionContext);
        }
        if (call.isMembershipTest() && call.getArgumentCount() >= 2) {
            return intersectIn(call, false, timestampColumnId, input, executionContext);
        }
        if ("not".equals(operator) && call.getArgumentCount() == 1
                && call.argumentAt(0) instanceof FunctionExpression negated) {
            final BoundExpression remaining;
            if ("between".equals(negated.getName()) && negated.getArgumentCount() == 3) {
                remaining = intersectBetween(negated, true, timestampColumnId, input, executionContext);
            } else if (negated.isMembershipTest() && negated.getArgumentCount() >= 2) {
                remaining = intersectIn(negated, true, timestampColumnId, input, executionContext);
            } else if (negated.getArgumentCount() == 2 && FunctionResolver.isOrderingOperator(negated.getName())) {
                remaining = intersectComparison(negated, true, timestampColumnId, input, executionContext);
            } else {
                return call;
            }
            return remaining == null ? null : call;
        }
        if (call.getArgumentCount() != 2) {
            return call;
        }
        return intersectComparison(call, false, timestampColumnId, input, executionContext);
    }

    /**
     * Whether {@code conjunct} is an OR or multi-element IN over the designated timestamp (not a projected offset)
     * with more than {@link #MAX_PARQUET_UNION_SIZE} union members on a table with Parquet partitions.
     */
    private boolean isOversizedParquetUnion(BoundExpression conjunct) {
        if (!hasParquetPartitions || !(conjunct instanceof FunctionExpression root)
                || !(root.isOr() || root.isMembershipTest() && root.getArgumentCount() > 2)
                || findProjectedOffset(root) != null) {
            return false;
        }
        final int stackMark = flattenStack.size();
        int size = 0;
        flattenStack.add(root);
        try {
            while (flattenStack.size() > stackMark) {
                final int top = flattenStack.size() - 1;
                final BoundExpression cur = flattenStack.getQuick(top);
                flattenStack.setPos(top);
                if (cur instanceof FunctionExpression call) {
                    if (call.isMembershipTest()) {
                        size += call.getArgumentCount() - 1;
                    } else if (call.isOr()) {
                        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                            flattenStack.add(call.argumentAt(i));
                        }
                        continue;
                    } else {
                        size++;
                    }
                } else {
                    size++;
                }
                if (size > MAX_PARQUET_UNION_SIZE) {
                    return true;
                }
            }
            return false;
        } finally {
            flattenStack.setPos(stackMark);
        }
    }

    private BoundExpression intersectOr(FunctionExpression call, int timestampColumnId, OutputSchema input,
                                        BoundExpressionRewriter rewriter, SqlExecutionContext executionContext) throws SqlException {
        final boolean prevInOrSubtree = isInOrSubtree;
        final RuntimeIntervalModelBuilder prevIntervals = intervals;
        final boolean prevIntrinsicFalse = isIntrinsicFalse;
        final int sharedMark = bounds.getSharedBoundMark();
        final RuntimeIntervalModelBuilder orBuilder = borrowBuilder();
        boolean isCommitted = false;
        Throwable primaryFailure = null;
        isInOrSubtree = true;
        intervals = orBuilder;
        isIntrinsicFalse = false;
        try {
            final int outcome = extractSubtree(call, timestampColumnId, input, rewriter, executionContext, 0);
            intervals = prevIntervals;
            isIntrinsicFalse = prevIntrinsicFalse;
            switch (outcome) {
                case BRANCH_UNCONSTRAINED -> {
                    return call;
                }
                case BRANCH_TAUTOLOGY_EXACT -> {
                    // Exact full-domain tautology (e.g. ts < t OR ts >= t): drop from residual
                    // without adding [MIN, MAX] so scans stay on FullPartitionFrameCursor.
                    bounds.rollbackSharedBounds(sharedMark, false);
                    orBuilder.freeAndClear();
                    isCommitted = true;
                    return null;
                }
                case BRANCH_EMPTY_EXACT -> {
                    bounds.rollbackSharedBounds(sharedMark, false);
                    orBuilder.freeAndClear();
                    intersectEmpty();
                    isCommitted = true;
                    return null;
                }
                case BRANCH_EMPTY_INEXACT -> {
                    // Empty on the timestamp axis while keeping residual predicates.
                    bounds.rollbackSharedBounds(sharedMark, true);
                    orBuilder.freeAndClear();
                    intervals.intersectEmpty();
                    isCommitted = true;
                    return call;
                }
                default -> {
                    final boolean isExact = outcome == BRANCH_EXACT;
                    if (isExact) {
                        bounds.clearSharedBounds(sharedMark);
                    }
                    intervals.intersectBuilder(orBuilder);
                    isCommitted = true;
                    if (intervals.isEmptySet()) {
                        bounds.rollbackSharedBounds(sharedMark, !isExact);
                        if (isExact) {
                            isIntrinsicFalse = true;
                            return null;
                        }
                        return call;
                    }
                    return isExact ? null : call;
                }
            }
        } catch (Throwable th) {
            primaryFailure = th;
            throw th;
        } finally {
            isInOrSubtree = prevInOrSubtree;
            intervals = prevIntervals;
            if (!isCommitted) {
                isIntrinsicFalse = prevIntrinsicFalse;
                bounds.rollbackSharedBounds(sharedMark, primaryFailure == null);
            }
            final Throwable failure = orBuilder.freeAndClearBestEffort(primaryFailure);
            releaseBuilder(orBuilder);
            if (primaryFailure == null) {
                CairoException.rethrowCleanupFailure(failure);
            }
        }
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
        if (isInOrSubtree && negated && (isNullTimestampConstant(lo) || isNullTimestampConstant(hi))) {
            // NOT BETWEEN with constant NULL matches every non-NULL timestamp: decline as unconstrained inside OR.
            return predicate;
        }
        Throwable failure = null;
        try {
            intervals.setBetweenNegated(negated);
            final Function loFunc = setBetweenBoundary(lo, input, executionContext);
            final Function hiFunc = setBetweenBoundary(hi, input, executionContext);
            isIntrinsicFalse |= intervals.isEmptySet();
            if (isInOrSubtree && !intervals.isEmptySet()) {
                if (loFunc != null) {
                    bounds.publishScalarBound(lo, input, loFunc);
                }
                if (hiFunc != null && hiFunc != loFunc) {
                    bounds.publishScalarBound(hi, input, hiFunc);
                }
            }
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
        final String operator = predicate.getName();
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
                case "<", ">" -> {
                    if (!isInOrSubtree) {
                        return predicate;
                    }
                    if (!negated) {
                        intersectEmpty();
                    }
                    return null;
                }
                case "<=", ">=" -> {
                    if (!isInOrSubtree) {
                        return predicate;
                    }
                    if (negated) {
                        intersectEmpty();
                    }
                    return null;
                }
                default -> {
                    return predicate;
                }
            }
        }
        if (!predicate.isPolicyPredicate() && column.isDirectReference() && column.getDataType() == timestampType
                && FunctionResolver.isOrderingOperator(operator)) {
            if (!isInOrSubtree) {
                validateRangeBound(bound);
            } else if (bound instanceof ConstantExpression constant && constant.getSource() == null
                    && constant.getLiteralText() != null && ColumnType.isVarcharOrString(constant.getDataType())) {
                throw SqlException.invalidDate(constant.getLiteralText(), bound.getPosition());
            }
        }
        final boolean isNullConstant = bound instanceof ConstantExpression && bound.getDataType() == ColumnType.NULL;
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
        if (!isNullConstant && !isIntegralBound && !isRuntimeTimestampBound && convertedBound == Numbers.LONG_NULL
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
                if ((isNestedOffset || isInOrSubtree) && !negated) {
                    intersectEmpty();
                    return null;
                }
                return predicate;
            }
            if (isExclusion) {
                if (isNullConstant || isInOrSubtree && value == Numbers.LONG_NULL) {
                    return predicate;
                }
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
            if (isCursorBound && isInOrSubtree && !isBoundSpeculationAllowed) {
                return predicate;
            }
            final Function function = isCursorBound ? bounds.instantiateTimestampCursor((CursorExpression) bound, input, executionContext)
                    : runtimeBound(bound, input, executionContext);
            final boolean isPublishCandidate = isCursorBound && isInOrSubtree && !intervals.isEmptySet();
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
            if (isPublishCandidate && !intervals.isEmptySet()) {
                bounds.publishScalarBound(bound, input, function);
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
                        if (isInOrSubtree && value == Numbers.LONG_NULL) {
                            return predicate;
                        }
                        intervals.subtractInterval(value, value);
                        isIntrinsicFalse |= intervals.isEmptySet();
                    } else if (value == Numbers.LONG_NULL && (isInOrSubtree || ColumnType.isTimestamp(constant.getDataType()))) {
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
        boolean hasRuntime = false;
        for (int i = 1; i < count; i++) {
            final BoundExpression element = predicate.argumentAt(i);
            if (element instanceof ConstantExpression) {
                if (isUnusableTimestampBound(element)) {
                    return predicate;
                }
            } else if (!negated && isRuntimePoint(element)) {
                hasRuntime = true;
            } else {
                return predicate;
            }
        }
        if (negated) {
            points.clear();
            for (int i = count - 1; i > 0; i--) {
                final ConstantExpression constant = (ConstantExpression) predicate.argumentAt(i);
                final LongList elementIntervals = elementIntervals(constant);
                if (elementIntervals != null) {
                    intervals.subtractIntervals(elementIntervals);
                } else if (isExactTimestampElement(constant)) {
                    points.add(timestampValue(constant));
                }
            }
            if (points.size() > 0) {
                intervals.subtractPoints(points);
            }
            isIntrinsicFalse |= intervals.isEmptySet();
            return null;
        }
        if (!hasRuntime && !intervals.hasIntervalFilters()) {
            points.clear();
            boolean hasMatchable = false;
            for (int i = count - 1; i > 0; i--) {
                final ConstantExpression constant = (ConstantExpression) predicate.argumentAt(i);
                final LongList elementIntervals = elementIntervals(constant);
                if (elementIntervals != null) {
                    if (points.size() > 0) {
                        intervals.unionPoints(points);
                        points.clear();
                    }
                    intervals.unionIntervals(elementIntervals);
                    hasMatchable = true;
                } else if (isExactTimestampElement(constant)) {
                    final long value = timestampValue(constant);
                    if (value != Numbers.LONG_NULL) {
                        points.add(value);
                        hasMatchable = true;
                    }
                }
            }
            if (!hasMatchable) {
                intersectEmpty();
            } else if (points.size() > 0) {
                intervals.unionPoints(points);
            }
            isIntrinsicFalse |= intervals.isEmptySet();
            return null;
        }
        final RuntimeIntervalModelBuilder inBuilder = borrowBuilder();
        Throwable primaryFailure = null;
        try {
            points.clear();
            for (int i = 1; i < count; i++) {
                final BoundExpression element = predicate.argumentAt(i);
                if (element instanceof ConstantExpression constant) {
                    final LongList elementIntervals = elementIntervals(constant);
                    if (elementIntervals != null) {
                        if (points.size() > 0) {
                            inBuilder.unionPoints(points);
                            points.clear();
                        }
                        inBuilder.unionIntervals(elementIntervals);
                    } else if (isExactTimestampElement(constant)) {
                        final long value = timestampValue(constant);
                        if (value != Numbers.LONG_NULL) {
                            points.add(value);
                        }
                    }
                }
            }
            if (points.size() > 0) {
                inBuilder.unionPoints(points);
                points.clear();
            }
            if (hasRuntime) {
                for (int i = 1; i < count; i++) {
                    final BoundExpression element = predicate.argumentAt(i);
                    if (!(element instanceof ConstantExpression)) {
                        inBuilder.unionRuntimeTimestamp(bounds.instantiate(element, input, executionContext), element.getPosition());
                    }
                }
            }
            if (!inBuilder.hasIntervalFilters()) {
                inBuilder.intersectEmpty();
            }
            intervals.intersectBuilder(inBuilder);
            isIntrinsicFalse |= intervals.isEmptySet();
            return null;
        } catch (Throwable th) {
            primaryFailure = th;
            throw th;
        } finally {
            final Throwable closeFailure = inBuilder.freeAndClearBestEffort(primaryFailure);
            releaseBuilder(inBuilder);
            if (primaryFailure == null) {
                CairoException.rethrowCleanupFailure(closeFailure);
            }
        }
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
        final String operator = predicate.getName();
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
     * An IN list over a monotonic operand: a single scalar element bounds an INT or LONG operand as equality does,
     * and one or more compile-time constant elements (points or static interval text) are inverted through the
     * monotonic chain, unioned, and intersected into the interval builder. Retains the residual filter whenever any
     * element's inversion returns {@link MonotonicTimestampFunction#SUPERSET}.
     */
    private BoundExpression intersectMonotonicIn(
            FunctionExpression predicate,
            int timestampColumnId,
            OutputSchema input,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final int count = predicate.getArgumentCount();
        final BoundExpression operand = predicate.argumentAt(0);
        if (count < 2 || !isMonotonicOperand(operand)) {
            return predicate;
        }
        final int outputType = operand.getDataType();
        final boolean isTimestampOut = ColumnType.isTimestamp(outputType);
        if (!isTimestampOut && outputType != ColumnType.INT && outputType != ColumnType.LONG) {
            return predicate;
        }
        if (count == 2 && !isTimestampOut) {
            final BoundExpression element = predicate.argumentAt(1);
            return element instanceof CursorExpression || !isScalarBound(element) ? predicate
                    : intersectMonotonicRange(predicate, operand, element, element, (short) 0, (short) 0,
                    false, false, timestampColumnId, input, executionContext);
        }
        for (int i = 1; i < count; i++) {
            final BoundExpression element = predicate.argumentAt(i);
            if (!(element instanceof ConstantExpression constant)) {
                return predicate;
            }
            final int elemType = constant.getDataType();
            if (!isTimestampOut) {
                if (elemType != ColumnType.NULL && !isIntegralType(elemType)) {
                    return predicate;
                }
            } else {
                final IntervalSearch search = constant.getIntervalSearch();
                if (search != null) {
                    if (search.getCompiledExpr() != null) {
                        return predicate;
                    }
                    final LongList searched = search.getIntervals();
                    // A monotonic function of the designated timestamp is never NULL, which NULL text searches.
                    if (searched == null || searched.size() == 2 && searched.getQuick(0) == Numbers.LONG_NULL) {
                        return predicate;
                    }
                } else if (elemType != ColumnType.NULL && !ColumnType.isTimestamp(elemType)
                        && elemType != ColumnType.DATE && !isIntegralType(elemType)) {
                    return predicate;
                }
            }
        }
        final Function head = bounds.instantiate(operand, input, executionContext);
        Throwable failure = null;
        try {
            if (bounds.monotonicColumnId(operand, head) != timestampColumnId) {
                return predicate;
            }
            final TimestampDriver outDriver = ColumnType.getTimestampDriver(isTimestampOut ? outputType : timestampType);
            tempInvertedIntervals.clear();
            boolean isAllExact = true;
            boolean hasInverted = false;
            for (int i = 1; i < count; i++) {
                final ConstantExpression constant = (ConstantExpression) predicate.argumentAt(i);
                final IntervalSearch search = isTimestampOut ? constant.getIntervalSearch() : null;
                if (search != null) {
                    final LongList searched = search.getIntervals();
                    assert searched != null;
                    for (int j = 0, m = searched.size(); j < m; j += 2) {
                        interval.of(searched.getQuick(j), searched.getQuick(j + 1));
                        final int soundness;
                        try {
                            soundness = bounds.invertMonotonic(operand, head, interval);
                        } catch (CairoException e) {
                            return predicate;
                        }
                        if (soundness == MonotonicTimestampFunction.NONE) {
                            return predicate;
                        }
                        hasInverted = true;
                        if (soundness == MonotonicTimestampFunction.SUPERSET) {
                            isAllExact = false;
                        }
                        if (interval.getLo() <= interval.getHi()) {
                            tempInvertedIntervals.add(interval.getLo(), interval.getHi());
                        }
                    }
                    continue;
                }
                final int elemType = constant.getDataType();
                if (elemType == ColumnType.NULL) {
                    continue;
                }
                final long value;
                if (isTimestampOut) {
                    if (ColumnType.isTimestamp(elemType)) {
                        final long raw = constant.getLongValue();
                        if (raw == Numbers.LONG_NULL) {
                            continue;
                        }
                        if (elemType != outputType) {
                            if (ColumnType.isTimestampNano(outputType)) {
                                if (raw < Long.MIN_VALUE / Micros.MICRO_NANOS || raw > Long.MAX_VALUE / Micros.MICRO_NANOS) {
                                    continue;
                                }
                                value = outDriver.from(raw, ColumnType.getTimestampType(elemType));
                            } else {
                                if (raw % Micros.MICRO_NANOS != 0) {
                                    continue;
                                }
                                value = raw / Micros.MICRO_NANOS;
                            }
                        } else {
                            value = raw;
                        }
                    } else if (elemType == ColumnType.DATE) {
                        value = outDriver.fromDate(constant.getLongValue());
                    } else {
                        value = pointValue(constant);
                    }
                } else {
                    value = pointValue(constant);
                }
                if (value == Numbers.LONG_NULL) {
                    continue;
                }
                interval.of(value, value);
                final int soundness;
                try {
                    soundness = bounds.invertMonotonic(operand, head, interval);
                } catch (CairoException e) {
                    return predicate;
                }
                if (soundness == MonotonicTimestampFunction.NONE) {
                    return predicate;
                }
                hasInverted = true;
                if (soundness == MonotonicTimestampFunction.SUPERSET) {
                    isAllExact = false;
                }
                if (interval.getLo() <= interval.getHi()) {
                    tempInvertedIntervals.add(interval.getLo(), interval.getHi());
                }
            }
            if (!hasInverted) {
                // Probe inversion before declaring an all-NULL or out-of-precision IN list empty so a
                // non-invertible chain (e.g. ts + NULL) that can produce NULL still declines safely.
                interval.of(Long.MIN_VALUE, Long.MAX_VALUE);
                final int soundness;
                try {
                    soundness = bounds.invertMonotonic(operand, head, interval);
                } catch (CairoException e) {
                    return predicate;
                }
                if (soundness == MonotonicTimestampFunction.NONE) {
                    return predicate;
                }
            }
            if (tempInvertedIntervals.size() == 0) {
                intersectEmpty();
                return null;
            }
            IntervalUtils.sortAndUnionInPlace(tempInvertedIntervals, 0);
            intervals.intersectIntervals(tempInvertedIntervals);
            isIntrinsicFalse |= intervals.isEmptySet();
            return isAllExact ? null : predicate;
        } catch (Throwable th) {
            failure = th;
            throw th;
        } finally {
            tempInvertedIntervals.clearAndTrim(MAX_RETAINED_SCRATCH_CAPACITY);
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
        Function head = bounds.instantiate(operand, input, executionContext);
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
                return soundness == MonotonicTimestampFunction.EXACT ? null : predicate;
            }
            interval.of(Long.MIN_VALUE, Long.MAX_VALUE);
            if (bounds.invertMonotonic(operand, head, interval) == MonotonicTimestampFunction.NONE) {
                return predicate;
            }
            final Function inverter = bounds.newMonotonicInverter(
                    head, loFunction, loFunction != null ? loAdjustment : 0, loValue,
                    hiFunction, hiFunction != null ? hiAdjustment : 0, hiValue, isBetween, negated, driver
            );
            final Function loPublished = loFunction;
            final Function hiPublished = hiFunction;
            final boolean isPublishCandidate = !intervals.isEmptySet();
            head = loFunction = hiFunction = null;
            intervals.intersectMonotonicTimestamp(inverter);
            isIntrinsicFalse |= intervals.isEmptySet();
            if (isPublishCandidate && !intervals.isEmptySet()) {
                bounds.publishScalarBound(lo, input, loPublished);
                if (hi != lo) {
                    bounds.publishScalarBound(hi, input, hiPublished);
                }
            }
            // A runtime value can make inversion decline at cursor open.
            return predicate;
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
        if (hasMixedProjectedOffsets(predicate, outerOffset, timestampColumnId)) {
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
        final int sharedMark = bounds.getSharedBoundMark();
        final BoundExpression residual;
        try {
            residual = source.extract(rewriter.unwrapProjectedOffsets(predicate), timestampColumnId, timestampType,
                    hasParquetPartitions, isBoundSpeculationAllowed, bounds, input, rewriter, executionContext);
        } catch (Throwable th) {
            Misc.clearBestEffort(th, source);
            throw th;
        }
        if (source.isIntrinsicFalse) {
            bounds.rollbackSharedBounds(sharedMark, residual != null);
            source.intervals.freeAndClear();
            intersectEmpty();
            return residual == null ? null : predicate;
        }
        if (!source.intervals.hasIntervalFilters()) {
            bounds.rollbackSharedBounds(sharedMark, residual != null);
            source.intervals.freeAndClear();
            return residual == null ? null : predicate;
        }
        final boolean isInjective = stride == 0 || unit != 'M' && unit != 'y';
        final long ceiling = isNestedOffset ? Long.MAX_VALUE : driver.getMaxDesignatedTimestamp();
        final boolean isConsumed = intervals.mergeWithAddMethod(source.intervals, addMethod, -stride, isInjective, ceiling);
        if (!isConsumed) {
            bounds.rollbackSharedBounds(sharedMark, true);
            source.intervals.freeAndClear();
        } else {
            // mergeWithAddMethod never transfers dynamic functions into intervals (it either merges
            // static intervals or frees source when intervals is already empty), so unpublish any
            // shared bounds recorded during source extraction.
            bounds.rollbackSharedBounds(sharedMark, false);
        }
        isIntrinsicFalse |= intervals.isEmptySet();
        return isConsumed && residual == null && isInjective ? null : predicate;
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

    private boolean isNullTimestampConstant(BoundExpression bound) {
        if (!(bound instanceof ConstantExpression constant)) {
            return false;
        }
        final int tag = ColumnType.tagOf(constant.getDataType());
        if (tag == ColumnType.NULL) {
            return true;
        }
        if (tag == ColumnType.TIMESTAMP || tag == ColumnType.DATE || isIntegralType(tag)) {
            return timestampValue(constant) == Numbers.LONG_NULL;
        }
        return false;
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

    private boolean referencesTimestamp(BoundExpression expression, int timestampColumnId) {
        if (!(expression instanceof FunctionExpression root)) {
            assert !(expression instanceof ColumnExpression column) || column.getColumnId() != timestampColumnId;
            return false;
        }
        final int stackMark = flattenStack.size();
        final int indexMark = traverseArgIndices.size();
        FunctionExpression call = root;
        int argIndex = 0;
        try {
            while (true) {
                final int count = call.getArgumentCount();
                if (argIndex < count) {
                    final BoundExpression arg = call.argumentAt(argIndex++);
                    if (arg instanceof ColumnExpression column) {
                        if (column.getColumnId() == timestampColumnId) {
                            return true;
                        }
                    } else if (arg instanceof FunctionExpression child) {
                        if (argIndex < count) {
                            flattenStack.add(call);
                            traverseArgIndices.add(argIndex);
                        }
                        call = child;
                        argIndex = 0;
                    }
                } else if (flattenStack.size() > stackMark) {
                    final int top = flattenStack.size() - 1;
                    call = (FunctionExpression) flattenStack.getQuick(top);
                    flattenStack.setPos(top);
                    final int indexTop = traverseArgIndices.size() - 1;
                    argIndex = traverseArgIndices.getQuick(indexTop);
                    traverseArgIndices.setPos(indexTop);
                } else {
                    return false;
                }
            }
        } finally {
            flattenStack.setPos(stackMark);
            traverseArgIndices.setPos(indexMark);
        }
    }

    private void releaseBuilder(RuntimeIntervalModelBuilder builder) {
        if (builderPool.size() < MAX_RETAINED_BUILDERS) {
            builderPool.add(builder);
        }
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

    private @Nullable Function setBetweenBoundary(BoundExpression bound, OutputSchema input, SqlExecutionContext executionContext)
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
            return null;
        }
        final Function function = boundFunction(bound, input, executionContext);
        try {
            intervals.setBetweenBoundary(function, bound.getPosition());
            return function;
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

    private void verifyAnalysis(BoundExpression predicate, int timestampColumnId, int timestampType, boolean hasParquetPartitions, int depth,
                                BoundExpressionRewriter rewriter, BoundExpression residual) {
        if (analysis == null) {
            analysis = new IntervalAnalysis(configuration);
        }
        try {
            analysis.analyse(predicate, timestampColumnId, timestampType, hasParquetPartitions, depth, rewriter);
        } catch (SqlException | CairoException e) {
            throw new AssertionError("interval analysis fails where extraction succeeds", e);
        }
        if (analysis.hasIntervalFilters() != intervals.hasIntervalFilters()
                || analysis.isStatic() != intervals.isStatic()
                || analysis.isIntrinsicFalse() != isIntrinsicFalse
                || !analysis.getStaticIntervals().equals(intervals.getStaticIntervals())
                || !isSameStaticUpperBound(analysis, intervals)
                || !isSameResidual(analysis.getResidual(), residual)) {
            throw new AssertionError("interval analysis differs from the extracted intervals");
        }
    }

    /**
     * The residual of the predicate; throws as {@link #extract} would.
     */
    BoundExpression analyse(BoundExpression predicate, int timestampColumnId, int timestampType, boolean hasParquetPartitions, int depth,
                            IntervalBoundSource bounds, BoundExpressionRewriter rewriter) throws SqlException {
        return extract(predicate, timestampColumnId, timestampType, hasParquetPartitions, depth < MAX_SPECULATIVE_SCALAR_BOUND_DEPTH, bounds, null, rewriter, null);
    }

    RuntimeIntervalModelBuilder getIntervals() {
        return intervals;
    }

    int getTimestampType() {
        return timestampType;
    }
}
