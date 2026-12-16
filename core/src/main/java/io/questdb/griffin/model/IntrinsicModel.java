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
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.LongList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectFactory;
import org.jetbrains.annotations.Nullable;

/**
 * Part of implicit rule optimizer.
 * Extracts important timestamp and indexed symbol parts from the query filter.
 */
public class IntrinsicModel implements Mutable {
    public static final ObjectFactory<IntrinsicModel> FACTORY = IntrinsicModel::new;
    public static final int FALSE = 2;
    public static final int TRUE = 1;
    public static final int UNDEFINED = 0;
    private static final LongList INFINITE_INTERVAL;
    public final ObjList<Function> keyExcludedValueFuncs = new ObjList<>();
    public final ObjList<Function> keyValueFuncs = new ObjList<>();
    private final RuntimeIntervalModelBuilder runtimeIntervalBuilder = new RuntimeIntervalModelBuilder();
    public ExpressionNode filter;
    public int intrinsicValue = UNDEFINED;
    // Indexed symbol column used as the initial "efficient" filter for the query.
    public CharSequence keyColumn;
    public ObjList<ExpressionNode> keyExcludedNodes = new ObjList<>();
    public IQueryModel keySubQuery;

    public RuntimeIntrinsicIntervalModel buildIntervalModel() {
        return runtimeIntervalBuilder.build();
    }

    @Override
    public void clear() {
        keyColumn = null;
        keyValueFuncs.clear();
        keyExcludedValueFuncs.clear();
        runtimeIntervalBuilder.clear();
        filter = null;
        intrinsicValue = UNDEFINED;
        keySubQuery = null;
        keyExcludedNodes.clear();
    }

    public void clearBetweenTempParsing() {
        runtimeIntervalBuilder.clearBetweenParsing();
    }

    public void clearBetweenTempParsing(Throwable primary) {
        runtimeIntervalBuilder.clearBetweenParsing(primary);
    }

    /**
     * Clears only the interval filter state without touching keys, filter
     * expression or intrinsicValue. Used by WhereClauseParser to roll back
     * a partial OR-tree extraction when one branch can't be turned into an
     * interval intrinsic. Frees Functions accumulated in the dynamic range
     * list because rollback discards them without transferring ownership to
     * a built RuntimeIntervalModel.
     */
    public void clearIntervalFilters() {
        runtimeIntervalBuilder.freeAndClear();
    }

    public boolean hasIntervalFilters() {
        return runtimeIntervalBuilder.hasIntervalFilters();
    }

    public boolean isBetweenBoundaryFunctionConsumed() {
        return runtimeIntervalBuilder.isBetweenBoundaryFunctionConsumed();
    }

    /**
     * Returns true when the interval conditions so far select no timestamp at all.
     */
    public boolean isIntervalSetEmpty() {
        return runtimeIntervalBuilder.isEmptySet();
    }

    public void intersectEmpty() {
        runtimeIntervalBuilder.intersectEmpty();
        intrinsicValue = FALSE;
    }

    public void intersectIntervals(long lo, long hi) {
        runtimeIntervalBuilder.intersect(lo, hi);
    }

    /**
     * @param isExpiryPolicy whether the expression is part of the EXPIRE ROWS policy of a table, see
     *                       {@link CompiledTickExpression#setExpiryPolicy(boolean)}
     */
    public void intersectIntervals(
            CharSequence seq,
            int lo,
            int lim,
            int position,
            boolean isExpiryPolicy,
            @Nullable SqlExecutionContext executionContext
    ) throws SqlException {
        runtimeIntervalBuilder.intersectIntervals(seq, lo, lim, position, isExpiryPolicy, executionContext);
        if (runtimeIntervalBuilder.isEmptySet()) {
            intrinsicValue = FALSE;
        }
    }

    public void intersectIntervals(long lo, Function function, short funcAdjust, int functionPosition) {
        runtimeIntervalBuilder.intersect(lo, function, funcAdjust, functionPosition);
        if (runtimeIntervalBuilder.isEmptySet()) {
            intrinsicValue = FALSE;
        }
    }

    public void intersectIntervals(Function function, long hi, short funcAdjust, int functionPosition) {
        runtimeIntervalBuilder.intersect(function, hi, funcAdjust, functionPosition);
        if (runtimeIntervalBuilder.isEmptySet()) {
            intrinsicValue = FALSE;
        }
    }

    public void intersectMonotonicTimestamp(TimestampMonotonicInverter inverter) {
        runtimeIntervalBuilder.intersectMonotonicTimestamp(inverter);
        if (runtimeIntervalBuilder.isEmptySet()) {
            intrinsicValue = FALSE;
        }
    }

    /**
     * @param isExpiryPolicy whether the function belongs to an EXPIRE ROWS policy of a table, see
     *                       {@link RuntimeIntervalModelBuilder#intersectRuntimeIntervals(Function, int, boolean)}
     */
    public void intersectRuntimeIntervals(Function intervalFunction, int functionPosition, boolean isExpiryPolicy) {
        runtimeIntervalBuilder.intersectRuntimeIntervals(intervalFunction, functionPosition, isExpiryPolicy);
        if (runtimeIntervalBuilder.isEmptySet()) {
            intrinsicValue = FALSE;
        }
    }

    public void intersectRuntimeTimestamp(Function function, int functionPosition) {
        runtimeIntervalBuilder.intersectRuntimeTimestamp(function, functionPosition);
        if (runtimeIntervalBuilder.isEmptySet()) {
            intrinsicValue = FALSE;
        }
    }

    public void intersectTimestamp(CharSequence seq, int lo, int lim, int position) throws SqlException {
        runtimeIntervalBuilder.intersectTimestamp(seq, lo, lim, position);
        if (runtimeIntervalBuilder.isEmptySet()) {
            intrinsicValue = FALSE;
        }
    }

    public void mergeIntervalModel(RuntimeIntervalModel model, long loOffset, long hiOffset) {
        runtimeIntervalBuilder.merge(model, loOffset, hiOffset);
        if (runtimeIntervalBuilder.isEmptySet()) {
            intrinsicValue = FALSE;
        }
    }

    /**
     * Merges intervals from another IntrinsicModel with calendar-aware offset adjustment.
     * This avoids allocating an intermediate RuntimeIntervalModel.
     * <p>
     * A source predicate that the analysis folded to a contradiction is handled here rather than in
     * the builder: some analyze methods report a contradiction by setting {@code intrinsicValue} to
     * FALSE alone and never touch the interval builder (self-comparison in {@code analyzeNotEquals0},
     * for instance). The builder cannot see that flag, so it would find no intervals, report the
     * predicate as fully represented, and let the caller consume it with no constraint at all - the
     * offset scan would then return every row instead of none. Shifting an empty row set by an offset
     * leaves it empty, so this model intersects to empty instead.
     *
     * @return true if the offset predicate was fully represented as an interval (the caller may
     * consume it); false if it must be left as a residual filter
     */
    public boolean mergeIntervalModelWithAddMethod(
            IntrinsicModel other,
            TimestampDriver.TimestampAddMethod addMethod,
            int offset,
            boolean isInjective,
            long minTimestamp,
            long maxTimestamp
    ) throws SqlException {
        if (other.intrinsicValue == FALSE) {
            // This model absorbs the contradiction, so nothing merges out of other. Free any dynamic
            // bound Function the source analysis compiled into it - the caller only clears other on
            // the residual path, and a true return consumes the predicate.
            other.clearIntervalFilters();
            intersectEmpty();
            return true;
        }
        final boolean isConsumed = runtimeIntervalBuilder.mergeWithAddMethod(
                other.runtimeIntervalBuilder,
                addMethod,
                offset,
                isInjective,
                minTimestamp,
                maxTimestamp
        );
        // The builder can reach an empty set inside the merge (an empty source interval list shifts
        // to empty). The builder cannot see intrinsicValue, so mirror the emptiness onto the model
        // here - otherwise the caller reads an unconstrained model and returns every row.
        if (runtimeIntervalBuilder.isEmptySet()) {
            intrinsicValue = FALSE;
        }
        return isConsumed;
    }

    public void of(int timestampType, int partitionBy, CairoConfiguration configuration) {
        this.runtimeIntervalBuilder.of(timestampType, partitionBy, configuration);
    }

    /**
     * @param isTickExprValidated see {@link RuntimeIntervalModelBuilder#of(int, int, CairoConfiguration, boolean)}
     */
    public void of(
            int timestampType,
            int partitionBy,
            CairoConfiguration configuration,
            boolean isTickExprValidated,
            boolean isNonDeterministicAllowed,
            boolean isLiveViewCompile
    ) {
        this.runtimeIntervalBuilder.of(
                timestampType,
                partitionBy,
                configuration,
                isTickExprValidated,
                isNonDeterministicAllowed,
                isLiveViewCompile
        );
    }

    public void setBetweenBoundary(long timestamp) {
        runtimeIntervalBuilder.setBetweenBoundary(timestamp);
        if (runtimeIntervalBuilder.isEmptySet()) {
            intrinsicValue = FALSE;
        }
    }

    public void setBetweenBoundary(Function timestamp, int functionPosition) {
        runtimeIntervalBuilder.setBetweenBoundary(timestamp, functionPosition);
        if (runtimeIntervalBuilder.isEmptySet()) {
            intrinsicValue = FALSE;
        }
    }

    public void setBetweenNegated(boolean isNegated) {
        runtimeIntervalBuilder.setBetweenNegated(isNegated);
    }

    public void subtractEquals(Function function, int functionPosition) {
        runtimeIntervalBuilder.subtractEquals(function, functionPosition);
        if (runtimeIntervalBuilder.isEmptySet()) {
            intrinsicValue = FALSE;
        }
    }

    public void subtractIntervals(long lo, long hi) {
        runtimeIntervalBuilder.subtractInterval(lo, hi);
        if (runtimeIntervalBuilder.isEmptySet()) {
            intrinsicValue = FALSE;
        }
    }

    /**
     * @param isExpiryPolicy whether the expression is part of the EXPIRE ROWS policy of a table, see
     *                       {@link CompiledTickExpression#setExpiryPolicy(boolean)}
     */
    public void subtractIntervals(
            CharSequence seq,
            int lo,
            int lim,
            int position,
            boolean isExpiryPolicy,
            @Nullable SqlExecutionContext executionContext
    ) throws SqlException {
        runtimeIntervalBuilder.subtractIntervals(seq, lo, lim, position, isExpiryPolicy, executionContext);
        if (runtimeIntervalBuilder.isEmptySet()) {
            intrinsicValue = FALSE;
        }
    }

    /**
     * @param isExpiryPolicy whether the function is part of the EXPIRE ROWS policy of a table, see
     *                       {@link RuntimeIntervalModelBuilder#subtractRuntimeIntervals(Function, int, boolean)}
     */
    public void subtractRuntimeIntervals(Function intervalFunction, int functionPosition, boolean isExpiryPolicy) {
        runtimeIntervalBuilder.subtractRuntimeIntervals(intervalFunction, functionPosition, isExpiryPolicy);
        if (runtimeIntervalBuilder.isEmptySet()) {
            intrinsicValue = FALSE;
        }
    }

    @Override
    public String toString() {
        return "IntrinsicModel{" +
                "keyValueFuncs=" + keyValueFuncs +
                ", keyColumn='" + keyColumn + '\'' +
                ", filter=" + filter +
                '}';
    }

    public void unionIntervals(long lo, long hi) {
        runtimeIntervalBuilder.union(lo, hi);
    }

    /**
     * @param isExpiryPolicy whether the expression is part of the EXPIRE ROWS policy of a table, see
     *                       {@link CompiledTickExpression#setExpiryPolicy(boolean)}
     */
    public void unionIntervals(
            CharSequence seq,
            int lo,
            int lim,
            int position,
            boolean isExpiryPolicy,
            @Nullable SqlExecutionContext executionContext
    ) throws SqlException {
        runtimeIntervalBuilder.unionIntervals(seq, lo, lim, position, isExpiryPolicy, executionContext);
    }

    public void unionRuntimeTimestamp(Function function, int functionPosition) {
        runtimeIntervalBuilder.unionRuntimeTimestamp(function, functionPosition);
    }

    static {
        INFINITE_INTERVAL = new LongList();
        INFINITE_INTERVAL.add(Long.MIN_VALUE, Long.MAX_VALUE);
    }
}
