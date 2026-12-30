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
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunction;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import java.time.temporal.ChronoUnit;

/**
 * Collects intervals during query planning/codegen and records them in two phases within the shared
 * staticIntervals list, promoting to a composable {@link IntervalExpr} tree when dynamic branches
 * are combined via {@link #unionBuilder}, {@link #appendOrBranch}, or {@link #intersectBuilder}:
 * <p>
 * While dynamicRangeList is empty and intervalExpr is null, intervals are stored as plain [lo, hi]
 * long pairs and eagerly combined in place according to the pending operation (intersected,
 * unioned, or subtracted).
 * <p>
 * Once the first interval involving a function is added on the flat path, every subsequent entry is
 * encoded as 4 longs appended to staticIntervals:
 * 0: lo (long)
 * 1: hi (long)
 * 2: operation (short), period type (short), adjustment (short), dynamicIndicator (short)
 * 3: period (int), count (int)
 * <p>
 * Each encoded entry has a parallel slot in dynamicRangeList (the dynamic Function, or null
 * for an encoded static interval), so the encoded suffix of staticIntervals always spans
 * dynamicRangeList.size() * 4 longs and needs no separate boundary index. The parse positions
 * of the functions whose evaluation reports an error at their position, cursor functions and
 * interval text, use a separate sparse list in encounter order.
 */
public class RuntimeIntervalModelBuilder implements Mutable {
    // The widest day-of-month clamp: Jan 31, 30 and 29 all fold onto Feb 28, so a shifted upper
    // bound can hide at most three days of timestamps that still satisfy the predicate. 'y' clamps
    // only Feb 29 onto Feb 28 and needs a single day, so this covers both non-injective units.
    private static final int MAX_DAY_CLAMP_STALL_DAYS = 3;
    private static final int MAX_RETAINED_SCRATCH_CAPACITY = 1024;
    // Parse positions of cursor functions and interval text, in encounter order. Other dynamic
    // intervals do not need an error position, so keeping this list sparse avoids O(D) storage.
    private final IntList functionPositions = new IntList();
    private final LongList parsedIntervals = new LongList();
    // Scratch for the and_offset shift inversion, reused across source intervals and calls.
    private final Interval shiftedInterval = new Interval();
    // All data needed to re-evaluate intervals is stored in 2 lists - a LongList and a list of
    // functions. The LongList starts with plain [lo, hi] static interval pairs and ends with
    // STATIC_LONGS_PER_DYNAMIC_INTERVAL encoded entries per dynamic interval (see the class doc)
    private final LongList staticIntervals = new LongList();
    private long betweenBoundaryCeil = Numbers.LONG_NULL;
    private long betweenBoundaryFloor = Numbers.LONG_NULL;
    private Function betweenBoundaryFunc;
    private int betweenBoundaryFuncPosition;
    private boolean betweenBoundarySet;
    private boolean betweenNegated;
    private CairoConfiguration configuration;
    private ObjList<Function> dynamicRangeList = new ObjList<>();
    private boolean intervalApplied = false;
    private IntervalExpr intervalExpr;
    private boolean isBetweenBoundaryFunctionConsumed;
    // Set by applyOffset when shifting a boundary wraps past the end of the timestamp range in
    // the direction the open sentinels cannot absorb. Read and reset per source interval by the
    // shift loop, which declines the whole pushdown when it sees it.
    private boolean isOffsetOutOfRange;
    private boolean isOwnershipTransferred;
    private boolean isStaticOrDirty;
    private int partitionBy;
    private TimestampDriver timestampDriver;

    /**
     * Whether the accumulated intervals (or their static upper bound on mixed static+dynamic
     * conjunctions) read at most one partition of a table partitioned by {@code partitionBy}.
     */
    public boolean allIntervalsHitOnePartition(int partitionBy) {
        if (!PartitionBy.isPartitioned(partitionBy)) {
            return true;
        }
        final LongList upperBound = getStaticUpperBoundIntervals();
        if (upperBound == null) {
            return false;
        }
        return RuntimeIntervalModel.allIntervalsHitOnePartition(timestampDriver, partitionBy, upperBound, getStaticUpperBoundLimit());
    }

    /**
     * Appends one branch into an incremental {@code OR} union accumulator in amortized O(1) time,
     * deferring static sort/coalesce until {@link #finishOrUnion()}. Consumes {@code other}'s
     * functions on success.
     */
    public void appendOrBranch(RuntimeIntervalModelBuilder other, int position) {
        if (other == null || other.isEmptySet()) {
            if (other != null) {
                other.clear();
            }
            if (!intervalApplied) {
                intervalApplied = true;
            }
            return;
        }
        if (!other.intervalApplied) {
            // Unconstrained [MIN, MAX] absorbs the union.
            Throwable failure = freeAndClearBestEffort();
            staticIntervals.add(Long.MIN_VALUE, Long.MAX_VALUE);
            intervalApplied = true;
            CairoException.rethrowCleanupFailure(failure);
            return;
        }
        if (!intervalApplied || isEmptySet()) {
            adoptFrom(other);
            return;
        }
        if (isFullDomain()) {
            other.freeAndClear();
            return;
        }
        if (other.isFullDomain()) {
            Throwable failure = freeAndClearBestEffort();
            failure = other.freeAndClearBestEffort(failure);
            staticIntervals.add(Long.MIN_VALUE, Long.MAX_VALUE);
            intervalApplied = true;
            CairoException.rethrowCleanupFailure(failure);
            return;
        }
        if (isStatic() && other.isStatic()) {
            staticIntervals.add(other.staticIntervals);
            isStaticOrDirty = true;
            other.clear();
            return;
        }

        final IntervalExpr left;
        if (isStaticOrDirty) {
            left = new IntervalExpr.OrExpr(new LongList(staticIntervals), new ObjList<>(2), position, true);
        } else {
            left = snapshotAsIntervalExpr();
        }
        final IntervalExpr right = other.snapshotAsIntervalExpr();
        final IntervalExpr combined = IntervalExpr.or(left, right, position, true);
        if (combined instanceof IntervalExpr.StaticIntervalsExpr s && s.isFullDomain()) {
            Throwable failure = freeAndClearBestEffort();
            failure = other.freeAndClearBestEffort(failure);
            staticIntervals.add(Long.MIN_VALUE, Long.MAX_VALUE);
            intervalApplied = true;
            CairoException.rethrowCleanupFailure(failure);
        } else {
            detachAll();
            other.detachAll();
            intervalExpr = combined;
            intervalApplied = true;
        }
    }

    public RuntimeIntrinsicIntervalModel build() {
        // Construct the model before committing the ownership transfer: if any of the copy
        // allocations or the constructor throws, the functions stay owned by this builder and
        // the next clear() closes them instead of dropping the references.
        final RuntimeIntrinsicIntervalModel model = newModel();
        isOwnershipTransferred = true;
        return model;
    }

    @Override
    public void clear() {
        betweenNegated = false;
        if (isOwnershipTransferred) {
            // build() handed the dynamic functions to a RuntimeIntervalModel, which now owns them.
            // An unpaired boundary function never reached that list, so it is still ours to free.
            isOwnershipTransferred = false;
            isStaticOrDirty = false;
            final Throwable failure = clearBetweenParsing(null);
            clearScratchLists();
            intervalExpr = null;
            intervalApplied = false;
            CairoException.rethrowCleanupFailure(failure);
        } else {
            // no build(): the accumulated functions are orphaned, free them here
            freeAndClear();
        }
    }

    /**
     * Rolls back an unfinished BETWEEN extraction. IntervalExtractor calls this after every
     * BETWEEN analysis; when the second endpoint failed to become an intrinsic, the first dynamic
     * endpoint is still pending in betweenBoundaryFunc, and this method owns closing it. An
     * endpoint already adopted into dynamicRangeList stays open - the list (or the model built
     * from it) owns it.
     */
    public void clearBetweenParsing() {
        CairoException.rethrowCleanupFailure(clearBetweenParsing(null));
    }

    /**
     * Primary-aware variant for error paths. It detaches all BETWEEN parsing state before close,
     * then suppresses a close failure onto {@code primary} instead of replacing that failure.
     */
    public Throwable clearBetweenParsing(Throwable primary) {
        final Function pendingFunction = betweenBoundaryFunc;
        assert pendingFunction == null || dynamicRangeList.indexOf(pendingFunction) < 0;
        resetBetweenParsingState();
        return Misc.freeBestEffort(primary, pendingFunction);
    }

    /**
     * Adds to the empty {@code target} sorted [lo, hi] pairs known before execution that hold every interval of the
     * model: all of them while {@link #isStatic()}, and those the runtime intervals only narrow otherwise. Adds none
     * when the static intervals do not bound the model.
     */
    public void copyStaticBounds(LongList target) {
        assert target.size() == 0;
        if (!intervalApplied || isStaticOrDirty) {
            return;
        }
        if (intervalExpr != null) {
            if (intervalExpr instanceof IntervalExpr.AndExpr andExpr && andExpr.staticIntervals != null) {
                target.add(andExpr.staticIntervals);
            } else if (intervalExpr instanceof IntervalExpr.StaticIntervalsExpr staticExpr) {
                target.add(staticExpr.intervals);
            }
            return;
        }
        final int dynamicCount = dynamicRangeList.size();
        final int dynamicLo = staticIntervals.size() - dynamicCount * IntervalUtils.STATIC_LONGS_PER_DYNAMIC_INTERVAL;
        target.add(staticIntervals, 0, dynamicLo);
        for (int i = 0; i < dynamicCount; i++) {
            final int index = dynamicLo + i * IntervalUtils.STATIC_LONGS_PER_DYNAMIC_INTERVAL;
            final short operation = IntervalUtils.getEncodedOperation(staticIntervals, index);
            if (operation == IntervalOperation.UNION) {
                target.clear();
            } else if (dynamicRangeList.getQuick(i) == null
                    && (operation == IntervalOperation.INTERSECT || operation == IntervalOperation.INTERSECT_INTERVALS)) {
                final int intervalCount = operation == IntervalOperation.INTERSECT ? 1 : IntervalUtils.decodePeriod(staticIntervals, index);
                final int divider = target.size();
                for (int k = 0; k < intervalCount; k++) {
                    final int intervalIndex = index + k * IntervalUtils.STATIC_LONGS_PER_DYNAMIC_INTERVAL;
                    target.add(IntervalUtils.decodeIntervalLo(staticIntervals, intervalIndex), IntervalUtils.decodeIntervalHi(staticIntervals, intervalIndex));
                }
                if (divider > 0) {
                    IntervalUtils.intersectInPlace(target, divider);
                }
                i += intervalCount - 1;
            }
        }
    }

    /**
     * Completes an incremental {@code OR} union started with {@link #appendOrBranch}, sorting and
     * coalescing any deferred static intervals in a single O(N log N) pass and simplifying full-domain
     * or single-child trees.
     */
    public void finishOrUnion() {
        if (isStaticOrDirty) {
            IntervalUtils.sortAndUnionInPlace(staticIntervals, 0);
            isStaticOrDirty = false;
        }
        if (intervalExpr instanceof IntervalExpr.OrExpr orExpr) {
            final IntervalExpr finished = orExpr.finishStatic();
            if (finished == IntervalExpr.StaticIntervalsExpr.FULL_DOMAIN) {
                final Throwable failure = freeIntervalStateBestEffort(null);
                staticIntervals.add(Long.MIN_VALUE, Long.MAX_VALUE);
                intervalApplied = true;
                CairoException.rethrowCleanupFailure(failure);
            } else if (finished instanceof IntervalExpr.StaticIntervalsExpr s) {
                detachAll();
                staticIntervals.add(s.intervals);
                intervalApplied = true;
            } else {
                intervalExpr = finished;
            }
        }
    }

    /**
     * Frees Functions accumulated in dynamicRangeList or intervalExpr before clearing. Use only on
     * rollback paths where ownership has not been transferred to a RuntimeIntervalModel via
     * {@link #build()}; otherwise this double-frees Functions still owned by the built model.
     */
    public void freeAndClear() {
        CairoException.rethrowCleanupFailure(freeAndClearBestEffort());
    }

    /**
     * Primary-aware variant of {@link #freeAndClear()} for error paths. Detaches all interval
     * builder state before closing functions and suppresses any close failure onto {@code primary}
     * instead of replacing it.
     */
    public Throwable freeAndClearBestEffort(Throwable primary) {
        isOwnershipTransferred = false;
        isOffsetOutOfRange = false;
        isStaticOrDirty = false;
        // Detach the pending endpoint and every adopted slot before invoking user close methods.
        Throwable failure = clearBetweenParsing(primary);
        failure = Misc.freeObjListBestEffort(failure, dynamicRangeList);
        clearScratchLists();
        final IntervalExpr expr = intervalExpr;
        intervalExpr = null;
        if (expr != null) {
            failure = expr.closeBestEffort(failure);
        }
        intervalApplied = false;
        return failure;
    }

    public int getStaticIntervalCount() {
        return staticIntervals.size() / 2;
    }

    /**
     * The accumulated intervals: plain [lo, hi] pairs while {@link #isStatic()}, followed by the encoded
     * dynamic entries otherwise.
     */
    public LongList getStaticIntervals() {
        return staticIntervals;
    }

    /**
     * Returns a sorted, non-overlapping static interval list that is a sound upper bound (superset)
     * of every interval this builder's model can produce at runtime, or {@code null} when no static
     * upper bound exists. Callers must read only the prefix {@code [0, getStaticUpperBoundLimit())}.
     */
    public @Nullable LongList getStaticUpperBoundIntervals() {
        if (!intervalApplied) {
            return null;
        }
        if (isStatic()) {
            return isStaticOrDirty ? null : staticIntervals;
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
        final int dynamicStart = staticIntervals.size() - dynamicRangeList.size() * IntervalUtils.STATIC_LONGS_PER_DYNAMIC_INTERVAL;
        if (dynamicStart <= 0) {
            return null;
        }
        for (int i = dynamicStart, n = staticIntervals.size(); i < n; i += IntervalUtils.STATIC_LONGS_PER_DYNAMIC_INTERVAL) {
            if (IntervalUtils.getEncodedOperation(staticIntervals, i) == IntervalOperation.UNION) {
                return null;
            }
        }
        return staticIntervals;
    }

    public int getStaticUpperBoundLimit() {
        if (!intervalApplied) {
            return 0;
        }
        if (isStatic()) {
            return isStaticOrDirty ? 0 : staticIntervals.size();
        }
        if (intervalExpr != null) {
            if (intervalExpr instanceof IntervalExpr.AndExpr andExpr && andExpr.staticIntervals != null) {
                return andExpr.staticIntervals.size();
            }
            if (intervalExpr instanceof IntervalExpr.StaticIntervalsExpr staticExpr) {
                return staticExpr.intervals.size();
            }
            return 0;
        }
        final int dynamicStart = staticIntervals.size() - dynamicRangeList.size() * IntervalUtils.STATIC_LONGS_PER_DYNAMIC_INTERVAL;
        return Math.max(0, dynamicStart);
    }

    public boolean hasIntervalFilters() {
        return intervalApplied;
    }

    public boolean hasStaticUpperBound() {
        return getStaticUpperBoundIntervals() != null;
    }

    public void intersect(long lo, Function hi, short adjustment, int functionPosition) {
        addDynamicInterval(lo, 0, adjustment, IntervalDynamicIndicator.IS_HI_DYNAMIC, IntervalOperation.INTERSECT, hi, functionPosition);
    }

    public void intersect(Function lo, long hi, short adjustment, int functionPosition) {
        addDynamicInterval(0, hi, adjustment, IntervalDynamicIndicator.IS_LO_DYNAMIC, IntervalOperation.INTERSECT, lo, functionPosition);
    }

    public void intersect(long lo, long hi) {
        if (isEmptySet()) {
            return;
        }

        if (intervalExpr != null) {
            intersectWithExpr(IntervalExpr.StaticIntervalsExpr.ofSingle(lo, hi));
            return;
        }

        if (dynamicRangeList.size() == 0) {
            staticIntervals.add(lo, hi);
            if (intervalApplied) {
                IntervalUtils.intersectInPlace(staticIntervals, staticIntervals.size() - 2);
            }
        } else {
            reserveEncodedIntervals(1, 0);
            IntervalUtils.encodeInterval(lo, hi, IntervalOperation.INTERSECT, staticIntervals);
            addDynamicFunction(null, 0, false);
        }
        intervalApplied = true;
    }

    /**
     * Intersects another builder into this builder, consuming {@code other}'s functions on success.
     * Static-with-static stays on the zero-overhead static fast path; when either side is dynamic,
     * promotes to a composable {@link IntervalExpr} tree with atomic ownership transfer.
     */
    public void intersectBuilder(RuntimeIntervalModelBuilder other) {
        if (other == null || !other.intervalApplied) {
            return;
        }
        if (isEmptySet()) {
            other.freeAndClear();
            return;
        }
        if (other.isEmptySet()) {
            Throwable failure = freeAndClearBestEffort();
            failure = other.freeAndClearBestEffort(failure);
            intervalApplied = true;
            CairoException.rethrowCleanupFailure(failure);
            return;
        }
        if (!intervalApplied) {
            adoptFrom(other);
            return;
        }
        if (isStatic() && other.isStatic()) {
            if (isStaticOrDirty) {
                IntervalUtils.sortAndUnionInPlace(staticIntervals, 0);
                isStaticOrDirty = false;
            }
            if (other.isStaticOrDirty) {
                IntervalUtils.sortAndUnionInPlace(other.staticIntervals, 0);
                other.isStaticOrDirty = false;
            }
            final int divider = staticIntervals.size();
            staticIntervals.add(other.staticIntervals);
            IntervalUtils.intersectInPlace(staticIntervals, divider);
            other.clear();
            return;
        }
        if (isFullDomain()) {
            staticIntervals.clear();
            intervalApplied = false;
            adoptFrom(other);
            return;
        }
        if (other.isFullDomain()) {
            other.clear();
            return;
        }

        final IntervalExpr left = snapshotAsIntervalExpr();
        final IntervalExpr right = other.snapshotAsIntervalExpr();
        final IntervalExpr combined = IntervalExpr.and(left, right);
        if (combined == IntervalExpr.StaticIntervalsExpr.EMPTY) {
            Throwable failure = freeAndClearBestEffort();
            failure = other.freeAndClearBestEffort(failure);
            intervalApplied = true;
            CairoException.rethrowCleanupFailure(failure);
        } else if (combined instanceof IntervalExpr.StaticIntervalsExpr s) {
            detachAll();
            other.detachAll();
            staticIntervals.add(s.intervals);
            intervalApplied = true;
        } else {
            detachAll();
            other.detachAll();
            intervalExpr = combined;
            intervalApplied = true;
        }
    }

    /**
     * Intersects the intervals a tick expression with date variables yields for each execution's "now": a
     * {@link CompiledTickExpression}, which the model evaluates without changing it, so an {@link IntervalSearch} can
     * share it, or a stand-in for one. The builder owns the function as it owns any other.
     */
    public void intersectCompiledTickExpr(Function expr) {
        if (isEmptySet()) {
            Misc.free(expr);
            return;
        }
        if (intervalExpr != null) {
            intersectWithOwnedLeaf(expr, 0, (short) 0, IntervalOperation.INTERSECT_INTERVALS);
            return;
        }
        try {
            reserveEncodedIntervals(1, 0);
            IntervalUtils.encodeInterval(0L, 0L, IntervalOperation.INTERSECT_INTERVALS, staticIntervals);
            addDynamicFunction(expr, 0, false);
            intervalApplied = true;
        } catch (Throwable th) {
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(th, expr));
        }
    }

    public void intersectEmpty() {
        // Finish the empty-state transition even when an adopted function throws during cleanup.
        final Throwable failure = freeAndClearBestEffort();
        intervalApplied = true;
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Intersects the intervals a parse produced, sorted [lo, hi] pairs such as {@link IntervalSearch#getIntervals()}
     * holds; the builder copies them and leaves the list as it is.
     */
    public void intersectIntervals(LongList intervals) {
        if (isEmptySet()) {
            return;
        }
        try {
            parsedIntervals.clear();
            parsedIntervals.add(intervals);
            intersectParsedIntervals();
        } finally {
            parsedIntervals.clear();
        }
    }

    public void intersectMonotonicTimestamp(Function inverter) {
        if (isEmptySet()) {
            Misc.free(inverter);
            return;
        }

        if (intervalExpr != null) {
            intersectWithOwnedLeaf(inverter, 0, (short) 0, IntervalOperation.INTERSECT_INTERVALS);
            return;
        }

        try {
            reserveEncodedIntervals(1, 0);
            IntervalUtils.encodeInterval(0L, 0L, IntervalOperation.INTERSECT_INTERVALS, staticIntervals);
            addDynamicFunction(inverter, 0, false);
            intervalApplied = true;
        } catch (Throwable th) {
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(th, inverter));
        }
    }

    public void intersectRuntimeIntervals(Function intervalFunction, int functionPosition) {
        if (isEmptySet()) {
            // the model is already an empty set, but this builder owns the incoming function
            Misc.free(intervalFunction);
            return;
        }

        if (intervalExpr != null) {
            intersectWithOwnedLeaf(intervalFunction, functionPosition, (short) 0, IntervalOperation.INTERSECT_INTERVALS);
            return;
        }

        try {
            final boolean isPositioned = isPositionedInterval(intervalFunction);
            reserveEncodedIntervals(1, isPositioned ? 1 : 0);
            IntervalUtils.encodeInterval(0L, 0L, IntervalOperation.INTERSECT_INTERVALS, staticIntervals);
            addDynamicFunction(intervalFunction, functionPosition, isPositioned);
            intervalApplied = true;
        } catch (Throwable th) {
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(th, intervalFunction));
        }
    }

    public void intersectRuntimeTimestamp(Function function, int functionPosition) {
        addDynamicInterval(0, 0, (short) 0, IntervalDynamicIndicator.IS_LO_HI_DYNAMIC, IntervalOperation.INTERSECT, function, functionPosition);
    }

    /**
     * Reports the ownership result of the most recent Function boundary handoff. A caller retains
     * ownership when {@link #setBetweenBoundary(Function, int)} throws with this value false. When
     * this value is true, the builder adopted or closed the function, including terminal cleanup
     * paths whose close operation threw.
     */
    public boolean isBetweenBoundaryFunctionConsumed() {
        return isBetweenBoundaryFunctionConsumed;
    }

    public boolean isEmptySet() {
        return intervalApplied && intervalExpr == null && staticIntervals.size() == 0;
    }

    public boolean isFullDomain() {
        return intervalApplied && isStatic() && !isStaticOrDirty && IntervalUtils.isFullDomain(staticIntervals, 0);
    }

    public boolean isStatic() {
        return intervalExpr == null && dynamicRangeList.size() == 0;
    }

    /**
     * Whether the model is {@link #isStatic() static} and each of its intervals is a single timestamp.
     */
    public boolean isStaticPoints() {
        if (!isStatic() || isStaticOrDirty) {
            return false;
        }
        for (int i = 0, n = staticIntervals.size(); i < n; i += 2) {
            if (staticIntervals.getQuick(i) != staticIntervals.getQuick(i + 1)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Narrows a WINDOW JOIN slave scan to the union of the master's intervals (or their static
     * upper bound) expanded by the window bounds. This method is best-effort: mixed timestamp
     * precision and unsupported dynamic combinations leave the slave scan less constrained rather
     * than risk omitting rows.
     *
     * @param model    the master interval model
     * @param loOffset the window lower offset, subtracted from each master lower bound;
     *                 {@link Numbers#LONG_NULL} opens the lower side
     * @param hiOffset the window upper offset, added to each master upper bound;
     *                 {@link Long#MAX_VALUE} opens the upper side
     */
    public void merge(RuntimeIntervalModel model, long loOffset, long hiOffset) {
        if (model == null) {
            return;
        }
        final LongList modelIntervals = model.getStaticUpperBoundIntervals();
        final int modelLimit = model.getStaticUpperBoundLimit();
        merge(model.getTimestampDriver(), modelIntervals, modelLimit, loOffset, hiOffset);
    }

    /**
     * {@link #merge(RuntimeIntervalModel, long, long)} with the static intervals of a master model that has no
     * dynamic intervals.
     */
    public void merge(TimestampDriver modelTimestampDriver, LongList modelIntervals, long loOffset, long hiOffset) {
        merge(modelTimestampDriver, modelIntervals, modelIntervals != null ? modelIntervals.size() : 0, loOffset, hiOffset);
    }

    /**
     * Merges intervals from another builder with calendar-aware offset adjustment. This is the
     * and_offset timestamp-pushdown counterpart of {@link #merge(RuntimeIntervalModel, long, long)}
     * and avoids allocating an intermediate RuntimeIntervalModel.
     * <p>
     * The source predicate may extract multiple disjoint intervals (e.g. {@code tt != <lit>} -> two
     * ranges). The offset shift must map to the UNION of the shifted ranges, then intersect that union
     * with this builder's own intervals once - not the per-interval intersection, which collapses to
     * empty for 2+ disjoint ranges. The caller consumes the and_offset predicate only when this
     * method reports success, so a case that cannot
     * be represented here - a runtime/dynamic source bound, or a boundary whose shift wraps out of
     * the timestamp range - returns {@code false} and stays a residual filter rather than a wrong
     * (empty or unconstrained) interval scan.
     *
     * @param other        the builder to merge from
     * @param addMethod    the timestamp add method (from TimestampDriver)
     * @param offset       the offset value to apply, i.e. the NEGATED {@code dateadd} stride
     * @param isInjective  false for the calendar units ('M', 'y'), whose day-of-month clamp folds
     *                     several source timestamps onto one shifted value
     * @param maxTimestamp the ceiling on the forward shift's input, the counterpart of
     *                     {@link io.questdb.griffin.engine.functions.MonotonicTimestampFunction#shiftInputCeiling
     *                     shiftInputCeiling}: the driver's designated-timestamp ceiling when this
     *                     shift sits directly on the column, {@code Long.MAX_VALUE} when an inner
     *                     {@code and_offset} has already shifted it
     * @return true if the offset predicate was fully represented (the caller may consume it); false if
     * it must be left as a residual filter
     */
    public boolean mergeWithAddMethod(
            RuntimeIntervalModelBuilder other,
            TimestampDriver.TimestampAddMethod addMethod,
            int offset,
            boolean isInjective,
            long maxTimestamp
    ) throws SqlException {
        if (other == null || isEmptySet() || addMethod == null || !other.intervalApplied) {
            // A source predicate the analysis consumed without applying an interval constrains nothing,
            // so the caller may consume the and_offset predicate too. The one shape that reaches here is
            // a tautology (a timestamp self-comparison), which every row satisfies. A source
            // contradiction also applies no interval, but it must NOT be consumed unconstrained - it is
            // intercepted a level up, in IntervalExtractor, which can see the contradiction this
            // builder cannot.
            //
            // Nothing merges into this builder, and the caller only clears other on the residual path,
            // so free whatever other still owns rather than leaving it until the pool slot is reused.
            // A hand-written and_offset reaches here with a dynamic bound. See
            // testHandWrittenAndOffsetEmptyModelFreesBound, which leaks 1 KiB without this.
            if (other != null) {
                other.freeAndClear();
            }
            return true;
        }

        if (!other.isStatic()) {
            // The source carries runtime (dynamic) interval bounds whose values are unknown at parse
            // time, so the calendar offset cannot be baked into them here. A partial static prefix is
            // not a safe substitute either: a later runtime UNION may expand beyond it. Leave the
            // predicate as a residual filter instead of consuming it and returning unconstrained
            // results.
            //
            // A hand-written and_offset can carry a bind variable, a runtime-constant function or a
            // '$'-prefixed date-variable string (which compiles through intersectCompiledTickExpr
            // into dynamicRangeList). Dropping this guard
            // returns every row instead of the matching ones - see
            // testHandWrittenAndOffsetDynamicBoundStaysResidual.
            return false;
        }

        if (other.isStaticOrDirty) {
            IntervalUtils.sortAndUnionInPlace(other.staticIntervals, 0);
            other.isStaticOrDirty = false;
        }

        final LongList otherIntervals = other.staticIntervals;
        if (otherIntervals.size() == 0) {
            // We already passed the !other.intervalApplied guard, so a zero-length source interval list
            // means other is an empty set (e.g. the inner predicate compared the timestamp to a NULL
            // bound and reached intersectEmpty()). The offset shift of an empty set is still empty, so
            // this model must intersect to empty rather than stay unconstrained - otherwise the caller
            // consumes the predicate and the scan returns every row instead of none.
            intersectEmpty();
            return true;
        }

        final TimestampDriver otherDriver = other.timestampDriver;
        // A non-injective unit ('M' and 'y' clamp the day of month) stalls: several source timestamps
        // collapse onto one shifted value. Shifting the LOWER boundary lands on the first timestamp of
        // its stall, so that side is already a superset. The UPPER boundary lands on the FIRST
        // timestamp of its stall - and every later one satisfies the predicate as well, so they must
        // stay inside the scan and the bound has to widen past the stall. The interval is then a
        // superset, which the caller keeps re-checking with a residual filter instead of consuming
        // the predicate.
        //
        // The stall is a day-of-month clamp, so it spans at most three days - Jan 31 and the two days
        // after it all fold onto Feb 28. Widening by a whole extra unit also clears it, but at a
        // wildly disproportionate cost: it doubled a one-year scan to two years. Widen by the stall
        // itself instead. Note that the shift is NOT monotone across a clamp - addMonths('03-28
        // 00:00:00.000001', -1) exceeds addMonths('03-29 00:00:00', -1) - so the stall cannot be
        // detected by probing the neighbouring tick, and this bound is applied unconditionally.
        final long stallTicks = isInjective ? 0 : timestampDriver.from(MAX_DAY_CLAMP_STALL_DAYS, ChronoUnit.DAYS);
        // The stored offset is the inverse of the dateadd stride, so the forward shift negates it.
        // Integer.MIN_VALUE has no positive counterpart, which is also why TimestampAddFunctionFactory
        // declines that stride outright.
        if (offset == Integer.MIN_VALUE) {
            return false;
        }
        final int stride = -offset;
        // A fixed-duration unit adds the same constant to every timestamp, so the forward shift is
        // whatever the add method produces from zero - including the wrap, since the forward dateadd
        // computes the very same product. Nanos.addDays is a plain nanos + days * DAY_NANOS.
        final long shift = isInjective ? addMethod.add(0, stride) : 0;
        try {
            parsedIntervals.clear();
            for (int i = 0, n = otherIntervals.size(); i < n; i += 2) {
                final long srcLo = rescale(otherIntervals.getQuick(i), otherDriver);
                final long srcHi = rescale(otherIntervals.getQuick(i + 1), otherDriver);
                long lo;
                long hi;
                if (isInjective) {
                    // Invert the constant shift through the SAME entry point the un-pushed spelling
                    // uses, so the two agree on which shapes are soundly invertible. It answers three
                    // questions this loop used to get wrong on its own: whether the forward shift can
                    // wrap some OTHER timestamp INTO [lo, hi] (splitting the preimage into two ring
                    // arcs a single interval cannot carry), whether shifting a boundary back leaves
                    // the range, and where the OPEN sentinels land - an open upper bound over a
                    // positive shift becomes the finite Long.MAX_VALUE - shift, because the
                    // timestamps above that wrap to the bottom of the range instead of staying above
                    // the bound. Leaving the sentinel open there returned every row for
                    // "t > bound"; leaving the lower one open returned none for "t < bound".
                    shiftedInterval.of(srcLo, srcHi);
                    if (MonotonicTimestampFunction.invertConstantShift(shiftedInterval, shift, maxTimestamp) == MonotonicTimestampFunction.NONE) {
                        // Decline the whole pushdown: the caller frees the temp model and rebuilds the
                        // dateadd as a residual row filter, which re-checks each row with the same
                        // wrapping arithmetic the projection uses. Nothing has been merged into this
                        // builder yet - parsedIntervals is scratch that the finally clears - so an early
                        // return leaves it untouched. Declining one interval means declining all of
                        // them, because the surviving intervals alone would be a narrower scan than the
                        // predicate admits.
                        return false;
                    }
                    lo = shiftedInterval.getLo();
                    hi = shiftedInterval.getHi();
                    // The inverse maps each OPEN sentinel onto the exact domain endpoint it shifts
                    // to. Restore the marker whenever the finite bound it produced excludes no
                    // STORABLE timestamp - a designated timestamp lives in [0, maxTimestamp] - so
                    // the scan keeps its open end, the plan keeps reading MIN/MAX, and the "spans
                    // the whole range" shortcut below stays reachable.
                    //
                    // The lower end always qualifies: a negative shift lands it on
                    // Long.MIN_VALUE + |shift|, which is still negative, and a non-negative shift
                    // leaves the sentinel alone. The upper end qualifies only when the shift cannot
                    // carry a storable timestamp past Long.MAX_VALUE - shift, i.e. when that bound
                    // already sits at or above the ceiling. On TIMESTAMP_NS the ceiling IS
                    // Long.MAX_VALUE, so it never does - and there the finite bound is load-bearing,
                    // because the timestamps above it wrap to the bottom of the range instead of
                    // staying above the source bound.
                    if (srcLo == Numbers.LONG_NULL) {
                        lo = Numbers.LONG_NULL;
                    }
                    if (srcHi == Long.MAX_VALUE && hi >= maxTimestamp) {
                        hi = Long.MAX_VALUE;
                    }
                } else {
                    // A calendar shift is not a constant, so it cannot be measured against the
                    // ceiling; the shared guard tests the shape of the bounds instead.
                    if (MonotonicTimestampFunction.calendarShiftWrapsIntoRange(stride, srcLo, srcHi)) {
                        return false;
                    }
                    isOffsetOutOfRange = false;
                    lo = applyOffset(srcLo, addMethod, offset);
                    hi = applyOffset(srcHi, addMethod, offset);
                    if (isOffsetOutOfRange) {
                        return false;
                    }
                }
                if (stallTicks > 0 && hi != Long.MAX_VALUE && hi != Numbers.LONG_NULL) {
                    // An open or absent bound has no stall to clear; anything else saturates rather
                    // than wrapping past the end of the range.
                    hi = addSaturating(hi, stallTicks);
                }
                if (lo == Numbers.LONG_NULL && hi == Long.MAX_VALUE) {
                    // A shifted interval spans the entire range, so the union does too: the offset
                    // predicate constrains nothing. Keep this builder's own intervals and consume
                    // it. A wrapped boundary cannot reach here - both branches decline above.
                    return true;
                }
                if (lo > hi) {
                    continue; // empty interval, contributes nothing to the union
                }
                // Source intervals are sorted ascending and non-overlapping. A calendar shift is not
                // strictly order-preserving - a clamp can invert two timestamps less than a day apart
                // - but it cannot reorder whole intervals: any span this drops sits below the
                // interval's own minimum preimage. So a single forward pass still merges any overlaps
                // the shift introduces.
                if (parsedIntervals.size() > 0 && lo <= parsedIntervals.getLast()) {
                    if (hi > parsedIntervals.getLast()) {
                        parsedIntervals.setQuick(parsedIntervals.size() - 1, hi);
                    }
                } else {
                    parsedIntervals.add(lo, hi);
                }
            }

            if (parsedIntervals.size() == 0) {
                // Every shifted interval was empty, so their union is empty too.
                intersectEmpty();
            } else if (intervalExpr != null) {
                intersectWithExpr(new IntervalExpr.StaticIntervalsExpr(new LongList(parsedIntervals)));
            } else if (dynamicRangeList.size() > 0) {
                // Keep the complete existing expression in evaluation order and intersect the
                // shifted union once at the end. In particular, a preceding runtime UNION must
                // not run after this outer constraint and add excluded timestamps back.
                appendStaticIntervalsIntersection();
            } else {
                final int divider = staticIntervals.size();
                staticIntervals.add(parsedIntervals);
                if (intervalApplied) {
                    IntervalUtils.intersectInPlace(staticIntervals, divider);
                } else {
                    intervalApplied = true;
                }
            }
            return true;
        } finally {
            parsedIntervals.clear();
        }
    }

    public void of(int timestampType, int partitionBy, CairoConfiguration configuration) {
        this.timestampDriver = ColumnType.getTimestampDriver(timestampType);
        this.partitionBy = partitionBy;
        this.configuration = configuration;
    }

    /**
     * Sets a constant BETWEEN bound as its value rounded up and down to the model's precision; the two
     * differ only for a bound finer than the model.
     */
    public void setBetweenBoundary(long ceil, long floor) {
        if (!betweenBoundarySet) {
            betweenBoundaryCeil = ceil;
            betweenBoundaryFloor = floor;
            betweenBoundarySet = true;
            return;
        }

        if (betweenBoundaryFunc == null) {
            // No Function ownership changes on this branch, so reset temporary parsing state
            // before an empty-model cleanup can throw.
            final long pendingCeil = betweenBoundaryCeil;
            final long pendingFloor = betweenBoundaryFloor;
            resetBetweenParsingState();
            if (ceil == Numbers.LONG_NULL || pendingCeil == Numbers.LONG_NULL) {
                if (!betweenNegated) {
                    intersectEmpty();
                }
                // NOT BETWEEN with NULL does no filtering, consistent with row filtering.
                return;
            }
            final long lo = Math.min(ceil, pendingCeil);
            final long hi = Math.max(floor, pendingFloor);
            if (lo > hi) {
                if (!betweenNegated) {
                    intersectEmpty();
                }
            } else if (!betweenNegated) {
                intersect(lo, hi);
            } else {
                subtractInterval(lo, hi);
            }
            return;
        }

        final Function pendingFunction = betweenBoundaryFunc;
        final int pendingFunctionPosition = betweenBoundaryFuncPosition;
        if (ceil == Numbers.LONG_NULL || isEmptySet()) {
            // This terminal handoff consumes the pending endpoint. Detach it before any adopted
            // cleanup or endpoint close can throw, then complete all cleanup best-effort.
            resetBetweenParsingState();
            Throwable failure = null;
            if (ceil == Numbers.LONG_NULL && !betweenNegated) {
                failure = freeAndClearBestEffort();
                intervalApplied = true;
            }
            failure = Misc.freeBestEffort(failure, pendingFunction);
            CairoException.rethrowCleanupFailure(failure);
            return;
        }

        // Reservation failure is pre-adoption: keep the pending endpoint attached for rollback.
        intersectBetweenSemiDynamic(pendingFunction, pendingFunctionPosition, ceil, floor);
        resetBetweenParsingState();
    }

    public void setBetweenBoundary(Function timestamp, int functionPosition) {
        isBetweenBoundaryFunctionConsumed = false;
        if (!betweenBoundarySet) {
            betweenBoundaryFunc = timestamp;
            betweenBoundaryFuncPosition = functionPosition;
            betweenBoundarySet = true;
            isBetweenBoundaryFunctionConsumed = true;
            return;
        }

        if (betweenBoundaryFunc == null) {
            if (betweenBoundaryCeil == Numbers.LONG_NULL || isEmptySet()) {
                // The incoming endpoint is consumed before cleanup begins. This flag tells the
                // parser not to close it again if a close operation below throws.
                isBetweenBoundaryFunctionConsumed = true;
                final boolean isNullBoundary = betweenBoundaryCeil == Numbers.LONG_NULL;
                resetBetweenParsingState();
                Throwable failure = null;
                if (isNullBoundary && !betweenNegated) {
                    failure = freeAndClearBestEffort();
                    intervalApplied = true;
                }
                failure = Misc.freeBestEffort(failure, timestamp);
                CairoException.rethrowCleanupFailure(failure);
                return;
            }

            // Reservation failure is pre-adoption, so the caller still owns timestamp.
            intersectBetweenSemiDynamic(timestamp, functionPosition, betweenBoundaryCeil, betweenBoundaryFloor);
            isBetweenBoundaryFunctionConsumed = true;
            resetBetweenParsingState();
            return;
        }

        final Function pendingFunction = betweenBoundaryFunc;
        final int pendingFunctionPosition = betweenBoundaryFuncPosition;
        if (isEmptySet()) {
            // Consume and detach both endpoints before closing either one. Pending-first order
            // defines deterministic primary/suppression topology.
            isBetweenBoundaryFunctionConsumed = true;
            resetBetweenParsingState();
            Throwable failure = Misc.freeBestEffort(null, pendingFunction);
            if (timestamp != pendingFunction) {
                failure = Misc.freeBestEffort(failure, timestamp);
            }
            CairoException.rethrowCleanupFailure(failure);
            return;
        }

        // Reservation failure is pre-adoption: the incoming endpoint stays caller-owned and the
        // pending endpoint remains attached for clearBetweenParsing(). When both references point
        // to the same Function, the builder already owns the incoming reference as the pending one.
        isBetweenBoundaryFunctionConsumed = timestamp == pendingFunction;
        intersectBetweenDynamic(timestamp, functionPosition, pendingFunction, pendingFunctionPosition);
        isBetweenBoundaryFunctionConsumed = true;
        resetBetweenParsingState();
    }

    public void setBetweenNegated(boolean isNegated) {
        betweenNegated = isNegated;
    }

    /**
     * Subtracts {@code [lo, hi + adjustment]}; a NULL {@code hi} subtracts nothing.
     */
    public void subtract(long lo, Function hi, short adjustment, int functionPosition) {
        addDynamicInterval(lo, 0, adjustment, IntervalDynamicIndicator.IS_HI_DYNAMIC, IntervalOperation.SUBTRACT, hi, functionPosition);
    }

    /**
     * Subtracts {@code [lo + adjustment, hi]}; a NULL {@code lo} subtracts nothing.
     */
    public void subtract(Function lo, long hi, short adjustment, int functionPosition) {
        addDynamicInterval(0, hi, adjustment, IntervalDynamicIndicator.IS_LO_DYNAMIC, IntervalOperation.SUBTRACT, lo, functionPosition);
    }

    /**
     * Subtracts the intervals of a tick expression with date variables, see {@link #intersectCompiledTickExpr}.
     */
    public void subtractCompiledTickExpr(Function expr) {
        if (isEmptySet()) {
            Misc.free(expr);
            return;
        }
        if (intervalExpr != null) {
            intersectWithOwnedLeaf(expr, 0, (short) 0, IntervalOperation.SUBTRACT_INTERVALS);
            return;
        }
        try {
            reserveEncodedIntervals(1, 0);
            IntervalUtils.encodeInterval(0L, 0L, IntervalOperation.SUBTRACT_INTERVALS, staticIntervals);
            addDynamicFunction(expr, 0, false);
            intervalApplied = true;
        } catch (Throwable th) {
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(th, expr));
        }
    }

    public void subtractEquals(Function function, int functionPosition) {
        addDynamicInterval(0, 0, (short) 0, IntervalDynamicIndicator.IS_LO_HI_DYNAMIC, IntervalOperation.SUBTRACT, function, functionPosition);
    }

    public void subtractInterval(long lo, long hi) {
        if (isEmptySet()) {
            return;
        }

        if (intervalExpr != null) {
            final LongList inverted = new LongList(4);
            inverted.add(lo, hi);
            IntervalUtils.invert(inverted, 0);
            intersectWithExpr(new IntervalExpr.StaticIntervalsExpr(inverted));
            return;
        }

        if (dynamicRangeList.size() == 0) {
            int size = staticIntervals.size();
            staticIntervals.add(lo, hi);
            IntervalUtils.invert(staticIntervals, size);
            if (intervalApplied) {
                IntervalUtils.intersectInPlace(staticIntervals, size);
            }
        } else {
            reserveEncodedIntervals(1, 0);
            IntervalUtils.encodeInterval(lo, hi, IntervalOperation.SUBTRACT, staticIntervals);
            addDynamicFunction(null, 0, false);
        }
        intervalApplied = true;
    }

    /**
     * Subtracts the intervals a parse produced, see {@link #intersectIntervals(LongList)}.
     */
    public void subtractIntervals(LongList intervals) {
        if (isEmptySet()) {
            return;
        }
        try {
            parsedIntervals.clear();
            parsedIntervals.add(intervals);
            subtractParsedIntervals();
        } finally {
            parsedIntervals.clear();
        }
    }

    /**
     * Subtracts the point interval of each value in {@code points} in one O(N log N) sorted pass,
     * leaving {@code points} unmodified.
     */
    public void subtractPoints(LongList points) {
        if (isEmptySet()) {
            return;
        }
        final int n = points.size();
        if (n == 0) {
            return;
        }
        try {
            parsedIntervals.clear();
            parsedIntervals.checkCapacity(2 * n);
            for (int i = 0; i < n; i++) {
                final long value = points.getQuick(i);
                parsedIntervals.add(value, value);
            }
            IntervalUtils.sortAndUnionInPlace(parsedIntervals, 0);
            subtractParsedIntervals();
        } finally {
            parsedIntervals.clear();
        }
    }

    public void subtractRuntimeIntervals(Function intervalFunction, int functionPosition) {
        if (isEmptySet()) {
            // the model is already an empty set, but this builder owns the incoming function
            Misc.free(intervalFunction);
            return;
        }

        if (intervalExpr != null) {
            intersectWithOwnedLeaf(intervalFunction, functionPosition, (short) 0, IntervalOperation.SUBTRACT_INTERVALS);
            return;
        }

        try {
            final boolean isPositioned = isPositionedInterval(intervalFunction);
            reserveEncodedIntervals(1, isPositioned ? 1 : 0);
            IntervalUtils.encodeInterval(0L, 0L, IntervalOperation.SUBTRACT_INTERVALS, staticIntervals);
            addDynamicFunction(intervalFunction, functionPosition, isPositioned);
            intervalApplied = true;
        } catch (Throwable th) {
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(th, intervalFunction));
        }
    }

    public void union(long lo, long hi) {
        if (intervalExpr != null) {
            unionWithExpr(IntervalExpr.StaticIntervalsExpr.ofSingle(lo, hi), 0);
            return;
        }

        if (dynamicRangeList.size() == 0) {
            staticIntervals.add(lo, hi);
            if (intervalApplied) {
                IntervalUtils.unionInPlace(staticIntervals, staticIntervals.size() - 2);
            }
        } else {
            reserveEncodedIntervals(1, 0);
            IntervalUtils.encodeInterval(lo, hi, IntervalOperation.UNION, staticIntervals);
            addDynamicFunction(null, 0, false);
        }
        intervalApplied = true;
    }

    /**
     * Unions another builder into this builder, consuming {@code other}'s functions on success.
     * Treats empty sets as the identity element under union ({@code empty U X = X}).
     */
    public void unionBuilder(RuntimeIntervalModelBuilder other, int position) {
        if (other == null || other.isEmptySet()) {
            if (other != null) {
                other.clear();
            }
            if (!intervalApplied) {
                intervalApplied = true;
            }
            return;
        }
        if (!other.intervalApplied) {
            // Unconstrained [MIN, MAX] absorbs the union.
            Throwable failure = freeAndClearBestEffort();
            staticIntervals.add(Long.MIN_VALUE, Long.MAX_VALUE);
            intervalApplied = true;
            CairoException.rethrowCleanupFailure(failure);
            return;
        }
        if (!intervalApplied || isEmptySet()) {
            adoptFrom(other);
            return;
        }
        if (isStatic() && other.isStatic()) {
            if (isStaticOrDirty || other.isStaticOrDirty) {
                staticIntervals.add(other.staticIntervals);
                IntervalUtils.sortAndUnionInPlace(staticIntervals, 0);
                isStaticOrDirty = false;
            } else {
                final int divider = staticIntervals.size();
                staticIntervals.add(other.staticIntervals);
                IntervalUtils.unionInPlace(staticIntervals, divider);
            }
            other.clear();
            return;
        }
        if (isFullDomain()) {
            other.freeAndClear();
            return;
        }
        if (other.isFullDomain()) {
            Throwable failure = freeAndClearBestEffort();
            failure = other.freeAndClearBestEffort(failure);
            staticIntervals.add(Long.MIN_VALUE, Long.MAX_VALUE);
            intervalApplied = true;
            CairoException.rethrowCleanupFailure(failure);
            return;
        }

        final IntervalExpr left = snapshotAsIntervalExpr();
        final IntervalExpr right = other.snapshotAsIntervalExpr();
        final IntervalExpr combined = IntervalExpr.or(left, right, position);
        if (combined instanceof IntervalExpr.StaticIntervalsExpr s) {
            if (s.isFullDomain()) {
                Throwable failure = freeAndClearBestEffort();
                failure = other.freeAndClearBestEffort(failure);
                staticIntervals.add(Long.MIN_VALUE, Long.MAX_VALUE);
                intervalApplied = true;
                CairoException.rethrowCleanupFailure(failure);
            } else {
                detachAll();
                other.detachAll();
                staticIntervals.add(s.intervals);
                intervalApplied = true;
            }
        } else {
            detachAll();
            other.detachAll();
            intervalExpr = combined;
            intervalApplied = true;
        }
    }

    /**
     * Unions the intervals of a tick expression with date variables, see {@link #intersectCompiledTickExpr}.
     */
    public void unionCompiledTickExpr(Function expr) {
        if (intervalExpr != null) {
            unionWithOwnedLeaf(expr, 0, (short) 0);
            return;
        }
        try {
            reserveEncodedIntervals(1, 0);
            IntervalUtils.encodeInterval(0L, 0L, IntervalOperation.UNION, staticIntervals);
            addDynamicFunction(expr, 0, false);
            intervalApplied = true;
        } catch (Throwable th) {
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(th, expr));
        }
    }

    /**
     * Unions the intervals a parse produced, see {@link #intersectIntervals(LongList)}.
     */
    public void unionIntervals(LongList intervals) {
        try {
            parsedIntervals.clear();
            parsedIntervals.add(intervals);
            unionParsedIntervals();
        } finally {
            parsedIntervals.clear();
        }
    }

    /**
     * Unions the point interval of each of {@code values}, with the result of {@link #union(long, long)} for each
     * value in turn; static and tree builders merge them in one sorted pass instead of one pass per value.
     */
    public void unionPoints(LongList values) {
        final int n = values.size();
        if (n == 0) {
            return;
        }
        if (intervalExpr != null) {
            final LongList pointIntervals = new LongList(2 * n);
            for (int i = 0; i < n; i++) {
                final long v = values.getQuick(i);
                pointIntervals.add(v, v);
            }
            IntervalUtils.sortAndUnionInPlace(pointIntervals, 0);
            unionWithExpr(new IntervalExpr.StaticIntervalsExpr(pointIntervals), 0);
            return;
        }
        if (dynamicRangeList.size() > 0) {
            for (int i = 0; i < n; i++) {
                union(values.getQuick(i), values.getQuick(i));
            }
            return;
        }
        final int size = staticIntervals.size();
        staticIntervals.checkCapacity(size + 2 * n);
        for (int i = 0; i < n; i++) {
            staticIntervals.add(values.getQuick(i), values.getQuick(i));
        }
        IntervalUtils.sortAndUnionInPlace(staticIntervals, size);
        if (intervalApplied) {
            IntervalUtils.unionInPlace(staticIntervals, size);
        }
        intervalApplied = true;
    }

    public void unionRuntimeTimestamp(Function function, int functionPosition) {
        if (intervalExpr != null) {
            unionWithOwnedLeaf(function, functionPosition, IntervalDynamicIndicator.IS_LO_HI_DYNAMIC);
            return;
        }
        try {
            final boolean isCursor = function.getType() == ColumnType.CURSOR;
            reserveEncodedIntervals(1, isCursor ? 1 : 0);
            IntervalUtils.encodeInterval(0, 0, (short) 0, IntervalDynamicIndicator.IS_LO_HI_DYNAMIC, IntervalOperation.UNION, staticIntervals);
            addDynamicFunction(function, functionPosition, isCursor);
            intervalApplied = true;
        } catch (Throwable th) {
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(th, function));
        }
    }

    protected ObjList<Function> copyDynamicRangeList() {
        return new ObjList<>(dynamicRangeList);
    }

    /**
     * Returns null when no function recorded a position: null is the "no positions"
     * sentinel {@code RuntimeIntervalModel.getFunctionPosition()} already handles, so the
     * common case without positions skips allocating a dead empty IntList per built model.
     */
    protected IntList copyFunctionPositions() {
        return functionPositions.size() > 0 ? new IntList(functionPositions) : null;
    }

    protected LongList copyStaticIntervals() {
        return new LongList(staticIntervals);
    }

    protected RuntimeIntrinsicIntervalModel createExprModel(IntervalExpr expr) {
        return new RuntimeIntervalModel(timestampDriver, partitionBy, expr, configuration);
    }

    protected RuntimeIntrinsicIntervalModel createModel(
            LongList staticIntervals,
            ObjList<Function> dynamicRangeList,
            IntList functionPositions
    ) {
        return new RuntimeIntervalModel(
                timestampDriver,
                partitionBy,
                staticIntervals,
                dynamicRangeList,
                functionPositions
        );
    }

    /**
     * Copies the accumulated state into a new model instance. Everything fallible in build() -
     * the defensive list copies and the model constructor - lives here, so that ownership of the
     * dynamic functions transfers to the model only after this method returns. The protected copy
     * and creation methods let tests fail each allocation stage deterministically.
     */
    protected RuntimeIntrinsicIntervalModel newModel() {
        assert !isStaticOrDirty;
        if (intervalExpr != null) {
            assert !(intervalExpr instanceof IntervalExpr.OrExpr o && o.isStaticDirty);
            return createExprModel(intervalExpr);
        }
        final LongList staticIntervals = copyStaticIntervals();
        final ObjList<Function> dynamicRangeList = copyDynamicRangeList();
        final IntList functionPositions = copyFunctionPositions();
        return createModel(staticIntervals, dynamicRangeList, functionPositions);
    }

    /**
     * Reserves capacity for {@code intervalCount} encoded intervals and their functions, plus
     * {@code positionCount} sparse error positions, before any list is mutated. Growth is
     * the only failure mode of the appends that follow, so reserving up front makes a multi-entry
     * append effectively atomic: a failure leaves the lists untouched and every involved Function
     * with its previous owner. Overridable so tests can inject an allocation failure at the single
     * fallible point of the append.
     */
    protected void reserveEncodedIntervals(int intervalCount, int positionCount) {
        staticIntervals.checkCapacity(staticIntervals.size() + intervalCount * IntervalUtils.STATIC_LONGS_PER_DYNAMIC_INTERVAL);
        dynamicRangeList.checkCapacity(dynamicRangeList.size() + intervalCount);
        functionPositions.checkCapacity(functionPositions.size() + positionCount);
    }

    /**
     * No-op test hook that {@link #intersectWithExpr(IntervalExpr, boolean)} and
     * {@link #unionWithExpr(IntervalExpr, int)} call before combining an incoming expression
     * into the tree-mode {@code intervalExpr}. Subclasses may override this method to inject a
     * deterministic allocation failure on tree-mode error paths.
     */
    protected void reserveTreeNode() {
    }

    private static long addSaturating(long value, long offset) {
        final long result = value + offset;
        if (((value ^ result) & (offset ^ result)) < 0) {
            return value < 0 ? Numbers.LONG_NULL : Long.MAX_VALUE;
        }
        return result;
    }

    /**
     * Whether the runtime intervals of the function report their errors at its position: text, which the model
     * parses, and a cursor; an INTERVAL value has no error to report.
     */
    private static boolean isPositionedInterval(Function intervalFunction) {
        return !ColumnType.isInterval(intervalFunction.getType());
    }

    private static long subtractSaturating(long value, long offset) {
        final long result = value - offset;
        if (((value ^ offset) & (value ^ result)) < 0) {
            return value < 0 ? Numbers.LONG_NULL : Long.MAX_VALUE;
        }
        return result;
    }

    private void addDynamicFunction(Function function, int functionPosition, boolean isPositioned) {
        // Callers reserve all applicable lists and snapshot the position classification before
        // model mutation, so commit performs no user callbacks or capacity growth.
        dynamicRangeList.add(function);
        if (isPositioned) {
            functionPositions.add(functionPosition);
        }
    }

    private void addDynamicInterval(long lo, long hi, short adjustment, short dynamicIndicator, short operation, Function function, int functionPosition) {
        if (isEmptySet()) {
            // the model is already an empty set, but this builder owns the incoming function
            Misc.free(function);
            return;
        }

        if (intervalExpr != null) {
            intersectWithOwnedLeaf(function, functionPosition, lo, hi, adjustment, dynamicIndicator, operation);
            return;
        }

        try {
            final boolean isCursor = function.getType() == ColumnType.CURSOR;
            reserveEncodedIntervals(1, isCursor ? 1 : 0);
            IntervalUtils.encodeInterval(lo, hi, adjustment, dynamicIndicator, operation, staticIntervals);
            addDynamicFunction(function, functionPosition, isCursor);
            intervalApplied = true;
        } catch (Throwable th) {
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(th, function));
        }
    }

    private void adoptFrom(RuntimeIntervalModelBuilder other) {
        assert !intervalApplied || isEmptySet();
        if (other.intervalExpr != null) {
            intervalExpr = other.intervalExpr;
            other.detachAll();
            intervalApplied = true;
            return;
        }
        if (other.dynamicRangeList.size() == 0) {
            staticIntervals.add(other.staticIntervals);
            isStaticOrDirty = other.isStaticOrDirty;
            other.clear();
            intervalApplied = true;
            return;
        }
        // Flat dynamic transfer: reserve before mutating so failure leaves other untouched.
        staticIntervals.checkCapacity(other.staticIntervals.size());
        dynamicRangeList.checkCapacity(other.dynamicRangeList.size());
        functionPositions.checkCapacity(other.functionPositions.size());
        staticIntervals.add(other.staticIntervals);
        dynamicRangeList.addAll(other.dynamicRangeList);
        functionPositions.addAll(other.functionPositions);
        other.detachAll();
        intervalApplied = true;
    }

    private void appendStaticIntervals() {
        if (parsedIntervals.size() == 0) {
            intersectEmpty();
        } else {
            appendStaticIntervalsIntersection();
        }
    }

    private void appendStaticIntervalsIntersection() {
        final int intervalCount = parsedIntervals.size() / 2;
        reserveEncodedIntervals(intervalCount, 0);
        for (int i = 0; i < intervalCount; i++) {
            IntervalUtils.encodeInterval(
                    parsedIntervals.getQuick(i * 2),
                    parsedIntervals.getQuick(i * 2 + 1),
                    i == 0 ? intervalCount : 0,
                    PeriodType.NONE,
                    1,
                    i == 0 ? IntervalOperation.INTERSECT_INTERVALS : IntervalOperation.NONE,
                    staticIntervals
            );
            addDynamicFunction(null, 0, false);
        }
    }

    private void appendStaticIntervalsUnion() {
        final int intervalCount = parsedIntervals.size() / 2;
        reserveEncodedIntervals(intervalCount, 0);
        for (int i = 0; i < intervalCount; i++) {
            IntervalUtils.encodeInterval(
                    parsedIntervals.getQuick(i * 2),
                    parsedIntervals.getQuick(i * 2 + 1),
                    IntervalOperation.UNION,
                    staticIntervals
            );
            addDynamicFunction(null, 0, false);
        }
    }

    /**
     * Applies the CALENDAR offset ({@code 'M'}, {@code 'y'}) to one source interval boundary already
     * expressed in this builder's resolution, leaving the open-ended sentinels untouched. The
     * fixed-tick units do not come here - {@link #mergeWithAddMethod} inverts those through
     * {@link io.questdb.griffin.engine.functions.MonotonicTimestampFunction#invertConstantShift
     * invertConstantShift}, the same entry point the row-filter spelling uses.
     * <p>
     * A wrap in EITHER direction declines the whole pushdown. The check detects a WRAP, not a
     * mathematical excursion, and the forward {@code dateadd} wraps too, so for a stride large enough
     * to wrap the projection lands back inside the range and rows really do satisfy the predicate.
     * Declaring the scan empty there would silently drop them.
     * <p>
     * Collapsing the wrapped boundary to the open sentinel instead does not work either, because the
     * preimage of a wrapped shift is not an interval: it is the two pieces the wrap splits it into.
     * {@code [lo - D, hi - D]} with only {@code lo - D} wrapping covers the piece below {@code hi - D}
     * and loses the one above {@code lo - D} entirely. That is not a superset, so no residual filter
     * can repair it - a filter only ever removes rows. Only when the OTHER boundary is already open
     * does the collapse produce a superset, and distinguishing that case buys nothing over declining.
     * <p>
     * So this raises {@code isOffsetOutOfRange} for every wrap and the caller declines, leaving the
     * {@code dateadd} as a residual row filter that re-checks every row with the same wrapping
     * arithmetic. Throwing, which is what this used to do, made the optimiser's own arithmetic a
     * user-visible error on a perfectly valid query.
     * <p>
     * The wrap handling is deliberately side-agnostic - it raises {@code isOffsetOutOfRange} for
     * either boundary wrapping - so the caller need not tell {@code applyOffset} which side it holds.
     */
    private long applyOffset(long base, TimestampDriver.TimestampAddMethod addMethod, int offset) {
        if (base == Numbers.LONG_NULL || base == Long.MAX_VALUE || offset == 0) {
            return base;
        }
        final long result = addMethod.add(base, offset);
        // A positive offset that lowers the value has overflowed; a negative one that raises it has
        // underflowed.
        if (offset > 0 && result < base) {
            // The boundary wrapped past the end of the range, whichever side it guards.
            isOffsetOutOfRange = true;
            return Long.MAX_VALUE;
        }
        if (offset < 0 && result > base) {
            // The boundary wrapped below the start of the range, whichever side it guards.
            isOffsetOutOfRange = true;
            return Numbers.LONG_NULL;
        }
        return result;
    }

    private void clearScratchLists() {
        if (dynamicRangeList.size() > MAX_RETAINED_SCRATCH_CAPACITY) {
            dynamicRangeList = new ObjList<>();
        } else {
            dynamicRangeList.clear();
        }
        if (functionPositions.capacity() > MAX_RETAINED_SCRATCH_CAPACITY) {
            functionPositions.restoreInitialCapacity();
        } else {
            functionPositions.clear();
        }
        if (staticIntervals.capacity() > MAX_RETAINED_SCRATCH_CAPACITY) {
            staticIntervals.restoreInitialCapacity();
        } else {
            staticIntervals.clear();
        }
        if (parsedIntervals.capacity() > MAX_RETAINED_SCRATCH_CAPACITY) {
            parsedIntervals.restoreInitialCapacity();
        } else {
            parsedIntervals.clear();
        }
    }

    private void detachAll() {
        isOwnershipTransferred = false;
        isOffsetOutOfRange = false;
        isStaticOrDirty = false;
        resetBetweenParsingState();
        clearScratchLists();
        intervalExpr = null;
        intervalApplied = false;
    }

    private Throwable freeAndClearBestEffort() {
        return freeAndClearBestEffort(null);
    }

    private Throwable freeIntervalStateBestEffort(Throwable primary) {
        isOwnershipTransferred = false;
        isOffsetOutOfRange = false;
        isStaticOrDirty = false;
        Throwable failure = Misc.freeObjListBestEffort(primary, dynamicRangeList);
        clearScratchLists();
        final IntervalExpr expr = intervalExpr;
        intervalExpr = null;
        if (expr != null) {
            failure = expr.closeBestEffort(failure);
        }
        intervalApplied = false;
        return failure;
    }

    private int getFunctionPosition(int positionIndex) {
        return positionIndex < functionPositions.size()
                ? functionPositions.getQuick(positionIndex)
                : 0;
    }

    private void intersectBetweenDynamic(Function funcValue1, int funcPosition1, Function funcValue2, int funcPosition2) {
        assert !isEmptySet();

        if (intervalExpr != null) {
            final IntervalExpr leaf;
            if (funcValue1 == funcValue2) {
                final short operation = betweenNegated ? IntervalOperation.SUBTRACT : IntervalOperation.INTERSECT;
                leaf = new IntervalExpr.DynamicLeafExpr(
                        funcValue1,
                        funcValue1.getType() == ColumnType.CURSOR ? funcPosition1 : 0,
                        null,
                        0,
                        0L,
                        0L,
                        (short) 0,
                        IntervalDynamicIndicator.IS_LO_HI_DYNAMIC,
                        operation
                );
            } else {
                final short operation = betweenNegated ? IntervalOperation.SUBTRACT_BETWEEN : IntervalOperation.INTERSECT_BETWEEN;
                leaf = new IntervalExpr.DynamicLeafExpr(
                        funcValue1,
                        funcValue1.getType() == ColumnType.CURSOR ? funcPosition1 : 0,
                        funcValue2,
                        funcValue2.getType() == ColumnType.CURSOR ? funcPosition2 : 0,
                        0L,
                        0L,
                        (short) 0,
                        IntervalDynamicIndicator.IS_LO_SEPARATE_DYNAMIC,
                        operation
                );
            }
            intersectWithExpr(leaf);
            return;
        }

        if (funcValue1 == funcValue2) {
            // Evaluate and own a shared endpoint once. Adding the same Function twice would close
            // it twice when the runtime model is released.
            final boolean isCursor = funcValue1.getType() == ColumnType.CURSOR;
            reserveEncodedIntervals(1, isCursor ? 1 : 0);
            final short operation = betweenNegated ? IntervalOperation.SUBTRACT : IntervalOperation.INTERSECT;
            IntervalUtils.encodeInterval(0, 0, (short) 0, IntervalDynamicIndicator.IS_LO_HI_DYNAMIC, operation, staticIntervals);
            addDynamicFunction(funcValue1, funcPosition1, isCursor);
        } else {
            // Reserve capacity for the whole operation before mutating any list or adopting either
            // function: a growth failure here leaves both functions with their previous owners and
            // the lists untouched, instead of adopting one endpoint (double-closed by the caller and
            // this builder) while stranding the other.
            final boolean isCursor1 = funcValue1.getType() == ColumnType.CURSOR;
            final boolean isCursor2 = funcValue2.getType() == ColumnType.CURSOR;
            reserveEncodedIntervals(2, (isCursor1 ? 1 : 0) + (isCursor2 ? 1 : 0));

            final short operation = betweenNegated ? IntervalOperation.SUBTRACT_BETWEEN : IntervalOperation.INTERSECT_BETWEEN;
            IntervalUtils.encodeInterval(0, 0, (short) 0, IntervalDynamicIndicator.IS_LO_SEPARATE_DYNAMIC, operation, staticIntervals);
            IntervalUtils.encodeInterval(0, 0, (short) 0, IntervalDynamicIndicator.IS_LO_SEPARATE_DYNAMIC, operation, staticIntervals);
            addDynamicFunction(funcValue1, funcPosition1, isCursor1);
            addDynamicFunction(funcValue2, funcPosition2, isCursor2);
        }
        intervalApplied = true;
    }

    private void intersectBetweenSemiDynamic(Function funcValue, int funcPosition, long constCeil, long constFloor) {
        assert constCeil != Numbers.LONG_NULL;
        assert !isEmptySet();

        if (intervalExpr != null) {
            final short operation = betweenNegated ? IntervalOperation.SUBTRACT_BETWEEN : IntervalOperation.INTERSECT_BETWEEN;
            final IntervalExpr leaf = new IntervalExpr.DynamicLeafExpr(
                    funcValue,
                    funcValue.getType() == ColumnType.CURSOR ? funcPosition : 0,
                    null,
                    0,
                    constCeil,
                    constFloor,
                    (short) 0,
                    IntervalDynamicIndicator.IS_HI_DYNAMIC,
                    operation
            );
            intersectWithExpr(leaf);
            return;
        }

        // Reserve capacity for the whole operation before mutating any list or adopting the
        // function: a growth failure here leaves the function with its previous owner and the
        // lists untouched and aligned.
        final boolean isCursor = funcValue.getType() == ColumnType.CURSOR;
        reserveEncodedIntervals(1, isCursor ? 1 : 0);

        short operation = betweenNegated ? IntervalOperation.SUBTRACT_BETWEEN : IntervalOperation.INTERSECT_BETWEEN;
        IntervalUtils.encodeInterval(constCeil, constFloor, (short) 0, IntervalDynamicIndicator.IS_HI_DYNAMIC, operation, staticIntervals);
        addDynamicFunction(funcValue, funcPosition, isCursor);
        intervalApplied = true;
    }

    /**
     * Intersects the statically parsed intervals with the dynamic model; no intervals leave nothing.
     */
    private void intersectParsedIntervals() {
        if (intervalExpr != null) {
            if (parsedIntervals.size() == 0) {
                intersectEmpty();
            } else {
                intersectWithExpr(new IntervalExpr.StaticIntervalsExpr(new LongList(parsedIntervals)));
            }
        } else if (dynamicRangeList.size() == 0) {
            final int size = staticIntervals.size();
            staticIntervals.add(parsedIntervals);
            if (intervalApplied) {
                IntervalUtils.intersectInPlace(staticIntervals, size);
            }
        } else {
            appendStaticIntervals();
        }
        intervalApplied = true;
    }

    private void intersectWithExpr(IntervalExpr expr) {
        intersectWithExpr(expr, false);
    }

    private void intersectWithExpr(IntervalExpr expr, boolean isOwnedExpr) {
        assert intervalExpr != null;
        final IntervalExpr combined;
        try {
            reserveTreeNode();
            combined = IntervalExpr.and(intervalExpr, expr);
        } catch (Throwable th) {
            if (isOwnedExpr) {
                expr.closeBestEffort(th);
            }
            throw th;
        }
        if (combined == IntervalExpr.StaticIntervalsExpr.EMPTY) {
            Throwable failure = freeIntervalStateBestEffort(null);
            failure = expr.closeBestEffort(failure);
            intervalApplied = true;
            CairoException.rethrowCleanupFailure(failure);
        } else {
            intervalExpr = combined;
            intervalApplied = true;
        }
    }

    private void intersectWithOwnedLeaf(
            Function function,
            int functionPosition,
            short dynamicIndicator,
            short operation
    ) {
        intersectWithOwnedLeaf(function, functionPosition, 0L, 0L, (short) 0, dynamicIndicator, operation);
    }

    private void intersectWithOwnedLeaf(
            Function function,
            int functionPosition,
            long staticLo,
            long staticHi,
            short adjustment,
            short dynamicIndicator,
            short operation
    ) {
        final IntervalExpr leaf;
        try {
            final boolean isPositioned = (operation == IntervalOperation.INTERSECT_INTERVALS || operation == IntervalOperation.SUBTRACT_INTERVALS)
                    ? !(function instanceof CompiledTickExpression || function instanceof TimestampMonotonicInverter || ColumnType.isInterval(function.getType()))
                    : function.getType() == ColumnType.CURSOR;
            leaf = new IntervalExpr.DynamicLeafExpr(
                    function,
                    isPositioned ? functionPosition : 0,
                    null,
                    0,
                    staticLo,
                    staticHi,
                    adjustment,
                    dynamicIndicator,
                    operation
            );
        } catch (Throwable th) {
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(th, function));
            return;
        }
        intersectWithExpr(leaf, true);
    }

    private void merge(TimestampDriver modelTimestampDriver, @Nullable LongList modelIntervals, int modelLimit, long loOffset, long hiOffset) {
        if (isEmptySet() || modelIntervals == null || modelLimit == 0
                || timestampDriver.getTimestampType() != modelTimestampDriver.getTimestampType()) {
            return;
        }
        try {
            parsedIntervals.clear();
            for (int i = 0; i < modelLimit; i += 2) {
                final long lo = offsetIntervalLo(modelIntervals.getQuick(i), loOffset, modelTimestampDriver);
                final long hi = offsetIntervalHi(modelIntervals.getQuick(i + 1), hiOffset, modelTimestampDriver);
                if (lo == Numbers.LONG_NULL && hi == Long.MAX_VALUE) {
                    // One expanded master interval covers the full domain, so its union adds no
                    // useful constraint to the slave scan.
                    return;
                }
                if (lo > hi) {
                    continue;
                }

                // Master intervals are sorted. Applying the same monotonic, saturating shifts to
                // every pair preserves that order; coalesce overlaps the expansion introduces.
                if (parsedIntervals.size() > 0 && lo <= parsedIntervals.getLast()) {
                    if (hi > parsedIntervals.getLast()) {
                        parsedIntervals.setQuick(parsedIntervals.size() - 1, hi);
                    }
                } else {
                    parsedIntervals.add(lo, hi);
                }
            }

            if (parsedIntervals.size() == 0) {
                intersectEmpty();
                return;
            }

            if (intervalExpr != null) {
                intersectWithExpr(new IntervalExpr.StaticIntervalsExpr(new LongList(parsedIntervals)));
                return;
            }
            if (dynamicRangeList.size() > 0) {
                // The encoded dynamic suffix can intersect one static interval atomically, but it
                // cannot express an atomic intersection with a static union. Keep the existing
                // (wider) slave scan for a multi-range union.
                if (parsedIntervals.size() == 2) {
                    intersect(parsedIntervals.getQuick(0), parsedIntervals.getQuick(1));
                }
                return;
            }

            final int divider = staticIntervals.size();
            staticIntervals.add(parsedIntervals);
            if (intervalApplied) {
                IntervalUtils.intersectInPlace(staticIntervals, divider);
            } else {
                intervalApplied = true;
            }
        } finally {
            parsedIntervals.clear();
        }
    }

    private long offsetIntervalHi(long hi, long hiOffset, TimestampDriver modelTimestampDriver) {
        if (hi == Long.MAX_VALUE || hiOffset == Long.MAX_VALUE) {
            return Long.MAX_VALUE;
        }
        if (hi != Numbers.LONG_NULL) {
            hi = timestampDriver.from(hi, modelTimestampDriver.getTimestampType());
        }
        return addSaturating(hi, hiOffset);
    }

    private long offsetIntervalLo(long lo, long loOffset, TimestampDriver modelTimestampDriver) {
        if (lo == Numbers.LONG_NULL || loOffset == Numbers.LONG_NULL) {
            return Numbers.LONG_NULL;
        }
        lo = timestampDriver.from(lo, modelTimestampDriver.getTimestampType());
        return subtractSaturating(lo, loOffset);
    }

    /**
     * Converts one source interval boundary from the source driver's resolution into this builder's,
     * leaving the open-ended sentinels alone: both are domain markers rather than timestamps, and
     * rescaling them would turn an open end into a finite one.
     */
    private long rescale(long value, TimestampDriver otherDriver) {
        if (value == Numbers.LONG_NULL || value == Long.MAX_VALUE) {
            return value;
        }
        return timestampDriver.from(value, otherDriver.getTimestampType());
    }

    private void resetBetweenParsingState() {
        betweenBoundarySet = false;
        betweenBoundaryFunc = null;
        betweenBoundaryFuncPosition = 0;
        betweenBoundaryCeil = Numbers.LONG_NULL;
        betweenBoundaryFloor = Numbers.LONG_NULL;
    }

    private IntervalExpr snapshotAsIntervalExpr() {
        if (!intervalApplied) {
            return IntervalExpr.StaticIntervalsExpr.FULL_DOMAIN;
        }
        if (intervalExpr != null) {
            return intervalExpr;
        }
        if (dynamicRangeList.size() == 0) {
            if (staticIntervals.size() == 0) {
                return IntervalExpr.StaticIntervalsExpr.EMPTY;
            }
            if (isStaticOrDirty) {
                IntervalUtils.sortAndUnionInPlace(staticIntervals, 0);
                isStaticOrDirty = false;
            }
            return new IntervalExpr.StaticIntervalsExpr(new LongList(staticIntervals));
        }

        final int size = staticIntervals.size();
        final int dynamicStart = size - dynamicRangeList.size() * IntervalUtils.STATIC_LONGS_PER_DYNAMIC_INTERVAL;
        IntervalExpr acc = null;
        if (dynamicStart > 0) {
            final LongList prefix = new LongList(dynamicStart);
            prefix.add(staticIntervals, 0, dynamicStart);
            acc = new IntervalExpr.StaticIntervalsExpr(prefix);
        }

        int positionIndex = 0;
        int dynamicIndex = 0;
        for (int i = dynamicStart; i < size; i += IntervalUtils.STATIC_LONGS_PER_DYNAMIC_INTERVAL) {
            final Function func = dynamicRangeList.getQuick(dynamicIndex++);
            final short operation = IntervalUtils.getEncodedOperation(staticIntervals, i);
            final IntervalExpr step;
            if (func == null) {
                final LongList stepIntervals = new LongList();
                if (operation == IntervalOperation.INTERSECT_INTERVALS) {
                    final int intervalCount = IntervalUtils.decodePeriod(staticIntervals, i);
                    assert intervalCount > 0;
                    for (int k = 0; k < intervalCount; k++) {
                        final int idx = i + k * IntervalUtils.STATIC_LONGS_PER_DYNAMIC_INTERVAL;
                        stepIntervals.add(
                                IntervalUtils.decodeIntervalLo(staticIntervals, idx),
                                IntervalUtils.decodeIntervalHi(staticIntervals, idx)
                        );
                    }
                    i += (intervalCount - 1) * IntervalUtils.STATIC_LONGS_PER_DYNAMIC_INTERVAL;
                    dynamicIndex += intervalCount - 1;
                } else {
                    stepIntervals.add(staticIntervals, i, i + IntervalUtils.STATIC_LONGS_PER_DYNAMIC_INTERVAL);
                    IntervalUtils.applyLastEncodedInterval(timestampDriver, stepIntervals);
                    if (operation == IntervalOperation.SUBTRACT || operation == IntervalOperation.SUBTRACT_BETWEEN) {
                        IntervalUtils.invert(stepIntervals, 0);
                    }
                }
                step = new IntervalExpr.StaticIntervalsExpr(stepIntervals);
            } else {
                final long lo = IntervalUtils.decodeIntervalLo(staticIntervals, i);
                final long hi = IntervalUtils.decodeIntervalHi(staticIntervals, i);
                final short adjustment = IntervalUtils.getEncodedAdjustment(staticIntervals, i);
                final short dynamicIndicator = IntervalUtils.getEncodedDynamicIndicator(staticIntervals, i);
                final boolean isPositioned1 = (operation == IntervalOperation.INTERSECT_INTERVALS || operation == IntervalOperation.SUBTRACT_INTERVALS)
                        ? !(func instanceof CompiledTickExpression || func instanceof TimestampMonotonicInverter || ColumnType.isInterval(func.getType()))
                        : func.getType() == ColumnType.CURSOR;
                final int pos1 = isPositioned1 ? getFunctionPosition(positionIndex++) : 0;
                Function func2 = null;
                int pos2 = 0;
                if (dynamicIndicator == IntervalDynamicIndicator.IS_LO_SEPARATE_DYNAMIC) {
                    i += IntervalUtils.STATIC_LONGS_PER_DYNAMIC_INTERVAL;
                    func2 = dynamicRangeList.getQuick(dynamicIndex++);
                    pos2 = func2.getType() == ColumnType.CURSOR ? getFunctionPosition(positionIndex++) : 0;
                }
                step = new IntervalExpr.DynamicLeafExpr(func, pos1, func2, pos2, lo, hi, adjustment, dynamicIndicator, operation);
            }

            if (acc == null) {
                acc = step;
            } else if (operation == IntervalOperation.UNION) {
                acc = IntervalExpr.orAppendPreserveDynamic(acc, step, 0);
            } else {
                acc = IntervalExpr.andAppendPreserveDynamic(acc, step);
            }
        }
        if (acc instanceof IntervalExpr.OrExpr orExpr && orExpr.isStaticDirty) {
            orExpr.sortStaticInPlace();
        }
        return acc != null ? acc : IntervalExpr.StaticIntervalsExpr.EMPTY;
    }

    private void subtractParsedIntervals() {
        if (intervalExpr != null) {
            IntervalUtils.invert(parsedIntervals, 0);
            if (parsedIntervals.size() == 0) {
                intersectEmpty();
            } else {
                intersectWithExpr(new IntervalExpr.StaticIntervalsExpr(new LongList(parsedIntervals)));
            }
        } else if (dynamicRangeList.size() == 0) {
            final int size = staticIntervals.size();
            staticIntervals.add(parsedIntervals);
            IntervalUtils.invert(staticIntervals, size);
            if (intervalApplied) {
                IntervalUtils.intersectInPlace(staticIntervals, size);
            }
        } else {
            IntervalUtils.invert(parsedIntervals, 0);
            appendStaticIntervals();
        }
        intervalApplied = true;
    }

    private void unionParsedIntervals() {
        if (intervalExpr != null) {
            if (parsedIntervals.size() > 0) {
                unionWithExpr(new IntervalExpr.StaticIntervalsExpr(new LongList(parsedIntervals)), 0);
            }
        } else if (dynamicRangeList.size() == 0) {
            final int size = staticIntervals.size();
            staticIntervals.add(parsedIntervals);
            if (intervalApplied) {
                IntervalUtils.unionInPlace(staticIntervals, size);
            }
        } else {
            appendStaticIntervalsUnion();
        }
        intervalApplied = true;
    }

    private void unionWithExpr(IntervalExpr expr, int position) {
        assert intervalExpr != null;
        final IntervalExpr combined;
        try {
            reserveTreeNode();
            combined = IntervalExpr.or(intervalExpr, expr, position);
        } catch (Throwable th) {
            expr.closeBestEffort(th);
            throw th;
        }
        if (combined instanceof IntervalExpr.StaticIntervalsExpr s && s.isFullDomain()) {
            Throwable failure = freeIntervalStateBestEffort(null);
            failure = expr.closeBestEffort(failure);
            staticIntervals.add(Long.MIN_VALUE, Long.MAX_VALUE);
            intervalApplied = true;
            CairoException.rethrowCleanupFailure(failure);
        } else {
            intervalExpr = combined;
            intervalApplied = true;
        }
    }

    private void unionWithOwnedLeaf(
            Function function,
            int functionPosition,
            short dynamicIndicator
    ) {
        final IntervalExpr leaf;
        try {
            leaf = new IntervalExpr.DynamicLeafExpr(
                    function,
                    function.getType() == ColumnType.CURSOR ? functionPosition : 0,
                    null,
                    0,
                    0L,
                    0L,
                    (short) 0,
                    dynamicIndicator,
                    IntervalOperation.UNION
            );
        } catch (Throwable th) {
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(th, function));
            return;
        }
        unionWithExpr(leaf, functionPosition);
    }
}
