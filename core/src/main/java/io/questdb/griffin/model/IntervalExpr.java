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
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.ScalarSubQueryTimestampFunction;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * Composable expression tree for evaluating dynamic designated-timestamp intervals over arbitrary
 * {@code AND}/{@code OR} combinations. Owned nodes are mutated in place during builder construction
 * for amortized O(1) incremental appends and become immutable once handed to
 * {@link RuntimeIntervalModel}. Every node evaluates to a sorted, non-overlapping list of inclusive
 * {@code [lo, hi]} pairs appended to a shared output buffer starting at the caller's base offset,
 * leaving all earlier elements untouched.
 */
abstract class IntervalExpr implements QuietCloseable {

    static IntervalExpr and(IntervalExpr left, IntervalExpr right) {
        assert !(left instanceof OrExpr lo && lo.isStaticDirty);
        assert !(right instanceof OrExpr ro && ro.isStaticDirty);
        if ((left instanceof StaticIntervalsExpr ls && ls.isEmpty())
                || (right instanceof StaticIntervalsExpr rs && rs.isEmpty())) {
            return StaticIntervalsExpr.EMPTY;
        }
        if (left instanceof StaticIntervalsExpr ls && ls.isFullDomain()) {
            return right;
        }
        if (right instanceof StaticIntervalsExpr rs && rs.isFullDomain()) {
            return left;
        }

        final LongList leftStatic = extractAndStatic(left);
        final LongList rightStatic = extractAndStatic(right);
        final LongList mergedStatic;
        if (leftStatic != null && rightStatic != null) {
            final int divider = leftStatic.size();
            leftStatic.add(rightStatic);
            IntervalUtils.intersectInPlace(leftStatic, divider);
            if (leftStatic.size() == 0) {
                // Static collapse happens before mutating either side's children list so callers
                // close left and right independently without double-closing any Function.
                return StaticIntervalsExpr.EMPTY;
            }
            mergedStatic = leftStatic;
        } else {
            mergedStatic = leftStatic != null ? leftStatic : rightStatic;
        }

        if (left instanceof StaticIntervalsExpr && right instanceof StaticIntervalsExpr) {
            return left;
        }
        if (left instanceof AndExpr leftAnd) {
            if (right instanceof AndExpr rightAnd) {
                leftAnd.children.checkCapacity(leftAnd.children.size() + rightAnd.children.size());
                leftAnd.staticIntervals = mergedStatic;
                leftAnd.children.addAll(rightAnd.children);
            } else {
                if (!(right instanceof StaticIntervalsExpr)) {
                    leftAnd.children.add(right);
                }
                leftAnd.staticIntervals = mergedStatic;
            }
            return leftAnd;
        }
        if (right instanceof AndExpr rightAnd) {
            if (left instanceof StaticIntervalsExpr) {
                rightAnd.staticIntervals = mergedStatic;
                return rightAnd;
            }
            final ObjList<IntervalExpr> children = new ObjList<>(rightAnd.children.size() + 1);
            children.add(left);
            children.addAll(rightAnd.children);
            return new AndExpr(mergedStatic, children);
        }
        final ObjList<IntervalExpr> children = new ObjList<>(2);
        if (!(left instanceof StaticIntervalsExpr)) {
            children.add(left);
        }
        if (!(right instanceof StaticIntervalsExpr)) {
            children.add(right);
        }
        return new AndExpr(mergedStatic, children);
    }

    static IntervalExpr andAppendPreserveDynamic(IntervalExpr acc, IntervalExpr step) {
        if (acc instanceof OrExpr o && o.isStaticDirty) {
            o.sortStaticInPlace();
        }
        if (acc instanceof AndExpr andExpr) {
            if (step instanceof StaticIntervalsExpr s) {
                if (andExpr.staticIntervals == null) {
                    andExpr.staticIntervals = new LongList(s.intervals);
                } else {
                    final int divider = andExpr.staticIntervals.size();
                    andExpr.staticIntervals.add(s.intervals);
                    IntervalUtils.intersectInPlace(andExpr.staticIntervals, divider);
                }
            } else {
                andExpr.children.add(step);
            }
            return andExpr;
        }
        LongList staticList = null;
        final ObjList<IntervalExpr> children = new ObjList<>(2);
        if (acc instanceof StaticIntervalsExpr s) {
            staticList = new LongList(s.intervals);
        } else {
            children.add(acc);
        }
        if (step instanceof StaticIntervalsExpr s) {
            if (staticList == null) {
                staticList = new LongList(s.intervals);
            } else {
                final int divider = staticList.size();
                staticList.add(s.intervals);
                IntervalUtils.intersectInPlace(staticList, divider);
            }
        } else {
            children.add(step);
        }
        return new AndExpr(staticList, children);
    }

    static IntervalExpr or(IntervalExpr left, IntervalExpr right, int position) {
        return or(left, right, position, false);
    }

    static IntervalExpr or(IntervalExpr left, IntervalExpr right, int position, boolean deferStaticSort) {
        if (left instanceof StaticIntervalsExpr ls && ls.isEmpty()) {
            return right;
        }
        if (right instanceof StaticIntervalsExpr rs && rs.isEmpty()) {
            return left;
        }
        if ((left instanceof StaticIntervalsExpr ls && ls.isFullDomain())
                || (right instanceof StaticIntervalsExpr rs && rs.isFullDomain())) {
            return StaticIntervalsExpr.FULL_DOMAIN;
        }

        final LongList leftStatic = extractOrStatic(left);
        final boolean leftDirty = left instanceof OrExpr lo && lo.isStaticDirty;
        final LongList rightStatic = extractOrStatic(right);
        final boolean rightDirty = right instanceof OrExpr ro && ro.isStaticDirty;

        final LongList mergedStatic;
        boolean mergedDirty;
        if (leftStatic != null && rightStatic != null) {
            if (deferStaticSort) {
                leftStatic.add(rightStatic);
                mergedStatic = leftStatic;
                mergedDirty = true;
            } else {
                if (leftDirty || rightDirty) {
                    leftStatic.add(rightStatic);
                    IntervalUtils.sortAndUnionInPlace(leftStatic, 0);
                } else {
                    final int divider = leftStatic.size();
                    leftStatic.add(rightStatic);
                    IntervalUtils.unionInPlace(leftStatic, divider);
                }
                if (IntervalUtils.isFullDomain(leftStatic, 0)) {
                    // Full-domain collapse happens before mutating either side's children list so
                    // callers close left and right independently without double-closing any Function.
                    return StaticIntervalsExpr.FULL_DOMAIN;
                }
                mergedStatic = leftStatic;
                mergedDirty = false;
            }
        } else if (leftStatic != null) {
            mergedStatic = leftStatic;
            mergedDirty = leftDirty;
            if (!deferStaticSort && mergedDirty) {
                IntervalUtils.sortAndUnionInPlace(mergedStatic, 0);
                mergedDirty = false;
                if (IntervalUtils.isFullDomain(mergedStatic, 0)) {
                    return StaticIntervalsExpr.FULL_DOMAIN;
                }
            }
        } else if (rightStatic != null) {
            mergedStatic = rightStatic;
            mergedDirty = rightDirty;
            if (!deferStaticSort && mergedDirty) {
                IntervalUtils.sortAndUnionInPlace(mergedStatic, 0);
                mergedDirty = false;
                if (IntervalUtils.isFullDomain(mergedStatic, 0)) {
                    return StaticIntervalsExpr.FULL_DOMAIN;
                }
            }
        } else {
            mergedStatic = null;
            mergedDirty = false;
        }

        if (left instanceof StaticIntervalsExpr && right instanceof StaticIntervalsExpr) {
            return left;
        }
        if (left instanceof OrExpr leftOr) {
            if (right instanceof OrExpr rightOr) {
                leftOr.children.checkCapacity(leftOr.children.size() + rightOr.children.size());
                leftOr.staticIntervals = mergedStatic;
                leftOr.isStaticDirty = mergedDirty;
                leftOr.children.addAll(rightOr.children);
            } else {
                if (!(right instanceof StaticIntervalsExpr)) {
                    leftOr.children.add(right);
                }
                leftOr.staticIntervals = mergedStatic;
                leftOr.isStaticDirty = mergedDirty;
            }
            return leftOr;
        }
        if (right instanceof OrExpr rightOr) {
            if (left instanceof StaticIntervalsExpr) {
                rightOr.staticIntervals = mergedStatic;
                rightOr.isStaticDirty = mergedDirty;
                return rightOr;
            }
            final ObjList<IntervalExpr> children = new ObjList<>(rightOr.children.size() + 1);
            children.add(left);
            children.addAll(rightOr.children);
            return new OrExpr(mergedStatic, children, position, mergedDirty);
        }
        final ObjList<IntervalExpr> children = new ObjList<>(2);
        if (!(left instanceof StaticIntervalsExpr)) {
            children.add(left);
        }
        if (!(right instanceof StaticIntervalsExpr)) {
            children.add(right);
        }
        return new OrExpr(mergedStatic, children, position, mergedDirty);
    }

    static IntervalExpr orAppendPreserveDynamic(IntervalExpr acc, IntervalExpr step, int position) {
        if (acc instanceof OrExpr orExpr) {
            if (step instanceof StaticIntervalsExpr s) {
                if (!s.isEmpty()) {
                    if (orExpr.staticIntervals == null) {
                        orExpr.staticIntervals = new LongList(s.intervals);
                    } else {
                        orExpr.staticIntervals.add(s.intervals);
                        orExpr.isStaticDirty = true;
                    }
                }
            } else {
                orExpr.children.add(step);
            }
            return orExpr;
        }
        LongList staticList = null;
        boolean dirty = false;
        final ObjList<IntervalExpr> children = new ObjList<>(2);
        if (acc instanceof StaticIntervalsExpr s) {
            if (!s.isEmpty()) {
                staticList = new LongList(s.intervals);
            }
        } else {
            children.add(acc);
        }
        if (step instanceof StaticIntervalsExpr s) {
            if (!s.isEmpty()) {
                if (staticList == null) {
                    staticList = new LongList(s.intervals);
                } else {
                    staticList.add(s.intervals);
                    dirty = true;
                }
            }
        } else {
            children.add(step);
        }
        return new OrExpr(staticList, children, position, dirty);
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(closeBestEffort(null));
    }

    abstract Throwable closeBestEffort(@Nullable Throwable primary);

    abstract void cursorClosed();

    abstract void evaluate(
            RuntimeIntervalModel model,
            LongList outIntervals,
            IntList scopeOffsets,
            SqlExecutionContext executionContext
    ) throws SqlException;

    abstract boolean hasSharedBoundHolder();

    abstract void initSharedBoundHolders(SqlExecutionContext executionContext) throws SqlException;

    abstract boolean isNonDeterministic();

    abstract boolean isStableWithinExecution();

    private static @Nullable LongList extractAndStatic(IntervalExpr expr) {
        if (expr instanceof StaticIntervalsExpr s) {
            return s.intervals;
        }
        if (expr instanceof AndExpr a) {
            return a.staticIntervals;
        }
        return null;
    }

    private static @Nullable LongList extractOrStatic(IntervalExpr expr) {
        if (expr instanceof StaticIntervalsExpr s) {
            return s.intervals;
        }
        if (expr instanceof OrExpr o) {
            return o.staticIntervals;
        }
        return null;
    }

    static final class AndExpr extends IntervalExpr {
        final ObjList<IntervalExpr> children;
        @Nullable LongList staticIntervals;

        AndExpr(@Nullable LongList staticIntervals, ObjList<IntervalExpr> children) {
            this.staticIntervals = staticIntervals;
            this.children = children;
        }

        @Override
        Throwable closeBestEffort(@Nullable Throwable primary) {
            Throwable failure = primary;
            for (int i = 0, n = children.size(); i < n; i++) {
                failure = children.getQuick(i).closeBestEffort(failure);
            }
            return failure;
        }

        @Override
        void cursorClosed() {
            for (int i = 0, n = children.size(); i < n; i++) {
                children.getQuick(i).cursorClosed();
            }
        }

        @Override
        void evaluate(
                RuntimeIntervalModel model,
                LongList outIntervals,
                IntList scopeOffsets,
                SqlExecutionContext executionContext
        ) throws SqlException {
            final int n = children.size();
            if (n == 0) {
                if (staticIntervals != null) {
                    outIntervals.add(staticIntervals);
                }
                return;
            }
            final int base = outIntervals.size();
            scopeOffsets.add(base);
            try {
                int startIdx = 0;
                if (staticIntervals != null) {
                    outIntervals.add(staticIntervals);
                } else {
                    children.getQuick(0).evaluate(model, outIntervals, scopeOffsets, executionContext);
                    startIdx = 1;
                }
                for (int i = startIdx; i < n; i++) {
                    if (outIntervals.size() == base) {
                        for (int j = i; j < n; j++) {
                            final IntervalExpr remaining = children.getQuick(j);
                            if (remaining.hasSharedBoundHolder()) {
                                remaining.initSharedBoundHolders(executionContext);
                            }
                        }
                        return;
                    }
                    final int divider = outIntervals.size();
                    children.getQuick(i).evaluate(model, outIntervals, scopeOffsets, executionContext);
                    if (outIntervals.size() == divider) {
                        outIntervals.setPos(base);
                    } else {
                        IntervalUtils.intersectInPlace(outIntervals, base, divider);
                    }
                }
            } finally {
                scopeOffsets.setPos(scopeOffsets.size() - 1);
            }
        }

        @Override
        boolean hasSharedBoundHolder() {
            for (int i = 0, n = children.size(); i < n; i++) {
                if (children.getQuick(i).hasSharedBoundHolder()) {
                    return true;
                }
            }
            return false;
        }

        @Override
        void initSharedBoundHolders(SqlExecutionContext executionContext) throws SqlException {
            for (int i = 0, n = children.size(); i < n; i++) {
                final IntervalExpr child = children.getQuick(i);
                if (child.hasSharedBoundHolder()) {
                    child.initSharedBoundHolders(executionContext);
                }
            }
        }

        @Override
        boolean isNonDeterministic() {
            for (int i = 0, n = children.size(); i < n; i++) {
                if (children.getQuick(i).isNonDeterministic()) {
                    return true;
                }
            }
            return false;
        }

        @Override
        boolean isStableWithinExecution() {
            for (int i = 0, n = children.size(); i < n; i++) {
                if (!children.getQuick(i).isStableWithinExecution()) {
                    return false;
                }
            }
            return true;
        }
    }

    static final class DynamicLeafExpr extends IntervalExpr {
        final short adjustment;
        final short dynamicIndicator;
        final Function func1;
        final int func1Pos;
        final @Nullable Function func2;
        final int func2Pos;
        final short operation;
        final long staticHi;
        final long staticLo;

        DynamicLeafExpr(
                Function func1,
                int func1Pos,
                @Nullable Function func2,
                int func2Pos,
                long staticLo,
                long staticHi,
                short adjustment,
                short dynamicIndicator,
                short operation
        ) {
            this.func1 = func1;
            this.func1Pos = func1Pos;
            this.func2 = func2;
            this.func2Pos = func2Pos;
            this.staticLo = staticLo;
            this.staticHi = staticHi;
            this.adjustment = adjustment;
            this.dynamicIndicator = dynamicIndicator;
            this.operation = operation;
        }

        @Override
        Throwable closeBestEffort(@Nullable Throwable primary) {
            Throwable failure = Misc.freeBestEffort(primary, func1);
            if (func2 != func1) {
                failure = Misc.freeBestEffort(failure, func2);
            }
            return failure;
        }

        @Override
        void cursorClosed() {
            if (func1 != null) {
                func1.cursorClosed();
            }
            if (func2 != null && func2 != func1) {
                func2.cursorClosed();
            }
        }

        @Override
        void evaluate(
                RuntimeIntervalModel model,
                LongList outIntervals,
                IntList scopeOffsets,
                SqlExecutionContext executionContext
        ) throws SqlException {
            final int base = outIntervals.size();
            switch (func1) {
                case CompiledTickExpression compiled -> {
                    compiled.init(null, executionContext);
                    compiled.evaluate(outIntervals);
                    if (operation == IntervalOperation.SUBTRACT_INTERVALS) {
                        IntervalUtils.invert(outIntervals, base);
                    }
                }
                case TimestampMonotonicInverter inverter -> {
                    inverter.init(null, executionContext);
                    inverter.evaluate(outIntervals);
                }
                default -> {
                    func1.init(null, executionContext);
                    final int functionType = func1.getType();
                    if (operation == IntervalOperation.INTERSECT_INTERVALS || operation == IntervalOperation.SUBTRACT_INTERVALS) {
                        final boolean negated = operation == IntervalOperation.SUBTRACT_INTERVALS;
                        if (ColumnType.isInterval(functionType)) {
                            final Interval interval = model.getTimestampDriver().fixInterval(func1.getInterval(null), functionType);
                            model.applyInterval(outIntervals, interval);
                            if (negated) {
                                IntervalUtils.invert(outIntervals, base);
                            }
                        } else {
                            final CharSequence strInterval = func1.getStrA(null);
                            final CairoConfiguration configuration = model.getConfiguration(executionContext);
                            if (model.tryParseInterval(outIntervals, strInterval, configuration)) {
                                outIntervals.setPos(base);
                                if (negated) {
                                    outIntervals.add(Long.MIN_VALUE, Long.MAX_VALUE);
                                }
                            } else if (negated) {
                                IntervalUtils.invert(outIntervals, base);
                            }
                        }
                        return;
                    }

                    long lo = staticLo;
                    long hi = staticHi;
                    long dynamicValue = model.getTimestampAtPosition(func1, functionType, executionContext, func1Pos);
                    long dynamicValue2 = 0;
                    if (dynamicIndicator == IntervalDynamicIndicator.IS_LO_SEPARATE_DYNAMIC) {
                        assert func2 != null;
                        func2.init(null, executionContext);
                        final int functionType2 = func2.getType();
                        dynamicValue2 = hi = model.getTimestampAtPosition(func2, functionType2, executionContext, func2Pos);
                        lo = dynamicValue;
                    } else {
                        if ((dynamicIndicator & IntervalDynamicIndicator.IS_HI_DYNAMIC) != 0) {
                            hi = dynamicValue + adjustment;
                        }
                        if ((dynamicIndicator & IntervalDynamicIndicator.IS_LO_DYNAMIC) != 0) {
                            lo = dynamicValue + adjustment;
                        }
                    }

                    final boolean negated = operation == IntervalOperation.SUBTRACT
                            || operation == IntervalOperation.SUBTRACT_BETWEEN;

                    if (dynamicValue == Numbers.LONG_NULL || dynamicValue2 == Numbers.LONG_NULL) {
                        if (negated) {
                            outIntervals.add(Long.MIN_VALUE, Long.MAX_VALUE);
                        }
                        return;
                    }

                    if (adjustment > 0 && dynamicValue == Long.MAX_VALUE) {
                        if (negated) {
                            outIntervals.add(Long.MIN_VALUE, Long.MAX_VALUE);
                        }
                        return;
                    }

                    if (operation == IntervalOperation.INTERSECT_BETWEEN || operation == IntervalOperation.SUBTRACT_BETWEEN) {
                        if (lo > hi) {
                            final long t = lo;
                            lo = hi;
                            hi = t;
                        }
                    }

                    if (lo > hi) {
                        if (negated) {
                            outIntervals.add(Long.MIN_VALUE, Long.MAX_VALUE);
                        }
                        return;
                    }

                    outIntervals.add(lo, hi);
                    if (negated) {
                        IntervalUtils.invert(outIntervals, base);
                    }
                }
            }
        }

        @Override
        boolean hasSharedBoundHolder() {
            return isFunctionWithSharedHolder(func1) || isFunctionWithSharedHolder(func2);
        }

        @Override
        void initSharedBoundHolders(SqlExecutionContext executionContext) throws SqlException {
            initFunctionSharedHolders(func1, executionContext);
            if (func2 != func1) {
                initFunctionSharedHolders(func2, executionContext);
            }
        }

        @Override
        boolean isNonDeterministic() {
            return (func1 != null && func1.isNonDeterministic())
                    || (func2 != null && func2.isNonDeterministic());
        }

        @Override
        boolean isStableWithinExecution() {
            return (func1 == null || func1.isStableWithinExecution())
                    && (func2 == null || func2.isStableWithinExecution());
        }

        private static void initFunctionSharedHolders(@Nullable Function func, SqlExecutionContext ctx) throws SqlException {
            if (func instanceof ScalarSubQueryTimestampFunction ssf && ssf.hasPublishHolder()) {
                ssf.init(null, ctx);
            } else if (func instanceof TimestampMonotonicInverter inv && inv.hasSharedBoundHolder()) {
                inv.initSharedBoundHolders(ctx);
            }
        }

        private static boolean isFunctionWithSharedHolder(@Nullable Function func) {
            if (func instanceof ScalarSubQueryTimestampFunction ssf) {
                return ssf.hasPublishHolder();
            }
            if (func instanceof TimestampMonotonicInverter inv) {
                return inv.hasSharedBoundHolder();
            }
            return false;
        }
    }

    static final class OrExpr extends IntervalExpr {
        final ObjList<IntervalExpr> children;
        final int position;
        boolean isStaticDirty;
        @Nullable LongList staticIntervals;

        OrExpr(@Nullable LongList staticIntervals, ObjList<IntervalExpr> children, int position, boolean isStaticDirty) {
            this.staticIntervals = staticIntervals;
            this.children = children;
            this.position = position;
            this.isStaticDirty = isStaticDirty;
        }

        @Override
        Throwable closeBestEffort(@Nullable Throwable primary) {
            Throwable failure = primary;
            for (int i = 0, n = children.size(); i < n; i++) {
                failure = children.getQuick(i).closeBestEffort(failure);
            }
            return failure;
        }

        @Override
        void cursorClosed() {
            for (int i = 0, n = children.size(); i < n; i++) {
                children.getQuick(i).cursorClosed();
            }
        }

        @Override
        void evaluate(
                RuntimeIntervalModel model,
                LongList outIntervals,
                IntList scopeOffsets,
                SqlExecutionContext executionContext
        ) throws SqlException {
            assert !isStaticDirty;
            final int n = children.size();
            if (n == 0) {
                if (staticIntervals != null) {
                    outIntervals.add(staticIntervals);
                }
                return;
            }
            final int base = outIntervals.size();
            scopeOffsets.add(base);
            try {
                if (staticIntervals != null) {
                    outIntervals.add(staticIntervals);
                }
                final int dynBase = outIntervals.size();
                final SqlExecutionCircuitBreaker circuitBreaker = executionContext != null
                        ? executionContext.getCircuitBreaker()
                        : null;
                int firstDynEnd = dynBase;
                for (int i = 0; i < n; i++) {
                    if (i > 0 && circuitBreaker != null) {
                        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    }
                    children.getQuick(i).evaluate(model, outIntervals, scopeOffsets, executionContext);
                    if (i == 0) {
                        firstDynEnd = outIntervals.size();
                    }
                }
                final int end = outIntervals.size();
                if (end == dynBase) {
                    return;
                }
                if (n == 2) {
                    // Both dynamic children already guarantee sorted, non-overlapping output:
                    // merge them in linear time instead of quicksorting.
                    IntervalUtils.unionInPlace(outIntervals, dynBase, firstDynEnd);
                } else if (n > 2) {
                    // Sort and coalesce only the dynamic outputs so a large already-sorted static
                    // prefix [base, dynBase) is merged in O(S + D) instead of re-sorted in O((S + D) log (S + D)).
                    IntervalUtils.sortAndUnionInPlace(outIntervals, dynBase);
                }
                if (dynBase > base) {
                    IntervalUtils.unionInPlace(outIntervals, base, dynBase);
                }
            } finally {
                scopeOffsets.setPos(scopeOffsets.size() - 1);
            }
        }

        IntervalExpr finishStatic() {
            if (isStaticDirty && staticIntervals != null) {
                sortStaticInPlace();
                if (IntervalUtils.isFullDomain(staticIntervals, 0)) {
                    return StaticIntervalsExpr.FULL_DOMAIN;
                }
            }
            if (children.size() == 0) {
                return staticIntervals == null || staticIntervals.size() == 0
                        ? StaticIntervalsExpr.EMPTY
                        : new StaticIntervalsExpr(staticIntervals);
            }
            if (children.size() == 1 && staticIntervals == null) {
                return children.getQuick(0);
            }
            return this;
        }

        @Override
        boolean hasSharedBoundHolder() {
            for (int i = 0, n = children.size(); i < n; i++) {
                if (children.getQuick(i).hasSharedBoundHolder()) {
                    return true;
                }
            }
            return false;
        }

        @Override
        void initSharedBoundHolders(SqlExecutionContext executionContext) throws SqlException {
            for (int i = 0, n = children.size(); i < n; i++) {
                final IntervalExpr child = children.getQuick(i);
                if (child.hasSharedBoundHolder()) {
                    child.initSharedBoundHolders(executionContext);
                }
            }
        }

        @Override
        boolean isNonDeterministic() {
            for (int i = 0, n = children.size(); i < n; i++) {
                if (children.getQuick(i).isNonDeterministic()) {
                    return true;
                }
            }
            return false;
        }

        @Override
        boolean isStableWithinExecution() {
            for (int i = 0, n = children.size(); i < n; i++) {
                if (!children.getQuick(i).isStableWithinExecution()) {
                    return false;
                }
            }
            return true;
        }

        void sortStaticInPlace() {
            if (staticIntervals != null) {
                IntervalUtils.sortAndUnionInPlace(staticIntervals, 0);
            }
            isStaticDirty = false;
        }
    }

    static final class StaticIntervalsExpr extends IntervalExpr {
        static final StaticIntervalsExpr EMPTY = new StaticIntervalsExpr(new LongList());
        static final StaticIntervalsExpr FULL_DOMAIN;
        final LongList intervals;

        StaticIntervalsExpr(LongList intervals) {
            this.intervals = intervals;
        }

        static StaticIntervalsExpr ofSingle(long lo, long hi) {
            final LongList list = new LongList(2);
            list.add(lo, hi);
            return new StaticIntervalsExpr(list);
        }

        @Override
        Throwable closeBestEffort(@Nullable Throwable primary) {
            return primary;
        }

        @Override
        void cursorClosed() {
        }

        @Override
        void evaluate(
                RuntimeIntervalModel model,
                LongList outIntervals,
                IntList scopeOffsets,
                SqlExecutionContext executionContext
        ) {
            outIntervals.add(intervals);
        }

        @Override
        boolean hasSharedBoundHolder() {
            return false;
        }

        @Override
        void initSharedBoundHolders(SqlExecutionContext executionContext) {
        }

        boolean isEmpty() {
            return intervals.size() == 0;
        }

        boolean isFullDomain() {
            return IntervalUtils.isFullDomain(intervals, 0);
        }

        @Override
        boolean isNonDeterministic() {
            return false;
        }

        @Override
        boolean isStableWithinExecution() {
            return true;
        }

        static {
            final LongList full = new LongList(2);
            full.add(Long.MIN_VALUE, Long.MAX_VALUE);
            FULL_DOMAIN = new StaticIntervalsExpr(full);
        }
    }
}
