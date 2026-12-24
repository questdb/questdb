/*******************************************************************************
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

package io.questdb.test.griffin.model;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.IntervalBoundSource;
import io.questdb.griffin.IntervalExtractor;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.EmptyTableRecordCursorFactory;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.engine.functions.bind.IndexedParameterLinkFunction;
import io.questdb.griffin.model.CompiledTickExpression;
import io.questdb.griffin.model.IntervalOperation;
import io.questdb.griffin.model.IntervalSearch;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.griffin.engine.functions.bool.BetweenTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.constants.IntervalConstant;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.model.RuntimeIntervalModel;
import io.questdb.griffin.model.RuntimeIntervalModelBuilder;
import io.questdb.griffin.model.RuntimeIntrinsicIntervalModel;
import io.questdb.griffin.model.TimestampMonotonicInverter;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * Function-ownership tests for {@link RuntimeIntervalModelBuilder}. Every Function handed to the
 * builder must end up closed exactly once: either by the {@link RuntimeIntrinsicIntervalModel}
 * that {@link RuntimeIntervalModelBuilder#build()} transfers ownership to, or by the builder
 * itself on rollback/no-op paths that never adopt the function.
 */
public class RuntimeIntervalModelBuilderTest extends AbstractCairoTest {
    private static final int TIMESTAMP_COLUMN_ID = 7;

    @Test
    public void testBetweenDynamicAdoptionIsAtomicUnderAllocationFailure() {
        // Injects an allocation failure into the capacity reservation of a dynamic/dynamic
        // BETWEEN and emulates the IntervalExtractor error handling: the catch in
        // setBetweenBoundary frees the incoming endpoint, the finally in intersectBetween
        // rolls back the pending endpoint via clearBetweenParsing(). Every
        // endpoint must be closed exactly once and the builder must stay consistent.
        ReservationFailingBuilder builder = newFailingBuilder();
        CloseCountingFunction lo = new CloseCountingFunction();
        CloseCountingFunction hi = new CloseCountingFunction();
        builder.setBetweenBoundary(lo, 0);
        builder.failNextReservation = true;
        try {
            builder.setBetweenBoundary(hi, 0);
            Assert.fail("injected failure expected");
        } catch (RuntimeException e) {
            Assert.assertFalse(builder.isBetweenBoundaryFunctionConsumed());
            // IntervalExtractor.setBetweenBoundary catch: frees the incoming func
            Misc.free(hi);
        }
        // IntervalExtractor.intersectBetween finally: rollback of the pending endpoint
        builder.clearBetweenParsing();
        Assert.assertEquals("pending first endpoint must be closed exactly once", 1, lo.closeCount);
        Assert.assertEquals("incoming second endpoint must be closed exactly once", 1, hi.closeCount);
        Assert.assertFalse("failed append must not mark intervals applied", builder.hasIntervalFilters());

        // the failed append must leave the lists untouched and aligned: a subsequent BETWEEN
        // must adopt and transfer its endpoints normally
        CloseCountingFunction lo2 = new CloseCountingFunction();
        CloseCountingFunction hi2 = new CloseCountingFunction();
        builder.setBetweenBoundary(lo2, 0);
        builder.setBetweenBoundary(hi2, 0);
        RuntimeIntrinsicIntervalModel model = builder.build();
        builder.clear();
        Misc.free(model);
        Assert.assertEquals(1, lo2.closeCount);
        Assert.assertEquals(1, hi2.closeCount);
        Assert.assertEquals("retry must not close the rolled-back endpoint again", 1, lo.closeCount);
        Assert.assertEquals("retry must not close the freed endpoint again", 1, hi.closeCount);
    }

    @Test
    public void testBetweenNullBoundaryCleanupContinuesAfterAdoptedFailure() {
        RuntimeIntervalModelBuilder builder = newBuilder();
        ThrowingCloseFunction adoptedFailure = new ThrowingCloseFunction("adopted");
        CloseCountingFunction adoptedTail = new CloseCountingFunction();
        ThrowingCloseFunction pendingFailure = new ThrowingCloseFunction("pending");
        builder.intersectRuntimeTimestamp(adoptedFailure, 0);
        builder.intersectRuntimeTimestamp(adoptedTail, 0);
        builder.setBetweenBoundary(pendingFailure, 0);

        try {
            builder.setBetweenBoundary(Numbers.LONG_NULL, Numbers.LONG_NULL);
            Assert.fail("adopted close failure expected");
        } catch (RuntimeException e) {
            Assert.assertSame(adoptedFailure.failure, e);
            Assert.assertArrayEquals(new Throwable[]{pendingFailure.failure}, e.getSuppressed());
        }
        Assert.assertEquals(1, adoptedFailure.closeCount);
        Assert.assertEquals(1, adoptedTail.closeCount);
        Assert.assertEquals(1, pendingFailure.closeCount);
        Assert.assertTrue(builder.isEmptySet());

        builder.clear();
        Assert.assertEquals(1, adoptedFailure.closeCount);
        Assert.assertEquals(1, adoptedTail.closeCount);
        Assert.assertEquals(1, pendingFailure.closeCount);

        CloseCountingFunction reused = new CloseCountingFunction();
        builder.intersectRuntimeTimestamp(reused, 0);
        builder.clear();
        Assert.assertEquals(1, reused.closeCount);
    }

    @Test
    public void testBetweenNullBoundaryIncomingCleanupContinuesAfterAdoptedFailure() {
        RuntimeIntervalModelBuilder builder = newBuilder();
        ThrowingCloseFunction adoptedFailure = new ThrowingCloseFunction("adopted");
        CloseCountingFunction adoptedTail = new CloseCountingFunction();
        ThrowingCloseFunction incomingFailure = new ThrowingCloseFunction("incoming");
        builder.intersectRuntimeTimestamp(adoptedFailure, 0);
        builder.intersectRuntimeTimestamp(adoptedTail, 0);
        builder.setBetweenBoundary(Numbers.LONG_NULL, Numbers.LONG_NULL);

        try {
            builder.setBetweenBoundary(incomingFailure, 0);
            Assert.fail("adopted close failure expected");
        } catch (RuntimeException e) {
            Assert.assertSame(adoptedFailure.failure, e);
            Assert.assertArrayEquals(new Throwable[]{incomingFailure.failure}, e.getSuppressed());
            Assert.assertTrue(builder.isBetweenBoundaryFunctionConsumed());
        }
        Assert.assertEquals(1, adoptedFailure.closeCount);
        Assert.assertEquals(1, adoptedTail.closeCount);
        Assert.assertEquals(1, incomingFailure.closeCount);
        Assert.assertTrue(builder.isEmptySet());

        builder.clear();
        Assert.assertEquals(1, adoptedFailure.closeCount);
        Assert.assertEquals(1, adoptedTail.closeCount);
        Assert.assertEquals(1, incomingFailure.closeCount);
    }

    @Test
    public void testBetweenNullBoundaryConsumesDynamicEndpoint() {
        // `ts BETWEEN <runtime func> AND NULL`: the semi-dynamic translation empties the model
        // (or no-ops when negated) instead of adopting the dynamic endpoint; the endpoint must
        // still be closed exactly once by the roll-back path.
        RuntimeIntervalModelBuilder builder = newBuilder();
        CloseCountingFunction lo = new CloseCountingFunction();
        builder.setBetweenBoundary(lo, 0);
        builder.setBetweenBoundary(Numbers.LONG_NULL, Numbers.LONG_NULL);
        builder.clearBetweenParsing();
        Assert.assertEquals(1, lo.closeCount);

        builder = newBuilder();
        builder.setBetweenNegated(true);
        lo = new CloseCountingFunction();
        builder.setBetweenBoundary(lo, 0);
        builder.setBetweenBoundary(Numbers.LONG_NULL, Numbers.LONG_NULL);
        builder.clearBetweenParsing();
        Assert.assertEquals(1, lo.closeCount);

        // constant NULL first, dynamic endpoint second
        builder = newBuilder();
        lo = new CloseCountingFunction();
        builder.setBetweenBoundary(Numbers.LONG_NULL, Numbers.LONG_NULL);
        builder.setBetweenBoundary(lo, 0);
        builder.clearBetweenParsing();
        Assert.assertEquals(1, lo.closeCount);
    }

    @Test
    public void testBetweenRollbackClosesPendingFunction() {
        // IntervalExtractor stores the first dynamic BETWEEN endpoint in the builder and rolls
        // back via clearBetweenParsing() when the second endpoint cannot become an interval.
        // The rollback must close the pending, not-yet-adopted function.
        RuntimeIntervalModelBuilder builder = newBuilder();
        CloseCountingFunction lo = new CloseCountingFunction();
        builder.setBetweenBoundary(lo, 0);
        builder.clearBetweenParsing();
        Assert.assertEquals(1, lo.closeCount);
    }

    @Test
    public void testBetweenRollbackCloseFailureSuppressesOntoCallerPrimary() {
        RuntimeIntervalModelBuilder builder = newBuilder();
        RuntimeException primary = new RuntimeException("parse");
        ThrowingCloseFunction pendingFailure = new ThrowingCloseFunction("pending");
        builder.setBetweenBoundary(pendingFailure, 0);

        Assert.assertSame(primary, builder.clearBetweenParsing(primary));
        Assert.assertArrayEquals(new Throwable[]{pendingFailure.failure}, primary.getSuppressed());
        Assert.assertEquals(1, pendingFailure.closeCount);
        Assert.assertSame(primary, builder.clearBetweenParsing(primary));
        Assert.assertEquals(1, pendingFailure.closeCount);
    }

    @Test
    public void testBetweenRollbackContinuesAfterPendingCloseFailure() {
        RuntimeIntervalModelBuilder builder = newBuilder();
        ThrowingCloseFunction adoptedFailure = new ThrowingCloseFunction("adopted");
        CloseCountingFunction adoptedTail = new CloseCountingFunction();
        ThrowingCloseFunction pendingFailure = new ThrowingCloseFunction("pending");
        builder.intersectRuntimeTimestamp(adoptedFailure, 0);
        builder.intersectRuntimeTimestamp(adoptedTail, 0);
        builder.setBetweenBoundary(pendingFailure, 0);

        try {
            builder.clear();
            Assert.fail("pending close failure expected");
        } catch (RuntimeException e) {
            Assert.assertSame(pendingFailure.failure, e);
            Assert.assertArrayEquals(new Throwable[]{adoptedFailure.failure}, e.getSuppressed());
        }
        Assert.assertEquals(1, pendingFailure.closeCount);
        Assert.assertEquals(1, adoptedFailure.closeCount);
        Assert.assertEquals(1, adoptedTail.closeCount);

        // Cleanup detached every reference before invoking user close methods.
        builder.clear();
        Assert.assertEquals(1, pendingFailure.closeCount);
        Assert.assertEquals(1, adoptedFailure.closeCount);
        Assert.assertEquals(1, adoptedTail.closeCount);

        CloseCountingFunction reused = new CloseCountingFunction();
        builder.intersectRuntimeTimestamp(reused, 0);
        builder.clear();
        Assert.assertEquals(1, reused.closeCount);
    }

    @Test
    public void testBetweenSharedDynamicEndpointClosesExactlyOnce() throws Exception {
        ReservationFailingBuilder builder = newFailingBuilder();
        CloseCountingFunction shared = new CloseCountingFunction();
        builder.setBetweenBoundary(shared, 11);
        builder.setBetweenBoundary(shared, 22);
        Assert.assertEquals(1, builder.dynamicRangeSize());
        try (RuntimeIntrinsicIntervalModel model = builder.build()) {
            builder.clear();
            Assert.assertEquals(0, shared.closeCount);
            final LongList intervals = model.calculateIntervals(sqlExecutionContext);
            Assert.assertEquals(2, intervals.size());
            Assert.assertEquals(0, intervals.getQuick(0));
            Assert.assertEquals(0, intervals.getQuick(1));
        }
        Assert.assertEquals(1, shared.closeCount);

        builder = newFailingBuilder();
        builder.setBetweenNegated(true);
        shared = new CloseCountingFunction();
        builder.setBetweenBoundary(shared, 11);
        builder.setBetweenBoundary(shared, 22);
        Assert.assertEquals(1, builder.dynamicRangeSize());
        try (RuntimeIntrinsicIntervalModel model = builder.build()) {
            builder.clear();
            Assert.assertEquals(0, shared.closeCount);
            final LongList intervals = model.calculateIntervals(sqlExecutionContext);
            Assert.assertEquals(4, intervals.size());
            Assert.assertEquals(Numbers.LONG_NULL, intervals.getQuick(0));
            Assert.assertEquals(-1, intervals.getQuick(1));
            Assert.assertEquals(1, intervals.getQuick(2));
            Assert.assertEquals(Long.MAX_VALUE, intervals.getQuick(3));
        }
        Assert.assertEquals(1, shared.closeCount);

        builder = newFailingBuilder();
        shared = new CloseCountingFunction();
        builder.intersectEmpty();
        builder.setBetweenBoundary(shared, 11);
        builder.setBetweenBoundary(shared, 22);
        Assert.assertTrue(builder.isBetweenBoundaryFunctionConsumed());
        Assert.assertEquals(1, shared.closeCount);
        builder.clear();
        Assert.assertEquals(1, shared.closeCount);

        builder = newFailingBuilder();
        shared = new CloseCountingFunction();
        builder.setBetweenBoundary(shared, 11);
        builder.failNextReservation = true;
        try {
            builder.setBetweenBoundary(shared, 22);
            Assert.fail("injected failure expected");
        } catch (RuntimeException e) {
            Assert.assertTrue(builder.isBetweenBoundaryFunctionConsumed());
        }
        builder.clearBetweenParsing();
        Assert.assertEquals(1, shared.closeCount);
        builder.clear();
        Assert.assertEquals(1, shared.closeCount);
    }

    @Test
    public void testBetweenSemiDynamicIncomingAdoptionIsAtomicUnderAllocationFailure() {
        // Constant first endpoint, dynamic second endpoint: an allocation failure in the
        // capacity reservation must leave the incoming function owned by the caller
        // (IntervalExtractor frees it in its catch) and must not adopt it into the builder,
        // otherwise the extractor catch and the builder rollback double-close it.
        ReservationFailingBuilder builder = newFailingBuilder();
        CloseCountingFunction hi = new CloseCountingFunction();
        builder.setBetweenBoundary(1_000_000L, 1_000_000L);
        builder.failNextReservation = true;
        try {
            builder.setBetweenBoundary(hi, 0);
            Assert.fail("injected failure expected");
        } catch (RuntimeException e) {
            Assert.assertFalse(builder.isBetweenBoundaryFunctionConsumed());
            // IntervalExtractor.setBetweenBoundary catch: frees the incoming func
            Misc.free(hi);
        }
        builder.clearBetweenParsing();
        builder.freeAndClear();
        Assert.assertEquals("incoming endpoint must be closed exactly once", 1, hi.closeCount);
    }

    @Test
    public void testBetweenSemiDynamicPendingAdoptionIsAtomicUnderAllocationFailure() {
        // Dynamic first endpoint, constant second endpoint: an allocation failure in the
        // capacity reservation must leave the pending endpoint reachable through
        // betweenBoundaryFunc so the clearBetweenParsing() rollback closes it exactly once.
        ReservationFailingBuilder builder = newFailingBuilder();
        CloseCountingFunction lo = new CloseCountingFunction();
        builder.setBetweenBoundary(lo, 0);
        builder.failNextReservation = true;
        try {
            builder.setBetweenBoundary(2_000_000L, 2_000_000L);
            Assert.fail("injected failure expected");
        } catch (RuntimeException e) {
            // no incoming function on this path; nothing for the parser to free
        }
        builder.clearBetweenParsing();
        Assert.assertEquals("pending endpoint must be closed exactly once", 1, lo.closeCount);
        Assert.assertFalse("failed append must not mark intervals applied", builder.hasIntervalFilters());
        builder.freeAndClear();
        Assert.assertEquals("rollback must not close the pending endpoint again", 1, lo.closeCount);
    }

    @Test
    public void testBetweenTransferClosesFunctionsExactlyOnce() {
        // Both endpoints translate: the builder adopts them into its dynamic range list, and
        // build() transfers ownership to the model. The rollback in clearBetweenParsing() and the
        // builder's clear() must not close them; only the model's close() does, exactly once.
        RuntimeIntervalModelBuilder builder = newBuilder();
        CloseCountingFunction lo = new CloseCountingFunction();
        CloseCountingFunction hi = new CloseCountingFunction();
        builder.setBetweenBoundary(lo, 0);
        builder.setBetweenBoundary(hi, 0);
        builder.clearBetweenParsing();
        Assert.assertEquals(0, lo.closeCount);
        Assert.assertEquals(0, hi.closeCount);

        RuntimeIntrinsicIntervalModel model = builder.build();
        builder.clear();
        Assert.assertEquals(0, lo.closeCount);
        Assert.assertEquals(0, hi.closeCount);

        Misc.free(model);
        Assert.assertEquals(1, lo.closeCount);
        Assert.assertEquals(1, hi.closeCount);
    }

    @Test
    public void testBuildFailureLeavesFunctionsOwnedByBuilderAtEveryStage() {
        for (BuildFailureStage stage : BuildFailureStage.values()) {
            BuildFailingBuilder builder = newBuildFailingBuilder();
            CloseCountingFunction timestampFunction = new CloseCountingFunction();
            CloseCountingCursorFunction cursorFunction = new CloseCountingCursorFunction();
            builder.intersectRuntimeTimestamp(timestampFunction, 11);
            builder.intersectRuntimeTimestamp(cursorFunction, 22);
            // Once dynamic mode starts, this static interval adds a null dynamic-function slot.
            builder.intersect(30, 40);

            assertBuildFailure(builder, stage);
            Assert.assertEquals("failed build must not close the timestamp function at " + stage, 0, timestampFunction.closeCount);
            Assert.assertEquals("failed build must not close the cursor function at " + stage, 0, cursorFunction.closeCount);

            // No model exists, so the transfer never committed and builder cleanup owns both
            // non-null functions. The null slot needs no cleanup.
            builder.clear();
            Assert.assertEquals("builder must close the timestamp function exactly once at " + stage, 1, timestampFunction.closeCount);
            Assert.assertEquals("builder must close the cursor function exactly once at " + stage, 1, cursorFunction.closeCount);
            builder.clear();
            Assert.assertEquals("repeated cleanup must not close the timestamp function again at " + stage, 1, timestampFunction.closeCount);
            Assert.assertEquals("repeated cleanup must not close the cursor function again at " + stage, 1, cursorFunction.closeCount);

            // A builder remains reusable after rolling back any build stage.
            CloseCountingFunction reusedFunction = new CloseCountingFunction();
            builder.intersectRuntimeTimestamp(reusedFunction, 33);
            RuntimeIntrinsicIntervalModel model = builder.build();
            builder.clear();
            Assert.assertEquals(0, reusedFunction.closeCount);
            Misc.free(model);
            Assert.assertEquals(1, reusedFunction.closeCount);
        }
    }

    @Test
    public void testBuildRetryAfterEveryFailureStageTransfersOwnership() {
        for (BuildFailureStage stage : BuildFailureStage.values()) {
            BuildFailingBuilder builder = newBuildFailingBuilder();
            CloseCountingFunction timestampFunction = new CloseCountingFunction();
            CloseCountingCursorFunction cursorFunction = new CloseCountingCursorFunction();
            builder.intersectRuntimeTimestamp(timestampFunction, 11);
            builder.intersectRuntimeTimestamp(cursorFunction, 22);
            builder.intersect(30, 40);

            assertBuildFailure(builder, stage);
            RuntimeIntrinsicIntervalModel model = builder.build();
            builder.clear();
            Assert.assertEquals("builder must not close the transferred timestamp function after " + stage, 0, timestampFunction.closeCount);
            Assert.assertEquals("builder must not close the transferred cursor function after " + stage, 0, cursorFunction.closeCount);
            Misc.free(model);
            Assert.assertEquals("model must close the timestamp function exactly once after " + stage, 1, timestampFunction.closeCount);
            Assert.assertEquals("model must close the cursor function exactly once after " + stage, 1, cursorFunction.closeCount);
        }
    }

    @Test
    public void testClearAfterBuildLeavesTransferredFunctionsToModel() {
        // clear() after build() with no intermediate clearBetweenParsing(): the transferred
        // functions belong to the model; clear() must not close them (and the model closes them
        // exactly once).
        RuntimeIntervalModelBuilder builder = newBuilder();
        CloseCountingFunction lo = new CloseCountingFunction();
        CloseCountingFunction hi = new CloseCountingFunction();
        builder.setBetweenBoundary(lo, 0);
        builder.setBetweenBoundary(hi, 0);
        RuntimeIntrinsicIntervalModel model = builder.build();
        builder.clear();
        Assert.assertEquals(0, lo.closeCount);
        Assert.assertEquals(0, hi.closeCount);
        Misc.free(model);
        Assert.assertEquals(1, lo.closeCount);
        Assert.assertEquals(1, hi.closeCount);
    }

    @Test
    public void testClearClosesPendingFunctionOnce() {
        // clear() without build() is a rollback: the pending BETWEEN endpoint must be closed
        // exactly once even though freeAndClear() also runs clearBetweenParsing() internally.
        RuntimeIntervalModelBuilder builder = newBuilder();
        CloseCountingFunction lo = new CloseCountingFunction();
        builder.setBetweenBoundary(lo, 0);
        builder.clear();
        Assert.assertEquals(1, lo.closeCount);
    }

    @Test
    public void testCallbackTypeSnapshotSurvivesCommit() {
        ReservationFailingBuilder builder = newFailingBuilder();
        ThrowingTypeFunction function = new ThrowingTypeFunction(2);

        builder.intersectRuntimeTimestamp(function, 42);
        Assert.assertEquals(1, function.typeCallCount);
        Assert.assertEquals(0, function.closeCount);
        Assert.assertEquals(1, builder.dynamicRangeSize());
        Assert.assertEquals(4, builder.staticIntervalsSize());
        Assert.assertTrue(builder.hasIntervalFilters());

        RuntimeIntrinsicIntervalModel model = builder.build();
        builder.clear();
        try {
            Misc.free(model);
            Assert.fail("close failure expected");
        } catch (RuntimeException e) {
            Assert.assertSame(function.closeFailure, e);
        }
        Assert.assertEquals(1, function.closeCount);

        CloseCountingFunction reused = new CloseCountingFunction();
        builder.intersectRuntimeTimestamp(reused, 43);
        builder.clear();
        Assert.assertEquals(1, reused.closeCount);
    }

    @Test
    public void testCallbackTypeFailureDoesNotMutateState() {
        ReservationFailingBuilder builder = newFailingBuilder();
        ThrowingTypeFunction function = new ThrowingTypeFunction(1);

        try {
            builder.intersectRuntimeTimestamp(function, 42);
            Assert.fail("type callback failure expected");
        } catch (RuntimeException e) {
            Assert.assertSame(function.typeFailure, e);
            Assert.assertArrayEquals(new Throwable[]{function.closeFailure}, e.getSuppressed());
        }
        Assert.assertEquals(1, function.typeCallCount);
        Assert.assertEquals(1, function.closeCount);
        Assert.assertEquals(0, builder.dynamicRangeSize());
        Assert.assertEquals(0, builder.staticIntervalsSize());
        Assert.assertFalse(builder.hasIntervalFilters());

        builder.clear();
        Assert.assertEquals(1, function.closeCount);
        CloseCountingFunction reused = new CloseCountingFunction();
        builder.intersectRuntimeTimestamp(reused, 43);
        RuntimeIntrinsicIntervalModel model = builder.build();
        builder.clear();
        Misc.free(model);
        Assert.assertEquals(1, reused.closeCount);
    }

    @Test
    public void testCopyStaticBounds() throws Exception {
        final RuntimeIntervalModelBuilder builder = newFailingBuilder();
        assertStaticBounds(builder);
        builder.intersect(10, 20);
        assertStaticBounds(builder, 10, 20);
        // the runtime timestamp narrows the static interval
        builder.intersectRuntimeTimestamp(new CloseCountingFunction(), 0);
        assertStaticBounds(builder, 10, 20);
        builder.intersect(15, 30);
        assertStaticBounds(builder, 15, 20);
        builder.subtractInterval(16, 17);
        assertStaticBounds(builder, 15, 20);
        builder.subtractEquals(new CloseCountingFunction(), 0);
        assertStaticBounds(builder, 15, 20);
        // the union adds an interval that is not known yet
        builder.unionRuntimeTimestamp(new CloseCountingFunction(), 0);
        assertStaticBounds(builder);
        builder.intersect(5, 50);
        assertStaticBounds(builder, 5, 50);
        builder.intersectIntervals(new LongList(new long[]{0, 6, 20, 30, 45, 60}));
        assertStaticBounds(builder, 5, 6, 20, 30, 45, 50);
        builder.intersect(12L, new CloseCountingFunction(), (short) 0, 0);
        assertStaticBounds(builder, 5, 6, 20, 30, 45, 50);
        builder.intersectIntervals(new LongList(new long[]{6, 25, 46, 47}));
        assertStaticBounds(builder, 6, 6, 20, 25, 46, 47);
        builder.union(100, 200);
        assertStaticBounds(builder);
        builder.freeAndClear();

        builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, new DefaultCairoConfiguration("."));
        builder.intersectRuntimeTimestamp(new CloseCountingFunction(), 0);
        assertStaticBounds(builder);
        applySearch(builder, IntervalOperation.INTERSECT, "2024-01-01", 0);
        assertStaticBounds(builder, 1_704_067_200_000_000L, 1_704_153_599_999_999L);
        builder.intersectEmpty();
        assertStaticBounds(builder);
        builder.freeAndClear();
    }

    @Test
    public void testCursorFunctionReservationFailureIsAtomic() {
        ReservationFailingBuilder builder = newFailingBuilder();
        ThrowingCloseCursorFunction function = new ThrowingCloseCursorFunction("close");
        builder.failNextReservation = true;

        try {
            builder.intersectRuntimeTimestamp(function, 42);
            Assert.fail("injected reservation failure expected");
        } catch (RuntimeException e) {
            Assert.assertSame(builder.reservationFailure, e);
            Assert.assertArrayEquals(new Throwable[]{function.failure}, e.getSuppressed());
        }
        Assert.assertEquals(1, function.closeCount);
        Assert.assertEquals(0, builder.dynamicRangeSize());
        Assert.assertEquals(0, builder.staticIntervalsSize());
        Assert.assertFalse(builder.hasIntervalFilters());

        builder.clear();
        Assert.assertEquals(1, function.closeCount);
        CloseCountingCursorFunction reused = new CloseCountingCursorFunction();
        builder.intersectRuntimeTimestamp(reused, 43);
        RuntimeIntrinsicIntervalModel model = builder.build();
        builder.clear();
        Misc.free(model);
        Assert.assertEquals(1, reused.closeCount);
    }

    @Test
    public void testCursorFunctionsProducePositionsList() {
        // The non-empty path stays intact: each cursor function records its parse position.
        PositionsExposingBuilder builder = newPositionsExposingBuilder();
        builder.intersectRuntimeTimestamp(new CloseCountingFunction(), 11);
        builder.intersectRuntimeTimestamp(new CloseCountingCursorFunction(), 22);

        IntList positions = builder.functionPositionsCopy();
        Assert.assertNotNull(positions);
        Assert.assertEquals(1, positions.size());
        Assert.assertEquals(22, positions.getQuick(0));
        builder.freeAndClear();
    }

    @Test
    public void testIntervalTextFunctionsProducePositions() {
        // Text the model parses reports an invalid interval at its position; an INTERVAL value has none to report.
        PositionsExposingBuilder builder = newPositionsExposingBuilder();
        builder.intersectRuntimeIntervals(new StrConstant("2024"), 11);
        builder.intersectRuntimeIntervals(new IntervalConstant(0, 1, ColumnType.INTERVAL_TIMESTAMP_MICRO), 22);
        builder.intersectRuntimeTimestamp(new CloseCountingCursorFunction(), 33);
        builder.subtractRuntimeIntervals(new StrConstant("2024-01-01"), 44);

        IntList positions = builder.functionPositionsCopy();
        Assert.assertNotNull(positions);
        Assert.assertEquals(3, positions.size());
        Assert.assertEquals(11, positions.getQuick(0));
        Assert.assertEquals(33, positions.getQuick(1));
        Assert.assertEquals(44, positions.getQuick(2));
        builder.freeAndClear();
    }

    @Test
    public void testDynamicCompiledTickReservationFailureIsAtomic() throws Exception {
        ReservationFailingBuilder builder = newFailingBuilder();
        CloseCountingFunction adopted = new CloseCountingFunction();
        builder.intersectRuntimeTimestamp(adopted, 11);
        final int dynamicSize = builder.dynamicRangeSize();
        final int staticSize = builder.staticIntervalsSize();
        final String intervals = "$today";
        builder.failNextReservation = true;

        try {
            applySearch(builder, IntervalOperation.UNION, intervals, 0);
            Assert.fail("injected reservation failure expected");
        } catch (RuntimeException e) {
            Assert.assertSame(builder.reservationFailure, e);
        }
        Assert.assertEquals(dynamicSize, builder.dynamicRangeSize());
        Assert.assertEquals(staticSize, builder.staticIntervalsSize());
        Assert.assertEquals(0, adopted.closeCount);

        applySearch(builder, IntervalOperation.UNION, intervals, 0);
        Assert.assertEquals(dynamicSize + 1, builder.dynamicRangeSize());
        Assert.assertEquals(staticSize + 4, builder.staticIntervalsSize());
        RuntimeIntrinsicIntervalModel model = builder.build();
        builder.clear();
        Misc.free(model);
        Assert.assertEquals(1, adopted.closeCount);
    }

    @Test
    public void testDynamicDayFilterIntersectionWithNoIntervalsClosesAdoptedFunction() throws Exception {
        // 2024-01-06 is a Saturday, so '2024-01-06#workday' holds no interval. The intersection
        // with it empties the model and closes the function the builder already adopted.
        ReservationFailingBuilder builder = newFailingBuilder();
        CloseCountingFunction adopted = new CloseCountingFunction();
        builder.intersectRuntimeTimestamp(adopted, 11);

        final String intervals = "2024-01-06#workday";
        applySearch(builder, IntervalOperation.INTERSECT, intervals, 0);
        Assert.assertTrue(builder.isEmptySet());
        Assert.assertEquals(1, adopted.closeCount);

        builder.clear();
        Assert.assertEquals(1, adopted.closeCount);
    }

    @Test
    public void testDynamicDayFilterUnionReservationFailureIsAtomic() throws Exception {
        ReservationFailingBuilder builder = newFailingBuilder();
        CloseCountingFunction adopted = new CloseCountingFunction();
        builder.intersectRuntimeTimestamp(adopted, 11);
        final int dynamicSize = builder.dynamicRangeSize();
        final int staticSize = builder.staticIntervalsSize();
        builder.failNextReservation = true;

        // 2018-01-01 is a Monday, so January 2018 holds 23 workdays, one union interval each
        final String intervals = "2018-01#workday";
        try {
            applySearch(builder, IntervalOperation.UNION, intervals, 0);
            Assert.fail("injected reservation failure expected");
        } catch (RuntimeException e) {
            Assert.assertSame(builder.reservationFailure, e);
        }
        // the reservation requests one slot per resolved interval
        Assert.assertEquals(23, builder.lastReservedIntervalCount);
        Assert.assertEquals(dynamicSize, builder.dynamicRangeSize());
        Assert.assertEquals(staticSize, builder.staticIntervalsSize());
        Assert.assertEquals(0, adopted.closeCount);

        applySearch(builder, IntervalOperation.UNION, intervals, 0);
        Assert.assertEquals(dynamicSize + 23, builder.dynamicRangeSize());
        Assert.assertEquals(staticSize + 23 * 4, builder.staticIntervalsSize());
        RuntimeIntrinsicIntervalModel model = builder.build();
        builder.clear();
        Misc.free(model);
        Assert.assertEquals(1, adopted.closeCount);
    }

    @Test
    public void testDynamicIntervalsDoNotAllocateErrorPositions() {
        // With no cursor functions the copy must be null, not an empty IntList: null is the
        // "no cursor bounds" sentinel RuntimeIntervalModel.getFunctionPosition() handles,
        // and returning it avoids one dead object per interval-model compilation.
        PositionsExposingBuilder builder = newPositionsExposingBuilder();
        for (int i = 0; i < 32; i++) {
            builder.intersectRuntimeTimestamp(new CloseCountingFunction(), i);
        }

        Assert.assertNull(builder.functionPositionsCopy());
        builder.freeAndClear();
    }

    @Test
    public void testDynamicParsedIntervalReservationFailureIsAtomic() throws Exception {
        ReservationFailingBuilder builder = newFailingBuilder();
        CloseCountingFunction adopted = new CloseCountingFunction();
        builder.intersectRuntimeTimestamp(adopted, 11);
        final int dynamicSize = builder.dynamicRangeSize();
        final int staticSize = builder.staticIntervalsSize();
        builder.failNextReservation = true;

        final String intervals = "2018-01-[10,15]T10:30;1h";
        try {
            applySearch(builder, IntervalOperation.UNION, intervals, 0);
            Assert.fail("injected reservation failure expected");
        } catch (RuntimeException e) {
            Assert.assertSame(builder.reservationFailure, e);
        }
        Assert.assertEquals(dynamicSize, builder.dynamicRangeSize());
        Assert.assertEquals(staticSize, builder.staticIntervalsSize());
        Assert.assertEquals(0, adopted.closeCount);

        applySearch(builder, IntervalOperation.UNION, intervals, 0);
        Assert.assertEquals(dynamicSize + 2, builder.dynamicRangeSize());
        Assert.assertEquals(staticSize + 8, builder.staticIntervalsSize());
        RuntimeIntrinsicIntervalModel model = builder.build();
        builder.clear();
        Misc.free(model);
        Assert.assertEquals(1, adopted.closeCount);
    }

    @Test
    public void testDynamicStaticUnionReservationFailureIsAtomic() {
        ReservationFailingBuilder builder = newFailingBuilder();
        CloseCountingFunction adopted = new CloseCountingFunction();
        builder.intersectRuntimeTimestamp(adopted, 11);
        final int dynamicSize = builder.dynamicRangeSize();
        final int staticSize = builder.staticIntervalsSize();
        builder.failNextReservation = true;

        try {
            builder.union(20, 30);
            Assert.fail("injected reservation failure expected");
        } catch (RuntimeException e) {
            Assert.assertSame(builder.reservationFailure, e);
        }
        Assert.assertEquals(dynamicSize, builder.dynamicRangeSize());
        Assert.assertEquals(staticSize, builder.staticIntervalsSize());
        Assert.assertEquals(0, adopted.closeCount);

        builder.union(20, 30);
        Assert.assertEquals(dynamicSize + 1, builder.dynamicRangeSize());
        Assert.assertEquals(staticSize + 4, builder.staticIntervalsSize());
        RuntimeIntrinsicIntervalModel model = builder.build();
        builder.clear();
        Misc.free(model);
        Assert.assertEquals(1, adopted.closeCount);
    }

    @Test
    public void testEmptySetBetweenDynamicCleanupConsumesBothEndpoints() {
        RuntimeIntervalModelBuilder builder = newBuilder();
        builder.intersectEmpty();
        ThrowingCloseFunction pendingFailure = new ThrowingCloseFunction("pending");
        ThrowingCloseFunction incomingFailure = new ThrowingCloseFunction("incoming");
        builder.setBetweenBoundary(pendingFailure, 0);

        try {
            builder.setBetweenBoundary(incomingFailure, 0);
            Assert.fail("pending close failure expected");
        } catch (RuntimeException e) {
            Assert.assertSame(pendingFailure.failure, e);
            Assert.assertArrayEquals(new Throwable[]{incomingFailure.failure}, e.getSuppressed());
            Assert.assertTrue(builder.isBetweenBoundaryFunctionConsumed());
        }
        Assert.assertEquals(1, pendingFailure.closeCount);
        Assert.assertEquals(1, incomingFailure.closeCount);

        builder.clearBetweenParsing();
        builder.clear();
        Assert.assertEquals(1, pendingFailure.closeCount);
        Assert.assertEquals(1, incomingFailure.closeCount);
    }

    @Test
    public void testEmptySetBetweenSemiDynamicCleanupConsumesEndpoint() {
        RuntimeIntervalModelBuilder builder = newBuilder();
        builder.intersectEmpty();
        ThrowingCloseFunction pendingFailure = new ThrowingCloseFunction("pending");
        builder.setBetweenBoundary(pendingFailure, 0);

        try {
            builder.setBetweenBoundary(1_000_000L, 1_000_000L);
            Assert.fail("pending close failure expected");
        } catch (RuntimeException e) {
            Assert.assertSame(pendingFailure.failure, e);
        }
        Assert.assertEquals(1, pendingFailure.closeCount);

        builder.clearBetweenParsing();
        builder.clear();
        Assert.assertEquals(1, pendingFailure.closeCount);

        builder = newBuilder();
        builder.intersectEmpty();
        ThrowingCloseFunction incomingFailure = new ThrowingCloseFunction("incoming");
        builder.setBetweenBoundary(1_000_000L, 1_000_000L);
        try {
            builder.setBetweenBoundary(incomingFailure, 0);
            Assert.fail("incoming close failure expected");
        } catch (RuntimeException e) {
            Assert.assertSame(incomingFailure.failure, e);
            Assert.assertTrue(builder.isBetweenBoundaryFunctionConsumed());
        }
        builder.clearBetweenParsing();
        builder.clear();
        Assert.assertEquals(1, incomingFailure.closeCount);
    }

    @Test
    public void testEmptySetConsumesBetweenFunctions() {
        // dynamic + dynamic endpoints against an already-empty model
        RuntimeIntervalModelBuilder builder = newBuilder();
        builder.intersectEmpty();
        CloseCountingFunction lo = new CloseCountingFunction();
        CloseCountingFunction hi = new CloseCountingFunction();
        builder.setBetweenBoundary(lo, 0);
        builder.setBetweenBoundary(hi, 0);
        builder.clearBetweenParsing();
        Assert.assertEquals(1, lo.closeCount);
        Assert.assertEquals(1, hi.closeCount);

        // dynamic + constant
        builder = newBuilder();
        builder.intersectEmpty();
        lo = new CloseCountingFunction();
        builder.setBetweenBoundary(lo, 0);
        builder.setBetweenBoundary(1_000_000L, 1_000_000L);
        builder.clearBetweenParsing();
        Assert.assertEquals(1, lo.closeCount);

        // constant + dynamic
        builder = newBuilder();
        builder.intersectEmpty();
        hi = new CloseCountingFunction();
        builder.setBetweenBoundary(1_000_000L, 1_000_000L);
        builder.setBetweenBoundary(hi, 0);
        builder.clearBetweenParsing();
        Assert.assertEquals(1, hi.closeCount);
    }

    @Test
    public void testEmptySetConsumesIncomingFunctions() {
        // IntervalExtractor traverses AND predicates right-to-left, so `ts = NULL::TIMESTAMP` can
        // empty the model before an earlier predicate parses its runtime function. Every
        // Function-accepting builder method must consume ownership even on the empty-set no-op
        // path; otherwise the function leaks with no owner.
        RuntimeIntervalModelBuilder builder = newBuilder();
        builder.intersectEmpty();
        Assert.assertTrue(builder.isEmptySet());

        CloseCountingFunction f = new CloseCountingFunction();
        builder.intersect(0L, f, (short) -1, 0);
        Assert.assertEquals(1, f.closeCount);

        f = new CloseCountingFunction();
        builder.intersect(f, 0L, (short) 1, 0);
        Assert.assertEquals(1, f.closeCount);

        f = new CloseCountingFunction();
        builder.intersectRuntimeIntervals(f, 0);
        Assert.assertEquals(1, f.closeCount);

        f = new CloseCountingFunction();
        builder.intersectRuntimeTimestamp(f, 0);
        Assert.assertEquals(1, f.closeCount);

        f = new CloseCountingFunction();
        builder.subtractEquals(f, 0);
        Assert.assertEquals(1, f.closeCount);

        f = new CloseCountingFunction();
        builder.subtractRuntimeIntervals(f, 0);
        Assert.assertEquals(1, f.closeCount);
    }

    @Test
    public void testEmptySetConsumesMonotonicInverter() {
        // intersectMonotonicTimestamp() on an already-empty model must consume ownership of the
        // inverter: its close() must reach the head and bound functions exactly once.
        RuntimeIntervalModelBuilder builder = newBuilder();
        builder.intersectEmpty();
        CloseCountingFunction head = new CloseCountingFunction();
        CloseCountingFunction lo = new CloseCountingFunction();
        CloseCountingFunction hi = new CloseCountingFunction();
        builder.intersectMonotonicTimestamp(new TimestampMonotonicInverter(
                head,
                lo,
                (short) 0,
                0L,
                hi,
                (short) 0,
                0L,
                true,
                false,
                ColumnType.getTimestampDriver(ColumnType.TIMESTAMP)
        ));
        Assert.assertEquals(1, head.closeCount);
        Assert.assertEquals(1, lo.closeCount);
        Assert.assertEquals(1, hi.closeCount);
    }

    @Test
    public void testEmptySetIsUnionIdentity() throws Exception {
        final RuntimeIntervalModelBuilder builder = newFailingBuilder();
        builder.intersectEmpty();
        builder.union(10, 20);
        Assert.assertFalse(builder.isEmptySet());
        Assert.assertEquals(new LongList(new long[]{10, 20}), builder.getStaticIntervals());

        builder.clear();
        builder.intersectEmpty();
        applySearch(builder, IntervalOperation.UNION, "2024-01-01", 0);
        Assert.assertFalse(builder.isEmptySet());
        Assert.assertEquals(new LongList(new long[]{1_704_067_200_000_000L, 1_704_153_599_999_999L}), builder.getStaticIntervals());

        builder.clear();
        builder.intersectEmpty();
        final CloseCountingFunction f = new CloseCountingFunction();
        builder.unionRuntimeTimestamp(f, 0);
        Assert.assertFalse(builder.isEmptySet());
        Assert.assertFalse(builder.isStatic());
        Assert.assertEquals(0, f.closeCount);
        final RuntimeIntrinsicIntervalModel model = builder.build();
        builder.clear();
        Assert.assertEquals(0, f.closeCount);
        Misc.free(model);
        Assert.assertEquals(1, f.closeCount);
    }

    @Test
    public void testExtractorClosesBetweenBoundTheBuilderDidNotConsume() throws Exception {
        assertMemoryLeak(() -> {
            // the failure comes before the builder adopts the bound, whose close failure joins it as suppressed
            final ThrowingTypeFunction afterConstant = new ThrowingTypeFunction(2);
            final RuntimeException afterConstantFailure = extractBetweenFailure(timestampConstant(0), runtimeBound(), afterConstant);
            Assert.assertSame(afterConstant.typeFailure, afterConstantFailure);
            Assert.assertEquals(1, afterConstant.closeCount);
            Assert.assertSame(afterConstant.closeFailure, afterConstantFailure.getSuppressed()[0]);

            // the same with a function at the other end, which the rollback of the parsing closes
            final CloseCountingFunction pending = new CloseCountingFunction();
            final ThrowingTypeFunction afterFunction = new ThrowingTypeFunction(2);
            final RuntimeException afterFunctionFailure = extractBetweenFailure(runtimeBound(), runtimeBound(), pending, afterFunction);
            Assert.assertSame(afterFunction.typeFailure, afterFunctionFailure);
            Assert.assertEquals(1, afterFunction.closeCount);
            Assert.assertEquals(1, pending.closeCount);
        });
    }

    @Test
    public void testExtractorDoesNotCloseBetweenBoundTheBuilderConsumed() throws Exception {
        assertMemoryLeak(() -> {
            // the NULL end consumes the other one, which fails to close: a second close would run on a released function
            final ThrowingCloseFunction function = new ThrowingCloseFunction("close");
            final RuntimeException failure = extractBetweenFailure(new ConstantExpression().ofNull(0), runtimeBound(), function);
            Assert.assertSame(function.failure, failure);
            Assert.assertEquals(1, function.closeCount);
            Assert.assertEquals(0, failure.getSuppressed().length);
        });
    }

    @Test
    public void testFreeAndClearClosesPendingFunctionOnce() {
        RuntimeIntervalModelBuilder builder = newBuilder();
        CloseCountingFunction lo = new CloseCountingFunction();
        builder.setBetweenBoundary(lo, 0);
        builder.freeAndClear();
        Assert.assertEquals(1, lo.closeCount);
    }

    @Test
    public void testFreeAndClearContinuesAfterAdoptedCloseFailure() {
        RuntimeIntervalModelBuilder builder = newBuilder();
        ThrowingCloseFunction firstFailure = new ThrowingCloseFunction("first");
        ThrowingCloseFunction secondFailure = new ThrowingCloseFunction("second");
        CloseCountingFunction tail = new CloseCountingFunction();
        builder.intersectRuntimeTimestamp(firstFailure, 0);
        builder.intersectRuntimeTimestamp(secondFailure, 0);
        builder.intersectRuntimeTimestamp(tail, 0);

        try {
            builder.freeAndClear();
            Assert.fail("first adopted close failure expected");
        } catch (RuntimeException e) {
            Assert.assertSame(firstFailure.failure, e);
            Assert.assertArrayEquals(new Throwable[]{secondFailure.failure}, e.getSuppressed());
        }
        Assert.assertEquals(1, firstFailure.closeCount);
        Assert.assertEquals(1, secondFailure.closeCount);
        Assert.assertEquals(1, tail.closeCount);

        builder.freeAndClear();
        Assert.assertEquals(1, firstFailure.closeCount);
        Assert.assertEquals(1, secondFailure.closeCount);
        Assert.assertEquals(1, tail.closeCount);

        CloseCountingFunction reused = new CloseCountingFunction();
        builder.intersectRuntimeTimestamp(reused, 0);
        builder.freeAndClear();
        Assert.assertEquals(1, reused.closeCount);
    }

    @Test
    public void testFreeAndClearClosesSemiDynamicFunctionsOnce() {
        // One dynamic endpoint plus one constant endpoint: the dynamic function is adopted into
        // the range list; freeAndClear() must close it exactly once (not once via the pending
        // reference and again via the list).
        RuntimeIntervalModelBuilder builder = newBuilder();
        CloseCountingFunction lo = new CloseCountingFunction();
        builder.setBetweenBoundary(lo, 0);
        builder.setBetweenBoundary(1_000_000L, 1_000_000L);
        builder.freeAndClear();
        Assert.assertEquals(1, lo.closeCount);
    }

    @Test
    public void testMonotonicInverterCloseContinuesAfterHeadCloseFailure() {
        // The inverter's close() owns the head and bound functions, which the outer best-effort
        // dynamic-range list cleanup cannot reach. A close() failure on the head must not abandon
        // the still-open bound functions: every distinct owner must see a close attempt and the
        // original failure must be rethrown.
        ThrowingCloseFunction head = new ThrowingCloseFunction("head");
        CloseCountingFunction lo = new CloseCountingFunction();
        CloseCountingFunction hi = new CloseCountingFunction();
        TimestampMonotonicInverter inverter = new TimestampMonotonicInverter(
                head,
                lo,
                (short) 0,
                0L,
                hi,
                (short) 0,
                0L,
                true,
                false,
                ColumnType.getTimestampDriver(ColumnType.TIMESTAMP)
        );
        try {
            inverter.close();
            Assert.fail("head close failure expected");
        } catch (RuntimeException e) {
            Assert.assertSame(head.failure, e);
        }
        Assert.assertEquals(1, head.closeCount);
        Assert.assertEquals("head close failure must not abandon the lo bound", 1, lo.closeCount);
        Assert.assertEquals("head close failure must not abandon the hi bound", 1, hi.closeCount);
    }

    @Test
    public void testMonotonicInverterCloseSuppressesLaterFailuresOntoFirst() {
        // When several distinct owners throw on close(), the first failure is rethrown and the rest
        // attach as suppressed, and every owner is still closed exactly once.
        ThrowingCloseFunction head = new ThrowingCloseFunction("head");
        ThrowingCloseFunction lo = new ThrowingCloseFunction("lo");
        CloseCountingFunction hi = new CloseCountingFunction();
        TimestampMonotonicInverter inverter = new TimestampMonotonicInverter(
                head,
                lo,
                (short) 0,
                0L,
                hi,
                (short) 0,
                0L,
                true,
                false,
                ColumnType.getTimestampDriver(ColumnType.TIMESTAMP)
        );
        try {
            inverter.close();
            Assert.fail("head close failure expected");
        } catch (RuntimeException e) {
            Assert.assertSame(head.failure, e);
            Assert.assertArrayEquals(new Throwable[]{lo.failure}, e.getSuppressed());
        }
        Assert.assertEquals(1, head.closeCount);
        Assert.assertEquals(1, lo.closeCount);
        Assert.assertEquals(1, hi.closeCount);
    }

    @Test
    public void testTickStringAfterDynamicIntervalResolvesStatically() throws Exception {
        // A tick string after a run-time interval resolves with the static parser, which merges the
        // adjacent days into one interval, and the builder combines the whole list with the
        // preceding expression in one step: one encoded slot per resolved interval, the first of
        // which carries the operation and, for an intersection, the interval count.
        final String intervals = "2018-01-[10,11]";
        final long lo = Micros.toMicros(2018, 1, 10, 0, 0);
        final long hi = Micros.toMicros(2018, 1, 12, 0, 0) - 1;
        for (short operation : new short[]{IntervalOperation.INTERSECT, IntervalOperation.SUBTRACT, IntervalOperation.UNION}) {
            final String label = "operation " + operation;
            ReservationFailingBuilder builder = newFailingBuilder();
            CloseCountingFunction adopted = new CloseCountingFunction();
            builder.intersectRuntimeTimestamp(adopted, 11);
            final int staticSize = builder.staticIntervalsSize();
            final int dynamicSize = builder.dynamicRangeSize();
            applySearch(builder, operation, intervals, 0);
            final LongList encoded = builder.staticIntervals();
            final int first = staticSize;
            final int second = staticSize + IntervalUtils.STATIC_LONGS_PER_DYNAMIC_INTERVAL;
            switch (operation) {
                case IntervalOperation.INTERSECT -> {
                    Assert.assertEquals(label, second, encoded.size());
                    Assert.assertEquals(label, dynamicSize + 1, builder.dynamicRangeSize());
                    Assert.assertEquals(IntervalOperation.INTERSECT_INTERVALS, IntervalUtils.getEncodedOperation(encoded, first));
                    Assert.assertEquals(1, IntervalUtils.decodePeriod(encoded, first));
                    Assert.assertEquals(lo, IntervalUtils.decodeIntervalLo(encoded, first));
                    Assert.assertEquals(hi, IntervalUtils.decodeIntervalHi(encoded, first));
                }
                case IntervalOperation.SUBTRACT -> {
                    // NOT IN keeps the complement of the list, intersected as one union
                    Assert.assertEquals(label, second + IntervalUtils.STATIC_LONGS_PER_DYNAMIC_INTERVAL, encoded.size());
                    Assert.assertEquals(label, dynamicSize + 2, builder.dynamicRangeSize());
                    Assert.assertEquals(IntervalOperation.INTERSECT_INTERVALS, IntervalUtils.getEncodedOperation(encoded, first));
                    Assert.assertEquals(2, IntervalUtils.decodePeriod(encoded, first));
                    Assert.assertEquals(Numbers.LONG_NULL, IntervalUtils.decodeIntervalLo(encoded, first));
                    Assert.assertEquals(lo - 1, IntervalUtils.decodeIntervalHi(encoded, first));
                    Assert.assertEquals(IntervalOperation.NONE, IntervalUtils.getEncodedOperation(encoded, second));
                    Assert.assertEquals(hi + 1, IntervalUtils.decodeIntervalLo(encoded, second));
                    Assert.assertEquals(Long.MAX_VALUE, IntervalUtils.decodeIntervalHi(encoded, second));
                }
                default -> {
                    Assert.assertEquals(label, second, encoded.size());
                    Assert.assertEquals(label, dynamicSize + 1, builder.dynamicRangeSize());
                    Assert.assertEquals(IntervalOperation.UNION, IntervalUtils.getEncodedOperation(encoded, first));
                    Assert.assertEquals(lo, IntervalUtils.decodeIntervalLo(encoded, first));
                    Assert.assertEquals(hi, IntervalUtils.decodeIntervalHi(encoded, first));
                }
            }
            RuntimeIntrinsicIntervalModel model = builder.build();
            builder.clear();
            Misc.free(model);
            Assert.assertEquals(1, adopted.closeCount);
        }
    }

    @Test
    public void testParsedIntervalsMatchTickString() throws Exception {
        // Intervals a parse produced, as an interval search holds them, combine with the preceding expression as the
        // tick string they came from does, and the builder copies them.
        final CairoConfiguration configuration = new DefaultCairoConfiguration(".");
        final TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP);
        final StringSink sink = new StringSink();
        final LongList parsed = new LongList();
        final LongList parsedCopy = new LongList();
        for (String tick : new String[]{"2018-01-[10,11]", "2018-01", "2018-01-10T10:00;1h", "[2018-01-01,2018-03-01]", "2018-01-10T10:00;1h;1d;3"}) {
            parsed.clear();
            IntervalUtils.parseTickExpr(driver, configuration, tick, 0, tick.length(), 0, parsed, sink);
            for (short operation : new short[]{IntervalOperation.INTERSECT, IntervalOperation.SUBTRACT, IntervalOperation.UNION}) {
                for (int prior = 0; prior < 5; prior++) {
                    final String label = tick + ", operation " + operation + ", prior " + prior;
                    final RuntimeIntervalModelBuilder text = new RuntimeIntervalModelBuilder();
                    final RuntimeIntervalModelBuilder list = new RuntimeIntervalModelBuilder();
                    final CloseCountingFunction textFunction = new CloseCountingFunction();
                    final CloseCountingFunction listFunction = new CloseCountingFunction();
                    for (RuntimeIntervalModelBuilder builder : new RuntimeIntervalModelBuilder[]{text, list}) {
                        builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
                        switch (prior) {
                            case 1 -> builder.intersectEmpty();
                            case 2 ->
                                    builder.union(Micros.toMicros(2018, 1, 10, 0, 30), Micros.toMicros(2018, 1, 20, 0, 0));
                            case 3 -> builder.intersect(Micros.toMicros(2018, 1, 11, 0, 0), Long.MAX_VALUE);
                            case 4 ->
                                    builder.intersectRuntimeTimestamp(builder == text ? textFunction : listFunction, 0);
                            default -> {
                            }
                        }
                    }
                    parsedCopy.clear();
                    parsedCopy.add(parsed);
                    applySearch(text, operation, tick, 0);
                    switch (operation) {
                        case IntervalOperation.INTERSECT -> list.intersectIntervals(parsedCopy);
                        case IntervalOperation.SUBTRACT -> list.subtractIntervals(parsedCopy);
                        default -> list.unionIntervals(parsedCopy);
                    }
                    Assert.assertEquals(label, parsed, parsedCopy);
                    Assert.assertEquals(label, text.getStaticIntervals(), list.getStaticIntervals());
                    Assert.assertEquals(label, text.hasIntervalFilters(), list.hasIntervalFilters());
                    Assert.assertEquals(label, text.isStatic(), list.isStatic());
                    Assert.assertEquals(label, text.isEmptySet(), list.isEmptySet());
                    text.clear();
                    list.clear();
                    Assert.assertEquals(label, prior == 4 ? 1 : 0, textFunction.closeCount);
                    Assert.assertEquals(label, prior == 4 ? 1 : 0, listFunction.closeCount);
                }
            }
        }
    }

    @Test
    public void testUnionPointsMatchesUnionOfEachPoint() {
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final long[] specials = {Numbers.LONG_NULL, Numbers.LONG_NULL + 1, -1, 0, 1, Long.MAX_VALUE - 1, Long.MAX_VALUE};
        final LongList points = new LongList();
        final LongList pointsCopy = new LongList();
        for (int iteration = 0; iteration < 2_000; iteration++) {
            final RuntimeIntervalModelBuilder each = newBuilder();
            final RuntimeIntervalModelBuilder batch = newBuilder();
            final int prior = rnd.nextInt(5);
            final CloseCountingFunction eachFunction = new CloseCountingFunction();
            final CloseCountingFunction batchFunction = new CloseCountingFunction();
            for (RuntimeIntervalModelBuilder builder : new RuntimeIntervalModelBuilder[]{each, batch}) {
                final Rnd priorRnd = new Rnd(iteration, prior);
                switch (prior) {
                    case 1 -> builder.intersectEmpty();
                    case 2 -> {
                        for (int i = 0, n = 1 + priorRnd.nextInt(4); i < n; i++) {
                            final long lo = priorRnd.nextLong(40) - 10;
                            builder.union(lo, lo + priorRnd.nextLong(5));
                        }
                    }
                    case 3 -> builder.intersect(-5, 20);
                    case 4 -> builder.unionRuntimeTimestamp(builder == each ? eachFunction : batchFunction, 0);
                    default -> {
                    }
                }
            }
            points.clear();
            for (int i = 0, n = rnd.nextInt(30); i < n; i++) {
                points.add(rnd.nextInt(8) == 0 ? specials[rnd.nextInt(specials.length)] : rnd.nextLong(40) - 10);
            }
            pointsCopy.clear();
            pointsCopy.add(points);
            for (int i = 0, n = points.size(); i < n; i++) {
                each.union(points.getQuick(i), points.getQuick(i));
            }
            batch.unionPoints(pointsCopy);
            Assert.assertEquals(each.getStaticIntervals(), batch.getStaticIntervals());
            Assert.assertEquals(each.hasIntervalFilters(), batch.hasIntervalFilters());
            Assert.assertEquals(each.isStatic(), batch.isStatic());
            Assert.assertEquals(each.isEmptySet(), batch.isEmptySet());
            each.clear();
            batch.clear();
            Assert.assertEquals(prior == 4 ? 1 : 0, eachFunction.closeCount);
            Assert.assertEquals(prior == 4 ? 1 : 0, batchFunction.closeCount);
        }
    }

    @Test
    public void testWindowJoinMergeIgnoresMixedTimestampPrecision() throws Exception {
        final LongList masterIntervals = new LongList();
        masterIntervals.add(150_000L, 160_000L);
        try (RuntimeIntervalModel masterModel = new RuntimeIntervalModel(
                ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_NANO),
                PartitionBy.DAY,
                masterIntervals
        )) {
            final RuntimeIntervalModelBuilder slaveBuilder = newBuilder();
            slaveBuilder.intersect(100, 200);
            slaveBuilder.merge(masterModel, 10, 20);
            try (RuntimeIntrinsicIntervalModel slaveModel = slaveBuilder.build()) {
                final LongList intervals = ((RuntimeIntervalModel) slaveModel).getStaticIntervals();
                Assert.assertEquals(2, intervals.size());
                Assert.assertEquals(100, intervals.getQuick(0));
                Assert.assertEquals(200, intervals.getQuick(1));
            }
            slaveBuilder.clear();
        }
    }

    @Test
    public void testWindowJoinMergeIntersectsShiftedUnionOnce() throws Exception {
        final LongList masterIntervals = new LongList();
        masterIntervals.add(10L, 20L);
        masterIntervals.add(40L, 50L);
        try (RuntimeIntervalModel masterModel = new RuntimeIntervalModel(
                ColumnType.getTimestampDriver(ColumnType.TIMESTAMP),
                PartitionBy.DAY,
                masterIntervals
        )) {
            final RuntimeIntervalModelBuilder slaveBuilder = newBuilder();
            slaveBuilder.intersect(0, 45);
            slaveBuilder.merge(masterModel, 5, 5);
            try (RuntimeIntrinsicIntervalModel slaveModel = slaveBuilder.build()) {
                final LongList intervals = ((RuntimeIntervalModel) slaveModel).getStaticIntervals();
                Assert.assertEquals(4, intervals.size());
                Assert.assertEquals(5, intervals.getQuick(0));
                Assert.assertEquals(25, intervals.getQuick(1));
                Assert.assertEquals(35, intervals.getQuick(2));
                Assert.assertEquals(45, intervals.getQuick(3));
            }
            slaveBuilder.clear();
        }
    }

    @Test
    public void testWindowJoinMergeSaturatesUpperOffset() throws Exception {
        final LongList masterIntervals = new LongList();
        masterIntervals.add(Numbers.LONG_NULL, Long.MAX_VALUE - 5);
        try (RuntimeIntervalModel masterModel = new RuntimeIntervalModel(
                ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_NANO),
                PartitionBy.DAY,
                masterIntervals
        )) {
            final RuntimeIntervalModelBuilder slaveBuilder = new RuntimeIntervalModelBuilder();
            slaveBuilder.of(ColumnType.TIMESTAMP_NANO, PartitionBy.DAY, null);
            slaveBuilder.intersect(100, 100);
            slaveBuilder.merge(masterModel, 0, 10);
            try (RuntimeIntrinsicIntervalModel slaveModel = slaveBuilder.build()) {
                final LongList intervals = ((RuntimeIntervalModel) slaveModel).getStaticIntervals();
                Assert.assertEquals(2, intervals.size());
                Assert.assertEquals(100, intervals.getQuick(0));
                Assert.assertEquals(100, intervals.getQuick(1));
            }
            slaveBuilder.clear();
        }
    }

    private static void assertBuildFailure(BuildFailingBuilder builder, BuildFailureStage stage) {
        builder.failAt = stage;
        try {
            builder.build();
            Assert.fail("injected failure expected at " + stage);
        } catch (RuntimeException e) {
            Assert.assertEquals("injected build failure at " + stage, e.getMessage());
        }
    }

    private static BuildFailingBuilder newBuildFailingBuilder() {
        BuildFailingBuilder builder = new BuildFailingBuilder();
        builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, null);
        return builder;
    }

    // ts BETWEEN lo AND hi over the functions the bounds hand out in turn, which must fail the extraction; the extractor
    // then extracts a constant range as if nothing had happened.
    private static RuntimeException extractBetweenFailure(BoundExpression lo, BoundExpression hi, Function... functions) throws Exception {
        final OutputSchema input = new OutputSchema().add(TIMESTAMP_COLUMN_ID, "ts", ColumnType.TIMESTAMP, true);
        final FunctionsBoundSource bounds = new FunctionsBoundSource(functions);
        final IntervalExtractor extractor = new IntervalExtractor(configuration);
        RuntimeException failure = null;
        try {
            extractor.extract(timestampBetween(lo, hi), TIMESTAMP_COLUMN_ID, input, false, bounds, null, 0, sqlExecutionContext);
        } catch (RuntimeException e) {
            failure = e;
        }
        Assert.assertNotNull("expected the extraction to fail", failure);
        Assert.assertNull(extractor.extract(timestampBetween(timestampConstant(10), timestampConstant(20)), TIMESTAMP_COLUMN_ID, input, false, bounds, null, 0, sqlExecutionContext));
        final LongList intervals = extractor.getStaticIntervals();
        Assert.assertEquals(2, intervals.size());
        Assert.assertEquals(10, intervals.getQuick(0));
        Assert.assertEquals(20, intervals.getQuick(1));
        return failure;
    }

    private static RuntimeIntervalModelBuilder newBuilder() {
        RuntimeIntervalModelBuilder builder = new RuntimeIntervalModelBuilder();
        builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, null);
        return builder;
    }

    private static PositionsExposingBuilder newPositionsExposingBuilder() {
        PositionsExposingBuilder builder = new PositionsExposingBuilder();
        builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, null);
        return builder;
    }

    /**
     * Applies to the builder, as interval extraction applies an interval IN over a TIMESTAMP key, the intervals the
     * text spells, see {@link IntervalSearch}: the compiled expression of text with a date variable, the parsed
     * intervals of any other, and, for text that holds no instant, which no row matches, no interval.
     */
    private static void applySearch(RuntimeIntervalModelBuilder builder, short operation, CharSequence text, int position) throws SqlException {
        applySearch(builder, operation, ColumnType.TIMESTAMP, new DefaultCairoConfiguration("."), text, position);
    }

    /**
     * Applies the search of the text over a key of {@code keyType}, see {@link #applySearch(RuntimeIntervalModelBuilder, short, CharSequence, int)}.
     */
    static void applySearch(
            RuntimeIntervalModelBuilder builder,
            short operation,
            int keyType,
            CairoConfiguration configuration,
            CharSequence text,
            int position
    ) throws SqlException {
        final IntervalSearch search = IntervalSearch.parse(keyType, configuration, text, position);
        if (search == null) {
            if (operation == IntervalOperation.INTERSECT) {
                builder.intersectEmpty();
            }
            return;
        }
        final CompiledTickExpression compiledExpr = search.getCompiledExpr();
        switch (operation) {
            case IntervalOperation.INTERSECT -> {
                if (compiledExpr != null) {
                    builder.intersectCompiledTickExpr(compiledExpr);
                } else {
                    builder.intersectIntervals(search.getIntervals());
                }
            }
            case IntervalOperation.SUBTRACT -> {
                if (compiledExpr != null) {
                    builder.subtractCompiledTickExpr(compiledExpr);
                } else {
                    builder.subtractIntervals(search.getIntervals());
                }
            }
            default -> {
                if (compiledExpr != null) {
                    builder.unionCompiledTickExpr(compiledExpr);
                } else {
                    builder.unionIntervals(search.getIntervals());
                }
            }
        }
    }

    private static void assertStaticBounds(RuntimeIntervalModelBuilder builder, long... expected) {
        final LongList bounds = new LongList();
        builder.copyStaticBounds(bounds);
        Assert.assertEquals(new LongList(expected), bounds);
    }

    private static ReservationFailingBuilder newFailingBuilder() {
        ReservationFailingBuilder builder = new ReservationFailingBuilder();
        builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, new DefaultCairoConfiguration("."));
        return builder;
    }

    private static BoundExpression runtimeBound() throws Exception {
        final FunctionFactoryDescriptor overload = new FunctionFactoryDescriptor(new BetweenTimestampFunctionFactory());
        return new FunctionExpression().of(overload, new ObjList<>(), new IntList(), ColumnType.TIMESTAMP, BoundExpression.RUNTIME_CONSTANT, 0);
    }

    private static FunctionExpression timestampBetween(BoundExpression lo, BoundExpression hi) throws Exception {
        final ObjList<BoundExpression> arguments = new ObjList<>();
        arguments.add(new ColumnExpression().of(TIMESTAMP_COLUMN_ID, ColumnType.TIMESTAMP, 0));
        arguments.add(lo);
        arguments.add(hi);
        final IntList positions = new IntList();
        positions.add(0);
        positions.add(0);
        positions.add(0);
        return new FunctionExpression().of(new FunctionFactoryDescriptor(new BetweenTimestampFunctionFactory()), arguments, positions, ColumnType.BOOLEAN, 0, 0);
    }

    private static BoundExpression timestampConstant(long value) {
        return new ConstantExpression().ofTimestamp(value, ColumnType.TIMESTAMP, 0);
    }

    private static class BuildFailingBuilder extends RuntimeIntervalModelBuilder {
        BuildFailureStage failAt;

        @Override
        protected IntList copyFunctionPositions() {
            fail(BuildFailureStage.POSITIONS_COPY);
            return super.copyFunctionPositions();
        }

        @Override
        protected ObjList<Function> copyDynamicRangeList() {
            fail(BuildFailureStage.DYNAMIC_RANGE_COPY);
            return super.copyDynamicRangeList();
        }

        @Override
        protected LongList copyStaticIntervals() {
            fail(BuildFailureStage.STATIC_INTERVALS_COPY);
            return super.copyStaticIntervals();
        }

        @Override
        protected RuntimeIntrinsicIntervalModel createModel(
                LongList staticIntervals,
                ObjList<Function> dynamicRangeList,
                IntList functionPositions
        ) {
            fail(BuildFailureStage.MODEL_CREATION);
            return super.createModel(staticIntervals, dynamicRangeList, functionPositions);
        }

        private void fail(BuildFailureStage stage) {
            if (failAt == stage) {
                failAt = null;
                throw new RuntimeException("injected build failure at " + stage);
            }
        }
    }

    private enum BuildFailureStage {
        STATIC_INTERVALS_COPY,
        DYNAMIC_RANGE_COPY,
        POSITIONS_COPY,
        MODEL_CREATION
    }

    private static class CloseCountingCursorFunction extends CursorFunction {
        int closeCount;

        CloseCountingCursorFunction() {
            super(new EmptyTableRecordCursorFactory(new GenericRecordMetadata()));
        }

        @Override
        public void close() {
            closeCount++;
            super.close();
        }
    }

    private static class CloseCountingFunction extends TimestampFunction {
        int closeCount;

        CloseCountingFunction() {
            super(ColumnType.TIMESTAMP);
        }

        @Override
        public void close() {
            closeCount++;
        }

        @Override
        public long getTimestamp(Record rec) {
            return 0;
        }

        @Override
        public boolean isRuntimeConstant() {
            return true;
        }
    }

    /**
     * Exposes the protected {@link RuntimeIntervalModelBuilder#copyFunctionPositions()}
     * accessor so the test can assert on the sparse positions list without reflection.
     */
    private static class PositionsExposingBuilder extends RuntimeIntervalModelBuilder {
        IntList functionPositionsCopy() {
            return copyFunctionPositions();
        }
    }

    /**
     * Hands out the functions of the bounds of a predicate in turn; nothing else of the source runs for a BETWEEN over
     * the designated timestamp itself.
     */
    private static class FunctionsBoundSource implements IntervalBoundSource {
        private final Function[] functions;
        private int nextFunction;

        private FunctionsBoundSource(Function[] functions) {
            this.functions = functions;
        }

        @Override
        public Function instantiate(BoundExpression expression, OutputSchema input, SqlExecutionContext executionContext) {
            return functions[nextFunction++];
        }

        @Override
        public Function instantiateTimestampCursor(CursorExpression cursor, OutputSchema input, SqlExecutionContext executionContext) {
            throw new UnsupportedOperationException();
        }

        @Override
        public int invertMonotonic(BoundExpression operand, Function head, Interval io) {
            throw new UnsupportedOperationException();
        }

        @Override
        public int monotonicColumnId(BoundExpression operand, Function head) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Function newMonotonicInverter(Function head, Function lo, short loAdjustment, long loValue, Function hi, short hiAdjustment,
                                             long hiValue, boolean isBetween, boolean isNullBoundMatching, TimestampDriver timestampDriver) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Function parkDeclinedBound(BoundExpression bound, OutputSchema input, Function function) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void publishScalarBound(BoundExpression bound, OutputSchema input, Function function) {
            throw new UnsupportedOperationException();
        }
    }

    private static class ThrowingCloseCursorFunction extends CloseCountingCursorFunction {
        private final RuntimeException failure;

        private ThrowingCloseCursorFunction(String message) {
            failure = new RuntimeException(message);
        }

        @Override
        public void close() {
            super.close();
            throw failure;
        }
    }

    private static class ThrowingCloseFunction extends CloseCountingFunction {
        private final RuntimeException failure;

        private ThrowingCloseFunction(String message) {
            failure = new RuntimeException(message);
        }

        @Override
        public void close() {
            super.close();
            throw failure;
        }
    }

    private static class ThrowingTypeFunction extends IndexedParameterLinkFunction {
        private final RuntimeException closeFailure = new RuntimeException("close");
        private final int throwOnTypeCall;
        private final RuntimeException typeFailure = new RuntimeException("type");
        private int closeCount;
        private int typeCallCount;

        private ThrowingTypeFunction(int throwOnTypeCall) {
            super(0, ColumnType.TIMESTAMP, 0);
            this.throwOnTypeCall = throwOnTypeCall;
        }

        @Override
        public void close() {
            closeCount++;
            throw closeFailure;
        }

        @Override
        public int getType() {
            if (++typeCallCount == throwOnTypeCall) {
                throw typeFailure;
            }
            return ColumnType.TIMESTAMP;
        }
    }

    /**
     * Simulates an allocation failure at the single fallible point of a BETWEEN append: the
     * up-front capacity reservation that precedes every list mutation and ownership transfer.
     */
    private static class ReservationFailingBuilder extends RuntimeIntervalModelBuilder {
        boolean failNextReservation;
        int lastReservedIntervalCount = -1;
        private final RuntimeException reservationFailure = new RuntimeException("injected allocation failure");

        int dynamicRangeSize() {
            return copyDynamicRangeList().size();
        }

        @Override
        protected void reserveEncodedIntervals(int intervalCount, int cursorFunctionCount) {
            lastReservedIntervalCount = intervalCount;
            if (failNextReservation) {
                failNextReservation = false;
                throw reservationFailure;
            }
            super.reserveEncodedIntervals(intervalCount, cursorFunctionCount);
        }

        LongList staticIntervals() {
            return copyStaticIntervals();
        }

        int staticIntervalsSize() {
            return copyStaticIntervals().size();
        }
    }
}
