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
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.EmptyTableRecordCursorFactory;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.griffin.engine.functions.StrFunction;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.engine.functions.bind.IndexedParameterLinkFunction;
import io.questdb.griffin.model.IntervalOperation;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.griffin.model.IntrinsicModel;
import io.questdb.griffin.model.RuntimeIntervalModel;
import io.questdb.griffin.model.RuntimeIntervalModelBuilder;
import io.questdb.griffin.model.RuntimeIntrinsicIntervalModel;
import io.questdb.griffin.model.TimestampMonotonicInverter;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.datetime.NanosecondClock;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.datetime.nanotime.Nanos;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

/**
 * Function-ownership tests for {@link RuntimeIntervalModelBuilder}. Every Function handed to the
 * builder must end up closed exactly once: either by the {@link RuntimeIntrinsicIntervalModel}
 * that {@link RuntimeIntervalModelBuilder#build()} transfers ownership to, or by the builder
 * itself on rollback/no-op paths that never adopt the function.
 */
public class RuntimeIntervalModelBuilderTest extends AbstractCairoTest {

    @Test
    public void testBetweenDynamicAdoptionIsAtomicUnderAllocationFailure() {
        // Injects an allocation failure into the capacity reservation of a dynamic/dynamic
        // BETWEEN and emulates the WhereClauseParser error handling: the catch in
        // translateBetweenToTimestampModel frees the incoming endpoint, the finally in
        // analyzeBetween0 rolls back the pending endpoint via clearBetweenParsing(). Every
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
            // WhereClauseParser.translateBetweenToTimestampModel catch: frees the incoming func
            Misc.free(hi);
        }
        // WhereClauseParser.analyzeBetween0 finally: rollback of the pending endpoint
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
            builder.setBetweenBoundary(Numbers.LONG_NULL);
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
        builder.setBetweenBoundary(Numbers.LONG_NULL);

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
        builder.setBetweenBoundary(Numbers.LONG_NULL);
        builder.clearBetweenParsing();
        Assert.assertEquals(1, lo.closeCount);

        builder = newBuilder();
        builder.setBetweenNegated(true);
        lo = new CloseCountingFunction();
        builder.setBetweenBoundary(lo, 0);
        builder.setBetweenBoundary(Numbers.LONG_NULL);
        builder.clearBetweenParsing();
        Assert.assertEquals(1, lo.closeCount);

        // constant NULL first, dynamic endpoint second
        builder = newBuilder();
        lo = new CloseCountingFunction();
        builder.setBetweenBoundary(Numbers.LONG_NULL);
        builder.setBetweenBoundary(lo, 0);
        builder.clearBetweenParsing();
        Assert.assertEquals(1, lo.closeCount);
    }

    @Test
    public void testBetweenRollbackClosesPendingFunction() {
        // WhereClauseParser stores the first dynamic BETWEEN endpoint in the builder and rolls
        // back via clearBetweenParsing() when the second endpoint cannot become an intrinsic.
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
        // (WhereClauseParser frees it in its catch) and must not adopt it into the builder,
        // otherwise the parser catch and the builder rollback double-close it.
        ReservationFailingBuilder builder = newFailingBuilder();
        CloseCountingFunction hi = new CloseCountingFunction();
        builder.setBetweenBoundary(1_000_000L);
        builder.failNextReservation = true;
        try {
            builder.setBetweenBoundary(hi, 0);
            Assert.fail("injected failure expected");
        } catch (RuntimeException e) {
            Assert.assertFalse(builder.isBetweenBoundaryFunctionConsumed());
            // WhereClauseParser.translateBetweenToTimestampModel catch: frees the incoming func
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
            builder.setBetweenBoundary(2_000_000L);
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
        CursorPositionsExposingBuilder builder = newCursorPositionsExposingBuilder();
        builder.intersectRuntimeTimestamp(new CloseCountingFunction(), 11);
        builder.intersectRuntimeTimestamp(new CloseCountingCursorFunction(), 22);

        IntList positions = builder.cursorFunctionPositionsCopy();
        Assert.assertNotNull(positions);
        Assert.assertEquals(1, positions.size());
        Assert.assertEquals(22, positions.getQuick(0));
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
            builder.unionIntervals(intervals, 0, intervals.length(), 0, false);
            Assert.fail("injected reservation failure expected");
        } catch (RuntimeException e) {
            Assert.assertSame(builder.reservationFailure, e);
        }
        Assert.assertEquals(dynamicSize, builder.dynamicRangeSize());
        Assert.assertEquals(staticSize, builder.staticIntervalsSize());
        Assert.assertEquals(0, adopted.closeCount);

        builder.unionIntervals(intervals, 0, intervals.length(), 0, false);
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
        builder.intersectIntervals(intervals, 0, intervals.length(), 0, false);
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
            builder.unionIntervals(intervals, 0, intervals.length(), 0, false);
            Assert.fail("injected reservation failure expected");
        } catch (RuntimeException e) {
            Assert.assertSame(builder.reservationFailure, e);
        }
        // the reservation requests one slot per resolved interval
        Assert.assertEquals(23, builder.lastReservedIntervalCount);
        Assert.assertEquals(dynamicSize, builder.dynamicRangeSize());
        Assert.assertEquals(staticSize, builder.staticIntervalsSize());
        Assert.assertEquals(0, adopted.closeCount);

        builder.unionIntervals(intervals, 0, intervals.length(), 0, false);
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
        // "no cursor bounds" sentinel RuntimeIntervalModel.getCursorFunctionPosition() handles,
        // and returning it avoids one dead object per interval-model compilation.
        CursorPositionsExposingBuilder builder = newCursorPositionsExposingBuilder();
        for (int i = 0; i < 32; i++) {
            builder.intersectRuntimeTimestamp(new CloseCountingFunction(), i);
        }

        Assert.assertNull(builder.cursorFunctionPositionsCopy());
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
            builder.unionIntervals(intervals, 0, intervals.length(), 0, false);
            Assert.fail("injected reservation failure expected");
        } catch (RuntimeException e) {
            Assert.assertSame(builder.reservationFailure, e);
        }
        Assert.assertEquals(dynamicSize, builder.dynamicRangeSize());
        Assert.assertEquals(staticSize, builder.staticIntervalsSize());
        Assert.assertEquals(0, adopted.closeCount);

        builder.unionIntervals(intervals, 0, intervals.length(), 0, false);
        Assert.assertEquals(dynamicSize + 2, builder.dynamicRangeSize());
        Assert.assertEquals(staticSize + 8, builder.staticIntervalsSize());
        RuntimeIntrinsicIntervalModel model = builder.build();
        builder.clear();
        Misc.free(model);
        Assert.assertEquals(1, adopted.closeCount);
    }

    @Test
    public void testDynamicParsedEmptyIntersectionEmptiesModel() throws Exception {
        // A tick expression that selects nothing empties the intersection, whatever the dynamic
        // interval before it resolves to, and the model frees that interval's function
        ReservationFailingBuilder builder = newFailingBuilder();
        CloseCountingFunction adopted = new CloseCountingFunction();
        builder.intersectRuntimeTimestamp(adopted, 11);
        final String intervals = "2024-01-02#Mon";
        builder.intersectIntervals(intervals, 0, intervals.length(), 0, false);
        Assert.assertTrue(builder.isEmptySet());
        Assert.assertEquals(0, builder.dynamicRangeSize());
        Assert.assertEquals(1, adopted.closeCount);
        builder.clear();
        Assert.assertEquals(1, adopted.closeCount);
    }

    @Test
    public void testDynamicParsedIntersectionReservationFailureIsAtomic() throws Exception {
        ReservationFailingBuilder builder = newFailingBuilder();
        CloseCountingFunction adopted = new CloseCountingFunction();
        builder.intersectRuntimeTimestamp(adopted, 11);
        final int dynamicSize = builder.dynamicRangeSize();
        final int staticSize = builder.staticIntervalsSize();
        builder.failNextReservation = true;

        final String intervals = "2018-01-[10,15]T10:30;1h";
        try {
            builder.intersectIntervals(intervals, 0, intervals.length(), 0, false);
            Assert.fail("injected reservation failure expected");
        } catch (RuntimeException e) {
            Assert.assertSame(builder.reservationFailure, e);
        }
        Assert.assertEquals(dynamicSize, builder.dynamicRangeSize());
        Assert.assertEquals(staticSize, builder.staticIntervalsSize());
        Assert.assertEquals(0, adopted.closeCount);

        // the two intervals go in as one set
        builder.intersectIntervals(intervals, 0, intervals.length(), 0, false);
        Assert.assertEquals(dynamicSize + 2, builder.dynamicRangeSize());
        Assert.assertEquals(staticSize + 8, builder.staticIntervalsSize());
        RuntimeIntrinsicIntervalModel model = builder.build();
        builder.clear();
        Misc.free(model);
        Assert.assertEquals(1, adopted.closeCount);
    }

    @Test
    public void testDynamicParsedSubtractionReservationFailureIsAtomic() throws Exception {
        ReservationFailingBuilder builder = newFailingBuilder();
        CloseCountingFunction adopted = new CloseCountingFunction();
        builder.intersectRuntimeTimestamp(adopted, 11);
        final int dynamicSize = builder.dynamicRangeSize();
        final int staticSize = builder.staticIntervalsSize();
        builder.failNextReservation = true;

        final String intervals = "2018-01-[10,15]T10:30;1h";
        try {
            builder.subtractIntervals(intervals, 0, intervals.length(), 0, false);
            Assert.fail("injected reservation failure expected");
        } catch (RuntimeException e) {
            Assert.assertSame(builder.reservationFailure, e);
        }
        Assert.assertEquals(dynamicSize, builder.dynamicRangeSize());
        Assert.assertEquals(staticSize, builder.staticIntervalsSize());
        Assert.assertEquals(0, adopted.closeCount);

        // the complement of the two intervals is three intervals, which go in as one set
        builder.subtractIntervals(intervals, 0, intervals.length(), 0, false);
        Assert.assertEquals(dynamicSize + 3, builder.dynamicRangeSize());
        Assert.assertEquals(staticSize + 12, builder.staticIntervalsSize());
        RuntimeIntrinsicIntervalModel model = builder.build();
        builder.clear();
        Misc.free(model);
        Assert.assertEquals(1, adopted.closeCount);
    }

    @Test
    public void testDynamicTimestampLiteralReservationFailureIsAtomic() throws Exception {
        ReservationFailingBuilder builder = newFailingBuilder();
        CloseCountingFunction adopted = new CloseCountingFunction();
        builder.intersectRuntimeTimestamp(adopted, 11);
        final int dynamicSize = builder.dynamicRangeSize();
        final int staticSize = builder.staticIntervalsSize();
        final String timestamp = "1970-01-01T00:00:00.000000Z";
        builder.failNextReservation = true;

        try {
            builder.intersectTimestamp(timestamp, 0, timestamp.length(), 0);
            Assert.fail("injected reservation failure expected");
        } catch (RuntimeException e) {
            Assert.assertSame(builder.reservationFailure, e);
        }
        Assert.assertEquals(dynamicSize, builder.dynamicRangeSize());
        Assert.assertEquals(staticSize, builder.staticIntervalsSize());
        Assert.assertEquals(0, adopted.closeCount);

        builder.intersectTimestamp(timestamp, 0, timestamp.length(), 0);
        Assert.assertEquals(dynamicSize + 1, builder.dynamicRangeSize());
        Assert.assertEquals(staticSize + 4, builder.staticIntervalsSize());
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
            builder.setBetweenBoundary(1_000_000L);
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
        builder.setBetweenBoundary(1_000_000L);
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
        builder.setBetweenBoundary(1_000_000L);
        builder.clearBetweenParsing();
        Assert.assertEquals(1, lo.closeCount);

        // constant + dynamic
        builder = newBuilder();
        builder.intersectEmpty();
        hi = new CloseCountingFunction();
        builder.setBetweenBoundary(1_000_000L);
        builder.setBetweenBoundary(hi, 0);
        builder.clearBetweenParsing();
        Assert.assertEquals(1, hi.closeCount);
    }

    @Test
    public void testEmptySetConsumesIncomingFunctions() {
        // WhereClauseParser traverses AND predicates right-to-left, so `ts = NULL::TIMESTAMP` can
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
        builder.intersectRuntimeIntervals(f, 0, false);
        Assert.assertEquals(1, f.closeCount);

        f = new CloseCountingFunction();
        builder.intersectRuntimeTimestamp(f, 0);
        Assert.assertEquals(1, f.closeCount);

        f = new CloseCountingFunction();
        builder.subtractEquals(f, 0);
        Assert.assertEquals(1, f.closeCount);

        f = new CloseCountingFunction();
        builder.subtractRuntimeIntervals(f, 0, false);
        Assert.assertEquals(1, f.closeCount);

        // The union of the empty set with a runtime timestamp is that timestamp, so the model
        // adopts the function instead
        f = new CloseCountingFunction();
        builder.unionRuntimeTimestamp(f, 0);
        Assert.assertFalse(builder.isEmptySet());
        Assert.assertEquals(0, f.closeCount);
        builder.freeAndClear();
        Assert.assertEquals(1, f.closeCount);
    }

    @Test
    public void testEmptySetUnionAddsIntervals() throws Exception {
        // An OR seeds its union with an intersection, which empties the model when the first
        // branch selects nothing. The union of the empty set with the other branches is those
        // branches.
        assertMemoryLeak(() -> {
            final RuntimeIntervalModelBuilder builder = newBuilder();
            builder.intersectEmpty();
            builder.union(10, 20);
            Assert.assertFalse(builder.isEmptySet());
            try (RuntimeIntrinsicIntervalModel model = builder.build()) {
                final LongList intervals = model.calculateIntervals(sqlExecutionContext);
                Assert.assertEquals(2, intervals.size());
                Assert.assertEquals(10, intervals.getQuick(0));
                Assert.assertEquals(20, intervals.getQuick(1));
            }
            builder.clear();

            final RuntimeIntervalModelBuilder tickBuilder = newConfiguredBuilder();
            final String nothing = "2024-01-02#Mon";
            tickBuilder.intersectIntervals(nothing, 0, nothing.length(), 0, false);
            Assert.assertTrue(tickBuilder.isEmptySet());
            final String day = "2024-01-03";
            tickBuilder.unionIntervals(day, 0, day.length(), 0, false);
            try (RuntimeIntrinsicIntervalModel model = tickBuilder.build()) {
                final LongList intervals = model.calculateIntervals(sqlExecutionContext);
                Assert.assertEquals(2, intervals.size());
                Assert.assertEquals(MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z"), intervals.getQuick(0));
                Assert.assertEquals(MicrosFormatUtils.parseTimestamp("2024-01-03T23:59:59.999999Z"), intervals.getQuick(1));
            }
            tickBuilder.clear();
        });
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
                ColumnType.getTimestampDriver(ColumnType.TIMESTAMP)
        ));
        Assert.assertEquals(1, head.closeCount);
        Assert.assertEquals(1, lo.closeCount);
        Assert.assertEquals(1, hi.closeCount);
    }

    @Test
    public void testEmptySetRejectsDisallowedDateVariables() throws Exception {
        assertMemoryLeak(() -> {
            final RuntimeIntervalModelBuilder builder = new RuntimeIntervalModelBuilder();
            try {
                final String dateVar = "$now";
                final String staticDate = "2024-01-01";
                final String malformed = "[$today,garbage]T[09:00,10:00]";
                for (int operation = 0; operation < 2; operation++) {
                    // Disallowed date-variable literal on an already-empty builder must still
                    // reject for both materialized view and live view compiles.
                    for (boolean isLiveView : new boolean[]{false, true}) {
                        builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration, true, false, isLiveView);
                        builder.intersectEmpty();
                        final String expected = "non-deterministic function cannot be used in "
                                + (isLiveView ? "live view: $now" : "materialized view: $now");
                        assertTickExprRejected(builder, operation, dateVar, sqlExecutionContext, expected);
                        Assert.assertTrue(builder.isEmptySet());
                        builder.clear();

                        // Validation errors still fire before the non-determinism rejection.
                        builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration, true, false, isLiveView);
                        builder.intersectEmpty();
                        assertTickExprRejected(builder, operation, malformed, sqlExecutionContext, "Invalid date: garbage");
                        Assert.assertTrue(builder.isEmptySet());
                        builder.clear();
                    }

                    // Static literals, expiry policies, and normal queries remain empty-set no-ops.
                    builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration, true, false, false);
                    builder.intersectEmpty();
                    addTickExpr(builder, operation, staticDate, sqlExecutionContext);
                    Assert.assertTrue(builder.isEmptySet());
                    builder.clear();

                    builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration, true, false, false);
                    builder.intersectEmpty();
                    if (operation == 0) {
                        builder.intersectIntervals(dateVar, 0, dateVar.length(), 42, true, sqlExecutionContext);
                    } else {
                        builder.subtractIntervals(dateVar, 0, dateVar.length(), 42, true, sqlExecutionContext);
                    }
                    Assert.assertTrue(builder.isEmptySet());
                    builder.clear();

                    builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration, true, true, false);
                    builder.intersectEmpty();
                    addTickExpr(builder, operation, dateVar, sqlExecutionContext);
                    Assert.assertTrue(builder.isEmptySet());
                    builder.clear();

                    // Expiry policies also bypass the non-determinism rejection on non-empty builders.
                    builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration, true, false, false);
                    if (operation == 0) {
                        builder.intersectIntervals(dateVar, 0, dateVar.length(), 42, true, sqlExecutionContext);
                    } else {
                        builder.subtractIntervals(dateVar, 0, dateVar.length(), 42, true, sqlExecutionContext);
                    }
                    try (RuntimeIntrinsicIntervalModel model = builder.build()) {
                        Assert.assertFalse(model.isStatic());
                    }
                    builder.clear();
                }
            } finally {
                builder.clear();
            }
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
        builder.setBetweenBoundary(1_000_000L);
        builder.freeAndClear();
        Assert.assertEquals(1, lo.closeCount);
    }

    @Test
    public void testIntersectRuntimeIntervalsExpiryPolicy() throws Exception {
        final long now0800 = MicrosFormatUtils.parseTimestamp("2024-01-02T08:00:00.000000Z");
        final long now1200 = MicrosFormatUtils.parseTimestamp("2024-01-02T12:00:00.000000Z");
        final long lo0930 = MicrosFormatUtils.parseTimestamp("2024-01-02T09:30:00.000000Z");
        assertMemoryLeak(() -> {
            final String[][] invalidCases = {
                    {"$today + 570m..$now", "Invalid date range: start is after end"},
                    {"not a tick 2024", "Invalid date: not a tick 2024"},
                    {"[$today - 1024d..$today]T09:00", "Date range expansion produces too many intervals (max 1024)"}
            };
            try {
                for (String[] c : invalidCases) {
                    final String expr = c[0];
                    final String expectedError = c[1];

                    // With isExpiryPolicy = true, reversed/unparseable/over-cap evaluate to empty.
                    setCurrentMicros(now0800);
                    sqlExecutionContext.initNow();
                    final IntrinsicModel policyModel = new IntrinsicModel();
                    policyModel.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
                    policyModel.intersectRuntimeIntervals(new RuntimeStrFunction(expr), 77, true);
                    try (RuntimeIntrinsicIntervalModel built = policyModel.buildIntervalModel()) {
                        Assert.assertEquals(expr, 0, built.calculateIntervals(sqlExecutionContext).size());
                    }
                    policyModel.clear();

                    // With isExpiryPolicy = false, the same expressions fail at functionPosition.
                    final IntrinsicModel readerModel = new IntrinsicModel();
                    readerModel.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
                    readerModel.intersectRuntimeIntervals(new RuntimeStrFunction(expr), 77, false);
                    try (RuntimeIntrinsicIntervalModel built = readerModel.buildIntervalModel()) {
                        try {
                            built.calculateIntervals(sqlExecutionContext);
                            Assert.fail("expected failure for: " + expr);
                        } catch (SqlException e) {
                            TestUtils.assertEquals(expr, expectedError, e.getFlyweightMessage());
                            Assert.assertEquals(expr, 77, e.getPosition());
                        }
                    }
                    readerModel.clear();
                }

                // A valid range with isExpiryPolicy = true still intersects to exact bounds, and
                // re-evaluation of the same model at 08:00 yields empty.
                final IntrinsicModel cachedModel = new IntrinsicModel();
                cachedModel.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
                cachedModel.intersectRuntimeIntervals(new RuntimeStrFunction("$today + 570m..$now"), 77, true);
                try (RuntimeIntrinsicIntervalModel built = cachedModel.buildIntervalModel()) {
                    setCurrentMicros(now1200);
                    sqlExecutionContext.initNow();
                    LongList intervals = built.calculateIntervals(sqlExecutionContext);
                    Assert.assertEquals(2, intervals.size());
                    Assert.assertEquals(lo0930, intervals.getQuick(0));
                    Assert.assertEquals(now1200, intervals.getQuick(1));

                    setCurrentMicros(now0800);
                    sqlExecutionContext.initNow();
                    Assert.assertEquals(0, built.calculateIntervals(sqlExecutionContext).size());
                }
                cachedModel.clear();

                // Multi-conjunct: reversed dynamic policy interval followed by static or subtract
                // interval keeps the accumulated result empty.
                setCurrentMicros(now0800);
                sqlExecutionContext.initNow();
                final IntrinsicModel multiModel = new IntrinsicModel();
                multiModel.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
                multiModel.intersectRuntimeIntervals(new RuntimeStrFunction("$today + 570m..$now"), 77, true);
                multiModel.intersectIntervals("2024-01-02", 0, "2024-01-02".length(), 90, true, sqlExecutionContext);
                multiModel.subtractRuntimeIntervals(new RuntimeStrFunction("not a tick 2024"), 100, true);
                try (RuntimeIntrinsicIntervalModel built = multiModel.buildIntervalModel()) {
                    Assert.assertEquals(0, built.calculateIntervals(sqlExecutionContext).size());
                }
                multiModel.clear();

                // Intersecting into an already-empty IntrinsicModel frees the function and keeps FALSE.
                final IntrinsicModel emptyModel = new IntrinsicModel();
                emptyModel.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
                emptyModel.intersectEmpty();
                final CloseCountingFunction closedFn = new CloseCountingFunction();
                emptyModel.intersectRuntimeIntervals(closedFn, 55, true);
                Assert.assertEquals(1, closedFn.closeCount);
                Assert.assertEquals(IntrinsicModel.FALSE, emptyModel.intrinsicValue);
                emptyModel.clear();

                // Allocation failure frees the incoming function and leaves the builder clean.
                final ReservationFailingBuilder failing = newFailingBuilder();
                final CloseCountingCursorFunction cursorFn = new CloseCountingCursorFunction();
                failing.failNextReservation = true;
                try {
                    failing.intersectRuntimeIntervals(cursorFn, 55, true);
                    Assert.fail("injected reservation failure expected");
                } catch (RuntimeException e) {
                    Assert.assertSame(failing.reservationFailure, e);
                }
                Assert.assertEquals(1, cursorFn.closeCount);
                Assert.assertFalse(failing.hasIntervalFilters());
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testMergeWithAddMethodIntersectsAfterDynamicUnion() throws Exception {
        assertMemoryLeak(() -> {
            final IntrinsicModel destination = new IntrinsicModel();
            destination.of(ColumnType.TIMESTAMP, PartitionBy.DAY, engine.getConfiguration());
            destination.intersectIntervals(10, 10);
            destination.unionRuntimeTimestamp(new CloseCountingFunction(), 0);

            final IntrinsicModel source = new IntrinsicModel();
            source.of(ColumnType.TIMESTAMP, PartitionBy.DAY, engine.getConfiguration());
            source.intersectIntervals(20, 30);
            source.unionIntervals(50, 60);
            destination.mergeIntervalModelWithAddMethod(
                    source,
                    ColumnType.getTimestampDriver(ColumnType.TIMESTAMP).getAddMethod('h'),
                    0,
                    true,
                    0L,
                    ColumnType.getTimestampDriver(ColumnType.TIMESTAMP).getMaxDesignatedTimestamp()
            );

            try (RuntimeIntrinsicIntervalModel model = destination.buildIntervalModel()) {
                destination.clear();
                source.clear();
                Assert.assertEquals(0, model.calculateIntervals(sqlExecutionContext).size());
            }
        });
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
    public void testTickExprValidatedOnlyForUserSql() throws Exception {
        // The builder validates a tick expression with a date variable as the SQL of a user compiles,
        // and does not as the engine compiles SQL on its own, which the user's statement validated
        // already, and which must not fail on a "now" that has moved on since
        setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T03:00:00.000000Z"));
        final String malformed = "[$today,garbage]T[09:00,10:00]";
        final String overLimit = "[$today..$today + 2000d]T09:00";
        final String inverted = "$today + 570m..$now";
        final RuntimeIntervalModelBuilder builder = new RuntimeIntervalModelBuilder();
        try {
            for (int operation = 0; operation < 3; operation++) {
                builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration, true);
                assertTickExprRejected(builder, operation, malformed, "Invalid date: garbage");
                builder.clear();
                builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration, true);
                assertTickExprRejected(builder, operation, overLimit, "Date range expansion produces too many intervals (max 1024)");
                builder.clear();
                // whether a range starts after it ends depends on the time the query runs
                builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration, true);
                addTickExpr(builder, operation, inverted);
                try (RuntimeIntrinsicIntervalModel model = builder.build()) {
                    Assert.assertFalse(model.isStatic());
                }
                builder.clear();
                // engine SQL compiles all of them
                for (String expression : new String[]{malformed, overLimit, inverted}) {
                    builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration, false);
                    addTickExpr(builder, operation, expression);
                    try (RuntimeIntrinsicIntervalModel model = builder.build()) {
                        Assert.assertFalse(expression, model.isStatic());
                    }
                    builder.clear();
                }
            }
        } finally {
            builder.clear();
            setCurrentMicros(-1);
        }
    }

    @Test
    public void testTickExprValidationUsesContextAndConfigClock() throws Exception {
        // Compile-time validation reads the execution context's clock (or the configuration clock
        // when no context is passed), never the singleton timestamp driver's host wall clock.
        assertMemoryLeak(() -> {
            final long tuesdayMicros = MicrosFormatUtils.parseTimestamp("2026-06-16T23:59:59.000000Z");
            final long wednesdayMicros = MicrosFormatUtils.parseTimestamp("2026-06-17T00:00:00.000000Z");
            final long validNanoClock = NanosTimestampDriver.INSTANCE.parseFloorLiteral("2020-01-01T00:00:00.000000000Z");
            final long overflowNanoClock = NanosTimestampDriver.INSTANCE.parseFloorLiteral("2026-01-01T00:00:00.000000000Z");
            final String wednesdayBoundary = "[$today..$today + 7168d]#WED";
            final String nanoYearBoundary = "$today + 240y";
            final String limitError = "Date range expansion produces too many intervals (max 1024)";
            final String nanoRangeError = "Date expression timestamp is outside valid TIMESTAMP_NS range";

            final RuntimeIntervalModelBuilder builder = new RuntimeIntervalModelBuilder();
            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)) {
                ctx.with(securityContext, bindVariableService, null);

                // 1. Fixed execution context clock wins over driver clock (TIMESTAMP micro and TIMESTAMP_NS nano).
                for (int operation = 0; operation < 3; operation++) {
                    setCurrentMicros(wednesdayMicros);
                    ctx.setNowAndFixClock(tuesdayMicros, ColumnType.TIMESTAMP_MICRO);
                    builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration, true);
                    addTickExpr(builder, operation, wednesdayBoundary, ctx);
                    try (RuntimeIntrinsicIntervalModel model = builder.build()) {
                        Assert.assertFalse(model.isStatic());
                    }
                    builder.clear();

                    setCurrentMicros(tuesdayMicros);
                    ctx.setNowAndFixClock(wednesdayMicros, ColumnType.TIMESTAMP_MICRO);
                    builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration, true);
                    assertTickExprRejected(builder, operation, wednesdayBoundary, ctx, limitError);
                    builder.clear();

                    setCurrentMicros(overflowNanoClock / Nanos.MICRO_NANOS);
                    ctx.setNowAndFixClock(validNanoClock, ColumnType.TIMESTAMP_NANO);
                    builder.of(ColumnType.TIMESTAMP_NANO, PartitionBy.DAY, configuration, true);
                    addTickExpr(builder, operation, nanoYearBoundary, ctx);
                    try (RuntimeIntrinsicIntervalModel model = builder.build()) {
                        Assert.assertFalse(model.isStatic());
                    }
                    builder.clear();

                    setCurrentMicros(validNanoClock / Nanos.MICRO_NANOS);
                    ctx.setNowAndFixClock(overflowNanoClock, ColumnType.TIMESTAMP_NANO);
                    builder.of(ColumnType.TIMESTAMP_NANO, PartitionBy.DAY, configuration, true);
                    assertTickExprRejected(builder, operation, nanoYearBoundary, ctx, nanoRangeError);
                    builder.clear();
                }

                // 2. Null execution context falls back to CairoConfiguration's clock, ignoring driver ticks.
                final CairoConfiguration validConfig = configWithFixedClocks(tuesdayMicros, validNanoClock);
                final CairoConfiguration invalidConfig = configWithFixedClocks(wednesdayMicros, overflowNanoClock);
                for (int operation = 0; operation < 3; operation++) {
                    ((MicrosTimestampDriver) MicrosTimestampDriver.INSTANCE).setTicker(() -> wednesdayMicros);
                    ((NanosTimestampDriver) NanosTimestampDriver.INSTANCE).setTicker(() -> overflowNanoClock);

                    builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, validConfig, true);
                    addTickExpr(builder, operation, wednesdayBoundary, null);
                    try (RuntimeIntrinsicIntervalModel model = builder.build()) {
                        Assert.assertFalse(model.isStatic());
                    }
                    builder.clear();

                    builder.of(ColumnType.TIMESTAMP_NANO, PartitionBy.DAY, validConfig, true);
                    addTickExpr(builder, operation, nanoYearBoundary, null);
                    try (RuntimeIntrinsicIntervalModel model = builder.build()) {
                        Assert.assertFalse(model.isStatic());
                    }
                    builder.clear();

                    ((MicrosTimestampDriver) MicrosTimestampDriver.INSTANCE).setTicker(() -> tuesdayMicros);
                    ((NanosTimestampDriver) NanosTimestampDriver.INSTANCE).setTicker(() -> validNanoClock);

                    builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, invalidConfig, true);
                    assertTickExprRejected(builder, operation, wednesdayBoundary, null, limitError);
                    builder.clear();

                    builder.of(ColumnType.TIMESTAMP_NANO, PartitionBy.DAY, invalidConfig, true);
                    assertTickExprRejected(builder, operation, nanoYearBoundary, null, nanoRangeError);
                    builder.clear();
                }
            } finally {
                builder.clear();
                ((MicrosTimestampDriver) MicrosTimestampDriver.INSTANCE).setTicker(testMicrosClock);
                ((NanosTimestampDriver) NanosTimestampDriver.INSTANCE).setTicker(testNanoClock);
                setCurrentMicros(-1);
            }
        });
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
            switch (operation) {
                case IntervalOperation.INTERSECT ->
                        builder.intersectIntervals(intervals, 0, intervals.length(), 0, false);
                case IntervalOperation.SUBTRACT ->
                        builder.subtractIntervals(intervals, 0, intervals.length(), 0, false);
                default -> builder.unionIntervals(intervals, 0, intervals.length(), 0, false);
            }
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
    public void testWindowJoinMergeIgnoresDynamicMasterIntervals() throws Exception {
        final IntrinsicModel master = new IntrinsicModel();
        master.of(ColumnType.TIMESTAMP, PartitionBy.DAY, null);
        master.intersectIntervals(10, 20);
        final CloseCountingFunction dynamicUnion = new CloseCountingFunction();
        master.unionRuntimeTimestamp(dynamicUnion, 0);
        try (RuntimeIntrinsicIntervalModel masterModel = master.buildIntervalModel()) {
            final RuntimeIntervalModelBuilder slaveBuilder = newBuilder();
            slaveBuilder.intersect(0, 100);
            slaveBuilder.merge((RuntimeIntervalModel) masterModel, 0, 0);
            try (RuntimeIntrinsicIntervalModel slaveModel = slaveBuilder.build()) {
                final LongList intervals = ((RuntimeIntervalModel) slaveModel).getStaticIntervals();
                Assert.assertEquals(2, intervals.size());
                Assert.assertEquals(0, intervals.getQuick(0));
                Assert.assertEquals(100, intervals.getQuick(1));
            }
            slaveBuilder.clear();
        }
        master.clear();
        Assert.assertEquals(1, dynamicUnion.closeCount);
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

    private static void addTickExpr(RuntimeIntervalModelBuilder builder, int operation, String expression) throws SqlException {
        switch (operation) {
            case 0 -> builder.intersectIntervals(expression, 0, expression.length(), 42, false);
            case 1 -> builder.subtractIntervals(expression, 0, expression.length(), 42, false);
            default -> builder.unionIntervals(expression, 0, expression.length(), 42, false);
        }
    }

    private static void addTickExpr(
            RuntimeIntervalModelBuilder builder,
            int operation,
            String expression,
            @Nullable SqlExecutionContext executionContext
    ) throws SqlException {
        if (executionContext == null) {
            addTickExpr(builder, operation, expression);
            return;
        }
        switch (operation) {
            case 0 -> builder.intersectIntervals(expression, 0, expression.length(), 42, false, executionContext);
            case 1 -> builder.subtractIntervals(expression, 0, expression.length(), 42, false, executionContext);
            default -> builder.unionIntervals(expression, 0, expression.length(), 42, false, executionContext);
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

    private static void assertTickExprRejected(RuntimeIntervalModelBuilder builder, int operation, String expression, String expectedError) {
        assertTickExprRejected(builder, operation, expression, null, expectedError);
    }

    private static void assertTickExprRejected(
            RuntimeIntervalModelBuilder builder,
            int operation,
            String expression,
            @Nullable SqlExecutionContext executionContext,
            String expectedError
    ) {
        try {
            addTickExpr(builder, operation, expression, executionContext);
            Assert.fail("compiled: " + expression);
        } catch (SqlException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), expectedError);
            Assert.assertEquals(42, e.getPosition());
        }
    }

    private static CairoConfiguration configWithFixedClocks(long micros, long nanos) {
        return new DefaultCairoConfiguration(".") {
            @Override
            public MicrosecondClock getMicrosecondClock() {
                return () -> micros;
            }

            @Override
            public NanosecondClock getNanosecondClock() {
                return () -> nanos;
            }
        };
    }

    private static BuildFailingBuilder newBuildFailingBuilder() {
        BuildFailingBuilder builder = new BuildFailingBuilder();
        builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, null);
        return builder;
    }

    private static RuntimeIntervalModelBuilder newBuilder() {
        RuntimeIntervalModelBuilder builder = new RuntimeIntervalModelBuilder();
        builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, null);
        return builder;
    }

    private static RuntimeIntervalModelBuilder newConfiguredBuilder() {
        // parsing a tick expression needs a configuration
        RuntimeIntervalModelBuilder builder = new RuntimeIntervalModelBuilder();
        builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, new DefaultCairoConfiguration("."));
        return builder;
    }

    private static CursorPositionsExposingBuilder newCursorPositionsExposingBuilder() {
        CursorPositionsExposingBuilder builder = new CursorPositionsExposingBuilder();
        builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, null);
        return builder;
    }

    private static ReservationFailingBuilder newFailingBuilder() {
        ReservationFailingBuilder builder = new ReservationFailingBuilder();
        builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, new DefaultCairoConfiguration("."));
        return builder;
    }

    private static class BuildFailingBuilder extends RuntimeIntervalModelBuilder {
        BuildFailureStage failAt;

        @Override
        protected IntList copyCursorFunctionPositions() {
            fail(BuildFailureStage.CURSOR_POSITIONS_COPY);
            return super.copyCursorFunctionPositions();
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
                IntList cursorFunctionPositions
        ) {
            fail(BuildFailureStage.MODEL_CREATION);
            return super.createModel(staticIntervals, dynamicRangeList, cursorFunctionPositions);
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
        CURSOR_POSITIONS_COPY,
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
     * Exposes the protected {@link RuntimeIntervalModelBuilder#copyCursorFunctionPositions()}
     * accessor so the test can assert on the sparse positions list without reflection.
     */
    private static class CursorPositionsExposingBuilder extends RuntimeIntervalModelBuilder {
        IntList cursorFunctionPositionsCopy() {
            return copyCursorFunctionPositions();
        }
    }

    private static class RuntimeStrFunction extends StrFunction {
        private final String value;

        private RuntimeStrFunction(String value) {
            this.value = value;
        }

        @Override
        public CharSequence getStrA(Record rec) {
            return value;
        }

        @Override
        public CharSequence getStrB(Record rec) {
            return value;
        }

        @Override
        public boolean isRuntimeConstant() {
            return true;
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
