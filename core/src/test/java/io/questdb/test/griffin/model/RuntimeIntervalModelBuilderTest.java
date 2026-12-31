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

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.NoRandomAccessRecordCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.IntervalBoundSource;
import io.questdb.griffin.IntervalExtractor;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.EmptyTableRecordCursorFactory;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.griffin.engine.functions.IntervalFunction;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunction;
import io.questdb.griffin.engine.functions.ScalarSubQueryTimestampFunction;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.engine.functions.bind.IndexedParameterLinkFunction;
import io.questdb.griffin.engine.functions.bool.BetweenTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.constants.IntervalConstant;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.model.CompiledTickExpression;
import io.questdb.griffin.model.IntervalOperation;
import io.questdb.griffin.model.IntervalSearch;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.griffin.model.RuntimeIntervalModel;
import io.questdb.griffin.model.RuntimeIntervalModelBuilder;
import io.questdb.griffin.model.RuntimeIntrinsicIntervalModel;
import io.questdb.griffin.model.ScalarTimestampBoundHolder;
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
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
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
        builder.subtract(0L, f, (short) -1, 0);
        Assert.assertEquals(1, f.closeCount);

        f = new CloseCountingFunction();
        builder.subtract(f, 0L, (short) 1, 0);
        Assert.assertEquals(1, f.closeCount);

        f = new CloseCountingFunction();
        builder.subtractRuntimeIntervals(f, 0);
        Assert.assertEquals(1, f.closeCount);

        f = new CloseCountingFunction();
        builder.intersectCompiledTickExpr(f);
        Assert.assertEquals(1, f.closeCount);

        f = new CloseCountingFunction();
        builder.subtractCompiledTickExpr(f);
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
            // IntervalExtractor.runtimeBound() checks getType() inside an assert before handing
            // the function to the builder, so the builder's own getType() is call #2 under -ea
            // and call #1 under -da.
            final int builderTypeCall = IntervalExtractor.class.desiredAssertionStatus() ? 2 : 1;

            // the failure comes before the builder adopts the bound, whose close failure joins it as suppressed
            final ThrowingTypeFunction afterConstant = new ThrowingTypeFunction(builderTypeCall);
            final RuntimeException afterConstantFailure = extractBetweenFailure(timestampConstant(0), runtimeBound(), afterConstant);
            Assert.assertSame(afterConstant.typeFailure, afterConstantFailure);
            Assert.assertEquals(1, afterConstant.closeCount);
            Assert.assertSame(afterConstant.closeFailure, afterConstantFailure.getSuppressed()[0]);

            // the same with a function at the other end, which the rollback of the parsing closes
            final CloseCountingFunction pending = new CloseCountingFunction();
            final ThrowingTypeFunction afterFunction = new ThrowingTypeFunction(builderTypeCall);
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

    @Test
    public void testBuilderStaticUpperBoundHelpers() {
        final long day1Start = MicrosFormatUtils.parseTimestamp("2024-01-15T00:00:00.000000Z");
        final long day1Mid1 = MicrosFormatUtils.parseTimestamp("2024-01-15T08:00:00.000000Z");
        final long day1Mid2 = MicrosFormatUtils.parseTimestamp("2024-01-15T16:00:00.000000Z");
        final long day1End = MicrosFormatUtils.parseTimestamp("2024-01-15T23:59:59.999999Z");
        final long day2Start = MicrosFormatUtils.parseTimestamp("2024-01-16T00:00:00.000000Z");
        final long day2End = MicrosFormatUtils.parseTimestamp("2024-01-16T23:59:59.999999Z");

        // Unconstrained builder has no static upper bound
        final RuntimeIntervalModelBuilder unconstrained = newBuilder();
        Assert.assertFalse(unconstrained.hasStaticUpperBound());
        Assert.assertNull(unconstrained.getStaticUpperBoundIntervals());
        Assert.assertEquals(0, unconstrained.getStaticUpperBoundLimit());
        Assert.assertFalse(unconstrained.allIntervalsHitOnePartition(PartitionBy.DAY));
        Assert.assertTrue(unconstrained.allIntervalsHitOnePartition(PartitionBy.NONE));

        // Empty set has a zero-length static upper bound and hits <= 1 partition
        final RuntimeIntervalModelBuilder empty = newBuilder();
        empty.intersectEmpty();
        Assert.assertTrue(empty.hasStaticUpperBound());
        Assert.assertEquals(0, empty.getStaticUpperBoundLimit());
        Assert.assertTrue(empty.allIntervalsHitOnePartition(PartitionBy.DAY));

        // Dirty static OR accumulator reports no static upper bound until finishOrUnion()
        final RuntimeIntervalModelBuilder dirty = newBuilder();
        final RuntimeIntervalModelBuilder d1 = newBuilder();
        d1.intersect(day1Start + 10, day1Start + 20);
        final RuntimeIntervalModelBuilder d2 = newBuilder();
        d2.intersect(day1Start, day1Start + 5);
        dirty.appendOrBranch(d1, 0);
        dirty.appendOrBranch(d2, 0);
        Assert.assertFalse(dirty.hasStaticUpperBound());
        Assert.assertNull(dirty.getStaticUpperBoundIntervals());
        Assert.assertEquals(0, dirty.getStaticUpperBoundLimit());
        Assert.assertFalse(dirty.allIntervalsHitOnePartition(PartitionBy.DAY));
        dirty.finishOrUnion();
        Assert.assertTrue(dirty.hasStaticUpperBound());
        Assert.assertEquals(4, dirty.getStaticUpperBoundLimit());
        Assert.assertTrue(dirty.allIntervalsHitOnePartition(PartitionBy.DAY));
        dirty.clear();

        // Flat dynamic: multi-interval same-day static prefix (limit == 4) + 2 INTERSECTs keeps
        // prefix as static upper bound; appending a UNION drops it
        final RuntimeIntervalModelBuilder flat = newBuilder();
        flat.union(day1Start, day1Mid1);
        flat.union(day1Mid2, day1End);
        flat.intersect(Long.MIN_VALUE, new CloseCountingFunction(day1End), (short) 0, 0);
        flat.intersect(new CloseCountingFunction(day1Start), Long.MAX_VALUE, (short) 0, 0);
        Assert.assertTrue(flat.hasStaticUpperBound());
        final LongList flatUpper = flat.getStaticUpperBoundIntervals();
        Assert.assertNotNull(flatUpper);
        Assert.assertEquals(4, flat.getStaticUpperBoundLimit());
        Assert.assertEquals(day1Start, flatUpper.getQuick(0));
        Assert.assertEquals(day1Mid1, flatUpper.getQuick(1));
        Assert.assertEquals(day1Mid2, flatUpper.getQuick(2));
        Assert.assertEquals(day1End, flatUpper.getQuick(3));
        Assert.assertTrue(flat.allIntervalsHitOnePartition(PartitionBy.DAY));
        flat.unionRuntimeTimestamp(new CloseCountingFunction(day2End), 0);
        Assert.assertFalse(flat.hasStaticUpperBound());
        Assert.assertNull(flat.getStaticUpperBoundIntervals());
        Assert.assertEquals(0, flat.getStaticUpperBoundLimit());
        Assert.assertFalse(flat.allIntervalsHitOnePartition(PartitionBy.DAY));
        flat.clear();

        // Flat dynamic: multi-interval multi-day static prefix (limit == 4) + 2 INTERSECTs spans > 1 partition
        final RuntimeIntervalModelBuilder flatMultiDay = newBuilder();
        flatMultiDay.union(day1Start, day1End);
        flatMultiDay.union(day2Start, day2End);
        flatMultiDay.intersect(Long.MIN_VALUE, new CloseCountingFunction(day2End), (short) 0, 0);
        flatMultiDay.intersect(new CloseCountingFunction(day1Start), Long.MAX_VALUE, (short) 0, 0);
        Assert.assertTrue(flatMultiDay.hasStaticUpperBound());
        final LongList flatMultiDayUpper = flatMultiDay.getStaticUpperBoundIntervals();
        Assert.assertNotNull(flatMultiDayUpper);
        Assert.assertEquals(4, flatMultiDay.getStaticUpperBoundLimit());
        Assert.assertEquals(day1Start, flatMultiDayUpper.getQuick(0));
        Assert.assertEquals(day1End, flatMultiDayUpper.getQuick(1));
        Assert.assertEquals(day2Start, flatMultiDayUpper.getQuick(2));
        Assert.assertEquals(day2End, flatMultiDayUpper.getQuick(3));
        Assert.assertFalse(flatMultiDay.allIntervalsHitOnePartition(PartitionBy.DAY));
        flatMultiDay.clear();

        // Flat dynamic without static prefix has no static upper bound
        final RuntimeIntervalModelBuilder flatDynamicOnly = newBuilder();
        flatDynamicOnly.intersect(Long.MIN_VALUE, new CloseCountingFunction(day1Start + 100), (short) 0, 0);
        Assert.assertFalse(flatDynamicOnly.hasStaticUpperBound());
        Assert.assertNull(flatDynamicOnly.getStaticUpperBoundIntervals());
        Assert.assertEquals(0, flatDynamicOnly.getStaticUpperBoundLimit());
        Assert.assertFalse(flatDynamicOnly.allIntervalsHitOnePartition(PartitionBy.DAY));
        flatDynamicOnly.clear();

        // Tree-mode OrExpr has no static upper bound
        final RuntimeIntervalModelBuilder treeOr = newBuilder();
        addDynamicOr(treeOr, new CloseCountingFunction(day1Start + 10), new CloseCountingFunction(day1Start + 20));
        Assert.assertFalse(treeOr.hasStaticUpperBound());
        Assert.assertNull(treeOr.getStaticUpperBoundIntervals());
        Assert.assertEquals(0, treeOr.getStaticUpperBoundLimit());
        Assert.assertFalse(treeOr.allIntervalsHitOnePartition(PartitionBy.DAY));
        treeOr.clear();

        // Tree-mode AndExpr without static intervals has no static upper bound
        final RuntimeIntervalModelBuilder treeAndNoStatic = newBuilder();
        treeAndNoStatic.intersect(Long.MIN_VALUE, new CloseCountingFunction(day1End), (short) 0, 0);
        final RuntimeIntervalModelBuilder dynOrNoStatic = newBuilder();
        addDynamicOr(dynOrNoStatic, new CloseCountingFunction(day1Start + 10), new CloseCountingFunction(day1Start + 20));
        treeAndNoStatic.intersectBuilder(dynOrNoStatic);
        Assert.assertFalse(treeAndNoStatic.hasStaticUpperBound());
        Assert.assertNull(treeAndNoStatic.getStaticUpperBoundIntervals());
        Assert.assertEquals(0, treeAndNoStatic.getStaticUpperBoundLimit());
        Assert.assertFalse(treeAndNoStatic.allIntervalsHitOnePartition(PartitionBy.DAY));
        treeAndNoStatic.clear();

        // Tree-mode AndExpr keeps static upper bound across dynamic OR children
        final RuntimeIntervalModelBuilder treeAnd = newBuilder();
        treeAnd.intersect(day1Start, day1End);
        final RuntimeIntervalModelBuilder dynOr = newBuilder();
        addDynamicOr(dynOr, new CloseCountingFunction(day1Start + 10), new CloseCountingFunction(day1Start + 20));
        treeAnd.intersectBuilder(dynOr);
        Assert.assertTrue(treeAnd.hasStaticUpperBound());
        Assert.assertEquals(2, treeAnd.getStaticUpperBoundLimit());
        Assert.assertTrue(treeAnd.allIntervalsHitOnePartition(PartitionBy.DAY));
        treeAnd.clear();

        // Multi-day static upper bound spans > 1 partition
        final RuntimeIntervalModelBuilder multiDay = newBuilder();
        multiDay.intersect(day1Start, day2End);
        final RuntimeIntervalModelBuilder dynOr2 = newBuilder();
        addDynamicOr(dynOr2, new CloseCountingFunction(day1Start + 10), new CloseCountingFunction(day2End));
        multiDay.intersectBuilder(dynOr2);
        Assert.assertTrue(multiDay.hasStaticUpperBound());
        Assert.assertFalse(multiDay.allIntervalsHitOnePartition(PartitionBy.DAY));
        multiDay.clear();
    }

    @Test
    public void testMergeWithAddMethodIntersectsAfterDynamicUnion() throws Exception {
        assertMemoryLeak(() -> {
            final RuntimeIntervalModelBuilder destination = newBuilder();
            destination.intersect(10, 10);
            destination.unionRuntimeTimestamp(new CloseCountingFunction(), 0);

            final RuntimeIntervalModelBuilder source = newBuilder();
            source.intersect(20, 30);
            source.union(50, 60);
            Assert.assertTrue(destination.mergeWithAddMethod(
                    source,
                    ColumnType.getTimestampDriver(ColumnType.TIMESTAMP).getAddMethod('h'),
                    0,
                    true,
                    ColumnType.getTimestampDriver(ColumnType.TIMESTAMP).getMaxDesignatedTimestamp()
            ));

            try (RuntimeIntrinsicIntervalModel model = destination.build()) {
                destination.clear();
                source.clear();
                Assert.assertEquals(0, model.calculateIntervals(sqlExecutionContext).size());
            }
        });
    }

    @Test
    public void testMonotonicInverterSharedBoundHolderBranches() throws Exception {
        final GenericRecordMetadata tsMetadata = new GenericRecordMetadata();
        tsMetadata.add(new TableColumnMetadata("x", ColumnType.TIMESTAMP));

        // 1. Neither bound is a ScalarSubQueryTimestampFunction
        final CloseCountingFunction plainLo = new CloseCountingFunction(100);
        final CloseCountingFunction plainHi = new CloseCountingFunction(200);
        try (TimestampMonotonicInverter inv = newMonotonicInverter(new ShiftMonotonicFunction(0), plainLo, plainHi, true)) {
            inv.initSharedBoundHolders(sqlExecutionContext);
            Assert.assertEquals(0, plainLo.initCount);
            Assert.assertEquals(0, plainHi.initCount);
            inv.cursorClosed();
            Assert.assertEquals(1, plainLo.cursorClosedCount);
            Assert.assertEquals(1, plainHi.cursorClosedCount);
        }
        Assert.assertEquals(1, plainLo.closeCount);
        Assert.assertEquals(1, plainHi.closeCount);

        // 2. ScalarSubQueryTimestampFunction bounds without publish holders
        final CloseCountingCursorFunction loCursorNoHolder = new CloseCountingCursorFunction(tsMetadata);
        final CloseCountingCursorFunction hiCursorNoHolder = new CloseCountingCursorFunction(tsMetadata);
        final ScalarSubQueryTimestampFunction loNoHolder = new ScalarSubQueryTimestampFunction(loCursorNoHolder, 0);
        final ScalarSubQueryTimestampFunction hiNoHolder = new ScalarSubQueryTimestampFunction(hiCursorNoHolder, 0);
        try (TimestampMonotonicInverter inv = newMonotonicInverter(new ShiftMonotonicFunction(0), loNoHolder, hiNoHolder, true)) {
            inv.initSharedBoundHolders(sqlExecutionContext);
            Assert.assertEquals(0, loCursorNoHolder.initCount);
            Assert.assertEquals(0, hiCursorNoHolder.initCount);
        }

        // 3. Only hiBound has a publish holder (loBound == null)
        final CloseCountingCursorFunction hiOnlyCursor = new CloseCountingCursorFunction(tsMetadata);
        final ScalarSubQueryTimestampFunction hiOnly = new ScalarSubQueryTimestampFunction(hiOnlyCursor, 0);
        final ScalarTimestampBoundHolder hiOnlyHolder = new ScalarTimestampBoundHolder(ColumnType.TIMESTAMP);
        hiOnly.setPublishHolder(hiOnlyHolder);
        try (TimestampMonotonicInverter inv = newMonotonicInverter(new ShiftMonotonicFunction(0), null, hiOnly, false)) {
            inv.initSharedBoundHolders(sqlExecutionContext);
            Assert.assertTrue(hiOnlyHolder.isPublished());
            Assert.assertEquals(1, hiOnlyCursor.initCount);
            inv.cursorClosed();
            Assert.assertEquals(1, hiOnlyCursor.cursorClosedCount);
        }
        Assert.assertEquals(1, hiOnlyCursor.closeCount);

        // 4. Only loBound has a publish holder (hiBound == null)
        final CloseCountingCursorFunction loOnlyCursor = new CloseCountingCursorFunction(tsMetadata);
        final ScalarSubQueryTimestampFunction loOnly = new ScalarSubQueryTimestampFunction(loOnlyCursor, 0);
        final ScalarTimestampBoundHolder loOnlyHolder = new ScalarTimestampBoundHolder(ColumnType.TIMESTAMP);
        loOnly.setPublishHolder(loOnlyHolder);
        try (TimestampMonotonicInverter inv = newMonotonicInverter(new ShiftMonotonicFunction(0), loOnly, null, false)) {
            inv.initSharedBoundHolders(sqlExecutionContext);
            Assert.assertTrue(loOnlyHolder.isPublished());
            Assert.assertEquals(1, loOnlyCursor.initCount);
            inv.cursorClosed();
            Assert.assertEquals(1, loOnlyCursor.cursorClosedCount);
        }
        Assert.assertEquals(1, loOnlyCursor.closeCount);

        // 5. Both distinct loBound and hiBound have publish holders
        final CloseCountingCursorFunction bothLoCursor = new CloseCountingCursorFunction(tsMetadata);
        final CloseCountingCursorFunction bothHiCursor = new CloseCountingCursorFunction(tsMetadata);
        final ScalarSubQueryTimestampFunction bothLo = new ScalarSubQueryTimestampFunction(bothLoCursor, 0);
        final ScalarSubQueryTimestampFunction bothHi = new ScalarSubQueryTimestampFunction(bothHiCursor, 0);
        final ScalarTimestampBoundHolder bothLoHolder = new ScalarTimestampBoundHolder(ColumnType.TIMESTAMP);
        final ScalarTimestampBoundHolder bothHiHolder = new ScalarTimestampBoundHolder(ColumnType.TIMESTAMP);
        bothLo.setPublishHolder(bothLoHolder);
        bothHi.setPublishHolder(bothHiHolder);
        try (TimestampMonotonicInverter inv = newMonotonicInverter(new ShiftMonotonicFunction(0), bothLo, bothHi, true)) {
            inv.initSharedBoundHolders(sqlExecutionContext);
            Assert.assertTrue(bothLoHolder.isPublished());
            Assert.assertTrue(bothHiHolder.isPublished());
            Assert.assertEquals(1, bothLoCursor.initCount);
            Assert.assertEquals(1, bothHiCursor.initCount);
            inv.cursorClosed();
            Assert.assertEquals(1, bothLoCursor.cursorClosedCount);
            Assert.assertEquals(1, bothHiCursor.cursorClosedCount);
        }
        Assert.assertEquals(1, bothLoCursor.closeCount);
        Assert.assertEquals(1, bothHiCursor.closeCount);

        // 6. Aliased hiBound == loBound with publish holder must init, cursorClosed, and close once
        final CloseCountingCursorFunction aliasCursor = new CloseCountingCursorFunction(tsMetadata);
        final ScalarSubQueryTimestampFunction aliasBound = new ScalarSubQueryTimestampFunction(aliasCursor, 0);
        final ScalarTimestampBoundHolder aliasHolder = new ScalarTimestampBoundHolder(ColumnType.TIMESTAMP);
        aliasBound.setPublishHolder(aliasHolder);
        try (TimestampMonotonicInverter inv = newMonotonicInverter(new ShiftMonotonicFunction(0), aliasBound, aliasBound, false)) {
            inv.initSharedBoundHolders(sqlExecutionContext);
            Assert.assertTrue(aliasHolder.isPublished());
            Assert.assertEquals(1, aliasCursor.initCount);
            inv.cursorClosed();
            Assert.assertEquals(1, aliasCursor.cursorClosedCount);
        }
        Assert.assertEquals(1, aliasCursor.closeCount);
    }

    @Test
    public void testSubtractPointsMatchesSubtractIntervalOfEachPoint() throws Exception {
        final Rnd rnd = new Rnd(0x5B7A1234L, 0x9E3779B9L);
        final long[] specials = {
                Long.MIN_VALUE,
                Long.MIN_VALUE + 1,
                -1,
                0,
                1,
                Long.MAX_VALUE - 1,
                Long.MAX_VALUE
        };
        final LongList points = new LongList();
        final LongList pointsCopy = new LongList();

        // 1. Static, empty, flat-dynamic, and tree-mode random oracle comparison
        for (int iteration = 0; iteration < 1_000; iteration++) {
            final RuntimeIntervalModelBuilder each = newBuilder();
            final RuntimeIntervalModelBuilder batch = newBuilder();
            final int prior = rnd.nextInt(6);
            final CloseCountingFunction eachFn1 = new CloseCountingFunction(5);
            final CloseCountingFunction batchFn1 = new CloseCountingFunction(5);
            final CloseCountingFunction eachFn2 = new CloseCountingFunction(12);
            final CloseCountingFunction batchFn2 = new CloseCountingFunction(12);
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
                    case 4 -> builder.intersect(builder == each ? eachFn1 : batchFn1, 30L, (short) 0, 0);
                    case 5 -> addDynamicOr(
                            builder,
                            builder == each ? eachFn1 : batchFn1,
                            builder == each ? eachFn2 : batchFn2
                    );
                    default -> {
                    }
                }
            }
            points.clear();
            for (int i = 0, n = rnd.nextInt(25); i < n; i++) {
                points.add(rnd.nextInt(8) == 0 ? specials[rnd.nextInt(specials.length)] : rnd.nextLong(40) - 10);
            }
            pointsCopy.clear();
            pointsCopy.add(points);
            for (int i = 0, n = points.size(); i < n; i++) {
                each.subtractInterval(points.getQuick(i), points.getQuick(i));
            }
            batch.subtractPoints(pointsCopy);
            // Caller's points list must not be mutated
            Assert.assertEquals(points, pointsCopy);
            Assert.assertEquals(each.hasIntervalFilters(), batch.hasIntervalFilters());
            Assert.assertEquals(each.isEmptySet(), batch.isEmptySet());
            try (
                    RuntimeIntrinsicIntervalModel eachModel = each.build();
                    RuntimeIntrinsicIntervalModel batchModel = batch.build()
            ) {
                each.clear();
                batch.clear();
                Assert.assertEquals(
                        eachModel.calculateIntervals(sqlExecutionContext),
                        batchModel.calculateIntervals(sqlExecutionContext)
                );
            }
            if (prior == 4) {
                Assert.assertEquals(1, eachFn1.closeCount);
                Assert.assertEquals(1, batchFn1.closeCount);
            } else if (prior == 5) {
                Assert.assertEquals(1, eachFn1.closeCount);
                Assert.assertEquals(1, batchFn1.closeCount);
                Assert.assertEquals(1, eachFn2.closeCount);
                Assert.assertEquals(1, batchFn2.closeCount);
            }
        }
    }

    @Test
    public void testTreeModeIntersectMonotonicTimestampAndLifecycle() throws Exception {
        // 1. OrExpr (ts = 100 OR ts = 500) intersected with monotonic hiBound only: (ts + 10) <= 300 -> ts <= 290
        final RuntimeIntervalModelBuilder builder = newBuilder();
        final CloseCountingFunction or1 = new CloseCountingFunction(100);
        final CloseCountingFunction or2 = new CloseCountingFunction(500);
        addDynamicOr(builder, or1, or2);

        final ShiftMonotonicFunction head = new ShiftMonotonicFunction(10);
        final CloseCountingFunction hiBound = new CloseCountingFunction(300);
        builder.intersectMonotonicTimestamp(newMonotonicInverter(head, null, hiBound, false));

        try (RuntimeIntrinsicIntervalModel model = builder.build()) {
            builder.clear();
            Assert.assertEquals(0, head.closeCount);
            Assert.assertEquals(0, hiBound.closeCount);

            LongList intervals = model.calculateIntervals(sqlExecutionContext);
            Assert.assertEquals(2, intervals.size());
            Assert.assertEquals(100, intervals.getQuick(0));
            Assert.assertEquals(100, intervals.getQuick(1));
            Assert.assertEquals(1, hiBound.cursorClosedCount);
            Assert.assertEquals(1, or1.cursorClosedCount);
            Assert.assertEquals(1, or2.cursorClosedCount);

            // Second execution with updated bound value: (ts + 10) <= 600 -> ts <= 590 keeps both 100 and 500
            hiBound.value = 600;
            intervals = model.calculateIntervals(sqlExecutionContext);
            Assert.assertEquals(4, intervals.size());
            Assert.assertEquals(100, intervals.getQuick(0));
            Assert.assertEquals(100, intervals.getQuick(1));
            Assert.assertEquals(500, intervals.getQuick(2));
            Assert.assertEquals(500, intervals.getQuick(3));
            Assert.assertEquals(2, hiBound.cursorClosedCount);
        }
        Assert.assertEquals(1, head.closeCount);
        Assert.assertEquals(1, hiBound.closeCount);
        Assert.assertEquals(1, or1.closeCount);
        Assert.assertEquals(1, or2.closeCount);

        // 2. OrExpr (ts = 100 OR ts = 300 OR ts = 500) intersected with monotonic BETWEEN (reversed bounds)
        //    and a second chained monotonic inverter (hitting AndExpr left-hand branch in tree mode)
        final RuntimeIntervalModelBuilder chained = newBuilder();
        final CloseCountingFunction cOr1 = new CloseCountingFunction(100);
        final CloseCountingFunction cOr2 = new CloseCountingFunction(300);
        final CloseCountingFunction cOr3 = new CloseCountingFunction(500);
        addDynamicOr(chained, cOr1, cOr2, cOr3);

        final ShiftMonotonicFunction betweenHead = new ShiftMonotonicFunction(10);
        // Reversed BETWEEN bounds: (ts + 10) BETWEEN 520 AND 210 -> ts in [200, 510] -> keeps 300 and 500
        final CloseCountingFunction betweenLo = new CloseCountingFunction(520);
        final CloseCountingFunction betweenHi = new CloseCountingFunction(210);
        chained.intersectMonotonicTimestamp(newMonotonicInverter(betweenHead, betweenLo, betweenHi, true));

        final ShiftMonotonicFunction secondHead = new ShiftMonotonicFunction(10);
        // (ts + 10) <= 400 -> ts <= 390 -> narrows [300, 500] down to [300]
        final CloseCountingFunction secondHi = new CloseCountingFunction(400);
        chained.intersectMonotonicTimestamp(newMonotonicInverter(secondHead, null, secondHi, false));

        try (RuntimeIntrinsicIntervalModel model = chained.build()) {
            chained.clear();
            final LongList intervals = model.calculateIntervals(sqlExecutionContext);
            Assert.assertEquals(2, intervals.size());
            Assert.assertEquals(300, intervals.getQuick(0));
            Assert.assertEquals(300, intervals.getQuick(1));
            Assert.assertEquals(1, betweenLo.cursorClosedCount);
            Assert.assertEquals(1, betweenHi.cursorClosedCount);
            Assert.assertEquals(1, secondHi.cursorClosedCount);
        }
        Assert.assertEquals(1, betweenHead.closeCount);
        Assert.assertEquals(1, betweenLo.closeCount);
        Assert.assertEquals(1, betweenHi.closeCount);
        Assert.assertEquals(1, secondHead.closeCount);
        Assert.assertEquals(1, secondHi.closeCount);
        Assert.assertEquals(1, cOr1.closeCount);
        Assert.assertEquals(1, cOr2.closeCount);
        Assert.assertEquals(1, cOr3.closeCount);

        // 3. Aliased hiBound == loBound in tree mode: cursorClosed and close must each run once
        final RuntimeIntervalModelBuilder aliased = newBuilder();
        final CloseCountingFunction aOr1 = new CloseCountingFunction(100);
        final CloseCountingFunction aOr2 = new CloseCountingFunction(300);
        addDynamicOr(aliased, aOr1, aOr2);

        final ShiftMonotonicFunction aHead = new ShiftMonotonicFunction(10);
        final CloseCountingFunction aBound = new CloseCountingFunction(310);
        aliased.intersectMonotonicTimestamp(newMonotonicInverter(aHead, aBound, aBound, false));
        try (RuntimeIntrinsicIntervalModel model = aliased.build()) {
            aliased.clear();
            final LongList intervals = model.calculateIntervals(sqlExecutionContext);
            Assert.assertEquals(2, intervals.size());
            Assert.assertEquals(300, intervals.getQuick(0));
            Assert.assertEquals(300, intervals.getQuick(1));
            Assert.assertEquals(1, aBound.cursorClosedCount);
        }
        Assert.assertEquals(1, aHead.closeCount);
        Assert.assertEquals(1, aBound.closeCount);

        // 4. Unbuilt rollback via clear() frees inverter and existing tree children exactly once
        final RuntimeIntervalModelBuilder rollback = newBuilder();
        final CloseCountingFunction rOr1 = new CloseCountingFunction(100);
        final CloseCountingFunction rOr2 = new CloseCountingFunction(200);
        addDynamicOr(rollback, rOr1, rOr2);
        final ShiftMonotonicFunction rHead = new ShiftMonotonicFunction(5);
        final CloseCountingFunction rLo = new CloseCountingFunction(50);
        final CloseCountingFunction rHi = new CloseCountingFunction(150);
        rollback.intersectMonotonicTimestamp(newMonotonicInverter(rHead, rLo, rHi, true));
        rollback.clear();
        Assert.assertEquals(1, rHead.closeCount);
        Assert.assertEquals(1, rLo.closeCount);
        Assert.assertEquals(1, rHi.closeCount);
        Assert.assertEquals(1, rOr1.closeCount);
        Assert.assertEquals(1, rOr2.closeCount);

        // 5. Tree-mode AndExpr short-circuit: when the leading OrExpr evaluates to empty,
        //    DynamicLeafExpr still detects and initializes the inverter's shared bound holders
        final GenericRecordMetadata tsMetadata = new GenericRecordMetadata();
        tsMetadata.add(new TableColumnMetadata("x", ColumnType.TIMESTAMP));
        final RuntimeIntervalModelBuilder shortCircuit = newBuilder();
        final CloseCountingFunction scOr1 = new CloseCountingFunction(Numbers.LONG_NULL);
        final CloseCountingFunction scOr2 = new CloseCountingFunction(Numbers.LONG_NULL);
        addDynamicOr(shortCircuit, scOr1, scOr2);

        final CloseCountingCursorFunction scLoCursor = new CloseCountingCursorFunction(tsMetadata);
        final CloseCountingCursorFunction scHiCursor = new CloseCountingCursorFunction(tsMetadata);
        final ScalarSubQueryTimestampFunction scLo = new ScalarSubQueryTimestampFunction(scLoCursor, 0);
        final ScalarSubQueryTimestampFunction scHi = new ScalarSubQueryTimestampFunction(scHiCursor, 0);
        final ScalarTimestampBoundHolder scLoHolder = new ScalarTimestampBoundHolder(ColumnType.TIMESTAMP);
        final ScalarTimestampBoundHolder scHiHolder = new ScalarTimestampBoundHolder(ColumnType.TIMESTAMP);
        scLo.setPublishHolder(scLoHolder);
        scHi.setPublishHolder(scHiHolder);
        final ShiftMonotonicFunction scHead = new ShiftMonotonicFunction(10);
        shortCircuit.intersectMonotonicTimestamp(newMonotonicInverter(scHead, scLo, scHi, true));

        try (RuntimeIntrinsicIntervalModel model = shortCircuit.build()) {
            shortCircuit.clear();
            final LongList intervals = model.calculateIntervals(sqlExecutionContext);
            Assert.assertEquals(0, intervals.size());
            Assert.assertTrue(scLoHolder.isPublished());
            Assert.assertTrue(scHiHolder.isPublished());
            Assert.assertEquals(1, scLoCursor.initCount);
            Assert.assertEquals(1, scHiCursor.initCount);
            Assert.assertEquals(1, scLoCursor.cursorClosedCount);
            Assert.assertEquals(1, scHiCursor.cursorClosedCount);
        }
        Assert.assertEquals(1, scHead.closeCount);
        Assert.assertEquals(1, scLoCursor.closeCount);
        Assert.assertEquals(1, scHiCursor.closeCount);
        Assert.assertEquals(1, scOr1.closeCount);
        Assert.assertEquals(1, scOr2.closeCount);
    }

    @Test
    public void testTreeModeIntersectMonotonicTimestampFreesInverterOnFailure() {
        // 1. Tree-mode adoption failure closes the rejected inverter (head, loBound, hiBound) once
        //    and leaves the existing tree-mode builder intact.
        final ReservationFailingBuilder builder = newFailingBuilder();
        final CloseCountingFunction or1 = new CloseCountingFunction(100);
        final CloseCountingFunction or2 = new CloseCountingFunction(200);
        addDynamicOr(builder, or1, or2);

        final ShiftMonotonicFunction head = new ShiftMonotonicFunction(10);
        final CloseCountingFunction lo = new CloseCountingFunction(50);
        final CloseCountingFunction hi = new CloseCountingFunction(150);
        builder.isNextTreeReserveFailing = true;
        try {
            builder.intersectMonotonicTimestamp(newMonotonicInverter(head, lo, hi, true));
            Assert.fail("injected tree reservation failure expected");
        } catch (RuntimeException e) {
            Assert.assertEquals("injected tree reservation failure", e.getMessage());
        }
        Assert.assertEquals(1, head.closeCount);
        Assert.assertEquals(1, lo.closeCount);
        Assert.assertEquals(1, hi.closeCount);
        Assert.assertEquals("existing tree children must stay open on rejected append", 0, or1.closeCount);
        Assert.assertEquals("existing tree children must stay open on rejected append", 0, or2.closeCount);

        // 2. When inverter.close() also throws during catch cleanup, all distinct owners still close
        //    and close failures attach as suppressed onto the primary failure.
        final ThrowingCloseFunction failHead = new ThrowingCloseFunction("head-close");
        final ThrowingCloseFunction failLo = new ThrowingCloseFunction("lo-close");
        final CloseCountingFunction okHi = new CloseCountingFunction(250);
        builder.isNextTreeReserveFailing = true;
        try {
            builder.intersectMonotonicTimestamp(newMonotonicInverter(failHead, failLo, okHi, true));
            Assert.fail("injected tree reservation failure expected");
        } catch (RuntimeException e) {
            Assert.assertEquals("injected tree reservation failure", e.getMessage());
            Assert.assertEquals(1, e.getSuppressed().length);
            Assert.assertSame(failHead.failure, e.getSuppressed()[0]);
            Assert.assertArrayEquals(new Throwable[]{failLo.failure}, e.getSuppressed()[0].getSuppressed());
        }
        Assert.assertEquals(1, failHead.closeCount);
        Assert.assertEquals(1, failLo.closeCount);
        Assert.assertEquals(1, okHi.closeCount);

        builder.clear();
        Assert.assertEquals(1, or1.closeCount);
        Assert.assertEquals(1, or2.closeCount);
    }

    @Test
    public void testWindowJoinMergeIgnoresDynamicMasterIntervals() throws Exception {
        final RuntimeIntervalModelBuilder master = newBuilder();
        master.intersect(10, 20);
        final CloseCountingFunction dynamicUnion = new CloseCountingFunction();
        master.unionRuntimeTimestamp(dynamicUnion, 0);
        try (RuntimeIntrinsicIntervalModel masterModel = master.build()) {
            master.clear();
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
        Assert.assertEquals(1, dynamicUnion.closeCount);
    }

    @Test
    public void testWindowJoinMergeUsesStaticUpperBoundFromAndExprAndFlatIntersect() throws Exception {
        // Tree-mode AndExpr (static [100, 200] AND (dynamic OR dynamic)) narrows slave to [90, 220]
        final RuntimeIntervalModelBuilder andMaster = newBuilder();
        andMaster.intersect(100, 200);
        final RuntimeIntervalModelBuilder orLeft = newBuilder();
        final CloseCountingFunction dyn1 = new CloseCountingFunction();
        orLeft.intersect(Long.MIN_VALUE, dyn1, (short) 0, 0);
        final RuntimeIntervalModelBuilder orRight = newBuilder();
        final CloseCountingFunction dyn2 = new CloseCountingFunction();
        orRight.intersect(dyn2, Long.MAX_VALUE, (short) 0, 0);
        orLeft.unionBuilder(orRight, 0);
        andMaster.intersectBuilder(orLeft);
        try (RuntimeIntrinsicIntervalModel masterModel = andMaster.build()) {
            andMaster.clear();
            final RuntimeIntervalModelBuilder slaveBuilder = newBuilder();
            slaveBuilder.merge((RuntimeIntervalModel) masterModel, 10, 20);
            try (RuntimeIntrinsicIntervalModel slaveModel = slaveBuilder.build()) {
                final LongList intervals = ((RuntimeIntervalModel) slaveModel).getStaticIntervals();
                Assert.assertEquals(2, intervals.size());
                Assert.assertEquals(90, intervals.getQuick(0));
                Assert.assertEquals(220, intervals.getQuick(1));
            }
            slaveBuilder.clear();
        }
        Assert.assertEquals(1, dyn1.closeCount);
        Assert.assertEquals(1, dyn2.closeCount);

        // Tree-mode OrExpr (static [100, 200] OR dynamic) must NOT narrow slave
        final RuntimeIntervalModelBuilder orMaster = newBuilder();
        orMaster.intersect(100, 200);
        final RuntimeIntervalModelBuilder orDyn = newBuilder();
        final CloseCountingFunction dyn3 = new CloseCountingFunction();
        orDyn.intersect(Long.MIN_VALUE, dyn3, (short) 0, 0);
        orMaster.unionBuilder(orDyn, 0);
        try (RuntimeIntrinsicIntervalModel masterModel = orMaster.build()) {
            orMaster.clear();
            final RuntimeIntervalModelBuilder slaveBuilder = newBuilder();
            slaveBuilder.intersect(0, 500);
            slaveBuilder.merge((RuntimeIntervalModel) masterModel, 10, 20);
            try (RuntimeIntrinsicIntervalModel slaveModel = slaveBuilder.build()) {
                final LongList intervals = ((RuntimeIntervalModel) slaveModel).getStaticIntervals();
                Assert.assertEquals(2, intervals.size());
                Assert.assertEquals(0, intervals.getQuick(0));
                Assert.assertEquals(500, intervals.getQuick(1));
            }
            slaveBuilder.clear();
        }
        Assert.assertEquals(1, dyn3.closeCount);

        // Flat dynamic model (static [100, 200] AND dynamic) narrows slave to [90, 220]
        final RuntimeIntervalModelBuilder flatMaster = newBuilder();
        flatMaster.intersect(100, 200);
        final CloseCountingFunction dyn4 = new CloseCountingFunction();
        flatMaster.intersect(Long.MIN_VALUE, dyn4, (short) 0, 0);
        try (RuntimeIntrinsicIntervalModel masterModel = flatMaster.build()) {
            flatMaster.clear();
            final RuntimeIntervalModelBuilder slaveBuilder = newBuilder();
            slaveBuilder.merge((RuntimeIntervalModel) masterModel, 10, 20);
            try (RuntimeIntrinsicIntervalModel slaveModel = slaveBuilder.build()) {
                final LongList intervals = ((RuntimeIntervalModel) slaveModel).getStaticIntervals();
                Assert.assertEquals(2, intervals.size());
                Assert.assertEquals(90, intervals.getQuick(0));
                Assert.assertEquals(220, intervals.getQuick(1));
            }
            slaveBuilder.clear();
        }
        Assert.assertEquals(1, dyn4.closeCount);
    }

    @Test
    public void testComposableBuilderStaticFoldingAndOwnershipCleanup() throws Exception {
        // Static-with-static stays pure static
        final RuntimeIntervalModelBuilder a = newBuilder();
        a.intersect(10, 20);
        final RuntimeIntervalModelBuilder b = newBuilder();
        b.intersect(30, 40);
        a.unionBuilder(b, 0);
        Assert.assertTrue(a.isStatic());
        try (RuntimeIntrinsicIntervalModel model = a.build()) {
            Assert.assertTrue(model.isStatic());
            final LongList intervals = model.calculateIntervals(null);
            Assert.assertEquals(4, intervals.size());
            Assert.assertEquals(10, intervals.getQuick(0));
            Assert.assertEquals(20, intervals.getQuick(1));
            Assert.assertEquals(30, intervals.getQuick(2));
            Assert.assertEquals(40, intervals.getQuick(3));
        }
        a.clear();

        // Empty branch is union identity (fixes #8115)
        final RuntimeIntervalModelBuilder empty = newBuilder();
        empty.intersectEmpty();
        final RuntimeIntervalModelBuilder nonEmpty = newBuilder();
        nonEmpty.intersect(100, 200);
        empty.unionBuilder(nonEmpty, 0);
        Assert.assertFalse(empty.isEmptySet());
        Assert.assertTrue(empty.isStatic());
        try (RuntimeIntrinsicIntervalModel model = empty.build()) {
            final LongList intervals = model.calculateIntervals(null);
            Assert.assertEquals(2, intervals.size());
            Assert.assertEquals(100, intervals.getQuick(0));
            Assert.assertEquals(200, intervals.getQuick(1));
        }
        empty.clear();

        // Full-domain collapse frees dynamic child functions best-effort without double-close
        final RuntimeIntervalModelBuilder dyn = newBuilder();
        final CloseCountingFunction dynFn = new CloseCountingFunction();
        dyn.intersectRuntimeTimestamp(dynFn, 0);
        final RuntimeIntervalModelBuilder full = newBuilder();
        full.intersect(Long.MIN_VALUE, 50);
        full.union(51, Long.MAX_VALUE);
        Assert.assertTrue(full.isFullDomain());
        dyn.unionBuilder(full, 0);
        Assert.assertTrue(dyn.isStatic());
        Assert.assertTrue(dyn.isFullDomain());
        Assert.assertEquals(1, dynFn.closeCount);
        dyn.clear();
        Assert.assertEquals(1, dynFn.closeCount);

        // Disjoint static collapse inside dynamic AND frees dynamic child functions once
        final RuntimeIntervalModelBuilder d1 = newBuilder();
        final CloseCountingFunction fn1 = new CloseCountingFunction();
        d1.intersect(10, 20);
        d1.intersectRuntimeTimestamp(fn1, 0);
        final RuntimeIntervalModelBuilder d2 = newBuilder();
        final CloseCountingFunction fn2 = new CloseCountingFunction();
        d2.intersect(30, 40);
        d2.intersectRuntimeTimestamp(fn2, 0);
        d1.intersectBuilder(d2);
        Assert.assertTrue(d1.isEmptySet());
        Assert.assertEquals(1, fn1.closeCount);
        Assert.assertEquals(1, fn2.closeCount);
        d1.clear();
        d2.clear();
        Assert.assertEquals(1, fn1.closeCount);
        Assert.assertEquals(1, fn2.closeCount);

        // Unbuilt dynamic IntervalExpr is freed by clear() (rollback path)
        final RuntimeIntervalModelBuilder r1 = newBuilder();
        final CloseCountingFunction rf1 = new CloseCountingFunction();
        r1.intersectRuntimeTimestamp(rf1, 0);
        final RuntimeIntervalModelBuilder r2 = newBuilder();
        final CloseCountingFunction rf2 = new CloseCountingFunction();
        r2.intersectRuntimeTimestamp(rf2, 0);
        r1.unionBuilder(r2, 0);
        Assert.assertFalse(r1.isStatic());
        Assert.assertEquals(0, rf1.closeCount);
        Assert.assertEquals(0, rf2.closeCount);
        r1.clear();
        Assert.assertEquals(1, rf1.closeCount);
        Assert.assertEquals(1, rf2.closeCount);
    }

    @Test
    public void testBuilderCombineCleanupSuppressionAndDirtyStaticCollapse() {
        // 1. unionBuilder with other.isFullDomain() preserves suppression when both sides throw
        {
            final RuntimeIntervalModelBuilder left = newBuilder();
            final ThrowingCloseFunction leftFn = new ThrowingCloseFunction("left");
            left.intersectRuntimeTimestamp(leftFn, 0);

            final RuntimeIntervalModelBuilder right = newBuilder();
            right.intersect(Long.MIN_VALUE, Long.MAX_VALUE);
            final ThrowingCloseFunction rightPending = new ThrowingCloseFunction("right-pending");
            right.setBetweenBoundary(rightPending, 0);
            Assert.assertTrue(right.isFullDomain());

            try {
                left.unionBuilder(right, 0);
                Assert.fail("left close failure expected");
            } catch (RuntimeException e) {
                Assert.assertSame(leftFn.failure, e);
                Assert.assertArrayEquals(new Throwable[]{rightPending.failure}, e.getSuppressed());
            }
            Assert.assertEquals(1, leftFn.closeCount);
            Assert.assertEquals(1, rightPending.closeCount);
            Assert.assertTrue(left.isFullDomain());
            left.clear();
            right.clear();
            Assert.assertEquals(1, leftFn.closeCount);
            Assert.assertEquals(1, rightPending.closeCount);
        }

        // 2. appendOrBranch with other.isFullDomain() preserves suppression when both sides throw
        {
            final RuntimeIntervalModelBuilder left = newBuilder();
            final ThrowingCloseFunction leftFn = new ThrowingCloseFunction("left");
            left.intersectRuntimeTimestamp(leftFn, 0);

            final RuntimeIntervalModelBuilder right = newBuilder();
            right.intersect(Long.MIN_VALUE, Long.MAX_VALUE);
            final ThrowingCloseFunction rightPending = new ThrowingCloseFunction("right-pending");
            right.setBetweenBoundary(rightPending, 0);
            Assert.assertTrue(right.isFullDomain());

            try {
                left.appendOrBranch(right, 0);
                Assert.fail("left close failure expected");
            } catch (RuntimeException e) {
                Assert.assertSame(leftFn.failure, e);
                Assert.assertArrayEquals(new Throwable[]{rightPending.failure}, e.getSuppressed());
            }
            Assert.assertEquals(1, leftFn.closeCount);
            Assert.assertEquals(1, rightPending.closeCount);
            Assert.assertTrue(left.isFullDomain());
            left.clear();
            right.clear();
            Assert.assertEquals(1, leftFn.closeCount);
            Assert.assertEquals(1, rightPending.closeCount);
        }

        // 3. intersectBuilder with other.isEmptySet() frees both sides and suppresses other onto this
        {
            final RuntimeIntervalModelBuilder left = newBuilder();
            final ThrowingCloseFunction leftFn = new ThrowingCloseFunction("left");
            left.intersectRuntimeTimestamp(leftFn, 0);

            final RuntimeIntervalModelBuilder right = newBuilder();
            right.intersectEmpty();
            final ThrowingCloseFunction rightPending = new ThrowingCloseFunction("right-pending");
            right.setBetweenBoundary(rightPending, 0);
            Assert.assertTrue(right.isEmptySet());

            try {
                left.intersectBuilder(right);
                Assert.fail("left close failure expected");
            } catch (RuntimeException e) {
                Assert.assertSame(leftFn.failure, e);
                Assert.assertArrayEquals(new Throwable[]{rightPending.failure}, e.getSuppressed());
            }
            Assert.assertEquals(1, leftFn.closeCount);
            Assert.assertEquals(1, rightPending.closeCount);
            Assert.assertTrue(left.isEmptySet());
            left.clear();
            right.clear();
            Assert.assertEquals(1, leftFn.closeCount);
            Assert.assertEquals(1, rightPending.closeCount);
        }

        // 4. unionBuilder with dirty static full-domain left and dynamic right closes right once
        {
            final RuntimeIntervalModelBuilder left = newBuilder();
            final RuntimeIntervalModelBuilder b1 = newBuilder();
            b1.intersect(101, Long.MAX_VALUE);
            final RuntimeIntervalModelBuilder b2 = newBuilder();
            b2.intersect(Long.MIN_VALUE, 100);
            left.appendOrBranch(b1, 0);
            left.appendOrBranch(b2, 0);

            final RuntimeIntervalModelBuilder right = newBuilder();
            final ThrowingCloseFunction rightFn = new ThrowingCloseFunction("right");
            right.intersectRuntimeTimestamp(rightFn, 0);

            try {
                left.unionBuilder(right, 0);
                Assert.fail("right close failure expected");
            } catch (RuntimeException e) {
                Assert.assertSame(rightFn.failure, e);
                Assert.assertEquals(0, e.getSuppressed().length);
            }
            Assert.assertEquals(1, rightFn.closeCount);
            Assert.assertTrue(left.isFullDomain());
            left.clear();
            right.clear();
            Assert.assertEquals(1, rightFn.closeCount);
        }

        // 5. unionBuilder with dirty full-domain OrExpr and dynamic right suppresses right onto left
        {
            final ThrowingCloseFunction leftFn = new ThrowingCloseFunction("left");
            final RuntimeIntervalModelBuilder left = newDirtyFullDomainOrBuilder(leftFn);

            final RuntimeIntervalModelBuilder right = newBuilder();
            final ThrowingCloseFunction rightFn = new ThrowingCloseFunction("right");
            right.intersectRuntimeTimestamp(rightFn, 0);

            try {
                left.unionBuilder(right, 0);
                Assert.fail("left close failure expected");
            } catch (RuntimeException e) {
                Assert.assertSame(leftFn.failure, e);
                Assert.assertArrayEquals(new Throwable[]{rightFn.failure}, e.getSuppressed());
            }
            Assert.assertEquals(1, leftFn.closeCount);
            Assert.assertEquals(1, rightFn.closeCount);
            Assert.assertTrue(left.isFullDomain());
            left.clear();
            right.clear();
            Assert.assertEquals(1, leftFn.closeCount);
            Assert.assertEquals(1, rightFn.closeCount);
        }

        // 6. unionBuilder and intersectBuilder on dirty static-with-static sort before combining
        {
            final RuntimeIntervalModelBuilder left = newBuilder();
            final RuntimeIntervalModelBuilder b1 = newBuilder();
            b1.intersect(50, 60);
            final RuntimeIntervalModelBuilder b2 = newBuilder();
            b2.intersect(10, 20);
            left.appendOrBranch(b1, 0);
            left.appendOrBranch(b2, 0);

            final RuntimeIntervalModelBuilder right = newBuilder();
            right.intersect(15, 55);
            left.unionBuilder(right, 0);
            try (RuntimeIntrinsicIntervalModel model = left.build()) {
                final LongList intervals = ((RuntimeIntervalModel) model).getStaticIntervals();
                Assert.assertEquals(2, intervals.size());
                Assert.assertEquals(10, intervals.getQuick(0));
                Assert.assertEquals(60, intervals.getQuick(1));
            }
            left.clear();

            final RuntimeIntervalModelBuilder cleanLeft = newBuilder();
            cleanLeft.intersect(15, 55);
            final RuntimeIntervalModelBuilder dirtyRight = newBuilder();
            final RuntimeIntervalModelBuilder rb1 = newBuilder();
            rb1.intersect(50, 60);
            final RuntimeIntervalModelBuilder rb2 = newBuilder();
            rb2.intersect(10, 20);
            dirtyRight.appendOrBranch(rb1, 0);
            dirtyRight.appendOrBranch(rb2, 0);
            cleanLeft.unionBuilder(dirtyRight, 0);
            try (RuntimeIntrinsicIntervalModel model = cleanLeft.build()) {
                final LongList intervals = ((RuntimeIntervalModel) model).getStaticIntervals();
                Assert.assertEquals(2, intervals.size());
                Assert.assertEquals(10, intervals.getQuick(0));
                Assert.assertEquals(60, intervals.getQuick(1));
            }
            cleanLeft.clear();

            final RuntimeIntervalModelBuilder iLeft = newBuilder();
            final RuntimeIntervalModelBuilder ib1 = newBuilder();
            ib1.intersect(50, 60);
            final RuntimeIntervalModelBuilder ib2 = newBuilder();
            ib2.intersect(10, 20);
            iLeft.appendOrBranch(ib1, 0);
            iLeft.appendOrBranch(ib2, 0);

            final RuntimeIntervalModelBuilder iRight = newBuilder();
            final RuntimeIntervalModelBuilder irb1 = newBuilder();
            irb1.intersect(55, 70);
            final RuntimeIntervalModelBuilder irb2 = newBuilder();
            irb2.intersect(15, 25);
            iRight.appendOrBranch(irb1, 0);
            iRight.appendOrBranch(irb2, 0);

            iLeft.intersectBuilder(iRight);
            try (RuntimeIntrinsicIntervalModel model = iLeft.build()) {
                final LongList intervals = ((RuntimeIntervalModel) model).getStaticIntervals();
                Assert.assertEquals(4, intervals.size());
                Assert.assertEquals(15, intervals.getQuick(0));
                Assert.assertEquals(20, intervals.getQuick(1));
                Assert.assertEquals(55, intervals.getQuick(2));
                Assert.assertEquals(60, intervals.getQuick(3));
            }
            iLeft.clear();

            // Clean static-with-static intersectBuilder and non-throwing other.isEmptySet()
            final RuntimeIntervalModelBuilder cleanA = newBuilder();
            cleanA.intersect(10, 50);
            final RuntimeIntervalModelBuilder cleanB = newBuilder();
            cleanB.intersect(20, 60);
            cleanA.intersectBuilder(cleanB);
            try (RuntimeIntrinsicIntervalModel model = cleanA.build()) {
                final LongList intervals = ((RuntimeIntervalModel) model).getStaticIntervals();
                Assert.assertEquals(2, intervals.size());
                Assert.assertEquals(20, intervals.getQuick(0));
                Assert.assertEquals(50, intervals.getQuick(1));
            }
            cleanA.clear();

            final RuntimeIntervalModelBuilder dynNonThrow = newBuilder();
            final CloseCountingFunction dynOk = new CloseCountingFunction(10);
            dynNonThrow.intersectRuntimeTimestamp(dynOk, 0);
            final RuntimeIntervalModelBuilder emptyOther = newBuilder();
            emptyOther.intersectEmpty();
            dynNonThrow.intersectBuilder(emptyOther);
            Assert.assertTrue(dynNonThrow.isEmptySet());
            Assert.assertEquals(1, dynOk.closeCount);
            dynNonThrow.clear();
        }
    }

    @Test
    public void testTreeModeBetweenReserveFailurePreservesOwnershipContract() {
        // 1. Dynamic + constant (pending function remains attached for clearBetweenParsing())
        {
            final ReservationFailingBuilder builder = newFailingBuilder();
            final CloseCountingFunction or1 = new CloseCountingFunction(10);
            final CloseCountingFunction or2 = new CloseCountingFunction(20);
            addDynamicOr(builder, or1, or2);

            final CloseCountingFunction pending = new CloseCountingFunction(30);
            builder.setBetweenBoundary(pending, 0);
            builder.isNextTreeReserveFailing = true;
            try {
                builder.setBetweenBoundary(40L, 40L);
                Assert.fail("injected tree reservation failure expected");
            } catch (RuntimeException e) {
                Assert.assertEquals("injected tree reservation failure", e.getMessage());
            }
            Assert.assertEquals(0, pending.closeCount);
            builder.clearBetweenParsing();
            Assert.assertEquals(1, pending.closeCount);
            builder.clear();
            Assert.assertEquals(1, pending.closeCount);
            Assert.assertEquals(1, or1.closeCount);
            Assert.assertEquals(1, or2.closeCount);
        }

        // 2. Constant + dynamic (caller retains incoming function ownership)
        {
            final ReservationFailingBuilder builder = newFailingBuilder();
            final CloseCountingFunction or1 = new CloseCountingFunction(10);
            final CloseCountingFunction or2 = new CloseCountingFunction(20);
            addDynamicOr(builder, or1, or2);

            final CloseCountingFunction incoming = new CloseCountingFunction(30);
            builder.setBetweenBoundary(40L, 40L);
            builder.isNextTreeReserveFailing = true;
            try {
                builder.setBetweenBoundary(incoming, 0);
                Assert.fail("injected tree reservation failure expected");
            } catch (RuntimeException e) {
                Assert.assertEquals("injected tree reservation failure", e.getMessage());
                Assert.assertFalse(builder.isBetweenBoundaryFunctionConsumed());
                Assert.assertEquals(0, incoming.closeCount);
                Misc.free(incoming);
            }
            builder.clearBetweenParsing();
            builder.clear();
            Assert.assertEquals(1, incoming.closeCount);
            Assert.assertEquals(1, or1.closeCount);
            Assert.assertEquals(1, or2.closeCount);
        }

        // 3. Dynamic + dynamic (pending stays attached, incoming stays caller-owned)
        {
            final ReservationFailingBuilder builder = newFailingBuilder();
            final CloseCountingFunction or1 = new CloseCountingFunction(10);
            final CloseCountingFunction or2 = new CloseCountingFunction(20);
            addDynamicOr(builder, or1, or2);

            final CloseCountingFunction pending = new CloseCountingFunction(30);
            final CloseCountingFunction incoming = new CloseCountingFunction(40);
            builder.setBetweenBoundary(pending, 0);
            builder.isNextTreeReserveFailing = true;
            try {
                builder.setBetweenBoundary(incoming, 0);
                Assert.fail("injected tree reservation failure expected");
            } catch (RuntimeException e) {
                Assert.assertEquals("injected tree reservation failure", e.getMessage());
                Assert.assertFalse(builder.isBetweenBoundaryFunctionConsumed());
                Assert.assertEquals(0, pending.closeCount);
                Assert.assertEquals(0, incoming.closeCount);
                Misc.free(incoming);
            }
            builder.clearBetweenParsing();
            builder.clear();
            Assert.assertEquals(1, pending.closeCount);
            Assert.assertEquals(1, incoming.closeCount);
            Assert.assertEquals(1, or1.closeCount);
            Assert.assertEquals(1, or2.closeCount);
        }
    }

    @Test
    public void testTreeModeIntersectAndSubtractOwnedLeafFailurePaths() throws Exception {
        final ReservationFailingBuilder builder = newFailingBuilder();
        final CloseCountingFunction or1 = new CloseCountingFunction(100);
        final CloseCountingFunction or2 = new CloseCountingFunction(200);
        addDynamicOr(builder, or1, or2);

        // getType() throwing before DynamicLeafExpr creation closes incoming once and preserves tree
        final ThrowingTypeFunction typeFail = new ThrowingTypeFunction(1);
        try {
            builder.intersectRuntimeTimestamp(typeFail, 7);
            Assert.fail("type callback failure expected");
        } catch (RuntimeException e) {
            Assert.assertSame(typeFail.typeFailure, e);
            Assert.assertArrayEquals(new Throwable[]{typeFail.closeFailure}, e.getSuppressed());
        }
        Assert.assertEquals(1, typeFail.closeCount);
        Assert.assertEquals(0, or1.closeCount);
        Assert.assertEquals(0, or2.closeCount);

        // reserveTreeNode() failure across all single-function tree-mode intersect/subtract entry points
        for (int op = 0; op < 8; op++) {
            final ThrowingCloseFunction incoming = new ThrowingCloseFunction("op-" + op);
            builder.isNextTreeReserveFailing = true;
            try {
                switch (op) {
                    case 0 -> builder.intersect(0L, incoming, (short) 0, 1);
                    case 1 -> builder.intersect(incoming, 100L, (short) 0, 2);
                    case 2 -> builder.intersectRuntimeIntervals(incoming, 3);
                    case 3 -> builder.intersectRuntimeTimestamp(incoming, 4);
                    case 4 -> builder.subtractEquals(incoming, 5);
                    case 5 -> builder.subtractRuntimeIntervals(incoming, 6);
                    case 6 -> builder.subtract(0L, incoming, (short) 0, 7);
                    default -> builder.subtract(incoming, 100L, (short) 0, 8);
                }
                Assert.fail("injected tree reservation failure expected for op " + op);
            } catch (RuntimeException e) {
                Assert.assertEquals("injected tree reservation failure", e.getMessage());
                Assert.assertArrayEquals(new Throwable[]{incoming.failure}, e.getSuppressed());
            }
            Assert.assertEquals("op " + op + " must close incoming once", 1, incoming.closeCount);
        }

        // CompiledTickExpression intersect/subtract reserve failures leave existing tree intact
        builder.isNextTreeReserveFailing = true;
        try {
            applySearch(builder, IntervalOperation.INTERSECT, "$today", 0);
            Assert.fail("injected tree reservation failure expected");
        } catch (RuntimeException e) {
            Assert.assertEquals("injected tree reservation failure", e.getMessage());
        }
        builder.isNextTreeReserveFailing = true;
        try {
            applySearch(builder, IntervalOperation.SUBTRACT, "$today", 0);
            Assert.fail("injected tree reservation failure expected");
        } catch (RuntimeException e) {
            Assert.assertEquals("injected tree reservation failure", e.getMessage());
        }

        Assert.assertEquals(0, or1.closeCount);
        Assert.assertEquals(0, or2.closeCount);

        // Normal (non-failing) adoption through every single-function tree-mode intersect/subtract
        // entry point plus static intersectWithExpr(expr)
        final CloseCountingFunction fHi = new CloseCountingFunction(150);
        final CloseCountingFunction fLo = new CloseCountingFunction(50);
        final CloseCountingFunction fRtInt = new CloseCountingFunction(100);
        final CloseCountingCursorFunction fRtTsCursor = new CloseCountingCursorFunction();
        final CloseCountingFunction fSubEq = new CloseCountingFunction(200);
        final CloseCountingFunction fSubInt = new CloseCountingFunction(300);
        final CloseCountingFunction fSubHi = new CloseCountingFunction(10);
        final CloseCountingFunction fSubLo = new CloseCountingFunction(900);
        builder.intersect(0L, fHi, (short) 0, 1);
        builder.intersect(fLo, 500L, (short) 0, 2);
        builder.intersectRuntimeIntervals(fRtInt, 3);
        builder.intersectRuntimeTimestamp(fRtTsCursor, 4);
        builder.subtractEquals(fSubEq, 5);
        builder.subtractRuntimeIntervals(fSubInt, 6);
        builder.subtract(0L, fSubHi, (short) 0, 7);
        builder.subtract(fSubLo, 1000L, (short) 0, 8);
        applySearch(builder, IntervalOperation.INTERSECT, "$today", 0);
        applySearch(builder, IntervalOperation.SUBTRACT, "$yesterday", 0);
        builder.intersect(0L, 1_000_000L);

        try (RuntimeIntrinsicIntervalModel model = builder.build()) {
            builder.clear();
            Assert.assertEquals(0, or1.closeCount);
            Assert.assertEquals(0, or2.closeCount);
            Assert.assertEquals(0, fHi.closeCount);
            Assert.assertEquals(0, fLo.closeCount);
            Assert.assertEquals(0, fRtInt.closeCount);
            Assert.assertEquals(0, fRtTsCursor.closeCount);
            Assert.assertEquals(0, fSubEq.closeCount);
            Assert.assertEquals(0, fSubInt.closeCount);
            Assert.assertEquals(0, fSubHi.closeCount);
            Assert.assertEquals(0, fSubLo.closeCount);
        }
        Assert.assertEquals(1, or1.closeCount);
        Assert.assertEquals(1, or2.closeCount);
        Assert.assertEquals(1, fHi.closeCount);
        Assert.assertEquals(1, fLo.closeCount);
        Assert.assertEquals(1, fRtInt.closeCount);
        Assert.assertEquals(1, fRtTsCursor.closeCount);
        Assert.assertEquals(1, fSubEq.closeCount);
        Assert.assertEquals(1, fSubInt.closeCount);
        Assert.assertEquals(1, fSubHi.closeCount);
        Assert.assertEquals(1, fSubLo.closeCount);
    }

    @Test
    public void testTreeModeOwnedLeafEvaluationAndCursorErrorPositions() throws Exception {
        // 1. intersect(long lo, Function hi, short adjustment, int pos): [120, 200 - 1] = [120, 199]
        {
            final RuntimeIntervalModelBuilder builder = newBuilder();
            final CloseCountingFunction or1 = new CloseCountingFunction(100);
            final CloseCountingFunction or2 = new CloseCountingFunction(150);
            final CloseCountingFunction or3 = new CloseCountingFunction(200);
            final CloseCountingFunction or4 = new CloseCountingFunction(250);
            addDynamicOr(builder, or1, or2, or3, or4);

            final CloseCountingFunction hi = new CloseCountingFunction(200);
            builder.intersect(120L, hi, (short) -1, 10);
            try (RuntimeIntrinsicIntervalModel model = builder.build()) {
                builder.clear();
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 150, 150);
                Assert.assertEquals(1, hi.cursorClosedCount);
                Assert.assertEquals(0, hi.closeCount);
            }
            Assert.assertEquals(1, hi.closeCount);
            Assert.assertEquals(1, or1.closeCount);
            Assert.assertEquals(1, or2.closeCount);
            Assert.assertEquals(1, or3.closeCount);
            Assert.assertEquals(1, or4.closeCount);
        }

        // 2. intersect(Function lo, long hi, short adjustment, int pos): [150 + 1, 220] = [151, 220]
        {
            final RuntimeIntervalModelBuilder builder = newBuilder();
            final CloseCountingFunction or1 = new CloseCountingFunction(100);
            final CloseCountingFunction or2 = new CloseCountingFunction(150);
            final CloseCountingFunction or3 = new CloseCountingFunction(200);
            final CloseCountingFunction or4 = new CloseCountingFunction(250);
            addDynamicOr(builder, or1, or2, or3, or4);

            final CloseCountingFunction lo = new CloseCountingFunction(150);
            builder.intersect(lo, 220L, (short) 1, 20);
            try (RuntimeIntrinsicIntervalModel model = builder.build()) {
                builder.clear();
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 200, 200);
                Assert.assertEquals(1, lo.cursorClosedCount);
                Assert.assertEquals(0, lo.closeCount);
            }
            Assert.assertEquals(1, lo.closeCount);
            Assert.assertEquals(1, or1.closeCount);
            Assert.assertEquals(1, or2.closeCount);
            Assert.assertEquals(1, or3.closeCount);
            Assert.assertEquals(1, or4.closeCount);
        }

        // 3. intersectRuntimeTimestamp: [200, 200] intersected with {0, 100, 200, 300}
        {
            final RuntimeIntervalModelBuilder builder = newBuilder();
            final CloseCountingFunction or0 = new CloseCountingFunction(0);
            final CloseCountingFunction or1 = new CloseCountingFunction(100);
            final CloseCountingFunction or2 = new CloseCountingFunction(200);
            final CloseCountingFunction or3 = new CloseCountingFunction(300);
            addDynamicOr(builder, or0, or1, or2, or3);

            final CloseCountingFunction eq = new CloseCountingFunction(200);
            builder.intersectRuntimeTimestamp(eq, 30);
            try (RuntimeIntrinsicIntervalModel model = builder.build()) {
                builder.clear();
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 200, 200);
                Assert.assertEquals(1, eq.cursorClosedCount);
                Assert.assertEquals(0, eq.closeCount);
            }
            Assert.assertEquals(1, eq.closeCount);
            Assert.assertEquals(1, or0.closeCount);
            Assert.assertEquals(1, or1.closeCount);
            Assert.assertEquals(1, or2.closeCount);
            Assert.assertEquals(1, or3.closeCount);
        }

        // 4. subtractEquals: {0, 100, 200, 300} \ {200} = {0, 100, 300}
        {
            final RuntimeIntervalModelBuilder builder = newBuilder();
            final CloseCountingFunction or0 = new CloseCountingFunction(0);
            final CloseCountingFunction or1 = new CloseCountingFunction(100);
            final CloseCountingFunction or2 = new CloseCountingFunction(200);
            final CloseCountingFunction or3 = new CloseCountingFunction(300);
            addDynamicOr(builder, or0, or1, or2, or3);

            final CloseCountingFunction neq = new CloseCountingFunction(200);
            builder.subtractEquals(neq, 40);
            try (RuntimeIntrinsicIntervalModel model = builder.build()) {
                builder.clear();
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 0, 0, 100, 100, 300, 300);
                Assert.assertEquals(1, neq.cursorClosedCount);
                Assert.assertEquals(0, neq.closeCount);
            }
            Assert.assertEquals(1, neq.closeCount);
            Assert.assertEquals(1, or0.closeCount);
            Assert.assertEquals(1, or1.closeCount);
            Assert.assertEquals(1, or2.closeCount);
            Assert.assertEquals(1, or3.closeCount);
        }

        // 4b. subtract(long, Function) and subtract(Function, long): {100, 150, 200, 250} \ ([MIN, 149] U [201, MAX]) = {150, 200}
        {
            final RuntimeIntervalModelBuilder builder = newBuilder();
            final CloseCountingFunction or1 = new CloseCountingFunction(100);
            final CloseCountingFunction or2 = new CloseCountingFunction(150);
            final CloseCountingFunction or3 = new CloseCountingFunction(200);
            final CloseCountingFunction or4 = new CloseCountingFunction(250);
            addDynamicOr(builder, or1, or2, or3, or4);

            final CloseCountingFunction subHi = new CloseCountingFunction(150);
            final CloseCountingFunction subLo = new CloseCountingFunction(200);
            builder.subtract(Long.MIN_VALUE, subHi, (short) -1, 41);
            builder.subtract(subLo, Long.MAX_VALUE, (short) 1, 42);
            try (RuntimeIntrinsicIntervalModel model = builder.build()) {
                builder.clear();
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 150, 150, 200, 200);
                Assert.assertEquals(1, subHi.cursorClosedCount);
                Assert.assertEquals(1, subLo.cursorClosedCount);
            }
            Assert.assertEquals(1, subHi.closeCount);
            Assert.assertEquals(1, subLo.closeCount);
            Assert.assertEquals(1, or1.closeCount);
            Assert.assertEquals(1, or2.closeCount);
            Assert.assertEquals(1, or3.closeCount);
            Assert.assertEquals(1, or4.closeCount);
        }

        // 5. intersectRuntimeIntervals: {100, 200, 300} ∩ [150, 250] = {200}
        {
            final RuntimeIntervalModelBuilder builder = newBuilder();
            final CloseCountingFunction or1 = new CloseCountingFunction(100);
            final CloseCountingFunction or2 = new CloseCountingFunction(200);
            final CloseCountingFunction or3 = new CloseCountingFunction(300);
            addDynamicOr(builder, or1, or2, or3);

            final CloseCountingIntervalFunction rtInt = new CloseCountingIntervalFunction(150, 250);
            builder.intersectRuntimeIntervals(rtInt, 50);
            try (RuntimeIntrinsicIntervalModel model = builder.build()) {
                builder.clear();
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 200, 200);
                Assert.assertEquals(1, rtInt.cursorClosedCount);
                Assert.assertEquals(0, rtInt.closeCount);
            }
            Assert.assertEquals(1, rtInt.closeCount);
        }

        // 6. subtractRuntimeIntervals: {100, 200, 300} \ [150, 250] = {100, 300}
        {
            final RuntimeIntervalModelBuilder builder = newBuilder();
            final CloseCountingFunction or1 = new CloseCountingFunction(100);
            final CloseCountingFunction or2 = new CloseCountingFunction(200);
            final CloseCountingFunction or3 = new CloseCountingFunction(300);
            addDynamicOr(builder, or1, or2, or3);

            final CloseCountingIntervalFunction subInt = new CloseCountingIntervalFunction(150, 250);
            builder.subtractRuntimeIntervals(subInt, 60);
            try (RuntimeIntrinsicIntervalModel model = builder.build()) {
                builder.clear();
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 100, 100, 300, 300);
                Assert.assertEquals(1, subInt.cursorClosedCount);
                Assert.assertEquals(0, subInt.closeCount);
            }
            Assert.assertEquals(1, subInt.closeCount);
        }

        // 7. unionRuntimeTimestamp: {100, 300} ∪ {200} = {100, 200, 300}
        {
            final RuntimeIntervalModelBuilder builder = newBuilder();
            final CloseCountingFunction or1 = new CloseCountingFunction(100);
            final CloseCountingFunction or2 = new CloseCountingFunction(300);
            addDynamicOr(builder, or1, or2);

            final CloseCountingFunction extra = new CloseCountingFunction(200);
            builder.unionRuntimeTimestamp(extra, 70);
            try (RuntimeIntrinsicIntervalModel model = builder.build()) {
                builder.clear();
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 100, 100, 200, 200, 300, 300);
                Assert.assertEquals(1, extra.cursorClosedCount);
                Assert.assertEquals(0, extra.closeCount);
            }
            Assert.assertEquals(1, extra.closeCount);
        }

        // 8. CompiledTickExpression intersect, subtract, and union in tree mode
        setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-03T12:00:00.000000Z"));
        final long twoDaysAgoMid = MicrosFormatUtils.parseTimestamp("2024-01-01T06:00:00.000000Z");
        final long yesterdayMid = MicrosFormatUtils.parseTimestamp("2024-01-02T06:00:00.000000Z");
        final long todayLo = MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z");
        final long todayMid = MicrosFormatUtils.parseTimestamp("2024-01-03T06:00:00.000000Z");
        final long todayHi = MicrosFormatUtils.parseTimestamp("2024-01-03T23:59:59.999999Z");
        {
            final RuntimeIntervalModelBuilder builder = newFailingBuilder();
            addDynamicOr(builder, new CloseCountingFunction(yesterdayMid), new CloseCountingFunction(todayMid));
            applySearch(builder, IntervalOperation.INTERSECT, "$today", 0);
            try (RuntimeIntrinsicIntervalModel model = builder.build()) {
                builder.clear();
                assertIntervals(model.calculateIntervals(sqlExecutionContext), todayMid, todayMid);
            }
        }
        {
            final RuntimeIntervalModelBuilder builder = newFailingBuilder();
            addDynamicOr(builder, new CloseCountingFunction(yesterdayMid), new CloseCountingFunction(todayMid));
            applySearch(builder, IntervalOperation.SUBTRACT, "$today", 0);
            try (RuntimeIntrinsicIntervalModel model = builder.build()) {
                builder.clear();
                assertIntervals(model.calculateIntervals(sqlExecutionContext), yesterdayMid, yesterdayMid);
            }
        }
        {
            final RuntimeIntervalModelBuilder builder = newFailingBuilder();
            addDynamicOr(builder, new CloseCountingFunction(twoDaysAgoMid), new CloseCountingFunction(yesterdayMid));
            applySearch(builder, IntervalOperation.UNION, "$today", 0);
            try (RuntimeIntrinsicIntervalModel model = builder.build()) {
                builder.clear();
                assertIntervals(
                        model.calculateIntervals(sqlExecutionContext),
                        twoDaysAgoMid, twoDaysAgoMid,
                        yesterdayMid, yesterdayMid,
                        todayLo, todayHi
                );
            }
        }

        // 9. Single-row CursorFunction evaluation and multi-row CursorFunction error positions across all
        //    tree-mode cursor-accepting callsites in intersectWithOwnedLeaf and unionWithOwnedLeaf
        final int[] expectedPositions = {31, 37, 43, 47, 53, 59, 61};
        for (int op = 0; op < expectedPositions.length; op++) {
            final RuntimeIntervalModelBuilder singleBuilder = newBuilder();
            addDynamicOr(
                    singleBuilder,
                    new CloseCountingFunction(50),
                    new CloseCountingFunction(100),
                    new CloseCountingFunction(200),
                    new CloseCountingFunction(300),
                    new CloseCountingFunction(350)
            );
            final TimestampRowsCursorFunction singleCursor = new TimestampRowsCursorFunction(op == 4 ? 250 : 200);
            switch (op) {
                case 0 -> singleBuilder.intersect(100L, singleCursor, (short) -1, expectedPositions[op]);
                case 1 -> singleBuilder.intersect(singleCursor, 300L, (short) 1, expectedPositions[op]);
                case 2 -> singleBuilder.intersectRuntimeTimestamp(singleCursor, expectedPositions[op]);
                case 3 -> singleBuilder.subtractEquals(singleCursor, expectedPositions[op]);
                case 4 -> singleBuilder.unionRuntimeTimestamp(singleCursor, expectedPositions[op]);
                case 5 -> singleBuilder.subtract(Long.MIN_VALUE, singleCursor, (short) -1, expectedPositions[op]);
                default -> singleBuilder.subtract(singleCursor, Long.MAX_VALUE, (short) 1, expectedPositions[op]);
            }
            try (RuntimeIntrinsicIntervalModel model = singleBuilder.build()) {
                singleBuilder.clear();
                final LongList intervals = model.calculateIntervals(sqlExecutionContext);
                switch (op) {
                    case 0 -> assertIntervals(intervals, 100, 100);
                    case 1 -> assertIntervals(intervals, 300, 300);
                    case 2 -> assertIntervals(intervals, 200, 200);
                    case 3 -> assertIntervals(intervals, 50, 50, 100, 100, 300, 300, 350, 350);
                    case 4 -> assertIntervals(intervals, 50, 50, 100, 100, 200, 200, 250, 250, 300, 300, 350, 350);
                    case 5 -> assertIntervals(intervals, 200, 200, 300, 300, 350, 350);
                    default -> assertIntervals(intervals, 50, 50, 100, 100, 200, 200);
                }
                Assert.assertEquals(1, singleCursor.cursorClosedCount);
                Assert.assertEquals(0, singleCursor.closeCount);
            }
            Assert.assertEquals(1, singleCursor.closeCount);

            final RuntimeIntervalModelBuilder multiBuilder = newBuilder();
            addDynamicOr(multiBuilder, new CloseCountingFunction(100), new CloseCountingFunction(300));
            final TimestampRowsCursorFunction multiCursor = new TimestampRowsCursorFunction(100, 200);
            switch (op) {
                case 0 -> multiBuilder.intersect(0L, multiCursor, (short) -1, expectedPositions[op]);
                case 1 -> multiBuilder.intersect(multiCursor, 500L, (short) 1, expectedPositions[op]);
                case 2 -> multiBuilder.intersectRuntimeTimestamp(multiCursor, expectedPositions[op]);
                case 3 -> multiBuilder.subtractEquals(multiCursor, expectedPositions[op]);
                case 4 -> multiBuilder.unionRuntimeTimestamp(multiCursor, expectedPositions[op]);
                case 5 -> multiBuilder.subtract(Long.MIN_VALUE, multiCursor, (short) -1, expectedPositions[op]);
                default -> multiBuilder.subtract(multiCursor, Long.MAX_VALUE, (short) 1, expectedPositions[op]);
            }
            try (RuntimeIntrinsicIntervalModel model = multiBuilder.build()) {
                multiBuilder.clear();
                assertMultiRowCursorError(model, expectedPositions[op]);
                Assert.assertEquals(0, multiCursor.closeCount);
            }
            Assert.assertEquals(1, multiCursor.closeCount);
        }
    }

    @Test
    public void testTreeModeUnionRuntimeTimestampFailurePaths() {
        final ReservationFailingBuilder builder = newFailingBuilder();
        final CloseCountingFunction or1 = new CloseCountingFunction(100);
        final CloseCountingFunction or2 = new CloseCountingFunction(200);
        addDynamicOr(builder, or1, or2);

        // 1. getType() throws before DynamicLeafExpr creation
        final ThrowingTypeFunction typeFail = new ThrowingTypeFunction(1);
        try {
            builder.unionRuntimeTimestamp(typeFail, 11);
            Assert.fail("type callback failure expected");
        } catch (RuntimeException e) {
            Assert.assertSame(typeFail.typeFailure, e);
            Assert.assertArrayEquals(new Throwable[]{typeFail.closeFailure}, e.getSuppressed());
        }
        Assert.assertEquals(1, typeFail.closeCount);
        Assert.assertEquals(0, or1.closeCount);
        Assert.assertEquals(0, or2.closeCount);

        // 2. reserveTreeNode() throws with non-throwing incoming function
        final CloseCountingFunction okIncoming = new CloseCountingFunction(300);
        builder.isNextTreeReserveFailing = true;
        try {
            builder.unionRuntimeTimestamp(okIncoming, 12);
            Assert.fail("injected tree reservation failure expected");
        } catch (RuntimeException e) {
            Assert.assertEquals("injected tree reservation failure", e.getMessage());
            Assert.assertEquals(0, e.getSuppressed().length);
        }
        Assert.assertEquals(1, okIncoming.closeCount);
        Assert.assertEquals(0, or1.closeCount);
        Assert.assertEquals(0, or2.closeCount);

        // 3. reserveTreeNode() throws with throwing incoming function -> suppressed onto primary
        final ThrowingCloseFunction failIncoming = new ThrowingCloseFunction("incoming");
        builder.isNextTreeReserveFailing = true;
        try {
            builder.unionRuntimeTimestamp(failIncoming, 13);
            Assert.fail("injected tree reservation failure expected");
        } catch (RuntimeException e) {
            Assert.assertEquals("injected tree reservation failure", e.getMessage());
            Assert.assertArrayEquals(new Throwable[]{failIncoming.failure}, e.getSuppressed());
        }
        Assert.assertEquals(1, failIncoming.closeCount);
        Assert.assertEquals(0, or1.closeCount);
        Assert.assertEquals(0, or2.closeCount);

        // 4. Normal adoption in tree mode (including cursor function) still transfers cleanly and preserves position
        final TimestampRowsCursorFunction cursorIncoming = new TimestampRowsCursorFunction(100, 200);
        builder.unionRuntimeTimestamp(cursorIncoming, 14);
        Assert.assertEquals(0, cursorIncoming.closeCount);
        try (RuntimeIntrinsicIntervalModel model = builder.build()) {
            builder.clear();
            Assert.assertEquals(0, or1.closeCount);
            Assert.assertEquals(0, or2.closeCount);
            Assert.assertEquals(0, cursorIncoming.closeCount);
            assertMultiRowCursorError(model, 14);
        }
        Assert.assertEquals(1, or1.closeCount);
        Assert.assertEquals(1, or2.closeCount);
        Assert.assertEquals(1, cursorIncoming.closeCount);
    }

    @Test
    public void testUnionCompiledTickExprDirtyFullDomainCollapseAndFailurePaths() throws Exception {
        // 1. Dirty full-domain collapse with non-throwing existing function
        {
            final CloseCountingFunction existing = new CloseCountingFunction(50);
            final ReservationFailingBuilder builder = newDirtyFullDomainOrBuilder(existing);
            applySearch(builder, IntervalOperation.UNION, "$today", 0);
            Assert.assertTrue(builder.isFullDomain());
            Assert.assertEquals(1, existing.closeCount);
            builder.clear();
            Assert.assertEquals(1, existing.closeCount);
        }

        // 2. Dirty full-domain collapse with throwing existing function
        {
            final ThrowingCloseFunction existing = new ThrowingCloseFunction("existing");
            final ReservationFailingBuilder builder = newDirtyFullDomainOrBuilder(existing);
            try {
                applySearch(builder, IntervalOperation.UNION, "$today", 0);
                Assert.fail("existing close failure expected");
            } catch (RuntimeException e) {
                Assert.assertSame(existing.failure, e);
                Assert.assertEquals(0, e.getSuppressed().length);
            }
            Assert.assertTrue(builder.isFullDomain());
            Assert.assertEquals(1, existing.closeCount);
            builder.clear();
            Assert.assertEquals(1, existing.closeCount);
        }

        // 3. Tree-mode reserve failure on unionCompiledTickExpr leaves existing tree intact
        {
            final ReservationFailingBuilder builder = newFailingBuilder();
            final CloseCountingFunction or1 = new CloseCountingFunction(10);
            final CloseCountingFunction or2 = new CloseCountingFunction(20);
            addDynamicOr(builder, or1, or2);

            builder.isNextTreeReserveFailing = true;
            try {
                applySearch(builder, IntervalOperation.UNION, "$today", 0);
                Assert.fail("injected tree reservation failure expected");
            } catch (RuntimeException e) {
                Assert.assertEquals("injected tree reservation failure", e.getMessage());
            }
            Assert.assertEquals(0, or1.closeCount);
            Assert.assertEquals(0, or2.closeCount);

            applySearch(builder, IntervalOperation.UNION, "$today", 0);
            try (RuntimeIntrinsicIntervalModel model = builder.build()) {
                builder.clear();
                Assert.assertEquals(0, or1.closeCount);
                Assert.assertEquals(0, or2.closeCount);
            }
            Assert.assertEquals(1, or1.closeCount);
            Assert.assertEquals(1, or2.closeCount);
        }
    }

    @Test
    public void testUnionRuntimeTimestampDirtyFullDomainCollapseClosesOnce() {
        // 1. Neither existing nor incoming throws on close()
        {
            final CloseCountingFunction existing = new CloseCountingFunction(50);
            final CloseCountingFunction incoming = new CloseCountingFunction(60);
            final ReservationFailingBuilder builder = newDirtyFullDomainOrBuilder(existing);

            builder.unionRuntimeTimestamp(incoming, 0);
            Assert.assertTrue(builder.isFullDomain());
            Assert.assertEquals(1, existing.closeCount);
            Assert.assertEquals(1, incoming.closeCount);

            builder.clear();
            Assert.assertEquals(1, existing.closeCount);
            Assert.assertEquals(1, incoming.closeCount);
        }

        // 2. Existing throws on close(), incoming does not -> incoming must still close once
        {
            final ThrowingCloseFunction existing = new ThrowingCloseFunction("existing");
            final CloseCountingFunction incoming = new CloseCountingFunction(60);
            final ReservationFailingBuilder builder = newDirtyFullDomainOrBuilder(existing);

            try {
                builder.unionRuntimeTimestamp(incoming, 0);
                Assert.fail("existing close failure expected");
            } catch (RuntimeException e) {
                Assert.assertSame(existing.failure, e);
                Assert.assertEquals(0, e.getSuppressed().length);
            }
            Assert.assertTrue(builder.isFullDomain());
            Assert.assertEquals(1, existing.closeCount);
            Assert.assertEquals(1, incoming.closeCount);

            builder.clear();
            Assert.assertEquals(1, existing.closeCount);
            Assert.assertEquals(1, incoming.closeCount);
        }

        // 3. Existing does not throw, incoming throws on close() -> incoming must close once
        {
            final CloseCountingFunction existing = new CloseCountingFunction(50);
            final ThrowingCloseFunction incoming = new ThrowingCloseFunction("incoming");
            final ReservationFailingBuilder builder = newDirtyFullDomainOrBuilder(existing);

            try {
                builder.unionRuntimeTimestamp(incoming, 0);
                Assert.fail("incoming close failure expected");
            } catch (RuntimeException e) {
                Assert.assertSame(incoming.failure, e);
                Assert.assertEquals(0, e.getSuppressed().length);
            }
            Assert.assertTrue(builder.isFullDomain());
            Assert.assertEquals(1, existing.closeCount);
            Assert.assertEquals(1, incoming.closeCount);

            builder.clear();
            Assert.assertEquals(1, existing.closeCount);
            Assert.assertEquals(1, incoming.closeCount);
        }

        // 4. Both existing and incoming throw -> existing primary, incoming suppressed, both closed once
        {
            final ThrowingCloseFunction existing = new ThrowingCloseFunction("existing");
            final ThrowingCloseFunction incoming = new ThrowingCloseFunction("incoming");
            final ReservationFailingBuilder builder = newDirtyFullDomainOrBuilder(existing);

            try {
                builder.unionRuntimeTimestamp(incoming, 0);
                Assert.fail("existing close failure expected");
            } catch (RuntimeException e) {
                Assert.assertSame(existing.failure, e);
                Assert.assertArrayEquals(new Throwable[]{incoming.failure}, e.getSuppressed());
            }
            Assert.assertTrue(builder.isFullDomain());
            Assert.assertEquals(1, existing.closeCount);
            Assert.assertEquals(1, incoming.closeCount);

            builder.clear();
            Assert.assertEquals(1, existing.closeCount);
            Assert.assertEquals(1, incoming.closeCount);

            // Builder stays reusable after cleanup failure
            final CloseCountingFunction reused = new CloseCountingFunction(70);
            builder.intersectRuntimeTimestamp(reused, 0);
            builder.clear();
            Assert.assertEquals(1, reused.closeCount);
        }
    }

    @Test
    public void testIntervalExprAndFlatteningAndStaticMerging() throws Exception {
        // 1. AndExpr AND AndExpr (merges static bounds and flattens both children lists)
        {
            final RuntimeIntervalModelBuilder left = newBuilder();
            final CloseCountingFunction loFn = new CloseCountingFunction(30);
            left.intersect(10, 100);
            left.intersect(loFn, Long.MAX_VALUE, (short) 0, 0);

            final RuntimeIntervalModelBuilder right = newBuilder();
            final CloseCountingFunction hiFn = new CloseCountingFunction(60);
            right.intersect(20, 80);
            right.intersect(Long.MIN_VALUE, hiFn, (short) 0, 0);

            left.intersectBuilder(right);
            try (RuntimeIntrinsicIntervalModel model = left.build()) {
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 30, 60);
                loFn.value = 10;
                hiFn.value = 90;
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 20, 80);
                loFn.value = 70;
                hiFn.value = 50;
                assertIntervals(model.calculateIntervals(sqlExecutionContext));
            }
            left.clear();
            right.clear();
            Assert.assertEquals(1, loFn.closeCount);
            Assert.assertEquals(1, hiFn.closeCount);
        }

        // 2. StaticIntervalsExpr AND AndExpr (both with and without staticIntervals on RHS, plus disjoint collapse)
        {
            final RuntimeIntervalModelBuilder left = newBuilder();
            left.intersect(10, 50);

            final RuntimeIntervalModelBuilder right = newBuilder();
            final CloseCountingFunction loFn = new CloseCountingFunction(15);
            final CloseCountingFunction hiFn = new CloseCountingFunction(60);
            right.intersect(20, 80);
            right.intersect(loFn, Long.MAX_VALUE, (short) 0, 0);
            right.intersect(Long.MIN_VALUE, hiFn, (short) 0, 0);

            left.intersectBuilder(right);
            try (RuntimeIntrinsicIntervalModel model = left.build()) {
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 20, 50);
                loFn.value = 25;
                hiFn.value = 40;
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 25, 40);
            }
            left.clear();
            right.clear();
            Assert.assertEquals(1, loFn.closeCount);
            Assert.assertEquals(1, hiFn.closeCount);

            // RHS AndExpr without staticIntervals
            final RuntimeIntervalModelBuilder leftNoStaticRhs = newBuilder();
            leftNoStaticRhs.intersect(10, 50);
            final RuntimeIntervalModelBuilder rightDynOnly = newBuilder();
            final CloseCountingFunction lo2 = new CloseCountingFunction(5);
            final CloseCountingFunction hi2 = new CloseCountingFunction(60);
            rightDynOnly.intersect(lo2, Long.MAX_VALUE, (short) 0, 0);
            rightDynOnly.intersect(Long.MIN_VALUE, hi2, (short) 0, 0);

            leftNoStaticRhs.intersectBuilder(rightDynOnly);
            try (RuntimeIntrinsicIntervalModel model = leftNoStaticRhs.build()) {
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 10, 50);
                lo2.value = 25;
                hi2.value = 40;
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 25, 40);
            }
            leftNoStaticRhs.clear();
            rightDynOnly.clear();
            Assert.assertEquals(1, lo2.closeCount);
            Assert.assertEquals(1, hi2.closeCount);

            // Disjoint StaticIntervalsExpr AND AndExpr collapses to empty and closes RHS once
            final RuntimeIntervalModelBuilder disjointLeft = newBuilder();
            disjointLeft.intersect(10, 15);
            final RuntimeIntervalModelBuilder disjointRight = newBuilder();
            final CloseCountingFunction dFn = new CloseCountingFunction(25);
            disjointRight.intersect(20, 80);
            disjointRight.intersectRuntimeTimestamp(dFn, 0);
            disjointLeft.intersectBuilder(disjointRight);
            Assert.assertTrue(disjointLeft.isEmptySet());
            Assert.assertEquals(1, dFn.closeCount);
            disjointLeft.clear();
            disjointRight.clear();
            Assert.assertEquals(1, dFn.closeCount);
        }

        // 3. DynamicLeafExpr AND AndExpr, and OrExpr AND AndExpr (RHS AndExpr flattening with non-static LHS)
        {
            final RuntimeIntervalModelBuilder leftLeaf = newBuilder();
            final CloseCountingFunction loFn = new CloseCountingFunction(30);
            leftLeaf.intersect(loFn, Long.MAX_VALUE, (short) 0, 0);

            final RuntimeIntervalModelBuilder rightAnd = newBuilder();
            final CloseCountingFunction hiFn = new CloseCountingFunction(60);
            rightAnd.intersect(20, 80);
            rightAnd.intersect(Long.MIN_VALUE, hiFn, (short) 0, 0);

            leftLeaf.intersectBuilder(rightAnd);
            try (RuntimeIntrinsicIntervalModel model = leftLeaf.build()) {
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 30, 60);
                loFn.value = 10;
                hiFn.value = 90;
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 20, 80);
            }
            leftLeaf.clear();
            rightAnd.clear();
            Assert.assertEquals(1, loFn.closeCount);
            Assert.assertEquals(1, hiFn.closeCount);

            final RuntimeIntervalModelBuilder leftOr = newBuilder();
            final CloseCountingFunction or1 = new CloseCountingFunction(15);
            final CloseCountingFunction or2 = new CloseCountingFunction(50);
            addDynamicOr(leftOr, or1, or2);

            final RuntimeIntervalModelBuilder rightAnd2 = newBuilder();
            final CloseCountingFunction hiFn2 = new CloseCountingFunction(60);
            rightAnd2.intersect(20, 80);
            rightAnd2.intersect(Long.MIN_VALUE, hiFn2, (short) 0, 0);

            leftOr.intersectBuilder(rightAnd2);
            try (RuntimeIntrinsicIntervalModel model = leftOr.build()) {
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 50, 50);
                or2.value = 70;
                assertIntervals(model.calculateIntervals(sqlExecutionContext));
                hiFn2.value = 75;
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 70, 70);
            }
            leftOr.clear();
            rightAnd2.clear();
            Assert.assertEquals(1, or1.closeCount);
            Assert.assertEquals(1, or2.closeCount);
            Assert.assertEquals(1, hiFn2.closeCount);
        }
    }

    @Test
    public void testIntervalExprOrFlatteningAndEagerStaticMerging() throws Exception {
        // 1. OrExpr OR OrExpr via unionBuilder (clean static unionInPlace + OrExpr flattening)
        {
            final RuntimeIntervalModelBuilder left = newBuilder();
            final CloseCountingFunction d1 = new CloseCountingFunction(30);
            left.intersect(10, 20);
            final RuntimeIntervalModelBuilder lb = newBuilder();
            lb.intersectRuntimeTimestamp(d1, 0);
            left.unionBuilder(lb, 0);

            final RuntimeIntervalModelBuilder right = newBuilder();
            final CloseCountingFunction d2 = new CloseCountingFunction(40);
            right.intersect(50, 60);
            final RuntimeIntervalModelBuilder rb = newBuilder();
            rb.intersectRuntimeTimestamp(d2, 0);
            right.unionBuilder(rb, 0);

            left.unionBuilder(right, 0);
            try (RuntimeIntrinsicIntervalModel model = left.build()) {
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 10, 20, 30, 30, 40, 40, 50, 60);
                d1.value = 15;
                d2.value = 55;
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 10, 20, 50, 60);
            }
            left.clear();
            right.clear();
            Assert.assertEquals(1, d1.closeCount);
            Assert.assertEquals(1, d2.closeCount);
        }

        // 2. Dirty leftStatic + rightStatic in unionBuilder (eager sortAndUnionInPlace)
        {
            final RuntimeIntervalModelBuilder left = newBuilder();
            final CloseCountingFunction d1 = new CloseCountingFunction(35);
            final RuntimeIntervalModelBuilder b1 = newBuilder();
            b1.intersect(50, 60);
            final RuntimeIntervalModelBuilder b2 = newBuilder();
            b2.intersectRuntimeTimestamp(d1, 0);
            final RuntimeIntervalModelBuilder b3 = newBuilder();
            b3.intersect(10, 20);
            left.appendOrBranch(b1, 0);
            left.appendOrBranch(b2, 0);
            left.appendOrBranch(b3, 0);

            final RuntimeIntervalModelBuilder right = newBuilder();
            final CloseCountingFunction d2 = new CloseCountingFunction(75);
            right.intersect(15, 25);
            final RuntimeIntervalModelBuilder rb = newBuilder();
            rb.intersectRuntimeTimestamp(d2, 0);
            right.unionBuilder(rb, 0);

            left.unionBuilder(right, 0);
            try (RuntimeIntrinsicIntervalModel model = left.build()) {
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 10, 25, 35, 35, 50, 60, 75, 75);
            }
            left.clear();
            right.clear();
            Assert.assertEquals(1, d1.closeCount);
            Assert.assertEquals(1, d2.closeCount);

            // Clean leftStatic + dirty rightStatic in unionBuilder (leftDirty == false && rightDirty == true)
            final RuntimeIntervalModelBuilder cleanLeft = newBuilder();
            final CloseCountingFunction d3 = new CloseCountingFunction(35);
            cleanLeft.intersect(15, 25);
            final RuntimeIntervalModelBuilder lb3 = newBuilder();
            lb3.intersectRuntimeTimestamp(d3, 0);
            cleanLeft.unionBuilder(lb3, 0);

            final RuntimeIntervalModelBuilder dirtyRight = newBuilder();
            final CloseCountingFunction d4 = new CloseCountingFunction(75);
            final RuntimeIntervalModelBuilder dr1 = newBuilder();
            dr1.intersect(50, 60);
            final RuntimeIntervalModelBuilder dr2 = newBuilder();
            dr2.intersectRuntimeTimestamp(d4, 0);
            final RuntimeIntervalModelBuilder dr3 = newBuilder();
            dr3.intersect(10, 20);
            dirtyRight.appendOrBranch(dr1, 0);
            dirtyRight.appendOrBranch(dr2, 0);
            dirtyRight.appendOrBranch(dr3, 0);

            cleanLeft.unionBuilder(dirtyRight, 0);
            try (RuntimeIntrinsicIntervalModel model = cleanLeft.build()) {
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 10, 25, 35, 35, 50, 60, 75, 75);
            }
            cleanLeft.clear();
            dirtyRight.clear();
            Assert.assertEquals(1, d3.closeCount);
            Assert.assertEquals(1, d4.closeCount);
        }

        // 3. Full-domain collapse in unionBuilder when leftStatic U rightStatic covers [MIN, MAX]
        {
            final RuntimeIntervalModelBuilder left = newBuilder();
            final CloseCountingFunction d1 = new CloseCountingFunction(10);
            left.intersect(Long.MIN_VALUE, 100);
            final RuntimeIntervalModelBuilder lb = newBuilder();
            lb.intersectRuntimeTimestamp(d1, 0);
            left.unionBuilder(lb, 0);

            final RuntimeIntervalModelBuilder right = newBuilder();
            final CloseCountingFunction d2 = new CloseCountingFunction(200);
            right.intersect(101, Long.MAX_VALUE);
            final RuntimeIntervalModelBuilder rb = newBuilder();
            rb.intersectRuntimeTimestamp(d2, 0);
            right.unionBuilder(rb, 0);

            left.unionBuilder(right, 0);
            Assert.assertTrue(left.isStatic());
            Assert.assertTrue(left.isFullDomain());
            Assert.assertEquals(1, d1.closeCount);
            Assert.assertEquals(1, d2.closeCount);
            left.clear();
            right.clear();
            Assert.assertEquals(1, d1.closeCount);
            Assert.assertEquals(1, d2.closeCount);
        }

        // 4. StaticIntervalsExpr OR OrExpr (both unionBuilder and appendOrBranch)
        {
            final RuntimeIntervalModelBuilder left = newBuilder();
            left.intersect(10, 20);

            final RuntimeIntervalModelBuilder right = newBuilder();
            final CloseCountingFunction d1 = new CloseCountingFunction(30);
            right.intersect(50, 60);
            final RuntimeIntervalModelBuilder rb = newBuilder();
            rb.intersectRuntimeTimestamp(d1, 0);
            right.unionBuilder(rb, 0);

            left.unionBuilder(right, 0);
            try (RuntimeIntrinsicIntervalModel model = left.build()) {
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 10, 20, 30, 30, 50, 60);
            }
            left.clear();
            right.clear();
            Assert.assertEquals(1, d1.closeCount);

            // appendOrBranch with StaticIntervalsExpr on left and OrExpr on right
            final RuntimeIntervalModelBuilder acc = newBuilder();
            final RuntimeIntervalModelBuilder sLeft = newBuilder();
            sLeft.intersect(50, 60);
            acc.appendOrBranch(sLeft, 0);
            final RuntimeIntervalModelBuilder rightOr = newBuilder();
            final CloseCountingFunction d2 = new CloseCountingFunction(30);
            rightOr.intersect(10, 20);
            final RuntimeIntervalModelBuilder rDyn = newBuilder();
            rDyn.intersectRuntimeTimestamp(d2, 0);
            rightOr.unionBuilder(rDyn, 0);
            acc.appendOrBranch(rightOr, 0);
            acc.finishOrUnion();
            try (RuntimeIntrinsicIntervalModel model = acc.build()) {
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 10, 20, 30, 30, 50, 60);
            }
            acc.clear();
            Assert.assertEquals(1, d2.closeCount);
        }

        // 5. DynamicLeafExpr OR OrExpr, dirty RHS static sort, and dirty RHS full-domain collapse
        {
            final RuntimeIntervalModelBuilder leftLeaf = newBuilder();
            final CloseCountingFunction d1 = new CloseCountingFunction(30);
            leftLeaf.intersectRuntimeTimestamp(d1, 0);

            final RuntimeIntervalModelBuilder rightOr = newBuilder();
            final CloseCountingFunction d2 = new CloseCountingFunction(70);
            rightOr.intersect(50, 60);
            final RuntimeIntervalModelBuilder rDyn = newBuilder();
            rDyn.intersectRuntimeTimestamp(d2, 0);
            rightOr.unionBuilder(rDyn, 0);

            leftLeaf.unionBuilder(rightOr, 0);
            try (RuntimeIntrinsicIntervalModel model = leftLeaf.build()) {
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 30, 30, 50, 60, 70, 70);
            }
            leftLeaf.clear();
            rightOr.clear();
            Assert.assertEquals(1, d1.closeCount);
            Assert.assertEquals(1, d2.closeCount);

            // Dirty RHS with no static on LHS: non-full-domain sorts RHS static
            final RuntimeIntervalModelBuilder leftDyn = newBuilder();
            final CloseCountingFunction d3 = new CloseCountingFunction(35);
            leftDyn.intersectRuntimeTimestamp(d3, 0);

            final RuntimeIntervalModelBuilder dirtyRight = newBuilder();
            final CloseCountingFunction d4 = new CloseCountingFunction(70);
            final RuntimeIntervalModelBuilder dr1 = newBuilder();
            dr1.intersect(50, 60);
            final RuntimeIntervalModelBuilder dr2 = newBuilder();
            dr2.intersectRuntimeTimestamp(d4, 0);
            final RuntimeIntervalModelBuilder dr3 = newBuilder();
            dr3.intersect(10, 20);
            dirtyRight.appendOrBranch(dr1, 0);
            dirtyRight.appendOrBranch(dr2, 0);
            dirtyRight.appendOrBranch(dr3, 0);

            leftDyn.unionBuilder(dirtyRight, 0);
            try (RuntimeIntrinsicIntervalModel model = leftDyn.build()) {
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 10, 20, 35, 35, 50, 60, 70, 70);
            }
            leftDyn.clear();
            dirtyRight.clear();
            Assert.assertEquals(1, d3.closeCount);
            Assert.assertEquals(1, d4.closeCount);

            // Dirty RHS full-domain collapse when LHS has no static intervals
            final RuntimeIntervalModelBuilder leftDyn2 = newBuilder();
            final CloseCountingFunction d5 = new CloseCountingFunction(35);
            leftDyn2.intersectRuntimeTimestamp(d5, 0);
            final CloseCountingFunction d6 = new CloseCountingFunction(45);
            final RuntimeIntervalModelBuilder dirtyFullRight = newDirtyFullDomainOrBuilder(d6);

            leftDyn2.unionBuilder(dirtyFullRight, 0);
            Assert.assertTrue(leftDyn2.isStatic());
            Assert.assertTrue(leftDyn2.isFullDomain());
            Assert.assertEquals(1, d5.closeCount);
            Assert.assertEquals(1, d6.closeCount);
            leftDyn2.clear();
            dirtyFullRight.clear();
            Assert.assertEquals(1, d5.closeCount);
            Assert.assertEquals(1, d6.closeCount);
        }
    }

    @Test
    public void testTreeModeBuilderMergeSubtractUnionAndBetween() throws Exception {
        // 1. merge(RuntimeIntervalModel, loOffset, hiOffset) when slave is in tree mode
        {
            final RuntimeIntervalModelBuilder masterBuilder = newBuilder();
            masterBuilder.intersect(100, 200);
            try (RuntimeIntrinsicIntervalModel masterModel = masterBuilder.build()) {
                masterBuilder.clear();

                final RuntimeIntervalModelBuilder slaveBuilder = newBuilder();
                final CloseCountingFunction d1 = new CloseCountingFunction(150);
                final CloseCountingFunction d2 = new CloseCountingFunction(500);
                addDynamicOr(slaveBuilder, d1, d2);
                slaveBuilder.merge((RuntimeIntervalModel) masterModel, 10, 20);

                try (RuntimeIntrinsicIntervalModel slaveModel = slaveBuilder.build()) {
                    assertIntervals(slaveModel.calculateIntervals(sqlExecutionContext), 150, 150);
                    d1.value = 50;
                    assertIntervals(slaveModel.calculateIntervals(sqlExecutionContext));
                    d1.value = 90;
                    d2.value = 220;
                    assertIntervals(slaveModel.calculateIntervals(sqlExecutionContext), 90, 90, 220, 220);
                }
                slaveBuilder.clear();
                Assert.assertEquals(1, d1.closeCount);
                Assert.assertEquals(1, d2.closeCount);

                // Disjoint merge on tree-mode slave with static prefix collapses to empty
                final RuntimeIntervalModelBuilder disjointSlave = newBuilder();
                final CloseCountingFunction d3 = new CloseCountingFunction(350);
                final CloseCountingFunction d4 = new CloseCountingFunction(360);
                addDynamicOr(disjointSlave, d3, d4);
                disjointSlave.intersect(300, 400);
                disjointSlave.merge((RuntimeIntervalModel) masterModel, 10, 20);
                Assert.assertTrue(disjointSlave.isEmptySet());
                Assert.assertEquals(1, d3.closeCount);
                Assert.assertEquals(1, d4.closeCount);
                disjointSlave.clear();
                Assert.assertEquals(1, d3.closeCount);
                Assert.assertEquals(1, d4.closeCount);
            }
        }

        // 2. subtractIntervals(LongList) in tree mode
        {
            final RuntimeIntervalModelBuilder builder = newFailingBuilder();
            final long day1End = MicrosFormatUtils.parseTimestamp("2024-01-01T23:59:59.999999Z");
            final long day2Start = MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z");
            final long day2Mid = MicrosFormatUtils.parseTimestamp("2024-01-02T12:00:00.000000Z");
            final long day3Start = MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z");

            final CloseCountingFunction d1 = new CloseCountingFunction(day2Mid);
            final CloseCountingFunction d2 = new CloseCountingFunction(day3Start);
            addDynamicOr(builder, d1, d2);
            applySearch(builder, IntervalOperation.SUBTRACT, "2024-01-02", 0);

            try (RuntimeIntrinsicIntervalModel model = builder.build()) {
                assertIntervals(model.calculateIntervals(sqlExecutionContext), day3Start, day3Start);
                d1.value = day1End;
                d2.value = day2Start;
                assertIntervals(model.calculateIntervals(sqlExecutionContext), day1End, day1End);
            }
            builder.clear();
            Assert.assertEquals(1, d1.closeCount);
            Assert.assertEquals(1, d2.closeCount);
        }

        // 3. union(long, long), unionPoints(LongList), and unionIntervals(LongList) in tree mode
        {
            final RuntimeIntervalModelBuilder builder = newFailingBuilder();
            final long day2Start = MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z");
            final long day2End = MicrosFormatUtils.parseTimestamp("2024-01-02T23:59:59.999999Z");
            final CloseCountingFunction d1 = new CloseCountingFunction(50);
            final CloseCountingFunction d2 = new CloseCountingFunction(300);
            addDynamicOr(builder, d1, d2);
            builder.union(100, 200);
            builder.unionPoints(new LongList(new long[]{400, 75, 400}));
            applySearch(builder, IntervalOperation.UNION, "2024-01-02", 0);

            try (RuntimeIntrinsicIntervalModel model = builder.build()) {
                assertIntervals(
                        model.calculateIntervals(sqlExecutionContext),
                        50, 50,
                        75, 75,
                        100, 200,
                        300, 300,
                        400, 400,
                        day2Start, day2End
                );
            }
            builder.clear();
            Assert.assertEquals(1, d1.closeCount);
            Assert.assertEquals(1, d2.closeCount);
        }

        // 4. Semi-dynamic BETWEEN and NOT BETWEEN in tree mode (regular + CURSOR endpoint)
        {
            final RuntimeIntervalModelBuilder builder = newBuilder();
            final CloseCountingFunction geFn = new CloseCountingFunction(150);
            final CloseCountingFunction leFn = new CloseCountingFunction(120);
            builder.intersect(geFn, Long.MAX_VALUE, (short) 0, 0);
            final RuntimeIntervalModelBuilder leBranch = newBuilder();
            leBranch.intersect(Long.MIN_VALUE, leFn, (short) 0, 0);
            builder.unionBuilder(leBranch, 0);

            final CloseCountingFunction hiBound = new CloseCountingFunction(200);
            builder.setBetweenNegated(false);
            builder.setBetweenBoundary(100, 100);
            builder.setBetweenBoundary(hiBound, 0);

            try (RuntimeIntrinsicIntervalModel model = builder.build()) {
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 100, 120, 150, 200);
                // Reversed bounds: BETWEEN 100 AND 50 => [50, 100]
                hiBound.value = 50;
                geFn.value = 80;
                leFn.value = 60;
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 50, 60, 80, 100);
                // NULL dynamic bound collapses BETWEEN to empty
                hiBound.value = Numbers.LONG_NULL;
                assertIntervals(model.calculateIntervals(sqlExecutionContext));
            }
            builder.clear();
            Assert.assertEquals(1, geFn.closeCount);
            Assert.assertEquals(1, leFn.closeCount);
            Assert.assertEquals(1, hiBound.closeCount);

            // NOT BETWEEN semi-dynamic in tree mode
            final RuntimeIntervalModelBuilder notBetweenBuilder = newBuilder();
            final CloseCountingFunction nbGe = new CloseCountingFunction(150);
            final CloseCountingFunction nbLe = new CloseCountingFunction(120);
            notBetweenBuilder.intersect(nbGe, Long.MAX_VALUE, (short) 0, 0);
            final RuntimeIntervalModelBuilder nbLeBranch = newBuilder();
            nbLeBranch.intersect(Long.MIN_VALUE, nbLe, (short) 0, 0);
            notBetweenBuilder.unionBuilder(nbLeBranch, 0);

            final CloseCountingFunction nbBound = new CloseCountingFunction(200);
            notBetweenBuilder.setBetweenNegated(true);
            notBetweenBuilder.setBetweenBoundary(nbBound, 0);
            notBetweenBuilder.setBetweenBoundary(100, 100);

            try (RuntimeIntrinsicIntervalModel model = notBetweenBuilder.build()) {
                assertIntervals(model.calculateIntervals(sqlExecutionContext), Long.MIN_VALUE, 99, 201, Long.MAX_VALUE);
                nbBound.value = Numbers.LONG_NULL;
                assertIntervals(model.calculateIntervals(sqlExecutionContext), Long.MIN_VALUE, 120, 150, Long.MAX_VALUE);
            }
            notBetweenBuilder.clear();
            Assert.assertEquals(1, nbGe.closeCount);
            Assert.assertEquals(1, nbLe.closeCount);
            Assert.assertEquals(1, nbBound.closeCount);

            // Semi-dynamic BETWEEN with CURSOR endpoint in tree mode preserves error position
            final RuntimeIntervalModelBuilder cursorSemiBuilder = newBuilder();
            final CloseCountingFunction c1 = new CloseCountingFunction(100);
            final CloseCountingFunction c2 = new CloseCountingFunction(200);
            addDynamicOr(cursorSemiBuilder, c1, c2);
            final TimestampRowsCursorFunction multiRowCursor = new TimestampRowsCursorFunction(100, 200);
            cursorSemiBuilder.setBetweenNegated(false);
            cursorSemiBuilder.setBetweenBoundary(50, 50);
            cursorSemiBuilder.setBetweenBoundary(multiRowCursor, 42);
            try (RuntimeIntrinsicIntervalModel model = cursorSemiBuilder.build()) {
                assertMultiRowCursorError(model, 42);
            }
            cursorSemiBuilder.clear();
            Assert.assertEquals(1, c1.closeCount);
            Assert.assertEquals(1, c2.closeCount);
            Assert.assertEquals(1, multiRowCursor.closeCount);
        }

        // 5. Dynamic BETWEEN and NOT BETWEEN in tree mode: shared endpoint (func1 == func2) and separate CURSOR endpoints
        {
            // Shared endpoint BETWEEN
            final RuntimeIntervalModelBuilder sharedBetween = newBuilder();
            final CloseCountingFunction d1 = new CloseCountingFunction(100);
            final CloseCountingFunction d2 = new CloseCountingFunction(200);
            addDynamicOr(sharedBetween, d1, d2);
            final CloseCountingFunction sameFn = new CloseCountingFunction(100);
            sharedBetween.setBetweenNegated(false);
            sharedBetween.setBetweenBoundary(sameFn, 0);
            sharedBetween.setBetweenBoundary(sameFn, 0);
            try (RuntimeIntrinsicIntervalModel model = sharedBetween.build()) {
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 100, 100);
                sameFn.value = 150;
                assertIntervals(model.calculateIntervals(sqlExecutionContext));
            }
            sharedBetween.clear();
            Assert.assertEquals(1, d1.closeCount);
            Assert.assertEquals(1, d2.closeCount);
            Assert.assertEquals(1, sameFn.closeCount);

            // Shared endpoint NOT BETWEEN with CURSOR function
            final RuntimeIntervalModelBuilder sharedNotBetween = newBuilder();
            final CloseCountingFunction nd1 = new CloseCountingFunction(100);
            final CloseCountingFunction nd2 = new CloseCountingFunction(200);
            addDynamicOr(sharedNotBetween, nd1, nd2);
            final TimestampRowsCursorFunction sameCursor = new TimestampRowsCursorFunction(100);
            sharedNotBetween.setBetweenNegated(true);
            sharedNotBetween.setBetweenBoundary(sameCursor, 17);
            sharedNotBetween.setBetweenBoundary(sameCursor, 17);
            try (RuntimeIntrinsicIntervalModel model = sharedNotBetween.build()) {
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 200, 200);
            }
            sharedNotBetween.clear();
            Assert.assertEquals(1, nd1.closeCount);
            Assert.assertEquals(1, nd2.closeCount);
            Assert.assertEquals(1, sameCursor.closeCount);

            // Separate CURSOR endpoints NOT BETWEEN
            final RuntimeIntervalModelBuilder sepNotBetween = newBuilder();
            final CloseCountingFunction sd1 = new CloseCountingFunction(100);
            final CloseCountingFunction sd2 = new CloseCountingFunction(250);
            addDynamicOr(sepNotBetween, sd1, sd2);
            final TimestampRowsCursorFunction cur1 = new TimestampRowsCursorFunction(50);
            final TimestampRowsCursorFunction cur2 = new TimestampRowsCursorFunction(150);
            sepNotBetween.setBetweenNegated(true);
            sepNotBetween.setBetweenBoundary(cur1, 21);
            sepNotBetween.setBetweenBoundary(cur2, 33);
            try (RuntimeIntrinsicIntervalModel model = sepNotBetween.build()) {
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 250, 250);
            }
            sepNotBetween.clear();
            Assert.assertEquals(1, sd1.closeCount);
            Assert.assertEquals(1, sd2.closeCount);
            Assert.assertEquals(1, cur1.closeCount);
            Assert.assertEquals(1, cur2.closeCount);
        }

        // 6. mergeWithAddMethod into a tree-mode destination
        {
            final RuntimeIntervalModelBuilder destination = newBuilder();
            final RuntimeIntervalModelBuilder b1 = newBuilder();
            final CloseCountingFunction d1 = new CloseCountingFunction(MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z"));
            b1.intersectRuntimeTimestamp(d1, 0);
            final RuntimeIntervalModelBuilder b2 = newBuilder();
            final CloseCountingFunction d2 = new CloseCountingFunction(MicrosFormatUtils.parseTimestamp("2024-01-05T00:00:00.000000Z"));
            b2.intersectRuntimeTimestamp(d2, 0);
            destination.appendOrBranch(b1, 0);
            destination.appendOrBranch(b2, 0);
            destination.finishOrUnion();

            final RuntimeIntervalModelBuilder source = newBuilder();
            source.intersect(
                    MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z"),
                    MicrosFormatUtils.parseTimestamp("2024-01-03T23:59:59.999999Z")
            );

            Assert.assertTrue(destination.mergeWithAddMethod(
                    source,
                    ColumnType.getTimestampDriver(ColumnType.TIMESTAMP).getAddMethod('d'),
                    -1,
                    true,
                    ColumnType.getTimestampDriver(ColumnType.TIMESTAMP).getMaxDesignatedTimestamp()
            ));

            try (RuntimeIntrinsicIntervalModel model = destination.build()) {
                destination.clear();
                source.clear();
                assertIntervals(model.calculateIntervals(sqlExecutionContext), d1.value, d1.value);
                d1.value = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
                assertIntervals(model.calculateIntervals(sqlExecutionContext));
            }
            Assert.assertEquals(1, d1.closeCount);
            Assert.assertEquals(1, d2.closeCount);
        }
    }

    private static void addDynamicOr(RuntimeIntervalModelBuilder builder, Function... terms) {
        builder.intersectRuntimeTimestamp(terms[0], 0);
        for (int i = 1; i < terms.length; i++) {
            final RuntimeIntervalModelBuilder branch = newBuilder();
            branch.intersectRuntimeTimestamp(terms[i], 0);
            builder.unionBuilder(branch, 0);
        }
    }

    private static void assertIntervals(LongList actual, long... expected) {
        Assert.assertEquals("interval boundary count mismatch", expected.length, actual.size());
        for (int i = 0; i < expected.length; i++) {
            Assert.assertEquals("interval element " + i, expected[i], actual.getQuick(i));
        }
    }

    private static void assertMultiRowCursorError(RuntimeIntrinsicIntervalModel model, int expectedPosition) {
        try {
            model.calculateIntervals(sqlExecutionContext);
            Assert.fail("multi-row scalar sub-query must be rejected");
        } catch (SqlException e) {
            Assert.assertEquals(expectedPosition, e.getPosition());
            TestUtils.assertContains(e.getFlyweightMessage(), "scalar sub-query returned more than one row");
        }
    }

    private static ReservationFailingBuilder newDirtyFullDomainOrBuilder(Function existing) {
        final ReservationFailingBuilder builder = newFailingBuilder();
        final RuntimeIntervalModelBuilder b1 = newBuilder();
        b1.intersect(Long.MIN_VALUE, 100);
        final RuntimeIntervalModelBuilder b2 = newBuilder();
        b2.intersectRuntimeTimestamp(existing, 0);
        final RuntimeIntervalModelBuilder b3 = newBuilder();
        b3.intersect(101, Long.MAX_VALUE);
        builder.appendOrBranch(b1, 0);
        builder.appendOrBranch(b2, 0);
        builder.appendOrBranch(b3, 0);
        return builder;
    }

    private static TimestampMonotonicInverter newMonotonicInverter(
            Function head,
            Function loBound,
            Function hiBound,
            boolean isBetween
    ) {
        return new TimestampMonotonicInverter(
                head,
                loBound,
                (short) 0,
                Long.MIN_VALUE,
                hiBound,
                (short) 0,
                Long.MAX_VALUE,
                isBetween,
                false,
                ColumnType.getTimestampDriver(ColumnType.TIMESTAMP)
        );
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
        int cursorClosedCount;
        int initCount;

        CloseCountingCursorFunction() {
            this(new GenericRecordMetadata());
        }

        CloseCountingCursorFunction(GenericRecordMetadata metadata) {
            super(new EmptyTableRecordCursorFactory(metadata));
        }

        @Override
        public void close() {
            closeCount++;
            super.close();
        }

        @Override
        public void cursorClosed() {
            cursorClosedCount++;
            super.cursorClosed();
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            initCount++;
            super.init(symbolTableSource, executionContext);
        }
    }

    private static class CloseCountingFunction extends TimestampFunction {
        int closeCount;
        int cursorClosedCount;
        int initCount;
        long value;

        CloseCountingFunction() {
            this(0);
        }

        CloseCountingFunction(long value) {
            super(ColumnType.TIMESTAMP);
            this.value = value;
        }

        @Override
        public void close() {
            closeCount++;
        }

        @Override
        public void cursorClosed() {
            cursorClosedCount++;
        }

        @Override
        public long getTimestamp(Record rec) {
            return value;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
            initCount++;
        }

        @Override
        public boolean isRuntimeConstant() {
            return true;
        }
    }

    private static class CloseCountingIntervalFunction extends IntervalFunction {
        private final Interval interval = new Interval();
        int closeCount;
        int cursorClosedCount;

        CloseCountingIntervalFunction(long lo, long hi) {
            super(ColumnType.INTERVAL_TIMESTAMP_MICRO);
            this.interval.of(lo, hi);
        }

        @Override
        public void close() {
            closeCount++;
        }

        @Override
        public void cursorClosed() {
            cursorClosedCount++;
        }

        @Override
        public Interval getInterval(Record rec) {
            return interval;
        }

        @Override
        public boolean isRuntimeConstant() {
            return true;
        }
    }

    private static class ShiftMonotonicFunction extends TimestampFunction implements MonotonicTimestampFunction {
        private final long shift;
        int closeCount;

        ShiftMonotonicFunction(long shift) {
            super(ColumnType.TIMESTAMP);
            this.shift = shift;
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
        public Function getTimestampArg() {
            return null;
        }

        @Override
        public int invertTimestampInterval(Interval io) {
            return MonotonicTimestampFunction.invertConstantShift(io, shift, shiftInputCeiling(ColumnType.TIMESTAMP));
        }
    }

    private static class TimestampRowsCursorFunction extends CursorFunction {
        int closeCount;
        int cursorClosedCount;

        TimestampRowsCursorFunction(long... timestamps) {
            super(new TimestampRowsFactory(timestamps));
        }

        @Override
        public void close() {
            closeCount++;
            super.close();
        }

        @Override
        public void cursorClosed() {
            cursorClosedCount++;
            super.cursorClosed();
        }

        private static final class TimestampRowsFactory extends AbstractRecordCursorFactory {
            private final long[] timestamps;

            private TimestampRowsFactory(long... timestamps) {
                super(timestampMetadata());
                this.timestamps = timestamps;
            }

            @Override
            public RecordCursor getCursor(SqlExecutionContext executionContext) {
                return new NoRandomAccessRecordCursor() {
                    private int index = -1;
                    private final Record record = new Record() {
                        @Override
                        public long getTimestamp(int col) {
                            return timestamps[index];
                        }
                    };

                    @Override
                    public void close() {
                    }

                    @Override
                    public Record getRecord() {
                        return record;
                    }

                    @Override
                    public boolean hasNext() {
                        return ++index < timestamps.length;
                    }

                    @Override
                    public long preComputedStateSize() {
                        return 0;
                    }

                    @Override
                    public long size() {
                        return timestamps.length;
                    }

                    @Override
                    public void toTop() {
                        index = -1;
                    }
                };
            }

            @Override
            public boolean recordCursorSupportsRandomAccess() {
                return false;
            }

            @Override
            public void toPlan(PlanSink sink) {
                sink.type("timestamp-rows");
            }

            private static GenericRecordMetadata timestampMetadata() {
                final GenericRecordMetadata metadata = new GenericRecordMetadata();
                metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
                return metadata;
            }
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
        boolean isNextTreeReserveFailing;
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

        @Override
        protected void reserveTreeNode() {
            if (isNextTreeReserveFailing) {
                isNextTreeReserveFailing = false;
                throw new RuntimeException("injected tree reservation failure");
            }
        }

        LongList staticIntervals() {
            return copyStaticIntervals();
        }

        int staticIntervalsSize() {
            return copyStaticIntervals().size();
        }
    }
}
