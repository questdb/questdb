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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.griffin.engine.functions.ScalarSubQueryTimestampFunction;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.engine.functions.bind.IndexedParameterLinkFunction;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.constants.TimestampConstant;
import io.questdb.griffin.model.IntervalDynamicIndicator;
import io.questdb.griffin.model.IntervalOperation;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.griffin.model.RuntimeIntervalModel;
import io.questdb.griffin.model.RuntimeIntervalModelBuilder;
import io.questdb.griffin.model.RuntimeIntrinsicIntervalModel;
import io.questdb.griffin.model.ScalarTimestampBoundHolder;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * Covers sparse cursor-position handling, flat dynamic interval evaluation, and composable
 * {@code IntervalExpr} tree evaluation in {@link RuntimeIntervalModel}.
 */
public class RuntimeIntervalModelTest extends AbstractCairoTest {
    private static final long DAY_MICROS = 86_400_000_000L;
    private static final long DAY_NANOS = 86_400_000_000_000L;

    @Test
    public void testAllIntervalsHitOnePartitionCorrectnessMatrix() {
        assertOnePartition(ColumnType.TIMESTAMP, new LongList(), true);
        assertOnePartition(ColumnType.TIMESTAMP, new LongList(new long[]{1_000, 1_000}), true);
        assertOnePartition(ColumnType.TIMESTAMP, new LongList(new long[]{1_000, 2_000, 4_000, 5_000}), true);
        assertOnePartition(ColumnType.TIMESTAMP, new LongList(new long[]{1_000, 2_000, DAY_MICROS + 1, DAY_MICROS + 2}), false);
        assertOnePartition(ColumnType.TIMESTAMP, new LongList(new long[]{DAY_MICROS - 1, DAY_MICROS - 1}), true);
        assertOnePartition(ColumnType.TIMESTAMP, new LongList(new long[]{DAY_MICROS - 1, DAY_MICROS}), false);
        assertOnePartition(ColumnType.TIMESTAMP, new LongList(new long[]{-2_000, -1_000, 0, 1_000}), true);
        assertOnePartition(ColumnType.TIMESTAMP, new LongList(new long[]{Long.MIN_VALUE, Long.MAX_VALUE}), false);
        assertOnePartition(ColumnType.TIMESTAMP_NANO, new LongList(new long[]{DAY_NANOS - 1, DAY_NANOS}), false);
        // Adding three days to align the epoch with Monday would overflow at the second tick.
        assertLastWeek(ColumnType.TIMESTAMP, DAY_MICROS);
        assertLastWeek(ColumnType.TIMESTAMP_NANO, DAY_NANOS);
    }

    @Test
    public void testAllIntervalsHitOnePartitionDynamicModelsStayConservative() throws Exception {
        assertMemoryLeak(() -> {
            assertDynamicModel(ColumnType.TIMESTAMP, 1_000, 2_000);
            assertDynamicModel(ColumnType.TIMESTAMP, 1_000, DAY_MICROS + 1);
            assertDynamicModel(ColumnType.TIMESTAMP_NANO, 1_000, 2_000);
            assertDynamicModel(ColumnType.TIMESTAMP_NANO, 1_000, DAY_NANOS + 1);
        });
    }

    @Test
    public void testAllIntervalsHitOnePartitionUsesConstantFloorCalls() {
        final CountingTimestampDriver driver = new CountingTimestampDriver();
        final RuntimeIntervalModel model = new RuntimeIntervalModel(
                driver.driver,
                PartitionBy.DAY,
                new LongList(new long[]{1_000, 2_000, 4_000, 5_000, 7_000, 8_000, 10_000, 11_000})
        );
        Assert.assertTrue(model.allIntervalsHitOnePartition());
        Assert.assertEquals(2, driver.floorCallCount);
    }

    @Test
    public void testCloseAttemptsEveryFunctionAndPreservesFirstFailure() throws Exception {
        assertMemoryLeak(() -> {
            final RuntimeException firstFailure = new RuntimeException("first");
            final RuntimeException laterFailure = new RuntimeException("later");
            final CloseCountingFunction first = new CloseCountingFunction(firstFailure);
            final CloseCountingFunction second = new CloseCountingFunction(null);
            final CloseCountingFunction third = new CloseCountingFunction(laterFailure);
            final CloseCountingFunction fourth = new CloseCountingFunction(null);
            final ObjList<Function> dynamicFunctions = new ObjList<>();
            dynamicFunctions.add(first);
            dynamicFunctions.add(second);
            dynamicFunctions.add(null);
            dynamicFunctions.add(third);
            dynamicFunctions.add(fourth);
            final RuntimeIntervalModel model = new RuntimeIntervalModel(
                    ColumnType.getTimestampDriver(ColumnType.TIMESTAMP),
                    PartitionBy.DAY,
                    new LongList(),
                    dynamicFunctions
            );

            try {
                model.close();
                Assert.fail("close must propagate the first failure");
            } catch (RuntimeException e) {
                Assert.assertSame(firstFailure, e);
                Assert.assertArrayEquals(new Throwable[]{laterFailure}, e.getSuppressed());
            }

            Assert.assertEquals(1, first.closeCount);
            Assert.assertEquals(1, second.closeCount);
            Assert.assertEquals(1, third.closeCount);
            Assert.assertEquals(1, fourth.closeCount);
            for (int i = 0, n = dynamicFunctions.size(); i < n; i++) {
                Assert.assertNull(dynamicFunctions.getQuick(i));
            }

            model.close();
            Assert.assertEquals(1, first.closeCount);
            Assert.assertEquals(1, second.closeCount);
            Assert.assertEquals(1, third.closeCount);
            Assert.assertEquals(1, fourth.closeCount);
            Assert.assertArrayEquals(new Throwable[]{laterFailure}, firstFailure.getSuppressed());
        });
    }

    @Test
    public void testDeterminismClassificationSkipsStaticPlaceholder() throws Exception {
        assertMemoryLeak(() -> {
            final RuntimeIntervalModelBuilder builder = new RuntimeIntervalModelBuilder();
            builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            builder.intersectRuntimeTimestamp(
                    TimestampConstant.newInstance(5_000L, ColumnType.TIMESTAMP),
                    0
            );
            builder.intersect(1_000L, 10_000L);
            try (RuntimeIntervalModel model = (RuntimeIntervalModel) builder.build()) {
                builder.clear();
                Assert.assertEquals(2, model.getDynamicRangeList().size());
                Assert.assertNull(model.getDynamicRangeList().getQuick(1));
                Assert.assertFalse(model.isNonDeterministic());
            }

            assertNonDeterministicClassification();
        });
    }

    @Test
    public void testDynamicIntervalWithNullPositionList() throws Exception {
        assertMemoryLeak(() -> {
            final LongList intervals = new LongList();
            IntervalUtils.encodeInterval(
                    1_000L,
                    0,
                    (short) 0,
                    IntervalDynamicIndicator.IS_HI_DYNAMIC,
                    IntervalOperation.INTERSECT,
                    intervals
            );
            final ObjList<Function> dynamicFunctions = new ObjList<>();
            dynamicFunctions.add(TimestampConstant.newInstance(5_000L, ColumnType.TIMESTAMP));
            // legacy constructor: no position list at all
            try (RuntimeIntervalModel model = new RuntimeIntervalModel(
                    ColumnType.getTimestampDriver(ColumnType.TIMESTAMP),
                    PartitionBy.DAY,
                    intervals,
                    dynamicFunctions
            )) {
                final LongList out = model.calculateIntervals(sqlExecutionContext);
                Assert.assertEquals(2, out.size());
                Assert.assertEquals(1_000L, out.getQuick(0));
                Assert.assertEquals(5_000L, out.getQuick(1));
            }
        });
    }

    @Test
    public void testDynamicIntervalWithShortPositionList() throws Exception {
        assertMemoryLeak(() -> {
            final LongList intervals = new LongList();
            IntervalUtils.encodeInterval(
                    2_000L,
                    0,
                    (short) 0,
                    IntervalDynamicIndicator.IS_HI_DYNAMIC,
                    IntervalOperation.INTERSECT,
                    intervals
            );
            final ObjList<Function> dynamicFunctions = new ObjList<>();
            dynamicFunctions.add(TimestampConstant.newInstance(7_000L, ColumnType.TIMESTAMP));
            // No cursor positions are needed for a timestamp function.
            try (RuntimeIntervalModel model = new RuntimeIntervalModel(
                    ColumnType.getTimestampDriver(ColumnType.TIMESTAMP),
                    PartitionBy.DAY,
                    intervals,
                    dynamicFunctions,
                    new IntList()
            )) {
                final LongList out = model.calculateIntervals(sqlExecutionContext);
                Assert.assertEquals(2, out.size());
                Assert.assertEquals(2_000L, out.getQuick(0));
                Assert.assertEquals(7_000L, out.getQuick(1));
            }
        });
    }

    @Test
    public void testDynamicTypeLookedUpOncePerEndpointAndExecution() throws Exception {
        assertMemoryLeak(() -> {
            final CountingTypeFunction timestampFunction = new CountingTypeFunction(ColumnType.TIMESTAMP, 5_000L, null);
            assertTypeLookups(timestampFunction, 2);
            Assert.assertEquals(1, timestampFunction.typeCallCount);

            final CountingTypeFunction nullStringFunction = new CountingTypeFunction(ColumnType.STRING, 0, null);
            assertTypeLookups(nullStringFunction, 0);
            Assert.assertEquals(1, nullStringFunction.typeCallCount);
        });
    }

    // An intersection that produced no overlap is an ESTABLISHED empty set, not "nothing applied".
    // Both states report divider == 0, so negatedNothing() must disambiguate them via
    // firstFuncApplied; keying on divider alone re-seeded the full domain and resurrected every
    // row of an identically-false predicate. This facet needs no union run to trigger.
    @Test
    public void testEstablishedEmptyIntersectionFollowedByNegatedNullStaysEmpty() throws Exception {
        assertMemoryLeak(() -> {
            final LongList intervals = new LongList();
            final ObjList<Function> dynamicFunctions = new ObjList<>();
            // [1000,1000] INTERSECT [2000,2000] = empty, and the accumulator collapses to size 0
            for (long value : new long[]{1_000L, 2_000L}) {
                encodeIntersectPointLeaf(intervals);
                dynamicFunctions.add(TimestampConstant.newInstance(value, ColumnType.TIMESTAMP));
            }
            encodeSubtractPointLeaf(intervals);
            dynamicFunctions.add(TimestampConstant.TIMESTAMP_MICRO_NULL);
            try (RuntimeIntervalModel model = new RuntimeIntervalModel(
                    ColumnType.getTimestampDriver(ColumnType.TIMESTAMP),
                    PartitionBy.DAY,
                    intervals,
                    dynamicFunctions
            )) {
                // empty MINUS empty = empty
                assertIntervals(model.calculateIntervals(sqlExecutionContext));
            }
        });
    }

    @Test
    public void testFlatModeEarlyEmptyShortCircuitInitializesSharedBoundHolders() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table bound_tbl as (select 5000::timestamp ts from long_sequence(1))");

            // 1. NULL dynamic bound short-circuits flat loop -> later shared holder still publishes
            try (var factory = select("select ts from bound_tbl")) {
                final ScalarTimestampBoundHolder holder = new ScalarTimestampBoundHolder(ColumnType.TIMESTAMP);
                final ScalarSubQueryTimestampFunction ssf = new ScalarSubQueryTimestampFunction(
                        new CursorFunction(factory),
                        0
                );
                ssf.setPublishHolder(holder);

                final RuntimeIntervalModelBuilder builder = new RuntimeIntervalModelBuilder();
                builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
                builder.intersectRuntimeTimestamp(new IndexedParameterLinkFunction(0, ColumnType.TIMESTAMP, 0), 0);
                builder.intersect(ssf, Long.MAX_VALUE, (short) 0, 0);

                try (RuntimeIntrinsicIntervalModel model = builder.build()) {
                    builder.clear();
                    bindVariableService.clear();
                    bindVariableService.setTimestamp(0, Numbers.LONG_NULL);
                    assertIntervals(model.calculateIntervals(sqlExecutionContext));
                    Assert.assertTrue(holder.isPublished());
                    Assert.assertEquals(5_000L, holder.value());
                }
            }

            // 2. Strict > Long.MAX_VALUE bound short-circuits flat loop -> later shared holder still publishes
            try (var factory = select("select ts from bound_tbl")) {
                final ScalarTimestampBoundHolder holder = new ScalarTimestampBoundHolder(ColumnType.TIMESTAMP);
                final ScalarSubQueryTimestampFunction ssf = new ScalarSubQueryTimestampFunction(
                        new CursorFunction(factory),
                        0
                );
                ssf.setPublishHolder(holder);

                final RuntimeIntervalModelBuilder builder = new RuntimeIntervalModelBuilder();
                builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
                builder.intersect(new IndexedParameterLinkFunction(0, ColumnType.TIMESTAMP, 0), Long.MAX_VALUE, (short) 1, 0);
                builder.intersect(ssf, Long.MAX_VALUE, (short) 0, 0);

                try (RuntimeIntrinsicIntervalModel model = builder.build()) {
                    builder.clear();
                    bindVariableService.clear();
                    bindVariableService.setTimestamp(0, Long.MAX_VALUE);
                    assertIntervals(model.calculateIntervals(sqlExecutionContext));
                    Assert.assertTrue(holder.isPublished());
                    Assert.assertEquals(5_000L, holder.value());
                }
            }

            // 3. NULL runtime interval text short-circuits flat loop -> later shared holder still publishes
            try (var factory = select("select ts from bound_tbl")) {
                final ScalarTimestampBoundHolder holder = new ScalarTimestampBoundHolder(ColumnType.TIMESTAMP);
                final ScalarSubQueryTimestampFunction ssf = new ScalarSubQueryTimestampFunction(
                        new CursorFunction(factory),
                        0
                );
                ssf.setPublishHolder(holder);

                final RuntimeIntervalModelBuilder builder = new RuntimeIntervalModelBuilder();
                builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
                builder.intersectRuntimeIntervals(StrConstant.NULL, 12);
                builder.intersect(ssf, Long.MAX_VALUE, (short) 0, 0);

                try (RuntimeIntrinsicIntervalModel model = builder.build()) {
                    builder.clear();
                    assertIntervals(model.calculateIntervals(sqlExecutionContext));
                    Assert.assertTrue(holder.isPublished());
                    Assert.assertEquals(5_000L, holder.value());
                }
            }
        });
    }

    @Test
    public void testIntervalExprAndAppendPreserveDynamic() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Two dynamic bounds followed by a static interval inside flat mode, promoted to
            //    tree mode via OR: exercises AndExpr.staticIntervals == null in andAppendPreserveDynamic.
            final RuntimeIntervalModelBuilder branch1 = new RuntimeIntervalModelBuilder();
            branch1.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            branch1.intersect(new IndexedParameterLinkFunction(0, ColumnType.TIMESTAMP, 0), Long.MAX_VALUE, (short) 0, 0);
            branch1.intersect(Long.MIN_VALUE, new IndexedParameterLinkFunction(1, ColumnType.TIMESTAMP, 0), (short) 0, 0);
            branch1.intersect(Long.MIN_VALUE, 500L);

            final RuntimeIntervalModelBuilder branch2 = new RuntimeIntervalModelBuilder();
            branch2.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            branch2.intersect(1_000L, 1_000L);

            branch1.unionBuilder(branch2, 0);

            try (RuntimeIntrinsicIntervalModel model = branch1.build()) {
                branch1.clear();
                bindVariableService.clear();
                // Static upper bound 500 clips $2 = 700
                bindVariableService.setTimestamp(0, 100L);
                bindVariableService.setTimestamp(1, 700L);
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 100L, 500L, 1_000L, 1_000L);

                // Dynamic lower bound 600 exceeds static upper bound 500 -> branch1 empty, branch2 survives
                bindVariableService.setTimestamp(0, 600L);
                bindVariableService.setTimestamp(1, 700L);
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 1_000L, 1_000L);

                // Dynamic $2 = 300 narrower than static upper bound 500
                bindVariableService.setTimestamp(0, 100L);
                bindVariableService.setTimestamp(1, 300L);
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 100L, 300L, 1_000L, 1_000L);

                // NULL dynamic bound collapses branch1 -> branch2 survives
                bindVariableService.setTimestamp(0, Numbers.LONG_NULL);
                bindVariableService.setTimestamp(1, 300L);
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 1_000L, 1_000L);
            }

            // 2. Two dynamic bounds followed by two static intervals (non-empty and disjoint intersections)
            final RuntimeIntervalModelBuilder twoStaticBranch = new RuntimeIntervalModelBuilder();
            twoStaticBranch.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            twoStaticBranch.intersect(new IndexedParameterLinkFunction(0, ColumnType.TIMESTAMP, 0), Long.MAX_VALUE, (short) 0, 0);
            twoStaticBranch.intersect(Long.MIN_VALUE, new IndexedParameterLinkFunction(1, ColumnType.TIMESTAMP, 0), (short) 0, 0);
            twoStaticBranch.intersect(Long.MIN_VALUE, 500L);
            twoStaticBranch.intersect(200L, Long.MAX_VALUE);

            final RuntimeIntervalModelBuilder twoStaticOther = new RuntimeIntervalModelBuilder();
            twoStaticOther.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            twoStaticOther.intersect(1_000L, 1_000L);

            twoStaticBranch.unionBuilder(twoStaticOther, 0);

            try (RuntimeIntrinsicIntervalModel model = twoStaticBranch.build()) {
                twoStaticBranch.clear();
                bindVariableService.clear();
                bindVariableService.setTimestamp(0, 100L);
                bindVariableService.setTimestamp(1, 700L);
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 200L, 500L, 1_000L, 1_000L);
            }

            final RuntimeIntervalModelBuilder disjointStaticBranch = new RuntimeIntervalModelBuilder();
            disjointStaticBranch.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            disjointStaticBranch.intersect(new IndexedParameterLinkFunction(0, ColumnType.TIMESTAMP, 0), Long.MAX_VALUE, (short) 0, 0);
            disjointStaticBranch.intersect(Long.MIN_VALUE, new IndexedParameterLinkFunction(1, ColumnType.TIMESTAMP, 0), (short) 0, 0);
            disjointStaticBranch.intersect(600L, 700L);
            disjointStaticBranch.intersect(100L, 200L);

            final RuntimeIntervalModelBuilder disjointOther = new RuntimeIntervalModelBuilder();
            disjointOther.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            disjointOther.intersect(1_000L, 1_000L);

            disjointStaticBranch.unionBuilder(disjointOther, 0);

            try (RuntimeIntrinsicIntervalModel model = disjointStaticBranch.build()) {
                disjointStaticBranch.clear();
                bindVariableService.clear();
                bindVariableService.setTimestamp(0, 0L);
                bindVariableService.setTimestamp(1, 900L);
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 1_000L, 1_000L);
            }

            // 3. Dirty OrExpr (dynamic union + two out-of-order static unions) followed by a static
            //    intersect inside flat mode, promoted to tree mode via OR: exercises sortStaticInPlace()
            //    in andAppendPreserveDynamic before intersecting.
            final RuntimeIntervalModelBuilder dirtyOrBranch = new RuntimeIntervalModelBuilder();
            dirtyOrBranch.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            dirtyOrBranch.unionRuntimeTimestamp(new IndexedParameterLinkFunction(0, ColumnType.TIMESTAMP, 0), 0);
            dirtyOrBranch.union(300L, 400L);
            dirtyOrBranch.union(100L, 200L);
            dirtyOrBranch.intersect(150L, 350L);

            final RuntimeIntervalModelBuilder dirtyOrOther = new RuntimeIntervalModelBuilder();
            dirtyOrOther.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            dirtyOrOther.intersect(900L, 900L);

            dirtyOrBranch.unionBuilder(dirtyOrOther, 0);

            try (RuntimeIntrinsicIntervalModel model = dirtyOrBranch.build()) {
                dirtyOrBranch.clear();
                bindVariableService.clear();
                bindVariableService.setTimestamp(0, 250L);
                assertIntervals(
                        model.calculateIntervals(sqlExecutionContext),
                        150L, 200L, 250L, 250L, 300L, 350L, 900L, 900L
                );

                bindVariableService.setTimestamp(0, 50L);
                assertIntervals(
                        model.calculateIntervals(sqlExecutionContext),
                        150L, 200L, 300L, 350L, 900L, 900L
                );
            }

            // 4. Clean OrExpr (dynamic union + single static union, isStaticDirty == false) followed
            //    by a static intersect inside flat mode, promoted to tree mode via OR.
            final RuntimeIntervalModelBuilder cleanOrBranch = new RuntimeIntervalModelBuilder();
            cleanOrBranch.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            cleanOrBranch.unionRuntimeTimestamp(new IndexedParameterLinkFunction(0, ColumnType.TIMESTAMP, 0), 0);
            cleanOrBranch.union(100L, 200L);
            cleanOrBranch.intersect(150L, 350L);

            final RuntimeIntervalModelBuilder cleanOrOther = new RuntimeIntervalModelBuilder();
            cleanOrOther.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            cleanOrOther.intersect(900L, 900L);

            cleanOrBranch.unionBuilder(cleanOrOther, 0);

            try (RuntimeIntrinsicIntervalModel model = cleanOrBranch.build()) {
                cleanOrBranch.clear();
                bindVariableService.clear();
                bindVariableService.setTimestamp(0, 250L);
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 150L, 200L, 250L, 250L, 900L, 900L);
            }
        });
    }

    @Test
    public void testIntervalExprAndShortCircuitStillInitializesSharedBoundHolder() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table bound_tbl as (select 5000::timestamp ts from long_sequence(1))");
            try (var factory = select("select ts from bound_tbl")) {
                final ScalarTimestampBoundHolder holder = new ScalarTimestampBoundHolder(ColumnType.TIMESTAMP);
                final ScalarSubQueryTimestampFunction ssf = new ScalarSubQueryTimestampFunction(
                        new CursorFunction(factory),
                        0
                );
                ssf.setPublishHolder(holder);

                // Left side of AND is dynamic `ts = $1`, right side is `(ts >= ssf OR ts = 9000)`
                final RuntimeIntervalModelBuilder left = new RuntimeIntervalModelBuilder();
                left.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
                left.intersectRuntimeTimestamp(new IndexedParameterLinkFunction(0, ColumnType.TIMESTAMP, 0), 0);

                final RuntimeIntervalModelBuilder rightBranch1 = new RuntimeIntervalModelBuilder();
                rightBranch1.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
                rightBranch1.intersect(ssf, Long.MAX_VALUE, (short) 0, 0);

                final RuntimeIntervalModelBuilder rightBranch2 = new RuntimeIntervalModelBuilder();
                rightBranch2.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
                rightBranch2.intersect(9_000L, 9_000L);

                rightBranch1.unionBuilder(rightBranch2, 0);
                left.intersectBuilder(rightBranch1);

                try (RuntimeIntrinsicIntervalModel model = left.build()) {
                    left.clear();
                    // Bind $1 = NULL so left side of AND evaluates to empty!
                    bindVariableService.clear();
                    bindVariableService.setTimestamp(0, Numbers.LONG_NULL);
                    final LongList result = model.calculateIntervals(sqlExecutionContext);
                    Assert.assertEquals(0, result.size());
                    // Even though AND short-circuited, the shared holder MUST be published!
                    Assert.assertTrue(holder.isPublished());
                    Assert.assertEquals(5_000L, holder.value());

                    // Re-run with a matching bind value to verify reuse and republishing
                    bindVariableService.setTimestamp(0, 6_000L);
                    final LongList result2 = model.calculateIntervals(sqlExecutionContext);
                    assertIntervals(result2, 6_000L, 6_000L);
                    Assert.assertTrue(holder.isPublished());
                    Assert.assertEquals(5_000L, holder.value());
                }
            }
        });
    }

    @Test
    public void testIntervalExprComposableAndOrDynamicReuseAndCleanup() throws Exception {
        assertMemoryLeak(() -> {
            // (ts >= $1 AND ts <= $2) OR (ts >= $3 AND ts <= $4)
            final RuntimeIntervalModelBuilder b1 = new RuntimeIntervalModelBuilder();
            b1.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            final CursorCloseTrackingFunction f1 = new CursorCloseTrackingFunction(0);
            final CursorCloseTrackingFunction f2 = new CursorCloseTrackingFunction(1);
            b1.intersect(f1, Long.MAX_VALUE, (short) 0, 0);
            b1.intersect(Long.MIN_VALUE, f2, (short) 0, 0);

            final RuntimeIntervalModelBuilder b2 = new RuntimeIntervalModelBuilder();
            b2.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            final CursorCloseTrackingFunction f3 = new CursorCloseTrackingFunction(2);
            final CursorCloseTrackingFunction f4 = new CursorCloseTrackingFunction(3);
            b2.intersect(f3, Long.MAX_VALUE, (short) 0, 0);
            b2.intersect(Long.MIN_VALUE, f4, (short) 0, 0);

            b1.unionBuilder(b2, 0);

            try (RuntimeIntrinsicIntervalModel model = b1.build()) {
                b1.clear();
                Assert.assertFalse(model.isStatic());
                Assert.assertTrue(model.isNonDeterministic());

                // Run 1: two disjoint ranges
                bindVariableService.clear();
                bindVariableService.setTimestamp(0, 100L);
                bindVariableService.setTimestamp(1, 200L);
                bindVariableService.setTimestamp(2, 500L);
                bindVariableService.setTimestamp(3, 600L);
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 100L, 200L, 500L, 600L);
                Assert.assertEquals(1, f1.cursorClosedCount);
                Assert.assertEquals(1, f2.cursorClosedCount);
                Assert.assertEquals(1, f3.cursorClosedCount);
                Assert.assertEquals(1, f4.cursorClosedCount);

                // Run 2: overlapping ranges coalesce, in reverse order
                bindVariableService.setTimestamp(0, 400L);
                bindVariableService.setTimestamp(1, 700L);
                bindVariableService.setTimestamp(2, 100L);
                bindVariableService.setTimestamp(3, 450L);
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 100L, 700L);

                // Run 3: first branch empty (lo > hi), second branch survives (#8115)
                bindVariableService.setTimestamp(0, 900L);
                bindVariableService.setTimestamp(1, 800L);
                bindVariableService.setTimestamp(2, 50L);
                bindVariableService.setTimestamp(3, 60L);
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 50L, 60L);

                // Run 4: NULL bound in first branch, second branch survives
                bindVariableService.setTimestamp(0, Numbers.LONG_NULL);
                bindVariableService.setTimestamp(1, 800L);
                bindVariableService.setTimestamp(2, 10L);
                bindVariableService.setTimestamp(3, 20L);
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 10L, 20L);

                // toPlan() renders intervals cleanly
                final TextPlanSink sink = new TextPlanSink();
                sink.of(null, sqlExecutionContext);
                model.toPlan(sink);
                TestUtils.assertEquals(
                        "[(\"1970-01-01T00:00:00.000010Z\",\"1970-01-01T00:00:00.000020Z\")]",
                        sink.getSink()
                );
            }
            Assert.assertEquals(1, f1.closeCount);
            Assert.assertEquals(1, f2.closeCount);
            Assert.assertEquals(1, f3.closeCount);
            Assert.assertEquals(1, f4.closeCount);
        });
    }

    @Test
    public void testIntervalExprCrossPrecisionBetweenAndEquality() throws Exception {
        assertMemoryLeak(() -> {
            // Microsecond column compared with nanosecond bounds inside tree mode (OR + AND)
            // 10_500 ns sits between 10 us (floor) and 11 us (ceil); 20_500 ns sits between 20 us and 21 us.
            final RuntimeIntervalModelBuilder eqBranch = new RuntimeIntervalModelBuilder();
            eqBranch.of(ColumnType.TIMESTAMP_MICRO, PartitionBy.DAY, configuration);
            eqBranch.intersectRuntimeTimestamp(TimestampConstant.newInstance(10_500L, ColumnType.TIMESTAMP_NANO), 0);

            final RuntimeIntervalModelBuilder betweenBranch = new RuntimeIntervalModelBuilder();
            betweenBranch.of(ColumnType.TIMESTAMP_MICRO, PartitionBy.DAY, configuration);
            // Semi-dynamic BETWEEN: const 10_500 ns (ceil=11, floor=10) AND dynamic 20_500 ns (ceil=21, floor=20)
            // -> [min(11, 21), max(10, 20)] = [11, 20]
            betweenBranch.setBetweenBoundary(11L, 10L);
            betweenBranch.setBetweenBoundary(TimestampConstant.newInstance(20_500L, ColumnType.TIMESTAMP_NANO), 0);
            betweenBranch.clearBetweenParsing();

            eqBranch.unionBuilder(betweenBranch, 0);

            // Also intersect a dynamic BETWEEN with both ends in nanos:
            // 15_100 ns (ceil=16, floor=15) AND 15_900 ns (ceil=16, floor=15) -> lo=16 > hi=15 -> empty if intersected,
            // or unioned as a separate branch -> contributes nothing.
            final RuntimeIntervalModelBuilder emptyBetweenBranch = new RuntimeIntervalModelBuilder();
            emptyBetweenBranch.of(ColumnType.TIMESTAMP_MICRO, PartitionBy.DAY, configuration);
            emptyBetweenBranch.setBetweenBoundary(TimestampConstant.newInstance(15_100L, ColumnType.TIMESTAMP_NANO), 0);
            emptyBetweenBranch.setBetweenBoundary(TimestampConstant.newInstance(15_900L, ColumnType.TIMESTAMP_NANO), 0);
            emptyBetweenBranch.clearBetweenParsing();
            eqBranch.unionBuilder(emptyBetweenBranch, 0);

            try (RuntimeIntrinsicIntervalModel model = eqBranch.build()) {
                eqBranch.clear();
                // eqBranch is empty (no microsecond equals 10.5 us), emptyBetweenBranch is empty,
                // betweenBranch produces [11, 20].
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 11L, 20L);
            }
        });
    }

    @Test
    public void testIntervalExprDeterminismAndReuse() throws Exception {
        assertMemoryLeak(() -> {
            // 1. All-deterministic OrExpr returns false
            final RuntimeIntervalModelBuilder detOr1 = new RuntimeIntervalModelBuilder();
            detOr1.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            detOr1.intersectRuntimeTimestamp(TimestampConstant.newInstance(100L, ColumnType.TIMESTAMP), 0);

            final RuntimeIntervalModelBuilder detOr2 = new RuntimeIntervalModelBuilder();
            detOr2.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            detOr2.intersectRuntimeTimestamp(TimestampConstant.newInstance(200L, ColumnType.TIMESTAMP), 0);

            detOr1.unionBuilder(detOr2, 0);
            try (RuntimeIntrinsicIntervalModel model = detOr1.build()) {
                detOr1.clear();
                Assert.assertFalse(model.isNonDeterministic());
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 100L, 100L, 200L, 200L);
            }

            // 2. OrExpr with deterministic child first, non-deterministic child second (no i=0 short-circuit)
            final RuntimeIntervalModelBuilder mixedOr1 = new RuntimeIntervalModelBuilder();
            mixedOr1.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            mixedOr1.intersectRuntimeTimestamp(TimestampConstant.newInstance(100L, ColumnType.TIMESTAMP), 0);

            final RuntimeIntervalModelBuilder mixedOr2 = new RuntimeIntervalModelBuilder();
            mixedOr2.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            mixedOr2.intersectRuntimeTimestamp(new NonDeterministicFunction(), 0);

            mixedOr1.unionBuilder(mixedOr2, 0);
            try (RuntimeIntrinsicIntervalModel model = mixedOr1.build()) {
                mixedOr1.clear();
                Assert.assertTrue(model.isNonDeterministic());
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 0L, 0L, 100L, 100L);
            }

            // 3. All-deterministic AndExpr returns false; deterministic + non-deterministic AndExpr returns true
            final RuntimeIntervalModelBuilder detAndLeft = new RuntimeIntervalModelBuilder();
            detAndLeft.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            detAndLeft.intersect(TimestampConstant.newInstance(100L, ColumnType.TIMESTAMP), Long.MAX_VALUE, (short) 0, 0);
            detAndLeft.intersect(Long.MIN_VALUE, TimestampConstant.newInstance(500L, ColumnType.TIMESTAMP), (short) 0, 0);

            final RuntimeIntervalModelBuilder detAndRight1 = new RuntimeIntervalModelBuilder();
            detAndRight1.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            detAndRight1.intersectRuntimeTimestamp(TimestampConstant.newInstance(200L, ColumnType.TIMESTAMP), 0);

            final RuntimeIntervalModelBuilder detAndRight2 = new RuntimeIntervalModelBuilder();
            detAndRight2.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            detAndRight2.intersectRuntimeTimestamp(TimestampConstant.newInstance(600L, ColumnType.TIMESTAMP), 0);

            detAndRight1.unionBuilder(detAndRight2, 0);
            detAndLeft.intersectBuilder(detAndRight1);
            try (RuntimeIntrinsicIntervalModel model = detAndLeft.build()) {
                detAndLeft.clear();
                Assert.assertFalse(model.isNonDeterministic());
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 200L, 200L);
            }

            final RuntimeIntervalModelBuilder mixedAndLeft = new RuntimeIntervalModelBuilder();
            mixedAndLeft.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            mixedAndLeft.intersect(TimestampConstant.newInstance(0L, ColumnType.TIMESTAMP), Long.MAX_VALUE, (short) 0, 0);

            final RuntimeIntervalModelBuilder mixedAndRight1 = new RuntimeIntervalModelBuilder();
            mixedAndRight1.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            mixedAndRight1.intersectRuntimeTimestamp(TimestampConstant.newInstance(200L, ColumnType.TIMESTAMP), 0);

            final RuntimeIntervalModelBuilder mixedAndRight2 = new RuntimeIntervalModelBuilder();
            mixedAndRight2.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            mixedAndRight2.intersectRuntimeTimestamp(new NonDeterministicFunction(), 0);

            mixedAndRight1.unionBuilder(mixedAndRight2, 0);
            mixedAndLeft.intersectBuilder(mixedAndRight1);
            try (RuntimeIntrinsicIntervalModel model = mixedAndLeft.build()) {
                mixedAndLeft.clear();
                Assert.assertTrue(model.isNonDeterministic());
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 0L, 0L, 200L, 200L);
            }

            // 4. 2-function DynamicLeafExpr (BETWEEN): both deterministic -> false;
            //    func1 deterministic + func2 non-deterministic -> true;
            //    func1 non-deterministic + func2 deterministic -> true.
            //    Note: setBetweenBoundary stores the first boundary in func2 and the second in func1.
            final RuntimeIntervalModelBuilder detBetweenBranch = new RuntimeIntervalModelBuilder();
            detBetweenBranch.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            detBetweenBranch.setBetweenBoundary(TimestampConstant.newInstance(100L, ColumnType.TIMESTAMP), 0);
            detBetweenBranch.setBetweenBoundary(TimestampConstant.newInstance(300L, ColumnType.TIMESTAMP), 0);
            detBetweenBranch.clearBetweenParsing();

            final RuntimeIntervalModelBuilder detBetweenOther = new RuntimeIntervalModelBuilder();
            detBetweenOther.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            detBetweenOther.intersectRuntimeTimestamp(TimestampConstant.newInstance(500L, ColumnType.TIMESTAMP), 0);

            detBetweenOther.unionBuilder(detBetweenBranch, 0);
            try (RuntimeIntrinsicIntervalModel model = detBetweenOther.build()) {
                detBetweenOther.clear();
                Assert.assertFalse(model.isNonDeterministic());
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 100L, 300L, 500L, 500L);
            }

            final RuntimeIntervalModelBuilder func2NonDetBranch = new RuntimeIntervalModelBuilder();
            func2NonDetBranch.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            // First boundary -> func2 (non-deterministic); second boundary -> func1 (deterministic)
            func2NonDetBranch.setBetweenBoundary(new NonDeterministicFunction(), 0);
            func2NonDetBranch.setBetweenBoundary(TimestampConstant.newInstance(300L, ColumnType.TIMESTAMP), 0);
            func2NonDetBranch.clearBetweenParsing();

            final RuntimeIntervalModelBuilder func2NonDetOther = new RuntimeIntervalModelBuilder();
            func2NonDetOther.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            func2NonDetOther.intersectRuntimeTimestamp(TimestampConstant.newInstance(500L, ColumnType.TIMESTAMP), 0);

            func2NonDetOther.unionBuilder(func2NonDetBranch, 0);
            try (RuntimeIntrinsicIntervalModel model = func2NonDetOther.build()) {
                func2NonDetOther.clear();
                Assert.assertTrue(model.isNonDeterministic());
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 0L, 300L, 500L, 500L);
            }

            final RuntimeIntervalModelBuilder func1NonDetBranch = new RuntimeIntervalModelBuilder();
            func1NonDetBranch.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            // First boundary -> func2 (deterministic); second boundary -> func1 (non-deterministic)
            func1NonDetBranch.setBetweenBoundary(TimestampConstant.newInstance(300L, ColumnType.TIMESTAMP), 0);
            func1NonDetBranch.setBetweenBoundary(new NonDeterministicFunction(), 0);
            func1NonDetBranch.clearBetweenParsing();

            final RuntimeIntervalModelBuilder func1NonDetOther = new RuntimeIntervalModelBuilder();
            func1NonDetOther.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            func1NonDetOther.intersectRuntimeTimestamp(TimestampConstant.newInstance(500L, ColumnType.TIMESTAMP), 0);

            func1NonDetOther.unionBuilder(func1NonDetBranch, 0);
            try (RuntimeIntrinsicIntervalModel model = func1NonDetOther.build()) {
                func1NonDetOther.clear();
                Assert.assertTrue(model.isNonDeterministic());
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 0L, 300L, 500L, 500L);
            }

            // 5. 3-branch reuse with bind variables and non-deterministic leaf
            final RuntimeIntervalModelBuilder b1 = new RuntimeIntervalModelBuilder();
            b1.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            b1.intersectRuntimeTimestamp(new IndexedParameterLinkFunction(0, ColumnType.TIMESTAMP, 0), 0);

            final RuntimeIntervalModelBuilder b2 = new RuntimeIntervalModelBuilder();
            b2.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            b2.intersectRuntimeTimestamp(new IndexedParameterLinkFunction(1, ColumnType.TIMESTAMP, 0), 0);

            final RuntimeIntervalModelBuilder b3 = new RuntimeIntervalModelBuilder();
            b3.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            b3.intersectRuntimeTimestamp(new NonDeterministicFunction(), 0);

            b1.unionBuilder(b2, 17);
            b1.unionBuilder(b3, 17);

            try (RuntimeIntrinsicIntervalModel model = b1.build()) {
                b1.clear();
                Assert.assertTrue(model.isNonDeterministic());

                // 3 disjoint points sort and union cleanly
                bindVariableService.clear();
                bindVariableService.setTimestamp(0, 200L);
                bindVariableService.setTimestamp(1, 100L);
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 0L, 0L, 100L, 100L, 200L, 200L);

                // Overlapping / duplicate values coalesce cleanly on reuse
                bindVariableService.setTimestamp(0, 0L);
                bindVariableService.setTimestamp(1, 200L);
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 0L, 0L, 200L, 200L);
            }
        });
    }

    @Test
    public void testIntervalExprExceptionUnwindingAndCleanReuse() throws Exception {
        assertMemoryLeak(() -> {
            // ts >= $1 AND (ts <= $2 OR (ts >= $3 AND ts <= $4))
            // $4 fails mid-evaluation after $1, $2, and $3 have appended to outIntervals.
            final CursorCloseTrackingFunction f0 = new CursorCloseTrackingFunction(0);
            final CursorCloseTrackingFunction f1 = new CursorCloseTrackingFunction(1);
            final CursorCloseTrackingFunction f2 = new CursorCloseTrackingFunction(2);
            final FailingCursorCloseTrackingFunction f3 = new FailingCursorCloseTrackingFunction(3);

            final RuntimeIntervalModelBuilder innerAnd = new RuntimeIntervalModelBuilder();
            innerAnd.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            innerAnd.intersect(f2, Long.MAX_VALUE, (short) 0, 0);
            innerAnd.intersect(Long.MIN_VALUE, f3, (short) 0, 0);

            final RuntimeIntervalModelBuilder orBranch = new RuntimeIntervalModelBuilder();
            orBranch.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            orBranch.intersect(Long.MIN_VALUE, f1, (short) 0, 0);
            orBranch.unionBuilder(innerAnd, 0);

            final RuntimeIntervalModelBuilder outerAnd = new RuntimeIntervalModelBuilder();
            outerAnd.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            outerAnd.intersect(f0, Long.MAX_VALUE, (short) 0, 0);
            outerAnd.intersectBuilder(orBranch);

            try (RuntimeIntrinsicIntervalModel model = outerAnd.build()) {
                outerAnd.clear();

                // Run 1: succeeds normally
                bindVariableService.clear();
                bindVariableService.setTimestamp(0, 100L);
                bindVariableService.setTimestamp(1, 200L);
                bindVariableService.setTimestamp(2, 500L);
                bindVariableService.setTimestamp(3, 600L);
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 100L, 200L, 500L, 600L);
                Assert.assertEquals(1, f0.cursorClosedCount);
                Assert.assertEquals(1, f1.cursorClosedCount);
                Assert.assertEquals(1, f2.cursorClosedCount);
                Assert.assertEquals(1, f3.cursorClosedCount);

                // Run 2: throws mid-evaluation inside nested AndExpr/OrExpr with EXPLAIN generation active
                bindVariableService.setTimestamp(0, 10L);
                bindVariableService.setTimestamp(1, 20L);
                bindVariableService.setTimestamp(2, 30L);
                bindVariableService.setTimestamp(3, 40L);
                f3.isFailing = true;
                final int savedIntervalType = sqlExecutionContext.getIntervalFunctionType();
                final long savedPlanGen = sqlExecutionContext.getIntervalPlanGeneration();
                final long preparingGen = sqlExecutionContext.nextIntervalPlanGeneration();
                try {
                    Assert.assertTrue(preparingGen < 0);
                    sqlExecutionContext.setIntervalFunctionType(ColumnType.INTERVAL_TIMESTAMP_NANO);
                    model.calculateIntervals(sqlExecutionContext);
                    Assert.fail("expected SqlException from nested dynamic leaf");
                } catch (SqlException e) {
                    Assert.assertEquals(19, e.getPosition());
                    TestUtils.assertContains(e.getFlyweightMessage(), "boom");
                    Assert.assertEquals(ColumnType.INTERVAL_TIMESTAMP_NANO, sqlExecutionContext.getIntervalFunctionType());
                } finally {
                    sqlExecutionContext.setIntervalFunctionType(savedIntervalType);
                    sqlExecutionContext.setIntervalPlanGeneration(savedPlanGen);
                }
                Assert.assertEquals(2, f0.cursorClosedCount);
                Assert.assertEquals(2, f1.cursorClosedCount);
                Assert.assertEquals(2, f2.cursorClosedCount);
                Assert.assertEquals(2, f3.cursorClosedCount);

                // Run 3: toPlan() must not reuse partial intervals from the failed run
                f3.isFailing = false;
                bindVariableService.setTimestamp(0, 1_000L);
                bindVariableService.setTimestamp(1, 1_100L);
                bindVariableService.setTimestamp(2, 2_000L);
                bindVariableService.setTimestamp(3, 2_100L);
                sqlExecutionContext.setIntervalPlanGeneration(-preparingGen);
                try {
                    final TextPlanSink sink = new TextPlanSink();
                    sink.of(null, sqlExecutionContext);
                    model.toPlan(sink);
                    TestUtils.assertEquals(
                            "[(\"1970-01-01T00:00:00.001000Z\",\"1970-01-01T00:00:00.001100Z\"),"
                                    + "(\"1970-01-01T00:00:00.002000Z\",\"1970-01-01T00:00:00.002100Z\")]",
                            sink.getSink()
                    );
                } finally {
                    sqlExecutionContext.setIntervalPlanGeneration(savedPlanGen);
                }
                Assert.assertEquals(3, f0.cursorClosedCount);
                Assert.assertEquals(3, f1.cursorClosedCount);
                Assert.assertEquals(3, f2.cursorClosedCount);
                Assert.assertEquals(3, f3.cursorClosedCount);

                // Run 4: subsequent calculateIntervals() produces exact clean intervals
                bindVariableService.setTimestamp(0, 3_000L);
                bindVariableService.setTimestamp(1, 2_500L);
                bindVariableService.setTimestamp(2, 4_000L);
                bindVariableService.setTimestamp(3, 4_500L);
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 4_000L, 4_500L);
            }
            Assert.assertEquals(1, f0.closeCount);
            Assert.assertEquals(1, f1.closeCount);
            Assert.assertEquals(1, f2.closeCount);
            Assert.assertEquals(1, f3.closeCount);
        });
    }

    @Test
    public void testIntervalExprInvalidRuntimeIntervalTextThrowsAtPosition() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Direct tree-mode intersectRuntimeIntervals throws at its parse position
            final RuntimeIntervalModelBuilder b1 = new RuntimeIntervalModelBuilder();
            b1.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            b1.intersectRuntimeTimestamp(TimestampConstant.newInstance(100L, ColumnType.TIMESTAMP), 0);
            final RuntimeIntervalModelBuilder b2 = new RuntimeIntervalModelBuilder();
            b2.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            b2.intersectRuntimeTimestamp(TimestampConstant.newInstance(200L, ColumnType.TIMESTAMP), 0);
            b1.unionBuilder(b2, 0);
            b1.intersectRuntimeIntervals(new StrConstant("not-an-interval"), 37);
            try (RuntimeIntrinsicIntervalModel model = b1.build()) {
                b1.clear();
                try {
                    model.calculateIntervals(sqlExecutionContext);
                    Assert.fail("invalid runtime interval text must throw SqlException");
                } catch (SqlException e) {
                    Assert.assertEquals(37, e.getPosition());
                }
            }

            // 2. Flat-mode subtractRuntimeIntervals promoted to tree via unionBuilder preserves position
            final RuntimeIntervalModelBuilder flat = new RuntimeIntervalModelBuilder();
            flat.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            flat.subtractRuntimeIntervals(new StrConstant("bad-interval"), 53);
            final RuntimeIntervalModelBuilder other = new RuntimeIntervalModelBuilder();
            other.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            other.intersectRuntimeTimestamp(TimestampConstant.newInstance(100L, ColumnType.TIMESTAMP), 0);
            flat.unionBuilder(other, 0);
            try (RuntimeIntrinsicIntervalModel model = flat.build()) {
                flat.clear();
                try {
                    model.calculateIntervals(sqlExecutionContext);
                    Assert.fail("invalid runtime interval text must throw SqlException");
                } catch (SqlException e) {
                    Assert.assertEquals(53, e.getPosition());
                }
            }
        });
    }

    @Test
    public void testIntervalExprOuterAndWithDynamicOr() throws Exception {
        assertMemoryLeak(() -> {
            // ts >= $1 AND (ts <= $2 OR ts >= $3)
            final RuntimeIntervalModelBuilder outer = new RuntimeIntervalModelBuilder();
            outer.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            outer.intersect(new IndexedParameterLinkFunction(0, ColumnType.TIMESTAMP, 0), Long.MAX_VALUE, (short) 0, 0);

            final RuntimeIntervalModelBuilder orLeft = new RuntimeIntervalModelBuilder();
            orLeft.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            orLeft.intersect(Long.MIN_VALUE, new IndexedParameterLinkFunction(1, ColumnType.TIMESTAMP, 0), (short) 0, 0);

            final RuntimeIntervalModelBuilder orRight = new RuntimeIntervalModelBuilder();
            orRight.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            orRight.intersect(new IndexedParameterLinkFunction(2, ColumnType.TIMESTAMP, 0), Long.MAX_VALUE, (short) 0, 0);

            orLeft.unionBuilder(orRight, 0);
            outer.intersectBuilder(orLeft);

            try (RuntimeIntrinsicIntervalModel model = outer.build()) {
                outer.clear();
                bindVariableService.clear();
                bindVariableService.setTimestamp(0, 100L);
                bindVariableService.setTimestamp(1, 200L);
                bindVariableService.setTimestamp(2, 500L);
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 100L, 200L, 500L, Long.MAX_VALUE);

                // When $2 < $1, only [$3, MAX] survives
                bindVariableService.setTimestamp(0, 300L);
                bindVariableService.setTimestamp(1, 200L);
                bindVariableService.setTimestamp(2, 500L);
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 500L, Long.MAX_VALUE);
            }
        });
    }

    @Test
    public void testIntervalExprSubtractDynamicRangeAndBounds() throws Exception {
        assertMemoryLeak(() -> {
            // Tree mode: (ts = 100 OR ts = $1) AND NOT (ts > $2) AND NOT (ts < $3)
            final RuntimeIntervalModelBuilder b1 = new RuntimeIntervalModelBuilder();
            b1.of(ColumnType.TIMESTAMP_MICRO, PartitionBy.DAY, configuration);
            b1.intersect(100L, 500L);

            final RuntimeIntervalModelBuilder b2 = new RuntimeIntervalModelBuilder();
            b2.of(ColumnType.TIMESTAMP_MICRO, PartitionBy.DAY, configuration);
            b2.intersectRuntimeTimestamp(new IndexedParameterLinkFunction(0, ColumnType.TIMESTAMP_MICRO, 0), 0);

            b1.unionBuilder(b2, 0);
            // NOT (ts > $1) => subtract($1, MAX, +1) => keeps [MIN, $1]
            b1.subtract(new IndexedParameterLinkFunction(1, ColumnType.TIMESTAMP_MICRO, 0), Long.MAX_VALUE, (short) 1, 0);
            // NOT (ts < $2) => subtract(MIN, $2, -1) => keeps [$2, MAX]
            b1.subtract(Long.MIN_VALUE, new IndexedParameterLinkFunction(2, ColumnType.TIMESTAMP_MICRO, 0), (short) -1, 0);

            try (RuntimeIntrinsicIntervalModel model = b1.build()) {
                b1.clear();
                bindVariableService.clear();
                // 1. Normal bounds: ([100, 500] U {700}) ∩ [200, 400] = [200, 400]
                bindVariableService.setTimestamp(0, 700L);
                bindVariableService.setTimestamp(1, 400L);
                bindVariableService.setTimestamp(2, 200L);
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 200L, 400L);

                // 2. NULL bounds in subtract(fn, MAX, +1) and subtract(MIN, fn, -1) subtract nothing
                bindVariableService.setTimestamp(0, 700L);
                bindVariableService.setTimestamp(1, Numbers.LONG_NULL);
                bindVariableService.setTimestamp(2, Numbers.LONG_NULL);
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 100L, 500L, 700L, 700L);

                // 3. Strict > Long.MAX_VALUE in subtract(fn, MAX, +1) subtracts nothing (no wrap)
                bindVariableService.setTimestamp(0, 700L);
                bindVariableService.setTimestamp(1, Long.MAX_VALUE);
                bindVariableService.setTimestamp(2, 300L);
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 300L, 500L, 700L, 700L);
            }
        });
    }

    @Test
    public void testMultiRowSubQueryErrorFallsBackToPositionZeroWithNullPositionList() throws Exception {
        assertMemoryLeak(() -> {
            createTwoRowTable();
            assertMultiRowSubQueryError(null, 0);
        });
    }

    @Test
    public void testMultiRowSubQueryErrorFallsBackToPositionZeroWithShortPositionList() throws Exception {
        assertMemoryLeak(() -> {
            createTwoRowTable();
            assertMultiRowSubQueryError(new IntList(), 0);
        });
    }

    @Test
    public void testMultiRowSubQueryErrorUsesCursorPositionAfterNonCursorFunction() throws Exception {
        assertMemoryLeak(() -> {
            createTwoRowTable();
            final ObjList<Function> dynamicFunctions = new ObjList<>();
            dynamicFunctions.add(TimestampConstant.newInstance(2_000L, ColumnType.TIMESTAMP));
            dynamicFunctions.add(new CursorFunction(select("SELECT ts FROM tab")));
            final IntList positions = new IntList();
            positions.add(42);
            assertMultiRowSubQueryError(dynamicFunctions, positions, 42);
        });
    }

    @Test
    public void testMultiRowSubQueryErrorUsesSecondCursorPosition() throws Exception {
        assertMemoryLeak(() -> {
            createTwoRowTable();
            final RuntimeIntervalModelBuilder builder = new RuntimeIntervalModelBuilder();
            builder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            // The builder stores the incoming BETWEEN boundary before the pending one. Supplying
            // the multi-row cursor first therefore makes it the second cursor evaluated by the
            // runtime model, while preserving its distinct parse position.
            builder.setBetweenBoundary(new CursorFunction(select("SELECT ts FROM tab")), 42);
            builder.setBetweenBoundary(new CursorFunction(select("SELECT 2_000::timestamp")), 17);
            builder.clearBetweenParsing();
            final RuntimeIntrinsicIntervalModel model = builder.build();
            builder.clear();
            assertModelMultiRowSubQueryError(model, 42);
        });
    }

    @Test
    public void testMultiRowSubQueryErrorUsesSparseCursorPosition() throws Exception {
        assertMemoryLeak(() -> {
            createTwoRowTable();
            final IntList positions = new IntList();
            positions.add(42);
            assertMultiRowSubQueryError(positions, 42);
        });
    }

    // A negated NULL bound is the FIRST expression applied: nothing has been accumulated yet, so
    // "subtract nothing" legitimately seeds the full timestamp domain. This is the case the
    // divider == 0 branch of negatedNothing() exists to serve, and it must keep working - the
    // established-empty guard added alongside it must not swallow a genuine anchor.
    @Test
    public void testNegatedNullAsFirstExpressionSeedsFullDomain() throws Exception {
        assertMemoryLeak(() -> {
            final LongList intervals = new LongList();
            final ObjList<Function> dynamicFunctions = new ObjList<>();
            encodeSubtractPointLeaf(intervals);
            dynamicFunctions.add(TimestampConstant.TIMESTAMP_MICRO_NULL);
            try (RuntimeIntervalModel model = new RuntimeIntervalModel(
                    ColumnType.getTimestampDriver(ColumnType.TIMESTAMP),
                    PartitionBy.DAY,
                    intervals,
                    dynamicFunctions
            )) {
                // nothing applied yet MINUS empty = the full domain
                assertIntervals(model.calculateIntervals(sqlExecutionContext), Long.MIN_VALUE, Long.MAX_VALUE);
            }
        });
    }

    @Test
    public void testOrExprFastMergeWithLargeStaticAndDynamicBranches() throws Exception {
        assertMemoryLeak(() -> {
            final int staticCount = 5_000;
            final RuntimeIntervalModelBuilder orAcc = new RuntimeIntervalModelBuilder();
            orAcc.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);

            final RuntimeIntervalModelBuilder branch = new RuntimeIntervalModelBuilder();
            branch.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            for (int i = 0; i < staticCount; i++) {
                branch.clear();
                final long ts = (staticCount - i) * 10L;
                branch.intersect(ts, ts);
                orAcc.appendOrBranch(branch, 0);
            }
            branch.clear();
            branch.intersectRuntimeTimestamp(new IndexedParameterLinkFunction(0, ColumnType.TIMESTAMP, 0), 0);
            orAcc.appendOrBranch(branch, 0);
            orAcc.finishOrUnion();

            try (RuntimeIntrinsicIntervalModel model = orAcc.build()) {
                orAcc.clear();
                bindVariableService.clear();

                // Bind var before all static intervals
                bindVariableService.setTimestamp(0, 5L);
                LongList out = model.calculateIntervals(sqlExecutionContext);
                Assert.assertEquals((staticCount + 1) * 2, out.size());
                Assert.assertEquals(5L, out.getQuick(0));
                Assert.assertEquals(5L, out.getQuick(1));
                Assert.assertEquals(10L, out.getQuick(2));
                Assert.assertEquals(staticCount * 10L, out.getLast());

                // Bind var equal to an existing static interval (coalesced)
                bindVariableService.setTimestamp(0, 25_000L);
                out = model.calculateIntervals(sqlExecutionContext);
                Assert.assertEquals(staticCount * 2, out.size());
                Assert.assertEquals(10L, out.getQuick(0));
                Assert.assertEquals(staticCount * 10L, out.getLast());

                // Bind var strictly after all static intervals (O(1) unionInPlace fast path)
                bindVariableService.setTimestamp(0, (staticCount + 5) * 10L);
                out = model.calculateIntervals(sqlExecutionContext);
                Assert.assertEquals((staticCount + 1) * 2, out.size());
                Assert.assertEquals(10L, out.getQuick(0));
                Assert.assertEquals((staticCount + 5) * 10L, out.getLast());
            }
        });
    }

    @Test
    public void testStaticUpperBoundContract() {
        final long day1Start = MicrosFormatUtils.parseTimestamp("2024-01-15T00:00:00.000000Z");
        final long day1Mid1 = MicrosFormatUtils.parseTimestamp("2024-01-15T08:00:00.000000Z");
        final long day1Mid2 = MicrosFormatUtils.parseTimestamp("2024-01-15T16:00:00.000000Z");
        final long day1End = MicrosFormatUtils.parseTimestamp("2024-01-15T23:59:59.999999Z");
        final long day2Start = MicrosFormatUtils.parseTimestamp("2024-01-16T00:00:00.000000Z");
        final long day2End = MicrosFormatUtils.parseTimestamp("2024-01-16T23:59:59.999999Z");
        final TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP);

        // Static model with null intervals
        try (RuntimeIntervalModel nullStatic = new RuntimeIntervalModel(driver, PartitionBy.DAY, null)) {
            Assert.assertNull(nullStatic.getStaticUpperBoundIntervals());
            Assert.assertEquals(0, nullStatic.getStaticUpperBoundLimit());
            Assert.assertFalse(nullStatic.allIntervalsHitOnePartition());
        }

        // Static model with empty intervals
        try (RuntimeIntervalModel emptyStatic = new RuntimeIntervalModel(driver, PartitionBy.DAY, new LongList())) {
            Assert.assertNotNull(emptyStatic.getStaticUpperBoundIntervals());
            Assert.assertEquals(0, emptyStatic.getStaticUpperBoundLimit());
            Assert.assertTrue(emptyStatic.allIntervalsHitOnePartition());
        }

        // Static model with non-empty intervals (single-day and multi-day)
        final LongList singleDayStaticIntervals = new LongList(new long[]{day1Start, day1Mid1, day1Mid2, day1End});
        try (RuntimeIntervalModel singleDayStatic = new RuntimeIntervalModel(driver, PartitionBy.DAY, singleDayStaticIntervals)) {
            final LongList upper = singleDayStatic.getStaticUpperBoundIntervals();
            Assert.assertSame(singleDayStaticIntervals, upper);
            Assert.assertEquals(4, singleDayStatic.getStaticUpperBoundLimit());
            Assert.assertTrue(singleDayStatic.allIntervalsHitOnePartition());
        }
        final LongList multiDayStaticIntervals = new LongList(new long[]{day1Start, day1End, day2Start, day2End});
        try (RuntimeIntervalModel multiDayStatic = new RuntimeIntervalModel(driver, PartitionBy.DAY, multiDayStaticIntervals)) {
            final LongList upper = multiDayStatic.getStaticUpperBoundIntervals();
            Assert.assertSame(multiDayStaticIntervals, upper);
            Assert.assertEquals(4, multiDayStatic.getStaticUpperBoundLimit());
            Assert.assertFalse(multiDayStatic.allIntervalsHitOnePartition());
        }

        // Flat dynamic model: multi-interval same-day static prefix (limit == 4) + 2 dynamic INTERSECTs
        final RuntimeIntervalModelBuilder flatIntersectBuilder = new RuntimeIntervalModelBuilder();
        flatIntersectBuilder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
        flatIntersectBuilder.union(day1Start, day1Mid1);
        flatIntersectBuilder.union(day1Mid2, day1End);
        flatIntersectBuilder.intersect(Long.MIN_VALUE, TimestampConstant.newInstance(day1End, ColumnType.TIMESTAMP), (short) 0, 0);
        flatIntersectBuilder.intersect(TimestampConstant.newInstance(day1Start, ColumnType.TIMESTAMP), Long.MAX_VALUE, (short) 0, 0);
        try (RuntimeIntervalModel model = (RuntimeIntervalModel) flatIntersectBuilder.build()) {
            flatIntersectBuilder.clear();
            final LongList upper = model.getStaticUpperBoundIntervals();
            Assert.assertNotNull(upper);
            Assert.assertEquals(4, model.getStaticUpperBoundLimit());
            Assert.assertEquals(day1Start, upper.getQuick(0));
            Assert.assertEquals(day1Mid1, upper.getQuick(1));
            Assert.assertEquals(day1Mid2, upper.getQuick(2));
            Assert.assertEquals(day1End, upper.getQuick(3));
            Assert.assertTrue(model.allIntervalsHitOnePartition());

            final RuntimeIntervalModelBuilder slave = new RuntimeIntervalModelBuilder();
            slave.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            slave.merge(model, 0, 0);
            try (RuntimeIntervalModel slaveModel = (RuntimeIntervalModel) slave.build()) {
                slave.clear();
                assertIntervals(slaveModel.getStaticIntervals(), day1Start, day1Mid1, day1Mid2, day1End);
            }
        }

        // Flat dynamic model: multi-interval multi-day static prefix (limit == 4) + 2 dynamic INTERSECTs
        final RuntimeIntervalModelBuilder flatMultiDayBuilder = new RuntimeIntervalModelBuilder();
        flatMultiDayBuilder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
        flatMultiDayBuilder.union(day1Start, day1End);
        flatMultiDayBuilder.union(day2Start, day2End);
        flatMultiDayBuilder.intersect(Long.MIN_VALUE, TimestampConstant.newInstance(day2End, ColumnType.TIMESTAMP), (short) 0, 0);
        flatMultiDayBuilder.intersect(TimestampConstant.newInstance(day1Start, ColumnType.TIMESTAMP), Long.MAX_VALUE, (short) 0, 0);
        try (RuntimeIntervalModel model = (RuntimeIntervalModel) flatMultiDayBuilder.build()) {
            flatMultiDayBuilder.clear();
            final LongList upper = model.getStaticUpperBoundIntervals();
            Assert.assertNotNull(upper);
            Assert.assertEquals(4, model.getStaticUpperBoundLimit());
            Assert.assertEquals(day1Start, upper.getQuick(0));
            Assert.assertEquals(day1End, upper.getQuick(1));
            Assert.assertEquals(day2Start, upper.getQuick(2));
            Assert.assertEquals(day2End, upper.getQuick(3));
            Assert.assertFalse(model.allIntervalsHitOnePartition());

            final RuntimeIntervalModelBuilder slave = new RuntimeIntervalModelBuilder();
            slave.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            slave.merge(model, 0, 0);
            try (RuntimeIntervalModel slaveModel = (RuntimeIntervalModel) slave.build()) {
                slave.clear();
                assertIntervals(slaveModel.getStaticIntervals(), day1Start, day1End, day2Start, day2End);
            }
        }

        // Flat dynamic model: static prefix + INTERSECT + UNION has no static upper bound (limit must be 0)
        final RuntimeIntervalModelBuilder flatUnionBuilder = new RuntimeIntervalModelBuilder();
        flatUnionBuilder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
        flatUnionBuilder.intersect(day1Start, day1End);
        flatUnionBuilder.intersect(Long.MIN_VALUE, TimestampConstant.newInstance(day1End, ColumnType.TIMESTAMP), (short) 0, 0);
        flatUnionBuilder.unionRuntimeTimestamp(TimestampConstant.newInstance(day2End, ColumnType.TIMESTAMP), 0);
        try (RuntimeIntervalModel model = (RuntimeIntervalModel) flatUnionBuilder.build()) {
            flatUnionBuilder.clear();
            Assert.assertNull(model.getStaticUpperBoundIntervals());
            Assert.assertEquals(0, model.getStaticUpperBoundLimit());
            Assert.assertFalse(model.allIntervalsHitOnePartition());

            // Window-join slave merge must stay unconstrained when master has no static upper bound
            final RuntimeIntervalModelBuilder slave = new RuntimeIntervalModelBuilder();
            slave.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            slave.merge(model, 0, 0);
            Assert.assertFalse(slave.hasIntervalFilters());
            slave.clear();
        }

        // Flat dynamic model with no static prefix (dynamicStart == 0)
        final RuntimeIntervalModelBuilder flatDynamicOnlyBuilder = new RuntimeIntervalModelBuilder();
        flatDynamicOnlyBuilder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
        flatDynamicOnlyBuilder.intersect(Long.MIN_VALUE, TimestampConstant.newInstance(day1End, ColumnType.TIMESTAMP), (short) 0, 0);
        try (RuntimeIntervalModel model = (RuntimeIntervalModel) flatDynamicOnlyBuilder.build()) {
            flatDynamicOnlyBuilder.clear();
            Assert.assertNull(model.getStaticUpperBoundIntervals());
            Assert.assertEquals(0, model.getStaticUpperBoundLimit());
            Assert.assertFalse(model.allIntervalsHitOnePartition());
        }

        // Tree-mode AndExpr without static intervals (staticIntervals == null) has no static upper bound
        final RuntimeIntervalModelBuilder treeAndNoStaticBuilder = new RuntimeIntervalModelBuilder();
        treeAndNoStaticBuilder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
        treeAndNoStaticBuilder.intersect(Long.MIN_VALUE, TimestampConstant.newInstance(day1End, ColumnType.TIMESTAMP), (short) 0, 0);
        final RuntimeIntervalModelBuilder noStaticOrBranch1 = new RuntimeIntervalModelBuilder();
        noStaticOrBranch1.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
        noStaticOrBranch1.intersectRuntimeTimestamp(TimestampConstant.newInstance(day1Start + 10, ColumnType.TIMESTAMP), 0);
        final RuntimeIntervalModelBuilder noStaticOrBranch2 = new RuntimeIntervalModelBuilder();
        noStaticOrBranch2.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
        noStaticOrBranch2.intersectRuntimeTimestamp(TimestampConstant.newInstance(day1Start + 20, ColumnType.TIMESTAMP), 0);
        noStaticOrBranch1.unionBuilder(noStaticOrBranch2, 0);
        treeAndNoStaticBuilder.intersectBuilder(noStaticOrBranch1);
        try (RuntimeIntervalModel model = (RuntimeIntervalModel) treeAndNoStaticBuilder.build()) {
            treeAndNoStaticBuilder.clear();
            Assert.assertFalse(model.isStatic());
            Assert.assertNull(model.getStaticUpperBoundIntervals());
            Assert.assertEquals(0, model.getStaticUpperBoundLimit());
            Assert.assertFalse(model.allIntervalsHitOnePartition());
        }

        // Tree-mode AndExpr with static intervals keeps them as static upper bound
        final RuntimeIntervalModelBuilder treeAndBuilder = new RuntimeIntervalModelBuilder();
        treeAndBuilder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
        treeAndBuilder.union(day1Start, day1Mid1);
        treeAndBuilder.union(day1Mid2, day1End);
        final RuntimeIntervalModelBuilder orBranch1 = new RuntimeIntervalModelBuilder();
        orBranch1.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
        orBranch1.intersectRuntimeTimestamp(TimestampConstant.newInstance(day1Start + 10, ColumnType.TIMESTAMP), 0);
        final RuntimeIntervalModelBuilder orBranch2 = new RuntimeIntervalModelBuilder();
        orBranch2.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
        orBranch2.intersectRuntimeTimestamp(TimestampConstant.newInstance(day1Start + 20, ColumnType.TIMESTAMP), 0);
        orBranch1.unionBuilder(orBranch2, 0);
        treeAndBuilder.intersectBuilder(orBranch1);
        try (RuntimeIntervalModel model = (RuntimeIntervalModel) treeAndBuilder.build()) {
            treeAndBuilder.clear();
            final LongList upper = model.getStaticUpperBoundIntervals();
            Assert.assertNotNull(upper);
            Assert.assertEquals(4, model.getStaticUpperBoundLimit());
            Assert.assertEquals(day1Start, upper.getQuick(0));
            Assert.assertEquals(day1Mid1, upper.getQuick(1));
            Assert.assertEquals(day1Mid2, upper.getQuick(2));
            Assert.assertEquals(day1End, upper.getQuick(3));
            Assert.assertTrue(model.allIntervalsHitOnePartition());
        }

        // Tree-mode OrExpr has no static upper bound
        final RuntimeIntervalModelBuilder treeOrBuilder = new RuntimeIntervalModelBuilder();
        treeOrBuilder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
        treeOrBuilder.intersectRuntimeTimestamp(TimestampConstant.newInstance(day1Start + 10, ColumnType.TIMESTAMP), 0);
        final RuntimeIntervalModelBuilder treeOrRight = new RuntimeIntervalModelBuilder();
        treeOrRight.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
        treeOrRight.intersectRuntimeTimestamp(TimestampConstant.newInstance(day1Start + 20, ColumnType.TIMESTAMP), 0);
        treeOrBuilder.unionBuilder(treeOrRight, 0);
        try (RuntimeIntervalModel model = (RuntimeIntervalModel) treeOrBuilder.build()) {
            treeOrBuilder.clear();
            Assert.assertNull(model.getStaticUpperBoundIntervals());
            Assert.assertEquals(0, model.getStaticUpperBoundLimit());
            Assert.assertFalse(model.allIntervalsHitOnePartition());
        }
    }

    @Test
    public void testStaticUpperBoundSinglePartition() throws Exception {
        assertMemoryLeak(() -> {
            final long day1Start = MicrosFormatUtils.parseTimestamp("2024-01-15T00:00:00.000000Z");
            final long day1End = MicrosFormatUtils.parseTimestamp("2024-01-15T23:59:59.999999Z");
            final long day2End = MicrosFormatUtils.parseTimestamp("2024-01-16T23:59:59.999999Z");

            // Tree-mode AndExpr with single-day static upper bound hits one partition
            final RuntimeIntervalModelBuilder singleDayAnd = new RuntimeIntervalModelBuilder();
            singleDayAnd.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            singleDayAnd.intersect(day1Start, day1End);
            final RuntimeIntervalModelBuilder dynOr1 = new RuntimeIntervalModelBuilder();
            dynOr1.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            dynOr1.intersect(Long.MIN_VALUE, new IndexedParameterLinkFunction(0, ColumnType.TIMESTAMP, 0), (short) 0, 0);
            final RuntimeIntervalModelBuilder dynOr2 = new RuntimeIntervalModelBuilder();
            dynOr2.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            dynOr2.intersect(new IndexedParameterLinkFunction(1, ColumnType.TIMESTAMP, 0), Long.MAX_VALUE, (short) 0, 0);
            dynOr1.unionBuilder(dynOr2, 0);
            singleDayAnd.intersectBuilder(dynOr1);
            Assert.assertTrue(singleDayAnd.hasStaticUpperBound());
            Assert.assertTrue(singleDayAnd.allIntervalsHitOnePartition(PartitionBy.DAY));
            try (RuntimeIntrinsicIntervalModel model = singleDayAnd.build()) {
                singleDayAnd.clear();
                Assert.assertFalse(model.isStatic());
                Assert.assertTrue(model.allIntervalsHitOnePartition());
            }

            // Tree-mode AndExpr with multi-day static upper bound spans multiple partitions
            final RuntimeIntervalModelBuilder multiDayAnd = new RuntimeIntervalModelBuilder();
            multiDayAnd.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            multiDayAnd.intersect(day1Start, day2End);
            final RuntimeIntervalModelBuilder dynOr3 = new RuntimeIntervalModelBuilder();
            dynOr3.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            dynOr3.intersect(Long.MIN_VALUE, new IndexedParameterLinkFunction(0, ColumnType.TIMESTAMP, 0), (short) 0, 0);
            final RuntimeIntervalModelBuilder dynOr4 = new RuntimeIntervalModelBuilder();
            dynOr4.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            dynOr4.intersect(new IndexedParameterLinkFunction(1, ColumnType.TIMESTAMP, 0), Long.MAX_VALUE, (short) 0, 0);
            dynOr3.unionBuilder(dynOr4, 0);
            multiDayAnd.intersectBuilder(dynOr3);
            Assert.assertTrue(multiDayAnd.hasStaticUpperBound());
            Assert.assertFalse(multiDayAnd.allIntervalsHitOnePartition(PartitionBy.DAY));
            try (RuntimeIntrinsicIntervalModel model = multiDayAnd.build()) {
                multiDayAnd.clear();
                Assert.assertFalse(model.allIntervalsHitOnePartition());
            }

            // Tree-mode OrExpr with single-day static branch is NOT bounded by staticIntervals
            final RuntimeIntervalModelBuilder orBuilder = new RuntimeIntervalModelBuilder();
            orBuilder.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            orBuilder.intersect(day1Start, day1End);
            final RuntimeIntervalModelBuilder dynBranch = new RuntimeIntervalModelBuilder();
            dynBranch.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            dynBranch.intersect(Long.MIN_VALUE, new IndexedParameterLinkFunction(0, ColumnType.TIMESTAMP, 0), (short) 0, 0);
            orBuilder.unionBuilder(dynBranch, 0);
            Assert.assertFalse(orBuilder.hasStaticUpperBound());
            Assert.assertFalse(orBuilder.allIntervalsHitOnePartition(PartitionBy.DAY));
            try (RuntimeIntrinsicIntervalModel model = orBuilder.build()) {
                orBuilder.clear();
                Assert.assertFalse(model.allIntervalsHitOnePartition());
            }

            // Flat dynamic model with single-day static prefix + INTERSECT hits one partition
            final RuntimeIntervalModelBuilder flatIntersect = new RuntimeIntervalModelBuilder();
            flatIntersect.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            flatIntersect.intersect(day1Start, day1End);
            flatIntersect.intersect(Long.MIN_VALUE, new IndexedParameterLinkFunction(0, ColumnType.TIMESTAMP, 0), (short) 0, 0);
            Assert.assertTrue(flatIntersect.hasStaticUpperBound());
            Assert.assertTrue(flatIntersect.allIntervalsHitOnePartition(PartitionBy.DAY));
            try (RuntimeIntrinsicIntervalModel model = flatIntersect.build()) {
                flatIntersect.clear();
                Assert.assertFalse(model.isStatic());
                Assert.assertTrue(model.allIntervalsHitOnePartition());
            }

            // Flat dynamic model with single-day static prefix + UNION is NOT bounded by prefix
            final RuntimeIntervalModelBuilder flatUnion = new RuntimeIntervalModelBuilder();
            flatUnion.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            flatUnion.intersect(day1Start, day1End);
            flatUnion.unionRuntimeTimestamp(new IndexedParameterLinkFunction(0, ColumnType.TIMESTAMP, 0), 0);
            Assert.assertFalse(flatUnion.hasStaticUpperBound());
            Assert.assertFalse(flatUnion.allIntervalsHitOnePartition(PartitionBy.DAY));
            try (RuntimeIntrinsicIntervalModel model = flatUnion.build()) {
                flatUnion.clear();
                Assert.assertFalse(model.allIntervalsHitOnePartition());
            }
        });
    }

    @Test
    public void testTreeModeCloseIsIdempotent() throws Exception {
        assertMemoryLeak(() -> {
            final CloseCountingFunction fn1 = new CloseCountingFunction(null);
            final CloseCountingFunction fn2 = new CloseCountingFunction(null);
            final CloseCountingFunction fn3 = new CloseCountingFunction(null);

            final RuntimeIntervalModelBuilder outer = new RuntimeIntervalModelBuilder();
            outer.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            outer.intersect(fn1, Long.MAX_VALUE, (short) 0, 0);

            final RuntimeIntervalModelBuilder orLeft = new RuntimeIntervalModelBuilder();
            orLeft.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            orLeft.intersect(Long.MIN_VALUE, fn2, (short) 0, 0);

            final RuntimeIntervalModelBuilder orRight = new RuntimeIntervalModelBuilder();
            orRight.of(ColumnType.TIMESTAMP, PartitionBy.DAY, configuration);
            orRight.intersect(fn3, Long.MAX_VALUE, (short) 0, 0);

            orLeft.unionBuilder(orRight, 0);
            outer.intersectBuilder(orLeft);

            final RuntimeIntrinsicIntervalModel model = outer.build();
            outer.clear();

            model.close();
            model.close();

            Assert.assertEquals(1, fn1.closeCount);
            Assert.assertEquals(1, fn2.closeCount);
            Assert.assertEquals(1, fn3.closeCount);
        });
    }

    @Test
    public void testUnionLeafRunAllNullLeavesFollowingIntersectYieldsEmptySet() throws Exception {
        assertMemoryLeak(() -> {
            final LongList intervals = new LongList();
            final ObjList<Function> dynamicFunctions = new ObjList<>();
            // every union leaf is NULL: the union expression's value is the empty set. A
            // following intersect must combine with that empty result and stay empty; it
            // must NOT be treated as the first applied expression and seed the intervals.
            for (int i = 0; i < 3; i++) {
                encodeUnionPointLeaf(intervals);
                dynamicFunctions.add(TimestampConstant.TIMESTAMP_MICRO_NULL);
            }
            IntervalUtils.encodeInterval(
                    1_500L,
                    0,
                    (short) 0,
                    IntervalDynamicIndicator.IS_HI_DYNAMIC,
                    IntervalOperation.INTERSECT,
                    intervals
            );
            dynamicFunctions.add(TimestampConstant.newInstance(6_000L, ColumnType.TIMESTAMP));
            try (RuntimeIntervalModel model = new RuntimeIntervalModel(
                    ColumnType.getTimestampDriver(ColumnType.TIMESTAMP),
                    PartitionBy.DAY,
                    intervals,
                    dynamicFunctions
            )) {
                // (empty UNION empty UNION empty) INTERSECT [1500, 6000] = empty
                assertIntervals(model.calculateIntervals(sqlExecutionContext));
            }
        });
    }

    // Control for the test above: the same all-NULL union run followed by a NON-NULL negated
    // bound already stayed empty (subtract takes the normal path), which is what made the NULL
    // variant an isolated leak rather than a broadly visible failure.
    @Test
    public void testUnionLeafRunAllNullLeavesFollowingNegatedNonNullYieldsEmptySet() throws Exception {
        assertMemoryLeak(() -> {
            final LongList intervals = new LongList();
            final ObjList<Function> dynamicFunctions = new ObjList<>();
            for (int i = 0; i < 2; i++) {
                encodeUnionPointLeaf(intervals);
                dynamicFunctions.add(TimestampConstant.TIMESTAMP_MICRO_NULL);
            }
            encodeSubtractPointLeaf(intervals);
            dynamicFunctions.add(TimestampConstant.newInstance(5_000L, ColumnType.TIMESTAMP));
            try (RuntimeIntervalModel model = new RuntimeIntervalModel(
                    ColumnType.getTimestampDriver(ColumnType.TIMESTAMP),
                    PartitionBy.DAY,
                    intervals,
                    dynamicFunctions
            )) {
                // (empty UNION empty) MINUS [5000,5000] = empty
                assertIntervals(model.calculateIntervals(sqlExecutionContext));
            }
        });
    }

    // Sibling of the intersect case above, for the NEGATED follow-on. When every union leaf is
    // NULL the run's value is the empty set and the accumulator sits at divider == 0 with
    // firstFuncApplied already true. A following negated NULL bound (`ts != $n`) must subtract
    // from that established empty set and stay empty - it must NOT be mistaken for the first
    // applied expression and seed [MIN, MAX]. IntervalExtractor has already removed the residual
    // predicate from the filter, so a full-domain seed here returns
    // every row of the table for an identically-false predicate.
    @Test
    public void testUnionLeafRunAllNullLeavesFollowingNegatedNullYieldsEmptySet() throws Exception {
        assertMemoryLeak(() -> {
            final LongList intervals = new LongList();
            final ObjList<Function> dynamicFunctions = new ObjList<>();
            for (int i = 0; i < 2; i++) {
                encodeUnionPointLeaf(intervals);
                dynamicFunctions.add(TimestampConstant.TIMESTAMP_MICRO_NULL);
            }
            encodeSubtractPointLeaf(intervals);
            dynamicFunctions.add(TimestampConstant.TIMESTAMP_MICRO_NULL);
            try (RuntimeIntervalModel model = new RuntimeIntervalModel(
                    ColumnType.getTimestampDriver(ColumnType.TIMESTAMP),
                    PartitionBy.DAY,
                    intervals,
                    dynamicFunctions
            )) {
                // (empty UNION empty) MINUS empty = empty
                assertIntervals(model.calculateIntervals(sqlExecutionContext));
            }
        });
    }

    @Test
    public void testUnionLeafRunFoldsBeforeFollowingIntersect() throws Exception {
        assertMemoryLeak(() -> {
            final LongList intervals = new LongList();
            final ObjList<Function> dynamicFunctions = new ObjList<>();
            for (long value : new long[]{8_000L, 2_000L, 5_000L, 2_000L}) {
                encodeUnionPointLeaf(intervals);
                dynamicFunctions.add(TimestampConstant.newInstance(value, ColumnType.TIMESTAMP));
            }
            // the trailing intersect leaf must see the union run already folded into one
            // sorted, coalesced accumulator
            IntervalUtils.encodeInterval(
                    1_500L,
                    0,
                    (short) 0,
                    IntervalDynamicIndicator.IS_HI_DYNAMIC,
                    IntervalOperation.INTERSECT,
                    intervals
            );
            dynamicFunctions.add(TimestampConstant.newInstance(6_000L, ColumnType.TIMESTAMP));
            try (RuntimeIntervalModel model = new RuntimeIntervalModel(
                    ColumnType.getTimestampDriver(ColumnType.TIMESTAMP),
                    PartitionBy.DAY,
                    intervals,
                    dynamicFunctions
            )) {
                assertIntervals(
                        model.calculateIntervals(sqlExecutionContext),
                        2_000L, 2_000L, 5_000L, 5_000L
                );
            }
        });
    }

    // A live union leaf must survive a following negated NULL bound: the run is non-empty, so the
    // subtract removes nothing and the accumulated point stays. Guards against over-correcting the
    // established-empty fix into "a negated NULL always yields empty".
    @Test
    public void testUnionLeafRunWithLiveLeafFollowingNegatedNullKeepsIntervals() throws Exception {
        assertMemoryLeak(() -> {
            final LongList intervals = new LongList();
            final ObjList<Function> dynamicFunctions = new ObjList<>();
            encodeUnionPointLeaf(intervals);
            dynamicFunctions.add(TimestampConstant.newInstance(1_000L, ColumnType.TIMESTAMP));
            encodeUnionPointLeaf(intervals);
            dynamicFunctions.add(TimestampConstant.TIMESTAMP_MICRO_NULL);
            encodeSubtractPointLeaf(intervals);
            dynamicFunctions.add(TimestampConstant.TIMESTAMP_MICRO_NULL);
            try (RuntimeIntervalModel model = new RuntimeIntervalModel(
                    ColumnType.getTimestampDriver(ColumnType.TIMESTAMP),
                    PartitionBy.DAY,
                    intervals,
                    dynamicFunctions
            )) {
                // ([1000,1000] UNION empty) MINUS empty = [1000,1000]
                assertIntervals(model.calculateIntervals(sqlExecutionContext), 1_000L, 1_000L);
            }
        });
    }

    @Test
    public void testUnionLeafRunsMergeOnceAndMatchIncrementalSemantics() throws Exception {
        assertMemoryLeak(() -> {
            // shuffled OR-ed point leaves with duplicates, adjacent values and a NULL: the NULL
            // is the empty-set identity, duplicates collapse, and adjacent points stay separate
            // intervals - exactly what per-leaf incremental unionInPlace used to produce
            final long[] values = {5_000L, 1_000L, 5_000L, 3_000L, 1_001L, 9_000L};
            final LongList intervals = new LongList();
            final ObjList<Function> dynamicFunctions = new ObjList<>();
            for (long value : values) {
                encodeUnionPointLeaf(intervals);
                dynamicFunctions.add(TimestampConstant.newInstance(value, ColumnType.TIMESTAMP));
            }
            encodeUnionPointLeaf(intervals);
            dynamicFunctions.add(TimestampConstant.TIMESTAMP_MICRO_NULL);
            try (RuntimeIntervalModel model = new RuntimeIntervalModel(
                    ColumnType.getTimestampDriver(ColumnType.TIMESTAMP),
                    PartitionBy.DAY,
                    intervals,
                    dynamicFunctions
            )) {
                assertIntervals(
                        model.calculateIntervals(sqlExecutionContext),
                        1_000L, 1_000L, 1_001L, 1_001L, 3_000L, 3_000L, 5_000L, 5_000L, 9_000L, 9_000L
                );
            }
        });
    }

    private static void assertDynamicModel(int timestampType, long lo, long hi) throws SqlException {
        final LongList intervals = new LongList();
        IntervalUtils.encodeInterval(
                lo,
                0,
                (short) 0,
                IntervalDynamicIndicator.IS_HI_DYNAMIC,
                IntervalOperation.INTERSECT,
                intervals
        );
        final ObjList<Function> dynamicFunctions = new ObjList<>();
        dynamicFunctions.add(TimestampConstant.newInstance(hi, timestampType));
        try (RuntimeIntervalModel model = new RuntimeIntervalModel(
                ColumnType.getTimestampDriver(timestampType),
                PartitionBy.DAY,
                intervals,
                dynamicFunctions
        )) {
            final LongList calculated = model.calculateIntervals(sqlExecutionContext);
            Assert.assertEquals(lo, calculated.getQuick(0));
            Assert.assertEquals(hi, calculated.getQuick(1));
            Assert.assertFalse(model.allIntervalsHitOnePartition());
        }
    }

    private static void assertIntervals(LongList actual, long... expectedLoHiPairs) {
        Assert.assertEquals("interval count", expectedLoHiPairs.length, actual.size());
        for (int i = 0; i < expectedLoHiPairs.length; i++) {
            Assert.assertEquals("value at index " + i, expectedLoHiPairs[i], actual.getQuick(i));
        }
    }

    private static void assertLastWeek(int type, long day) {
        final long tick = Long.MAX_VALUE - 3 * day;
        assertOnePartition(type, new LongList(new long[]{tick, tick + 1}), true, PartitionBy.WEEK);
        // 1970-01-01 was a Thursday. Count whole days before shifting to avoid overflow.
        final long lastDay = Long.MAX_VALUE / day;
        final long monday = (lastDay - (lastDay + 3) % 7) * day;
        assertOnePartition(type, new LongList(new long[]{monday - 1, monday}), false, PartitionBy.WEEK);
        assertOnePartition(type, new LongList(new long[]{monday, Long.MAX_VALUE}), true, PartitionBy.WEEK);
    }

    private static void assertNonDeterministicClassification() {
        final ObjList<Function> dynamicFunctions = new ObjList<>();
        dynamicFunctions.add(new NonDeterministicFunction());
        dynamicFunctions.add(null);
        try (RuntimeIntervalModel model = new RuntimeIntervalModel(
                ColumnType.getTimestampDriver(ColumnType.TIMESTAMP),
                PartitionBy.DAY,
                new LongList(),
                dynamicFunctions
        )) {
            Assert.assertTrue(model.isNonDeterministic());
        }
    }

    private static void assertOnePartition(int timestampType, LongList intervals, boolean expected) {
        assertOnePartition(timestampType, intervals, expected, PartitionBy.DAY);
    }

    private static void assertOnePartition(int timestampType, LongList intervals, boolean expected, int partitionBy) {
        final RuntimeIntervalModel model = new RuntimeIntervalModel(
                ColumnType.getTimestampDriver(timestampType),
                partitionBy,
                intervals
        );
        Assert.assertEquals(expected, model.allIntervalsHitOnePartition());
    }

    private static void encodeIntersectPointLeaf(LongList intervals) {
        // mirrors RuntimeIntervalModelBuilder.intersectRuntimeTimestamp encoding of `ts = $n`
        IntervalUtils.encodeInterval(
                0,
                0,
                (short) 0,
                IntervalDynamicIndicator.IS_LO_HI_DYNAMIC,
                IntervalOperation.INTERSECT,
                intervals
        );
    }

    private static void encodeSubtractPointLeaf(LongList intervals) {
        // mirrors RuntimeIntervalModelBuilder.subtractEquals encoding of a negated scalar
        // timestamp bound (`ts != $n`)
        IntervalUtils.encodeInterval(
                0,
                0,
                (short) 0,
                IntervalDynamicIndicator.IS_LO_HI_DYNAMIC,
                IntervalOperation.SUBTRACT,
                intervals
        );
    }

    private static void encodeUnionPointLeaf(LongList intervals) {
        // mirrors RuntimeIntervalModelBuilder.unionRuntimeTimestamp encoding of an OR-ed
        // scalar timestamp disjunct
        IntervalUtils.encodeInterval(
                0,
                0,
                (short) 0,
                IntervalDynamicIndicator.IS_LO_HI_DYNAMIC,
                IntervalOperation.UNION,
                intervals
        );
    }

    private void assertModelMultiRowSubQueryError(RuntimeIntrinsicIntervalModel model, int expectedPosition) {
        try (model) {
            model.calculateIntervals(sqlExecutionContext);
            Assert.fail("multi-row scalar sub-query must be rejected");
        } catch (SqlException e) {
            Assert.assertEquals(
                    "error must use the sparse cursor position, or 0 when it is unavailable",
                    expectedPosition,
                    e.getPosition()
            );
            TestUtils.assertContains(e.getFlyweightMessage(), "scalar sub-query returned more than one row");
        }
    }

    private void assertMultiRowSubQueryError(IntList positions, int expectedPosition) throws Exception {
        final ObjList<Function> dynamicFunctions = new ObjList<>();
        dynamicFunctions.add(new CursorFunction(select("SELECT ts FROM tab")));
        assertMultiRowSubQueryError(dynamicFunctions, positions, expectedPosition);
    }

    private void assertMultiRowSubQueryError(
            ObjList<Function> dynamicFunctions,
            IntList positions,
            int expectedPosition
    ) {
        final LongList intervals = new LongList();
        for (int i = 0, n = dynamicFunctions.size(); i < n; i++) {
            IntervalUtils.encodeInterval(
                    1_000L,
                    0,
                    (short) 0,
                    IntervalDynamicIndicator.IS_HI_DYNAMIC,
                    IntervalOperation.INTERSECT,
                    intervals
            );
        }
        assertModelMultiRowSubQueryError(new RuntimeIntervalModel(
                ColumnType.getTimestampDriver(ColumnType.TIMESTAMP),
                PartitionBy.DAY,
                intervals,
                dynamicFunctions,
                positions
        ), expectedPosition);
    }

    private void assertTypeLookups(CountingTypeFunction function, int expectedIntervalCount) throws SqlException {
        final LongList intervals = new LongList();
        IntervalUtils.encodeInterval(
                1_000L,
                0,
                (short) 0,
                IntervalDynamicIndicator.IS_HI_DYNAMIC,
                IntervalOperation.INTERSECT,
                intervals
        );
        final ObjList<Function> dynamicFunctions = new ObjList<>();
        dynamicFunctions.add(function);
        try (RuntimeIntervalModel model = new RuntimeIntervalModel(
                ColumnType.getTimestampDriver(ColumnType.TIMESTAMP),
                PartitionBy.DAY,
                intervals,
                dynamicFunctions
        )) {
            Assert.assertEquals(expectedIntervalCount, model.calculateIntervals(sqlExecutionContext).size());
        }
    }

    private void createTwoRowTable() throws SqlException {
        execute("create table tab as (" +
                "select timestamp_sequence(0, 1000) ts from long_sequence(2)" +
                ") timestamp(ts)");
    }

    private static class CloseCountingFunction extends TimestampFunction {
        private final RuntimeException failure;
        private int closeCount;

        private CloseCountingFunction(RuntimeException failure) {
            super(ColumnType.TIMESTAMP);
            this.failure = failure;
        }

        @Override
        public void close() {
            closeCount++;
            if (failure != null) {
                throw failure;
            }
        }

        @Override
        public long getTimestamp(Record rec) {
            return 0;
        }
    }

    private static class CountingTimestampDriver {
        private final TimestampDriver driver;
        private int floorCallCount;

        private CountingTimestampDriver() {
            final TimestampDriver delegate = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP);
            driver = (TimestampDriver) java.lang.reflect.Proxy.newProxyInstance(
                    TimestampDriver.class.getClassLoader(),
                    new Class[]{TimestampDriver.class},
                    (_, method, args) -> {
                        final Object result = method.invoke(delegate, args);
                        if (method.getName().equals("getPartitionFloorMethod")) {
                            final TimestampDriver.TimestampFloorMethod floorMethod = (TimestampDriver.TimestampFloorMethod) result;
                            return (TimestampDriver.TimestampFloorMethod) timestamp -> {
                                floorCallCount++;
                                return floorMethod.floor(timestamp);
                            };
                        }
                        return result;
                    }
            );
        }
    }

    private static class CountingTypeFunction extends IndexedParameterLinkFunction {
        private final CharSequence stringValue;
        private final long timestampValue;
        private final int type;
        private int typeCallCount;

        private CountingTypeFunction(int type, long timestampValue, CharSequence stringValue) {
            super(0, type, 0);
            this.type = type;
            this.timestampValue = timestampValue;
            this.stringValue = stringValue;
        }

        @Override
        public CharSequence getStrA(Record rec) {
            return stringValue;
        }

        @Override
        public long getTimestamp(Record rec) {
            return timestampValue;
        }

        @Override
        public int getType() {
            typeCallCount++;
            return type;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
        }
    }

    private static class CursorCloseTrackingFunction extends IndexedParameterLinkFunction {
        int closeCount;
        int cursorClosedCount;

        private CursorCloseTrackingFunction(int index) {
            super(index, ColumnType.TIMESTAMP, 0);
        }

        @Override
        public void close() {
            closeCount++;
        }

        @Override
        public void cursorClosed() {
            cursorClosedCount++;
        }
    }

    private static class FailingCursorCloseTrackingFunction extends CursorCloseTrackingFunction {
        private boolean isFailing;

        private FailingCursorCloseTrackingFunction(int index) {
            super(index);
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            if (isFailing) {
                throw SqlException.$(19, "boom");
            }
            super.init(symbolTableSource, executionContext);
        }
    }

    private static class NonDeterministicFunction extends TimestampFunction {

        private NonDeterministicFunction() {
            super(ColumnType.TIMESTAMP);
        }

        @Override
        public long getTimestamp(Record rec) {
            return 0;
        }

        @Override
        public boolean isNonDeterministic() {
            return true;
        }
    }
}
