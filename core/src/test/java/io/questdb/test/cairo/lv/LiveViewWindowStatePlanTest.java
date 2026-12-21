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

package io.questdb.test.cairo.lv;

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.lv.LiveViewAccumulatorDescriptor;
import io.questdb.cairo.lv.LiveViewAccumulatorProjection;
import io.questdb.cairo.lv.LiveViewCheckpointContracts;
import io.questdb.cairo.lv.LiveViewCheckpointDependency;
import io.questdb.cairo.lv.LiveViewCheckpointFunctionIdentity;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.lv.LiveViewWindow;
import io.questdb.cairo.lv.LiveViewWindowStatePlan;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.WindowSPI;
import io.questdb.griffin.LiveViewCompileMode;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.window.BaseWindowFunction;
import io.questdb.griffin.engine.window.WindowAccumulatorDescriptor;
import io.questdb.griffin.engine.window.WindowAccumulatorProjection;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.griffin.engine.window.WindowRecordCursorFactory;
import org.junit.Assert;
import org.junit.Test;

/**
 * Coverage for the compiled fused window-state plan: which accumulator components a
 * live view's durable state is made of, which outputs project them, and which
 * functions the group leaves on their legacy roots.
 * <p>
 * The plan is compiled but not yet persisted - the seal still writes one root per
 * function - so these cases are the whole contract it has today. Two properties matter
 * most, because everything the window-state root will do rests on them:
 * <ul>
 *     <li><b>sharing is proved, not guessed.</b> Two calls collapse onto one component
 *     when their identities match outright, and a third folds onto that component when
 *     its whole image is provably a slice of it - but never across arguments or
 *     contribution predicates, whichever of the two relations is in play. The target
 *     shape is the required negative control: {@code count(account_id)} must not read
 *     the counter inside {@code sum(amount)}, because the two disagree on every row
 *     where exactly one column is null;</li>
 *     <li><b>the layout is deterministic.</b> Components are ordered by encoded
 *     identity, never by SELECT-list order, so reordering the projections of one view
 *     must produce a byte-identical manifest. A manifest that moved would silently
 *     reinterpret leaves an earlier manifest wrote, since a fused entry carries no
 *     component tags of its own.</li>
 * </ul>
 */
public class LiveViewWindowStatePlanTest extends AbstractLiveViewTest {

    private static final int ANCHOR_BYTES = Long.BYTES;
    private static final int COUNT_STATE_BYTES = Long.BYTES;
    private static final int EXTREMUM_STATE_BYTES = Long.BYTES;
    private static final int KAHAN_STATE_BYTES = 2 * Double.BYTES + Long.BYTES;
    private static final int SUM_STATE_BYTES = Double.BYTES + Long.BYTES;
    private static final int WELFORD_STATE_BYTES = 2 * Double.BYTES + Long.BYTES;

    @Test
    public void testADecimalCountFusesWhileADecimalSumKeepsItsOwnRoot() throws Exception {
        assertMemoryLeak(() -> {
            createNumericBaseTable();
            // A DECIMAL sum accumulates into a Decimal128 or Decimal256 beside a
            // null-state flag, which is a state shape the component families do not
            // describe, so it declines and there is no group at all. The window still
            // gets its plan: the anchor-only shape, whose root carries the keys and their
            // anchor values while the sum keeps the function root it has outside a group.
            assertPlan(
                    "select ts, sym, sum(dec) over w as d "
                            + "from nums window w as (partition by sym order by ts anchor daily '00:00')",
                    LiveViewWindowStatePlanTest::assertAnchorOnlyPlan
            );
            // A count over a DECIMAL column is not a decimal accumulator. It is the same
            // counting implementation every other count uses, under that width's own null
            // test, so it is an ordinary non-null-count component.
            assertPlan(
                    "select ts, sym, count(dec) over w as c "
                            + "from nums window w as (partition by sym order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(1, plan.getComponentCount());
                        Assert.assertEquals(1, plan.getProjectionCount());
                        Assert.assertEquals(0, plan.getResidualFunctions().size());
                        Assert.assertEquals(ANCHOR_BYTES + COUNT_STATE_BYTES, plan.getTotalInlineStateBytes());
                        Assert.assertEquals(
                                WindowAccumulatorDescriptor.CONTRIBUTION_TYPED_NOT_NULL,
                                plan.getComponent(0).getRuntime().getContributionKind()
                        );
                    }
            );
            // Beside a fusible call the sum is an ordinary residual: the group forms
            // around what it can carry rather than declining whole.
            assertPlan(
                    "select ts, sym, sum(l) over w as s, sum(dec) over w as d "
                            + "from nums window w as (partition by sym order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(1, plan.getComponentCount());
                        Assert.assertEquals(1, plan.getProjectionCount());
                        Assert.assertEquals(1, plan.getResidualFunctions().size());
                        Assert.assertEquals(ANCHOR_BYTES + SUM_STATE_BYTES, plan.getTotalInlineStateBytes());
                    }
            );
        });
    }

    @Test
    public void testADecimalCountOverTwoWidthsStaysTwoComponents() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table decs (ts timestamp, sym symbol, narrow decimal(9,2), wide decimal(30,2)) "
                    + "timestamp(ts) partition by day wal");
            // Both counts name CONTRIBUTION_TYPED_NOT_NULL, and the predicate behind that
            // name is a different one for each: the count factory picks its null test off
            // the argument's decimal width. The argument type is in the identity, which is
            // what keeps the two apart.
            assertPlan(
                    "select ts, sym, count(narrow) over w as cn, count(wide) over w as cw "
                            + "from decs window w as (partition by sym order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(2, plan.getComponentCount());
                        Assert.assertEquals(2, plan.getProjectionCount());
                        Assert.assertEquals(ANCHOR_BYTES + 2 * COUNT_STATE_BYTES, plan.getTotalInlineStateBytes());
                    }
            );
            // Two counts over one column are one component, exactly as over any other
            // argument type - the merge is on the identity and nothing about DECIMAL
            // changes it.
            assertPlan(
                    "select ts, sym, count(wide) over w as c1, count(wide) over w as c2 "
                            + "from decs window w as (partition by sym order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(1, plan.getComponentCount());
                        Assert.assertEquals(ANCHOR_BYTES + COUNT_STATE_BYTES, plan.getTotalInlineStateBytes());
                    }
            );
        });
    }

    @Test
    public void testAGroupWiderThanOneRangeRingEntryStillFuses() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table wide (ts timestamp, sym symbol, a double, b double, c double, d double) "
                    + "timestamp(ts) partition by day wal");
            // Four (sum, nonNullCount) components beside the anchor is 72 bytes, past what
            // a RANGE ring entry inlines at its widest and past the budget the first fused
            // release carried. What admits it is the measurement behind
            // MAX_INLINE_LEAF_STATE_BYTES: inside the budget a wider entry costs linearly
            // more and nothing else changes, while declining the group sends every
            // function back to a root of its own and costs several times the seal.
            assertPlan(
                    "select ts, sym, sum(a) over w as sa, sum(b) over w as sb, "
                            + "sum(c) over w as sc, sum(d) over w as sd from wide "
                            + "window w as (partition by sym order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(4, plan.getComponentCount());
                        Assert.assertEquals(4, plan.getProjectionCount());
                        Assert.assertEquals(0, plan.getResidualFunctions().size());
                        Assert.assertEquals(ANCHOR_BYTES + 4 * SUM_STATE_BYTES, plan.getTotalInlineStateBytes());
                    }
            );
        });
    }

    @Test
    public void testASecondFusedGroupIsUnreachableFromTheLiveViewSyntax() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTable();
            // A fused group needs a partitioned window over an unbounded frame whose
            // per-partition state an anchor resets. Every route to a second one is
            // closed at CREATE, which is why there is one window-state root and not a
            // root per window group.
            //
            // Route 1: a second anchored named WINDOW. The runtime dispatches
            // resetPartition through one LiveViewWindow, so the parser admits one.
            assertCreateRejected(
                    "select ts, sym, sum(x) over w1 as s1, sum(y) over w2 as s2 from base "
                            + "window w1 as (partition by sym order by ts anchor daily '00:00'), "
                            + "       w2 as (partition by sym order by ts anchor daily '06:00')",
                    "at most one anchored WINDOW"
            );
            // Route 2: an inline OVER (...) carrying its own ANCHOR. It parses, but the
            // persisted anchor spec is captured from named WINDOW clauses alone, so the
            // reset would never dispatch.
            assertCreateRejected(
                    "select ts, sym, sum(x) over w as s, "
                            + "sum(y) over (partition by sym order by ts anchor daily '06:00') as s2 "
                            + "from base window w as (partition by sym order by ts anchor daily '00:00')",
                    "ANCHOR is only supported on named WINDOW clauses"
            );
            // Route 3: a second window over the same unbounded frame but with no anchor
            // at all. Its per-partition state has no finite influence bound and grows
            // with the key count, so CREATE turns it away before fusion is a question.
            assertCreateRejected(
                    "select ts, sym, sum(x) over w as s, sum(y) over w2 as s2 from base "
                            + "window w as (partition by sym order by ts anchor daily '00:00'), "
                            + "       w2 as (partition by sym order by ts)",
                    "must have an ANCHOR clause"
            );
            // What a second named WINDOW may be is a bounded one, and a bounded frame
            // keeps sliding across bucket crossings rather than resetting with the
            // anchor. It compiles, stays out of the group, and keeps the legacy root it
            // has - one fused group beside one residual, not two groups.
            assertPlan(
                    "select ts, sym, sum(x) over w as s, sum(y) over w2 as b from base "
                            + "window w as (partition by sym order by ts anchor daily '00:00'), "
                            + "       w2 as (partition by sym order by ts rows between 3 preceding and current row)",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(1, plan.getComponentCount());
                        Assert.assertEquals(1, plan.getProjectionCount());
                        Assert.assertEquals(1, plan.getResidualFunctions().size());
                    }
            );
        });
    }

    @Test
    public void testAnIntegralArgumentJoinsTheAccumulatorItWidensInto() throws Exception {
        assertMemoryLeak(() -> {
            createNumericBaseTable();
            // There is no sum(L) window factory. A LONG column matches sum(D), avg(D)
            // and count(D) by numeric widening, and the parser wraps none of the three
            // in a cast to do it, so all three hold the column itself and read it
            // through one getDouble. That is what makes their counters the same
            // counter, exactly as they are over a DOUBLE column.
            assertPlan(
                    "select ts, sym, sum(l) over w as s, avg(l) over w as a, count(l) over w as c "
                            + "from nums window w as (partition by sym order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(1, plan.getComponentCount());
                        Assert.assertEquals(3, plan.getProjectionCount());
                        Assert.assertEquals(0, plan.getResidualFunctions().size());
                        Assert.assertEquals(ANCHOR_BYTES + SUM_STATE_BYTES, plan.getTotalInlineStateBytes());
                        // The identity keys by the column's own type and not by the
                        // factory's, because the widening is what the predicate was
                        // proved through: a component over a LONG column and one over a
                        // DOUBLE column are two different proofs.
                        Assert.assertEquals(ColumnType.LONG, plan.getComponent(0).getRuntime().getArgumentColumnType());
                        Assert.assertEquals(
                                WindowAccumulatorDescriptor.CONTRIBUTION_FINITE_DOUBLE,
                                plan.getComponent(0).getRuntime().getContributionKind()
                        );
                        Assert.assertTrue(plan.getProjection(2).getRuntime().isDerived());
                    }
            );
            // The dispersion family widens the same way, and the count folds onto
            // Welford's counter over an INT column as it does over a DOUBLE one.
            assertPlan(
                    "select ts, sym, stddev_samp(i) over w as sd, count(i) over w as c "
                            + "from nums window w as (partition by sym order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(1, plan.getComponentCount());
                        Assert.assertEquals(
                                WindowAccumulatorDescriptor.FAMILY_DOUBLE_WELFORD,
                                plan.getComponent(0).getFamily()
                        );
                        Assert.assertEquals(ColumnType.INT, plan.getComponent(0).getRuntime().getArgumentColumnType());
                        Assert.assertEquals(ANCHOR_BYTES + WELFORD_STATE_BYTES, plan.getTotalInlineStateBytes());
                    }
            );
            // Two columns are two accumulators however alike their types widen, and a
            // SHORT column is not a LONG one even where neither can hold a null the
            // other cannot: the identity must not depend on the data.
            assertPlan(
                    "select ts, sym, sum(l) over w as s, count(i) over w as ci, count(sh) over w as cs "
                            + "from nums window w as (partition by sym order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(3, plan.getComponentCount());
                        Assert.assertEquals(
                                ANCHOR_BYTES + SUM_STATE_BYTES + 2 * COUNT_STATE_BYTES,
                                plan.getTotalInlineStateBytes()
                        );
                    }
            );
        });
    }

    @Test
    public void testTheExtremaAndTheCompensatedTotalJoinTheGroup() throws Exception {
        assertMemoryLeak(() -> {
            createNumericBaseTable();
            execute("create table extrema (ts timestamp, sym symbol, x double, l long, d date) "
                    + "timestamp(ts) partition by day wal");
            // A running extremum is one slot and the whole of the state its family declares,
            // which is what admits it here: the implementation reads the slot's own null
            // sentinel as "no row has contributed" rather than keeping a flag beside it, so
            // the group's value carries the same one word the private map did.
            //
            // The four calls are four components. A maximum and a minimum are not readable
            // out of each other however identical the rest of the window is, and neither is
            // a run inside the sum beside them - a running total is not the largest thing
            // ever added to it - so nothing here merges or folds.
            assertPlan(
                    "select ts, sym, max(x) over w as mx, min(x) over w as mn, "
                            + "sum(x) over w as s, count(x) over w as c "
                            + "from extrema window w as (partition by sym order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(3, plan.getComponentCount());
                        Assert.assertEquals(4, plan.getProjectionCount());
                        Assert.assertEquals(0, plan.getResidualFunctions().size());
                        // Canonical identity order, which is by family: the sum leads, the
                        // maximum follows it and the minimum follows that, whatever order
                        // the SELECT list named them in.
                        Assert.assertEquals(
                                WindowAccumulatorDescriptor.FAMILY_DOUBLE_SUM_COUNT,
                                plan.getComponent(0).getFamily()
                        );
                        Assert.assertEquals(
                                WindowAccumulatorDescriptor.FAMILY_DOUBLE_MAX,
                                plan.getComponent(1).getFamily()
                        );
                        Assert.assertEquals(
                                WindowAccumulatorDescriptor.FAMILY_DOUBLE_MIN,
                                plan.getComponent(2).getFamily()
                        );
                        Assert.assertEquals(EXTREMUM_STATE_BYTES, plan.getComponent(1).getStateLength());
                        Assert.assertEquals(EXTREMUM_STATE_BYTES, plan.getComponent(2).getStateLength());
                        Assert.assertEquals(
                                ANCHOR_BYTES + SUM_STATE_BYTES + 2 * EXTREMUM_STATE_BYTES,
                                plan.getTotalInlineStateBytes()
                        );
                        // The count is the only one of the four that reads a slice its own
                        // function would not have persisted alone.
                        Assert.assertFalse(plan.getProjection(0).getRuntime().isDerived());
                        Assert.assertFalse(plan.getProjection(1).getRuntime().isDerived());
                        Assert.assertFalse(plan.getProjection(2).getRuntime().isDerived());
                        Assert.assertTrue(plan.getProjection(3).getRuntime().isDerived());
                    }
            );
            // The 64-bit extremum is one family serving three argument types, and the
            // argument type still separates the identities: the three store the same
            // payload word and count different columns' rows.
            assertPlan(
                    "select ts, sym, max(l) over w as ml, max(d) over w as md, max(ts) over w as mt "
                            + "from extrema window w as (partition by sym order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(3, plan.getComponentCount());
                        Assert.assertEquals(0, plan.getResidualFunctions().size());
                        for (int i = 0; i < 3; i++) {
                            Assert.assertEquals(
                                    WindowAccumulatorDescriptor.FAMILY_LONG_MAX,
                                    plan.getComponent(i).getFamily()
                            );
                            Assert.assertEquals(EXTREMUM_STATE_BYTES, plan.getComponent(i).getStateLength());
                        }
                        Assert.assertEquals(
                                ANCHOR_BYTES + 3 * EXTREMUM_STATE_BYTES,
                                plan.getTotalInlineStateBytes()
                        );
                    }
            );
            // The compensated total is three slots in the order its own implementation
            // keeps them, so it fuses on the same terms - and a count over the same column
            // folds onto the counter it ends with, exactly as it does onto a plain sum's.
            assertPlan(
                    "select ts, sym, ksum(x) over w as k, count(x) over w as c "
                            + "from extrema window w as (partition by sym order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(1, plan.getComponentCount());
                        Assert.assertEquals(2, plan.getProjectionCount());
                        Assert.assertEquals(0, plan.getResidualFunctions().size());
                        Assert.assertEquals(
                                WindowAccumulatorDescriptor.FAMILY_DOUBLE_KAHAN_SUM_COUNT,
                                plan.getComponent(0).getFamily()
                        );
                        Assert.assertEquals(ANCHOR_BYTES + KAHAN_STATE_BYTES, plan.getTotalInlineStateBytes());
                        Assert.assertTrue(plan.getProjection(1).getRuntime().isDerived());
                    }
            );
            // A compensated total and a plain one are different numbers over the same rows,
            // which is what the compensation is for, so neither reads the other's slice.
            assertPlan(
                    "select ts, sym, ksum(x) over w as k, sum(x) over w as s "
                            + "from extrema window w as (partition by sym order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(2, plan.getComponentCount());
                        Assert.assertEquals(0, plan.getResidualFunctions().size());
                        Assert.assertEquals(
                                ANCHOR_BYTES + SUM_STATE_BYTES + KAHAN_STATE_BYTES,
                                plan.getTotalInlineStateBytes()
                        );
                    }
            );
            // A DECIMAL extremum keeps its argument's own payload, which is a slot wider
            // than a word for the two wide widths and a codec this build does not have for
            // any of the six. It stays residual, and says so beside a call that fuses.
            assertPlan(
                    "select ts, sym, max(dec) over w as md, count(dec) over w as c "
                            + "from nums window w as (partition by sym order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(1, plan.getComponentCount());
                        Assert.assertEquals(1, plan.getProjectionCount());
                        Assert.assertEquals(1, plan.getResidualFunctions().size());
                        Assert.assertEquals(
                                WindowAccumulatorDescriptor.FAMILY_NON_NULL_COUNT,
                                plan.getComponent(0).getFamily()
                        );
                    }
            );
        });
    }

    @Test
    public void testBoundedWindowBesideTheAnchoredOneStaysResidual() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTable();
            // The bounded ROWS window keeps sliding across bucket crossings, so the anchor
            // does not reset it and the runtime never collects it. It keeps its own root.
            assertPlan(
                    "select ts, sym, sum(x) over w as s, "
                            + "sum(x) over (partition by sym order by ts rows between 3 preceding and current row) as b "
                            + "from base window w as (partition by sym order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(1, plan.getComponentCount());
                        Assert.assertEquals(1, plan.getProjectionCount());
                        Assert.assertEquals(1, plan.getResidualFunctions().size());
                    }
            );
        });
    }

    @Test
    public void testContributionSemanticsSeparateTwoCounters() {
        // count over a DOUBLE counts finite values, exactly as a DOUBLE sum's own counter
        // does, so the two agree on infinities as well as on NULL.
        Assert.assertEquals(
                WindowAccumulatorDescriptor.CONTRIBUTION_FINITE_DOUBLE,
                WindowAccumulatorDescriptor.contributionKindFor(
                        WindowAccumulatorDescriptor.FAMILY_NON_NULL_COUNT,
                        ColumnType.DOUBLE
                )
        );
        Assert.assertEquals(
                WindowAccumulatorDescriptor.CONTRIBUTION_TYPED_NOT_NULL,
                WindowAccumulatorDescriptor.contributionKindFor(
                        WindowAccumulatorDescriptor.FAMILY_NON_NULL_COUNT,
                        ColumnType.SYMBOL
                )
        );
        // An integral column has no sum factory of its own: it widens into sum(D),
        // avg(D) and count(D) alike, so one predicate covers all of them.
        Assert.assertEquals(
                WindowAccumulatorDescriptor.CONTRIBUTION_FINITE_DOUBLE,
                WindowAccumulatorDescriptor.contributionKindFor(
                        WindowAccumulatorDescriptor.FAMILY_DOUBLE_SUM_COUNT,
                        ColumnType.LONG
                )
        );
        Assert.assertEquals(
                WindowAccumulatorDescriptor.CONTRIBUTION_FINITE_DOUBLE,
                WindowAccumulatorDescriptor.contributionKindFor(
                        WindowAccumulatorDescriptor.FAMILY_NON_NULL_COUNT,
                        ColumnType.LONG
                )
        );
        // Widening is necessary and not sufficient. A CHAR column reaches sum(D) too,
        // but its count resolves to the VARCHAR factory and a null test, so the two
        // would count different rows and neither family names a predicate for it. So
        // does a STRING, which sum(D) reaches by parsing the text.
        Assert.assertEquals(
                WindowAccumulatorDescriptor.CONTRIBUTION_NONE,
                WindowAccumulatorDescriptor.contributionKindFor(
                        WindowAccumulatorDescriptor.FAMILY_DOUBLE_SUM_COUNT,
                        ColumnType.CHAR
                )
        );
        Assert.assertNull(LiveViewAccumulatorDescriptor.of(
                WindowAccumulatorDescriptor.FAMILY_NON_NULL_COUNT,
                0,
                ColumnType.STRING
        ));
        // And DECIMAL never widens at all - it has factories of its own.
        Assert.assertEquals(
                WindowAccumulatorDescriptor.CONTRIBUTION_NONE,
                WindowAccumulatorDescriptor.contributionKindFor(
                        WindowAccumulatorDescriptor.FAMILY_DOUBLE_SUM_COUNT,
                        ColumnType.getDecimalType(18, 3)
                )
        );

        // The same argument under two families is two components: one counts finite
        // doubles alongside their sum, the other only counts.
        final LiveViewAccumulatorDescriptor sumCount = component(
                WindowAccumulatorDescriptor.FAMILY_DOUBLE_SUM_COUNT,
                2,
                ColumnType.DOUBLE
        );
        final LiveViewAccumulatorDescriptor count = component(
                WindowAccumulatorDescriptor.FAMILY_NON_NULL_COUNT,
                2,
                ColumnType.DOUBLE
        );
        Assert.assertFalse(sumCount.isSameIdentity(count));
        // And so is the same family over two different columns - the target shape's
        // negative control, in its smallest form.
        Assert.assertFalse(count.isSameIdentity(component(
                WindowAccumulatorDescriptor.FAMILY_NON_NULL_COUNT,
                1,
                ColumnType.DOUBLE
        )));
    }

    @Test
    public void testCountOverTheSummedColumnDerivesFromTheSumsCounter() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTable();
            // The acceptance shape: three calls, one 16-byte accumulator, a 24-byte fused
            // entry. sum and avg merge on identical identities; count folds onto the
            // counter beside their sum, which it may because both count the finite values
            // of the same column.
            assertPlan(
                    "select ts, sym, sum(x) over w as s, avg(x) over w as a, count(x) over w as c "
                            + "from base window w as (partition by sym order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(1, plan.getComponentCount());
                        Assert.assertEquals(3, plan.getProjectionCount());
                        Assert.assertEquals(ANCHOR_BYTES + SUM_STATE_BYTES, plan.getTotalInlineStateBytes());
                        Assert.assertEquals(
                                WindowAccumulatorDescriptor.FAMILY_DOUBLE_SUM_COUNT,
                                plan.getComponent(0).getFamily()
                        );
                        for (int i = 0; i < 3; i++) {
                            Assert.assertEquals(
                                    "every projection reads the one accumulator",
                                    0,
                                    plan.getProjection(i).getComponentIndex()
                            );
                        }

                        // The two that persist the component read the whole of it; the
                        // derived one reads the counter inside it and stops there.
                        final LiveViewAccumulatorProjection sum = plan.getProjection(0);
                        final LiveViewAccumulatorProjection count = plan.getProjection(2);
                        Assert.assertFalse(sum.getRuntime().isDerived());
                        Assert.assertFalse(plan.getProjection(1).getRuntime().isDerived());
                        Assert.assertTrue(count.getRuntime().isDerived());
                        Assert.assertEquals(sum.getComponentStateOffset(), sum.getFunctionStateOffset());
                        Assert.assertEquals(SUM_STATE_BYTES, sum.getFunctionStateLength());
                        Assert.assertEquals(count.getNonNullCountFieldOffset(), count.getFunctionStateOffset());
                        Assert.assertEquals(COUNT_STATE_BYTES, count.getFunctionStateLength());
                        Assert.assertEquals(
                                "the derived slice sits inside the host, not beside it",
                                count.getComponentStateOffset() + Double.BYTES,
                                count.getFunctionStateOffset()
                        );

                        // The count freezes eight bytes and the component is sixteen, so it
                        // could never write the image it reads. The contributor stays a
                        // function that persists the whole component.
                        Assert.assertSame(plan.getProjectionFunction(0), plan.getContributor(0));
                        Assert.assertNotSame(plan.getProjectionFunction(2), plan.getContributor(0));
                    }
            );

            // Which call comes first must not decide any of it: the fold reads the
            // component set, and a manifest that moved with SELECT-list order would make
            // reordering two outputs force a conversion seal.
            Assert.assertArrayEquals(
                    manifestOf("select ts, sym, sum(x) over w as s, count(x) over w as c "
                            + "from base window w as (partition by sym order by ts anchor daily '00:00')"),
                    manifestOf("select ts, sym, count(x) over w as c, sum(x) over w as s "
                            + "from base window w as (partition by sym order by ts anchor daily '00:00')")
            );
        });
    }

    @Test
    public void testCountWithNoSumBesideItKeepsItsOwnComponent() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTable();
            // Nothing to fold onto: the counter is the whole durable state, and its own
            // family is what persists it. Eight inline bytes, not sixteen.
            assertPlan(
                    "select ts, sym, count(x) over w as c "
                            + "from base window w as (partition by sym order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(1, plan.getComponentCount());
                        Assert.assertEquals(
                                WindowAccumulatorDescriptor.FAMILY_NON_NULL_COUNT,
                                plan.getComponent(0).getFamily()
                        );
                        Assert.assertEquals(ANCHOR_BYTES + COUNT_STATE_BYTES, plan.getTotalInlineStateBytes());
                        Assert.assertFalse(plan.getProjection(0).getRuntime().isDerived());
                        Assert.assertSame(plan.getProjectionFunction(0), plan.getContributor(0));
                    }
            );
            // And a sum over a different column is not something to fold onto either.
            assertPlan(
                    "select ts, sym, sum(y) over w as s, count(x) over w as c "
                            + "from base window w as (partition by sym order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(2, plan.getComponentCount());
                        Assert.assertEquals(
                                ANCHOR_BYTES + SUM_STATE_BYTES + COUNT_STATE_BYTES,
                                plan.getTotalInlineStateBytes()
                        );
                    }
            );
        });
    }

    @Test
    public void testDerivationIsProvedFromTheComponentIdentityAndNotTheArithmetic() {
        final LiveViewAccumulatorDescriptor sumCount = component(
                WindowAccumulatorDescriptor.FAMILY_DOUBLE_SUM_COUNT,
                2,
                ColumnType.DOUBLE
        );
        final LiveViewAccumulatorDescriptor count = component(
                WindowAccumulatorDescriptor.FAMILY_NON_NULL_COUNT,
                2,
                ColumnType.DOUBLE
        );
        // A component always contains itself, at offset zero.
        Assert.assertEquals(0, sumCount.derivedStateOffset(sumCount));
        // And it contains the bare counter over its own argument, at the counter's own
        // field offset - which is the whole of what makes count(x) free beside sum(x).
        Assert.assertEquals(
                sumCount.getFieldOffset(WindowAccumulatorDescriptor.FIELD_NON_NULL_COUNT),
                sumCount.derivedStateOffset(count)
        );
        // Not the other way round: eight bytes do not contain sixteen.
        Assert.assertEquals(-1, count.derivedStateOffset(sumCount));
        // A different column is a different accumulator however alike the families read.
        Assert.assertEquals(-1, sumCount.derivedStateOffset(component(
                WindowAccumulatorDescriptor.FAMILY_NON_NULL_COUNT,
                1,
                ColumnType.DOUBLE
        )));
        // And so is a counter over a differently typed argument: a SYMBOL count tests for
        // null where the DOUBLE accumulators test for finiteness, so the two disagree on
        // any infinity even before their columns do.
        Assert.assertEquals(-1, sumCount.derivedStateOffset(component(
                WindowAccumulatorDescriptor.FAMILY_NON_NULL_COUNT,
                2,
                ColumnType.SYMBOL
        )));
    }

    @Test
    public void testCountStarJoinsAsARowCountAndNeverMergesWithACountOverAColumn() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTable();
            // count(*) counts rows rather than an argument's non-null values. It has its
            // own family and joins the group under it, but the two counters stay apart:
            // they disagree on every row where the counted column is null, and an identity
            // that merged them would depend on the data rather than on the query.
            assertPlan(
                    "select ts, sym, count(*) over w as r, count(x) over w as c "
                            + "from base window w as (partition by sym order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(2, plan.getComponentCount());
                        Assert.assertEquals(2, plan.getProjectionCount());
                        Assert.assertEquals(0, plan.getResidualFunctions().size());
                        Assert.assertEquals(
                                ANCHOR_BYTES + 2 * COUNT_STATE_BYTES,
                                plan.getTotalInlineStateBytes()
                        );
                        Assert.assertFalse(plan.getProjection(0).getRuntime().isDerived());
                        Assert.assertFalse(plan.getProjection(1).getRuntime().isDerived());
                        Assert.assertNotEquals(
                                "a row count must not read a non-null count's counter",
                                plan.getProjection(0).getComponentIndex(),
                                plan.getProjection(1).getComponentIndex()
                        );
                    }
            );
            // Nor with the counter inside a sum, for the same reason and at the same
            // eight bytes: the fold needs containment, and a row count is not contained
            // in a counter that skips rows.
            assertPlan(
                    "select ts, sym, sum(x) over w as s, count(*) over w as c "
                            + "from base window w as (partition by sym order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(2, plan.getComponentCount());
                        Assert.assertEquals(
                                ANCHOR_BYTES + SUM_STATE_BYTES + COUNT_STATE_BYTES,
                                plan.getTotalInlineStateBytes()
                        );
                    }
            );
            // An expression argument is not a direct column reference, and SQL text equality
            // is not a proof that two expressions are the same accumulator. With nothing else
            // to group, every projection declines and the window is left with the
            // anchor-only plan.
            assertPlan(
                    "select ts, sym, sum(x + 1) over w as s "
                            + "from base window w as (partition by sym order by ts anchor daily '00:00')",
                    LiveViewWindowStatePlanTest::assertAnchorOnlyPlan
            );
        });
    }

    @Test
    public void testACountOverThePartitionKeyJoinsTheRowCountItIsBesideAndNothingElse() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table keyed (ts timestamp, sym symbol, other symbol, x double) "
                    + "timestamp(ts) partition by day wal");
            // A partition's rows all carry the same sym, so count(sym) is that partition's
            // row count wherever sym is present. It reads the counter count(*) keeps -
            // corrected per row by a test on the key - instead of persisting a second one.
            assertPlan(
                    "select ts, sym, count(*) over w as r, count(sym) over w as c "
                            + "from keyed window w as (partition by sym order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(1, plan.getComponentCount());
                        Assert.assertEquals(2, plan.getProjectionCount());
                        Assert.assertEquals(0, plan.getResidualFunctions().size());
                        Assert.assertEquals(
                                WindowAccumulatorDescriptor.FAMILY_ROW_COUNT,
                                plan.getComponent(0).getFamily()
                        );
                        Assert.assertEquals(ANCHOR_BYTES + COUNT_STATE_BYTES, plan.getTotalInlineStateBytes());
                        Assert.assertFalse(plan.getProjection(0).isPartitionKeyGuarded());
                        Assert.assertTrue(plan.getProjection(1).isPartitionKeyGuarded());
                        // The guarded call's own counter is not the component's, so it may
                        // never be the one that maintains it - whatever the output order.
                        Assert.assertSame(plan.getProjectionFunction(0), plan.getContributor(0));
                    }
            );
            // The same two the other way round in the SELECT list. The contributor follows
            // the projection kinds rather than the positions, so it is still the count(*).
            assertPlan(
                    "select ts, sym, count(sym) over w as c, count(*) over w as r "
                            + "from keyed window w as (partition by sym order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(1, plan.getComponentCount());
                        Assert.assertTrue(plan.getProjection(0).isPartitionKeyGuarded());
                        Assert.assertSame(plan.getProjectionFunction(1), plan.getContributor(0));
                    }
            );
            // A partitioned row_number() is the other reading of a row count, and hosts it
            // just as well.
            assertPlan(
                    "select ts, sym, row_number() over w as rn, count(sym) over w as c "
                            + "from keyed window w as (partition by sym order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(1, plan.getComponentCount());
                        Assert.assertSame(plan.getProjectionFunction(0), plan.getContributor(0));
                    }
            );
            // Without a host the count keeps its own non-null counter, exactly as before.
            // The row count of the NULL-key partition would otherwise be maintained by the
            // guarded call alone, which keeps a different number - and the leaf carries no
            // tag that would say so.
            assertPlan(
                    "select ts, sym, count(sym) over w as c "
                            + "from keyed window w as (partition by sym order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(1, plan.getComponentCount());
                        Assert.assertEquals(
                                WindowAccumulatorDescriptor.FAMILY_NON_NULL_COUNT,
                                plan.getComponent(0).getFamily()
                        );
                        Assert.assertFalse(plan.getProjection(0).isPartitionKeyGuarded());
                    }
            );
            // A count over some other column is not constant across the partition, so it
            // stays a counter of its own however many row counts sit beside it.
            assertPlan(
                    "select ts, sym, count(*) over w as r, count(other) over w as c "
                            + "from keyed window w as (partition by sym order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(2, plan.getComponentCount());
                        Assert.assertEquals(
                                ANCHOR_BYTES + 2 * COUNT_STATE_BYTES,
                                plan.getTotalInlineStateBytes()
                        );
                    }
            );
            // Two partition terms: the key is a tuple and "the partition key is absent" is
            // a different question from "this one column is".
            assertPlan(
                    "select ts, sym, count(*) over w as r, count(sym) over w as c "
                            + "from keyed window w as (partition by sym, other order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(2, plan.getComponentCount());
                    }
            );
            // A DOUBLE key contributes under Numbers.isFinite rather than under a null
            // test, so a partition keyed by an infinity is a present key whose count(x)
            // counts nothing. The guard cannot be read off the key's presence there, and
            // the count keeps its own component.
            assertPlan(
                    "select ts, x, count(*) over w as r, count(x) over w as c "
                            + "from keyed window w as (partition by x order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(2, plan.getComponentCount());
                    }
            );
        });
    }

    @Test
    public void testCountStarAndRowNumberShareOneRowCounter() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTable();
            // Both keep the count of rows since the partition's last anchor crossing, and
            // after n rows both read n off it. One component, eight inline bytes, and the
            // second call costs nothing.
            assertPlan(
                    "select ts, sym, count(*) over w as c, row_number() over w as rn "
                            + "from base window w as (partition by sym order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(1, plan.getComponentCount());
                        Assert.assertEquals(2, plan.getProjectionCount());
                        Assert.assertEquals(0, plan.getResidualFunctions().size());
                        Assert.assertEquals(
                                WindowAccumulatorDescriptor.FAMILY_ROW_COUNT,
                                plan.getComponent(0).getFamily()
                        );
                        Assert.assertEquals(ANCHOR_BYTES + COUNT_STATE_BYTES, plan.getTotalInlineStateBytes());
                        // Neither is derived - each persists the whole component - so the
                        // contributor is decided by output position, and only it updates.
                        Assert.assertFalse(plan.getProjection(0).getRuntime().isDerived());
                        Assert.assertFalse(plan.getProjection(1).getRuntime().isDerived());
                        Assert.assertSame(plan.getProjectionFunction(0), plan.getContributor(0));
                    }
            );
            // A row_number() beside a count(x) is two components: one counts rows and the
            // other counts a column's non-null values.
            assertPlan(
                    "select ts, sym, row_number() over w as rn, count(x) over w as c "
                            + "from base window w as (partition by sym order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(2, plan.getComponentCount());
                        Assert.assertEquals(
                                ANCHOR_BYTES + 2 * COUNT_STATE_BYTES,
                                plan.getTotalInlineStateBytes()
                        );
                    }
            );
        });
    }

    @Test
    public void testTheFourWelfordCallsShareOneAccumulatorAndACountFoldsOntoIt() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTable();
            // stddev_samp, stddev_pop, var_samp and var_pop are one implementation with two
            // flags flipped, and the flags decide only what is read off the state. Five
            // calls, one 24-byte accumulator, a 32-byte fused entry: the count folds onto
            // Welford's counter, which increments under the same isFinite test it would
            // have counted with on its own.
            assertPlan(
                    "select ts, sym, stddev_samp(x) over w as ss, stddev_pop(x) over w as sp, "
                            + "var_samp(x) over w as vs, var_pop(x) over w as vp, count(x) over w as c "
                            + "from base window w as (partition by sym order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(1, plan.getComponentCount());
                        Assert.assertEquals(5, plan.getProjectionCount());
                        Assert.assertEquals(0, plan.getResidualFunctions().size());
                        Assert.assertEquals(
                                WindowAccumulatorDescriptor.FAMILY_DOUBLE_WELFORD,
                                plan.getComponent(0).getFamily()
                        );
                        Assert.assertEquals(
                                ANCHOR_BYTES + WELFORD_STATE_BYTES,
                                plan.getTotalInlineStateBytes()
                        );
                        for (int i = 0; i < 5; i++) {
                            Assert.assertEquals(
                                    "every projection reads the one accumulator",
                                    0,
                                    plan.getProjection(i).getComponentIndex()
                            );
                        }
                        Assert.assertEquals(
                                WindowAccumulatorProjection.PROJECTION_STDDEV_SAMP,
                                plan.getProjection(0).getKind()
                        );
                        Assert.assertEquals(
                                WindowAccumulatorProjection.PROJECTION_VAR_POP,
                                plan.getProjection(3).getKind()
                        );
                        // Only the count is derived, and its slice is the counter at the
                        // end of Welford's image rather than the whole of it.
                        final LiveViewAccumulatorProjection count = plan.getProjection(4);
                        Assert.assertFalse(plan.getProjection(0).getRuntime().isDerived());
                        Assert.assertTrue(count.getRuntime().isDerived());
                        Assert.assertEquals(COUNT_STATE_BYTES, count.getFunctionStateLength());
                        Assert.assertEquals(count.getNonNullCountFieldOffset(), count.getFunctionStateOffset());
                        Assert.assertEquals(
                                count.getComponentStateOffset() + 2 * Double.BYTES,
                                count.getFunctionStateOffset()
                        );
                        // The count freezes eight bytes and the component is twenty-four,
                        // so it could never write the image it reads.
                        Assert.assertSame(plan.getProjectionFunction(0), plan.getContributor(0));
                    }
            );
            // A Welford accumulator over one column and a sum over the same column stay two
            // components: a mean is not a sum, so neither contains the other.
            assertPlan(
                    "select ts, sym, stddev_samp(x) over w as ss, sum(x) over w as s "
                            + "from base window w as (partition by sym order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(2, plan.getComponentCount());
                        Assert.assertEquals(
                                ANCHOR_BYTES + WELFORD_STATE_BYTES + SUM_STATE_BYTES,
                                plan.getTotalInlineStateBytes()
                        );
                    }
            );
        });
    }

    @Test
    public void testAnArgumentlessFamilyIsIdentifiedByNothingElse() {
        Assert.assertFalse(WindowAccumulatorDescriptor.familyTakesArgument(
                WindowAccumulatorDescriptor.FAMILY_ROW_COUNT
        ));
        Assert.assertTrue(WindowAccumulatorDescriptor.familyTakesArgument(
                WindowAccumulatorDescriptor.FAMILY_DOUBLE_WELFORD
        ));
        // A row count declared with an argument, and an argument-taking family declared
        // without one, are both incoherent rather than merely unusual.
        Assert.assertNull(LiveViewAccumulatorDescriptor.of(
                WindowAccumulatorDescriptor.FAMILY_ROW_COUNT,
                2,
                ColumnType.DOUBLE
        ));
        Assert.assertNull(LiveViewAccumulatorDescriptor.of(
                WindowAccumulatorDescriptor.FAMILY_NON_NULL_COUNT,
                WindowAccumulatorDescriptor.NO_ARGUMENT_COLUMN_INDEX,
                ColumnType.UNDEFINED
        ));

        final LiveViewAccumulatorDescriptor rowCount = rowCountComponent();
        Assert.assertEquals(
                WindowAccumulatorDescriptor.CONTRIBUTION_EVERY_ROW,
                rowCount.getRuntime().getContributionKind()
        );
        Assert.assertEquals(COUNT_STATE_BYTES, rowCount.getStateLength());
        // Two row counts under one window are the same component whatever named them.
        Assert.assertTrue(rowCount.isSameIdentity(rowCountComponent()));
        // And a row count neither is, nor contains, nor sits inside a counter over a
        // column - in either direction, at the same eight bytes.
        final LiveViewAccumulatorDescriptor count = component(
                WindowAccumulatorDescriptor.FAMILY_NON_NULL_COUNT,
                2,
                ColumnType.DOUBLE
        );
        Assert.assertFalse(rowCount.isSameIdentity(count));
        Assert.assertEquals(-1, rowCount.derivedStateOffset(count));
        Assert.assertEquals(-1, count.derivedStateOffset(rowCount));

        // Welford ends with the counter a count(x) over the same argument would keep, and
        // increments it under the same predicate, so the count's whole image is that field.
        final LiveViewAccumulatorDescriptor welford = component(
                WindowAccumulatorDescriptor.FAMILY_DOUBLE_WELFORD,
                2,
                ColumnType.DOUBLE
        );
        Assert.assertEquals(WELFORD_STATE_BYTES, welford.getStateLength());
        Assert.assertEquals(
                welford.getFieldOffset(WindowAccumulatorDescriptor.FIELD_NON_NULL_COUNT),
                welford.derivedStateOffset(count)
        );
        Assert.assertEquals(2, welford.derivedSlotOffset(count));
        // A sum's image is not a run inside Welford's, however alike the two families
        // read: the second holds a running mean where the first holds a running sum.
        Assert.assertEquals(-1, welford.derivedStateOffset(component(
                WindowAccumulatorDescriptor.FAMILY_DOUBLE_SUM_COUNT,
                2,
                ColumnType.DOUBLE
        )));
        Assert.assertEquals(-1, rowCount.derivedStateOffset(welford));
    }

    @Test
    public void testDuplicateCallsMergeAndReorderingDoesNotMoveTheLayout() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTable();
            // Two textually identical calls never reach the plan as two functions: the
            // optimiser computes the window once and selects it twice, so the plan sees one
            // projection. Its own merge is therefore not what handles this shape - it is
            // what handles sum(x) beside avg(x), which no rewrite above it collapses.
            assertPlan(
                    "select ts, sym, sum(x) over w as s1, sum(x) over w as s2 "
                            + "from base window w as (partition by sym order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(1, plan.getComponentCount());
                        Assert.assertEquals(1, plan.getProjectionCount());
                        Assert.assertEquals(ANCHOR_BYTES + SUM_STATE_BYTES, plan.getTotalInlineStateBytes());
                        // The contributor is chosen off the compiled view - the lowest output
                        // position - rather than off traversal order, and never reaches disk.
                        Assert.assertSame(plan.getProjectionFunction(0), plan.getContributor(0));
                    }
            );

            final byte[] declared = manifestOf(
                    "select ts, sym, sum(x) over w as s, count(sym) over w as c "
                            + "from base window w as (partition by sym order by ts anchor daily '00:00')"
            );
            final byte[] reordered = manifestOf(
                    "select ts, sym, count(sym) over w as c, sum(x) over w as s "
                            + "from base window w as (partition by sym order by ts anchor daily '00:00')"
            );
            Assert.assertArrayEquals(
                    "the manifest must not depend on SELECT-list order",
                    declared,
                    reordered
            );
            Assert.assertArrayEquals(
                    "recompiling one view must reproduce the manifest byte for byte",
                    declared,
                    manifestOf(
                            "select ts, sym, sum(x) over w as s, count(sym) over w as c "
                                    + "from base window w as (partition by sym order by ts anchor daily '00:00')"
                    )
            );
        });
    }

    @Test
    public void testTheTargetShapeFusesTwoComponentsWithoutSharingACounter() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTable();
            assertPlan(targetSelect(), plan -> {
                Assert.assertNotNull(plan);
                Assert.assertEquals(2, plan.getComponentCount());
                Assert.assertEquals(2, plan.getProjectionCount());
                Assert.assertEquals(0, plan.getResidualFunctions().size());
                // 8-byte anchor + (sum, nonNullCount) + one counter, all inline, no refs.
                Assert.assertEquals(
                        ANCHOR_BYTES + SUM_STATE_BYTES + COUNT_STATE_BYTES,
                        plan.getTotalInlineStateBytes()
                );
                Assert.assertTrue(
                        plan.getTotalInlineStateBytes() <= LiveViewCheckpointContracts.MAX_INLINE_LEAF_STATE_BYTES
                );
                Assert.assertNotEquals(
                        "count(account_id) must not bind to the counter in sum(amount)",
                        plan.getProjection(0).getComponentIndex(),
                        plan.getProjection(1).getComponentIndex()
                );
                // The anchor leads the payload and every component sits above it, in
                // ascending order, exactly covering the declared total.
                int expectedOffset = LiveViewWindowStatePlan.ANCHOR_STATE_OFFSET
                        + LiveViewWindowStatePlan.ANCHOR_STATE_BYTES;
                for (int i = 0, n = plan.getComponentCount(); i < n; i++) {
                    final int componentIndex = i;
                    final LiveViewAccumulatorProjection projection = projectionOn(plan, componentIndex);
                    Assert.assertEquals(expectedOffset, projection.getComponentStateOffset());
                    Assert.assertEquals(
                            expectedOffset + plan.getComponent(componentIndex).getFieldOffset(
                                    WindowAccumulatorDescriptor.FIELD_NON_NULL_COUNT
                            ),
                            projection.getNonNullCountFieldOffset()
                    );
                    expectedOffset += plan.getComponent(componentIndex).getStateLength();
                }
                Assert.assertEquals(plan.getTotalInlineStateBytes(), expectedOffset);
                Assert.assertEquals(2, plan.getDurableComponentCount());
            });
        });
    }

    @Test
    public void testLeafBudgetKeepsThePrefixThatFitsAndGroupsTheRestAtRuntime() {
        // The budget is derived from the constant rather than written out, so a later
        // measurement can move it without rewriting the case. What the case is about is
        // the shape of the overflow: the leaf carries the prefix of the canonical order
        // that fits, and every component past it stays in the group's map value while its
        // projection keeps the function root it has today. The budget is a fact about a
        // persisted leaf, and the map it used to shrink is not one.
        final int widest = (LiveViewCheckpointContracts.MAX_INLINE_LEAF_STATE_BYTES - ANCHOR_BYTES) / SUM_STATE_BYTES;
        final LiveViewWindowStatePlan exact = buildSumGroup(widest);
        Assert.assertNotNull(exact);
        Assert.assertEquals(widest, exact.getComponentCount());
        Assert.assertEquals(widest, exact.getDurableComponentCount());
        Assert.assertEquals(0, exact.getResidualFunctions().size());
        Assert.assertEquals(ANCHOR_BYTES + widest * SUM_STATE_BYTES, exact.getTotalInlineStateBytes());

        final LiveViewWindowStatePlan overflowing = buildSumGroup(widest + 3);
        Assert.assertNotNull(overflowing);
        Assert.assertEquals(widest + 3, overflowing.getComponentCount());
        Assert.assertEquals(widest + 3, overflowing.getProjectionCount());
        Assert.assertEquals(widest, overflowing.getDurableComponentCount());
        // Nothing was handed back: a runtime-only member is grouped in the map and separate
        // on disk, which is a different answer from the group never taking the function.
        Assert.assertEquals(0, overflowing.getResidualFunctions().size());
        Assert.assertEquals(
                "the payload the leaf carries must not move when a group overflows",
                exact.getTotalInlineStateBytes(),
                overflowing.getTotalInlineStateBytes()
        );
        Assert.assertEquals(
                "the map value carries every component either way",
                (widest + 3) * SUM_STATE_BYTES,
                overflowing.getTotalRuntimeStateBytes()
        );
        // Every component still has a contributor, and the durable split is the projection's
        // as well as the component's.
        for (int i = 0; i < widest + 3; i++) {
            Assert.assertNotNull(overflowing.getContributor(i));
        }
        for (int i = 0; i < widest + 3; i++) {
            Assert.assertEquals(
                    "projection " + i,
                    overflowing.getProjection(i).getComponentIndex() < widest,
                    overflowing.isDurableProjection(i)
            );
        }
    }

    @Test
    public void testTheDurableLayoutFollowsTheRuntimeSlotLayout() throws Exception {
        // The plan renders a runtime accumulator plan's components into a persisted layout,
        // so the two are one order read twice: the anchor prefix then a slot base per
        // component, and the anchor value then a byte offset per component, over the same
        // list. Nothing but the widths differs, and one 64-bit field per slot is what makes
        // them the same walk.
        assertMemoryLeak(() -> {
            createBaseTable();
            assertPlan(targetSelect(), plan -> {
                Assert.assertNotNull(plan);
                assertLayoutsAgree(plan);
            });
            assertPlan(
                    "select ts, sym, sum(x) over w as s, avg(x) over w as a, count(x) over w as c, "
                            + "count(y) over w as cy "
                            + "from base window w as (partition by sym order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        // The fold is in play here - the count reads the sum's counter - so
                        // the projection whose component is not its own function's is the one
                        // the two layouts could disagree about.
                        Assert.assertEquals(2, plan.getComponentCount());
                        Assert.assertEquals(4, plan.getProjectionCount());
                        assertLayoutsAgree(plan);
                    }
            );
        });
        // And across the truncation, where the two layouts stop describing the same list:
        // the slot bases run to the end of the group and the byte offsets stop at the leaf
        // budget, with the tail carrying NOT_PERSISTED rather than an offset into a payload
        // that does not hold it.
        final int widest = (LiveViewCheckpointContracts.MAX_INLINE_LEAF_STATE_BYTES - ANCHOR_BYTES) / SUM_STATE_BYTES;
        final LiveViewWindowStatePlan overflowing = buildSumGroup(widest + 3);
        Assert.assertNotNull(overflowing);
        assertLayoutsAgree(overflowing);
        // The same overflow with the offer order and the canonical order disagreeing, which
        // is what says the durable prefix is taken in the canonical order rather than in the
        // order the projections arrived: the components left out are still the last three,
        // and the contributor of each is still its own function.
        final LiveViewWindowStatePlan reordered = buildDescendingSumGroup(widest + 3);
        Assert.assertNotNull(reordered);
        Assert.assertEquals(widest + 3, reordered.getComponentCount());
        Assert.assertEquals(widest + 3, reordered.getProjectionCount());
        Assert.assertEquals(widest, reordered.getDurableComponentCount());
        Assert.assertEquals(0, reordered.getResidualFunctions().size());
        assertLayoutsAgree(reordered);
    }

    @Test
    public void testProjectionMustFitItsComponentFamily() {
        Assert.assertTrue(WindowAccumulatorProjection.isCompatible(
                WindowAccumulatorDescriptor.FAMILY_DOUBLE_SUM_COUNT,
                WindowAccumulatorProjection.PROJECTION_AVG
        ));
        // Arithmetically a count reads either family's counter; whether it may is decided
        // by the component identity the plan checks first, not here.
        Assert.assertTrue(WindowAccumulatorProjection.isCompatible(
                WindowAccumulatorDescriptor.FAMILY_DOUBLE_SUM_COUNT,
                WindowAccumulatorProjection.PROJECTION_COUNT
        ));
        // A bare counter carries no sum, so nothing can project one out of it.
        Assert.assertFalse(WindowAccumulatorProjection.isCompatible(
                WindowAccumulatorDescriptor.FAMILY_NON_NULL_COUNT,
                WindowAccumulatorProjection.PROJECTION_SUM
        ));
        Assert.assertFalse(WindowAccumulatorProjection.isCompatible(
                WindowAccumulatorDescriptor.FAMILY_NON_NULL_COUNT,
                WindowAccumulatorProjection.PROJECTION_AVG
        ));
        // Every family carries a counter, so a count reads any of them - subject, again,
        // to the identity test the plan applies first.
        Assert.assertTrue(WindowAccumulatorProjection.isCompatible(
                WindowAccumulatorDescriptor.FAMILY_ROW_COUNT,
                WindowAccumulatorProjection.PROJECTION_COUNT
        ));
        Assert.assertTrue(WindowAccumulatorProjection.isCompatible(
                WindowAccumulatorDescriptor.FAMILY_DOUBLE_WELFORD,
                WindowAccumulatorProjection.PROJECTION_COUNT
        ));
        // A dispersion needs the squared deviations only Welford's state holds.
        Assert.assertTrue(WindowAccumulatorProjection.isCompatible(
                WindowAccumulatorDescriptor.FAMILY_DOUBLE_WELFORD,
                WindowAccumulatorProjection.PROJECTION_VAR_SAMP
        ));
        Assert.assertFalse(WindowAccumulatorProjection.isCompatible(
                WindowAccumulatorDescriptor.FAMILY_DOUBLE_SUM_COUNT,
                WindowAccumulatorProjection.PROJECTION_STDDEV_POP
        ));
        Assert.assertFalse(WindowAccumulatorProjection.isCompatible(
                WindowAccumulatorDescriptor.FAMILY_DOUBLE_WELFORD,
                WindowAccumulatorProjection.PROJECTION_SUM
        ));

        // A contributor whose declared image is not its family's width is declined
        // outright: the manifest would name a slice the runtime image does not fill, and
        // the leaf carries no length of its own to catch it.
        final LiveViewWindowStatePlan.Builder builder = new LiveViewWindowStatePlan.Builder();
        builder.ofWindow(windowIdentity(), keyTypes());
        Assert.assertFalse(builder.addProjection(
                new WidthStub(COUNT_STATE_BYTES),
                component(WindowAccumulatorDescriptor.FAMILY_DOUBLE_SUM_COUNT, 0, ColumnType.DOUBLE),
                WindowAccumulatorProjection.PROJECTION_SUM,
                0,
                windowIdentity(),
                keyTypes()
        ));
        // The window still gets a plan: it is named, so its storage layout exists whether
        // or not a projection joined. Declining every projection makes it the anchor-only
        // shape - zero components, an eight-byte payload - rather than no plan at all.
        final LiveViewWindowStatePlan declinedPlan = builder.build();
        Assert.assertNotNull(declinedPlan);
        Assert.assertEquals(0, declinedPlan.getComponentCount());
        Assert.assertEquals(0, declinedPlan.getDurableComponentCount());
        Assert.assertEquals(
                LiveViewWindowStatePlan.ANCHOR_STATE_BYTES,
                declinedPlan.getTotalInlineStateBytes()
        );

        // A builder no window named describes nothing, which is a view with no anchored
        // window rather than an anchored one whose functions all stayed residual.
        Assert.assertNull(new LiveViewWindowStatePlan.Builder().build());
    }

    @Test
    public void testSumAndAvgOverOneArgumentShareOneComponent() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTable();
            assertPlan(
                    "select ts, sym, sum(x) over w as s, avg(x) over w as a "
                            + "from base window w as (partition by sym order by ts anchor daily '00:00')",
                    plan -> {
                        Assert.assertNotNull(plan);
                        Assert.assertEquals(1, plan.getComponentCount());
                        Assert.assertEquals(2, plan.getProjectionCount());
                        Assert.assertEquals(
                                WindowAccumulatorDescriptor.FAMILY_DOUBLE_SUM_COUNT,
                                plan.getComponent(0).getFamily()
                        );
                        Assert.assertEquals(ANCHOR_BYTES + SUM_STATE_BYTES, plan.getTotalInlineStateBytes());
                        Assert.assertEquals(
                                WindowAccumulatorProjection.PROJECTION_SUM,
                                plan.getProjection(0).getKind()
                        );
                        Assert.assertEquals(
                                WindowAccumulatorProjection.PROJECTION_AVG,
                                plan.getProjection(1).getKind()
                        );
                        // Both read the same slice; only the arithmetic on top differs.
                        Assert.assertEquals(
                                plan.getProjection(0).getComponentStateOffset(),
                                plan.getProjection(1).getComponentStateOffset()
                        );
                        Assert.assertEquals(
                                plan.getProjection(0).getNonNullCountFieldOffset(),
                                plan.getProjection(1).getNonNullCountFieldOffset()
                        );
                    }
            );
        });
    }

    @Test
    public void testTheAnchorWindowAdoptsThePlanForTheTargetShape() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tx (created_at timestamp, account_id symbol nocache index capacity 4, "
                    + "amount double) timestamp(created_at) partition by hour wal");
            execute("insert into tx values ('2026-01-01T11:00:00.000000Z', 'acct-1', 10.0)");
            drainWalQueue();
            execute("create live view lv flush every 100ms start from beginning as "
                    + "select created_at, account_id, sum(amount) over w as cumulative_sum, "
                    + "count(account_id) over w as cumulative_count "
                    + "from tx window w as (partition by account_id order by created_at anchor daily '00:00')");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                drainJob(job);
                execute("insert into tx values ('2026-01-01T11:00:10.000000Z', 'acct-2', 11.0)");
                drainWalQueue();
                driveRefreshToQuiescence(job);

                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull("live view 'lv' must be registered", instance);
                final LiveViewWindow window = instance.getAnchorWindow();
                Assert.assertNotNull("the anchored view must have built its window", window);
                final LiveViewWindowStatePlan plan = window.getCheckpointWindowStatePlan();
                Assert.assertNotNull("the window must adopt the compiled plan", plan);
                Assert.assertEquals(2, plan.getComponentCount());
                Assert.assertEquals(
                        ANCHOR_BYTES + SUM_STATE_BYTES + COUNT_STATE_BYTES,
                        plan.getTotalInlineStateBytes()
                );
                // The fused entry is keyed by the anchor map, so the plan is adopted only
                // while its components are keyed the same way.
                Assert.assertTrue(plan.isKeyLayoutCompatible(window.getPartitionKeyTypes()));

                // Adoption is a decision the window can reverse, and declining costs the view
                // only the fused root - every function is still on its legacy one today.
                Assert.assertFalse(window.bindCheckpointWindowStatePlan(null));
                Assert.assertNull(window.getCheckpointWindowStatePlan());
                Assert.assertTrue(window.bindCheckpointWindowStatePlan(plan));
            }
        });
    }

    /**
     * Builds a group of {@code componentCount} distinct 16-byte components, one per
     * argument column, so a case can push the fused layout past the leaf budget without
     * needing a view that declares that many accumulators.
     */
    private static LiveViewWindowStatePlan buildSumGroup(int componentCount) {
        final LiveViewWindowStatePlan.Builder builder = new LiveViewWindowStatePlan.Builder();
        builder.ofWindow(windowIdentity(), keyTypes());
        for (int i = 0; i < componentCount; i++) {
            Assert.assertTrue(builder.addProjection(
                    new WidthStub(SUM_STATE_BYTES),
                    component(WindowAccumulatorDescriptor.FAMILY_DOUBLE_SUM_COUNT, i, ColumnType.DOUBLE),
                    WindowAccumulatorProjection.PROJECTION_SUM,
                    i,
                    windowIdentity(),
                    keyTypes()
            ));
        }
        return builder.build();
    }

    /**
     * The same group with the argument columns numbered downwards, so the canonical component
     * order is the reverse of the order the projections were offered in. With the two
     * agreeing - which {@link #buildSumGroup} produces - a truncation drops the tail of both
     * lists at once and every survivor keeps the index it had, so nothing about the
     * renumbering is exercised.
     */
    private static LiveViewWindowStatePlan buildDescendingSumGroup(int componentCount) {
        final LiveViewWindowStatePlan.Builder builder = new LiveViewWindowStatePlan.Builder();
        builder.ofWindow(windowIdentity(), keyTypes());
        for (int i = 0; i < componentCount; i++) {
            Assert.assertTrue(builder.addProjection(
                    new WidthStub(SUM_STATE_BYTES),
                    component(
                            WindowAccumulatorDescriptor.FAMILY_DOUBLE_SUM_COUNT,
                            componentCount - 1 - i,
                            ColumnType.DOUBLE
                    ),
                    WindowAccumulatorProjection.PROJECTION_SUM,
                    i,
                    windowIdentity(),
                    keyTypes()
            ));
        }
        return builder.build();
    }

    private static LiveViewAccumulatorDescriptor rowCountComponent() {
        final LiveViewAccumulatorDescriptor component = LiveViewAccumulatorDescriptor.of(
                WindowAccumulatorDescriptor.FAMILY_ROW_COUNT,
                WindowAccumulatorDescriptor.NO_ARGUMENT_COLUMN_INDEX,
                ColumnType.UNDEFINED
        );
        Assert.assertNotNull(component);
        return component;
    }

    private static LiveViewAccumulatorDescriptor component(int family, int argumentColumnIndex, int argumentColumnType) {
        final LiveViewAccumulatorDescriptor component = LiveViewAccumulatorDescriptor.of(
                family,
                argumentColumnIndex,
                argumentColumnType
        );
        Assert.assertNotNull(component);
        return component;
    }

    /**
     * Asserts that {@code CREATE LIVE VIEW} over {@code select} fails with a message
     * containing {@code expectedMessage}. Used where the shape a case is about never
     * reaches a compiled plan at all, because the grammar closed it first.
     */
    private static void assertCreateRejected(String select, String expectedMessage) throws Exception {
        try {
            execute("create live view lv_rejected flush every 1s start from now as " + select);
            Assert.fail("expected reject: " + expectedMessage);
        } catch (SqlException e) {
            Assert.assertTrue(e.getMessage(), e.getMessage().contains(expectedMessage));
        }
    }

    /**
     * Asserts the plan is the shape an anchored window with no durable component takes:
     * a real plan naming the window, an empty component list, a manifest declaring zero
     * components, and the eight bytes the anchor value alone occupies.
     * <p>
     * The manifest's encoded form is deliberately checked as non-empty. A root's decoder
     * rejects an empty one, and an anchor-only window still has to carry a manifest that
     * says so rather than nothing at all.
     */
    private static void assertAnchorOnlyPlan(LiveViewWindowStatePlan plan) {
        Assert.assertNotNull(plan);
        Assert.assertEquals(0, plan.getComponentCount());
        Assert.assertEquals(0, plan.getDurableComponentCount());
        Assert.assertEquals(0, plan.getProjectionCount());
        Assert.assertTrue(plan.getManifest().getEncoded().length > 0);
        Assert.assertEquals(LiveViewWindowStatePlan.ANCHOR_STATE_BYTES, plan.getTotalInlineStateBytes());
    }

    /**
     * Compiles {@code sql} the way a live view compiles it and hands the resulting plan
     * to {@code check}, with the factory still open so the plan's non-owning references
     * are live.
     */
    private static void assertPlan(String sql, PlanCheck check) throws Exception {
        sqlExecutionContext.setLiveViewCompileMode(LiveViewCompileMode.EXPLAIN);
        try (SqlCompiler compiler = engine.getSqlCompiler();
             RecordCursorFactory factory = select(compiler, sql, sqlExecutionContext)) {
            // A projection wrapper can sit above the window factory - two calls sharing a
            // rendered expression are computed once and selected twice - so the search walks
            // the whole chain rather than unwrapping only QueryProgress.
            RecordCursorFactory root = factory;
            while (root != null && !(root instanceof WindowRecordCursorFactory)) {
                root = root.getBaseFactory();
            }
            Assert.assertNotNull(sql, root);
            check.run(((WindowRecordCursorFactory) root).getCheckpointWindowStatePlan());
        } finally {
            sqlExecutionContext.setLiveViewCompileMode(LiveViewCompileMode.NONE);
        }
    }

    private static String targetSelect() {
        return "select ts, sym, sum(x) over w as cumulative_sum, count(sym) over w as cumulative_count "
                + "from base window w as (partition by sym order by ts anchor daily '00:00')";
    }

    private static ArrayColumnTypes keyTypes() {
        final ArrayColumnTypes types = new ArrayColumnTypes();
        types.add(ColumnType.STRING);
        return types;
    }

    private static byte[] manifestOf(String sql) throws Exception {
        final byte[][] out = new byte[1][];
        assertPlan(sql, plan -> {
            Assert.assertNotNull(plan);
            out[0] = plan.getManifest().getEncoded();
        });
        return out[0];
    }

    /**
     * Requires the plan's two readings of one component order to agree: slot bases over the
     * window's own prefix, byte offsets over the anchor value, and every projection bound to
     * the component it names in both. The contributor of each is checked here too, because
     * the index that names it is the one the truncation renumbers.
     */
    private static void assertLayoutsAgree(LiveViewWindowStatePlan plan) {
        int slot = LiveViewWindowStatePlan.WINDOW_VALUE_SLOT_COUNT;
        int offset = LiveViewWindowStatePlan.ANCHOR_STATE_OFFSET + LiveViewWindowStatePlan.ANCHOR_STATE_BYTES;
        int runtimeBytes = 0;
        final int durableComponentCount = plan.getDurableComponentCount();
        for (int i = 0, n = plan.getComponentCount(); i < n; i++) {
            final LiveViewAccumulatorDescriptor component = plan.getComponent(i);
            Assert.assertEquals("component " + i + " slot base", slot, plan.getComponentSlotBase(i));
            Assert.assertEquals(
                    "component " + i + " is one 64-bit field per slot",
                    component.getSlotCount() * Long.BYTES,
                    component.getStateLength()
            );
            if (i < durableComponentCount) {
                Assert.assertEquals(
                        "component " + i + " state offset",
                        offset,
                        projectionOn(plan, i).getComponentStateOffset()
                );
                offset += component.getStateLength();
            } else {
                // Past the leaf budget: the slots above are still the group's, and there is
                // no payload for a byte offset to point into.
                Assert.assertEquals(
                        "component " + i + " is runtime-only",
                        LiveViewAccumulatorProjection.NOT_PERSISTED,
                        projectionOn(plan, i).getComponentStateOffset()
                );
            }
            // A contributor writes the whole component, so it is neither a derived reader of
            // a wider host nor the guarded one whose counter differs from its component's.
            final LiveViewAccumulatorProjection contributor = contributorProjection(plan, i);
            Assert.assertFalse("component " + i + " has a derived contributor", contributor.getRuntime().isDerived());
            Assert.assertFalse("component " + i + " has a guarded contributor", contributor.isPartitionKeyGuarded());
            slot += component.getSlotCount();
            runtimeBytes += component.getStateLength();
        }
        Assert.assertEquals(offset, plan.getTotalInlineStateBytes());
        // The overlay's image is the whole group at the same widths, which is the leaf's
        // payload minus its anchor value whenever the leaf carries all of it.
        Assert.assertEquals(runtimeBytes, plan.getTotalRuntimeStateBytes());
        for (int i = 0, n = plan.getProjectionCount(); i < n; i++) {
            final LiveViewAccumulatorProjection projection = plan.getProjection(i);
            final int componentIndex = projection.getComponentIndex();
            Assert.assertSame(plan.getComponent(componentIndex), projection.getComponent());
            Assert.assertEquals(
                    "projection " + i + " reads its component's slots",
                    plan.getComponentSlotBase(componentIndex),
                    projection.getComponentSlotBase()
            );
            Assert.assertEquals(
                    "projection " + i + " is durable exactly when its component is",
                    componentIndex < durableComponentCount,
                    plan.isDurableProjection(i)
            );
            if (!plan.isDurableProjection(i)) {
                Assert.assertEquals(
                        "projection " + i + " has no payload slice",
                        LiveViewAccumulatorProjection.NOT_PERSISTED,
                        projection.getFunctionStateOffset()
                );
                continue;
            }
            // The function's own slice sits inside its component's, at the same relative
            // place in slots and in bytes - which is the fold, read through both layouts.
            Assert.assertEquals(
                    "projection " + i + " function slice",
                    (projection.getFunctionSlotBase() - projection.getComponentSlotBase()) * Long.BYTES,
                    projection.getFunctionStateOffset() - projection.getComponentStateOffset()
            );
        }
    }

    /**
     * The projection that maintains component {@code componentIndex}, found through the plan's
     * own contributor index rather than by searching for it.
     */
    private static LiveViewAccumulatorProjection contributorProjection(LiveViewWindowStatePlan plan, int componentIndex) {
        final WindowFunction contributor = plan.getContributor(componentIndex);
        for (int i = 0, n = plan.getProjectionCount(); i < n; i++) {
            if (plan.getProjectionFunction(i) == contributor
                    && plan.getProjection(i).getComponentIndex() == componentIndex) {
                return plan.getProjection(i);
            }
        }
        throw new AssertionError("component " + componentIndex + " has a contributor that reads another component");
    }

    private static LiveViewAccumulatorProjection projectionOn(LiveViewWindowStatePlan plan, int componentIndex) {
        for (int i = 0, n = plan.getProjectionCount(); i < n; i++) {
            if (plan.getProjection(i).getComponentIndex() == componentIndex) {
                return plan.getProjection(i);
            }
        }
        throw new AssertionError("no projection reads component " + componentIndex);
    }

    private static byte[] windowIdentity() {
        return LiveViewWindowStatePlan.encodeWindowIdentity("w", "1:3:sym;", "1:2:ts:1;");
    }

    private void createBaseTable() throws Exception {
        execute("create table base (ts timestamp, sym symbol, x double, y double) "
                + "timestamp(ts) partition by day wal");
    }

    /**
     * A base carrying one column of every numeric shape the group has to answer for:
     * three that widen into the DOUBLE factories and one that has factories of its own.
     */
    private void createNumericBaseTable() throws Exception {
        execute("create table nums (ts timestamp, sym symbol, l long, i int, sh short, dec decimal(18,3)) "
                + "timestamp(ts) partition by day wal");
    }

    @FunctionalInterface
    private interface PlanCheck {
        void run(LiveViewWindowStatePlan plan);
    }

    /**
     * A map-less window function that declares one fixed width and nothing else, so a
     * case can drive the plan builder without a compiled view behind it.
     */
    private static final class WidthStub extends BaseWindowFunction {
        private final int declaredLength;

        private WidthStub(int declaredLength) {
            super(null);
            this.declaredLength = declaredLength;
            setCheckpointCompilerMetadata(
                    new LiveViewCheckpointFunctionIdentity("w", "width_stub()", 0, "", "ts asc", "width-stub-v1"),
                    new LiveViewCheckpointDependency(
                            LiveViewCheckpointContracts.DependencyKind.FIXED_ANCHOR_SEGMENT,
                            "",
                            "ts asc",
                            Long.MIN_VALUE,
                            0,
                            Long.MIN_VALUE,
                            ColumnType.TIMESTAMP,
                            false,
                            true,
                            true,
                            LiveViewCheckpointDependency.StructuralConvergence.EXACT,
                            LiveViewCheckpointDependency.NumericConvergence.EXACT
                    )
            );
        }

        @Override
        public int checkpointStateFixedLength() {
            return declaredLength;
        }

        @Override
        public String getName() {
            return "width_stub";
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public int getType() {
            return ColumnType.DOUBLE;
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
        }
    }
}
