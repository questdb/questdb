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

package io.questdb.test.cairo.lv;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.lv.LiveViewCheckpointAnchorPlan;
import io.questdb.cairo.lv.LiveViewCheckpointContracts.HighBoundTag;
import io.questdb.cairo.lv.LiveViewCheckpointOutputKeyDomain;
import io.questdb.cairo.lv.LiveViewCheckpointRepairPlan;
import io.questdb.cairo.lv.LiveViewCheckpointTimelineEntry;
import io.questdb.cairo.vm.api.MemoryA;
import io.questdb.griffin.SqlException;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Pins the change-set classification an out-of-order repair plans from: which
 * executor runs, which sealed anchor it may trust, where it commits, and how
 * far down it unseals retained checkpoints. The refresh job derives all of this
 * once per repair against one pinned base snapshot; these tests exercise that
 * decision directly, without an engine, a base table or a replay.
 * <p>
 * The properties under test are safety properties, not optimisations: an anchor
 * chosen at or above a change would silently drop rows the resume never re-reads,
 * and a retire floor left too high would strand a poisoned anchor for a later
 * repair to resume from.
 * <p>
 * A plan owns its output key domain in native memory, so every plan a case builds is
 * closed after it, and the case fails if any of that memory is left behind.
 */
public class LiveViewCheckpointRepairPlanTest {
    private static final long BEGINNING = Long.MIN_VALUE; // START FROM BEGINNING, = Numbers.LONG_NULL
    // Keys few enough to stay far below the retained key count, for a case that spends the
    // retained key bytes on width alone.
    private static final int FEW_WIDE_KEYS = 8;
    // The view is unanchored, or its anchor carries no fixed segment the repair can
    // bound itself with.
    private static final LiveViewCheckpointAnchorPlan NO_ANCHOR = null;
    // The caller could not bound how far up the incorporated change reaches, so no
    // convergence boundary can be derived and the repair reads to the end of the base
    // table.
    private static final long NO_CHANGE_MAX_TS = Numbers.LONG_NULL;
    // The live-view table holds no durable row, so nothing bounds D from below and the
    // output floor R collapses to S.
    private static final long NO_DURABLE_OUTPUT = Numbers.LONG_NULL;
    // No finite RANGE dependency covers every window function, so the rebuild has no
    // dependency floor to localize to.
    private static final long NO_RANGE = Numbers.LONG_NULL;
    // No finite ROWS dependency either, so nothing calls back into a per-key discovery.
    private static final LiveViewCheckpointRepairPlan.RowsBoundSource NO_ROWS = null;
    // The caller could not prove the incorporated change set added rows and removed
    // none, which denies the ROWS discovery its affected key domain.
    private static final boolean NOT_INSERT_ONLY = false;
    // The repair has no way to put the runtime window state back, so it must not stop
    // short of the frontier.
    private static final long NO_RUNTIME_FRONTIER = Numbers.LONG_NULL;
    // An epoch-aligned anchor whose segments are 4_000 microseconds wide, so the cases
    // below can state a segment start and end directly against their small timestamps.
    private static final LiveViewCheckpointAnchorPlan SEGMENTS_OF_4000 =
            LiveViewCheckpointAnchorPlan.of('U', 4_000, 0, ColumnType.TIMESTAMP_MICRO);
    // No cost oracle, so the plan cannot weigh a qualifying anchor's resume against a
    // localized rebuild and keeps the anchor - the disposition every case below the
    // cost ones asserts. They are about which anchor may be trusted and which floors a
    // rebuild derives, neither of which the price changes.
    private static final LiveViewCheckpointRepairPlan.ScanCostSource UNPRICED = null;
    private final ObjList<LiveViewCheckpointRepairPlan> plans = new ObjList<>();
    private long nativeKeyBytesBefore;

    @Before
    public void setUp() {
        nativeKeyBytesBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LIVE_VIEW_IN_MEM);
    }

    @After
    public void tearDown() {
        Misc.freeObjListAndClear(plans);
        Assert.assertEquals(
                "every plan must hand its output key domain back when it closes",
                nativeKeyBytesBefore,
                Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LIVE_VIEW_IN_MEM)
        );
    }

    @Test
    public void testACopyIntoAPlanThatHeldQFreesItsKeysAndASelfCopyKeepsThem() throws Exception {
        // No production caller copies into a plan that derived Q - a session's plan only ever
        // takes copies - but copyFrom() promises to free any domain its target held, and a
        // target that is its own source must keep the keys it holds rather than free them.
        TestUtils.assertMemoryLeak(() -> {
            final TestRowsBounds rows = new TestRowsBounds(3_000, HighBoundTag.FINITE, 7_000);
            try (
                    LiveViewCheckpointRepairPlan plan = new LiveViewCheckpointRepairPlan();
                    LiveViewCheckpointRepairPlan source = new LiveViewCheckpointRepairPlan()
            ) {
                final long baseline = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LIVE_VIEW_IN_MEM);
                rows.outputKeyCount = 20_000;
                plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, rows, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
                Assert.assertEquals(20_000, plan.getOutputKeyDomain().size());
                final long heldBytes = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LIVE_VIEW_IN_MEM) - baseline;
                Assert.assertTrue(heldBytes > 0);

                // A self-copy changes nothing: the plan still holds every key of its Q.
                plan.copyFrom(plan);
                Assert.assertEquals(
                        "a self-copy must keep the plan's Q",
                        heldBytes,
                        Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LIVE_VIEW_IN_MEM) - baseline
                );
                Assert.assertTrue(plan.hasOutputKeyDomain());
                Assert.assertEquals(20_000, plan.getOutputKeyDomain().size());
                Assert.assertTrue(LiveViewCheckpointTestKeys.contains(plan.getOutputKeyDomain(), new byte[]{1}));

                // A copy of a plan without Q frees the Q the target held, and answers for no domain.
                source.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, 1_000, null, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
                Assert.assertNull(source.getOutputKeyDomain());
                plan.copyFrom(source);
                Assert.assertFalse(plan.hasOutputKeyDomain());
                Assert.assertNull(plan.getOutputKeyDomain());
                Assert.assertEquals(
                        "a copy must free the Q its target held",
                        baseline,
                        Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LIVE_VIEW_IN_MEM)
                );

                // A copy of a plan with Q frees the target's own Q too, and carries only the verdict.
                plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, rows, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
                Assert.assertEquals(20_000, plan.getOutputKeyDomain().size());
                final long replannedBytes = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LIVE_VIEW_IN_MEM) - baseline;
                Assert.assertTrue(replannedBytes > 0);
                rows.outputKeyCount = 1;
                source.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, rows, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
                Assert.assertEquals(1, source.getOutputKeyDomain().size());
                final long sourceBytes = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LIVE_VIEW_IN_MEM) - baseline - replannedBytes;
                Assert.assertTrue(sourceBytes > 0);
                plan.copyFrom(source);
                Assert.assertTrue(plan.hasOutputKeyDomain());
                try {
                    plan.getOutputKeyDomain();
                    Assert.fail("expected a plan copy to refuse to hand out Q");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isCritical());
                    TestUtils.assertContains(e.getFlyweightMessage(), "copy holds no output key domain");
                }
                Assert.assertEquals(
                        "a copy must free the Q its target held and keep none of its source's",
                        sourceBytes,
                        Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LIVE_VIEW_IN_MEM) - baseline
                );
                Assert.assertEquals(1, source.getOutputKeyDomain().size());
            }
        });
    }

    @Test
    public void testAPlanCopyHoldsNoOutputKeyDomain() throws Exception {
        // Every localized repair's session copies the worker's plan, and a parked repair keeps
        // that copy for every turn it waits. Q stays with the plan that derived it: the capture
        // the repair stages owns the copy its publication reads, so a copy of the plan takes no
        // native memory, however wide the worker's Q is.
        TestUtils.assertMemoryLeak(() -> {
            final TestRowsBounds rows = new TestRowsBounds(3_000, HighBoundTag.FINITE, 7_000);
            try (LiveViewCheckpointRepairPlan plan = new LiveViewCheckpointRepairPlan()) {
                plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, rows, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
                Assert.assertEquals(1, plan.getOutputKeyDomain().size());
                Assert.assertEquals("a copy of a plan with Q holds none of it", 0, nativeBytesOfCopy(plan));

                rows.outputKeyCount = 20_000;
                plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, rows, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
                Assert.assertEquals(20_000, plan.getOutputKeyDomain().size());
                Assert.assertEquals("a copy of a wide plan holds none of its Q", 0, nativeBytesOfCopy(plan));

                // A RANGE repair, which derives no Q.
                plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, 1_000, null, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
                Assert.assertNull(plan.getOutputKeyDomain());
                Assert.assertEquals("a copy of a plan with no Q holds none", 0, nativeBytesOfCopy(plan));
            }
        });
    }

    @Test
    public void testAPlanCopyKeepsItsKeyDomainVerdictAcrossAReplan() throws Exception {
        // A repair that parks keeps its own copy of the plan while the worker's plan is
        // replanned for the next repair. What the copy carries of Q - that the repair proved
        // one - must survive that replan and the worker's plan closing outright. The copy holds
        // no keys, and must refuse to hand a domain out, with assertions on or off: null would
        // read as a replay that describes every key.
        TestUtils.assertMemoryLeak(() -> {
            try (
                    LiveViewCheckpointRepairPlan plan = new LiveViewCheckpointRepairPlan();
                    LiveViewCheckpointRepairPlan copy = new LiveViewCheckpointRepairPlan()
            ) {
                final TestRowsBounds rows = new TestRowsBounds(3_000, HighBoundTag.FINITE, 7_000);
                plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, rows, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
                Assert.assertTrue(plan.hasOutputKeyDomain());
                copy.copyFrom(plan);
                Assert.assertTrue(copy.hasOutputKeyDomain());
                try {
                    copy.getOutputKeyDomain();
                    Assert.fail("expected a plan copy to refuse to hand out Q");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isCritical());
                    TestUtils.assertContains(e.getFlyweightMessage(), "copy holds no output key domain");
                }

                // The worker replans onto a RANGE repair, which derives no Q, then closes.
                plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, 1_000, null, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
                Assert.assertFalse(plan.hasOutputKeyDomain());
                Assert.assertTrue("the copy lost its verdict to the replan", copy.hasOutputKeyDomain());
                plan.close();
                Assert.assertNull("a closed plan holds no domain", plan.getOutputKeyDomain());
                Assert.assertTrue(copy.hasOutputKeyDomain());

                // Closed, the plan is still reusable: the next of() derives afresh.
                rows.outputKey = 2;
                plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, rows, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
                Assert.assertTrue(LiveViewCheckpointTestKeys.contains(plan.getOutputKeyDomain(), new byte[]{2}));
                Assert.assertEquals(1, plan.getOutputKeyDomain().size());

                // A copy of a plan without Q says so, and answers for no domain.
                plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, 1_000, null, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
                copy.copyFrom(plan);
                Assert.assertFalse(copy.hasOutputKeyDomain());
                Assert.assertNull(copy.getOutputKeyDomain());
            }
        });
    }

    @Test
    public void testAPlanOfFewWideKeysGivesItsStorageBackToTheNextPlan() throws Exception {
        // The worker keeps one plan for its whole life. A bound on the key count alone would
        // let a ROWS repair over a few wide partition keys leave its Q's storage on that plan
        // for good: a thousand 16,000-character keys take 32 MiB, and every later plan within
        // the count would clear the domain and keep what it grew. The next plan gives back
        // storage past the retained key bytes as well, and a plan of ordinary keys still
        // keeps its storage for the one after it.
        TestUtils.assertMemoryLeak(() -> {
            final TestRowsBounds rows = new TestRowsBounds(3_000, HighBoundTag.FINITE, 7_000);
            // Each padded key's UTF-16 image is a quarter of the byte bound, so the keys
            // together pass it while the count stays far below the key bound.
            final String widePadding = "x".repeat((int) (LiveViewCheckpointOutputKeyDomain.MAX_RETAINED_KEY_BYTES / FEW_WIDE_KEYS));
            final long baseline = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LIVE_VIEW_IN_MEM);
            final long freshPlanBytes;
            try (LiveViewCheckpointRepairPlan fresh = new LiveViewCheckpointRepairPlan()) {
                fresh.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, rows, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
                freshPlanBytes = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LIVE_VIEW_IN_MEM) - baseline;
                Assert.assertTrue(freshPlanBytes > 0);
            }
            try (LiveViewCheckpointRepairPlan plan = new LiveViewCheckpointRepairPlan()) {
                rows.outputKeyCount = FEW_WIDE_KEYS;
                rows.outputKeyPadding = widePadding;
                plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, rows, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
                Assert.assertEquals(FEW_WIDE_KEYS, plan.getOutputKeyDomain().size());
                Assert.assertTrue(
                        "the keys must pass the byte bound, or the case covers nothing",
                        Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LIVE_VIEW_IN_MEM) - baseline
                                > LiveViewCheckpointOutputKeyDomain.MAX_RETAINED_KEY_BYTES
                );

                rows.outputKeyCount = 1;
                rows.outputKeyPadding = null;
                plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, rows, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
                Assert.assertEquals(1, plan.getOutputKeyDomain().size());
                Assert.assertEquals(
                        "a narrow plan after one of a few wide keys must hold what a fresh narrow plan does",
                        freshPlanBytes,
                        Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LIVE_VIEW_IN_MEM) - baseline
                );

                // A RANGE repair after a few wide ROWS keys holds no Q, and no storage either.
                rows.outputKeyCount = FEW_WIDE_KEYS;
                rows.outputKeyPadding = widePadding;
                plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, rows, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
                plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, 1_000, null, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
                Assert.assertNull(plan.getOutputKeyDomain());
                Assert.assertEquals(baseline, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LIVE_VIEW_IN_MEM));

                // Ordinary keys at the retained key count keep their storage for the next
                // plan, which is the reuse the bounds are there for.
                rows.outputKeyCount = LiveViewCheckpointOutputKeyDomain.MAX_RETAINED_KEYS;
                rows.outputKeyPadding = null;
                plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, rows, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
                Assert.assertEquals(LiveViewCheckpointOutputKeyDomain.MAX_RETAINED_KEYS, plan.getOutputKeyDomain().size());
                final long retainedBytes = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LIVE_VIEW_IN_MEM) - baseline;
                plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, 1_000, null, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
                Assert.assertNull(plan.getOutputKeyDomain());
                Assert.assertEquals(
                        "a plan within both bounds must keep its storage for the next one",
                        retainedBytes,
                        Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LIVE_VIEW_IN_MEM) - baseline
                );
            }
        });
    }

    @Test
    public void testAWideRowsPlanGivesItsTableBackToTheNextPlan() throws Exception {
        // The worker keeps one plan for its whole life. A wide ROWS repair must not leave
        // its Q's table on it, where every later plan would sweep all of it on clear: the
        // next plan starts that domain over, as the keyed replay does past the same bound.
        TestUtils.assertMemoryLeak(() -> {
            final TestRowsBounds rows = new TestRowsBounds(3_000, HighBoundTag.FINITE, 7_000);
            final long baseline = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LIVE_VIEW_IN_MEM);
            final long freshPlanBytes;
            try (LiveViewCheckpointRepairPlan fresh = new LiveViewCheckpointRepairPlan()) {
                fresh.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, rows, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
                freshPlanBytes = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LIVE_VIEW_IN_MEM) - baseline;
                Assert.assertTrue(freshPlanBytes > 0);
            }
            try (LiveViewCheckpointRepairPlan plan = new LiveViewCheckpointRepairPlan()) {
                rows.outputKeyCount = 20_000;
                plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, rows, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
                Assert.assertTrue(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LIVE_VIEW_IN_MEM) - baseline > 20 * freshPlanBytes);

                rows.outputKeyCount = 1;
                plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, rows, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
                Assert.assertEquals(1, plan.getOutputKeyDomain().size());
                Assert.assertEquals(
                        "a narrow plan after a wide one must hold what a fresh narrow plan does",
                        freshPlanBytes,
                        Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LIVE_VIEW_IN_MEM) - baseline
                );

                // A RANGE repair after a wide ROWS one holds no Q, and no table either.
                rows.outputKeyCount = 20_000;
                plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, rows, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
                plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, 1_000, null, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
                Assert.assertNull(plan.getOutputKeyDomain());
                Assert.assertEquals(baseline, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LIVE_VIEW_IN_MEM));
            }
        });
    }

    @Test
    public void testAnchorBoundsRunOnlyForARepairThatCouldUseThem() throws SqlException {
        final LiveViewCheckpointRepairPlan plan = newPlan();

        // Output the runtime holds but has not made durable sits above the live-view
        // table's frontier. The anchor arm's own repair would come out EOF and re-emit
        // that tail, so the term is not what keeps it safe - but a repair runs against a
        // quiesced runtime whose output is flushed, so declining costs the ordinary
        // repair nothing and keeps the un-flushed lead off the anchor path entirely.
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, SEGMENTS_OF_4000, true, 8_000, 6_000, 9_000, UNPRICED);
        assertAnchorRebuildIsUnlocalized(plan);

        // The live-view table holds no durable row, so R collapses to S and the rebuild
        // re-emits the whole history whatever the segment says.
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, SEGMENTS_OF_4000, true, NO_DURABLE_OUTPUT, 6_000, 9_000, UNPRICED);
        assertAnchorRebuildIsUnlocalized(plan);

        // A resume is bounded by its anchor, so the segment is never consulted.
        plan.of(new TestAnchors().add(2_000, 11), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, SEGMENTS_OF_4000, true, 9_000, 6_000, 9_000, UNPRICED);
        Assert.assertTrue(plan.isResumeFromAnchor());
        Assert.assertFalse(plan.isLocalized());
    }

    @Test
    public void testAnchorArmLocalizesBehindAnEofBound() throws SqlException {
        // The three inputs a finite H is derived from, each missing in turn. A ROWS view
        // denies on every one of them; an anchored view localizes behind the EOF bound
        // they leave, because the anchor expires by time: L is the start of R's segment,
        // so a key with no row at or above L has no row in that segment at all. Its
        // accumulator is about to be reset by the anchor the moment its next row arrives
        // and it emits nothing at or above R in the meantime, so promoting the replay's
        // state loses only what the anchor was going to discard.
        //
        // What that buys is the whole point: R rises from S to the correction floor, so
        // the replacement is the correction depth rather than the view, and L rises from
        // S to the start of R's segment, so the scan stops tracking the view's lifetime.
        final LiveViewCheckpointRepairPlan plan = newPlan();

        // No change ceiling: nothing says which segment the change stops in, so the arm
        // computes no segment end at all rather than one off a LONG_NULL input.
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, SEGMENTS_OF_4000, true, 9_000, NO_CHANGE_MAX_TS, 9_000, UNPRICED);
        assertAnchorRebuildIsLocalizedBehindEof(plan, 4_000, 5_000);

        // No runtime frontier: LONG_NULL is Long.MIN_VALUE, so the frontier comparison
        // would decide the tag rather than skip it. The arm reads the missing input as
        // EOF up front instead, which is the same disposition by a route that does not
        // depend on a sentinel's numeric value.
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, SEGMENTS_OF_4000, true, 9_000, 6_000, NO_RUNTIME_FRONTIER, UNPRICED);
        assertAnchorRebuildIsLocalizedBehindEof(plan, 4_000, 5_000);

        // The frontier sits inside the segment the change lands in - it reached 7_000
        // and the segment converges at 8_000 - so the state the replay ends on is the
        // correct one and must be promoted. This is the case the whole change is for.
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, SEGMENTS_OF_4000, true, 7_000, 6_000, 7_000, UNPRICED);
        assertAnchorRebuildIsLocalizedBehindEof(plan, 4_000, 5_000);

        // A frontier at the segment end takes the other branch: H comes back FINITE and
        // the pre-repair runtime is restored rather than promoted. The two branches share
        // the guard, so the finite one is asserted beside them.
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, SEGMENTS_OF_4000, true, 9_000, 6_000, 8_000, UNPRICED);
        Assert.assertTrue(plan.isLocalized());
        Assert.assertEquals(HighBoundTag.FINITE, plan.getHighBoundTag());
        Assert.assertEquals(8_000, plan.getHighTsExclusive());
        Assert.assertTrue(plan.isRuntimeStatePreserved());
    }

    @Test
    public void testAnchorSegmentLocalizesWithoutARepresentableSegmentEnd() throws SqlException {
        // A nanosecond anchor period over a microsecond column advances nothing, so the
        // segment has no end the plan can name. That is H = EOF, and an anchor localizes
        // behind it: a period too fine to compute a boundary for still resets every
        // accumulator, which is the whole of the argument.
        final LiveViewCheckpointAnchorPlan subResolution =
                LiveViewCheckpointAnchorPlan.of('n', 1, 0, ColumnType.TIMESTAMP_MICRO);
        Assert.assertNotNull(subResolution);
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, subResolution, true, 9_000, 6_000, 9_000, UNPRICED);

        // A segment one unit wide starts at R itself, so the replay needs no warm-up at
        // all: L and R coincide.
        assertAnchorRebuildIsLocalizedBehindEof(plan, 5_000, 5_000);
    }

    @Test
    public void testAnchorWithRowsKeepsTheFiniteBoundRequirement() throws SqlException {
        // The EOF localization is the anchor's alone. A view carrying a ROWS function as
        // well still needs a finite H, because a ROWS frame never expires by time: a key
        // whose rows all sit below L holds state the replay cannot reconstruct, and the
        // promotion an EOF bound forces would lose it. hasRows is what keeps the
        // requirement, so it holds whatever the anchor proves alongside.
        final LiveViewCheckpointRepairPlan plan = newPlan();

        // No change ceiling, which the anchor alone localizes behind above.
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, new TestRowsBounds(4_000, HighBoundTag.FINITE, 8_000), SEGMENTS_OF_4000, true, 9_000, NO_CHANGE_MAX_TS, 9_000, UNPRICED);
        assertDenial(plan, LiveViewCheckpointRepairPlan.DENIAL_NO_CHANGE_CEILING);

        // No runtime frontier, likewise.
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, new TestRowsBounds(4_000, HighBoundTag.FINITE, 8_000), SEGMENTS_OF_4000, true, 9_000, 6_000, NO_RUNTIME_FRONTIER, UNPRICED);
        assertDenial(plan, LiveViewCheckpointRepairPlan.DENIAL_NO_RUNTIME_FRONTIER);

        // A frontier below the union's H, likewise: the anchor would promote, the ROWS
        // frame may not, and the union takes the stricter of the two.
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, new TestRowsBounds(4_000, HighBoundTag.FINITE, 8_000), SEGMENTS_OF_4000, true, 7_000, 6_000, 7_000, UNPRICED);
        assertDenial(plan, LiveViewCheckpointRepairPlan.DENIAL_FRONTIER_BELOW_CONVERGENCE);

        // A ROWS discovery that proved no bound of its own denies too, even though the
        // segment named one: EOF sits above every timestamp, so the union sinks to it.
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, new TestRowsBounds(4_000, HighBoundTag.EOF, Numbers.LONG_NULL), SEGMENTS_OF_4000, true, 9_000, 6_000, 9_000, UNPRICED);
        assertDenial(plan, LiveViewCheckpointRepairPlan.DENIAL_NO_CONVERGENCE_BOUND);

        // And with every input in hand the pair localizes, which is what makes the four
        // denials above about the missing input rather than about the shape.
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, new TestRowsBounds(4_000, HighBoundTag.FINITE, 8_000), SEGMENTS_OF_4000, true, 9_000, 6_000, 9_000, UNPRICED);
        Assert.assertTrue(plan.isLocalized());
        Assert.assertEquals(HighBoundTag.FINITE, plan.getHighBoundTag());
        Assert.assertEquals(8_000, plan.getHighTsExclusive());
        Assert.assertTrue(plan.isRuntimeStatePreserved());
    }

    @Test
    public void testAnchorUnionWithARangeArmBehindAnEofBound() throws SqlException {
        // Both arms lose their finite bound to the same missing input, so neither names
        // an H - and the floors still union. L takes the lower of R - W and the segment
        // start, which only widens the warm-up, and both arms survive the promotion for
        // the same reason: each expires by time.
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, 2_000, NO_ROWS, SEGMENTS_OF_4000, true, 9_000, NO_CHANGE_MAX_TS, 9_000, UNPRICED);

        // R - W = 3_000 sits below the segment start 4_000, so the RANGE arm owns L.
        assertAnchorRebuildIsLocalizedBehindEof(plan, 3_000, 5_000);

        // The other order: a frame narrower than the segment leaves the segment start as
        // the lower of the two.
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, 100, NO_ROWS, SEGMENTS_OF_4000, true, 9_000, NO_CHANGE_MAX_TS, 9_000, UNPRICED);
        assertAnchorRebuildIsLocalizedBehindEof(plan, 4_000, 5_000);
    }

    @Test
    public void testAnchorArmContributesItsFloorWithoutACeiling() throws SqlException {
        // An arm that proves no H still proves where R's segment starts, and the floor is
        // derived from R alone. Reading it off the plan rather than off the arm is what
        // stops an EOF repair from falling back to the view boundary and rescanning the
        // view's whole lifetime - the scan cost the localization exists to remove.
        final LiveViewCheckpointRepairPlan plan = newPlan();

        // R = 21_000 lands in the segment starting at 20_000, four segments above S.
        plan.of(new TestAnchors(), 21_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, SEGMENTS_OF_4000, true, 30_000, NO_CHANGE_MAX_TS, 30_000, UNPRICED);
        assertAnchorRebuildIsLocalizedBehindEof(plan, 20_000, 21_000);

        // And the view's own boundary still clamps it: a START FROM inside R's segment
        // leaves L there, because the rows below it were never the view's to replay.
        plan.of(new TestAnchors(), 21_000, 20_500, 9, 9, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, SEGMENTS_OF_4000, true, 30_000, NO_CHANGE_MAX_TS, 30_000, UNPRICED);
        assertAnchorRebuildIsLocalizedBehindEof(plan, 20_500, 21_000);
    }

    @Test
    public void testAnchorSegmentEndAtOrBelowTheOutputFloorStaysDenied() throws SqlException {
        // The other half of the segment-end guard, which does NOT become an EOF bound. An
        // end at or below R says every changed row sits below the view's own boundary, so
        // the replacement range is empty - as true behind an EOF bound as behind a finite
        // one, and a different thing from an arm that named no end at all.
        final LiveViewCheckpointRepairPlan plan = newPlan();

        // C = 5_000 and D = 9_000 put R at 5_000, while the change stops at 500 - in the
        // segment ending at 4_000, which is below R.
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, SEGMENTS_OF_4000, true, 9_000, 500, 9_000, UNPRICED);
        assertDenial(plan, LiveViewCheckpointRepairPlan.DENIAL_NO_CONVERGENCE_BOUND);
        assertAnchorRebuildIsUnlocalized(plan);
    }

    @Test
    public void testAnchorSegmentUnionsWithAFrameDependency() throws SqlException {
        // A view mixing an anchored window with a bounded RANGE one - each plan bounds the
        // functions of its own kind, so neither may be dropped in favour of the other. The
        // RANGE arm proves L = R - W = 4_900 and H = changeMaxTs + W + 1 = 6_101, the
        // segment proves 4_000 and 8_000, and the union is the outer pair of the two: the
        // warm-up satisfies both frames and the replacement stops where the later of them
        // converges.
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, 100, NO_ROWS, SEGMENTS_OF_4000, true, 9_000, 6_000, 9_000, UNPRICED);

        Assert.assertTrue(plan.isLocalized());
        Assert.assertEquals(4_000, plan.getReplayLowTs());
        Assert.assertEquals(5_000, plan.getOutputLowTs());
        Assert.assertEquals(HighBoundTag.FINITE, plan.getHighBoundTag());
        Assert.assertEquals(8_000, plan.getHighTsExclusive());

        // The frontier now sits between the two arms' bounds. It clears the RANGE arm's
        // 6_101 but not the union's 8_000, so the plan may not stop at either: it cannot
        // restore the runtime against a bound the frontier has not reached, and stopping
        // where only one arm converged would leave the other's output unrepaired. Both
        // arms expire by time, though, so it takes the EOF bound and promotes what the
        // replay ends on - keeping the floors, which is what the localization is for.
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, 100, NO_ROWS, SEGMENTS_OF_4000, true, 9_000, 6_000, 7_000, UNPRICED);
        assertAnchorRebuildIsLocalizedBehindEof(plan, 4_000, 5_000);
    }

    @Test
    public void testAnchorSegmentLocalizesFromTheSegmentBoundaries() throws SqlException {
        // S=1_000, C=5_000, D=9_000 -> R = 5_000, and the anchor buckets rows in
        // 4_000-wide segments. The state a row at R holds is exactly the rows in
        // [4_000, R] - the anchor reset at 4_000 put every function on it back to
        // identity - and the change at 6_000 reaches no output at or above 8_000, where
        // the next reset throws its contribution away. So the rebuild reads from 4_000,
        // re-emits from 5_000 and stops at 8_000 instead of running out the tail.
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, SEGMENTS_OF_4000, true, 9_000, 6_000, 9_000, UNPRICED);

        Assert.assertTrue(plan.isLocalized());
        Assert.assertEquals(4_000, plan.getReplayLowTs());
        Assert.assertEquals(5_000, plan.getOutputLowTs());
        Assert.assertEquals(HighBoundTag.FINITE, plan.getHighBoundTag());
        Assert.assertEquals(8_000, plan.getHighTsExclusive());
        Assert.assertEquals(7_999, plan.getScanHighTsInclusive());
        // A finite bound is what puts the pre-repair runtime - functions and anchor map
        // alike - back over the state the replay ends on.
        Assert.assertTrue(plan.isRuntimeStatePreserved());
        // Unlike the ROWS path, no key domain enters either bound, so the anchor path
        // needs no insert-only proof: the same change set with a deletion in it localizes
        // identically.
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, SEGMENTS_OF_4000, NOT_INSERT_ONLY, 9_000, 6_000, 9_000, UNPRICED);
        Assert.assertTrue(plan.isLocalized());
        Assert.assertEquals(4_000, plan.getReplayLowTs());
        Assert.assertEquals(8_000, plan.getHighTsExclusive());
    }

    @Test
    public void testAnchorSegmentStartIsClampedToTheViewBoundary() throws SqlException {
        // The view's START FROM boundary sits inside the segment holding R, so the rows
        // below it are not the view's to replay. L clamps up, which is exact rather than
        // conservative: the whole-history run never saw them either.
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(new TestAnchors(), 5_000, 4_500, 9, 9, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, SEGMENTS_OF_4000, true, 9_000, 6_000, 9_000, UNPRICED);

        Assert.assertTrue(plan.isLocalized());
        Assert.assertEquals(4_500, plan.getReplayLowTs());
        Assert.assertEquals(5_000, plan.getOutputLowTs());
        Assert.assertEquals(8_000, plan.getHighTsExclusive());
    }

    @Test
    public void testAnchorSegmentUnderANonZeroOriginReachesAcrossTheOrigin() throws SqlException {
        // Segments 4_000 wide aligned to an origin at 2_000. The floor clamps every row below
        // the origin to 2_000, and the first aligned bucket [2_000, 6_000) floors there too, so
        // a key's run on that value reaches from S straight across the origin to 6_000.
        final LiveViewCheckpointAnchorPlan originAt2000 =
                LiveViewCheckpointAnchorPlan.of('U', 4_000, 2_000, ColumnType.TIMESTAMP_MICRO);
        final LiveViewCheckpointRepairPlan plan = newPlan();

        // R = 3_000 sits above the origin. A replay floored at the origin would restart every
        // key there and drop its rows in [S, 2_000) from the run, so L falls back to S.
        plan.of(new TestAnchors(), 3_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, originAt2000, true, 9_000, 3_000, 9_000, UNPRICED);
        Assert.assertTrue(plan.isLocalized());
        Assert.assertEquals(1_000, plan.getReplayLowTs());
        Assert.assertEquals(3_000, plan.getOutputLowTs());
        Assert.assertEquals(HighBoundTag.FINITE, plan.getHighBoundTag());
        Assert.assertEquals(6_000, plan.getHighTsExclusive());

        // R = 1_500 sits below the origin. The change reaches every row of the run up to
        // 6_000, so a replacement stopping at the origin would leave [2_000, 6_000) stale.
        plan.of(new TestAnchors(), 1_500, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, originAt2000, true, 9_000, 1_500, 9_000, UNPRICED);
        Assert.assertTrue(plan.isLocalized());
        Assert.assertEquals(1_000, plan.getReplayLowTs());
        Assert.assertEquals(1_500, plan.getOutputLowTs());
        Assert.assertEquals(HighBoundTag.FINITE, plan.getHighBoundTag());
        Assert.assertEquals(6_000, plan.getHighTsExclusive());

        // The second aligned bucket opens on an ordinary wall, so a change there localizes to it.
        plan.of(new TestAnchors(), 7_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, originAt2000, true, 11_000, 7_000, 11_000, UNPRICED);
        Assert.assertTrue(plan.isLocalized());
        Assert.assertEquals(6_000, plan.getReplayLowTs());
        Assert.assertEquals(7_000, plan.getOutputLowTs());
        Assert.assertEquals(10_000, plan.getHighTsExclusive());
    }

    @Test
    public void testApplyAheadKeepsAnchorBelowAheadFloor() throws SqlException {
        // Apply raced 3 seqTxns past the trigger and the lowest in-view timestamp
        // among them (150) sits below the trigger (400). The resume may only
        // anchor below that floor, so the anchor at 300 - fine against the trigger
        // alone - is rejected in favour of the one at 100.
        final TestAnchors anchors = new TestAnchors().add(100, 11).add(300, 13);
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(anchors, 400, BEGINNING, 7, 10, 150, NO_RANGE, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, NO_DURABLE_OUTPUT, NO_CHANGE_MAX_TS, NO_RUNTIME_FRONTIER, UNPRICED);

        Assert.assertTrue(plan.isResumeFromAnchor());
        Assert.assertTrue(plan.isApplyAhead());
        Assert.assertEquals(11, plan.getAnchorCheckpointId());
        Assert.assertEquals(100, plan.getAnchorMaxTs());
        Assert.assertEquals(101, plan.getReplayLowTs());
        // Commit at the pinned snapshot, not the trigger: the replay materialises
        // the ahead range too.
        Assert.assertEquals(10, plan.getCommitSeqTxn());
        // Everything at or above the ahead floor is unsealed, including entries a
        // back-dated ahead row invalidated below the trigger.
        Assert.assertEquals(150, plan.getRetireLowTs());
        Assert.assertEquals(150, plan.getApplyAheadMinTs());
    }

    @Test
    public void testApplyAheadRebuildsWhenNoAnchorBelowAheadFloor() throws SqlException {
        // Same ring, but the ahead range reaches down to 50 - below every anchor.
        final TestAnchors anchors = new TestAnchors().add(100, 11).add(300, 13);
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(anchors, 400, BEGINNING, 7, 10, 50, NO_RANGE, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, NO_DURABLE_OUTPUT, NO_CHANGE_MAX_TS, NO_RUNTIME_FRONTIER, UNPRICED);

        Assert.assertFalse(plan.isResumeFromAnchor());
        Assert.assertEquals(LiveViewCheckpointRepairPlan.DISPOSITION_BOUNDARY_REBUILD, plan.getDisposition());
        Assert.assertEquals(Numbers.LONG_NULL, plan.getAnchorCheckpointId());
        Assert.assertEquals(Numbers.LONG_NULL, plan.getAnchorMaxTs());
        Assert.assertEquals(10, plan.getCommitSeqTxn());
        Assert.assertEquals(50, plan.getRetireLowTs());
    }

    @Test
    public void testApplyAheadUnclassifiableRetiresEverything() throws SqlException {
        // A structural or non-DATA commit in the ahead range reports LONG_NULL: the
        // repair cannot bound what it changed, so no anchor survives and the whole
        // ring is retired.
        final TestAnchors anchors = new TestAnchors().add(100, 11).add(300, 13);
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(anchors, 400, BEGINNING, 7, 10, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, NO_DURABLE_OUTPUT, NO_CHANGE_MAX_TS, NO_RUNTIME_FRONTIER, UNPRICED);

        Assert.assertFalse(plan.isResumeFromAnchor());
        Assert.assertEquals(Numbers.LONG_NULL, plan.getRetireLowTs());
        Assert.assertEquals(Numbers.LONG_NULL, plan.getApplyAheadMinTs());
        Assert.assertEquals(10, plan.getCommitSeqTxn());
    }

    @Test
    public void testApplyAheadWithHigherFloorKeepsCorrectionFloor() throws SqlException {
        // The ahead range's lowest in-view timestamp (900) sits ABOVE the trigger
        // (400), so it cannot lower anything: the retire floor stays at C and the
        // anchor selection is the one the trigger alone would make.
        final TestAnchors anchors = new TestAnchors().add(100, 11).add(300, 13);
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(anchors, 400, BEGINNING, 7, 9, 900, NO_RANGE, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, NO_DURABLE_OUTPUT, NO_CHANGE_MAX_TS, NO_RUNTIME_FRONTIER, UNPRICED);

        Assert.assertTrue(plan.isResumeFromAnchor());
        Assert.assertEquals(300, plan.getAnchorMaxTs());
        Assert.assertEquals(400, plan.getRetireLowTs());
        Assert.assertEquals(400, plan.getCorrectionTs());
        Assert.assertEquals(9, plan.getCommitSeqTxn());
    }

    @Test
    public void testBoundedMissResumesFromOlderAnchor() throws SqlException {
        // The head (300) sits at or above the late row (300), so it cannot anchor
        // the resume - its state already incorporates rows the change invalidates.
        // The next entry down (200) can.
        final TestAnchors anchors = new TestAnchors().add(100, 11).add(200, 12).add(300, 13);
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(anchors, 300, BEGINNING, 5, 5, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, NO_DURABLE_OUTPUT, NO_CHANGE_MAX_TS, NO_RUNTIME_FRONTIER, UNPRICED);

        Assert.assertTrue(plan.isResumeFromAnchor());
        Assert.assertEquals(12, plan.getAnchorCheckpointId());
        Assert.assertEquals(200, plan.getAnchorMaxTs());
        Assert.assertEquals(201, plan.getReplayLowTs());
        Assert.assertEquals(300, plan.getRetireLowTs());
        // One search only: no apply-ahead gap to re-anchor against.
        Assert.assertEquals(1, anchors.searches);
    }

    @Test
    public void testChangeBelowWholeRingRebuilds() throws SqlException {
        final TestAnchors anchors = new TestAnchors().add(100, 11).add(200, 12).add(300, 13);
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(anchors, 50, BEGINNING, 5, 5, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, NO_DURABLE_OUTPUT, NO_CHANGE_MAX_TS, NO_RUNTIME_FRONTIER, UNPRICED);

        Assert.assertFalse(plan.isResumeFromAnchor());
        Assert.assertEquals(5, plan.getCommitSeqTxn());
        Assert.assertEquals(50, plan.getCorrectionTs());
        Assert.assertEquals(50, plan.getRetireLowTs());
        // A rebuild scans from the view boundary.
        Assert.assertEquals(BEGINNING, plan.getReplayLowTs());
    }

    @Test
    public void testCorrectionFloorClampsToViewLowerBound() throws SqlException {
        // A commit routinely reaches below the view's START FROM boundary; those
        // rows are simply not the view's, so C clamps up to the boundary. Both the
        // delete authority and the retire floor follow it.
        final TestAnchors anchors = new TestAnchors();
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(anchors, 10, 1_000, 5, 5, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, NO_DURABLE_OUTPUT, NO_CHANGE_MAX_TS, NO_RUNTIME_FRONTIER, UNPRICED);

        Assert.assertEquals(1_000, plan.getCorrectionTs());
        Assert.assertEquals(1_000, plan.getRetireLowTs());
        Assert.assertFalse(plan.isResumeFromAnchor());
        Assert.assertEquals(1_000, plan.getReplayLowTs());
    }

    @Test
    public void testCostAsksTheRowsDiscoveryAnAnchoredRepairUsedToSkip() throws SqlException {
        // Which disposition is cheaper turns on the rows the rebuild adds below the
        // anchor's floor against the rows the resume adds above H, and for a ROWS view
        // both of those bounds ARE the discovery's answer. So an anchored repair now
        // runs it. The change deep in history is the case that repays it.
        final TestScanCost cost = new TestScanCost(1_000, 100_000);
        final TestRowsBounds rows = new TestRowsBounds(4_500, HighBoundTag.FINITE, 5_200);
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(new TestAnchors().add(4_000, 11), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, rows, NO_ANCHOR, true, 100_000, 5_000, 100_000, cost);

        Assert.assertEquals(1, rows.discoveries);
        Assert.assertFalse(plan.isResumeFromAnchor());
        Assert.assertTrue(plan.isLocalized());
        Assert.assertEquals(4_500, plan.getReplayLowTs());
        Assert.assertEquals(5_000, plan.getOutputLowTs());
        Assert.assertEquals(5_200, plan.getHighTsExclusive());
        Assert.assertEquals(96_000, plan.getResumeScanRows());
        Assert.assertEquals(700, plan.getRebuildScanRows());

        // The same view with the change near the head, where the discovery's answer is
        // that the rebuild reads more. It is spent either way - that is the price of
        // making the choice on evidence - and the scan budget is what bounds it.
        final TestRowsBounds headRows = new TestRowsBounds(45_000, HighBoundTag.FINITE, 100_000);
        plan.of(new TestAnchors().add(99_000, 11), 99_500, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, headRows, NO_ANCHOR, true, 100_000, 99_999, 100_000, cost);

        Assert.assertEquals(1, headRows.discoveries);
        Assert.assertTrue(plan.isResumeFromAnchor());
        Assert.assertEquals(99_001, plan.getReplayLowTs());
        // A key whose Nmax predecessors sit far below the correction is what makes the
        // rebuild expensive here: 55_000 warm-up-and-replay rows against a 1_000-row tail.
        Assert.assertEquals(1_000, plan.getResumeScanRows());
        Assert.assertEquals(55_000, plan.getRebuildScanRows());
    }

    @Test
    public void testCostKeepsTheAnchorForAChangeNearTheHead() throws SqlException {
        // A change close to the base table's head leaves the resume a short tail, and no
        // warm-up beats it: the rebuild has to reconstruct one whole frame width below
        // the correction before it may emit a row. The anchor is the cheaper disposition
        // and the plan says so, having derived - and discarded - the rebuild bounds.
        final TestScanCost cost = new TestScanCost(1_000, 100_000);
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(new TestAnchors().add(98_000, 11), 99_000, 1_000, 9, 9, Numbers.LONG_NULL, 10_000, NO_ROWS, NO_ANCHOR, true, 100_000, 99_500, 100_000, cost);

        Assert.assertTrue(plan.isResumeFromAnchor());
        Assert.assertEquals(98_000, plan.getAnchorMaxTs());
        Assert.assertEquals(98_001, plan.getReplayLowTs());
        // The resume emits every row it reads, so the rebuild's floors are discarded
        // whole. Its high bound was already end-of-frame: a frame this wide converges a
        // width past the change, which is past the runtime frontier, and that is exactly
        // why the rebuild reads to the end of the base table from a floor below the
        // anchor's.
        Assert.assertEquals(98_001, plan.getOutputLowTs());
        Assert.assertFalse(plan.isLocalized());
        assertEofHighBound(plan);
        // 2_000 rows above the anchor against the 11_001 of [R - W, H): the warm-up
        // alone costs five times the tail.
        Assert.assertEquals(2_000, plan.getResumeScanRows());
        Assert.assertEquals(11_001, plan.getRebuildScanRows());
    }

    @Test
    public void testCostKeepsTheAnchorOnATieAndOnAnUnlocalizedRebuild() throws SqlException {
        // A tie keeps the anchor. The resume needs no warm-up, stages no root version
        // and carries no repair descriptor, so an equal row count is not an equal
        // repair - and an estimate is not exact enough to spend that on.
        final TestScanCost cost = new TestScanCost(0, 1_000);
        final LiveViewCheckpointRepairPlan plan = newPlan();
        // Anchor at 499 puts the resume at [500, 1_000], 501 rows. W = 0 and
        // changeMaxTs = C put the rebuild at [500, 500]... which is 1 row, so widen the
        // frame until the two meet: W = 250 gives L = 250, H = 751, and [250, 750] is
        // 501 rows exactly.
        plan.of(new TestAnchors().add(499, 11), 500, 0, 9, 9, Numbers.LONG_NULL, 250, NO_ROWS, NO_ANCHOR, true, 1_000, 500, 1_000, cost);

        Assert.assertEquals(501, plan.getResumeScanRows());
        Assert.assertEquals(501, plan.getRebuildScanRows());
        Assert.assertTrue(plan.isResumeFromAnchor());

        // A rebuild that could not localize is not priced at all: it reads the whole view
        // history, which is every row the resume reads and then the ones below the anchor
        // as well.
        plan.of(new TestAnchors().add(499, 11), 500, 0, 9, 9, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, NO_ANCHOR, true, 1_000, 500, 1_000, cost);

        Assert.assertTrue(plan.isResumeFromAnchor());
        Assert.assertEquals(501, plan.getResumeScanRows());
        Assert.assertEquals(Numbers.LONG_NULL, plan.getRebuildScanRows());
    }

    @Test
    public void testCostPrefersTheLocalizedRebuildOverADistantAnchor() throws SqlException {
        // The pathology a dense checkpoint cadence creates: an anchor sits just below an
        // old correction, so a resume qualifies - and then replays every row above it,
        // which on a long-lived view is the whole thing. The dependency interval is two
        // frame widths wide however old the correction is, so the plan takes it.
        final TestScanCost cost = new TestScanCost(1_000, 100_000);
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(new TestAnchors().add(4_000, 11), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, 100, NO_ROWS, NO_ANCHOR, true, 100_000, 5_000, 100_000, cost);

        Assert.assertFalse(plan.isResumeFromAnchor());
        Assert.assertTrue(plan.isLocalized());
        // The anchor is dropped rather than left on a rebuild that will not restore it.
        Assert.assertEquals(Numbers.LONG_NULL, plan.getAnchorCheckpointId());
        Assert.assertEquals(Numbers.LONG_NULL, plan.getAnchorMaxTs());
        Assert.assertEquals(4_900, plan.getReplayLowTs());
        Assert.assertEquals(5_000, plan.getOutputLowTs());
        Assert.assertEquals(HighBoundTag.FINITE, plan.getHighBoundTag());
        Assert.assertEquals(5_101, plan.getHighTsExclusive());
        // 96_000 rows above the anchor against the 201 of [R - W, H).
        Assert.assertEquals(96_000, plan.getResumeScanRows());
        Assert.assertEquals(201, plan.getRebuildScanRows());

        // Same repair, unpriced: the plan cannot compare and keeps the anchor, which is
        // what every case in this class that states UNPRICED relies on.
        plan.of(new TestAnchors().add(4_000, 11), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, 100, NO_ROWS, NO_ANCHOR, true, 100_000, 5_000, 100_000, UNPRICED);

        Assert.assertTrue(plan.isResumeFromAnchor());
        Assert.assertEquals(Numbers.LONG_NULL, plan.getResumeScanRows());
        Assert.assertEquals(Numbers.LONG_NULL, plan.getRebuildScanRows());
    }

    @Test
    public void testDependencyFloorOfARangeArmIsTheFrameFloorAtItsOutputFloor() {
        // A frame [t - W, t] reaches its floor inclusively, so the state serving a row at exactly
        // the output floor depends on the rows at outputFloor - W.
        Assert.assertEquals(7_000, LiveViewCheckpointRepairPlan.dependencyFloor(10_000, BEGINNING, 3_000, NO_ANCHOR));
        // A zero-width frame depends on the output floor's own rows only.
        Assert.assertEquals(10_000, LiveViewCheckpointRepairPlan.dependencyFloor(10_000, BEGINNING, 0, NO_ANCHOR));
        // Clamped up to the view's start, and saturating instead of wrapping below it.
        Assert.assertEquals(8_000, LiveViewCheckpointRepairPlan.dependencyFloor(10_000, 8_000, 3_000, NO_ANCHOR));
        Assert.assertEquals(Long.MIN_VALUE, LiveViewCheckpointRepairPlan.dependencyFloor(Long.MIN_VALUE + 5, BEGINNING, 100, NO_ANCHOR));
        Assert.assertEquals(-50, LiveViewCheckpointRepairPlan.dependencyFloor(Long.MIN_VALUE + 5, -50, 100, NO_ANCHOR));
        // Neither arm: nothing bounds the floor.
        Assert.assertEquals(Long.MAX_VALUE, LiveViewCheckpointRepairPlan.dependencyFloor(10_000, BEGINNING, NO_RANGE, NO_ANCHOR));
    }

    @Test
    public void testDependencyFloorOfAnAnchorArmIsItsOutputFloorsSegmentStart() {
        Assert.assertEquals(8_000, LiveViewCheckpointRepairPlan.dependencyFloor(9_000, BEGINNING, NO_RANGE, SEGMENTS_OF_4000));
        // An output floor on a segment start is its own floor.
        Assert.assertEquals(8_000, LiveViewCheckpointRepairPlan.dependencyFloor(8_000, BEGINNING, NO_RANGE, SEGMENTS_OF_4000));
        // One on the last tick of a segment depends on that whole segment, not on the next one.
        Assert.assertEquals(4_000, LiveViewCheckpointRepairPlan.dependencyFloor(7_999, BEGINNING, NO_RANGE, SEGMENTS_OF_4000));
        Assert.assertEquals(8_500, LiveViewCheckpointRepairPlan.dependencyFloor(9_000, 8_500, NO_RANGE, SEGMENTS_OF_4000));
        // Both arms: the lower floor of the two.
        Assert.assertEquals(8_000, LiveViewCheckpointRepairPlan.dependencyFloor(9_000, BEGINNING, 500, SEGMENTS_OF_4000));
        Assert.assertEquals(7_500, LiveViewCheckpointRepairPlan.dependencyFloor(9_000, BEGINNING, 1_500, SEGMENTS_OF_4000));
        // A non-zero origin leaves the segments below it and the first aligned one above it open
        // below: the floor clamps to the view's start.
        final LiveViewCheckpointAnchorPlan shifted = LiveViewCheckpointAnchorPlan.of('U', 4_000, 2_000, ColumnType.TIMESTAMP_MICRO);
        Assert.assertNotNull(shifted);
        Assert.assertEquals(BEGINNING, LiveViewCheckpointRepairPlan.dependencyFloor(1_000, BEGINNING, NO_RANGE, shifted));
        Assert.assertEquals(BEGINNING, LiveViewCheckpointRepairPlan.dependencyFloor(5_000, BEGINNING, NO_RANGE, shifted));
        Assert.assertEquals(500, LiveViewCheckpointRepairPlan.dependencyFloor(5_000, 500, NO_RANGE, shifted));
        Assert.assertEquals(6_000, LiveViewCheckpointRepairPlan.dependencyFloor(7_000, BEGINNING, NO_RANGE, shifted));
    }

    @Test
    public void testDependencyFloorOfAZonedAnchorFollowsTheDaysOfATransition() {
        // ANCHOR DAILY '02:30' Europe/Berlin around the 2025 transitions. The zone floor never
        // decreases, so every segment has a start of its own: the hour the fall-back repeats from
        // 01:00Z on 10-26 stays in the day that opened at the first 02:30, 00:30Z, and the
        // spring-forward day, whose 02:30 never happens, starts at the transition, 01:00Z.
        final LiveViewCheckpointAnchorPlan berlin = LiveViewCheckpointAnchorPlan.ofTimeZone(
                'd',
                1,
                MicrosTimestampDriver.floor("1970-01-01T02:30:00.000000Z"),
                ColumnType.TIMESTAMP_MICRO,
                "Europe/Berlin"
        );
        Assert.assertNotNull(berlin);
        final long previousDayStart = MicrosTimestampDriver.floor("2025-10-25T00:30:00.000000Z");
        final long fallBackDayStart = MicrosTimestampDriver.floor("2025-10-26T00:30:00.000000Z");
        Assert.assertEquals(previousDayStart, dependencyFloorOf(berlin, "2025-10-26T00:25:00.000000Z", BEGINNING));
        Assert.assertEquals(fallBackDayStart, dependencyFloorOf(berlin, "2025-10-26T00:30:00.000000Z", BEGINNING));
        Assert.assertEquals(fallBackDayStart, dependencyFloorOf(berlin, "2025-10-26T00:45:00.000000Z", BEGINNING));
        Assert.assertEquals(fallBackDayStart, dependencyFloorOf(berlin, "2025-10-26T01:10:00.000000Z", BEGINNING));
        Assert.assertEquals(fallBackDayStart, dependencyFloorOf(berlin, "2025-10-26T02:00:00.000000Z", BEGINNING));
        final long springForwardDayStart = MicrosTimestampDriver.floor("2025-03-30T01:00:00.000000Z");
        Assert.assertEquals(springForwardDayStart, dependencyFloorOf(berlin, "2025-03-30T01:00:00.000000Z", BEGINNING));
        Assert.assertEquals(springForwardDayStart, dependencyFloorOf(berlin, "2025-03-30T12:00:00.000000Z", BEGINNING));
        Assert.assertEquals(
                MicrosTimestampDriver.floor("2025-03-29T01:30:00.000000Z"),
                dependencyFloorOf(berlin, "2025-03-30T00:50:00.000000Z", BEGINNING)
        );
        // A finite view start clamps the floor from below.
        final long startBelow = MicrosTimestampDriver.floor("2025-10-24T00:00:00.000000Z");
        final long startAbove = MicrosTimestampDriver.floor("2025-10-26T00:21:00.000000Z");
        Assert.assertEquals(previousDayStart, dependencyFloorOf(berlin, "2025-10-26T00:25:00.000000Z", startBelow));
        Assert.assertEquals(fallBackDayStart, dependencyFloorOf(berlin, "2025-10-26T00:45:00.000000Z", startBelow));
        Assert.assertEquals(startAbove, dependencyFloorOf(berlin, "2025-10-26T00:25:00.000000Z", startAbove));
        Assert.assertEquals(fallBackDayStart, dependencyFloorOf(berlin, "2025-10-26T00:45:00.000000Z", startAbove));
    }

    @Test
    public void testDenialReasonNamesWhichBoundTheRepairLost() throws SqlException {
        // Localization is denied by a chain of guards, each describing a different lost
        // bound, and isLocalized() collapses all of them to false. The denial code is
        // which one fired, which is what live_views().checkpoint_repair_last_denial
        // reports and what an operator acts on. One case per guard, in the order the
        // guards run.
        final LiveViewCheckpointRepairPlan plan = newPlan();

        // No dependency of any shape, so nothing bounds the rebuild from below.
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
        assertDenial(plan, LiveViewCheckpointRepairPlan.DENIAL_NO_DEPENDENCY);

        // Apply raced past the trigger over a range nothing could classify, so no floor
        // is trustworthy however finite the dependency is.
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 10, Numbers.LONG_NULL, 100, NO_ROWS, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
        assertDenial(plan, LiveViewCheckpointRepairPlan.DENIAL_UNCLASSIFIED_APPLY_AHEAD);

        // The live-view table holds no row, so nothing bounds D from below.
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, 100, NO_ROWS, NO_ANCHOR, true, NO_DURABLE_OUTPUT, 6_000, 9_000, UNPRICED);
        assertDenial(plan, LiveViewCheckpointRepairPlan.DENIAL_NO_DURABLE_OUTPUT);

        // The correction sits at or below the view's own START FROM boundary, so R lands
        // back on S and there is nothing left to localize.
        plan.of(new TestAnchors(), 500, 1_000, 9, 9, Numbers.LONG_NULL, 100, NO_ROWS, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
        assertDenial(plan, LiveViewCheckpointRepairPlan.DENIAL_VIEW_START_FLOOR);

        // A ROWS discovery over a change set that may have removed a row.
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, new TestRowsBounds(4_000, HighBoundTag.FINITE, 8_000), NO_ANCHOR, NOT_INSERT_ONLY, 9_000, 6_000, 9_000, UNPRICED);
        assertDenial(plan, LiveViewCheckpointRepairPlan.DENIAL_NOT_INSERT_ONLY);

        // The three inputs a finite high bound needs, each missing in turn. They are
        // separate codes because they call for separate actions: bound the change set,
        // give the view checkpoint-capable functions, flush the output. The first two are
        // stated over a ROWS arm, which is the shape that still denies on them - an
        // anchored view localizes behind the EOF bound they leave, and its dispositions
        // are pinned in testAnchorArmLocalizesBehindAnEofBound.
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, new TestRowsBounds(4_000, HighBoundTag.FINITE, 8_000), NO_ANCHOR, true, 9_000, NO_CHANGE_MAX_TS, 9_000, UNPRICED);
        assertDenial(plan, LiveViewCheckpointRepairPlan.DENIAL_NO_CHANGE_CEILING);

        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, new TestRowsBounds(4_000, HighBoundTag.FINITE, 8_000), NO_ANCHOR, true, 9_000, 6_000, NO_RUNTIME_FRONTIER, UNPRICED);
        assertDenial(plan, LiveViewCheckpointRepairPlan.DENIAL_NO_RUNTIME_FRONTIER);

        // The third the anchor arm keeps as a guard of its own, so it reads the same way
        // over either shape.
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, SEGMENTS_OF_4000, true, 8_000, 6_000, 9_000, UNPRICED);
        assertDenial(plan, LiveViewCheckpointRepairPlan.DENIAL_UNFLUSHED_OUTPUT);

        // An anchor segment whose end does not clear R: every changed row sits below the
        // view's own boundary, so the replacement range is empty. A segment end that
        // cannot be named at all is not this - that is an EOF bound the anchor localizes
        // behind.
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, SEGMENTS_OF_4000, true, 9_000, 500, 9_000, UNPRICED);
        assertDenial(plan, LiveViewCheckpointRepairPlan.DENIAL_NO_CONVERGENCE_BOUND);

        // A ROWS discovery that ran to completion and proved no bound, against one a
        // budget cut short. Both leave the same EOF tag, and only the second is worth
        // raising a budget over.
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, new TestRowsBounds(1_000, HighBoundTag.EOF, Numbers.LONG_NULL), NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
        assertDenial(plan, LiveViewCheckpointRepairPlan.DENIAL_NO_CONVERGENCE_BOUND);

        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, new TestRowsBounds(1_000, HighBoundTag.EOF, Numbers.LONG_NULL, true), NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
        assertDenial(plan, LiveViewCheckpointRepairPlan.DENIAL_SCAN_BUDGET);

        // The ROWS discovery converges at 8_000 but the runtime has only reached 7_000,
        // so the change is inside the frame the runtime currently holds - and a ROWS
        // frame, unlike an anchor, cannot promote what the replay ends on instead.
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, new TestRowsBounds(4_000, HighBoundTag.FINITE, 8_000), NO_ANCHOR, true, 7_000, 6_000, 7_000, UNPRICED);
        assertDenial(plan, LiveViewCheckpointRepairPlan.DENIAL_FRONTIER_BELOW_CONVERGENCE);

        // A repair that read exactly [L, H) was denied nothing, and the column stays
        // NULL rather than naming a reason.
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, SEGMENTS_OF_4000, true, 9_000, 6_000, 9_000, UNPRICED);
        Assert.assertTrue(plan.isLocalized());
        Assert.assertEquals(LiveViewCheckpointRepairPlan.DENIAL_NONE, plan.getDenialReason());
        Assert.assertNull(LiveViewCheckpointRepairPlan.denialReasonName(plan.getDenialReason()));
        Assert.assertEquals("localized rebuild",
                LiveViewCheckpointRepairPlan.dispositionName(plan.getDisposition(), plan.getDenialReason()));

        // The two resume denials. A priced resume that beat a localized rebuild reports
        // the cheaper repair rather than a lost bound; an unpriced one never compared.
        final TestScanCost cost = new TestScanCost(1_000, 100_000);
        plan.of(new TestAnchors().add(98_000, 11), 99_000, 1_000, 9, 9, Numbers.LONG_NULL, 10_000, NO_ROWS, NO_ANCHOR, true, 100_000, 99_500, 100_000, cost);
        Assert.assertTrue(plan.isResumeFromAnchor());
        // The rebuild did localize - a 11_001-row interval was priced - and the 2_000-row
        // tail still won, so the reason is the cheaper repair rather than a lost bound.
        Assert.assertEquals(11_001, plan.getRebuildScanRows());
        Assert.assertEquals(LiveViewCheckpointRepairPlan.DENIAL_RESUME_CHEAPER, plan.getDenialReason());
        Assert.assertEquals("resume from anchor",
                LiveViewCheckpointRepairPlan.dispositionName(plan.getDisposition(), plan.getDenialReason()));

        plan.of(new TestAnchors().add(4_000, 11), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, 100, NO_ROWS, NO_ANCHOR, true, 100_000, 5_000, 100_000, UNPRICED);
        Assert.assertTrue(plan.isResumeFromAnchor());
        Assert.assertEquals(LiveViewCheckpointRepairPlan.DENIAL_RESUME_UNPRICED, plan.getDenialReason());

        // A view that has run no repair at all has no disposition to report, and the
        // four codes the caller supplies - the gates that withhold the dependency
        // inputs or the runtime frontier before the plan sees them - still render.
        Assert.assertNull(LiveViewCheckpointRepairPlan.dispositionName(0, LiveViewCheckpointRepairPlan.DENIAL_NONE));
        Assert.assertEquals("dedup",
                LiveViewCheckpointRepairPlan.denialReasonName(LiveViewCheckpointRepairPlan.DENIAL_DEDUP));
        Assert.assertEquals("grown head group",
                LiveViewCheckpointRepairPlan.denialReasonName(LiveViewCheckpointRepairPlan.DENIAL_GROWN_HEAD_GROUP));
        Assert.assertEquals("incomplete dependency",
                LiveViewCheckpointRepairPlan.denialReasonName(LiveViewCheckpointRepairPlan.DENIAL_INCOMPLETE_DEPENDENCY));
        Assert.assertEquals("non-data trigger",
                LiveViewCheckpointRepairPlan.denialReasonName(LiveViewCheckpointRepairPlan.DENIAL_NON_DATA_TRIGGER));
    }

    @Test
    public void testDenialReasonSurvivesAPlanHandover() throws SqlException {
        // A repair that parks on its turn budget keeps its own copy of the plan, so the
        // reason it could not localize travels with the bounds it derived - not just the
        // disposition, which alone does not say why.
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);

        final LiveViewCheckpointRepairPlan copy = newPlan();
        copy.copyFrom(plan);
        Assert.assertEquals(LiveViewCheckpointRepairPlan.DENIAL_NO_DEPENDENCY, copy.getDenialReason());
        Assert.assertEquals(plan.getDisposition(), copy.getDisposition());

        // And the field is overwritten rather than accumulated: the same instance
        // replanned onto a localizable repair reports nothing denied.
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, 100, NO_ROWS, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
        Assert.assertEquals(LiveViewCheckpointRepairPlan.DENIAL_NONE, plan.getDenialReason());
        Assert.assertEquals(LiveViewCheckpointRepairPlan.DENIAL_NO_DEPENDENCY, copy.getDenialReason());
    }

    @Test
    public void testFiniteHighBoundClampsAboveTheOutputFloor() throws SqlException {
        // Defensive. The refresh job cannot produce this pair - the change ceiling is
        // the maximum of a set that contains the trigger timestamp, and R never rises
        // above that timestamp - but the plan is handed both numbers separately and a
        // replacement's high bound has to sit strictly above its low bound or the
        // interval is empty or inverted. A change ceiling under R clamps to R + 1,
        // which re-emits the single timestamp group at R: sound, because the replay
        // reproduces it identically.
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(new TestAnchors(), 1_000, BEGINNING, 9, 9, Numbers.LONG_NULL, 10, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, 5_000, 500, 5_000, UNPRICED);

        Assert.assertTrue(plan.isLocalized());
        Assert.assertEquals(1_000, plan.getOutputLowTs());
        Assert.assertEquals(HighBoundTag.FINITE, plan.getHighBoundTag());
        Assert.assertEquals(1_001, plan.getHighTsExclusive());
        Assert.assertEquals(1_000, plan.getScanHighTsInclusive());
    }

    @Test
    public void testFiniteHighBoundFromRangeDependency() throws SqlException {
        // The step-4b win, on the shape 4a bounded from below. No anchor sits below the
        // change, so the repair takes the boundary rebuild - but a 100-unit RANGE
        // look-behind closes it at both ends: a row at m sits in the frame of every row
        // in [m, m + W] and no other, so a change topping out at 520 cannot reach output
        // at or above 621.
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(new TestAnchors(), 500, BEGINNING, 9, 9, Numbers.LONG_NULL, 100, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, 900, 520, 900, UNPRICED);

        Assert.assertTrue(plan.isLocalized());
        Assert.assertEquals(520, plan.getChangeMaxTs());
        Assert.assertEquals(500, plan.getOutputLowTs());
        Assert.assertEquals(400, plan.getReplayLowTs());
        Assert.assertEquals(HighBoundTag.FINITE, plan.getHighBoundTag());
        Assert.assertFalse(plan.isHighBoundEof());
        // Exclusive H, and the inclusive form the bounded forward cursor takes. The
        // whole timestamp tie at 620 is admitted; nothing at 621 is.
        Assert.assertEquals(621, plan.getHighTsExclusive());
        Assert.assertEquals(620, plan.getScanHighTsInclusive());
        // The runtime frontier sits above H, so no changed row is inside the frame the
        // runtime holds: the state the repair found is correct and the state the replay
        // ends on is not.
        Assert.assertTrue(plan.isRuntimeStatePreserved());
    }

    @Test
    public void testFiniteHighBoundRequiresBoundedChangeAndPreservableRuntime() throws SqlException {
        final LiveViewCheckpointRepairPlan plan = newPlan();

        // No change ceiling: a non-DATA or structural entry in the incorporated range
        // can change rows anywhere, so no arithmetic over the inserted timestamps
        // bounds it.
        plan.of(new TestAnchors(), 500, BEGINNING, 9, 9, Numbers.LONG_NULL, 100, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, 900, NO_CHANGE_MAX_TS, 900, UNPRICED);
        Assert.assertTrue(plan.isLocalized());
        assertEofHighBound(plan);
        Assert.assertFalse(plan.isRuntimeStatePreserved());

        // No way to put the runtime state back afterwards, so the repair must run all
        // the way to the frontier and keep what the replay produced.
        plan.of(new TestAnchors(), 500, BEGINNING, 9, 9, Numbers.LONG_NULL, 100, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, 900, 520, NO_RUNTIME_FRONTIER, UNPRICED);
        assertEofHighBound(plan);

        // The frontier sits BELOW H, so the change does reach the frame the runtime
        // holds. Stopping at H would leave the runtime describing a boundary its own
        // state has already passed.
        plan.of(new TestAnchors(), 500, BEGINNING, 9, 9, Numbers.LONG_NULL, 100, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, 900, 520, 600, UNPRICED);
        assertEofHighBound(plan);

        // Output above the durable frontier exists only in an un-flushed lead or a
        // rolled-back draft. A replacement stopping at H would neither re-emit it nor
        // leave it on disk, so it would be lost while the watermark advanced past the
        // base rows behind it.
        plan.of(new TestAnchors(), 500, BEGINNING, 9, 9, Numbers.LONG_NULL, 100, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, 800, 520, 900, UNPRICED);
        Assert.assertTrue(plan.isLocalized());
        assertEofHighBound(plan);

        // No finite RANGE dependency: the rebuild is unlocalized, and a width it does
        // not have is the width H would be measured in.
        plan.of(new TestAnchors(), 500, BEGINNING, 9, 9, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, 900, 520, 900, UNPRICED);
        assertEofHighBound(plan);
    }

    @Test
    public void testFiniteHighBoundSaturatesAtTopOfRange() throws SqlException {
        final LiveViewCheckpointRepairPlan plan = newPlan();

        // changeMaxTs + W wraps. A change that late converges nowhere the arithmetic
        // can name, so the repair reads the tail out.
        plan.of(new TestAnchors(), Long.MAX_VALUE - 20, BEGINNING, 9, 9, Numbers.LONG_NULL, 100, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, Long.MAX_VALUE - 5, Long.MAX_VALUE - 10, Long.MAX_VALUE - 5, UNPRICED);
        Assert.assertTrue(plan.isLocalized());
        assertEofHighBound(plan);

        // The sum lands exactly on Long.MAX_VALUE. It does not wrap, but its exclusive
        // successor is not representable - which is precisely why the bound is tagged
        // rather than spelled as a timestamp, since Long.MAX_VALUE is real data.
        plan.of(new TestAnchors(), Long.MAX_VALUE - 200, BEGINNING, 9, 9, Numbers.LONG_NULL, 100, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, Long.MAX_VALUE, Long.MAX_VALUE - 100, Long.MAX_VALUE, UNPRICED);
        Assert.assertTrue(plan.isLocalized());
        assertEofHighBound(plan);
    }

    @Test
    public void testNewestBoundaryBelowTheChangeAnchorsTheResume() throws SqlException {
        // The common shape: the change sits above every boundary, so the newest one
        // anchors the resume and the search runs exactly once.
        final TestAnchors anchors = new TestAnchors().add(100, 11).add(200, 12);
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(anchors, 500, BEGINNING, 9, 9, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, NO_DURABLE_OUTPUT, NO_CHANGE_MAX_TS, NO_RUNTIME_FRONTIER, UNPRICED);

        Assert.assertTrue(plan.isResumeFromAnchor());
        Assert.assertEquals(12, plan.getAnchorCheckpointId());
        Assert.assertEquals(200, plan.getAnchorMaxTs());
        Assert.assertEquals(201, plan.getReplayLowTs());
        Assert.assertEquals(9, plan.getCommitSeqTxn());
        Assert.assertEquals(500, plan.getCorrectionTs());
        Assert.assertEquals(500, plan.getRetireLowTs());
        Assert.assertFalse(plan.isApplyAhead());
        Assert.assertEquals(1, anchors.searches);
    }

    @Test
    public void testHighBoundIsTaggedEofForResumeAndUnlocalizedRebuild() throws SqlException {
        // H is the tagged exclusive bound above which the repair may not read. Only a
        // localized rebuild derives a finite one: a resume is already bounded below by
        // its anchor and keeps replaying the whole tail so the runtime ends at the
        // frontier, and an unlocalized rebuild has no dependency width to compute a
        // forward influence from. Both tag EOF, however many repairs the instance is
        // reused for.
        final TestAnchors anchors = new TestAnchors().add(100, 11);
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(anchors, 500, BEGINNING, 9, 9, Numbers.LONG_NULL, 100, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, 900, 520, 900, UNPRICED);
        Assert.assertTrue(plan.isResumeFromAnchor());
        assertEofHighBound(plan);

        plan.of(anchors, 50, BEGINNING, 10, 10, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, NO_DURABLE_OUTPUT, NO_CHANGE_MAX_TS, NO_RUNTIME_FRONTIER, UNPRICED);
        Assert.assertFalse(plan.isResumeFromAnchor());
        assertEofHighBound(plan);
    }

    @Test
    public void testLateRowAtExactlyHeadMaxTsIsNotAHeadHit() throws SqlException {
        // The head covers rows up to AND INCLUDING its maxTs while the resume starts
        // strictly above it, so a late row at exactly headMaxTs would be neither
        // covered nor re-read. The strict comparison routes it to the older anchor.
        final TestAnchors anchors = new TestAnchors().add(100, 11).add(200, 12);
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(anchors, 200, BEGINNING, 9, 9, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, NO_DURABLE_OUTPUT, NO_CHANGE_MAX_TS, NO_RUNTIME_FRONTIER, UNPRICED);

        Assert.assertTrue(plan.isResumeFromAnchor());
        Assert.assertEquals(100, plan.getAnchorMaxTs());
        Assert.assertEquals(101, plan.getReplayLowTs());
    }

    @Test
    public void testLocalizedFloorsClampToViewLowerBound() throws SqlException {
        // Neither floor may reach below the view's START FROM boundary: rows under it
        // are not the view's, so reading them would warm the state up with data the
        // view never incorporated and replacing from below it would delete a prefix
        // the view does not own. W pulls L under the boundary here; S wins.
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(new TestAnchors(), 500, 450, 9, 9, Numbers.LONG_NULL, 100, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, 900, NO_CHANGE_MAX_TS, NO_RUNTIME_FRONTIER, UNPRICED);

        Assert.assertTrue(plan.isLocalized());
        Assert.assertEquals(500, plan.getOutputLowTs());
        Assert.assertEquals(450, plan.getReplayLowTs());

        // A boundary above the late row clamps C itself, so both floors land on the
        // boundary and there is nothing left to localize: reading and re-emitting from
        // S IS the whole-history rebuild, so the executor keeps its established
        // replayMinTs-clamped replacement boundary rather than a redundant R.
        plan.of(new TestAnchors(), 500, 520, 9, 9, Numbers.LONG_NULL, 100, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, 900, NO_CHANGE_MAX_TS, NO_RUNTIME_FRONTIER, UNPRICED);
        Assert.assertFalse(plan.isLocalized());
        Assert.assertEquals(520, plan.getOutputLowTs());
        Assert.assertEquals(520, plan.getReplayLowTs());
    }

    @Test
    public void testLocalizedFloorsFollowTheApplyAheadFloor() throws SqlException {
        // Safety, not optimisation. The rebuild materialises the whole pinned snapshot
        // and then advances the watermark past it, so a back-dated row in the range
        // apply raced past the trigger gets exactly one chance to be read. Floors
        // derived from C alone would sit above it and lose it for good; they follow the
        // retire floor, which already carries min(C, applyAheadMinTs).
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(new TestAnchors(), 800, BEGINNING, 7, 10, 600, 100, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, 900, NO_CHANGE_MAX_TS, NO_RUNTIME_FRONTIER, UNPRICED);

        Assert.assertTrue(plan.isApplyAhead());
        Assert.assertTrue(plan.isLocalized());
        Assert.assertEquals(800, plan.getCorrectionTs());
        Assert.assertEquals(600, plan.getRetireLowTs());
        Assert.assertEquals(600, plan.getOutputLowTs());
        Assert.assertEquals(500, plan.getReplayLowTs());
    }

    @Test
    public void testLocalizedFloorsFromRangeDependency() throws SqlException {
        // The motivating case: no anchor sits below the change, so the repair falls to
        // the boundary rebuild - but a 100-unit RANGE look-behind bounds it anyway. The
        // rebuild reads from C - W and re-emits from C, whatever the view's age.
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(new TestAnchors(), 500, BEGINNING, 9, 9, Numbers.LONG_NULL, 100, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, 900, NO_CHANGE_MAX_TS, NO_RUNTIME_FRONTIER, UNPRICED);

        Assert.assertFalse(plan.isResumeFromAnchor());
        Assert.assertTrue(plan.isLocalized());
        Assert.assertEquals(500, plan.getCorrectionTs());
        // R = C: the durable frontier sits above the change, so no non-durable output
        // can lower the floor.
        Assert.assertEquals(500, plan.getOutputLowTs());
        // L = R - W: the state a row at R sees is exactly the rows in [R - W, R].
        Assert.assertEquals(400, plan.getReplayLowTs());
    }

    @Test
    public void testLocalizedFloorsResetOnPlanReuse() throws SqlException {
        // One plan instance per refresh worker. A repair over a view with no RANGE
        // dependency must not inherit the previous repair's floors, or it would skip
        // history it is required to read.
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(new TestAnchors(), 500, BEGINNING, 9, 9, Numbers.LONG_NULL, 100, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, 900, NO_CHANGE_MAX_TS, NO_RUNTIME_FRONTIER, UNPRICED);
        Assert.assertTrue(plan.isLocalized());

        plan.of(new TestAnchors(), 500, BEGINNING, 9, 9, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, NO_DURABLE_OUTPUT, NO_CHANGE_MAX_TS, NO_RUNTIME_FRONTIER, UNPRICED);
        Assert.assertFalse(plan.isLocalized());
        Assert.assertEquals(BEGINNING, plan.getOutputLowTs());
        Assert.assertEquals(BEGINNING, plan.getReplayLowTs());
    }

    @Test
    public void testLocalizedOutputFloorClampsToDurableFrontier() throws SqlException {
        // The change sits ABOVE the live-view table's frontier, so output between the
        // two exists only in runtime state - a discarded in-RAM lead or a rolled-back
        // draft. C alone would strand it: nothing else would ever re-emit it. R drops
        // to the frontier so the replacement re-materialises it.
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(new TestAnchors(), 900, BEGINNING, 9, 9, Numbers.LONG_NULL, 100, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, 500, NO_CHANGE_MAX_TS, NO_RUNTIME_FRONTIER, UNPRICED);

        Assert.assertTrue(plan.isLocalized());
        Assert.assertEquals(900, plan.getCorrectionTs());
        Assert.assertEquals(500, plan.getOutputLowTs());
        Assert.assertEquals(400, plan.getReplayLowTs());
    }

    @Test
    public void testLocalizedRebuildRequiresDataTriggerRangeAndDurableOutput() throws SqlException {
        final LiveViewCheckpointRepairPlan plan = newPlan();

        // A non-DATA / recovery trigger carries no timestamp, so there is no C to
        // derive floors from and the whole view has to be rebuilt.
        plan.of(new TestAnchors(), Numbers.LONG_NULL, BEGINNING, 9, 9, Numbers.LONG_NULL, 100, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, 900, NO_CHANGE_MAX_TS, NO_RUNTIME_FRONTIER, UNPRICED);
        assertUnlocalized(plan);

        // No finite RANGE dependency covers every window function: nothing proves how
        // far back the state at R reaches.
        plan.of(new TestAnchors(), 500, BEGINNING, 9, 9, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, 900, NO_CHANGE_MAX_TS, NO_RUNTIME_FRONTIER, UNPRICED);
        assertUnlocalized(plan);

        // The live-view table holds no durable row, so every row the runtime produced
        // is non-durable and the replacement must start at the view boundary.
        plan.of(new TestAnchors(), 500, BEGINNING, 9, 9, Numbers.LONG_NULL, 100, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, NO_DURABLE_OUTPUT, NO_CHANGE_MAX_TS, NO_RUNTIME_FRONTIER, UNPRICED);
        assertUnlocalized(plan);

        // Apply raced ahead over a range that could not be classified: nothing bounds
        // what changed in it, so no floor may be raised above the view boundary.
        plan.of(new TestAnchors(), 500, BEGINNING, 7, 10, Numbers.LONG_NULL, 100, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, 900, NO_CHANGE_MAX_TS, NO_RUNTIME_FRONTIER, UNPRICED);
        Assert.assertEquals(Numbers.LONG_NULL, plan.getRetireLowTs());
        assertUnlocalized(plan);
    }

    @Test
    public void testLocalizedScanFloorSaturatesAtBottomOfRange() throws SqlException {
        // A width wider than the distance from R to the bottom of the timestamp range
        // must clamp, not wrap: a wrapped floor would sit ABOVE R and the scan would
        // skip the warm-up entirely. The output floor stays localized either way.
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(new TestAnchors(), Long.MIN_VALUE + 10, BEGINNING, 9, 9, Numbers.LONG_NULL, Long.MAX_VALUE, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, Long.MIN_VALUE + 50, NO_CHANGE_MAX_TS, NO_RUNTIME_FRONTIER, UNPRICED);

        Assert.assertTrue(plan.isLocalized());
        Assert.assertEquals(Long.MIN_VALUE + 10, plan.getOutputLowTs());
        Assert.assertEquals(Long.MIN_VALUE, plan.getReplayLowTs());
    }

    @Test
    public void testMaxValueTimestampsStayRepresentable() throws SqlException {
        // Long.MAX_VALUE is real timestamp data. An anchor is always strictly below
        // the change, so anchorMaxTs + 1 cannot overflow even at the top of the
        // range.
        final TestAnchors anchors = new TestAnchors().add(Long.MAX_VALUE - 1, 11);
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(anchors, Long.MAX_VALUE, BEGINNING, 9, 9, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, NO_DURABLE_OUTPUT, NO_CHANGE_MAX_TS, NO_RUNTIME_FRONTIER, UNPRICED);

        Assert.assertTrue(plan.isResumeFromAnchor());
        Assert.assertEquals(Long.MAX_VALUE, plan.getReplayLowTs());
        Assert.assertEquals(Long.MAX_VALUE, plan.getCorrectionTs());
    }

    @Test
    public void testMixedFrameDependenciesDeclineOnAnUnprovenHighBound() throws SqlException {
        final LiveViewCheckpointRepairPlan plan = newPlan();

        // EOF sits above every timestamp, so it is what the union takes when one arm
        // proves no finite bound - and a ROWS function cannot be localized behind it:
        // its frame never expires by time, so a key with no row at or above R keeps
        // state the replay from L never sees. The RANGE arm's own 6_101 is beside the
        // point, because the replacement it would bound re-emits the ROWS function too.
        TestRowsBounds rows = new TestRowsBounds(3_000, HighBoundTag.EOF, Numbers.LONG_NULL);
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, 100, rows, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
        Assert.assertEquals(1, rows.discoveries);
        assertRowsRebuildIsUnlocalized(plan);

        // The same refusal from the other side: the change tops out where
        // changeMaxTs + W leaves the timestamp domain, so the RANGE arm names no bound.
        // Alone it would still localize its floor and read the tail out; beside a ROWS
        // arm it cannot, because the tail is what the ROWS runtime would be promoted from.
        rows = new TestRowsBounds(Long.MAX_VALUE - 300, HighBoundTag.FINITE, Long.MAX_VALUE - 50);
        plan.of(new TestAnchors(), Long.MAX_VALUE - 200, BEGINNING, 9, 9, Numbers.LONG_NULL, 100, rows, NO_ANCHOR, true, Long.MAX_VALUE, Long.MAX_VALUE - 100, Long.MAX_VALUE, UNPRICED);
        Assert.assertEquals(1, rows.discoveries);
        Assert.assertFalse(plan.isLocalized());
        assertEofHighBound(plan);
        Assert.assertEquals(BEGINNING, plan.getOutputLowTs());
        Assert.assertEquals(BEGINNING, plan.getReplayLowTs());

        // And the insert-only proof the ROWS arm needs gates the whole union, not just
        // its own half: a deleting change set leaves the RANGE arm's bounds correct and
        // the ROWS arm's affected key domain unknowable, so nothing runs.
        rows = new TestRowsBounds(3_000, HighBoundTag.FINITE, 7_000);
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, 100, rows, NO_ANCHOR, NOT_INSERT_ONLY, 9_000, 6_000, 9_000, UNPRICED);
        Assert.assertEquals(0, rows.discoveries);
        assertRowsRebuildIsUnlocalized(plan);
    }

    @Test
    public void testMixedFrameDependenciesUnionTheirBounds() throws SqlException {
        // A factory holding both a bounded RANGE and a bounded ROWS window. Each plan
        // bounds the functions of its own kind, and the union takes the earliest L and
        // the latest H: the warm-up then satisfies both frames, and the replacement stops
        // where the later of the two converges.
        //
        // S=1_000, C=5_000, D=9_000 -> R = 5_000. The RANGE arm proves L = R - W = 4_000
        // and H = changeMaxTs + W + 1 = 7_001; the discovery answers L = 3_000 and
        // H = 6_500 for the same floor.
        final TestRowsBounds rows = new TestRowsBounds(3_000, HighBoundTag.FINITE, 6_500);
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, 1_000, rows, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);

        Assert.assertEquals(1, rows.discoveries);
        Assert.assertTrue(plan.isLocalized());
        Assert.assertEquals(3_000, plan.getReplayLowTs());
        Assert.assertEquals(5_000, plan.getOutputLowTs());
        Assert.assertEquals(HighBoundTag.FINITE, plan.getHighBoundTag());
        Assert.assertEquals(7_001, plan.getHighTsExclusive());
        Assert.assertTrue(plan.isRuntimeStatePreserved());

        // Widen the ROWS answer past the RANGE arm's and the union follows it instead:
        // neither arm is preferred, only the outer bound of the two is kept.
        final TestRowsBounds deeperRows = new TestRowsBounds(4_500, HighBoundTag.FINITE, 8_000);
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, 1_000, deeperRows, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
        Assert.assertTrue(plan.isLocalized());
        Assert.assertEquals(4_000, plan.getReplayLowTs());
        Assert.assertEquals(8_000, plan.getHighTsExclusive());
    }

    @Test
    public void testNonDataTriggerRebuildsAndRetiresEverything() throws SqlException {
        // A non-DATA / recovery trigger carries no timestamp: it authorises no
        // deletion, cannot bound which anchors it unsealed, and never searches the
        // ring. Restart restore, metadata drift and WAL-loss re-derive all land here.
        final TestAnchors anchors = new TestAnchors().add(100, 11).add(200, 12);
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(anchors, Numbers.LONG_NULL, BEGINNING, 4, 8, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, NO_DURABLE_OUTPUT, NO_CHANGE_MAX_TS, NO_RUNTIME_FRONTIER, UNPRICED);

        Assert.assertFalse(plan.isResumeFromAnchor());
        Assert.assertEquals(Numbers.LONG_NULL, plan.getCorrectionTs());
        Assert.assertEquals(Numbers.LONG_NULL, plan.getRetireLowTs());
        Assert.assertEquals(8, plan.getCommitSeqTxn());
        Assert.assertEquals(0, anchors.searches);
    }

    @Test
    public void testPlanIsReusableAcrossRepairs() throws SqlException {
        // One plan instance per refresh worker: a second repair must not inherit
        // the first one's anchor.
        final TestAnchors anchors = new TestAnchors().add(100, 11).add(200, 12);
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(anchors, 500, BEGINNING, 9, 9, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, NO_DURABLE_OUTPUT, NO_CHANGE_MAX_TS, NO_RUNTIME_FRONTIER, UNPRICED);
        Assert.assertTrue(plan.isResumeFromAnchor());

        plan.of(anchors, 50, BEGINNING, 10, 10, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, NO_DURABLE_OUTPUT, NO_CHANGE_MAX_TS, NO_RUNTIME_FRONTIER, UNPRICED);
        Assert.assertFalse(plan.isResumeFromAnchor());
        Assert.assertEquals(Numbers.LONG_NULL, plan.getAnchorCheckpointId());
        Assert.assertEquals(Numbers.LONG_NULL, plan.getAnchorMaxTs());
        Assert.assertEquals(50, plan.getCorrectionTs());
    }

    @Test
    public void testReplayLowTsNeverFallsBelowViewLowerBound() throws SqlException {
        // An anchor is only ever written from seeded or drained output, so it sits
        // at or above the boundary. The clamp keeps the property local: no anchor,
        // however it was written, can pull the scan below the boundary.
        final TestAnchors anchors = new TestAnchors().add(100, 11);
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(anchors, 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, NO_DURABLE_OUTPUT, NO_CHANGE_MAX_TS, NO_RUNTIME_FRONTIER, UNPRICED);

        Assert.assertTrue(plan.isResumeFromAnchor());
        Assert.assertEquals(1_000, plan.getReplayLowTs());
    }

    @Test
    public void testRemovedOutputFloorLeavesABoundaryRebuildAsItIs() throws SqlException {
        // A boundary rebuild replaces from the lower of the trigger and the lowest row its
        // replay emits, whatever the base lost below them, so its floor S is never one a
        // removal can sit above.
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, NO_ROWS, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
        Assert.assertFalse(plan.isOutputFloorBelow(Long.MAX_VALUE));

        plan.denyRemovedOutputFloor(1_000);
        Assert.assertFalse(plan.isLocalized());
        Assert.assertFalse(plan.isResumeFromAnchor());
        Assert.assertEquals(LiveViewCheckpointRepairPlan.DENIAL_NO_DEPENDENCY, plan.getDenialReason());
        Assert.assertEquals(1_000, plan.getOutputLowTs());
        Assert.assertEquals(1_000, plan.getReplayLowTs());
    }

    @Test
    public void testRemovedOutputFloorTurnsALocalizedRebuildIntoTheBoundaryRebuild() throws SqlException {
        // The shape the denial exists for: the trigger at 800, a row apply raced past it at
        // 600, so R = 600 sits below the trigger, and L = R - W = 500.
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(new TestAnchors(), 800, BEGINNING, 7, 10, 600, 100, NO_ROWS, NO_ANCHOR, true, 1_000, 850, 1_000, UNPRICED);
        Assert.assertTrue(plan.isLocalized());
        Assert.assertEquals(600, plan.getOutputLowTs());
        Assert.assertEquals(500, plan.getReplayLowTs());
        Assert.assertEquals(951, plan.getHighTsExclusive());
        Assert.assertFalse(plan.isOutputFloorBelow(600));
        Assert.assertTrue(plan.isOutputFloorBelow(601));

        plan.denyRemovedOutputFloor(BEGINNING);
        Assert.assertFalse(plan.isLocalized());
        Assert.assertFalse(plan.isResumeFromAnchor());
        Assert.assertEquals(LiveViewCheckpointRepairPlan.DISPOSITION_BOUNDARY_REBUILD, plan.getDisposition());
        Assert.assertEquals(LiveViewCheckpointRepairPlan.DENIAL_REMOVED_OUTPUT_FLOOR, plan.getDenialReason());
        Assert.assertEquals("boundary rebuild",
                LiveViewCheckpointRepairPlan.dispositionName(plan.getDisposition(), plan.getDenialReason()));
        Assert.assertEquals("removed output floor",
                LiveViewCheckpointRepairPlan.denialReasonName(plan.getDenialReason()));
        Assert.assertEquals(BEGINNING, plan.getOutputLowTs());
        Assert.assertEquals(BEGINNING, plan.getReplayLowTs());
        Assert.assertTrue(plan.isHighBoundEof());
        Assert.assertEquals(Numbers.LONG_NULL, plan.getHighTsExclusive());
        Assert.assertFalse(plan.isRuntimeStatePreserved());
        Assert.assertFalse(plan.isReplayStateKeyComplete());
        Assert.assertFalse(plan.isOutputFloorBelow(Long.MAX_VALUE));
    }

    @Test
    public void testRemovedOutputFloorTurnsAPricedRowsRebuildIntoTheBoundaryRebuild() throws SqlException {
        // A ROWS localization with a priced interval and a proven key domain, so every
        // coordinate the denial has to put back is set. R = 5_000, L = 3_000, H = 7_000.
        final TestRowsBounds rows = new TestRowsBounds(3_000, HighBoundTag.FINITE, 7_000);
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(new TestAnchors().add(2_000, 11), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, rows, NO_ANCHOR, true, 9_000, 6_000, 9_000, new TestScanCost(1_000, 100_000));
        Assert.assertTrue(plan.isLocalized());
        Assert.assertEquals(5_000, plan.getOutputLowTs());
        Assert.assertEquals(4_000, plan.getRebuildScanRows());
        Assert.assertTrue(plan.hasOutputKeyDomain());
        Assert.assertNotNull(plan.getOutputKeyDomain());

        plan.denyRemovedOutputFloor(1_000);
        Assert.assertFalse(plan.isLocalized());
        Assert.assertEquals(LiveViewCheckpointRepairPlan.DENIAL_REMOVED_OUTPUT_FLOOR, plan.getDenialReason());
        Assert.assertEquals(1_000, plan.getOutputLowTs());
        Assert.assertEquals(1_000, plan.getReplayLowTs());
        Assert.assertEquals(HighBoundTag.EOF, plan.getHighBoundTag());
        Assert.assertFalse(plan.hasOutputKeyDomain());
        Assert.assertNull(plan.getOutputKeyDomain());
        Assert.assertEquals(Numbers.LONG_NULL, plan.getRebuildScanRows());
        Assert.assertEquals(Numbers.LONG_NULL, plan.getAnchorCheckpointId());
    }

    @Test
    public void testRemovedOutputFloorTurnsAResumeIntoTheBoundaryRebuild() throws SqlException {
        // A resume from the anchor at 300 reads and replaces from 301, below the trigger at
        // 500.
        final TestAnchors anchors = new TestAnchors().add(100, 11).add(300, 12);
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(anchors, 500, BEGINNING, 9, 9, Numbers.LONG_NULL, 100, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, 900, NO_CHANGE_MAX_TS, NO_RUNTIME_FRONTIER, UNPRICED);
        Assert.assertTrue(plan.isResumeFromAnchor());
        Assert.assertEquals(301, plan.getOutputLowTs());
        Assert.assertFalse(plan.isOutputFloorBelow(301));
        Assert.assertTrue(plan.isOutputFloorBelow(302));

        plan.denyRemovedOutputFloor(BEGINNING);
        Assert.assertFalse(plan.isResumeFromAnchor());
        Assert.assertFalse(plan.isLocalized());
        Assert.assertEquals(LiveViewCheckpointRepairPlan.DISPOSITION_BOUNDARY_REBUILD, plan.getDisposition());
        Assert.assertEquals(LiveViewCheckpointRepairPlan.DENIAL_REMOVED_OUTPUT_FLOOR, plan.getDenialReason());
        Assert.assertEquals(Numbers.LONG_NULL, plan.getAnchorCheckpointId());
        Assert.assertEquals(Numbers.LONG_NULL, plan.getAnchorMaxTs());
        Assert.assertEquals(0, plan.getAnchorLogicalStateBytes());
        Assert.assertEquals(BEGINNING, plan.getOutputLowTs());
        Assert.assertEquals(BEGINNING, plan.getReplayLowTs());
        Assert.assertTrue(plan.isHighBoundEof());
    }

    @Test
    public void testResumeOutputFloorEqualsScanFloorAndNeverLocalizes() throws SqlException {
        // A resume restores the anchor's state instead of warming one up, so every row
        // it reads is a row it emits: L and R coincide. Localization is a property of
        // the boundary rebuild only - the plan must not raise a resume's floors even
        // when the view carries a RANGE dependency, since the anchor already bounds it.
        final TestAnchors anchors = new TestAnchors().add(100, 11).add(300, 12);
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(anchors, 500, BEGINNING, 9, 9, Numbers.LONG_NULL, 100, NO_ROWS, NO_ANCHOR, NOT_INSERT_ONLY, 900, NO_CHANGE_MAX_TS, NO_RUNTIME_FRONTIER, UNPRICED);

        Assert.assertTrue(plan.isResumeFromAnchor());
        Assert.assertFalse(plan.isLocalized());
        Assert.assertEquals(301, plan.getReplayLowTs());
        Assert.assertEquals(301, plan.getOutputLowTs());
    }

    @Test
    public void testRowsDependencyLocalizesFromTheDiscoveredBounds() throws SqlException {
        // S=1_000, C=5_000, D=9_000 -> R = 5_000. The discovery answers L=3_000 and
        // H=7_000 for that floor, and the plan adopts both: the rebuild reads from
        // 3_000, re-emits from 5_000, and stops at 7_000 instead of the tail.
        final TestRowsBounds rows = new TestRowsBounds(3_000, HighBoundTag.FINITE, 7_000);
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, rows, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);

        Assert.assertTrue(plan.isLocalized());
        Assert.assertEquals(3_000, plan.getReplayLowTs());
        Assert.assertEquals(5_000, plan.getOutputLowTs());
        Assert.assertEquals(HighBoundTag.FINITE, plan.getHighBoundTag());
        Assert.assertEquals(7_000, plan.getHighTsExclusive());
        // The scan's inclusive high bound is one below the exclusive convergence
        // boundary, and a finite bound is what puts the pre-repair runtime back.
        Assert.assertEquals(6_999, plan.getScanHighTsInclusive());
        Assert.assertTrue(plan.isRuntimeStatePreserved());
        // The discovery searched from R, over the change interval the plan derived.
        Assert.assertEquals(1, rows.discoveries);
        Assert.assertEquals(1_000, rows.viewLowerBoundTs);
        Assert.assertEquals(5_000, rows.outputLowTs);
        Assert.assertEquals(5_000, rows.changeLowTs);
        Assert.assertEquals(6_000, rows.changeMaxTs);
    }

    @Test
    public void testRowsDependencyPublishesTheKeysItsReplayDescribes() throws SqlException {
        // The other half of what a ROWS localization carries. Its replay reconstructs
        // the keys the discovery warmed up rather than every live key, so the plan
        // hands the publication the set instead of the guarantee: a re-versioned root
        // takes the replay's entry for a key inside it and keeps the old root's for
        // every key outside it.
        final TestRowsBounds rows = new TestRowsBounds(3_000, HighBoundTag.FINITE, 7_000);
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, rows, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);

        Assert.assertFalse(
                "a ROWS replay does not reconstruct every key",
                plan.isReplayStateKeyComplete()
        );
        Assert.assertNotNull(
                "so it must say which keys it does describe",
                plan.getOutputKeyDomain()
        );
        Assert.assertTrue(LiveViewCheckpointTestKeys.contains(plan.getOutputKeyDomain(), new byte[]{1}));
        Assert.assertFalse(LiveViewCheckpointTestKeys.contains(plan.getOutputKeyDomain(), new byte[]{2}));

        // A time-expiring dependency reconstructs every key outright, so the set is
        // neither derived nor needed. The two are read together at the splice gate.
        final LiveViewCheckpointRepairPlan rangePlan = newPlan();
        rangePlan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, 1_000, null, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
        Assert.assertTrue(rangePlan.isLocalized());
        Assert.assertTrue(rangePlan.isReplayStateKeyComplete());
        Assert.assertNull(rangePlan.getOutputKeyDomain());

        // A budget that stopped the forward pass leaves a fragment of the domain, and
        // a fragment would let the publication drop the keys it lost. It also loses
        // the high bound, so this repair does not localize at all - the set is refused
        // on its own terms rather than by that.
        final TestRowsBounds budgeted =
                new TestRowsBounds(3_000, HighBoundTag.EOF, Numbers.LONG_NULL, true);
        final LiveViewCheckpointRepairPlan budgetedPlan = newPlan();
        budgetedPlan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, budgeted, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
        Assert.assertFalse(budgetedPlan.isReplayStateKeyComplete());
        Assert.assertNull(budgetedPlan.getOutputKeyDomain());
    }

    @Test
    public void testRowsDiscoveryDeclinesWithoutAFiniteHighBound() throws SqlException {
        // A ROWS frame holds a key's last Nmax rows however old they are, so a key with
        // no row at or above R keeps state a replay from L never reconstructs. Only a
        // finite H puts the pre-repair runtime state back over the replay's, so an EOF
        // answer declines the whole localization rather than raising the floors alone
        // and promoting a runtime that has lost those keys.
        final TestRowsBounds rows = new TestRowsBounds(3_000, HighBoundTag.EOF, Numbers.LONG_NULL);
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, rows, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);

        Assert.assertEquals(1, rows.discoveries);
        Assert.assertFalse(plan.isResumeFromAnchor());
        Assert.assertFalse(plan.isLocalized());
        Assert.assertEquals(1_000, plan.getOutputLowTs());
        Assert.assertEquals(1_000, plan.getReplayLowTs());
        assertEofHighBound(plan);
    }

    @Test
    public void testRowsDiscoveryRunsOnlyForARepairThatCouldUseItsAnswer() throws SqlException {
        final LiveViewCheckpointRepairPlan plan = newPlan();

        // Not provably insert-only. The discovery reads the affected key domain off the
        // post-change snapshot, so a deletion could have emptied a key out of the change
        // interval - leaving it invisible while its later rows still need repairing.
        TestRowsBounds rows = new TestRowsBounds(3_000, HighBoundTag.FINITE, 7_000);
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, rows, NO_ANCHOR, NOT_INSERT_ONLY, 9_000, 6_000, 9_000, UNPRICED);
        Assert.assertEquals(0, rows.discoveries);
        assertRowsRebuildIsUnlocalized(plan);

        // No change ceiling: nothing says which interval the affected keys are in.
        rows = new TestRowsBounds(3_000, HighBoundTag.FINITE, 7_000);
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, rows, NO_ANCHOR, true, 9_000, NO_CHANGE_MAX_TS, 9_000, UNPRICED);
        Assert.assertEquals(0, rows.discoveries);
        assertRowsRebuildIsUnlocalized(plan);

        // No runtime frontier: the repair cannot put the window state back, so it must
        // not stop short of the tail whatever the data proves.
        rows = new TestRowsBounds(3_000, HighBoundTag.FINITE, 7_000);
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, rows, NO_ANCHOR, true, 9_000, 6_000, NO_RUNTIME_FRONTIER, UNPRICED);
        Assert.assertEquals(0, rows.discoveries);
        assertRowsRebuildIsUnlocalized(plan);

        // The live-view table holds no durable row, so R collapses to S and the rebuild
        // re-emits the whole history whatever L says.
        rows = new TestRowsBounds(3_000, HighBoundTag.FINITE, 7_000);
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, rows, NO_ANCHOR, true, NO_DURABLE_OUTPUT, 6_000, 9_000, UNPRICED);
        Assert.assertEquals(0, rows.discoveries);
        assertRowsRebuildIsUnlocalized(plan);

        // A resume is bounded by its anchor, so the discovery is never consulted.
        rows = new TestRowsBounds(3_000, HighBoundTag.FINITE, 7_000);
        plan.of(new TestAnchors().add(2_000, 11), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, rows, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
        Assert.assertEquals(0, rows.discoveries);
        Assert.assertTrue(plan.isResumeFromAnchor());
        Assert.assertFalse(plan.isLocalized());
    }

    @Test
    public void testRowsHighBoundMustClearTheRuntimeFrontier() throws SqlException {
        // The frontier test is the RANGE path's, unchanged: a bound above where the
        // runtime state stands does not prove the change sits outside the frame that
        // state holds, so the repair reads the tail out and promotes what the replay
        // ends on instead of restoring what it entered with.
        final TestRowsBounds rows = new TestRowsBounds(3_000, HighBoundTag.FINITE, 7_000);
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, rows, NO_ANCHOR, true, 9_000, 6_000, 6_500, UNPRICED);

        Assert.assertEquals(1, rows.discoveries);
        assertRowsRebuildIsUnlocalized(plan);
    }

    @Test
    public void testRowsScanFloorIsClampedIntoTheReplacementRange() throws SqlException {
        final LiveViewCheckpointRepairPlan plan = newPlan();

        // A key that ran out of history pins L to S, which is the answer rather than a
        // give-up: the whole view history has been seen. The rebuild reads it all and
        // still re-emits only [R, H).
        TestRowsBounds rows = new TestRowsBounds(1_000, HighBoundTag.FINITE, 7_000);
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, rows, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
        Assert.assertTrue(plan.isLocalized());
        Assert.assertEquals(1_000, plan.getReplayLowTs());
        Assert.assertEquals(5_000, plan.getOutputLowTs());

        // No key in Q needs warm-up, so the discovery reports R itself: the two floors
        // coincide and the replay emits every row it reads.
        rows = new TestRowsBounds(5_000, HighBoundTag.FINITE, 7_000);
        plan.of(new TestAnchors(), 5_000, 1_000, 9, 9, Numbers.LONG_NULL, NO_RANGE, rows, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);
        Assert.assertTrue(plan.isLocalized());
        Assert.assertEquals(5_000, plan.getReplayLowTs());
        Assert.assertEquals(5_000, plan.getOutputLowTs());
    }

    @Test
    public void testRowsSearchIntervalIsClampedToTheViewBoundary() throws SqlException {
        // Apply raced ahead and its lowest in-view timestamp (400) drops the retire
        // floor below the view's boundary (1_000). R clamps up to the boundary, which
        // leaves nothing to localize - and the change interval the discovery would have
        // searched is clamped the same way, since a row below the boundary is not the
        // view's row and marks no key affected.
        final TestRowsBounds rows = new TestRowsBounds(1_000, HighBoundTag.FINITE, 7_000);
        final LiveViewCheckpointRepairPlan plan = newPlan();
        plan.of(new TestAnchors(), 5_000, 1_000, 7, 9, 400, NO_RANGE, rows, NO_ANCHOR, true, 9_000, 6_000, 9_000, UNPRICED);

        Assert.assertEquals(400, plan.getRetireLowTs());
        Assert.assertEquals(0, rows.discoveries);
        assertRowsRebuildIsUnlocalized(plan);
    }

    @Test
    public void testTriggerCorrectionClampsToStartFrom() throws SqlException {
        // A trigger commit that reaches below the view's boundary at 1_000 corrects the view from
        // the boundary, below the residual's floor at 1_500.
        final LiveViewCheckpointRepairPlan plan = newPlan();
        planResidualAboveStartFrom(plan);

        plan.bindCorrectionToTrigger(500, 1_000);
        Assert.assertEquals(1_000, plan.getCorrectionTs());
        Assert.assertEquals(1_500, plan.getRetireLowTs());
        Assert.assertEquals(1_500, plan.getOutputLowTs());
        Assert.assertEquals(1_400, plan.getReplayLowTs());
        Assert.assertTrue(plan.isLocalized());
    }

    @Test
    public void testTriggerCorrectionKeepsTheResidualFloor() throws SqlException {
        // A residual whose floor at 600 is a row apply raced past the trigger at 800, which an
        // eviction on the same apply may have taken. The residual's floor bounds what the repair
        // re-reads, re-emits and re-versions: R = 600, L = R - W = 500 and H = 850 + W + 1 = 951.
        // What a boundary rebuild may delete below the lowest row it re-emits stays the trigger's.
        final LiveViewCheckpointRepairPlan plan = newPlan();
        planResidualBelowTheTrigger(plan);
        Assert.assertEquals(600, plan.getCorrectionTs());
        Assert.assertEquals(600, plan.getRetireLowTs());

        plan.bindCorrectionToTrigger(800, BEGINNING);
        Assert.assertEquals(800, plan.getCorrectionTs());
        Assert.assertEquals(600, plan.getRetireLowTs());
        Assert.assertEquals(600, plan.getOutputLowTs());
        Assert.assertEquals(500, plan.getReplayLowTs());
        Assert.assertEquals(HighBoundTag.FINITE, plan.getHighBoundTag());
        Assert.assertEquals(951, plan.getHighTsExclusive());
        Assert.assertTrue(plan.isLocalized());
        Assert.assertEquals(LiveViewCheckpointRepairPlan.DISPOSITION_BOUNDARY_REBUILD, plan.getDisposition());
        Assert.assertEquals(LiveViewCheckpointRepairPlan.DENIAL_NONE, plan.getDenialReason());
    }

    @Test
    public void testTriggerCorrectionLowersCBelowTheResidualFloor() throws SqlException {
        // A trigger below the residual's floor, in a closed segment the loop already repaired,
        // corrects the view from the trigger, while the residual keeps its own floor.
        final LiveViewCheckpointRepairPlan plan = newPlan();
        planResidualAboveStartFrom(plan);

        plan.bindCorrectionToTrigger(1_200, 1_000);
        Assert.assertEquals(1_200, plan.getCorrectionTs());
        Assert.assertEquals(1_500, plan.getRetireLowTs());
        Assert.assertEquals(1_500, plan.getOutputLowTs());
        Assert.assertEquals(1_400, plan.getReplayLowTs());
        Assert.assertTrue(plan.isLocalized());
    }

    @Test
    public void testTriggerCorrectionOfANonDataTrigger() throws SqlException {
        // A trigger that carries no timestamp authorises no deletion, whatever the view's boundary.
        final LiveViewCheckpointRepairPlan plan = newPlan();
        planResidualAboveStartFrom(plan);

        plan.bindCorrectionToTrigger(Numbers.LONG_NULL, 1_000);
        Assert.assertEquals(Numbers.LONG_NULL, plan.getCorrectionTs());
        Assert.assertEquals(1_500, plan.getRetireLowTs());
        Assert.assertEquals(1_500, plan.getOutputLowTs());
    }

    @Test
    public void testTriggerCorrectionSurvivesTheRemovedOutputFloorDenial() throws SqlException {
        // The denial turns the localized rebuild into the boundary rebuild, which replaces from the
        // lower of the trigger and the lowest row its replay emits.
        final LiveViewCheckpointRepairPlan plan = newPlan();
        planResidualBelowTheTrigger(plan);
        plan.bindCorrectionToTrigger(800, BEGINNING);

        plan.denyRemovedOutputFloor(BEGINNING);
        Assert.assertEquals(LiveViewCheckpointRepairPlan.DISPOSITION_BOUNDARY_REBUILD, plan.getDisposition());
        Assert.assertEquals(LiveViewCheckpointRepairPlan.DENIAL_REMOVED_OUTPUT_FLOOR, plan.getDenialReason());
        Assert.assertFalse(plan.isLocalized());
        Assert.assertEquals(800, plan.getCorrectionTs());
        Assert.assertEquals(600, plan.getRetireLowTs());
        Assert.assertEquals(BEGINNING, plan.getOutputLowTs());
        Assert.assertEquals(BEGINNING, plan.getReplayLowTs());
    }

    @Test
    public void testTriggerCorrectionTravelsWithACopy() throws SqlException {
        // A parked repair runs on its own copy of the plan.
        final LiveViewCheckpointRepairPlan plan = newPlan();
        planResidualBelowTheTrigger(plan);
        plan.bindCorrectionToTrigger(800, BEGINNING);

        final LiveViewCheckpointRepairPlan copy = newPlan();
        copy.copyFrom(plan);
        Assert.assertEquals(800, copy.getCorrectionTs());
        Assert.assertEquals(600, copy.getRetireLowTs());
        Assert.assertEquals(600, copy.getOutputLowTs());
        Assert.assertEquals(500, copy.getReplayLowTs());
    }

    @Test
    public void testApplyAheadClassificationIsRequiredOnlyWhenItCanChangeThePlan() {
        // No gap: nothing to classify.
        Assert.assertFalse(LiveViewCheckpointRepairPlan.isApplyAheadClassificationRequired(100, 7, 7));
        // Gap with a DATA trigger: the ahead range can lower the retire floor and
        // reject the anchor.
        Assert.assertTrue(LiveViewCheckpointRepairPlan.isApplyAheadClassificationRequired(100, 7, 8));
        // Gap with a non-DATA trigger: the plan already retires everything and
        // rebuilds, so reading the base WAL-E would change nothing.
        Assert.assertFalse(LiveViewCheckpointRepairPlan.isApplyAheadClassificationRequired(Numbers.LONG_NULL, 7, 8));
    }

    /**
     * An anchored rebuild that localized behind an {@code EOF} bound: both floors raised
     * off the view boundary, no finite {@code H}, and the replay's state promoted rather
     * than the pre-repair runtime restored. The floors are what the repair is for - a
     * replacement of the correction depth instead of the view, read from the start of
     * {@code R}'s segment instead of the view's lifetime - so every case states both.
     */
    private static void assertAnchorRebuildIsLocalizedBehindEof(
            LiveViewCheckpointRepairPlan plan,
            long expectedReplayLowTs,
            long expectedOutputLowTs
    ) {
        Assert.assertFalse(plan.isResumeFromAnchor());
        Assert.assertTrue(plan.isLocalized());
        Assert.assertEquals(LiveViewCheckpointRepairPlan.DENIAL_NONE, plan.getDenialReason());
        Assert.assertEquals(expectedReplayLowTs, plan.getReplayLowTs());
        Assert.assertEquals(expectedOutputLowTs, plan.getOutputLowTs());
        assertEofHighBound(plan);
        // An EOF bound promotes what the replay ends on, which is the disposition the
        // segment-reset argument licenses and the one a ROWS frame may not take.
        Assert.assertFalse(plan.isRuntimeStatePreserved());
        // No ROWS arm ran, so the replay describes every key it needs to - which is what
        // lets a later change splice the timeline rather than truncate it.
        Assert.assertTrue(plan.isReplayStateKeyComplete());
    }

    /**
     * An anchored rebuild that declined localization: both floors back at the view
     * boundary and the tail read out, which is what an anchored view's repair did before
     * the segment bounded it.
     */
    private static void assertAnchorRebuildIsUnlocalized(LiveViewCheckpointRepairPlan plan) {
        Assert.assertFalse(plan.isResumeFromAnchor());
        Assert.assertFalse(plan.isLocalized());
        Assert.assertEquals(1_000, plan.getOutputLowTs());
        Assert.assertEquals(1_000, plan.getReplayLowTs());
        assertEofHighBound(plan);
    }

    /**
     * A rebuild that declined localization for exactly {@code expectedReason}, reported
     * both as the code and as the name {@code live_views()} renders. The disposition is
     * asserted alongside it because the two together are the observability contract: a
     * whole-history rebuild is a boundary rebuild, and it always carries a reason.
     */
    private static void assertDenial(LiveViewCheckpointRepairPlan plan, int expectedReason) {
        Assert.assertFalse(plan.isLocalized());
        Assert.assertEquals(expectedReason, plan.getDenialReason());
        Assert.assertNotNull(LiveViewCheckpointRepairPlan.denialReasonName(expectedReason));
        Assert.assertEquals(
                "boundary rebuild",
                LiveViewCheckpointRepairPlan.dispositionName(plan.getDisposition(), plan.getDenialReason())
        );
    }

    private static void assertEofHighBound(LiveViewCheckpointRepairPlan plan) {
        Assert.assertTrue(plan.isHighBoundEof());
        Assert.assertEquals(HighBoundTag.EOF, plan.getHighBoundTag());
        // No timestamp can express the bound, so none is offered as one.
        Assert.assertEquals(Numbers.LONG_NULL, plan.getHighTsExclusive());
        // The bounded forward cursor takes an INCLUSIVE high, and Long.MAX_VALUE as
        // an inclusive bound admits every row - up to one sitting at the very top of
        // the range, which the same value as an exclusive bound would drop. That
        // asymmetry is the whole reason the bound is tagged rather than a long.
        Assert.assertEquals(Long.MAX_VALUE, plan.getScanHighTsInclusive());
    }

    /**
     * A ROWS rebuild that declined localization: both floors back at the view boundary
     * and the tail read out, which is what the repair did before the discovery existed.
     */
    private static void assertRowsRebuildIsUnlocalized(LiveViewCheckpointRepairPlan plan) {
        Assert.assertFalse(plan.isResumeFromAnchor());
        Assert.assertFalse(plan.isLocalized());
        Assert.assertEquals(1_000, plan.getOutputLowTs());
        Assert.assertEquals(1_000, plan.getReplayLowTs());
        assertEofHighBound(plan);
    }

    private static void assertUnlocalized(LiveViewCheckpointRepairPlan plan) {
        Assert.assertFalse(plan.isResumeFromAnchor());
        Assert.assertFalse(plan.isLocalized());
        // Both floors collapse to the view boundary, which is the whole-history
        // rebuild the executor ran before any dependency was derived.
        Assert.assertEquals(BEGINNING, plan.getOutputLowTs());
        Assert.assertEquals(BEGINNING, plan.getReplayLowTs());
    }

    // The anchor arm's dependency floor alone, at a microsecond output floor.
    private static long dependencyFloorOf(LiveViewCheckpointAnchorPlan anchorPlan, String outputFloor, long viewLowerBoundTimestamp) {
        return LiveViewCheckpointRepairPlan.dependencyFloor(
                MicrosTimestampDriver.floor(outputFloor),
                viewLowerBoundTimestamp,
                NO_RANGE,
                anchorPlan
        );
    }

    /**
     * @return the native bytes a fresh plan holds once it has copied {@code plan}
     */
    private static long nativeBytesOfCopy(LiveViewCheckpointRepairPlan plan) {
        final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LIVE_VIEW_IN_MEM);
        try (LiveViewCheckpointRepairPlan copy = new LiveViewCheckpointRepairPlan()) {
            copy.copyFrom(plan);
            Assert.assertEquals(plan.hasOutputKeyDomain(), copy.hasOutputKeyDomain());
            return Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LIVE_VIEW_IN_MEM) - before;
        }
    }

    /**
     * A preclassified residual of a view whose {@code START FROM} boundary is 1_000: floor 1_500,
     * ceiling 1_600, a RANGE look-behind of 100, so R = 1_500 and L = 1_400.
     */
    private static void planResidualAboveStartFrom(LiveViewCheckpointRepairPlan plan) throws SqlException {
        plan.of(new TestAnchors(), 1_500, 1_000, 9, 9, Numbers.LONG_NULL, 100, NO_ROWS, NO_ANCHOR, true, 2_000, 1_600, 2_000, UNPRICED);
        Assert.assertEquals(1_500, plan.getCorrectionTs());
        Assert.assertTrue(plan.isLocalized());
    }

    /**
     * A preclassified residual of a {@code START FROM BEGINNING} view: floor 600, ceiling 850, a
     * RANGE look-behind of 100, and the durable output and the runtime at 1_000.
     */
    private static void planResidualBelowTheTrigger(LiveViewCheckpointRepairPlan plan) throws SqlException {
        plan.of(new TestAnchors(), 600, BEGINNING, 9, 9, Numbers.LONG_NULL, 100, NO_ROWS, NO_ANCHOR, true, 1_000, 850, 1_000, UNPRICED);
    }

    /**
     * A plan the case owns until {@link #tearDown()} closes it.
     */
    private LiveViewCheckpointRepairPlan newPlan() {
        final LiveViewCheckpointRepairPlan plan = new LiveViewCheckpointRepairPlan();
        plans.add(plan);
        return plan;
    }

    /**
     * Sealed anchors in ascending {@code maxTs} order, newest last - the ordering
     * {@link io.questdb.cairo.lv.LiveViewInstance} maintains for the retained
     * checkpoint ring. Counts searches so a test can prove the plan skipped one.
     */
    private static class TestAnchors implements LiveViewCheckpointRepairPlan.AnchorSource {
        private final LongList checkpointIds = new LongList();
        private final LongList maxTimestamps = new LongList();
        private int searches;

        public TestAnchors add(long maxTs, long checkpointId) {
            maxTimestamps.add(maxTs);
            checkpointIds.add(checkpointId);
            return this;
        }

        @Override
        public boolean findAnchorBelow(long ceilTs, @NotNull LiveViewCheckpointTimelineEntry out) {
            searches++;
            for (int i = maxTimestamps.size() - 1; i >= 0; i--) {
                if (maxTimestamps.getQuick(i) < ceilTs) {
                    out.maxTimestamp = maxTimestamps.getQuick(i);
                    out.checkpointId = checkpointIds.getQuick(i);
                    return true;
                }
            }
            return false;
        }
    }

    /**
     * A stand-in for the per-key ROWS discovery: returns bounds the case chose and
     * records what the plan asked it to search for. The discovery's own correctness is
     * pinned over real data elsewhere; what these cases exercise is the plan's half of
     * the contract - when the search runs at all, and what it does with the answer.
     */
    private static class TestRowsBounds implements LiveViewCheckpointRepairPlan.RowsBoundSource {
        private final long dependencyLowTs;
        private final HighBoundTag highBoundTag;
        private final long highTsExclusive;
        private final boolean scanBudgetExceeded;
        private long changeLowTs = Numbers.LONG_NULL;
        private long changeMaxTs = Numbers.LONG_NULL;
        private int discoveries;
        private long outputLowTs = Numbers.LONG_NULL;
        private byte outputKey = 1;
        private int outputKeyCount = 1;
        // Written after each wider key's own four bytes when set, so a case can grow the
        // domain's key bytes without growing its key count.
        private String outputKeyPadding;
        private long viewLowerBoundTs = Numbers.LONG_NULL;

        TestRowsBounds(long dependencyLowTs, HighBoundTag highBoundTag, long highTsExclusive) {
            this(dependencyLowTs, highBoundTag, highTsExclusive, false);
        }

        TestRowsBounds(long dependencyLowTs, HighBoundTag highBoundTag, long highTsExclusive, boolean scanBudgetExceeded) {
            this.dependencyLowTs = dependencyLowTs;
            this.highBoundTag = highBoundTag;
            this.highTsExclusive = highTsExclusive;
            this.scanBudgetExceeded = scanBudgetExceeded;
        }

        @Override
        public void collectRowsOutputKeys(@NotNull LiveViewCheckpointOutputKeyDomain out) {
            out.clear();
            // One synthetic key: what these cases assert is whether a domain reached
            // the plan at all, not which keys are in it.
            out.beginKey().putByte(outputKey);
            out.commitKey();
            // ...unless the case asks for a wider domain, whose other keys are four bytes
            // wide and so never equal the one above.
            for (int i = 1; i < outputKeyCount; i++) {
                final MemoryA sink = out.beginKey();
                sink.putInt(i);
                if (outputKeyPadding != null) {
                    sink.putStr(outputKeyPadding);
                }
                out.commitKey();
            }
        }

        @Override
        public void discoverRowsBounds(long viewLowerBoundTs, long outputLowTs, long changeLowTs, long changeMaxTs) {
            discoveries++;
            this.viewLowerBoundTs = viewLowerBoundTs;
            this.outputLowTs = outputLowTs;
            this.changeLowTs = changeLowTs;
            this.changeMaxTs = changeMaxTs;
        }

        @Override
        public long getRowsDependencyLowTs() {
            return dependencyLowTs;
        }

        @Override
        public HighBoundTag getRowsHighBoundTag() {
            return highBoundTag;
        }

        @Override
        public long getRowsHighTsExclusive() {
            return highTsExclusive;
        }

        @Override
        public boolean isRowsOutputKeyDomainComplete() {
            // The real discovery only leaves Q short when a budget stopped its forward
            // pass, and the cases that set the flag are exactly the budget ones.
            return !scanBudgetExceeded;
        }

        @Override
        public boolean isRowsScanBudgetExceeded() {
            return scanBudgetExceeded;
        }
    }

    /**
     * A base table holding exactly one row per timestamp unit between the two bounds
     * the case chooses, so a candidate interval costs its own width and every number
     * below is readable off the bounds. The real estimate interpolates over partition
     * metadata and is pinned against real data elsewhere; what these cases exercise is
     * what the plan does with the two numbers it gets back.
     */
    private static class TestScanCost implements LiveViewCheckpointRepairPlan.ScanCostSource {
        private final long tableMaxTs;
        private final long tableMinTs;

        TestScanCost(long tableMinTs, long tableMaxTs) {
            this.tableMinTs = tableMinTs;
            this.tableMaxTs = tableMaxTs;
        }

        @Override
        public long estimateScanRows(long lowTs, long highTsInclusive) {
            final long lo = Math.max(lowTs, tableMinTs);
            final long hi = Math.min(highTsInclusive, tableMaxTs);
            return hi < lo ? 0 : hi - lo + 1;
        }
    }
}
