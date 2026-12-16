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

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.Reopenable;
import io.questdb.cairo.lv.LiveViewCheckpointDependency;
import io.questdb.cairo.lv.LiveViewCheckpointDependency.NumericConvergence;
import io.questdb.cairo.lv.LiveViewCheckpointGenerationPin;
import io.questdb.cairo.lv.LiveViewCheckpointLayout;
import io.questdb.cairo.lv.LiveViewCheckpointMetaStore;
import io.questdb.cairo.lv.LiveViewCheckpointRangeRingStateReader;
import io.questdb.cairo.lv.LiveViewCheckpointRepairPlan;
import io.questdb.cairo.lv.LiveViewCheckpointSegmentDirectoryReader;
import io.questdb.cairo.lv.LiveViewEvent;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.lv.LiveViewState;
import io.questdb.cairo.lv.LiveViewStatePageReader;
import io.questdb.cairo.lv.LiveViewStatePageWriter;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.vm.MemoryCARWImpl;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.std.Chars;
import io.questdb.std.DoubleList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Rnd;
import io.questdb.std.str.Path;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;

/**
 * The stddev/variance family over a bounded, partitioned RANGE frame persists each
 * partition's ring through the chunked ring codec: the buffered {@code (timestamp, value)}
 * pairs, oldest first, behind a two-word scalar carrying the exact running
 * {@code (sum, sumSq)} and a frame size carrying the in-frame count. One factory backs all
 * six spellings - {@code stddev}, {@code stddev_samp}, {@code stddev_pop}, {@code variance},
 * {@code var_samp} and {@code var_pop} - so the same codec covers every one of them.
 * <p>
 * {@link #testBoundedRangeFramesDeclareRingCheckpoint()} pins the disposition per function
 * and frame shape. {@link #testBoundedRangeSurvivesRestartAndRepair()} proves the durable
 * ring round-trips: the views restore from the timeline after a restart, share chunk pages
 * across roots, and survive out-of-order corrections, each of which resumes every view from
 * a sealed root, so the repair itself restores the ring. The class declines frame-local
 * state, so no correction takes the localized rebuild, whose warm-up would re-sum the frame
 * and drift from the plain query's running sums past the contract's floating ceiling. {@link
 * #testBoundedRangeRepairResumesOnPrimaryWithoutIsolatedRuntime()} pins that a correction
 * whose influence converges still resumes on the primary runtime rather than copying its
 * state aside, which leaves the in-RAM form to the direct restore case. {@link
 * #testBoundedRangeRestoresExactValuesAcrossRestart()} pins restored values against
 * hand-computed ones, including a ring that restores a pair the frame has not reached yet.
 * {@link #testBoundedRangeContinuesBitExactlyAcrossRestartAndRepair()} proves the carried
 * sums on tick-like prices: after a restart, and after a repair that resumes from a sealed
 * root, the view emits the plain query's exact bits, which a restore that re-summed the ring
 * would not. {@link #testBoundedRangeRestoreCarriesSumsAndRejectsCorruptRing()} pins both
 * restore paths of the production class and every corrupt-ring rejection directly.
 * <p>
 * Checkpoint data segments carry no checksum, so a damaged ring value reaches the restore. The
 * {@code *NonFiniteRingValue*} cases prove that the refusal takes every route that restores a
 * root where a damaged timeline belongs: past the refused roots to an older one, or straight to
 * the rebuild when every root holds the damage.
 * <p>
 * The codec covers a bounded frame start only. The rejection cases pin that every
 * unbounded-start spelling stays out of a live view: the CREATE-time gates refuse the
 * unanchored ones, and the class itself declines the anchored one those gates let through.
 */
public class LiveViewCheckpointStdDevRangeTest extends AbstractLiveViewTest {

    private static final String CLASS_NAME = "StdDevOverPartitionRangeFrameFunction";
    private static final int COMMITS = 6;
    // Commits the primary-runtime case lays down before its correction: enough history above
    // DEEP_SECOND_A that every narrow frame's influence stops short of the head, so the repair
    // would converge, and copy its state aside, if the class claimed frame-local state.
    private static final int PRIMARY_RUNTIME_COMMITS = 9;
    // Where the deep corrections land: above the widest frame's width, so no frame's reach
    // runs down into the views' START FROM floor, and below the restart's head.
    private static final int DEEP_SECOND_A = 217;
    private static final int DEEP_SECOND_B = 233;
    // Wide enough that a partition's ring holds more than twice
    // LiveViewCheckpointRingSeal.MIN_SHARED_CHUNK_ROWS pairs, which is what lets a seal keep
    // the previous root's chunk and reference it instead of re-imaging the ring.
    private static final String FRAME_CURRENT = "PARTITION BY sym ORDER BY ts RANGE BETWEEN '200' SECOND PRECEDING AND CURRENT ROW";
    // EXCLUDE CURRENT ROW folds into a high bound one tick below the current row, so the
    // current pair waits in the ring outside the frame.
    private static final String FRAME_EXCLUDED = "PARTITION BY sym ORDER BY ts RANGE BETWEEN '6' SECOND PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW";
    // Issue #7873's own spelling: the short form of N PRECEDING AND CURRENT ROW.
    private static final String FRAME_ISSUE = "PARTITION BY sym ORDER BY ts RANGE '1' MINUTE PRECEDING";
    // A high bound below the current row: the ring holds pairs the frame has not reached yet.
    private static final String FRAME_LAGGED = "PARTITION BY sym ORDER BY ts RANGE BETWEEN '10' SECOND PRECEDING AND '3' SECOND PRECEDING";
    private static final String[] FUNCTIONS = {"stddev", "stddev_samp", "stddev_pop", "variance", "var_samp", "var_pop"};
    // Rows per key the first commit of the long ring cases puts on the base's first day: enough for a seal to keep the
    // ring's chunks and write only the rows of its own commit. Each of the three commits after it adds a chunk of
    // LONG_RING_TAIL_ROWS rows, so the four roots hold one to four chunks and share each from the root that wrote it on.
    private static final int LONG_RING_HEAD_ROWS = 300;
    private static final String LONG_RING_PROJECTION = "var_samp(px) OVER (PARTITION BY sym ORDER BY ts "
            + "RANGE BETWEEN '2' DAY PRECEDING AND CURRENT ROW) AS v";
    private static final int LONG_RING_TAIL_ROWS = 2;
    private static final String[] NARROW_VIEWS = {"lv_lag", "lv_excl", "lv_issue"};
    // The refusal of a ring value computeNext never buffers.
    private static final String RING_VALUE_REFUSAL = "live view checkpoint stddev RANGE ring value is not finite";
    // The view's rows after all RING_INDEX_COMMITS over RING_VALUE_FRAME, worked out by hand: a frame of two rows has the
    // sample variance (px1 - px0)^2 / 2, and a frame of one row has none.
    private static final String RING_VALUE_ROWS = """
            ts\tsym\tv
            2026-01-01T00:00:00.000000Z\ta\tnull
            2026-01-02T00:00:00.000000Z\ta\tnull
            2026-01-02T01:00:00.000000Z\ta\t4.5
            2026-01-02T02:00:00.000000Z\ta\t18.0
            2026-01-02T03:00:00.000000Z\ta\t4.5
            2026-01-02T04:00:00.000000Z\ta\t18.0
            2026-01-02T05:00:00.000000Z\ta\t40.5
            2026-01-02T06:00:00.000000Z\ta\t72.0
            2026-01-01T00:00:01.000000Z\tb\tnull
            2026-01-02T00:00:01.000000Z\tb\tnull
            2026-01-02T01:00:01.000000Z\tb\t450.0
            2026-01-02T02:00:01.000000Z\tb\t1800.0
            2026-01-02T03:00:01.000000Z\tb\t45000.0
            2026-01-02T04:00:01.000000Z\tb\t36450.0
            2026-01-02T05:00:01.000000Z\tb\t162450.0
            2026-01-02T06:00:01.000000Z\tb\t180000.0
            """;
    // Distinct ascending seconds per key per commit.
    private static final int ROWS_PER_COMMIT = 40;
    // Seconds in the short commit the near-head correction lands in.
    private static final int TAIL_ROWS = 3;
    // Seconds per commit in the bit-exact case.
    private static final int TICK_COMMIT_SECONDS = 60;
    // The current-row frame of the bit-exact case: narrow enough that pairs expire from the
    // first minute on, so the running sums carry the rounding of many adds and drops.
    private static final String TICK_FRAME_CURRENT = "PARTITION BY sym ORDER BY ts RANGE BETWEEN '20' SECOND PRECEDING AND CURRENT ROW";
    // All six spellings over all four frame shapes: frameIncludesCurrentValue (CURRENT ROW and
    // issue #7873's short form) and not (N PRECEDING AND M PRECEDING, EXCLUDE CURRENT ROW).
    private static final String TICK_PROJECTION = "stddev_samp(px) OVER (" + TICK_FRAME_CURRENT + ") AS s0, "
            + "var_pop(px) OVER (" + TICK_FRAME_CURRENT + ") AS s1, "
            + "stddev_pop(px) OVER (" + FRAME_LAGGED + ") AS s2, "
            + "var_samp(px) OVER (" + FRAME_LAGGED + ") AS s3, "
            + "variance(px) OVER (" + FRAME_EXCLUDED + ") AS s4, "
            + "stddev(px) OVER (" + FRAME_ISSUE + ") AS s5";
    private static final String[] VIEWS = {"lv_cur", "lv_lag", "lv_excl", "lv_issue"};

    @After
    public void resetClock() {
        setCurrentMicros(-1);
    }

    @Before
    public void setUpCadence() {
        // One logical root per commit, the densest cadence the view can seal, so the
        // checkpoint timeline a restart or a repair restores from is deep.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        setCurrentMicros(0);
    }

    @Test
    public void testAnchoredUnboundedRangeStaysRejected() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            // EXCLUDE CURRENT ROW keeps the ANCHOR (the anchor validator reads the bounds, not
            // the exclusion) and the folded high bound sends the call to the bounded RANGE class
            // with an unbounded start. The finite-influence gate lets an anchored window through,
            // so the class itself has to decline: its ring codec covers a bounded start only.
            final String frame = "PARTITION BY sym ORDER BY ts "
                    + "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW";
            for (String fn : FUNCTIONS) {
                final LiveViewCheckpointCompiledFunction compiled =
                        LiveViewCheckpointCompiledFunction.compile(engine, sqlExecutionContext, fn + "(px)", frame, true);
                Assert.assertEquals(fn, CLASS_NAME, compiled.className);
                Assert.assertFalse(fn + " over an unbounded start must decline", compiled.supportsCheckpointState);
                Assert.assertFalse(fn + " over an unbounded start must decline", compiled.supportsCheckpointRingState);
                try {
                    execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS "
                            + "SELECT ts, sym, " + fn + "(px) OVER w AS v FROM fx "
                            + "WINDOW w AS (" + frame + " ANCHOR DAILY '00:00')");
                    Assert.fail("an anchored unbounded-start RANGE " + fn + " must be refused at CREATE");
                } catch (SqlException e) {
                    TestUtils.assertContains(
                            e.getFlyweightMessage(),
                            "live view select cannot use window function " + fn
                                    + "(); incremental snapshot is not supported for this function yet"
                    );
                }
            }
        });
    }

    @Test
    public void testBoundedRangeContinuesBitExactlyAcrossRestartAndRepair() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            // Tick-like prices, a one-cent random walk near 65_000 and 3_100: their squares
            // leave rounding residue in sumSq as pairs enter and expire, and the variance
            // formula's cancellation amplifies it. A restore that re-summed the ring instead of
            // taking the carried (sum, sumSq) emits different bits from the plain query here;
            // integer data would hide that, as it sums to the same doubles in every order.
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS SELECT ts, sym, "
                    + TICK_PROJECTION + " FROM fx");
            final String plain = "(SELECT ts, sym, " + TICK_PROJECTION + " FROM fx) ORDER BY sym, ts";
            final String view = "SELECT ts, sym, s0, s1, s2, s3, s4, s5 FROM lv ORDER BY sym, ts";
            final Rnd rnd = new Rnd(42, 4242);
            final double[] prices = {65_000.0, 3_100.0};
            int second = 0;

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                for (int commit = 0; commit < 5; commit++) {
                    commitTicks(job, rnd, prices, second, TICK_COMMIT_SECONDS);
                    second += TICK_COMMIT_SECONDS;
                    if (commit == 0) {
                        driveSeedToCompletion(job, "lv");
                    }
                    driveRefreshToQuiescence(job);
                }
                assertNoRefreshFaults("lv");
                assertViewPrintsLikePlain(view, plain);
            }

            restartCycle();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                for (int commit = 0; commit < 3; commit++) {
                    commitTicks(job, rnd, prices, second, TICK_COMMIT_SECONDS);
                    second += TICK_COMMIT_SECONDS;
                    driveRefreshToQuiescence(job);
                }
                assertRestoredFromTimeline("lv");
                assertNoRefreshFaults("lv");
                // The printed form is the shortest text that round-trips a double, so equal text
                // is equal bits: every row after the restart runs on the carried sums.
                assertViewPrintsLikePlain(view, plain);

                // A short tail, then a late row just above the root sealed below it. The class
                // declines the localized rebuild, so the repair resumes from that root and
                // restores every partition's ring from the timeline before it replays. That root
                // holds the state forward processing reached, so the repaired rows match the
                // plain query bit for bit as well.
                final int tailSecond = second;
                commitTicks(job, rnd, prices, second, TAIL_ROWS);
                second += TAIL_ROWS;
                driveRefreshToQuiescence(job);
                commitOutOfOrderHalfSecond(job, tailSecond, "btc", "65001.37");
                driveRefreshToQuiescence(job);
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(instance);
                Assert.assertEquals(
                        "the late row must resume the view from a sealed root",
                        "resume from anchor",
                        LiveViewCheckpointRepairPlan.dispositionName(
                                instance.getCheckpointRepairLastDisposition(),
                                instance.getCheckpointRepairLastDenialReason()
                        )
                );
                assertNoRefreshFaults("lv");
                assertViewPrintsLikePlain(view, plain);

                // And the in-order path keeps going on the state the repair left behind.
                commitTicks(job, rnd, prices, second, TICK_COMMIT_SECONDS);
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
                assertViewPrintsLikePlain(view, plain);
            }
        });
    }

    @Test
    public void testBoundedRangeFramesDeclareRingCheckpoint() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            final String[] frames = {FRAME_CURRENT, FRAME_LAGGED, FRAME_EXCLUDED, FRAME_ISSUE};
            for (String fn : FUNCTIONS) {
                for (String frame : frames) {
                    assertRingDisposition(fn + "(px)", frame);
                }
                // Outside a live view compile the same class declines: the codec needs the
                // tombstone slot and the key layout copy only a live view compile builds.
                final LiveViewCheckpointCompiledFunction plain =
                        LiveViewCheckpointCompiledFunction.compile(engine, sqlExecutionContext, fn + "(px)", FRAME_CURRENT, false);
                Assert.assertFalse(fn + " outside a live view compile must not claim checkpoint state", plain.supportsCheckpointState);
                Assert.assertFalse(fn + " outside a live view compile must not claim a ring", plain.supportsCheckpointRingState);
            }
        });
    }

    @Test
    public void testBoundedRangeRejectsUnboundedFrameStart() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            for (String fn : FUNCTIONS) {
                // Both spellings compile to the bounded-RANGE class with an unbounded low bound.
                // A trailing high bound reads as a bounded frame, so the finite-influence gate is
                // what turns it away.
                assertUnboundedFrameStartRejected(
                        fn,
                        "RANGE BETWEEN UNBOUNDED PRECEDING AND '3' SECOND PRECEDING",
                        "frame starting at UNBOUNDED PRECEDING"
                );
                // CURRENT ROW folded one tick down by EXCLUDE CURRENT ROW reads as the default
                // frame, so without an ANCHOR the bare-unbounded-window rule refuses it first.
                assertUnboundedFrameStartRejected(
                        fn,
                        "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW",
                        "live view unbounded window must have an ANCHOR clause"
                );
            }
        });
    }

    @Test
    public void testBoundedRangeRejectsUnsupportedPartitionKey() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ux (ts TIMESTAMP, u UUID, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            for (String fn : FUNCTIONS) {
                try {
                    execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS "
                            + "SELECT ts, u, " + fn + "(px) OVER (PARTITION BY u ORDER BY ts "
                            + "RANGE BETWEEN '3' SECOND PRECEDING AND CURRENT ROW) AS v FROM ux");
                    Assert.fail("a UUID partition key must keep " + fn + " out of a live view");
                } catch (SqlException e) {
                    TestUtils.assertContains(
                            e.getFlyweightMessage(),
                            "live view select cannot use window function " + fn
                                    + "(); incremental snapshot is not supported for this function yet"
                    );
                }
            }
        });
    }

    @Test
    public void testBoundedRangeRepairResumesOnPrimaryWithoutIsolatedRuntime() throws Exception {
        // With the isolated repair runtime declined, a localized repair whose influence
        // converges below the frontier replays on the primary runtime after copying every
        // partition's state aside. The narrow frames' influence converges here, but the class
        // declines frame-local state, so the view has no localized plan: the correction resumes
        // from the root below it on the primary runtime instead, restoring the durable ring.
        // assertRepairResumedFromRoot pins that route.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_ISOLATED_RUNTIME_ENABLED, "false");
        assertMemoryLeak(() -> {
            createBase();
            createViews(NARROW_VIEWS);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                for (int commit = 1; commit <= PRIMARY_RUNTIME_COMMITS; commit++) {
                    commitDense(job, commit);
                }
                driveRefreshToQuiescence(job);
                assertViewsMatchRecompute(NARROW_VIEWS);

                commitOutOfOrderHalfSecond(job, DEEP_SECOND_A, "a", "4242");
                driveRefreshToQuiescence(job);
                assertViewsMatchRecompute(NARROW_VIEWS);
                assertRepairResumedFromRoot(NARROW_VIEWS);

                // The forward drain after the repair runs on the state the resume restored, so a
                // ring that lost a pair or a sum shows up here.
                for (int commit = PRIMARY_RUNTIME_COMMITS + 1; commit <= PRIMARY_RUNTIME_COMMITS + 2; commit++) {
                    commitDense(job, commit);
                }
                driveRefreshToQuiescence(job);
                assertViewsMatchRecompute(NARROW_VIEWS);
            }
        });
    }

    @Test
    public void testBoundedRangeRestoreCarriesSumsAndRejectsCorruptRing() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            // A lagged frame, so the ring can legitimately hold a pair the frame has not reached.
            final String sql = "SELECT ts, sym, stddev_samp(px) OVER (" + FRAME_LAGGED + ") AS v FROM fx";
            sqlExecutionContext.setLiveViewCompile(true);
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    RecordCursorFactory factory = select(compiler, sql, sqlExecutionContext);
                    MemoryCARWImpl page = new MemoryCARWImpl(1024, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)
            ) {
                sqlExecutionContext.setLiveViewCompile(false);
                final WindowFunction function = LiveViewCheckpointCompiledFunction.soleWindowFunction(factory, sql);
                Assert.assertEquals(CLASS_NAME, function.getClass().getSimpleName());
                Assert.assertEquals(LiveViewCheckpointRangeRingStateReader.VALUE_KIND_DOUBLE, function.checkpointRingValueKind());
                Assert.assertEquals(1, function.getCheckpointKeyColumnTypes().getColumnCount());
                // A live view compile keys a SYMBOL partition by its resolved string.
                Assert.assertEquals(ColumnType.STRING, function.getCheckpointKeyColumnTypes().getColumnType(0));
                // The partition map opens lazily; the cursor would reopen it.
                Assert.assertTrue(function instanceof Reopenable);
                ((Reopenable) function).reopen();
                function.onCheckpointRestoreBegin();
                final Map map = function.getPartitionMap();
                final LiveViewCheckpointStubDoubleRingSource source = new LiveViewCheckpointStubDoubleRingSource();
                final int initialCapacity = configuration.getSqlWindowInitialRangeBufferSize();

                // Sums no summation over these rows would produce, so a restore that re-summed
                // the ring instead of taking the carried words shows up as different bits. Two
                // in-frame pairs and one the frame has not reached yet: the count comes from the
                // frame size, not from the ring's length.
                final double carriedSum = 42.5;
                final double carriedSumSq = 1_234.25;
                source.of(3, 2, carriedSum, carriedSumSq)
                        .row(1_000_000, 0.1)
                        .row(2_000_000, 0.2)
                        .row(9_000_000, 1_000.0);
                MapValue value = newValue(map, "a");
                function.restoreCheckpointRingState(source, value);
                assertRestoredState(value, carriedSum, carriedSumSq, 2, 3, initialCapacity);

                // The durable form re-freezes to the words and rows it restored from.
                final LiveViewCheckpointCapturingDoubleRingSink ringSink = new LiveViewCheckpointCapturingDoubleRingSink();
                function.freezeCheckpointRingState(ringSink, value);
                ringSink.assertCaptured(source);

                // The in-RAM form carries the same words: (sum, sumSq, count, size), then the
                // pairs. Freeze it, restore it into another partition, and the copy re-freezes
                // to the same durable stream.
                final LiveViewStatePageWriter writer = new LiveViewStatePageWriter();
                final long length = writer.of(page).freeze(function, value);
                Assert.assertEquals(4 * Long.BYTES + 3 * (Long.BYTES + Double.BYTES), length);
                final LiveViewStatePageReader reader = new LiveViewStatePageReader().of(page, writer.getPageStart(), length);
                // The map's value is a flyweight; `value` is not read past this point.
                final MapValue copy = newValue(map, "a-copy");
                Assert.assertEquals(length, function.restoreCheckpointState(reader, 0, copy));
                assertRestoredState(copy, carriedSum, carriedSumSq, 2, 3, initialCapacity);
                ringSink.clear();
                function.freezeCheckpointRingState(ringSink, copy);
                ringSink.assertCaptured(source);

                // An empty frame over a non-empty ring keeps its pair as carried too.
                source.of(1, 0, 0.0, 0.0).row(1_000_000, 5.0);
                value = newValue(map, "b");
                function.restoreCheckpointRingState(source, value);
                assertRestoredState(value, 0.0, 0.0, 0, 1, initialCapacity);

                // A runtime sum can legitimately overflow: a pair of 1e200 squares to +Inf, and
                // expiring it leaves Inf - Inf = NaN in sumSq. The plain query carries the same
                // bits, so restore takes non-finite sums verbatim rather than refusing them.
                source.of(1, 1, 1e200, Double.POSITIVE_INFINITY).row(1_000_000, 1e200);
                value = newValue(map, "inf");
                function.restoreCheckpointRingState(source, value);
                assertRestoredState(value, 1e200, Double.POSITIVE_INFINITY, 1, 1, initialCapacity);
                source.of(0, 0, 0.0, Double.NaN);
                value = newValue(map, "nan");
                function.restoreCheckpointRingState(source, value);
                assertRestoredState(value, 0.0, Double.NaN, 0, 0, initialCapacity);

                // The in-RAM path validates the frame size the same way.
                final long badStart = page.getAppendOffset();
                page.putDouble(1.0);
                page.putDouble(1.0);
                page.putLong(2); // frameSize past the single buffered pair
                page.putLong(1);
                page.putLong(1_000_000);
                page.putDouble(1.0);
                final long badLength = page.getAppendOffset() - badStart;
                try {
                    function.restoreCheckpointState(new LiveViewStatePageReader().of(page, badStart, badLength), 0, newValue(map, "c0"));
                    Assert.fail("expected the in-RAM image's frame size to be rejected");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isCritical());
                    Assert.assertEquals(CairoException.LV_CHECKPOINT_TIMELINE_INVALID, e.getErrno());
                    TestUtils.assertContains(e.getFlyweightMessage(), "live view checkpoint stddev RANGE frame size out of range");
                }

                // The shared reader checks only the frame size's sign; the class refuses a
                // frame that reaches past the ring, and a negative one.
                assertCorruptRingRejected(function, map, "c1", source.of(1, 2, 1.0, 1.0).row(1_000_000, 1.0), "frame size out of range");
                assertCorruptRingRejected(function, map, "c2", source.of(1, -1, 1.0, 1.0).row(1_000_000, 1.0), "frame size out of range");
                // computeNext buffers finite values only, so a non-finite one is a corrupt page.
                assertCorruptRingRejected(function, map, "c3", source.of(1, 1, 1.0, 1.0).row(1_000_000, Double.NaN), "ring value is not finite");
                assertCorruptRingRejected(
                        function, map, "c4", source.of(1, 1, 1.0, 1.0).row(1_000_000, Double.POSITIVE_INFINITY), "ring value is not finite"
                );
                // The replay must deliver exactly the rows the root declares.
                assertCorruptRingRejected(function, map, "c5", source.of(2, 1, 1.0, 1.0).row(1_000_000, 1.0), "ring row count mismatch");
                // A replay longer than the slab sized from the declared row count would write
                // past it.
                source.of(0, 0, 0.0, 0.0);
                for (int i = 0; i <= initialCapacity; i++) {
                    source.row(1_000_000L * (i + 1), 1.0);
                }
                assertCorruptRingRejected(function, map, "c6", source, "ring overflows its slab");
            } finally {
                sqlExecutionContext.setLiveViewCompile(false);
            }
        });
    }

    @Test
    public void testBoundedRangeRestoresExactValuesAcrossRestart() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            // Issue #7873's lv2 spelling of the frame, over stddev_samp.
            execute("CREATE LIVE VIEW lv2 FLUSH EVERY 1s START FROM BEGINNING AS "
                    + "SELECT ts, sym, " + issueProjection() + " FROM fx");
            execute("""
                    CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS
                    SELECT ts, sym,
                           var_pop(px) OVER w1 AS vp,
                           var_samp(px) OVER w1 AS vs,
                           stddev_pop(px) OVER w1 AS sp,
                           variance(px) OVER w1 AS va,
                           var_pop(px) OVER w2 AS vp2,
                           var_samp(px) OVER w2 AS vs2
                    FROM fx
                    WINDOW w1 AS (PARTITION BY sym ORDER BY ts RANGE BETWEEN '2' SECOND PRECEDING AND CURRENT ROW),
                           w2 AS (PARTITION BY sym ORDER BY ts RANGE BETWEEN '3' SECOND PRECEDING AND '1' SECOND PRECEDING)""");

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("""
                        INSERT INTO fx (ts, sym, px, qty) VALUES
                        ('2026-01-01T00:00:00.000000Z', 'a', 1.0, 1.0),
                        ('2026-01-01T00:00:00.000000Z', 'b', 10.0, 1.0),
                        ('2026-01-01T00:00:01.000000Z', 'a', 3.0, 1.0),
                        ('2026-01-01T00:00:01.000000Z', 'b', 14.0, 1.0),
                        ('2026-01-01T00:00:02.000000Z', 'a', null, 1.0),
                        ('2026-01-01T00:00:04.000000Z', 'a', 7.0, 1.0)""");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();
                driveSeedToCompletion(job, "lv");
                driveSeedToCompletion(job, "lv2");
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
                assertQuery("SELECT ts, sym, vp, vs, sp, va, vp2, vs2 FROM lv ORDER BY sym, ts")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                ts\tsym\tvp\tvs\tsp\tva\tvp2\tvs2
                                2026-01-01T00:00:00.000000Z\ta\t0.0\tnull\t0.0\tnull\tnull\tnull
                                2026-01-01T00:00:01.000000Z\ta\t1.0\t2.0\t1.0\t2.0\t0.0\tnull
                                2026-01-01T00:00:02.000000Z\ta\t1.0\t2.0\t1.0\t2.0\t1.0\t2.0
                                2026-01-01T00:00:04.000000Z\ta\t0.0\tnull\t0.0\tnull\t0.0\tnull
                                2026-01-01T00:00:00.000000Z\tb\t0.0\tnull\t0.0\tnull\tnull\tnull
                                2026-01-01T00:00:01.000000Z\tb\t4.0\t8.0\t2.0\t8.0\t0.0\tnull
                                """);
            }

            restartCycle();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // a's w1 ring restores holding 7 (04s), which 05s pairs with 5. a's w2 ring
                // restores holding 3 (01s) in its frame and 7 (04s) waiting outside it: 05s
                // expires the first and admits the second, so a ring that lost the waiting pair
                // reads an empty frame there. b's rings restore holding 10 and 14, which 05s
                // expires in both frames.
                execute("""
                        INSERT INTO fx (ts, sym, px, qty) VALUES
                        ('2026-01-01T00:00:05.000000Z', 'a', 5.0, 1.0),
                        ('2026-01-01T00:00:05.000000Z', 'b', 20.0, 1.0),
                        ('2026-01-01T00:00:07.000000Z', 'a', 9.0, 1.0)""");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();
                driveRefreshToQuiescence(job);
                assertRestoredFromTimeline("lv");
                assertRestoredFromTimeline("lv2");
                assertNoRefreshFaults("lv");
                assertQuery("SELECT ts, sym, vp, vs, sp, va, vp2, vs2 FROM lv ORDER BY sym, ts")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                ts\tsym\tvp\tvs\tsp\tva\tvp2\tvs2
                                2026-01-01T00:00:00.000000Z\ta\t0.0\tnull\t0.0\tnull\tnull\tnull
                                2026-01-01T00:00:01.000000Z\ta\t1.0\t2.0\t1.0\t2.0\t0.0\tnull
                                2026-01-01T00:00:02.000000Z\ta\t1.0\t2.0\t1.0\t2.0\t1.0\t2.0
                                2026-01-01T00:00:04.000000Z\ta\t0.0\tnull\t0.0\tnull\t0.0\tnull
                                2026-01-01T00:00:05.000000Z\ta\t1.0\t2.0\t1.0\t2.0\t0.0\tnull
                                2026-01-01T00:00:07.000000Z\ta\t4.0\t8.0\t2.0\t8.0\t1.0\t2.0
                                2026-01-01T00:00:00.000000Z\tb\t0.0\tnull\t0.0\tnull\tnull\tnull
                                2026-01-01T00:00:01.000000Z\tb\t4.0\t8.0\t2.0\t8.0\t0.0\tnull
                                2026-01-01T00:00:05.000000Z\tb\t0.0\tnull\t0.0\tnull\tnull\tnull
                                """);
                assertViewMatchesRecompute("lv2", issueProjection(), "vol");
            }
        });
    }

    @Test
    public void testBoundedRangeSurvivesRestartAndRepair() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            createViews(VIEWS);

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                for (int commit = 1; commit <= COMMITS; commit++) {
                    commitDense(job, commit);
                }
                driveRefreshToQuiescence(job);
                assertViewsMatchRecompute(VIEWS);
                // The ring codec's point: a seal reuses the pages the previous root wrote for
                // the pairs both rings hold, so some data segment has more than one referrer.
                assertSomeSegmentShared("lv_cur");
            }

            // A restart rebuilds each view's runtime RANGE state from the timeline through
            // restoreCheckpointRingState, so a following refresh that matches a fresh recompute
            // proves the ring round-tripped.
            restartCycle();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                for (int commit = COMMITS + 1; commit <= COMMITS + 3; commit++) {
                    commitDense(job, commit);
                }
                driveRefreshToQuiescence(job);
                for (String view : VIEWS) {
                    assertRestoredFromTimeline(view);
                }
                assertViewsMatchRecompute(VIEWS);

                // Out-of-order rows deep in history at fresh sub-second timestamps (no
                // designated-timestamp tie with an existing row) force the repair path. The
                // second one is a NULL, which the ring never stores.
                commitOutOfOrderHalfSecond(job, DEEP_SECOND_A, "a", "4242");
                driveRefreshToQuiescence(job);
                assertViewsMatchRecompute(VIEWS);
                assertRepairResumedFromRoot(VIEWS);

                commitOutOfOrderHalfSecond(job, DEEP_SECOND_B, "b", "null");
                driveRefreshToQuiescence(job);
                assertViewsMatchRecompute(VIEWS);
                assertRepairResumedFromRoot(VIEWS);

                // A short tail, then a correction just above the root sealed below it, which the
                // repair resumes from, restoring every partition's ring from the timeline before
                // it replays.
                final int tailSecond = (COMMITS + 3) * ROWS_PER_COMMIT;
                commitSeconds(job, tailSecond, TAIL_ROWS);
                driveRefreshToQuiescence(job);
                commitOutOfOrderHalfSecond(job, tailSecond, "a", "77");
                driveRefreshToQuiescence(job);
                assertViewsMatchRecompute(VIEWS);
                for (String view : VIEWS) {
                    final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance(view);
                    Assert.assertNotNull(view, instance);
                    Assert.assertEquals(
                            view + " must resume from a sealed root",
                            "resume from anchor",
                            LiveViewCheckpointRepairPlan.dispositionName(
                                    instance.getCheckpointRepairLastDisposition(),
                                    instance.getCheckpointRepairLastDenialReason()
                            )
                    );
                }

                // And the in-order path keeps going on the state the repairs left behind.
                commitSeconds(job, tailSecond + TAIL_ROWS, ROWS_PER_COMMIT);
                driveRefreshToQuiescence(job);
                assertViewsMatchRecompute(VIEWS);
            }
        });
    }

    @Test
    public void testMidDrainFailureRestoresPastNonFiniteRingValue() throws Exception {
        // A running view restores its runtime through a route of its own, which reads the refusal for itself.
        final LiveViewMidDrainFault fault = new LiveViewMidDrainFault("ts", "px", "sym");
        assertMemoryLeak(fault.facade(), () -> {
            createTwinnedView("var_samp(px)", RING_VALUE_FRAME);
            fault.of(engine.verifyTableName("fx").getDirName());
            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            try (
                    LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1);
                    LiveViewEventRecorder events = new LiveViewEventRecorder()
            ) {
                for (int i = 0; i < 4; i++) {
                    commitToBaseAndTwin(job, RING_INDEX_COMMITS[i]);
                }
                execute("ALTER TABLE fx DROP PARTITION LIST '2026-01-01'");
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
                Assert.assertEquals("one root per commit", 4, checkpointTimelineIds(instance).size());
                damageRingValueOfA(instance, 0, 1.0);

                // The first commit drains on a turn of its own. The next two coalesce behind it into one turn, which
                // feeds the first of them and fails at the second.
                setCurrentMicros(instance.getLastFlushTimeUs());
                events.start();
                for (int i = 4; i < 7; i++) {
                    execute("INSERT INTO fx (ts, sym, px, qty) VALUES " + RING_INDEX_COMMITS[i]);
                    execute("INSERT INTO twin (ts, sym, px, qty) VALUES " + RING_INDEX_COMMITS[i]);
                    if (i == 4) {
                        drainWalQueue();
                    }
                }
                drainWalQueue();
                fault.arm(2);
                drainJob(job);
                Assert.assertTrue("the drain must have failed between its commits", fault.hasFired());
                driveRefreshToQuiescence(job);

                events.assertLogged(LiveViewEvent.CORRUPT_ROOTS_RESTORE_FALLBACK);
                events.assertLogged(LiveViewEvent.CORRUPT_ROOTS_RECONSTRUCTED);
                events.assertLogged(LiveViewEvent.RUNTIME_RESTORED, "[view=lv, cause=mid-drain refresh failure, ");
                events.assertNotLogged(LiveViewEvent.REBUILD_REFUSED);
                Assert.assertEquals(1, instance.getCheckpointRuntimeRestores());
                Assert.assertEquals("only the injected fault", 1, instance.getRefreshFaultCount());
                Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
                assertViewPrintsLikePlain(
                        "SELECT ts, sym, v FROM lv ORDER BY sym, ts",
                        "(SELECT ts, sym, var_samp(px) OVER (" + RING_VALUE_FRAME + ") AS v FROM twin) ORDER BY sym, ts"
                );

                commitToBaseAndTwin(job, RING_INDEX_COMMITS[7]);
                Assert.assertEquals("only the injected fault", 1, instance.getRefreshFaultCount());
                Assert.assertFalse(instance.isCheckpointRecoveryBlocked());
                assertQuery("SELECT ts, sym, v FROM lv ORDER BY sym, ts").noLeakCheck().expectSize().returns(RING_VALUE_ROWS);
            }
        });
    }

    @Test
    public void testNonFiniteRingValueFallsBackToPredecessorRoot() throws Exception {
        // The newest ring of 'a' holds the px of 01:00 and 02:00. Word 0 is the older one.
        assertCorruptStateWordFallsBackToPredecessorRoot(
                "var_samp(px)",
                RING_VALUE_FRAME,
                ringValuePage(0),
                0,
                Double.doubleToRawLongBits(1.0),
                Double.doubleToRawLongBits(Double.NaN),
                RING_VALUE_ROWS
        );
    }

    @Test
    public void testNonFiniteRingValueInEveryRootRebuildsFromAppliedBase() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = new Rnd(42, 4242);
            // Every root holds the ring's oldest chunk.
            createLongRingViewAndDamage(rnd, 0, false);
            try (LiveViewEventRecorder events = new LiveViewEventRecorder()) {
                events.start();
                restartLiveViewsAndRecover();
                events.assertLogged(LiveViewEvent.TIMELINE_RESTORE_FAILED, "newestRefusal=" + RING_VALUE_REFUSAL);
                events.assertLogged(LiveViewEvent.RESTART_REBUILD);
                events.assertNotLogged(LiveViewEvent.CORRUPT_ROOTS_RESTORE_FALLBACK, LiveViewEvent.REBUILD_REFUSED);
            }
            assertRebuiltFromAppliedBase("lv");
            assertViewIsRefreshing();
            assertLongRingRows();
            commitToLongRingAcrossCleanRestart(rnd);
        });
    }

    @Test
    public void testNonFiniteRingValueInEveryRootStopsViewOverLossyBase() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = new Rnd(42, 4242);
            createLongRingViewAndDamage(rnd, 0, true);
            try (LiveViewEventRecorder events = new LiveViewEventRecorder()) {
                events.start();
                restartLiveViewsAndRecover();
                events.assertLogged(LiveViewEvent.TIMELINE_RESTORE_FAILED, "newestRefusal=" + RING_VALUE_REFUSAL);
                events.assertLogged(LiveViewEvent.REBUILD_REFUSED, "[view=lv, cause=timeline restore failed, ");
                events.assertNotLogged(LiveViewEvent.CORRUPT_ROOTS_RESTORE_FALLBACK, LiveViewEvent.REBUILD_REFUSED_RESTORE_RETRYING);
            }
            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            // No retry can mend the timeline, so the refused rebuild stops the view at once.
            assertNoRefreshFaults("lv");
            Assert.assertTrue("the refused rebuild must stop the view", instance.isCheckpointRecoveryBlocked());
            Assert.assertFalse("a stopped view stays valid", instance.isInvalid());
            assertLongRingRows();
            // The base alone gets the next commit: the stopped view keeps the rows it had.
            execute("INSERT INTO fx (ts, sym, px, qty) VALUES " + longRingRows(rnd, "2026-01-02T05", LONG_RING_TAIL_ROWS, null));
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
            }
            assertLongRingRows();
        });
    }

    @Test
    public void testNonFiniteRingValueSharedByRootsFallsBackPastThem() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = new Rnd(42, 4242);
            // The second commit wrote chunk 1, so every root but the oldest holds it.
            createLongRingViewAndDamage(rnd, 1, true);
            try (LiveViewEventRecorder events = new LiveViewEventRecorder()) {
                events.start();
                restartLiveViewsAndRecover();
                events.assertOnlyOnce(LiveViewEvent.CORRUPT_ROOTS_RESTORE_FALLBACK);
                events.assertLogged(LiveViewEvent.CORRUPT_ROOTS_RECONSTRUCTED, ", roots=3,");
                events.assertNotLogged(LiveViewEvent.RESTART_REBUILD, LiveViewEvent.REBUILD_REFUSED);
            }
            assertRestoredFromTimeline("lv");
            assertViewIsRefreshing();
            assertLongRingRows();
            commitToLongRingAcrossCleanRestart(rnd);
        });
    }

    @Test
    public void testSeedOverNonFiniteRingValueResweepsWithoutRetry() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            for (String commit : RING_INDEX_COMMITS) {
                execute("INSERT INTO fx (ts, sym, px, qty) VALUES " + commit);
            }
            drainWalQueue();
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS SELECT ts, sym, var_samp(px) OVER ("
                    + RING_VALUE_FRAME + ") AS v FROM fx");
            final LiveViewInstance seeding = engine.getLiveViewRegistry().getViewInstance("lv");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // A turn sweeps one row and seals a root. The seventh sweeps the row of 'a' at 02:00.
                for (int turn = 0; turn < 7; turn++) {
                    job.run();
                    drainWalQueue();
                }
            }
            Assert.assertEquals(LiveViewState.SEED_STATE_SEEDING, seeding.getStateReader().getSeedState());
            Assert.assertEquals(7, seeding.getSeedCheckpointDataOffset());
            damageRingValueOfA(seeding, 0, 1.0);

            engine.getLiveViewRegistry().clear();
            engine.buildViewGraphs();
            try (
                    LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1);
                    LiveViewEventRecorder events = new LiveViewEventRecorder()
            ) {
                events.start();
                driveSeedToCompletion(job, "lv");
                driveRefreshToQuiescence(job);
                events.assertOnlyOnce(LiveViewEvent.SEED_CHECKPOINT_RESTORE_FAILED);
                events.assertLogged(LiveViewEvent.SEED_CHECKPOINT_RESTORE_FAILED, RING_VALUE_REFUSAL);
                events.assertNotLogged(LiveViewEvent.SEED_CHECKPOINT_RESTORE_RETRYING);
            }
            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertEquals(LiveViewState.SEED_STATE_ACTIVE, instance.getStateReader().getSeedState());
            assertViewIsRefreshing();
            assertQuery("SELECT ts, sym, v FROM lv ORDER BY sym, ts").noLeakCheck().expectSize().returns(RING_VALUE_ROWS);
        });
    }

    private static void assertCorruptRingRejected(
            WindowFunction function,
            Map map,
            String key,
            LiveViewCheckpointStubDoubleRingSource source,
            String expectedMessage
    ) {
        final MapValue value = newValue(map, key);
        try {
            function.restoreCheckpointRingState(source, value);
            Assert.fail("expected a corrupt-ring reject: " + expectedMessage);
        } catch (CairoException e) {
            Assert.assertTrue(e.isCritical());
            // The errno a timeline restore falls back to an older root on.
            Assert.assertEquals(CairoException.LV_CHECKPOINT_TIMELINE_INVALID, e.getErrno());
            TestUtils.assertContains(e.getFlyweightMessage(), "live view checkpoint stddev RANGE " + expectedMessage);
        }
    }

    private static void assertRestoredState(
            MapValue value,
            double sum,
            double sumSq,
            long frameSize,
            long size,
            int initialCapacity
    ) {
        // Raw bits: the sums come back verbatim, a NaN included.
        Assert.assertEquals(Double.doubleToRawLongBits(sum), Double.doubleToRawLongBits(value.getDouble(0)));
        Assert.assertEquals(Double.doubleToRawLongBits(sumSq), Double.doubleToRawLongBits(value.getDouble(1)));
        Assert.assertEquals(frameSize, value.getLong(2));
        Assert.assertEquals(size, value.getLong(4));
        Assert.assertEquals(WindowFunction.restoredRingCapacity(size, initialCapacity), value.getLong(5));
        // Rebased to index 0.
        Assert.assertEquals(0, value.getLong(6));
        // Tombstone clear.
        Assert.assertEquals(0, value.getByte(7));
    }

    private static Path checkpointsDir(LiveViewInstance instance) {
        return new Path().of(configuration.getDbRoot())
                .concat(instance.getLiveViewToken())
                .concat(LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME);
    }

    // Sets the oldest value of a chunk of the ring 'a' has in the newest root to NaN, the way silent storage corruption
    // could, after checking that it holds `expected`.
    private static void damageRingValueOfA(LiveViewInstance instance, int chunk, double expected) throws IOException {
        final long oldBits = overwriteCheckpointStateWord(
                instance, Long.MAX_VALUE, 0, "a", ringValuePage(chunk), 0, Double.doubleToRawLongBits(Double.NaN));
        Assert.assertEquals(Double.doubleToRawLongBits(expected), oldBits);
    }

    private static String frameOf(String view) {
        return switch (view) {
            case "lv_cur" -> FRAME_CURRENT;
            case "lv_lag" -> FRAME_LAGGED;
            case "lv_excl" -> FRAME_EXCLUDED;
            default -> throw new AssertionError("no frame for view " + view);
        };
    }

    // Issue #7873's lv2 frame over a single stddev_samp column.
    private static String issueProjection() {
        return "stddev_samp(px) OVER (" + FRAME_ISSUE + ") AS vol";
    }

    // `rows` ascending seconds from the start of `hour`, each with a row of 'a' and, half a second later, one of 'b'.
    // Random prices keep the value pages raw, and make the running sums carry rounding. Adds the prices of 'a' to
    // `pricesOfA`, when there is one.
    private static String longRingRows(Rnd rnd, String hour, int rows, DoubleList pricesOfA) {
        final StringBuilder sb = new StringBuilder();
        for (int i = 0; i < rows; i++) {
            final String at = String.format("%s:%02d:%02d", hour, i / 60, i % 60);
            final double priceOfA = rnd.nextDouble() * 100;
            if (pricesOfA != null) {
                pricesOfA.add(priceOfA);
            }
            sb.append(i > 0 ? ", ('" : "('").append(at).append(".000000Z', 'a', ").append(priceOfA).append(", 1.0), ('")
                    .append(at).append(".500000Z', 'b', ").append(rnd.nextDouble() * 100).append(", 1.0)");
        }
        return sb.toString();
    }

    private static MapValue newValue(Map map, String key) {
        final MapKey mapKey = map.withKey();
        mapKey.putStr(key);
        return mapKey.createValue();
    }

    private static String projection(String frame) {
        final StringBuilder sb = new StringBuilder();
        for (int i = 0; i < FUNCTIONS.length; i++) {
            if (i > 0) {
                sb.append(", ");
            }
            sb.append(FUNCTIONS[i]).append("(px) OVER (").append(frame).append(") AS f").append(i);
        }
        return sb.toString();
    }

    private static String projectionColumns() {
        final StringBuilder sb = new StringBuilder();
        for (int i = 0; i < FUNCTIONS.length; i++) {
            if (i > 0) {
                sb.append(", ");
            }
            sb.append('f').append(i);
        }
        return sb.toString();
    }

    private static String timestamp(int second) {
        return String.format(
                "2026-01-%02dT%02d:%02d:%02d.000000Z",
                1 + second / 86_400,
                (second % 86_400) / 3600,
                (second % 3600) / 60,
                second % 60
        );
    }

    private void assertLongRingRows() throws Exception {
        assertViewPrintsLikePlain(
                "SELECT ts, sym, v FROM lv ORDER BY sym, ts",
                "(SELECT ts, sym, " + LONG_RING_PROJECTION + " FROM twin) ORDER BY sym, ts"
        );
    }

    private void assertRepairResumedFromRoot(String[] views) {
        for (String view : views) {
            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance(view);
            Assert.assertNotNull(view, instance);
            // The function declines frame-local state, so the view has no RANGE repair plan and
            // the correction cannot take the localized rebuild, whose warm-up would re-sum the
            // frame. It resumes from the sealed root below the change instead, restoring the
            // durable ring and the sums it carries.
            Assert.assertEquals(view, LiveViewInstance.REPAIR_PLAN_NONE, instance.getCheckpointRepairDependencyPlans());
            final int denial = instance.getCheckpointRepairLastDenialReason();
            Assert.assertEquals(
                    view + " must lose the localized plan to the declined frame-local claim",
                    "incomplete dependency",
                    LiveViewCheckpointRepairPlan.denialReasonName(denial)
            );
            Assert.assertEquals(
                    view + " must resume from a sealed root",
                    "resume from anchor",
                    LiveViewCheckpointRepairPlan.dispositionName(instance.getCheckpointRepairLastDisposition(), denial)
            );
        }
    }

    private void assertRingDisposition(String fn, String frame) throws Exception {
        final String label = fn + " OVER (" + frame + ")";
        final LiveViewCheckpointCompiledFunction compiled =
                LiveViewCheckpointCompiledFunction.compile(engine, sqlExecutionContext, fn, frame, true);
        Assert.assertEquals(label, CLASS_NAME, compiled.className);
        Assert.assertTrue(label + " must support checkpoint state", compiled.supportsCheckpointState);
        Assert.assertTrue(label + " must persist through the chunked ring codec", compiled.supportsCheckpointRingState);
        Assert.assertEquals(label + " carries (sum, sumSq) as a two-word scalar", 2, compiled.ringScalarWords);
        // A ring-shaped function never declares a fixed image width.
        Assert.assertEquals(label, -1, compiled.fixedStateLength);
        // A warm-up from the frame's lower edge would re-sum the running sums, and the
        // formula's cancellation would carry the difference past the floating ceiling, so the
        // class declines the frame-local claim and every repair it takes is exact.
        Assert.assertFalse(label + " must decline frame-local state", compiled.hasFrameLocalCheckpointState);
        final LiveViewCheckpointDependency dependency = compiled.dependency;
        Assert.assertNotNull(label, dependency);
        Assert.assertTrue(label, dependency.isFiniteRange());
        Assert.assertFalse(label, dependency.hasFrameLocalState());
        Assert.assertEquals(label, NumericConvergence.EXACT, dependency.getNumericConvergence());
    }

    private void assertSomeSegmentShared(String viewName) {
        final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance(viewName);
        Assert.assertNotNull(viewName, instance);
        try (
                LiveViewCheckpointMetaStore store = openStore(instance);
                LiveViewCheckpointGenerationPin pin = store.pin();
                LiveViewCheckpointSegmentDirectoryReader directory =
                        new LiveViewCheckpointSegmentDirectoryReader(configuration);
                Path checkpointsDir = checkpointsDir(instance)
        ) {
            directory.of(checkpointsDir, pin.getSegmentDirectoryRootRef());
            final int[] sharedSegments = {0};
            directory.iterateAll(entry -> {
                if (entry.referenceCount > 1) {
                    sharedSegments[0]++;
                }
            });
            Assert.assertTrue(
                    viewName + ": no data segment is referenced by more than one root",
                    sharedSegments[0] > 0
            );
        }
    }

    private void assertUnboundedFrameStartRejected(String fn, String frame, String expectedMessage) throws Exception {
        try {
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS "
                    + "SELECT ts, sym, " + fn + "(px) OVER (PARTITION BY sym ORDER BY ts " + frame + ") AS v FROM fx");
            Assert.fail("expected an unbounded-frame-start reject for " + fn + " over " + frame);
        } catch (SqlException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), expectedMessage);
            if (expectedMessage.startsWith("frame starting")) {
                Assert.assertTrue(
                        "the reject must name " + fn + " [msg=" + e.getFlyweightMessage() + ']',
                        Chars.contains(e.getFlyweightMessage(), "cannot use " + fn + "()")
                );
            }
        }
    }

    private void assertViewMatchesRecompute(String viewName, String projection, String columns) throws Exception {
        TestUtils.assertSqlCursors(
                engine,
                sqlExecutionContext,
                "(SELECT ts, sym, " + projection + " FROM fx) ORDER BY 2, 1",
                "(SELECT ts, sym, " + columns + " FROM " + viewName + ") ORDER BY 2, 1",
                LOG,
                true
        );
        assertNoRefreshFaults(viewName);
    }

    private void assertViewsMatchRecompute(String[] views) throws Exception {
        for (String view : views) {
            if ("lv_issue".equals(view)) {
                assertViewMatchesRecompute(view, issueProjection(), "vol");
            } else {
                assertViewMatchesRecompute(view, projection(frameOf(view)), projectionColumns());
            }
        }
    }

    // Commits ROWS_PER_COMMIT ascending seconds and gives the refresh job a turn. Each second
    // carries a row for 'a' and 'b'; every fifteenth carries one for a NULL key too, so that
    // partition's narrow frames empty out between rows and its rings seal with nothing in
    // them. Scattered NULL values, plus a run of them for 'b' wider than the one-minute frame,
    // keep NULLs out of the ring and drive the finite count to zero across a seal. Values are
    // integers whose squares sum well under 2^53, so sum and sumSq stay exact in double
    // whatever order a frame adds and drops pairs.
    private void commitDense(LiveViewRefreshJob job, int commit) throws Exception {
        commitSeconds(job, (commit - 1) * ROWS_PER_COMMIT, ROWS_PER_COMMIT);
    }

    // Commits `count` ascending seconds from `firstSecond`; see commitDense for the data.
    private void commitSeconds(LiveViewRefreshJob job, int firstSecond, int count) throws Exception {
        setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
        final StringBuilder sql = new StringBuilder("INSERT INTO fx (ts, sym, px, qty) VALUES ");
        for (int i = 0; i < count; i++) {
            if (i > 0) {
                sql.append(", ");
            }
            final int second = firstSecond + i;
            final String ts = timestamp(second);
            final String valueA = second % 7 == 0 ? "null" : Integer.toString(second);
            final String valueB = second % 5 == 0 || (second >= 100 && second < 170)
                    ? "null"
                    : Integer.toString(second + 1_000);
            sql.append("('").append(ts).append("', 'a', ").append(valueA).append(", 1.0), ")
                    .append("('").append(ts).append("', 'b', ").append(valueB).append(", 1.0)");
            if (second % 15 == 0) {
                final String valueN = second % 45 == 0 ? "null" : Integer.toString(2 * second);
                sql.append(", ('").append(ts).append("', null, ").append(valueN).append(", 1.0)");
            }
        }
        execute(sql.toString());
        drainWalQueue();
        drainJob(job);
        drainWalQueue();
    }

    // Commits one out-of-order row half a second past an in-order timestamp - a fresh
    // designated timestamp, so it ties with no existing row and the recompute ordering stays
    // deterministic - and, given a job, gives it a turn.
    private void commitOutOfOrderHalfSecond(LiveViewRefreshJob job, int second, String sym, String value) throws Exception {
        setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
        final String ts = timestamp(second).replace(".000000Z", ".500000Z");
        execute("INSERT INTO fx (ts, sym, px, qty) VALUES ('" + ts + "', '" + sym + "', " + value + ", 1.0)");
        drainWalQueue();
        if (job != null) {
            drainJob(job);
            drainWalQueue();
        }
    }

    // Commits `count` ascending seconds from `firstSecond` of tick-like prices for 'btc' and
    // 'eth' and gives the refresh job a turn. Each price walks in one-cent steps from where
    // `prices` left it, so no value is an integer. Every eleventh 'btc' and thirteenth 'eth'
    // second is a NULL, which the ring never stores.
    private void commitTicks(LiveViewRefreshJob job, Rnd rnd, double[] prices, int firstSecond, int count) throws Exception {
        setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
        final StringBuilder sql = new StringBuilder("INSERT INTO fx (ts, sym, px, qty) VALUES ");
        for (int i = 0; i < count; i++) {
            final int second = firstSecond + i;
            final String ts = timestamp(second);
            for (int s = 0; s < 2; s++) {
                prices[s] += (rnd.nextInt(201) - 100) * 0.01;
                final boolean isNull = s == 0 ? second % 11 == 5 : second % 13 == 7;
                if (i > 0 || s > 0) {
                    sql.append(", ");
                }
                sql.append("('").append(ts).append("', '").append(s == 0 ? "btc" : "eth").append("', ")
                        .append(isNull ? "null" : Double.toString(prices[s])).append(", 1.0)");
            }
        }
        execute(sql.toString());
        drainWalQueue();
        drainJob(job);
        drainWalQueue();
    }

    // One commit, a restart that has nothing left to fall back from or rebuild, and one more commit.
    private void commitToLongRingAcrossCleanRestart(Rnd rnd) throws Exception {
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            commitToBaseAndTwin(job, longRingRows(rnd, "2026-01-02T05", LONG_RING_TAIL_ROWS, null));
        }
        assertViewIsRefreshing();
        assertLongRingRows();

        try (LiveViewEventRecorder events = new LiveViewEventRecorder()) {
            events.start();
            restartLiveViewsAndRecover();
            events.assertNotLogged(LiveViewEvent.CORRUPT_ROOTS_RESTORE_FALLBACK, LiveViewEvent.RESTART_REBUILD);
        }
        assertRestoredFromTimeline("lv");
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            commitToBaseAndTwin(job, longRingRows(rnd, "2026-01-02T06", LONG_RING_TAIL_ROWS, null));
        }
        assertViewIsRefreshing();
        assertLongRingRows();
    }

    private void createBase() throws Exception {
        execute("CREATE TABLE fx (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
    }

    // Seals four roots over one long ring per key, then damages the oldest value of a chunk of the ring of 'a'. When
    // `isBaseLossy`, the base has lost the day that holds the first commit.
    private void createLongRingViewAndDamage(Rnd rnd, int chunk, boolean isBaseLossy) throws Exception {
        createBaseAndTwin();
        execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS SELECT ts, sym, " + LONG_RING_PROJECTION + " FROM fx");
        final DoubleList pricesOfA = new DoubleList();
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            commitToBaseAndTwin(job, longRingRows(rnd, "2026-01-01T00", LONG_RING_HEAD_ROWS, pricesOfA));
            for (int i = 0; i < 3; i++) {
                commitToBaseAndTwin(job, longRingRows(rnd, "2026-01-02T0" + i, LONG_RING_TAIL_ROWS, pricesOfA));
            }
            if (isBaseLossy) {
                execute("ALTER TABLE fx DROP PARTITION LIST '2026-01-01'");
                driveRefreshToQuiescence(job);
            }
        }
        assertNoRefreshFaults("lv");
        final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
        Assert.assertEquals("one root per commit", 4, checkpointTimelineIds(instance).size());
        final int firstRow = chunk == 0 ? 0 : LONG_RING_HEAD_ROWS + (chunk - 1) * LONG_RING_TAIL_ROWS;
        damageRingValueOfA(instance, chunk, pricesOfA.getQuick(firstRow));
    }

    private void createViews(String[] views) throws Exception {
        for (String view : views) {
            execute("CREATE LIVE VIEW " + view + " FLUSH EVERY 100ms START FROM NOW AS SELECT ts, sym, "
                    + ("lv_issue".equals(view) ? issueProjection() : projection(frameOf(view))) + " FROM fx");
        }
    }

    private LiveViewCheckpointMetaStore openStore(LiveViewInstance instance) {
        final LiveViewCheckpointMetaStore store = new LiveViewCheckpointMetaStore(configuration);
        try (Path checkpointsDir = checkpointsDir(instance)) {
            store.of(checkpointsDir);
        }
        return store;
    }

    private void restartCycle() {
        engine.getLiveViewRegistry().clear();
        engine.buildViewGraphs();
    }
}
