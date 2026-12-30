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

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.lv.LiveViewCheckpointCaptureLedger;
import io.questdb.cairo.lv.LiveViewCheckpointContracts;
import io.questdb.cairo.lv.LiveViewCheckpointGenerationPin;
import io.questdb.cairo.lv.LiveViewCheckpointLayout;
import io.questdb.cairo.lv.LiveViewCheckpointLifecycle;
import io.questdb.cairo.lv.LiveViewCheckpointPurgeState;
import io.questdb.cairo.lv.LiveViewCheckpointMetaStore;
import io.questdb.cairo.lv.LiveViewCheckpointOutputKeyDomain;
import io.questdb.cairo.lv.LiveViewCheckpointRepairMarker;
import io.questdb.cairo.lv.LiveViewCheckpointRepairPlan;
import io.questdb.cairo.lv.LiveViewCheckpointRepairRoute;
import io.questdb.cairo.lv.LiveViewCheckpointRepairSession;
import io.questdb.cairo.lv.LiveViewCheckpointRepairState;
import io.questdb.cairo.lv.LiveViewCheckpointRoot;
import io.questdb.cairo.lv.LiveViewCheckpointRowPositionDeltaReader;
import io.questdb.cairo.lv.LiveViewCheckpointSegmentDirectory;
import io.questdb.cairo.lv.LiveViewCheckpointSegmentDirectoryEntry;
import io.questdb.cairo.lv.LiveViewCheckpointSegmentDirectoryReader;
import io.questdb.cairo.lv.LiveViewCheckpointTimelineEntry;
import io.questdb.cairo.lv.LiveViewCheckpointTimelineReader;
import io.questdb.cairo.lv.LiveViewCheckpointTimelineStoreReader;
import io.questdb.cairo.lv.LiveViewCheckpointTimelineStoreWriter;
import io.questdb.cairo.lv.LiveViewEvent;
import io.questdb.cairo.lv.LiveViewFunctionSnapshot;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.lv.LiveViewRefreshStats;
import io.questdb.cairo.lv.LiveViewWindow;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.log.LogLevel;
import io.questdb.std.Chars;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The localized out-of-order repair publishes as a timeline range splice rather
 * than as a whole-timeline retire.
 * <p>
 * Every case here drives a real cadence history through the refresh job - one
 * logical root per commit - and then repairs a chosen {@code [C, H)} window
 * through {@link LiveViewCheckpointTimelineStoreWriter#beginRepair} /
 * {@link LiveViewCheckpointTimelineStoreWriter#publishRepair}, which is what a
 * replay does once it has re-materialised that window. The properties under
 * test are the ones the correctness argument rests on: the prefix and the
 * converged suffix keep their payload roots by page identity, only the repaired
 * interval receives new root versions, and the suffix's cumulative recovery
 * position is corrected through the persistent delta index without the splice
 * walking it.
 */
public class LiveViewCheckpointTimelineRepairTest extends AbstractLiveViewTest {

    @Test
    public void testChainedRepairQualifiesEachFunctionIdentityOncePerProbe() throws Exception {
        assertMemoryLeak(() -> {
            final int functionCount = 32;
            final StringBuilder createTable = new StringBuilder(
                    "CREATE TABLE base (ts TIMESTAMP, sym SYMBOL"
            );
            for (int f = 0; f < functionCount; f++) {
                createTable.append(", x").append(f).append(" LONG");
            }
            createTable.append(") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute(createTable);

            final StringBuilder createView = new StringBuilder(
                    "CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM NOW AS SELECT ts, sym"
            );
            for (int f = 0; f < functionCount; f++) {
                createView.append(", sum(x").append(f).append(") OVER (")
                        .append("PARTITION BY sym ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW")
                        .append(") s").append(f);
            }
            createView.append(" FROM base");
            execute(createView);

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                for (int commit = 1; commit <= 3; commit++) {
                    setCurrentMicros(currentMicros + 200_000);
                    final StringBuilder insert = new StringBuilder("INSERT INTO base VALUES ('")
                            .append(timestamp(commit * 10)).append("', 'k'");
                    for (int f = 0; f < functionCount; f++) {
                        insert.append(", ").append(commit + f);
                    }
                    insert.append(')');
                    execute(insert);
                    drainWalQueue();
                    drainJob(job);
                    drainWalQueue();
                }

                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(instance);
                final ObjList<WindowFunction> functions = unwrapWindowFunctions(instance);
                Assert.assertEquals(functionCount, functions.size());
                final ObjList<LiveViewCheckpointTimelineEntry> entries = new ObjList<>();
                try (
                        LiveViewCheckpointTimelineStoreWriter writer =
                                new LiveViewCheckpointTimelineStoreWriter(configuration);
                        Path checkpointsDir = checkpointsDir(instance);
                        LiveViewCheckpointTimelineStoreWriter.RepairCapture capture =
                                writer.beginRepair(checkpointsDir, null, null, true)
                ) {
                    capture.collectBoundaries(ts(timestamp(10)), ts(timestamp(40)), entries);
                    Assert.assertTrue(entries.size() >= 2);
                    capture.capture(entries.getQuick(0), functions, instance.getAnchorWindow(), 1);
                    capture.resetFunctionIdentityQualificationCountForTest();
                    for (int f = 0; f < functions.size(); f++) {
                        functions.getQuick(f).requireCheckpointFullScan();
                    }
                    capture.capture(entries.getQuick(1), functions, instance.getAnchorWindow(), 2);
                    Assert.assertEquals(
                            "each partition probe must perform one constant-time identity qualification",
                            functionCount,
                            capture.getFunctionIdentityQualificationCountForTest()
                    );
                }
            }
        });
    }

    @Test
    public void testAnUnchainedCaptureCannotBeSeededFromItsPredecessor() throws Exception {
        // A capture that does not chain re-versions each boundary out of its own pre-repair
        // root, so it has no first link a predecessor could seed; beginRepair refuses the pair
        // before it opens anything, and the 4-argument form seeds exactly the chains.
        assertMemoryLeak(() -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                try (
                        LiveViewCheckpointTimelineStoreWriter writer =
                                new LiveViewCheckpointTimelineStoreWriter(configuration);
                        Path checkpointsDir = checkpointsDir(instance)
                ) {
                    try {
                        writer.beginRepair(checkpointsDir, null, null, false, true);
                        Assert.fail("an unchained capture has no first link to seed");
                    } catch (CairoException e) {
                        TestUtils.assertContains(
                                e.getFlyweightMessage(),
                                "live view checkpoint repair cannot seed an unchained capture from its predecessor"
                        );
                    }
                    try (LiveViewCheckpointTimelineStoreWriter.RepairCapture capture = writer.beginRepair(checkpointsDir, null, null, true)) {
                        Assert.assertTrue(capture.isChained());
                    }
                }
            }
        });
    }

    @Test
    public void testAChainFromNothingFreezesItsFirstBoundaryComplete() throws Exception {
        // buildKeyHistory's roots; the runtime holds a, k, c, d and e and carries the provisional
        // stamp a resume's restore leaves, with nothing dirty. A chain over [00:15, 00:25) has one
        // boundary, the 00:20 root, and R0 below it holds a alone. Seeded from R0, boundary 0
        // freezes incrementally over it: 0 keys. A chain that is not seeded stands on nothing,
        // whatever sits below the interval: boundary 0 freezes complete, the runtime's 5 keys,
        // and the root it publishes for 00:20 holds exactly those - a seeded publication of the
        // seeded freeze would hold R0's a alone.
        assertMemoryLeak(() -> {
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildKeyHistory(job);
                final LiveViewWindow window = instance.getAnchorWindow();
                Assert.assertEquals(5, window.getAnchorMapSize());
                final ObjList<WindowFunction> functions = unwrapWindowFunctions(instance);
                final ObjList<LiveViewCheckpointTimelineEntry> entries = new ObjList<>();
                try (
                        LiveViewCheckpointTimelineStoreWriter writer =
                                new LiveViewCheckpointTimelineStoreWriter(configuration);
                        Path checkpointsDir = checkpointsDir(instance)
                ) {
                    stampRepairBaseline(window, functions);
                    try (LiveViewCheckpointTimelineStoreWriter.RepairCapture capture = writer.beginRepair(checkpointsDir, null, null, true)) {
                        capture.collectBoundaries(ts(timestamp(15)), ts(timestamp(25)), entries);
                        Assert.assertEquals(1, entries.size());
                        Assert.assertEquals("seeded", "captures=1 incremental=1 keys=0", captureWindow(capture, entries.getQuick(0), functions, window));
                    }
                    stampRepairBaseline(window, functions);
                    try (LiveViewCheckpointTimelineStoreWriter.RepairCapture capture = writer.beginRepair(checkpointsDir, null, null, true, false)) {
                        capture.collectBoundaries(ts(timestamp(15)), ts(timestamp(25)), entries);
                        Assert.assertEquals(1, entries.size());
                        Assert.assertEquals("from nothing", "captures=1 incremental=0 keys=5", captureWindow(capture, entries.getQuick(0), functions, window));
                        publish(writer, capture, instance, ts(timestamp(25)), 0);
                    }
                }
                final LiveViewCheckpointTimelineEntry boundary = entries.getQuick(0);
                restoreRoot(instance, functions, boundary.maxTimestamp, boundary.checkpointId);
                Assert.assertEquals("the 00:20 root holds a, k, c, d and e", 5, window.getAnchorMapSize());
            }
        });
    }

    @Test
    public void testAChainedWindowFreezeLooksPastEntriesACompleteFreezeOmitted() throws Exception {
        // Roots R0..R4 of an anchored view: a at 00:10, k at 00:20, c, d and e at 00:30, 00:40
        // and 00:50, so R0 holds a and R1 holds a and k. A chain from nothing over the 00:30,
        // 00:40 and 00:50 roots, each boundary frozen complete off a restored root: B0 off R1
        // (a, k), B1 off R0 (a; k omitted), B2 off R1 again (a, and k back at the bytes B0
        // staged for it). B2 probes k and finds only B0's entry, staged below B1's complete
        // freeze, which no longer stands for the tree B2 is built on - B1's root, without k. So
        // B2 puts k and its root holds a and k; elided against B0's entry, it would hold a alone.
        assertMemoryLeak(() -> {
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildKeyHistory(job);
                final ObjList<LiveViewCheckpointTimelineEntry> history = timelineEntries(instance);
                final LiveViewWindow window = instance.getAnchorWindow();
                final ObjList<WindowFunction> functions = unwrapWindowFunctions(instance);
                final ObjList<LiveViewCheckpointTimelineEntry> entries = new ObjList<>();
                try (
                        LiveViewCheckpointTimelineStoreWriter writer =
                                new LiveViewCheckpointTimelineStoreWriter(configuration);
                        Path checkpointsDir = checkpointsDir(instance);
                        LiveViewCheckpointTimelineStoreWriter.RepairCapture capture =
                                writer.beginRepair(checkpointsDir, null, null, true, false)
                ) {
                    capture.collectBoundaries(ts(timestamp(25)), ts(timestamp(55)), entries);
                    Assert.assertEquals(3, entries.size());
                    restoreRoot(instance, functions, history.getQuick(1).maxTimestamp, history.getQuick(1).checkpointId);
                    Assert.assertEquals("B0", "captures=1 incremental=0 keys=2", captureWindow(capture, entries.getQuick(0), functions, window));
                    restoreRoot(instance, functions, history.getQuick(0).maxTimestamp, history.getQuick(0).checkpointId);
                    Assert.assertEquals("B1", "captures=1 incremental=0 keys=1", captureWindow(capture, entries.getQuick(1), functions, window));
                    restoreRoot(instance, functions, history.getQuick(1).maxTimestamp, history.getQuick(1).checkpointId);
                    Assert.assertEquals("B2", "captures=1 incremental=0 keys=2", captureWindow(capture, entries.getQuick(2), functions, window));
                    publish(writer, capture, instance, ts(timestamp(55)), 0);
                }
                final LiveViewCheckpointTimelineEntry b2 = entries.getQuick(2);
                restoreRoot(instance, functions, b2.maxTimestamp, b2.checkpointId);
                Assert.assertEquals("the 00:50 root holds a and k", 2, window.getAnchorMapSize());
            }
        });
    }

    @Test
    public void testAChainedWindowFreezeLooksPastAPredecessorACompleteFreezeReplaced() throws Exception {
        // buildKeyHistory's roots. A chain seeded from R1 (a, k) over the 00:30 and 00:40 roots:
        // B0 frozen complete off R0 (a; k omitted, so its root, built on R1, drops k), B1 frozen
        // complete off R1 (k back at the bytes R1 holds for it). B1 probes k, which no boundary
        // staged, and must not reach the published R1, whose tree B0's complete freeze replaced.
        // So B1 puts k and its root holds a and k; elided against R1's entry, it would hold a
        // alone.
        assertMemoryLeak(() -> {
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildKeyHistory(job);
                final ObjList<LiveViewCheckpointTimelineEntry> history = timelineEntries(instance);
                final LiveViewWindow window = instance.getAnchorWindow();
                final ObjList<WindowFunction> functions = unwrapWindowFunctions(instance);
                final ObjList<LiveViewCheckpointTimelineEntry> entries = new ObjList<>();
                try (
                        LiveViewCheckpointTimelineStoreWriter writer =
                                new LiveViewCheckpointTimelineStoreWriter(configuration);
                        Path checkpointsDir = checkpointsDir(instance);
                        LiveViewCheckpointTimelineStoreWriter.RepairCapture capture =
                                writer.beginRepair(checkpointsDir, null, null, true)
                ) {
                    capture.collectBoundaries(ts(timestamp(25)), ts(timestamp(45)), entries);
                    Assert.assertEquals(2, entries.size());
                    restoreRoot(instance, functions, history.getQuick(0).maxTimestamp, history.getQuick(0).checkpointId);
                    Assert.assertEquals("B0", "captures=1 incremental=0 keys=1", captureWindow(capture, entries.getQuick(0), functions, window));
                    restoreRoot(instance, functions, history.getQuick(1).maxTimestamp, history.getQuick(1).checkpointId);
                    Assert.assertEquals("B1", "captures=1 incremental=0 keys=2", captureWindow(capture, entries.getQuick(1), functions, window));
                    publish(writer, capture, instance, ts(timestamp(45)), 0);
                }
                final LiveViewCheckpointTimelineEntry b0 = entries.getQuick(0);
                restoreRoot(instance, functions, b0.maxTimestamp, b0.checkpointId);
                Assert.assertEquals("the 00:30 root holds a alone", 1, window.getAnchorMapSize());
                final LiveViewCheckpointTimelineEntry b1 = entries.getQuick(1);
                restoreRoot(instance, functions, b1.maxTimestamp, b1.checkpointId);
                Assert.assertEquals("the 00:40 root holds a and k", 2, window.getAnchorMapSize());
            }
        });
    }

    @Test
    public void testChainedRepairFreesItsPublishedShellsWhenTheChainCannotOpen() throws Exception {
        // A chaining capture opens the published root below the repaired interval from
        // inside the chain's constructor, which allocates four native-holding shells
        // first. The metadata read that opens them is one the subsystem treats as
        // recoverable - beginCheckpointTimelineRepair logs the failure and retires the
        // timeline instead - so the throw is an expected outcome rather than a fatal
        // one. A constructor that throws never publishes this, so the assignment in
        // openChain leaves the chain null and the capture's close() frees nothing:
        // without the constructor's own guard every failed chained repair strands the
        // shells it had already allocated, for the lifetime of the process.
        final AtomicBoolean isSuperblockOpenFailing = new AtomicBoolean();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                // The superblock is the first file the chain opens and the only one it
                // opens read-write, so this fails openPublished and leaves the timeline
                // read that precedes it - which maps metadata segments read-only -
                // untouched.
                if (isSuperblockOpenFailing.get()
                        && Utf8s.endsWithAscii(name, LiveViewCheckpointLayout.TIMELINE_FILE_NAME)) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(ff, () -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                final ObjList<LiveViewCheckpointTimelineEntry> entries = new ObjList<>();
                try (
                        LiveViewCheckpointTimelineStoreWriter writer =
                                new LiveViewCheckpointTimelineStoreWriter(configuration);
                        Path checkpointsDir = checkpointsDir(instance);
                        LiveViewCheckpointTimelineStoreWriter.RepairCapture capture =
                                writer.beginRepair(checkpointsDir, null, null, true)
                ) {
                    isSuperblockOpenFailing.set(true);
                    try {
                        // The interval starts above the first boundary, so the chain
                        // resolves a predecessor and takes the branch that allocates.
                        capture.collectBoundaries(ts(timestamp(30)), ts(timestamp(50)), entries);
                        Assert.fail("a chain cannot open over an unreadable superblock");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "could not open read-write");
                    } finally {
                        isSuperblockOpenFailing.set(false);
                    }
                    // capture.size() reads 0 here whether the chain threw or was never
                    // opened at all - only capture() ever stages a boundary - so it
                    // proves nothing. The entries the timeline read already handed back
                    // do: collectBoundaries fills them from the read-only range scan and
                    // calls openChain only afterwards, so a non-empty list places the
                    // throw above the read, in the chain's constructor.
                    final int boundaryCount = entries.size();
                    Assert.assertTrue(
                            "the timeline range read must complete before the chain opens",
                            boundaryCount > 0
                    );
                    // That constructor is the only place this path opens the superblock
                    // read-write, and it reaches the open only when the interval resolved
                    // a predecessor - the branch that allocates the four shells. With the
                    // fault lifted the identical call completes, which pins the failure
                    // on the injected open rather than on a chain that could not have
                    // opened either way.
                    capture.collectBoundaries(ts(timestamp(30)), ts(timestamp(50)), entries);
                    Assert.assertEquals(
                            "the same interval must collect the same boundaries once the open succeeds",
                            boundaryCount,
                            entries.size()
                    );
                }
            }
        });
    }

    // An end-of-frame splice whose capture breaches the refresh memory limit stops the view on
    // the turn it breaches; one that replays the late commit on every turn never stops.
    private static final int CAPTURE_BREACH_MAX_JOB_RUNS = 64;
    // Far above anything the history needs, so only the injected charge can breach it.
    private static final long CAPTURE_BREACH_REFRESH_MEMORY_LIMIT_BYTES = 67_108_864;
    // How a log line reports the fault CaptureStagingFault injects into a repair capture.
    private static final String CAPTURE_FAULT_ERROR_RE = "error=io\\.questdb\\.cairo\\.CairoException: \\["
            + CairoException.ERRNO_EACCES_LINUX
            + "] could not open read-write \\[file=[^\\]]*_checkpoints";
    // The flush-retry count the capture fault cases set. A capture fault the recovery answers
    // never spends it, so a fault that lasts more turns than this still retries.
    private static final int CAPTURE_FAULT_RETRY_MAX = 3;
    // The flush-retry duration for the cases the wall clock ends. The drive loop runs each faulting
    // turn at the retry deadline the one before it armed, so the budget runs out on the turn
    // refreshRetryTurnsUntilDurationExhausts counts, well inside the runs the loop is given.
    private static final long CAPTURE_FAULT_RETRY_MAX_DURATION_MICROS = 4 * CLOCK_ADVANCE_MICROS;
    // How many turns in a row the capture fault that clears fails: four times the count budget.
    private static final int CAPTURE_FAULT_CLEARING_TURNS = 4 * CAPTURE_FAULT_RETRY_MAX;
    // What names a checkpoint data segment inside the view's checkpoint directory. A segment is
    // written under the temporary suffix until the seal or splice that owns it publishes it.
    private static final String DATA_SEGMENT_PATH_PART = LiveViewCheckpointLayout.DATA_DIR_NAME
            + Files.SEPARATOR
            + LiveViewCheckpointLayout.DATA_SEGMENT_PREFIX;
    // The deep end-of-frame splice under a refresh memory limit: one root per commit, each
    // commit a new row for every key. The limit sits well above what the view's seals need and
    // well below what a capture that charged its frozen keys and indexes to the view would.
    private static final int DEEP_SPLICE_COMMITS = 16;
    private static final int DEEP_SPLICE_KEYS = 4_000;
    // The splice converges in a handful of job runs; one that breaches the limit mid-replay
    // would replay on every run instead.
    private static final int DEEP_SPLICE_MAX_JOB_RUNS = 64;
    private static final long DEEP_SPLICE_REFRESH_MEMORY_LIMIT_BYTES = 10_485_760;
    // Fields of one snapshotted logical entry: key, root page reference, effective position.
    private static final int ENTRY_CHECKPOINT_ID = 1;
    private static final int ENTRY_EFFECTIVE_POSITION = 5;
    private static final int ENTRY_MAX_TIMESTAMP = 0;
    private static final int ENTRY_ROOT_LENGTH = 4;
    private static final int ENTRY_ROOT_OFFSET = 3;
    private static final int ENTRY_ROOT_SEGMENT = 2;
    private static final int ENTRY_SIZE = 6;
    // The frontier-root cases run on the default checkpoint cadence, which seals no root of its own over their few
    // rows: the roots a case reads are the seed's, the ones its repairs publish and those of their closing seals.
    private static final long FRONTIER_ROOT_CHECKPOINT_ROWS = 1_000_000;
    // What takes T's day from the base in the frontier-root cases, the view keeping the rows it emitted there.
    private static final String FRONTIER_ROOT_DROP = "ALTER TABLE base DROP PARTITION LIST '2026-01-02'";
    // The late row of the frontier-root cases: a (x = 128) between T and the frontier the commit above T leaves.
    private static final String FRONTIER_ROOT_LATE_ROW = "('2026-01-02T09:10:00.000000Z', 'a', 128.0)";
    // The anchored sum of the frontier-root cases recomputed over the base: the anchor resets the sum at each UTC
    // midnight, which partitioning by the day replicates.
    private static final String FRONTIER_ROOT_ORACLE_SUM = "sum(x) OVER (PARTITION BY sym, timestamp_floor('d', ts) ORDER BY ts) AS s";
    // The commit wholly above T of the frontier-root cases, unsorted within itself: a at 09:30 (x = 16) and 10:00
    // (x = 32), and b at 09:20 (x = 64).
    private static final String FRONTIER_ROOT_ROWS_ABOVE = "('2026-01-02T09:30:00.000000Z', 'a', 16.0), "
            + "('2026-01-02T10:00:00.000000Z', 'a', 32.0), ('2026-01-02T09:20:00.000000Z', 'b', 64.0)";
    // The view's rows once the head miss of FRONTIER_ROOT_ROWS_ABOVE rewrote [T, +inf) from a base that lost T's day:
    // the rows at T went with it (questdb/questdb#8206), and each sum above T starts over.
    private static final String FRONTIER_ROOT_ROWS_AFTER_THE_HEAD_MISS = """
            ts\tsym\tx\ts
            2026-01-01T09:00:00.000000Z\ta\t1.0\t1.0
            2026-01-02T08:00:00.000000Z\tb\t2.0\t2.0
            2026-01-02T09:20:00.000000Z\tb\t64.0\t64.0
            2026-01-02T09:30:00.000000Z\ta\t16.0\t16.0
            2026-01-02T10:00:00.000000Z\ta\t32.0\t48.0
            """;
    // The view's rows once FRONTIER_ROOT_LATE_ROW resumed from the root at T: above T, the recompute over the base.
    private static final String FRONTIER_ROOT_ROWS_AFTER_THE_LATE_ROW = """
            ts\tsym\tx\ts
            2026-01-01T09:00:00.000000Z\ta\t1.0\t1.0
            2026-01-02T08:00:00.000000Z\tb\t2.0\t2.0
            2026-01-02T09:10:00.000000Z\ta\t128.0\t128.0
            2026-01-02T09:20:00.000000Z\tb\t64.0\t64.0
            2026-01-02T09:30:00.000000Z\ta\t16.0\t144.0
            2026-01-02T10:00:00.000000Z\ta\t32.0\t176.0
            """;
    // The view's rows over the seed and the tie at T.
    private static final String FRONTIER_ROOT_ROWS_FROZEN = """
            ts\tsym\tx\ts
            2026-01-01T09:00:00.000000Z\ta\t1.0\t1.0
            2026-01-02T08:00:00.000000Z\tb\t2.0\t2.0
            2026-01-02T09:00:00.000000Z\ta\t4.0\t4.0
            2026-01-02T09:00:00.000000Z\tb\t8.0\t10.0
            """;
    // The base rows of the frontier-root cases ahead of the view's CREATE, which the seed seals one root over, at T.
    private static final String FRONTIER_ROOT_SEED_ROWS = "('2026-01-01T09:00:00.000000Z', 'a', 1.0), "
            + "('2026-01-02T08:00:00.000000Z', 'b', 2.0), ('2026-01-02T09:00:00.000000Z', 'a', 4.0)";
    // The tie at T the frontier-root cases commit after the seed: b (x = 8), which no root records.
    private static final String FRONTIER_ROOT_TIE = "('2026-01-02T09:00:00.000000Z', 'b', 8.0)";
    // T: the newest durable row of the frontier-root cases, where the seed seals the view's one root.
    private static final String FRONTIER_ROOT_TS = "2026-01-02T09:00:00.000000Z";
    private static final String FRONTIER_ROOT_WINDOW = " WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')";
    // The history every case builds: one commit (and so one logical root) per 10 seconds.
    private static final int HISTORY_COMMITS = 12;
    // The wide ROWS repair a parked session holds Q for: one root per commit, each commit a new
    // row for every key, so a late row's Q spans every key.
    private static final int WIDE_ROWS_COMMITS = 8;
    private static final int WIDE_ROWS_KEYS = 4_096;

    @After
    public void resetClock() {
        setCurrentMicros(-1);
    }

    @Before
    public void setUpCheckpointCadence() {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        setCurrentMicros(0);
    }

    @Test
    public void testAnEofLocalizedRepairResumesWhileAnIsolatedRuntimeIsCached() throws Exception {
        // The end-of-frame splice parks on the PRIMARY runtime: its plan keeps an EOF high
        // bound, so the isolated runtime is not offered to it and its session records the
        // primary window factory. The same view can be holding an isolated runtime a
        // converging repair built earlier - nothing frees one short of a factory rebuild -
        // and the resuming turn must compare the parked session against the runtime this
        // repair actually replays through rather than against whatever the view has cached.
        // Reading the cache instead discards every such candidate, which costs the replay
        // its work and drops the view back onto the unlocalized rebuild from the START FROM
        // boundary that the localization exists to remove.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 3);
        assertMemoryLeak(() -> {
            createNarrowRangeView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildSparseHistory(job, HISTORY_COMMITS + 2);

                // A correction deep in history: its influence converges below the frontier,
                // so it replays in an isolated runtime, and the view caches that runtime.
                setCurrentMicros(currentMicros + 200_000);
                execute("INSERT INTO base VALUES ('" + timestamp(25) + "', 'a', 100)");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();
                Assert.assertNotNull(
                        "a converging repair must leave its isolated runtime on the view",
                        instance.getRepairRuntime()
                );

                // A correction near the head: no dependency stops its influence below the
                // end of the base table, so this one is localized behind an EOF bound and
                // replays through the primary runtime.
                setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, 1);
                setCurrentMicros(currentMicros + 200_000);
                execute("INSERT INTO base VALUES ('" + timestamp(138) + "', 'a', 200)");
                drainWalQueue();
                driveUntilRepairParks(job, instance);

                final LiveViewCheckpointRepairSession parked = instance.getSuspendedRepair();
                Assert.assertSame(
                        "an EOF-localized repair parks on the primary factory, not the isolated one",
                        instance.getCompiledPlan().getWindowFactory(),
                        parked.getWindowFactory()
                );
                Assert.assertNotNull(
                        "the isolated runtime the earlier repair built must still be cached",
                        instance.getRepairRuntime()
                );

                final long resumesBefore = instance.getCheckpointRepairResumes();
                driveRefreshToQuiescence(job);

                Assert.assertTrue(
                        "the parked repair must resume, not be discarded over a runtime it never entered",
                        instance.getCheckpointRepairResumes() > resumesBefore
                );
                Assert.assertNull("the repair must finish", instance.getSuspendedRepair());
                // The discard's real cost, stated as the number it moves. The counter is
                // cumulative over the view: one row for the converging repair above, two for
                // this one's [L, +inf). A discarded candidate leaves the change unconsumed and
                // the replan behind it is the unlocalized rebuild from the START FROM
                // boundary, which reads all sixteen rows the view holds instead.
                Assert.assertEquals(
                        "the resumed repair must read its localized interval, not the view's whole history",
                        3,
                        instance.getO3ReplayScanRows()
                );
            }

            assertQuery("select ts, sym, s from lv order by ts")
                    .expectSize()
                    .timestamp("ts")
                    .returns("ts\tsym\ts\n" +
                            "2026-01-01T00:00:10.000000Z\ta\t1.0\n" +
                            "2026-01-01T00:00:20.000000Z\ta\t2.0\n" +
                            "2026-01-01T00:00:25.000000Z\ta\t100.0\n" +
                            "2026-01-01T00:00:30.000000Z\ta\t3.0\n" +
                            "2026-01-01T00:00:40.000000Z\ta\t4.0\n" +
                            "2026-01-01T00:00:50.000000Z\ta\t5.0\n" +
                            "2026-01-01T00:01:00.000000Z\ta\t6.0\n" +
                            "2026-01-01T00:01:10.000000Z\ta\t7.0\n" +
                            "2026-01-01T00:01:20.000000Z\ta\t8.0\n" +
                            "2026-01-01T00:01:30.000000Z\ta\t9.0\n" +
                            "2026-01-01T00:01:40.000000Z\ta\t10.0\n" +
                            "2026-01-01T00:01:50.000000Z\ta\t11.0\n" +
                            "2026-01-01T00:02:00.000000Z\ta\t12.0\n" +
                            "2026-01-01T00:02:10.000000Z\ta\t13.0\n" +
                            "2026-01-01T00:02:18.000000Z\ta\t200.0\n" +
                            // The corrected row sits two seconds below this one, so it falls
                            // inside its frame: the repair re-emits this row too.
                            "2026-01-01T00:02:20.000000Z\ta\t214.0\n");
        });
    }

    @Test
    public void testAParkedPrimaryRepairResumesWhenTheIsolatedRuntimeSwitchIsTurnedOn() throws Exception {
        // The mirror of the case above, and the one that says the guard reads where the
        // replay is standing rather than what the switch would hand a fresh repair. A
        // converging repair opens with the isolated runtime declined, so it copies the
        // primary's state aside, wipes those functions and parks in them; an operator then
        // turns the switch back on. The candidate is still standing in the primary and only
        // the primary holds what it has folded, so it resumes there. Deciding from the
        // switch instead discards it - and the discard drops the copy-aside with it, which
        // leaves the primary at the wipe with nothing recording that it must be rebuilt.
        //
        // The same instance state - the switch on, the cache empty, the session on the
        // primary factory - is what isolatedRepairRuntime() leaves behind when its second
        // compile throws or the two anchor shapes disagree, both of which it documents as
        // non-failures the copy-aside path absorbs. This is therefore also the case that
        // says those fallbacks still converge.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 3);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_ISOLATED_RUNTIME_ENABLED, "false");
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, 1);
        assertMemoryLeak(() -> {
            createNarrowRangeView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildSparseHistory(job, HISTORY_COMMITS + 2);

                // Two rows one second apart, deep in history: the repair converges - so it
                // is the shape the isolated runtime is offered to - and its replay reads
                // more rows than the one-row budget carries, so it parks.
                setCurrentMicros(currentMicros + 200_000);
                execute("INSERT INTO base VALUES ('" + timestamp(24) + "', 'a', 101), ('" + timestamp(25) + "', 'a', 102)");
                drainWalQueue();
                driveUntilRepairParks(job, instance);

                final LiveViewCheckpointRepairSession parked = instance.getSuspendedRepair();
                Assert.assertSame(
                        "a declined isolated runtime parks the repair on the primary factory",
                        instance.getCompiledPlan().getWindowFactory(),
                        parked.getWindowFactory()
                );
                Assert.assertTrue(
                        "a converging repair on the primary must have copied its state aside",
                        parked.getOverlay().isCaptured()
                );
                Assert.assertNull(
                        "a declined isolated runtime must not be compiled at all",
                        instance.getRepairRuntime()
                );

                final long resumesBefore = instance.getCheckpointRepairResumes();
                setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_ISOLATED_RUNTIME_ENABLED, "true");
                // Lifted before the drive so the resumed turn carries the rest of the replay
                // in one go, which is what makes the resume count below exact.
                setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, 1_000_000);
                Assert.assertNull(
                        "the switch alone builds nothing: the cache is empty while it is on",
                        instance.getRepairRuntime()
                );
                driveRefreshToQuiescence(job);

                Assert.assertEquals(
                        "the parked repair must resume in the runtime it is standing in",
                        resumesBefore + 1,
                        instance.getCheckpointRepairResumes()
                );
                Assert.assertNull("the repair must finish", instance.getSuspendedRepair());

                // Where a dropped copy-aside shows up: the accumulators the next forward
                // drain reads. This row's RANGE frame reaches two seconds back, so its output
                // depends on the runtime still holding the row before it.
                appendAndRefresh(job, 141, 500);
            }

            assertQuery("select ts, sym, s from lv order by ts")
                    .expectSize()
                    .timestamp("ts")
                    .returns("ts\tsym\ts\n" +
                            "2026-01-01T00:00:10.000000Z\ta\t1.0\n" +
                            "2026-01-01T00:00:20.000000Z\ta\t2.0\n" +
                            "2026-01-01T00:00:24.000000Z\ta\t101.0\n" +
                            "2026-01-01T00:00:25.000000Z\ta\t203.0\n" +
                            "2026-01-01T00:00:30.000000Z\ta\t3.0\n" +
                            "2026-01-01T00:00:40.000000Z\ta\t4.0\n" +
                            "2026-01-01T00:00:50.000000Z\ta\t5.0\n" +
                            "2026-01-01T00:01:00.000000Z\ta\t6.0\n" +
                            "2026-01-01T00:01:10.000000Z\ta\t7.0\n" +
                            "2026-01-01T00:01:20.000000Z\ta\t8.0\n" +
                            "2026-01-01T00:01:30.000000Z\ta\t9.0\n" +
                            "2026-01-01T00:01:40.000000Z\ta\t10.0\n" +
                            "2026-01-01T00:01:50.000000Z\ta\t11.0\n" +
                            "2026-01-01T00:02:00.000000Z\ta\t12.0\n" +
                            "2026-01-01T00:02:10.000000Z\ta\t13.0\n" +
                            "2026-01-01T00:02:20.000000Z\ta\t14.0\n" +
                            "2026-01-01T00:02:21.000000Z\ta\t514.0\n");
        });
    }

    @Test
    public void testCadenceAppendComposesWithARepairedSuffix() throws Exception {
        // The delta index is generation state, not repair state: a later cadence seal
        // stores its position net of the correction, so it reads back as the raw
        // runtime count while the corrected suffix keeps its shift. The repair's
        // positions here are synthetic - no replay produced them - so the resulting
        // sequence is deliberately not the monotone one a real materialization has;
        // what it pins is the arithmetic, which a real repair then feeds real numbers.
        assertMemoryLeak(() -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                repair(instance, ts(timestamp(30)), ts(timestamp(50)), new long[]{4, 6}, 2);
                appendAndRefresh(job, 130, 13);

                Assert.assertEquals(HISTORY_COMMITS + 1, entryCount(instance));
                final LongList after = snapshotTimeline(instance);
                final long[] expected = {1, 2, 4, 6, 7, 8, 9, 10, 11, 12, 13, 14, HISTORY_COMMITS + 1};
                for (int i = 0; i < expected.length; i++) {
                    Assert.assertEquals(
                            "effective position at index " + i,
                            expected[i],
                            after.getQuick(i * ENTRY_SIZE + ENTRY_EFFECTIVE_POSITION)
                    );
                }
            }
        });
    }

    @Test
    public void testCrashBeforeSuperblockPublishKeepsThePriorGeneration() throws Exception {
        assertCrashBeforeSuperblockPublish(LiveViewCheckpointTimelineStoreWriter.TEST_FAIL_AFTER_DATA_PUBLISH);
        assertCrashBeforeSuperblockPublish(LiveViewCheckpointTimelineStoreWriter.TEST_FAIL_AFTER_METADATA_PUBLISH);
    }

    @Test
    public void testACaptureStepsOverAFinalNameSegmentLeftByACrash() throws Exception {
        // A publication that died between renaming its data segment and committing
        // the superblock leaves a final-name file the catalogue knows nothing
        // about: nextSegmentId still points straight at it. Segment ids are never
        // reused - not even for a file no generation references - so the next
        // capture steps over it and leaves the orphan exactly as it found it, for
        // reconciliation to dispose of. Writing through it instead would give one
        // id two different published meanings, which is the assumption every
        // reference count and every retired-generation check rests on.
        assertMemoryLeak(() -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                final long orphanSegmentId = nextSegmentId(instance);
                try (Path checkpointsDir = checkpointsDir(instance); Path path = new Path()) {
                    LiveViewCheckpointLayout.dataSegmentPath(path, checkpointsDir, orphanSegmentId);
                    Assert.assertTrue(configuration.getFilesFacade().touch(path.$()));
                }

                try (
                        LiveViewCheckpointTimelineStoreWriter writer =
                                new LiveViewCheckpointTimelineStoreWriter(configuration);
                        Path checkpointsDir = checkpointsDir(instance)
                ) {
                    try (LiveViewCheckpointTimelineStoreWriter.RepairCapture capture =
                                 writer.beginRepair(checkpointsDir, null, null, false)) {
                        Assert.assertTrue(
                                "the capture must allocate above the orphan, not onto it",
                                capture.getDataSegmentId() > orphanSegmentId
                        );
                        captureRange(
                                instance,
                                capture,
                                unwrapWindowFunctions(instance),
                                ts(timestamp(30)),
                                ts(timestamp(50)),
                                new long[]{4, 6}
                        );
                        publish(writer, capture, instance, ts(timestamp(50)), 2);
                    }
                }

                // Still the empty file it was: the splice wrote its own segment
                // beside the orphan rather than through it.
                try (Path checkpointsDir = checkpointsDir(instance); Path path = new Path()) {
                    LiveViewCheckpointLayout.dataSegmentPath(path, checkpointsDir, orphanSegmentId);
                    Assert.assertEquals(0, configuration.getFilesFacade().length(path.$()));
                }
                Assert.assertEquals(HISTORY_COMMITS, entryCount(instance));
            }
        });
    }

    @Test
    public void testCrashedRepairCandidateIsDiscardedOnRestart() throws Exception {
        // A repair that died with its candidate staged leaves a descriptor and the
        // temporary segment it names. Nothing in the timeline references either, and
        // the snapshot the candidate was planned against cannot be reopened, so
        // startup discards both and the next out-of-order row is repaired from a
        // fresh plan against the untouched generation.
        assertMemoryLeak(() -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                plantCrashedRepair(buildHistory(job), 99, 500);
            }
            Assert.assertTrue(repairDescriptorExists(99));
            Assert.assertTrue(tmpDataSegmentExists(500));

            engine.getLiveViewRegistry().clear();
            engine.buildViewGraphs();
            final LiveViewInstance reloaded = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(reloaded);
            Assert.assertFalse(repairDescriptorExists(99));
            Assert.assertFalse(tmpDataSegmentExists(500));

            final long generationBefore = generation(reloaded);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                appendAndRefresh(job, 25, 100);
            }
            Assert.assertEquals(
                    "the discarded candidate must cost the timeline nothing",
                    HISTORY_COMMITS,
                    entryCount(reloaded)
            );
            Assert.assertEquals(generationBefore + 1, generation(reloaded));
            Assert.assertEquals("a published repair owes no descriptor", 0, repairDescriptorCount());

            assertQuery("select ts, sym, s from lv order by ts")
                    .expectSize()
                    .timestamp("ts")
                    .returns("ts\tsym\ts\n" +
                            "2026-01-01T00:00:10.000000Z\ta\t1.0\n" +
                            "2026-01-01T00:00:20.000000Z\ta\t3.0\n" +
                            "2026-01-01T00:00:25.000000Z\ta\t103.0\n" +
                            "2026-01-01T00:00:30.000000Z\ta\t106.0\n" +
                            "2026-01-01T00:00:40.000000Z\ta\t110.0\n" +
                            "2026-01-01T00:00:50.000000Z\ta\t114.0\n" +
                            "2026-01-01T00:01:00.000000Z\ta\t18.0\n" +
                            "2026-01-01T00:01:10.000000Z\ta\t22.0\n" +
                            "2026-01-01T00:01:20.000000Z\ta\t26.0\n" +
                            "2026-01-01T00:01:30.000000Z\ta\t30.0\n" +
                            "2026-01-01T00:01:40.000000Z\ta\t34.0\n" +
                            "2026-01-01T00:01:50.000000Z\ta\t38.0\n" +
                            "2026-01-01T00:02:00.000000Z\ta\t42.0\n");
        });
    }

    @Test
    public void testEmptyRepairIntervalCorrectsTheSuffixAndAdvancesTheGeneration() throws Exception {
        // A repair whose [C, H) holds no logical boundary still owes the suffix its
        // position correction, and still owes the whole reused timeline the
        // generation watermark that declares it valid against the pinned snapshot.
        assertMemoryLeak(() -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                final LongList before = snapshotTimeline(instance);
                final long generationBefore = generation(instance);

                try (
                        LiveViewCheckpointTimelineStoreWriter writer =
                                new LiveViewCheckpointTimelineStoreWriter(configuration);
                        Path checkpointsDir = checkpointsDir(instance)
                ) {
                    final LiveViewCheckpointTimelineStoreWriter.RepairResult result;
                    try (LiveViewCheckpointTimelineStoreWriter.RepairCapture capture =
                                 writer.beginRepair(checkpointsDir, null, null, false)) {
                        Assert.assertEquals(0, capture.size());
                        result = publish(writer, capture, instance, ts(timestamp(31)), 3);
                    }
                    Assert.assertEquals(generationBefore + 1, result.getGeneration());
                    Assert.assertEquals(0, result.getRootsVersioned());
                    Assert.assertEquals(0, result.getDataBytesAdded());
                    // The first key at or above H is the 40s root.
                    Assert.assertEquals(ts(timestamp(40)), result.getSuffixBreakpointTimestamp());
                }

                final LongList after = snapshotTimeline(instance);
                Assert.assertEquals(generationBefore + 1, generation(instance));
                Assert.assertEquals(before.size(), after.size());
                for (int i = 0; i < HISTORY_COMMITS; i++) {
                    assertSameRoot(before, after, i);
                    final long shift = (i + 1) * 10 >= 40 ? 3 : 0;
                    Assert.assertEquals(
                            "effective position at index " + i,
                            before.getQuick(i * ENTRY_SIZE + ENTRY_EFFECTIVE_POSITION) + shift,
                            after.getQuick(i * ENTRY_SIZE + ENTRY_EFFECTIVE_POSITION)
                    );
                }
            }
        });
    }

    @Test
    public void testARepairedRootExcludesTheRowThatCrossedItsBoundary() throws Exception {
        // A root at boundary B describes the window state after every qualifying row
        // at or below B and no row above it - the contract every resume rests on,
        // because it restores the root and replays from B + 1. A root that carries
        // the crossing row makes that resume fold the row a second time, which for a
        // bounded RANGE frame puts it in the ring twice and counts it twice.
        //
        // The replay's own row loop cannot freeze there: the window cursor's
        // hasNext() folds a row into every function before the loop body reads its
        // timestamp, so a boundary frozen from the body carries that row as well.
        // The 25s change below localizes and re-versions the 30s, 40s and 50s roots;
        // the replay reaches 40s while standing on 50s and 30s while standing on 40s,
        // so those two are the roots that used to be one row ahead of themselves. The
        // 50s root is the control - the replay ends on it and freezes it from the
        // drain, which was always right.
        //
        // The oracle is the same thirteen rows ingested in ascending order, where the
        // cadence seals each boundary at its own row and nothing can run ahead.
        assertMemoryLeak(() -> {
            final byte[][] orderedAt30;
            final byte[][] orderedAt40;
            final byte[][] orderedAt50;
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                appendAndRefresh(job, 10, 1);
                appendAndRefresh(job, 20, 2);
                appendAndRefresh(job, 25, 100);
                for (int commit = 3; commit <= 12; commit++) {
                    appendAndRefresh(job, commit * 10, commit);
                }
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(instance);
                Assert.assertEquals(13, entryCount(instance));
                // One commit per row in ascending order, so the checkpoint ids run
                // 0..12 over 10s, 20s, 25s, 30s, 40s ... 120s.
                final ObjList<WindowFunction> functions = unwrapWindowFunctions(instance);
                orderedAt30 = restoreRoot(instance, functions, ts(timestamp(30)), 3);
                orderedAt40 = restoreRoot(instance, functions, ts(timestamp(40)), 4);
                orderedAt50 = restoreRoot(instance, functions, ts(timestamp(50)), 5);
            }
            execute("DROP LIVE VIEW lv");
            execute("DROP TABLE base");

            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                final LongList before = snapshotTimeline(instance);

                appendAndRefresh(job, 25, 100);

                Assert.assertEquals("the repair must take the localized rebuild",
                        0, instance.getO3ResumeReplayRows());
                Assert.assertEquals("the rebuild must stop at H", 6, instance.getO3ReplayScanRows());
                final LongList after = snapshotTimeline(instance);
                for (int i = 2; i <= 4; i++) {
                    assertNewRoot(before, after, i);
                }

                final ObjList<WindowFunction> functions = unwrapWindowFunctions(instance);
                assertRuntimeState(orderedAt30, restoreRoot(instance, functions, ts(timestamp(30)), 2));
                assertRuntimeState(orderedAt40, restoreRoot(instance, functions, ts(timestamp(40)), 3));
                assertRuntimeState(orderedAt50, restoreRoot(instance, functions, ts(timestamp(50)), 4));
            }
            assertNoRefreshFaults("lv");
        });
    }

    @Test
    public void testLocalizedO3ReplaySplicesTheTimelineInPlace() throws Exception {
        // The replay side of the splice, driven by a real out-of-order commit rather
        // than a synthetic capture: the refresh job plans the repair, segments its
        // replay at the boundaries in [C, H), and publishes the splice itself. Every
        // number asserted below is one the replay derived.
        //
        // The ring is capped at two anchors so the change - at 25s, below both
        // survivors - finds none and takes the boundary rebuild, which is the whole
        // pathology: the ring lost the anchors while the timeline kept every root.
        assertMemoryLeak(() -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                final LongList before = snapshotTimeline(instance);
                final long generationBefore = generation(instance);

                // W is 30s, so the repair localizes to R = 25s and converges one
                // microsecond past 25s + 30s = 55s, which the 60s runtime frontier
                // clears. That puts the 30s, 40s and 50s roots inside [C, H), leaves
                // 10s and 20s as the reused prefix, and 60s as the converged suffix.
                // L saturates at the view boundary here (R - W is below it), so this
                // history is short enough that only H bounds the scan; the two-sided
                // bound is measured in LiveViewCheckpointBoundaryFixtureTest.
                appendAndRefresh(job, 25, 100);

                Assert.assertEquals("no anchor survives below the change", 0, instance.getO3ResumeReplayRows());
                Assert.assertEquals("the rebuild must stop at H", 6, instance.getO3ReplayScanRows());
                Assert.assertEquals("the rebuild must re-emit [R, H) only", 4, instance.getO3BoundaryReplayRows());

                final LongList after = snapshotTimeline(instance);
                Assert.assertEquals(
                        "the splice must neither drop a logical entry nor add one - the runtime"
                                + " stands where the repair found it, so there is no new boundary",
                        before.size(),
                        after.size()
                );
                Assert.assertEquals(
                        "the splice is this repair's one and only timeline publication",
                        generationBefore + 1,
                        generation(instance)
                );

                // Prefix: nothing at or below 20s changed, so the payload roots and
                // their positions are the same objects the cadence wrote.
                assertSameRoot(before, after, 0);
                assertSameRoot(before, after, 1);
                Assert.assertEquals(1, after.getQuick(ENTRY_EFFECTIVE_POSITION));
                Assert.assertEquals(2, after.getQuick(ENTRY_SIZE + ENTRY_EFFECTIVE_POSITION));

                // Repaired interval: same logical keys, new root versions, and
                // positions the replay derived as "durable rows below R plus rows
                // emitted at or below this boundary" - 2 + 2, 2 + 3, 2 + 4.
                for (int i = 2; i <= 4; i++) {
                    assertNewRoot(before, after, i);
                    Assert.assertEquals(
                            "repaired position at index " + i,
                            i + 2,
                            after.getQuick(i * ENTRY_SIZE + ENTRY_EFFECTIVE_POSITION)
                    );
                }

                // Converged suffix: the payload root is reused by page identity and
                // only its cumulative position moves, by the one row the replacement
                // added, through the persistent range-add.
                assertSameRoot(before, after, 5);
                Assert.assertEquals(6 + 1, after.getQuick(5 * ENTRY_SIZE + ENTRY_EFFECTIVE_POSITION));
            }

            assertQuery("select ts, sym, s from lv order by ts")
                    .expectSize()
                    .timestamp("ts")
                    .returns("ts\tsym\ts\n" +
                            "2026-01-01T00:00:10.000000Z\ta\t1.0\n" +
                            "2026-01-01T00:00:20.000000Z\ta\t3.0\n" +
                            "2026-01-01T00:00:25.000000Z\ta\t103.0\n" +
                            "2026-01-01T00:00:30.000000Z\ta\t106.0\n" +
                            "2026-01-01T00:00:40.000000Z\ta\t110.0\n" +
                            "2026-01-01T00:00:50.000000Z\ta\t114.0\n" +
                            "2026-01-01T00:01:00.000000Z\ta\t18.0\n" +
                            "2026-01-01T00:01:10.000000Z\ta\t22.0\n" +
                            "2026-01-01T00:01:20.000000Z\ta\t26.0\n" +
                            "2026-01-01T00:01:30.000000Z\ta\t30.0\n" +
                            "2026-01-01T00:01:40.000000Z\ta\t34.0\n" +
                            "2026-01-01T00:01:50.000000Z\ta\t38.0\n" +
                            "2026-01-01T00:02:00.000000Z\ta\t42.0\n");
        });
    }

    @Test
    public void testEofLocalizedRepairSplicesInsteadOfTruncating() throws Exception {
        // A localized repair whose influence reaches the end of the base table, which is
        // what an anchored view takes on every correction inside an open segment and what
        // a bounded RANGE view takes whenever its frame outruns the frontier. The frame
        // here is three minutes wide, so a correction at 5s converges past 185s - well
        // above the 120s frontier - and the plan leaves H at end-of-frame. The replacement
        // then runs to positive infinity and the state the replay ends on is promoted,
        // rather than the pre-repair runtime being restored over it.
        //
        // Such a repair truncated the timeline at R, and R is below every root the cadence
        // sealed, so the truncate found no prefix to preserve and retired the lot - twelve
        // roots for one correction, with the post-replay seal putting a single one back at
        // the frontier. It splices instead. The replay reconstructs every live key - a
        // RANGE frame at any row at or above R reaches no further back than L - so a root
        // it re-versions describes the whole truth, and the ladder survives the repair
        // that moved the output under it.
        assertMemoryLeak(() -> {
            createWideRangeView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                final LongList before = snapshotTimeline(instance);
                final long generationBefore = generation(instance);

                appendAndRefresh(job, 5, 100);

                Assert.assertEquals("no root sits below the change", 0, instance.getO3ResumeReplayRows());
                // L saturates at the view boundary - R - W is below it - and H is
                // end-of-frame, so this repair reads and re-emits the whole history. The
                // cost it saves is not here; it is in the ladder it leaves behind.
                Assert.assertEquals(13, instance.getO3ReplayScanRows());
                Assert.assertEquals(13, instance.getO3BoundaryReplayRows());

                final LongList after = snapshotTimeline(instance);
                Assert.assertEquals(
                        "the splice must neither drop a logical entry nor add one - the newest"
                                + " root it kept already sits at the frontier the seal would stamp",
                        before.size(),
                        after.size()
                );
                Assert.assertEquals(
                        "the splice is this repair's one and only timeline publication",
                        generationBefore + 1,
                        generation(instance)
                );
                Assert.assertEquals(
                        "every root sits above C, so every root is one it re-versioned",
                        HISTORY_COMMITS,
                        instance.getCheckpointRepairRootsVersioned()
                );

                // Same logical keys, new root versions, and positions the replay derived
                // as "durable rows below R plus rows emitted at or below this boundary" -
                // nothing is below R here, so each root gains the one row the correction
                // inserted underneath it.
                for (int i = 0; i < HISTORY_COMMITS; i++) {
                    assertNewRoot(before, after, i);
                    Assert.assertEquals(
                            "repaired position at index " + i,
                            i + 2,
                            after.getQuick(i * ENTRY_SIZE + ENTRY_EFFECTIVE_POSITION)
                    );
                }
                Assert.assertFalse(
                        "a published splice owes no repair marker",
                        hasRepairMarker()
                );
                // The replay emitted rows up to the newest root it re-versioned, so its output
                // reaches the spliced ladder's top: no root sits above the frontier to truncate.
                Assert.assertEquals(0, job.getStatsForTest().get(LiveViewRefreshStats.HEAD_MISS_SPLICE_FRONTIER_TRUNCATE_COUNT));
                Assert.assertEquals(0, job.getStatsForTest().get(LiveViewRefreshStats.HEAD_MISS_SPLICE_ZERO_ROW_KEEP_COUNT));
                Assert.assertEquals(0, job.getStatsForTest().get(LiveViewRefreshStats.HEAD_MISS_SPLICE_ZERO_ROW_RETIRE_COUNT));
            }

            assertQuery("select ts, sym, s from lv order by ts")
                    .expectSize()
                    .timestamp("ts")
                    .returns("ts\tsym\ts\n" +
                            "2026-01-01T00:00:05.000000Z\ta\t100.0\n" +
                            "2026-01-01T00:00:10.000000Z\ta\t101.0\n" +
                            "2026-01-01T00:00:20.000000Z\ta\t103.0\n" +
                            "2026-01-01T00:00:30.000000Z\ta\t106.0\n" +
                            "2026-01-01T00:00:40.000000Z\ta\t110.0\n" +
                            "2026-01-01T00:00:50.000000Z\ta\t115.0\n" +
                            "2026-01-01T00:01:00.000000Z\ta\t121.0\n" +
                            "2026-01-01T00:01:10.000000Z\ta\t128.0\n" +
                            "2026-01-01T00:01:20.000000Z\ta\t136.0\n" +
                            "2026-01-01T00:01:30.000000Z\ta\t145.0\n" +
                            "2026-01-01T00:01:40.000000Z\ta\t155.0\n" +
                            "2026-01-01T00:01:50.000000Z\ta\t166.0\n" +
                            "2026-01-01T00:02:00.000000Z\ta\t178.0\n");
        });
    }

    @Test
    public void testTheBoundaryBoundDeclinesADeepEofSpliceAndTruncatesInstead() throws Exception {
        // An end-of-frame repair collects every root above C rather than the handful
        // inside a finite H, so how deep the correction reaches decides how many roots the
        // splice re-versions. Past the configured bound, re-versioning them stops being
        // worth what keeping the ladder buys - a repair that deep is bounded by the rows
        // it replays long before it is bounded by its roots - and the repair drops back to
        // the truncate every out-of-order head miss took before the splice existed.
        //
        // The same bound the resume path applies, and it declines rather than fails: the
        // replacement, the output and the watermark are what they are with the splice.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 2);
        assertMemoryLeak(() -> {
            createWideRangeView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);

                appendAndRefresh(job, 5, 100);

                Assert.assertEquals(
                        "the repair must decline the splice, not publish a partial one",
                        0,
                        instance.getCheckpointRepairRootsVersioned()
                );
                // R is below every root, so the truncate finds no prefix to preserve and
                // retires outright - which is what the whole history costs once the bound
                // refuses to keep it. The post-replay seal opens a fresh one.
                Assert.assertEquals(1, entryCount(instance));
                Assert.assertFalse("a retired timeline owes no marker", hasRepairMarker());
                Assert.assertEquals(13, instance.getO3BoundaryReplayRows());
            }

            assertQuery("select ts, sym, s from lv order by ts limit -1")
                    .expectSize()
                    .timestamp("ts")
                    .returns("ts\tsym\ts\n" +
                            "2026-01-01T00:02:00.000000Z\ta\t178.0\n");
        });
    }

    @Test
    public void testACaptureThatBreachesTheRefreshMemoryLimitInvalidatesTheView() throws Exception {
        // A repair capture that does not fit cairo.live.view.refresh.memory.limit.bytes. The
        // end-of-frame splice wipes the runtime before it replays, so a breach inside its capture
        // reaches handleRefreshFailure with the window state dirty, and the mid-drain recovery
        // restores the runtime from the timeline. Before the fix, that recovery recorded a
        // refresh success and swallowed the breach. The next turn replayed the same correction
        // into the same breach, so the view never applied the late commit or anything after it,
        // and it logged only the INFO restore. The breach must end the view the way every other
        // breach of its limit does: invalidated on the turn it happens, after one attempt, with
        // the tracker's message and a CRITICAL line.
        //
        // What the capture charges fits any limit the view's cadence seals fit in, so the fault
        // supplies the breach. It is armed once the history is sealed, and from then on every
        // open of a checkpoint data segment asks the view's own tracker for more than it has
        // left. The first such open after the late commit is the capture staging its first root,
        // and the tracker refuses it with the error it raises for any allocation over the limit.
        final CaptureStagingBreach ff = new CaptureStagingBreach();
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_REFRESH_MEMORY_LIMIT_BYTES, CAPTURE_BREACH_REFRESH_MEMORY_LIMIT_BYTES);
        final LiveViewEventRecorder events = new LiveViewEventRecorder();
        assertMemoryLeak(ff, () -> {
            createWideRangeView();
            events.start();
            try {
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    final LiveViewInstance instance = buildHistory(job);
                    final long processedBefore = instance.getLastProcessedSeqTxn();
                    ff.arm(instance.getMemoryTracker());
                    try {
                        // The late row lands below every root and its frame reaches past the
                        // frontier: an end-of-frame splice, which wipes the runtime first.
                        setCurrentMicros(currentMicros + 200_000);
                        execute("INSERT INTO base VALUES ('" + timestamp(5) + "', 'a', 100)");
                        Assert.assertTrue(
                                "the breach must stop the view within " + CAPTURE_BREACH_MAX_JOB_RUNS
                                        + " refresh job runs, not replay the late commit on every one",
                                driveRefreshWithin(job, CAPTURE_BREACH_MAX_JOB_RUNS)
                        );
                    } finally {
                        // The tracker goes back to its pool with the invalidated view's runtime.
                        ff.disarm();
                    }
                    Assert.assertEquals("one breach, not one per turn", 1, ff.getBreachCount());
                    Assert.assertEquals(1, instance.getRefreshFaultCount());
                    Assert.assertTrue("a breach of the view's own limit must invalidate it", instance.isInvalid());
                    TestUtils.assertContains(
                            instance.getStateReader().getInvalidationReason(),
                            "query memory limit exceeded [workload=LIVE_VIEW_REFRESH"
                    );
                    Assert.assertEquals(
                            "an invalidated view must not consume the late commit",
                            processedBefore,
                            instance.getLastProcessedSeqTxn()
                    );
                }
                events.assertLogged(LiveViewEvent.RUNTIME_RESTORED, "[view=lv, cause=mid-drain refresh failure");
                events.assertLogged(LiveViewEvent.REFRESH_MEMORY_LIMIT_EXCEEDED, "[view=lv");
            } finally {
                events.stop();
            }

            // Nothing of the abandoned repair reached the output: the newest row is still the
            // one the history committed, without the late row's 100 in its frame.
            assertQuery("SELECT ts, sym, s FROM lv ORDER BY ts LIMIT -1")
                    .expectSize()
                    .timestamp("ts")
                    .returns("ts\tsym\ts\n" +
                            "2026-01-01T00:02:00.000000Z\ta\t78.0\n");
        });
    }

    @Test
    public void testACaptureFaultThatDoesNotClearOutlastsTheRetryCountAndExhaustsTheRetryDuration() throws Exception {
        // A repair capture that cannot stage its segment for a reason that does not clear: a
        // plain IO error, not a breach of the view's memory limit. The end-of-frame splice
        // wipes the runtime before it replays, so the fault reaches handleRefreshFailure with
        // the window state dirty, and the mid-drain recovery restores the runtime from the
        // timeline. That puts the view back where it stood before the turn, facing the same
        // late commit, so it is a retry rather than a repair. Before the fix the recovery
        // recorded a refresh success, which zeroed the flush-retry budget, and the next turn
        // replayed the late commit into the same fault: the view restored its runtime on every
        // turn forever, stayed active without applying anything past the late commit, and
        // logged only the INFO restore. Each such turn must charge the budget and log its
        // fault. The charge goes to the duration budget alone, so a transient fault gets the
        // whole duration to clear while the retry backoff paces the turns: the fault outlasts the
        // count budget, and the view invalidates once the duration runs out.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_FLUSH_RETRY_MAX, CAPTURE_FAULT_RETRY_MAX);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_FLUSH_RETRY_MAX_DURATION_MICROS, CAPTURE_FAULT_RETRY_MAX_DURATION_MICROS);
        final CaptureStagingFault ff = new CaptureStagingFault();
        final LiveViewEventRecorder events = new LiveViewEventRecorder();
        assertMemoryLeak(ff, () -> {
            createWideRangeView();
            events.start();
            try {
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    final LiveViewInstance instance = buildHistory(job);
                    final long processedBefore = instance.getLastProcessedSeqTxn();
                    ff.arm(Integer.MAX_VALUE);
                    try {
                        setCurrentMicros(currentMicros + 200_000);
                        execute("INSERT INTO base VALUES ('" + timestamp(5) + "', 'a', 100)");
                        Assert.assertTrue(
                                "a fault that does not clear must stop the view within " + CAPTURE_BREACH_MAX_JOB_RUNS
                                        + " refresh job runs, not replay the late commit on every one",
                                driveRefreshWithin(job, CAPTURE_BREACH_MAX_JOB_RUNS)
                        );
                    } finally {
                        ff.disarm();
                    }
                    Assert.assertTrue(
                            "the recovered faults must not have spent the count budget",
                            ff.getFaultCount() > CAPTURE_FAULT_RETRY_MAX
                    );
                    Assert.assertEquals("one fault per charged turn", ff.getFaultCount(), instance.getRefreshFaultCount());
                    Assert.assertEquals("the recovered faults leave the count alone", 0, instance.getFlushRetryCount());
                    Assert.assertTrue("a fault that outlives the retry budget must invalidate the view", instance.isInvalid());
                    Assert.assertEquals("flush retry budget exhausted", instance.getStateReader().getInvalidationReason());
                    Assert.assertEquals(
                            "an invalidated view must not consume the late commit",
                            processedBefore,
                            instance.getLastProcessedSeqTxn()
                    );
                }
                events.assertLogged(LiveViewEvent.RUNTIME_RESTORED, "[view=lv, cause=mid-drain refresh failure");
                events.assertLoggedRE(LiveViewEvent.REFRESH_FAILED_WINDOW_STATE_RECOVERED, LogLevel.ERROR, "\\[view=lv, retryCount=0, elapsedUs=0, " + CAPTURE_FAULT_ERROR_RE);
                final int chargedTurns = refreshRetryTurnsUntilDurationExhausts(CAPTURE_FAULT_RETRY_MAX_DURATION_MICROS);
                events.assertLoggedRE(LiveViewEvent.REFRESH_FAILED_WINDOW_STATE_RECOVERED, LogLevel.ERROR, "\\[view=lv, retryCount=0, elapsedUs=" + refreshRetryStreakMicros(chargedTurns - 1) + ", "
                        + CAPTURE_FAULT_ERROR_RE);
                events.assertLoggedRE(LiveViewEvent.REFRESH_BUDGET_EXHAUSTED, LogLevel.CRITICAL, "\\[view=lv, retryCount=0, elapsedUs=" + refreshRetryStreakMicros(chargedTurns) + ", " + CAPTURE_FAULT_ERROR_RE);
            } finally {
                events.stop();
            }

            // Nothing of the abandoned repairs reached the output: the newest row is still the
            // one the history committed, without the late row's 100 in its frame.
            assertQuery("SELECT ts, sym, s FROM lv ORDER BY ts LIMIT -1")
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tsym\ts
                            2026-01-01T00:02:00.000000Z\ta\t78.0
                            """);
        });
    }

    @Test
    public void testACaptureFaultThatDoesNotClearExhaustsTheRetryDurationAndInvalidatesTheView() throws Exception {
        // The same capture fault as above, under a retry count too large to run out. The
        // wall-clock budget measures the streak from its first failure, and the recovery used to
        // reset that start along with the count, so it never ran out either. It must run out
        // the same way the count does.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_FLUSH_RETRY_MAX, 1_000);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_FLUSH_RETRY_MAX_DURATION_MICROS, CAPTURE_FAULT_RETRY_MAX_DURATION_MICROS);
        final CaptureStagingFault ff = new CaptureStagingFault();
        assertMemoryLeak(ff, () -> {
            createWideRangeView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                final long processedBefore = instance.getLastProcessedSeqTxn();
                ff.arm(Integer.MAX_VALUE);
                try {
                    setCurrentMicros(currentMicros + 200_000);
                    execute("INSERT INTO base VALUES ('" + timestamp(5) + "', 'a', 100)");
                    Assert.assertTrue(
                            "a fault that does not clear must stop the view within " + CAPTURE_BREACH_MAX_JOB_RUNS
                                    + " refresh job runs, not replay the late commit on every one",
                            driveRefreshWithin(job, CAPTURE_BREACH_MAX_JOB_RUNS)
                    );
                } finally {
                    ff.disarm();
                }
                Assert.assertTrue("the count budget must not be what ended the view", ff.getFaultCount() < 1_000);
                Assert.assertTrue("a fault that outlives the retry budget must invalidate the view", instance.isInvalid());
                Assert.assertEquals("flush retry budget exhausted", instance.getStateReader().getInvalidationReason());
                Assert.assertEquals(processedBefore, instance.getLastProcessedSeqTxn());
            }
        });
    }

    @Test
    public void testACaptureFaultThatClearsInsideTheRetryBudgetLetsTheViewConverge() throws Exception {
        // The other side of charging the budget for a recovered turn: a fault that clears
        // before the budget runs out must still retry its way through. The capture fails on
        // four times as many turns as the count budget allows, every one of those turns restores
        // the runtime and charges the duration budget, which has an hour to run, and the turn
        // after them applies the late commit and zeroes the streak.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_FLUSH_RETRY_MAX, CAPTURE_FAULT_RETRY_MAX);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_FLUSH_RETRY_MAX_DURATION_MICROS, Micros.HOUR_MICROS);
        final CaptureStagingFault ff = new CaptureStagingFault();
        final LiveViewEventRecorder events = new LiveViewEventRecorder();
        assertMemoryLeak(ff, () -> {
            createWideRangeView();
            events.start();
            try {
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    final LiveViewInstance instance = buildHistory(job);
                    final long processedBefore = instance.getLastProcessedSeqTxn();
                    ff.arm(CAPTURE_FAULT_CLEARING_TURNS);
                    try {
                        setCurrentMicros(currentMicros + 200_000);
                        execute("INSERT INTO base VALUES ('" + timestamp(5) + "', 'a', 100)");
                        Assert.assertTrue(
                                "the late commit must apply within " + CAPTURE_BREACH_MAX_JOB_RUNS + " refresh job runs",
                                driveRefreshWithin(job, CAPTURE_BREACH_MAX_JOB_RUNS)
                        );
                    } finally {
                        ff.disarm();
                    }
                    Assert.assertEquals(CAPTURE_FAULT_CLEARING_TURNS, ff.getFaultCount());
                    Assert.assertEquals(CAPTURE_FAULT_CLEARING_TURNS, instance.getRefreshFaultCount());
                    Assert.assertFalse("a fault that clears inside the budget must not invalidate the view", instance.isInvalid());
                    Assert.assertEquals("the turn that got past the fault zeroes the streak", 0, instance.getFlushRetryCount());
                    Assert.assertEquals(Numbers.LONG_NULL, instance.getFlushRetryStartUs());
                    Assert.assertTrue("the view must apply the late commit", instance.getLastProcessedSeqTxn() > processedBefore);
                }
                events.assertLoggedRE(LiveViewEvent.REFRESH_FAILED_WINDOW_STATE_RECOVERED, LogLevel.ERROR, "\\[view=lv, retryCount=0, elapsedUs=\\d+, " + CAPTURE_FAULT_ERROR_RE);
                events.assertNotLogged(LiveViewEvent.REFRESH_FAILED_WINDOW_STATE_RECOVERED, "[view=lv, retryCount=1");
                events.assertNotLogged(LiveViewEvent.REFRESH_BUDGET_EXHAUSTED_SEED_RESUME, LiveViewEvent.REFRESH_BUDGET_EXHAUSTED_REFUSED_RESTORE, LiveViewEvent.REFRESH_BUDGET_EXHAUSTED, LiveViewEvent.REFRESH_BUDGET_EXHAUSTED_FAILED_RESTORE);
            } finally {
                events.stop();
            }

            assertQuery("SELECT ts, sym, s FROM lv ORDER BY ts")
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tsym\ts
                            2026-01-01T00:00:05.000000Z\ta\t100.0
                            2026-01-01T00:00:10.000000Z\ta\t101.0
                            2026-01-01T00:00:20.000000Z\ta\t103.0
                            2026-01-01T00:00:30.000000Z\ta\t106.0
                            2026-01-01T00:00:40.000000Z\ta\t110.0
                            2026-01-01T00:00:50.000000Z\ta\t115.0
                            2026-01-01T00:01:00.000000Z\ta\t121.0
                            2026-01-01T00:01:10.000000Z\ta\t128.0
                            2026-01-01T00:01:20.000000Z\ta\t136.0
                            2026-01-01T00:01:30.000000Z\ta\t145.0
                            2026-01-01T00:01:40.000000Z\ta\t155.0
                            2026-01-01T00:01:50.000000Z\ta\t166.0
                            2026-01-01T00:02:00.000000Z\ta\t178.0
                            """);
        });
    }

    @Test
    public void testADeepEofSpliceFitsTheRefreshMemoryLimitItsSealsFitIn() throws Exception {
        // cairo.live.view.refresh.memory.limit.bytes bounds what a view's refresh holds, and
        // a repair capture has to fit in the budget the view's seals fit in. What a capture
        // holds beyond a seal - the keys it froze at every boundary it crossed and its
        // indexes over them - replaced heap copies the view's refresh tracker never counted,
        // and it stays process memory. Charged to the view, a correction sixteen roots deep
        // would need over twice the seals' budget, and under a limit between the two its
        // capture would breach inside the O3 replay on every refresh turn: the mid-drain
        // recovery restores the runtime and reports success, so the view would replay the
        // late commit forever and apply neither it nor anything committed after it.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_REFRESH_MEMORY_LIMIT_BYTES, DEEP_SPLICE_REFRESH_MEMORY_LIMIT_BYTES);
        assertMemoryLeak(() -> {
            createWideRangeView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                final long start = ts(timestamp(0));
                for (int commit = 1; commit <= DEEP_SPLICE_COMMITS; commit++) {
                    // Key 's' || x at x microseconds past the commit's second, for x in [1, keys].
                    execute(
                            "INSERT INTO base SELECT (" + (start + commit * 10_000_000L) + " + x)::timestamp,"
                                    + " concat('s', x), x FROM long_sequence(" + DEEP_SPLICE_KEYS + ")"
                    );
                    driveRefreshToQuiescence(job);
                }
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(instance);
                Assert.assertEquals(DEEP_SPLICE_COMMITS, entryCount(instance));
                Assert.assertEquals(0, instance.getCheckpointSealFailures());

                // The late row lands below every root, and its three-minute frame reaches past
                // the frontier, so the repair is an end-of-frame splice over all sixteen.
                execute("INSERT INTO base VALUES ('" + timestamp(5) + "', 's1', 100)");
                Assert.assertTrue(
                        "the late commit must apply within " + DEEP_SPLICE_MAX_JOB_RUNS + " refresh job runs",
                        driveRefreshWithin(job, DEEP_SPLICE_MAX_JOB_RUNS)
                );
                Assert.assertFalse(instance.isInvalid());
                Assert.assertEquals(0, instance.getCheckpointSealFailures());
                Assert.assertEquals(0, instance.getCheckpointRepairFailures());
                Assert.assertEquals(
                        "the splice must re-version every root above the correction",
                        DEEP_SPLICE_COMMITS,
                        instance.getCheckpointRepairRootsVersioned()
                );
            }

            assertQuery("SELECT count() FROM lv")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            64001
                            """);
            assertQuery("SELECT ts, s FROM lv WHERE sym = 's1' ORDER BY ts")
                    .timestamp("ts")
                    .returns("""
                            ts	s
                            2026-01-01T00:00:05.000000Z	100.0
                            2026-01-01T00:00:10.000001Z	101.0
                            2026-01-01T00:00:20.000001Z	102.0
                            2026-01-01T00:00:30.000001Z	103.0
                            2026-01-01T00:00:40.000001Z	104.0
                            2026-01-01T00:00:50.000001Z	105.0
                            2026-01-01T00:01:00.000001Z	106.0
                            2026-01-01T00:01:10.000001Z	107.0
                            2026-01-01T00:01:20.000001Z	108.0
                            2026-01-01T00:01:30.000001Z	109.0
                            2026-01-01T00:01:40.000001Z	110.0
                            2026-01-01T00:01:50.000001Z	111.0
                            2026-01-01T00:02:00.000001Z	112.0
                            2026-01-01T00:02:10.000001Z	113.0
                            2026-01-01T00:02:20.000001Z	114.0
                            2026-01-01T00:02:30.000001Z	115.0
                            2026-01-01T00:02:40.000001Z	116.0
                            """);
        });
    }

    @Test
    public void testAnUnwritableMarkerDeclinesTheEofSpliceRatherThanRunningUnprotected() throws Exception {
        // The marker is what makes keeping the roots safe to attempt: between the
        // replacement commit and the publication the timeline describes output that has
        // moved, and only the marker turns a crash in there into a rebuild from the applied
        // base. A repair that cannot write one at its commit therefore retires the timeline
        // ahead of that commit - it must not splice unprotected.
        final AtomicBoolean failMarkerWrite = new AtomicBoolean(true);
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public int rename(LPSZ from, LPSZ to) {
                if (failMarkerWrite.get()
                        && Utf8s.containsAscii(to, LiveViewCheckpointLayout.REPAIRING_MARKER_FILE_NAME)) {
                    return Files.FILES_RENAME_ERR_OTHER;
                }
                return super.rename(from, to);
            }
        };
        assertMemoryLeak(ff, () -> {
            createWideRangeView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);

                appendAndRefresh(job, 5, 100);

                Assert.assertEquals(
                        "no marker, no splice",
                        0,
                        instance.getCheckpointRepairRootsVersioned()
                );
                Assert.assertEquals("a published repair owes no descriptor", 0, repairDescriptorCount());
                // The repair itself is unaffected: it read and re-emitted the same rows,
                // and only the timeline it leaves behind is the coarse one.
                Assert.assertEquals(13, instance.getO3BoundaryReplayRows());
                Assert.assertEquals(13, instance.getO3ReplayScanRows());
            }

            assertQuery("select ts, sym, s from lv order by ts limit -1")
                    .expectSize()
                    .timestamp("ts")
                    .returns("ts\tsym\ts\n" +
                            "2026-01-01T00:02:00.000000Z\ta\t178.0\n");
        });
    }

    @Test
    public void testEofLocalizedRepairYieldsAndResumesAcrossRefreshTurns() throws Exception {
        // The same end-of-frame repair as above, driven one base row per turn. Opening a
        // session for a spliceable repair is what makes the turn budget reachable here at
        // all - before it, only a repair that converged could park - so the promoted
        // runtime and the unbounded capture both have to survive a park now.
        //
        // What it finally publishes is what the single-turn run publishes: the same rows
        // read, the same rows emitted, the same splice over [C, +inf) and the same output.
        //
        // The repair marker waits for the replacement commit. A parked repair has moved
        // nothing durable, so a marker on disk through the park would only turn a restart
        // during it into a rebuild from the applied base. The turn that finishes the repair
        // writes it, immediately ahead of the commit whose window it guards.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, 1);
        // The view's committed WAL seqTxn at each marker publication, and the seqTxn the
        // published marker recorded.
        final LongList lvSeqTxnAtMarkerWrites = new LongList();
        final LongList recordedLvSeqTxns = new LongList();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public int rename(LPSZ from, LPSZ to) {
                final int result = super.rename(from, to);
                if (Utf8s.containsAscii(to, LiveViewCheckpointLayout.REPAIRING_MARKER_FILE_NAME)) {
                    lvSeqTxnAtMarkerWrites.add(engine.getTableSequencerAPI().lastTxn(engine.verifyTableName("lv")));
                    try (Path dir = new Path()) {
                        recordedLvSeqTxns.add(LiveViewCheckpointRepairMarker.readLvSeqTxn(configuration, checkpointsDir(dir)));
                    }
                }
                return result;
            }
        };
        assertMemoryLeak(ff, () -> {
            createWideRangeView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                final LongList before = snapshotTimeline(instance);
                final long generationBefore = generation(instance);
                final long processedBefore = instance.getLastProcessedSeqTxn();
                final long lvSeqTxnBefore = engine.getTableSequencerAPI().lastTxn(instance.getLiveViewToken());
                Assert.assertEquals("the cadence seals write no repair marker", 0, lvSeqTxnAtMarkerWrites.size());

                setCurrentMicros(currentMicros + 200_000);
                execute("INSERT INTO base VALUES ('" + timestamp(5) + "', 'a', 100)");
                drainWalQueue();

                int turns = 0;
                int parkedTurns = 0;
                while (turns < 64 && job.processNotificationsForTest()) {
                    turns++;
                    if (instance.getSuspendedRepair() == null) {
                        continue;
                    }
                    parkedTurns++;
                    // Nothing a reader or a restart can see moves while the repair is
                    // parked: the replacement is uncommitted, so the durable output is the
                    // pre-repair one; no generation names the staged roots; and the base
                    // range stays unconsumed. The roots the splice will re-version are
                    // still the ones the cadence wrote and still describe the output on
                    // disk, so a restart at this point restores from them.
                    Assert.assertEquals(HISTORY_COMMITS, durableRowCount(instance));
                    Assert.assertEquals(generationBefore, generation(instance));
                    Assert.assertEquals(processedBefore, instance.getLastProcessedSeqTxn());
                    Assert.assertEquals(
                            "a parked repair owns its staged files through its descriptor",
                            1,
                            repairDescriptorCount()
                    );
                    Assert.assertFalse(
                            "a parked splice has moved nothing durable, so it owes no repair marker yet",
                            hasRepairMarker()
                    );
                    Assert.assertEquals(0, lvSeqTxnAtMarkerWrites.size());
                }
                drainWalQueue();

                Assert.assertTrue("the replay must have yielded at least once", parkedTurns > 0);
                Assert.assertNull("the repair must finish", instance.getSuspendedRepair());
                Assert.assertEquals("a published repair owes no descriptor", 0, repairDescriptorCount());
                Assert.assertEquals("the finishing turn writes the marker once", 1, lvSeqTxnAtMarkerWrites.size());
                Assert.assertEquals(
                        "the marker must be durable before the replacement commits",
                        lvSeqTxnBefore,
                        lvSeqTxnAtMarkerWrites.getQuick(0)
                );
                Assert.assertEquals(
                        "the marker must record the seqTxn the replacement commit follows",
                        lvSeqTxnBefore,
                        recordedLvSeqTxns.getQuick(0)
                );
                Assert.assertTrue(
                        "the replacement must have committed after the marker",
                        engine.getTableSequencerAPI().lastTxn(instance.getLiveViewToken()) > lvSeqTxnBefore
                );
                Assert.assertFalse(
                        "the turn that finishes the repair owes the marker its clear",
                        hasRepairMarker()
                );

                // Identical to the single-turn run: the resume skips the rows its own turn
                // already folded, so no row is read, folded or emitted twice.
                Assert.assertEquals(13, instance.getO3ReplayScanRows());
                Assert.assertEquals(13, instance.getO3BoundaryReplayRows());

                final LongList after = snapshotTimeline(instance);
                Assert.assertEquals(before.size(), after.size());
                Assert.assertEquals(
                        "however many turns it took, the splice is one publication",
                        generationBefore + 1,
                        generation(instance)
                );
                for (int i = 0; i < HISTORY_COMMITS; i++) {
                    assertNewRoot(before, after, i);
                    Assert.assertEquals(
                            "repaired position at index " + i,
                            i + 2,
                            after.getQuick(i * ENTRY_SIZE + ENTRY_EFFECTIVE_POSITION)
                    );
                }
            }

            assertQuery("select ts, sym, s from lv order by ts")
                    .expectSize()
                    .timestamp("ts")
                    .returns("ts\tsym\ts\n" +
                            "2026-01-01T00:00:05.000000Z\ta\t100.0\n" +
                            "2026-01-01T00:00:10.000000Z\ta\t101.0\n" +
                            "2026-01-01T00:00:20.000000Z\ta\t103.0\n" +
                            "2026-01-01T00:00:30.000000Z\ta\t106.0\n" +
                            "2026-01-01T00:00:40.000000Z\ta\t110.0\n" +
                            "2026-01-01T00:00:50.000000Z\ta\t115.0\n" +
                            "2026-01-01T00:01:00.000000Z\ta\t121.0\n" +
                            "2026-01-01T00:01:10.000000Z\ta\t128.0\n" +
                            "2026-01-01T00:01:20.000000Z\ta\t136.0\n" +
                            "2026-01-01T00:01:30.000000Z\ta\t145.0\n" +
                            "2026-01-01T00:01:40.000000Z\ta\t155.0\n" +
                            "2026-01-01T00:01:50.000000Z\ta\t166.0\n" +
                            "2026-01-01T00:02:00.000000Z\ta\t178.0\n");
        });
    }

    @Test
    public void testRestartAfterAnEofLocalizedSpliceRestoresTheSplicedTimeline() throws Exception {
        // The restart side of the end-of-frame splice. The splice leaves every root
        // addressable and rewrites the durable output beneath them, so between the
        // replacement commit and the publication the timeline describes a materialization
        // that is no longer on disk - the window the repair marker exists to close, entered
        // from the splice's side rather than the truncate's.
        //
        // Once the splice publishes there is nothing left to protect: the corrected roots
        // describe the corrected output, the marker is cleared, and a restart restores from
        // the timeline rather than taking the conservative rebuild from the applied base.
        assertMemoryLeak(() -> {
            createWideRangeView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                appendAndRefresh(job, 5, 100);
                Assert.assertEquals(
                        "the repair must splice rather than retire",
                        HISTORY_COMMITS,
                        instance.getCheckpointRepairRootsVersioned()
                );
                Assert.assertFalse(hasRepairMarker());
            }

            engine.getLiveViewRegistry().clear();
            engine.buildViewGraphs();
            final LiveViewInstance reloaded = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(reloaded);

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                appendAndRefresh(job, 130, 13);
                Assert.assertTrue(reloaded.isCheckpointRestoreSucceeded());
                Assert.assertEquals(
                        "the restart must restore from the spliced timeline, not rebuild",
                        0,
                        reloaded.getO3BoundaryReplayRows()
                );
                Assert.assertEquals(14, reloaded.getLvRowsTotal());
            }

            // And the state it restored is the corrected one: the frame at 130s spans the
            // whole history, so its sum carries the repaired 5s row.
            assertQuery("select ts, sym, s from lv order by ts limit -1")
                    .expectSize()
                    .timestamp("ts")
                    .returns("ts\tsym\ts\n" +
                            "2026-01-01T00:02:10.000000Z\ta\t191.0\n");
        });
    }

    @Test
    public void testAHeadMissAboveTheFrontierReVersionsTheFrontierRootTheBaseLostRowsUnder() throws Exception {
        // An anchored view whose one root sits at its newest durable row T, with a tie at T the
        // runtime folded after the seal. DROP PARTITION takes T's day from the base and the view keeps
        // its rows. A commit wholly above T, unsorted within itself, takes the head-miss rebuild: the
        // anchor search rejects the root at T, whose group the tie grew, and R is T, the newest durable
        // row, below the correction C. The replacement rewrites [T, +inf) from a base without T's rows,
        // so the view loses them (questdb/questdb#8206). Its splice re-versioned only the roots at or
        // above C and kept the root at T counting 3 rows, over the 2 the view still holds at or below
        // T. The late row below the new frontier then resumed from that root, failed its row-count
        // proof and retired the timeline, and a restart refused the rebuild over the rows the base
        // lost. Re-versioned from R, the root counts 2, holds no key, and anchors the resume.
        assertTheFrontierRootTheBaseLostAnchorsTheLateRow("TIMESTAMP", "", "", null, FRONTIER_ROOT_DROP, false, false);
    }

    @Test
    public void testAHeadMissAboveTheFrontierReVersionsTheFrontierRootAfterADetachedPartition() throws Exception {
        // DETACH PARTITION takes T's day instead. It refuses the base's newest partition, so a row the
        // view's filter rejects gives T's day one above it, leaving the view's frontier at T.
        assertTheFrontierRootTheBaseLostAnchorsTheLateRow(
                "TIMESTAMP",
                "",
                " WHERE x < 1000",
                "('2026-01-03T00:00:00.000000Z', 'c', 1000.0)",
                "ALTER TABLE base DETACH PARTITION LIST '2026-01-02'",
                false,
                false
        );
    }

    @Test
    public void testAHeadMissAboveTheFrontierReVersionsTheFrontierRootInMemory() throws Exception {
        assertTheFrontierRootTheBaseLostAnchorsTheLateRow("TIMESTAMP", "IN MEMORY 60s ", "", null, FRONTIER_ROOT_DROP, false, false);
    }

    @Test
    public void testAHeadMissAboveTheFrontierReVersionsTheFrontierRootOverANanosecondBase() throws Exception {
        assertTheFrontierRootTheBaseLostAnchorsTheLateRow("TIMESTAMP_NS", "", "", null, FRONTIER_ROOT_DROP, false, false);
    }

    @Test
    public void testAHeadMissAboveTheFrontierFreezesTheFrontierRootOnTheTurnThatReadsPastIt() throws Exception {
        // The head miss replays one row a turn. The first row it reads lies above T, so the turn that
        // reads it freezes the root before it parks, and the repair publishes what the single-turn one
        // publishes.
        assertTheFrontierRootTheBaseLostAnchorsTheLateRow("TIMESTAMP", "", "", null, FRONTIER_ROOT_DROP, false, true);
    }

    @Test
    public void testAFrontierRootAHeadMissReVersionedAnchorsTheLateRowAfterARestart() throws Exception {
        // A restart between the head miss and the late row restores from the frontier's root. The late
        // row's repair then finds the root at T on disk alone, and resumes from it.
        assertTheFrontierRootTheBaseLostAnchorsTheLateRow("TIMESTAMP", "", "", null, FRONTIER_ROOT_DROP, true, false);
    }

    @Test
    public void testTheBoundaryBoundOfOneSplicesTheFrontierRootAlone() throws Exception {
        // The root at T is the one boundary the head miss re-versions, inside a bound of one.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 1);
        assertTheFrontierRootTheBaseLostAnchorsTheLateRow("TIMESTAMP", "", "", null, FRONTIER_ROOT_DROP, false, false);
    }

    @Test
    public void testTheBoundaryBoundOfZeroTruncatesTheFrontierRootAHeadMissCollects() throws Exception {
        // A bound of zero declines every splice, the one over the root at T included: the head miss
        // truncates at R, which drops that root along with every root above it, and the closing seal
        // opens a fresh history at the frontier. The late row then finds no root below it and takes the
        // head miss too, which the bound declines as well.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_MAX_CHAINED_BOUNDARIES, 0);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, FRONTIER_ROOT_CHECKPOINT_ROWS);
        final LiveViewEventRecorder events = new LiveViewEventRecorder();
        events.start();
        try {
            assertMemoryLeak(() -> {
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    final LiveViewInstance instance = seedFrontierRoot(job, "TIMESTAMP", "", anchoredFrontierRootView(""), FRONTIER_ROOT_TIE);
                    removeTheFrontierRootDay(job, instance, FRONTIER_ROOT_DROP);
                    final long versionedBefore = instance.getCheckpointRepairRootsVersioned();
                    commitFrontierRootRows(job, FRONTIER_ROOT_ROWS_ABOVE);
                    Assert.assertEquals("a declined splice re-versions no root", versionedBefore, instance.getCheckpointRepairRootsVersioned());
                    assertCheckpointLadder(instance, false, "2026-01-02T10:00:00.000000Z -> 5\n");
                    assertFrontierRootRows(FRONTIER_ROOT_ROWS_AFTER_THE_HEAD_MISS, false);
                    commitFrontierRootRows(job, FRONTIER_ROOT_LATE_ROW);
                    Assert.assertEquals(versionedBefore, instance.getCheckpointRepairRootsVersioned());
                    assertCheckpointLadder(instance, false, "2026-01-02T10:00:00.000000Z -> 6\n");
                }
                assertFrontierRootRows(FRONTIER_ROOT_ROWS_AFTER_THE_LATE_ROW, false);
                restartLiveViewsAndRecover();
                assertRestoredFromTimeline("lv");
                assertFrontierRootRows(FRONTIER_ROOT_ROWS_AFTER_THE_LATE_ROW, false);
            });
            events.assertLogged(LiveViewEvent.O3_HEAD_MISS_SPLICE_DECLINED, "[view=lv, boundaries=1, max=0, outputLowTs=2026-01-02T09:00:00.000000Z]");
            events.assertLogged(LiveViewEvent.O3_HEAD_MISS_SPLICE_DECLINED, "[view=lv, boundaries=1, max=0, outputLowTs=2026-01-02T09:10:00.000000Z]");
            events.assertNotLoggedAtLevel(LogLevel.CRITICAL);
        } finally {
            events.stop();
        }
    }

    @Test
    public void testAHeadMissAboveTheFrontierReVersionsTheFrontierRootWithPerSegmentRepairOff() throws Exception {
        // Per-segment repair off, and the commit above T reaching the next day: the knobs and the shape
        // of the fuzz run that met the stale root. The root at the frontier the head miss leaves sits in
        // the next day.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_PER_SEGMENT_ENABLED, "false");
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, FRONTIER_ROOT_CHECKPOINT_ROWS);
        final LiveViewEventRecorder events = new LiveViewEventRecorder();
        events.start();
        try {
            assertMemoryLeak(() -> {
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    final LiveViewInstance instance = seedFrontierRoot(job, "TIMESTAMP", "", anchoredFrontierRootView(""), FRONTIER_ROOT_TIE);
                    removeTheFrontierRootDay(job, instance, FRONTIER_ROOT_DROP);
                    final LongList before = snapshotTimeline(instance);
                    final long versionedBefore = instance.getCheckpointRepairRootsVersioned();
                    final LongList spliced = new LongList();
                    final StringSink captured = new StringSink();
                    probeTheSpliceAtItsClosingSeal(job, instance, spliced, captured);
                    commitFrontierRootRows(
                            job,
                            "('2026-01-02T09:30:00.000000Z', 'a', 16.0), ('2026-01-03T09:00:00.000000Z', 'a', 32.0), "
                                    + "('2026-01-02T09:20:00.000000Z', 'b', 64.0)"
                    );
                    Assert.assertEquals("the head miss re-versions the frontier root", versionedBefore + 1, instance.getCheckpointRepairRootsVersioned());
                    assertTheFrontierRootSplice(before, spliced, captured, 2, 0);
                    assertCheckpointLadder(instance, false, """
                            2026-01-02T09:00:00.000000Z -> 2
                            2026-01-03T09:00:00.000000Z -> 5
                            """);
                    Assert.assertEquals("[0,1]", checkpointTimelineIds(instance).toString());
                    assertFrontierRootRows("""
                            ts\tsym\tx\ts
                            2026-01-01T09:00:00.000000Z\ta\t1.0\t1.0
                            2026-01-02T08:00:00.000000Z\tb\t2.0\t2.0
                            2026-01-02T09:20:00.000000Z\tb\t64.0\t64.0
                            2026-01-02T09:30:00.000000Z\ta\t16.0\t16.0
                            2026-01-03T09:00:00.000000Z\ta\t32.0\t32.0
                            """, false);
                    commitTheLateRowOverTheFrontierRoot(job, FRONTIER_ROOT_LATE_ROW, """
                            2026-01-02T09:00:00.000000Z -> 2
                            2026-01-03T09:00:00.000000Z -> 6
                            """, false);
                }
                final String rows = """
                        ts\tsym\tx\ts
                        2026-01-01T09:00:00.000000Z\ta\t1.0\t1.0
                        2026-01-02T08:00:00.000000Z\tb\t2.0\t2.0
                        2026-01-02T09:10:00.000000Z\ta\t128.0\t128.0
                        2026-01-02T09:20:00.000000Z\tb\t64.0\t64.0
                        2026-01-02T09:30:00.000000Z\ta\t16.0\t144.0
                        2026-01-03T09:00:00.000000Z\ta\t32.0\t32.0
                        """;
                assertFrontierRootRows(rows, false);
                assertFrontierRootRowsAboveTMatchTheBase("");
                restartLiveViewsAndRecover();
                assertRestoredFromTimeline("lv");
                assertFrontierRootRows(rows, false);
            });
            events.assertNotLoggedAtLevel(LogLevel.CRITICAL);
        } finally {
            events.stop();
        }
    }

    @Test
    public void testAHeadMissAboveTheFrontierReVersionsTheFrontierRootItsTieGrew() throws Exception {
        // No removal: the root at T only lacks the tie. The head miss re-emits the rows at T, so it
        // re-versions the root counting the tie, and the closing seal, whose batch reaches back to T,
        // replaces it with the frontier's own root.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, FRONTIER_ROOT_CHECKPOINT_ROWS);
        final LiveViewEventRecorder events = new LiveViewEventRecorder();
        events.start();
        try {
            assertMemoryLeak(() -> {
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    final LiveViewInstance instance = seedFrontierRoot(job, "TIMESTAMP", "", anchoredFrontierRootView(""), FRONTIER_ROOT_TIE);
                    final LongList before = snapshotTimeline(instance);
                    final long versionedBefore = instance.getCheckpointRepairRootsVersioned();
                    final LongList spliced = new LongList();
                    final StringSink captured = new StringSink();
                    probeTheSpliceAtItsClosingSeal(job, instance, spliced, captured);
                    commitFrontierRootRows(job, FRONTIER_ROOT_ROWS_ABOVE);
                    Assert.assertEquals("the head miss re-versions the frontier root", versionedBefore + 1, instance.getCheckpointRepairRootsVersioned());
                    // At T the replay holds a and b, which the root images complete.
                    assertTheFrontierRootSplice(before, spliced, captured, 4, 2);
                    assertCheckpointLadder(instance, false, "2026-01-02T10:00:00.000000Z -> 7\n");
                    Assert.assertEquals("[1]", checkpointTimelineIds(instance).toString());
                }
                final String rows = """
                        ts\tsym\tx\ts
                        2026-01-01T09:00:00.000000Z\ta\t1.0\t1.0
                        2026-01-02T08:00:00.000000Z\tb\t2.0\t2.0
                        2026-01-02T09:00:00.000000Z\ta\t4.0\t4.0
                        2026-01-02T09:00:00.000000Z\tb\t8.0\t10.0
                        2026-01-02T09:20:00.000000Z\tb\t64.0\t74.0
                        2026-01-02T09:30:00.000000Z\ta\t16.0\t20.0
                        2026-01-02T10:00:00.000000Z\ta\t32.0\t52.0
                        """;
                assertFrontierRootRows(rows, false);
                assertSqlCursors(
                        "SELECT ts, sym, x, " + FRONTIER_ROOT_ORACLE_SUM + " FROM base ORDER BY ts, sym",
                        "SELECT ts, sym, x, s FROM lv ORDER BY ts, sym"
                );
                restartLiveViewsAndRecover();
                assertRestoredFromTimeline("lv");
                assertFrontierRootRows(rows, false);
            });
            events.assertNotLoggedAtLevel(LogLevel.CRITICAL);
        } finally {
            events.stop();
        }
    }

    @Test
    public void testAFilteredHeadMissAboveTheFrontierReVersionsTheFrontierRootItsTieGrew() throws Exception {
        // The filter rejects every row of the commit above T, so the head miss re-emits the rows at T
        // alone and its closing seal only re-stamps the head on the root at T: that root stays the
        // newest. Kept as the cadence sealed it, it counted 3 rows of the 4 the view holds at or below
        // T, and a restart that restored from it failed its row count and rebuilt from the base.
        assertTheFilteredFrontierRootCountsItsTie(false);
    }

    @Test
    public void testAFilteredHeadMissAboveTheFrontierFreezesTheFrontierRootAtTheEndOfItsReplay() throws Exception {
        // The same head miss one row a turn. No row the replay folds lies above T, so no turn that
        // parks has frozen the root: the end of the replay freezes it.
        assertTheFilteredFrontierRootCountsItsTie(true);
    }

    @Test
    public void testAHeadMissAboveTheFrontierKeepsTheRootBelowTheFrontierRoot() throws Exception {
        // A root below R, at 2026-01-01T09:00, and the cadence's root at T above it. The anchor search
        // rejects the root at T and anchors on the one below, but a resume from there reads the row
        // of c at 12:00 as well, so the head miss from T's day is the cheaper repair. The splice
        // re-versions the root at T and leaves the one below R as the seed sealed it.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, FRONTIER_ROOT_CHECKPOINT_ROWS);
        final LiveViewEventRecorder events = new LiveViewEventRecorder();
        events.start();
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO base VALUES ('2026-01-01T09:00:00.000000Z', 'a', 1.0)");
                drainWalQueue();
                execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + anchoredFrontierRootView(""));
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    driveSeedToCompletion(job, "lv");
                    final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                    Assert.assertNotNull(instance);
                    assertCheckpointLadder(instance, false, "2026-01-01T09:00:00.000000Z -> 1\n");
                    // Past the duration cadence, so this commit seals a root at its newest row, T.
                    setCurrentMicros(currentMicros + DURATION_CADENCE_ELAPSED_MICROS);
                    commitFrontierRootRows(
                            job,
                            "('2026-01-01T12:00:00.000000Z', 'c', 1.0), ('2026-01-02T08:00:00.000000Z', 'b', 2.0), "
                                    + "('2026-01-02T09:00:00.000000Z', 'a', 4.0)"
                    );
                    commitFrontierRootRows(job, FRONTIER_ROOT_TIE);
                    execute(FRONTIER_ROOT_DROP);
                    drainWalQueue();
                    driveRefreshToQuiescence(job);
                    assertCheckpointLadder(instance, false, """
                            2026-01-01T09:00:00.000000Z -> 1
                            2026-01-02T09:00:00.000000Z -> 4
                            """);
                    final LongList before = snapshotTimeline(instance);
                    final long versionedBefore = instance.getCheckpointRepairRootsVersioned();
                    final LongList spliced = new LongList();
                    probeTheSpliceAtItsClosingSeal(job, instance, spliced, new StringSink());
                    commitFrontierRootRows(job, FRONTIER_ROOT_ROWS_ABOVE);
                    Assert.assertEquals("the head miss re-versions the frontier root alone", versionedBefore + 1, instance.getCheckpointRepairRootsVersioned());
                    Assert.assertEquals(2 * ENTRY_SIZE, spliced.size());
                    assertSameRoot(before, spliced, 0);
                    assertNewRoot(before, spliced, 1);
                    Assert.assertEquals(
                            "the frontier root counts the rows the view keeps below T: a, c and b",
                            3,
                            spliced.getQuick(ENTRY_SIZE + ENTRY_EFFECTIVE_POSITION)
                    );
                    assertCheckpointLadder(instance, false, """
                            2026-01-01T09:00:00.000000Z -> 1
                            2026-01-02T09:00:00.000000Z -> 3
                            2026-01-02T10:00:00.000000Z -> 6
                            """);
                    commitTheLateRowOverTheFrontierRoot(job, FRONTIER_ROOT_LATE_ROW, """
                            2026-01-01T09:00:00.000000Z -> 1
                            2026-01-02T09:00:00.000000Z -> 3
                            2026-01-02T10:00:00.000000Z -> 7
                            """, false);
                }
                final String rows = """
                        ts\tsym\tx\ts
                        2026-01-01T09:00:00.000000Z\ta\t1.0\t1.0
                        2026-01-01T12:00:00.000000Z\tc\t1.0\t1.0
                        2026-01-02T08:00:00.000000Z\tb\t2.0\t2.0
                        2026-01-02T09:10:00.000000Z\ta\t128.0\t128.0
                        2026-01-02T09:20:00.000000Z\tb\t64.0\t64.0
                        2026-01-02T09:30:00.000000Z\ta\t16.0\t144.0
                        2026-01-02T10:00:00.000000Z\ta\t32.0\t176.0
                        """;
                assertFrontierRootRows(rows, false);
                assertFrontierRootRowsAboveTMatchTheBase("");
                restartLiveViewsAndRecover();
                assertRestoredFromTimeline("lv");
                assertFrontierRootRows(rows, false);
            });
            // The late row's resume anchored on the root at T, checkpoint 1, not the one below it.
            events.assertLoggedRE(LiveViewEvent.O3_RESUME_REPLAY_COMPLETED, "\\[view=lv, advanceTo=\\d+, anchorCheckpointId=1, anchorMaxTs="
                    + ts(FRONTIER_ROOT_TS) + ",");
            events.assertNotLoggedAtLevel(LogLevel.CRITICAL);
        } finally {
            events.stop();
        }
    }

    @Test
    public void testARangeHeadMissAboveTheFrontierReVersionsTheFrontierRoot() throws Exception {
        // The bounded RANGE arm: the grown tie withholds the frontier, so the head miss localizes
        // behind an end-of-frame bound from R - W, and the splice re-versions the root at T with an
        // empty ring, the base holding no row in [R - W, T].
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, FRONTIER_ROOT_CHECKPOINT_ROWS);
        final String rangeSum = "sum(x) OVER (PARTITION BY sym ORDER BY ts RANGE BETWEEN '1' HOUR PRECEDING AND CURRENT ROW) AS s";
        final LiveViewEventRecorder events = new LiveViewEventRecorder();
        events.start();
        try {
            assertMemoryLeak(() -> {
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    final LiveViewInstance instance = seedFrontierRoot(job, "TIMESTAMP", "", "SELECT ts, sym, x, " + rangeSum + " FROM base", FRONTIER_ROOT_TIE);
                    removeTheFrontierRootDay(job, instance, FRONTIER_ROOT_DROP);
                    final LongList before = snapshotTimeline(instance);
                    final long versionedBefore = instance.getCheckpointRepairRootsVersioned();
                    final LongList spliced = new LongList();
                    final StringSink captured = new StringSink();
                    probeTheSpliceAtItsClosingSeal(job, instance, spliced, captured);
                    commitFrontierRootRows(job, FRONTIER_ROOT_ROWS_ABOVE);
                    Assert.assertEquals("the head miss re-versions the frontier root", versionedBefore + 1, instance.getCheckpointRepairRootsVersioned());
                    Assert.assertEquals("windowCaptures=0 windowIncremental=0 windowKeys=0 functionCaptures=1 functionKeys=0", captured.toString());
                    Assert.assertEquals(ENTRY_SIZE, spliced.size());
                    assertNewRoot(before, spliced, 0);
                    Assert.assertEquals(2, spliced.getQuick(ENTRY_EFFECTIVE_POSITION));
                    assertCheckpointLadder(instance, false, """
                            2026-01-02T09:00:00.000000Z -> 2
                            2026-01-02T10:00:00.000000Z -> 5
                            """);
                    assertFrontierRootRows(FRONTIER_ROOT_ROWS_AFTER_THE_HEAD_MISS, false);
                    commitTheLateRowOverTheFrontierRoot(job, FRONTIER_ROOT_LATE_ROW, """
                            2026-01-02T09:00:00.000000Z -> 2
                            2026-01-02T10:00:00.000000Z -> 6
                            """, false);
                }
                assertFrontierRootRows(FRONTIER_ROOT_ROWS_AFTER_THE_LATE_ROW, false);
                assertSqlCursors(
                        "SELECT * FROM (SELECT ts, sym, x, " + rangeSum + " FROM base) WHERE ts > '" + FRONTIER_ROOT_TS + "' ORDER BY ts, sym",
                        "SELECT ts, sym, x, s FROM lv WHERE ts > '" + FRONTIER_ROOT_TS + "' ORDER BY ts, sym"
                );
                restartLiveViewsAndRecover();
                assertRestoredFromTimeline("lv");
                assertFrontierRootRows(FRONTIER_ROOT_ROWS_AFTER_THE_LATE_ROW, false);
            });
            events.assertNotLoggedAtLevel(LogLevel.CRITICAL);
        } finally {
            events.stop();
        }
    }

    @Test
    public void testAZeroRowHeadMissAboveTheFrontierReVersionsTheFrontierRootItsFrontierTruncateDrops() throws Exception {
        // The filter rejects every row of the commit above T, and the base lost T's day: the head miss
        // emits no row and its replacement leaves the view's newest row at 08:00, below R. The splice
        // re-versions the root at T, which sits above that frontier, so the frontier truncate drops it
        // and the seal puts the frontier's own root on the state derived there.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, FRONTIER_ROOT_CHECKPOINT_ROWS);
        final LiveViewEventRecorder events = new LiveViewEventRecorder();
        events.start();
        try {
            assertMemoryLeak(() -> {
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    final LiveViewInstance instance = seedFrontierRoot(job, "TIMESTAMP", "", anchoredFrontierRootView(" WHERE x < 50"), FRONTIER_ROOT_TIE);
                    removeTheFrontierRootDay(job, instance, FRONTIER_ROOT_DROP);
                    final long versionedBefore = instance.getCheckpointRepairRootsVersioned();
                    final long truncatesBefore = job.getStatsForTest().get(LiveViewRefreshStats.HEAD_MISS_SPLICE_FRONTIER_TRUNCATE_COUNT);
                    commitFrontierRootRows(
                            job,
                            "('2026-01-02T09:30:00.000000Z', 'a', 160.0), ('2026-01-02T10:00:00.000000Z', 'a', 320.0), "
                                    + "('2026-01-02T09:20:00.000000Z', 'b', 640.0)"
                    );
                    Assert.assertEquals("the head miss re-versions the frontier root", versionedBefore + 1, instance.getCheckpointRepairRootsVersioned());
                    Assert.assertEquals(truncatesBefore + 1, job.getStatsForTest().get(LiveViewRefreshStats.HEAD_MISS_SPLICE_FRONTIER_TRUNCATE_COUNT));
                    assertCheckpointLadder(instance, false, "2026-01-02T08:00:00.000000Z -> 2\n");
                    Assert.assertEquals(ts("2026-01-02T08:00:00.000000Z"), instance.getHeadCheckpointMaxTs());
                }
                final String rows = """
                        ts\tsym\tx\ts
                        2026-01-01T09:00:00.000000Z\ta\t1.0\t1.0
                        2026-01-02T08:00:00.000000Z\tb\t2.0\t2.0
                        """;
                assertFrontierRootRows(rows, false);
                restartLiveViewsAndRecover();
                assertRestoredFromTimeline("lv");
                assertFrontierRootRows(rows, false);
            });
            events.assertNotLoggedAtLevel(LogLevel.CRITICAL);
        } finally {
            events.stop();
        }
    }

    @Test
    public void testTheKeyBudgetKeepsTheFrontierRootTheReplayReadTheKeysOf() throws Exception {
        // Anchored rank and lag image every key at every boundary they chain over, and the head miss
        // prices that against the rows its replay reads. At T the replay holds a and b: 2 keys for each
        // function, 4 in all, against the 6 rows of T's day, so the splice keeps the frontier root.
        assertTheKeyBudgetPricesTheFrontierRoot(FRONTIER_ROOT_TIE, "2026-01-02T10:00:00.000000Z -> 7\n", null);
    }

    @Test
    public void testTheKeyBudgetDeclinesTheFrontierRootTheReplayHoldsMoreKeysThanRowsAt() throws Exception {
        // Eight ties at T, on b to i: at T the replay holds 9 keys, 18 for the two functions, against
        // the 13 rows of T's day. The price refuses the frontier root, the only boundary, so the head
        // miss truncates at R, which retires the timeline, and the closing seal opens a fresh one.
        final StringSink ties = new StringSink();
        for (char sym = 'b'; sym <= 'i'; sym++) {
            ties.put(ties.length() > 0 ? ", " : "").put("('").put(FRONTIER_ROOT_TS).put("', '").put(sym).put("', 8.0)");
        }
        assertTheKeyBudgetPricesTheFrontierRoot(
                ties.toString(),
                "2026-01-02T10:00:00.000000Z -> 14\n",
                "live view O3 head miss declined the checkpoint splice, truncating instead [view=lv, boundaries=1, frozenRoots=0, "
                        + "boundaryKeys=18, imagedKeys=0, keyBudget=13, replayScanRows=13, outputLowTs=2026-01-02T09:00:00.000000Z]"
        );
    }

    @Test
    public void testACaptureFaultAtTheFrontierRootRestoresTheRuntimeAndRepeatsTheHeadMiss() throws Exception {
        // The splice of a head miss above T stages a data segment for the root at T, where a splice
        // over the roots at or above C staged none. A capture that cannot open it fails the turn ahead
        // of the replacement commit, as every capture fault does: the turn is charged, the mid-drain
        // recovery restores the runtime from the timeline, and the commit stays unconsumed. The next
        // turn repeats the head miss, which re-versions the root.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, FRONTIER_ROOT_CHECKPOINT_ROWS);
        final CaptureStagingFault ff = new CaptureStagingFault();
        final LiveViewEventRecorder events = new LiveViewEventRecorder();
        assertMemoryLeak(ff, () -> {
            events.start();
            try {
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    final LiveViewInstance instance = seedFrontierRoot(job, "TIMESTAMP", "", anchoredFrontierRootView(""), FRONTIER_ROOT_TIE);
                    removeTheFrontierRootDay(job, instance, FRONTIER_ROOT_DROP);
                    final long processedBefore = instance.getLastProcessedSeqTxn();
                    final long versionedBefore = instance.getCheckpointRepairRootsVersioned();
                    ff.arm(1);
                    try {
                        setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                        execute("INSERT INTO base VALUES " + FRONTIER_ROOT_ROWS_ABOVE);
                        drainWalQueue();
                        for (int pass = 0; pass < REFRESH_QUIESCENCE_PASSES && ff.getFaultCount() == 0; pass++) {
                            setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                            drainWalQueue();
                            job.run();
                        }
                    } finally {
                        ff.disarm();
                    }
                    Assert.assertEquals("the capture staging the frontier root meets the fault", 1, ff.getFaultCount());
                    Assert.assertEquals("the faulting turn is charged", 1, instance.getRefreshFaultCount());
                    Assert.assertFalse(instance.isInvalid());
                    Assert.assertEquals("the faulting turn must not consume the commit", processedBefore, instance.getLastProcessedSeqTxn());
                    Assert.assertEquals(versionedBefore, instance.getCheckpointRepairRootsVersioned());
                    assertCheckpointLadder(instance, false, FRONTIER_ROOT_TS + " -> 3\n");
                    assertFrontierRootRows(FRONTIER_ROOT_ROWS_FROZEN, false);

                    driveRefreshToQuiescence(job);
                    Assert.assertEquals("the repeated head miss re-versions the frontier root", versionedBefore + 1, instance.getCheckpointRepairRootsVersioned());
                    assertCheckpointLadder(instance, false, """
                            2026-01-02T09:00:00.000000Z -> 2
                            2026-01-02T10:00:00.000000Z -> 5
                            """);
                    assertFrontierRootRows(FRONTIER_ROOT_ROWS_AFTER_THE_HEAD_MISS, false);
                    commitTheLateRowOverTheFrontierRoot(job, FRONTIER_ROOT_LATE_ROW, """
                            2026-01-02T09:00:00.000000Z -> 2
                            2026-01-02T10:00:00.000000Z -> 6
                            """, false);
                    Assert.assertEquals("one charged turn", 1, instance.getRefreshFaultCount());
                }
                assertFrontierRootRows(FRONTIER_ROOT_ROWS_AFTER_THE_LATE_ROW, false);
                events.assertLogged(LiveViewEvent.RUNTIME_RESTORED, "[view=lv, cause=mid-drain refresh failure");
                events.assertLoggedRE(LiveViewEvent.REFRESH_FAILED_WINDOW_STATE_RECOVERED, LogLevel.ERROR, "\\[view=lv, retryCount=0, elapsedUs=0, " + CAPTURE_FAULT_ERROR_RE);
                events.assertNotLoggedAtLevel(LogLevel.CRITICAL);
            } finally {
                events.stop();
            }
        });
    }

    @Test
    public void testLaggingRangeFrameSplicesOnTheLookBehindAlone() throws Exception {
        // The same splice as testLocalizedO3ReplaySplicesTheTimelineInPlace, over a frame
        // ending 10s below its own row. Both bounds are functions of W and nothing else, so
        // every count below is the one that test measures on the same W: the scan reads the
        // same 6 rows and the rebuild re-emits the same 4. The lag only removes rows from
        // the affected set - output at 30s is re-emitted with the value it already had,
        // because its frame [0s, 20s] never reached the change at 25s.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute(
                    "CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM NOW AS " +
                            "SELECT ts, sym, sum(x) OVER (" +
                            "PARTITION BY sym ORDER BY ts RANGE BETWEEN '30' SECOND PRECEDING AND '10' SECOND PRECEDING" +
                            ") s FROM base"
            );
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                final LongList before = snapshotTimeline(instance);
                final long generationBefore = generation(instance);

                appendAndRefresh(job, 25, 100);

                Assert.assertEquals("no anchor survives below the change", 0, instance.getO3ResumeReplayRows());
                Assert.assertEquals("the rebuild must stop at H", 6, instance.getO3ReplayScanRows());
                Assert.assertEquals("the rebuild must re-emit [R, H) only", 4, instance.getO3BoundaryReplayRows());
                Assert.assertEquals(
                        "a spliced timeline keeps every logical entry it had",
                        HISTORY_COMMITS,
                        entryCount(instance)
                );
                Assert.assertEquals(generationBefore + 1, generation(instance));

                final LongList after = snapshotTimeline(instance);
                // Prefix (10s, 20s): below the correction floor, so nothing about them moved.
                assertSameRoot(before, after, 0);
                assertSameRoot(before, after, 1);
                // Repaired interval (30s, 40s, 50s), converged suffix (60s) reused.
                assertNewRoot(before, after, 2);
                assertNewRoot(before, after, 3);
                assertNewRoot(before, after, 4);
                assertSameRoot(before, after, 5);
            }
            assertNoRefreshFaults("lv");

            // The oracle: 30s reads [0s, 20s] and is unmoved, 40s reads [10s, 30s] and 50s
            // reads [20s, 40s], so those two are the only outputs the change reaches - the
            // frame at 60s starts at 30s, above it. The earliest row's frame is empty.
            assertQuery("select ts, sym, s from lv order by ts")
                    .expectSize()
                    .timestamp("ts")
                    .returns("ts\tsym\ts\n" +
                            "2026-01-01T00:00:10.000000Z\ta\tnull\n" +
                            "2026-01-01T00:00:20.000000Z\ta\t1.0\n" +
                            "2026-01-01T00:00:25.000000Z\ta\t1.0\n" +
                            "2026-01-01T00:00:30.000000Z\ta\t3.0\n" +
                            "2026-01-01T00:00:40.000000Z\ta\t106.0\n" +
                            "2026-01-01T00:00:50.000000Z\ta\t109.0\n" +
                            "2026-01-01T00:01:00.000000Z\ta\t12.0\n" +
                            "2026-01-01T00:01:10.000000Z\ta\t15.0\n" +
                            "2026-01-01T00:01:20.000000Z\ta\t18.0\n" +
                            "2026-01-01T00:01:30.000000Z\ta\t21.0\n" +
                            "2026-01-01T00:01:40.000000Z\ta\t24.0\n" +
                            "2026-01-01T00:01:50.000000Z\ta\t27.0\n" +
                            "2026-01-01T00:02:00.000000Z\ta\t30.0\n");
        });
    }

    @Test
    public void testLaggingRangeLastValueSplicesOnTheFrameWidth() throws Exception {
        // last_value over a lagging RANGE frame, which took the whole-history rebuild until
        // the RANGE-frame implementations declared frame-local state. It accumulates nothing -
        // it emits the newest base row at or below t - 5s - but its ring is still evicted at
        // the frame's own start, so the state is a function of the rows in [t - 30s, t] and
        // the width bounds the repair on both sides exactly as it does for the sum over the
        // same frame above: the scan reads the same 6 rows and the rebuild re-emits the same
        // 4. The lag is 5s rather than 10s so the change at 25s actually reaches an output -
        // a row inserted off the 10s grid is the newest row below t - 10s for no t on it.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute(
                    "CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM NOW AS " +
                            "SELECT ts, sym, last_value(x) OVER (" +
                            "PARTITION BY sym ORDER BY ts RANGE BETWEEN '30' SECOND PRECEDING AND '5' SECOND PRECEDING" +
                            ") l FROM base"
            );
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                final LongList before = snapshotTimeline(instance);
                final long generationBefore = generation(instance);

                appendAndRefresh(job, 25, 100);

                Assert.assertEquals("no anchor survives below the change", 0, instance.getO3ResumeReplayRows());
                Assert.assertEquals("the rebuild must stop at H", 6, instance.getO3ReplayScanRows());
                Assert.assertEquals("the rebuild must re-emit [R, H) only", 4, instance.getO3BoundaryReplayRows());
                Assert.assertEquals(
                        "a spliced timeline keeps every logical entry it had",
                        HISTORY_COMMITS,
                        entryCount(instance)
                );
                Assert.assertEquals(generationBefore + 1, generation(instance));

                // The prefix and the converged suffix keep their payload roots by page
                // identity, which is what separates the localized repair from the
                // whole-history rebuild this shape took before: that one versions every root.
                final LongList after = snapshotTimeline(instance);
                assertSameRoot(before, after, 0);
                assertSameRoot(before, after, 1);
                assertNewRoot(before, after, 2);
                assertNewRoot(before, after, 3);
                assertNewRoot(before, after, 4);
                assertSameRoot(before, after, 5);
            }
            assertNoRefreshFaults("lv");

            // The oracle: every row emits the newest row in [t - 30s, t - 5s]. The insert at
            // 25s is that row for 30s alone - 40s reads 30s both before and after - so it is
            // the only output the change moves, and the repair's interval covers it.
            assertQuery("select ts, sym, l from lv order by ts")
                    .expectSize()
                    .timestamp("ts")
                    .returns("ts\tsym\tl\n" +
                            "2026-01-01T00:00:10.000000Z\ta\tnull\n" +
                            "2026-01-01T00:00:20.000000Z\ta\t1\n" +
                            "2026-01-01T00:00:25.000000Z\ta\t2\n" +
                            "2026-01-01T00:00:30.000000Z\ta\t100\n" +
                            "2026-01-01T00:00:40.000000Z\ta\t3\n" +
                            "2026-01-01T00:00:50.000000Z\ta\t4\n" +
                            "2026-01-01T00:01:00.000000Z\ta\t5\n" +
                            "2026-01-01T00:01:10.000000Z\ta\t6\n" +
                            "2026-01-01T00:01:20.000000Z\ta\t7\n" +
                            "2026-01-01T00:01:30.000000Z\ta\t8\n" +
                            "2026-01-01T00:01:40.000000Z\ta\t9\n" +
                            "2026-01-01T00:01:50.000000Z\ta\t10\n" +
                            "2026-01-01T00:02:00.000000Z\ta\t11\n");
        });
    }

    @Test
    public void testStatelessLastValueSplicesTheChangedRowAlone() throws Exception {
        // last_value over a frame ending at the current row, which is the whole of the
        // view: the call reads the argument off the row it was handed, so it holds no
        // checkpoint state and the view seals an empty function set. The bounds are the
        // cheapest the system can express - L = R, so the replay emits from the first row
        // it scans and warms nothing up, and H = changeMaxTs + 1, so it stops on the
        // changed row's own timestamp tie. That is one row read and one row re-emitted;
        // withhold the empty extent and the same change takes the resume from the sealed
        // boundary below it, which replays 11 of the 13 rows in the base.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute(
                    "CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM NOW AS " +
                            "SELECT ts, sym, last_value(x) OVER (" +
                            "PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW" +
                            ") l FROM base"
            );
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                final LongList before = snapshotTimeline(instance);
                final long generationBefore = generation(instance);

                appendAndRefresh(job, 25, 100);

                Assert.assertEquals("no anchor survives below the change", 0, instance.getO3ResumeReplayRows());
                Assert.assertEquals("the rebuild must stop at changeMaxTs + 1", 1, instance.getO3ReplayScanRows());
                Assert.assertEquals("the rebuild must re-emit the changed row alone", 1, instance.getO3BoundaryReplayRows());
                Assert.assertEquals(generationBefore + 1, generation(instance));

                // H sits inside the changed row's own timestamp tie, below the next sealed
                // boundary at 30s, so the repaired interval contains no logical entry at all:
                // every root the history built keeps its payload by page identity and none is
                // versioned. That is the sharpest form of the localization - a resume from
                // the boundary at 20s would version every root above it.
                final LongList after = snapshotTimeline(instance);
                Assert.assertEquals(
                        "a spliced timeline keeps every logical entry it had",
                        HISTORY_COMMITS,
                        entryCount(instance)
                );
                for (int i = 0; i < HISTORY_COMMITS; i++) {
                    assertSameRoot(before, after, i);
                }
            }
            assertNoRefreshFaults("lv");

            // The oracle: the projection the call reduces to. Every row emits its own x,
            // which is what makes the repair's forward influence zero.
            assertQuery("select ts, sym, l from lv order by ts")
                    .expectSize()
                    .timestamp("ts")
                    .returns("ts\tsym\tl\n" +
                            "2026-01-01T00:00:10.000000Z\ta\t1\n" +
                            "2026-01-01T00:00:20.000000Z\ta\t2\n" +
                            "2026-01-01T00:00:25.000000Z\ta\t100\n" +
                            "2026-01-01T00:00:30.000000Z\ta\t3\n" +
                            "2026-01-01T00:00:40.000000Z\ta\t4\n" +
                            "2026-01-01T00:00:50.000000Z\ta\t5\n" +
                            "2026-01-01T00:01:00.000000Z\ta\t6\n" +
                            "2026-01-01T00:01:10.000000Z\ta\t7\n" +
                            "2026-01-01T00:01:20.000000Z\ta\t8\n" +
                            "2026-01-01T00:01:30.000000Z\ta\t9\n" +
                            "2026-01-01T00:01:40.000000Z\ta\t10\n" +
                            "2026-01-01T00:01:50.000000Z\ta\t11\n" +
                            "2026-01-01T00:02:00.000000Z\ta\t12\n");
        });
    }

    @Test
    public void testCostPrefersTheSpliceOverASurvivingAnchor() throws Exception {
        // Every logical root retained, which is the shape the versioned timeline makes
        // ordinary: a sealed predecessor almost always sits below a correction, here at
        // 20s under a change at 25s. Resuming from it because it exists replays every
        // row above it - 11 of the 13 in the base - while the dependency interval is two
        // frame widths wide however old the correction and however long the view has
        // been running. The plan prices both and takes the splice.
        assertMemoryLeak(() -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job, 12);
                final LongList before = snapshotTimeline(instance);
                final long generationBefore = generation(instance);

                appendAndRefresh(job, 25, 100);

                Assert.assertEquals(
                        "an anchor at 20s qualifies for the resume and must lose on price",
                        0,
                        instance.getO3ResumeReplayRows()
                );
                Assert.assertEquals("the rebuild must stop at H", 6, instance.getO3ReplayScanRows());
                Assert.assertEquals("the rebuild must re-emit [R, H) only", 4, instance.getO3BoundaryReplayRows());
                Assert.assertEquals(
                        "a spliced timeline keeps every logical entry it had",
                        12,
                        entryCount(instance)
                );
                Assert.assertEquals(generationBefore + 1, generation(instance));

                final LongList after = snapshotTimeline(instance);
                // Prefix (10s, 20s) reused, including the 20s root the resume would have
                // restored from and then superseded.
                assertSameRoot(before, after, 0);
                assertSameRoot(before, after, 1);
                // Repaired interval (30s, 40s, 50s).
                for (int i = 2; i <= 4; i++) {
                    assertNewRoot(before, after, i);
                }
                // Converged suffix (60s through 120s): seven roots a resume would have
                // recomputed and re-emitted, reused here by page identity with only
                // their cumulative positions moved by the one inserted row.
                for (int i = 5; i < 12; i++) {
                    assertSameRoot(before, after, i);
                    Assert.assertEquals(
                            "suffix position at index " + i,
                            i + 2,
                            after.getQuick(i * ENTRY_SIZE + ENTRY_EFFECTIVE_POSITION)
                    );
                }
            }

            assertQuery("select ts, sym, s from lv order by ts")
                    .expectSize()
                    .timestamp("ts")
                    .returns("ts\tsym\ts\n" +
                            "2026-01-01T00:00:10.000000Z\ta\t1.0\n" +
                            "2026-01-01T00:00:20.000000Z\ta\t3.0\n" +
                            "2026-01-01T00:00:25.000000Z\ta\t103.0\n" +
                            "2026-01-01T00:00:30.000000Z\ta\t106.0\n" +
                            "2026-01-01T00:00:40.000000Z\ta\t110.0\n" +
                            "2026-01-01T00:00:50.000000Z\ta\t114.0\n" +
                            "2026-01-01T00:01:00.000000Z\ta\t18.0\n" +
                            "2026-01-01T00:01:10.000000Z\ta\t22.0\n" +
                            "2026-01-01T00:01:20.000000Z\ta\t26.0\n" +
                            "2026-01-01T00:01:30.000000Z\ta\t30.0\n" +
                            "2026-01-01T00:01:40.000000Z\ta\t34.0\n" +
                            "2026-01-01T00:01:50.000000Z\ta\t38.0\n" +
                            "2026-01-01T00:02:00.000000Z\ta\t42.0\n");
        });
    }

    @Test
    public void testCostKeepsTheAnchorForAChangeNearTheHead() throws Exception {
        // The other side of the same comparison, and the reason it is a comparison. A
        // correction at 115s leaves the anchor at 110s a two-row tail, while localizing
        // would warm the frame up from 85s and - the frame reaching past the runtime
        // frontier - read to the end of the base anyway. The resume is cheaper and the
        // plan takes it, with the same anchors retained and the same view as above.
        assertMemoryLeak(() -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job, 12);

                appendAndRefresh(job, 115, 100);

                Assert.assertEquals(
                        "the resume re-evaluates 115s and 120s and nothing else",
                        2,
                        instance.getO3ResumeReplayRows()
                );
                Assert.assertEquals(0, instance.getO3BoundaryReplayRows());
                Assert.assertEquals(2, instance.getO3ReplayScanRows());
            }

            assertQuery("select ts, sym, s from lv order by ts")
                    .expectSize()
                    .timestamp("ts")
                    .returns("ts\tsym\ts\n" +
                            "2026-01-01T00:00:10.000000Z\ta\t1.0\n" +
                            "2026-01-01T00:00:20.000000Z\ta\t3.0\n" +
                            "2026-01-01T00:00:30.000000Z\ta\t6.0\n" +
                            "2026-01-01T00:00:40.000000Z\ta\t10.0\n" +
                            "2026-01-01T00:00:50.000000Z\ta\t14.0\n" +
                            "2026-01-01T00:01:00.000000Z\ta\t18.0\n" +
                            "2026-01-01T00:01:10.000000Z\ta\t22.0\n" +
                            "2026-01-01T00:01:20.000000Z\ta\t26.0\n" +
                            "2026-01-01T00:01:30.000000Z\ta\t30.0\n" +
                            "2026-01-01T00:01:40.000000Z\ta\t34.0\n" +
                            "2026-01-01T00:01:50.000000Z\ta\t38.0\n" +
                            "2026-01-01T00:01:55.000000Z\ta\t130.0\n" +
                            "2026-01-01T00:02:00.000000Z\ta\t142.0\n");
        });
    }

    @Test
    public void testLocalizedRepairOwnsItsCandidateThroughADescriptor() throws Exception {
        // The same localized repair as above, watched through the filesystem. The
        // temporary data segment the capture writes is named by no metadata until the
        // splice commits the superblock, so the descriptor the repair publishes into
        // repair/ is the only thing that could tell a later startup the segment exists
        // and whose it is. Once the splice publishes, the segment is reachable from a
        // generation and the descriptor retires with the ownership it recorded.
        final ObjList<String> descriptorWrites = new ObjList<>();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public int rename(LPSZ from, LPSZ to) {
                // The marker file the repair writes beside the descriptor is named
                // "_repairing", which carries the repair directory's own name as a
                // substring - so the exclusion is what keeps this watching descriptor
                // writes rather than every durable file the repair stages.
                if (Utf8s.containsAscii(to, LiveViewCheckpointLayout.REPAIR_DIR_NAME)
                        && !Utf8s.containsAscii(to, LiveViewCheckpointLayout.REPAIRING_MARKER_FILE_NAME)) {
                    descriptorWrites.add(Utf8s.stringFromUtf8Bytes(to));
                }
                return super.rename(from, to);
            }
        };
        assertMemoryLeak(ff, () -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                Assert.assertEquals("a cadence seal stages no repair candidate", 0, descriptorWrites.size());

                appendAndRefresh(job, 25, 100);

                // One write opens the descriptor, and the replay and the publication
                // stamp their progress into the same record.
                Assert.assertTrue(
                        "the repair must record its ownership before it stages anything",
                        descriptorWrites.size() > 1
                );
                final String descriptor = descriptorWrites.getQuick(0);
                for (int i = 1, n = descriptorWrites.size(); i < n; i++) {
                    Assert.assertEquals(
                            "every stamp belongs to the one repair in flight",
                            descriptor,
                            descriptorWrites.getQuick(i)
                    );
                }
                Assert.assertEquals(
                        "the descriptor is named after the snapshot the repair pinned",
                        descriptorPath(instance.getAppliedWatermark()),
                        descriptor
                );
                Assert.assertEquals("a published repair owes no descriptor", 0, repairDescriptorCount());
            }
        });
    }

    @Test
    public void testLocalizedRepairResumeRebuildsTierWithoutFaulting() throws Exception {
        // A multi-turn localized repair resumes through resumeSuspendedRepair, which
        // rebuilds the in-memory tier outside a drain. The staging buffer it stages
        // through is worker-wide and freed by refreshInstance's finally at the end of
        // every cycle, so the resume has to reshape it for this view rather than assume
        // a drain left one behind. When it does not, stageInMemoryWindowFromDisk throws
        // an NPE that handleRefreshFailure counts as a flush retry; the repair itself
        // still self-heals into a full recompute, which is why the sibling test above
        // passes either way. Only the counters tell the two apart, and a sustained
        // stream of late rows exhausts the retry budget and durably invalidates the view.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, 1);
        assertMemoryLeak(() -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);

                setCurrentMicros(currentMicros + 200_000);
                execute("INSERT INTO base VALUES ('" + timestamp(25) + "', 'a', 100)");
                drainWalQueue();

                int turns = 0;
                boolean parked = false;
                while (turns < 64 && job.processNotificationsForTest()) {
                    turns++;
                    parked |= instance.getSuspendedRepair() != null;
                }
                drainWalQueue();

                Assert.assertTrue("the replay must have yielded at least once", parked);
                Assert.assertNull("the repair must finish", instance.getSuspendedRepair());
                Assert.assertEquals(
                        "resuming a parked repair must not fault the refresh cycle",
                        0L,
                        instance.getRefreshFaultCount()
                );
                Assert.assertEquals(
                        "a faulting resume ticks the flush-retry budget towards a durable invalidation",
                        0,
                        instance.getFlushRetryCount()
                );
            }
        });
    }

    @Test
    public void testAppliedFileFailureDuringFirstAndResumedRepair() throws Exception {
        final AtomicBoolean armed = new AtomicBoolean();
        final AtomicBoolean failed = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ file) {
                if (Utf8s.containsAscii(file, "/base~") && Utf8s.containsAscii(file, "/2026-01-05") && Utf8s.endsWithAscii(file, "/x.d")
                        && armed.compareAndSet(true, false)) {
                    failed.set(true);
                    return -1;
                }
                return super.openRO(file);
            }
        };
        assertMemoryLeak(ff, () -> {
            for (int route = 0; route < 4; route++) {
                final boolean resumed = (route & 1) != 0;
                setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_ISOLATED_RUNTIME_ENABLED, String.valueOf(route < 2));
                setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, resumed ? 1 : 100);
                execute("create table base (ts timestamp,sym symbol,x long) timestamp(ts) partition by day wal");
                final String reference = "select ts,sym,sum(x) over (partition by sym order by ts range '3' day preceding) s from base";
                execute("create live view lv flush every 100ms start from now as " + reference);
                final LiveViewInstance view = engine.getLiveViewRegistry().getViewInstance("lv");
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    for (int day = 1; day <= HISTORY_COMMITS; day++) {
                        setCurrentMicros(currentMicros + 200_000);
                        execute(String.format("insert into base values ('2026-01-%02d','a',%d)", day, day));
                        drainWalQueue();
                        drainJob(job);
                        drainWalQueue();
                    }
                    final long oldGeneration = generation(view);
                    final long oldFaults = view.getRefreshFaultCount();
                    setCurrentMicros(currentMicros + 200_000);
                    execute("insert into base values ('2026-01-03T12:00:00Z','a',100)");
                    drainWalQueue();
                    engine.releaseAllReaders();
                    if (resumed) {
                        job.processNotificationsForTest();
                        Assert.assertNotNull(view.getSuspendedRepair());
                    }
                    failed.set(false);
                    armed.set(true);
                    for (int turn = 0; turn < 16 && !failed.get(); turn++) {
                        job.processNotificationsForTest();
                    }
                    Assert.assertTrue("the applied-base column open must fail", failed.get());
                    Assert.assertEquals(oldFaults + 1, view.getRefreshFaultCount());
                    Assert.assertNull(view.getSuspendedRepair());
                    Assert.assertFalse(view.isWindowStateDirty());
                    // A turn that fails, the first or a resumed one, discards the candidate and puts the state the
                    // view had before the repair back: nothing durable moves, and the next turn repairs again.
                    Assert.assertEquals(oldGeneration, generation(view));
                    Assert.assertEquals(HISTORY_COMMITS, durableRowCount(view));
                    Assert.assertEquals(0, repairDescriptorCount());
                    driveRefreshToQuiescence(job);
                    assertSqlCursors(reference, "select * from lv");
                    Assert.assertFalse(view.isInvalid());
                }
                execute("drop live view lv");
                execute("drop table base");
            }
        });
    }

    @Test
    public void testWalWriterFailureDuringFirstAndResumedRepair() throws Exception {
        final FailingOutputAllocation ff = new FailingOutputAllocation();
        setProperty(PropertyKey.CAIRO_WAL_WRITER_DATA_APPEND_PAGE_SIZE, 16_384);
        assertMemoryLeak(ff, () -> {
            final String label = "'" + "x".repeat(9000) + "'";
            for (int route = 0; route < 4; route++) {
                final boolean resumed = (route & 1) != 0;
                setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_ISOLATED_RUNTIME_ENABLED, String.valueOf(route < 2));
                setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, resumed ? 1 : 100);
                execute("create table base (ts timestamp,sym symbol,x long,label varchar) timestamp(ts) partition by day wal");
                final String reference = "select ts,sym,label,sum(x) over (partition by sym order by ts range '30' second preceding) s from base";
                execute("create live view lv flush every 100ms start from now as " + reference);
                final LiveViewInstance view = engine.getLiveViewRegistry().getViewInstance("lv");
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    for (int commit = 1; commit <= HISTORY_COMMITS; commit++) {
                        setCurrentMicros(currentMicros + 200_000);
                        execute("insert into base values ('" + timestamp(commit * 10) + "','a'," + commit + "," + label + ")");
                        drainWalQueue();
                        drainJob(job);
                        drainWalQueue();
                    }
                    final long oldGeneration = generation(view);
                    final long oldFaults = view.getRefreshFaultCount();
                    setCurrentMicros(currentMicros + 200_000);
                    execute("insert into base values ('" + timestamp(25) + "','a',100," + label + ")");
                    drainWalQueue();
                    if (resumed) {
                        job.processNotificationsForTest();
                        Assert.assertNotNull(view.getSuspendedRepair());
                    }
                    ff.arm();
                    for (int turn = 0; turn < 16 && !ff.failed(); turn++) {
                        job.processNotificationsForTest();
                    }
                    Assert.assertTrue("the replacement WAL must fail while appending its label column", ff.failed());
                    Assert.assertEquals(oldFaults + 1, view.getRefreshFaultCount());
                    Assert.assertNull(view.getSuspendedRepair());
                    Assert.assertFalse(view.isWindowStateDirty());
                    // A turn that fails, the first or a resumed one, discards the candidate and puts the state the
                    // view had before the repair back: nothing durable moves, and the next turn repairs again.
                    Assert.assertEquals(oldGeneration, generation(view));
                    Assert.assertEquals(HISTORY_COMMITS, durableRowCount(view));
                    Assert.assertEquals(0, repairDescriptorCount());
                    driveRefreshToQuiescence(job);
                    assertSqlCursors(reference, "select * from lv");
                    Assert.assertFalse(view.isInvalid());
                }
                execute("drop live view lv");
                execute("drop table base");
            }
        });
    }

    @Test
    public void testFailureInFirstAndResumedRepairOutput() throws Exception {
        assertMemoryLeak(() -> {
            for (int route = 0; route < 4; route++) {
                final boolean resumed = (route & 1) != 0;
                setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_ISOLATED_RUNTIME_ENABLED, String.valueOf(route < 2));
                setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, resumed ? 1 : 100);
                final AtomicBoolean fail = new AtomicBoolean();
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean onGet(Record rec, int count) {
                        if (fail.compareAndSet(true, false)) {
                            throw CairoException.critical(0).put("injected repair output failure");
                        }
                        return true;
                    }
                });
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    execute("create table base (ts timestamp, sym symbol, x long) timestamp(ts) partition by day wal");
                    final String reference = "select ts,sym,sum(x) over w s,case when sum(x) over w > 0 "
                            + "then test_latched_counter() else false end observed from base "
                            + "window w as (partition by sym order by ts range '30' second preceding)";
                    execute("create live view lv flush every 100ms start from now as " + reference);
                    final LiveViewInstance view = buildHistory(job);
                    final long oldGeneration = generation(view);
                    final long oldRows = durableRowCount(view);
                    final long oldFaults = view.getRefreshFaultCount();
                    setCurrentMicros(currentMicros + 200_000);
                    execute("insert into base values ('" + timestamp(25) + "','a',100)");
                    drainWalQueue();
                    if (resumed) {
                        Assert.assertTrue(job.processNotificationsForTest());
                        Assert.assertNotNull(view.getSuspendedRepair());
                    }
                    fail.set(true);
                    for (int i = 0; fail.get() && i < 16; i++) {
                        job.processNotificationsForTest();
                    }
                    Assert.assertFalse("the projected output must throw", fail.get());
                    Assert.assertEquals(oldFaults + 1, view.getRefreshFaultCount());
                    Assert.assertNull(view.getSuspendedRepair());
                    Assert.assertFalse(view.isWindowStateDirty());
                    Assert.assertFalse(view.isInvalid());
                    // A turn that fails, the first or a resumed one, discards the candidate and puts the state the
                    // view had before the repair back: nothing durable moves, and the next turn repairs again.
                    Assert.assertEquals(oldGeneration, generation(view));
                    Assert.assertEquals(oldRows, durableRowCount(view));
                    Assert.assertEquals(0, repairDescriptorCount());
                    driveRefreshToQuiescence(job);
                    assertSqlCursors(reference, "select * from lv");
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }
                execute("drop live view lv");
                execute("drop table base");
            }
        });
    }

    @Test
    public void testLocalizedRepairFoldBoundaryForRowAndTimeBudgets() throws Exception {
        assertMemoryLeak(() -> {
            final int capacity = BatchRuntime.BATCH_ROW_COUNT;
            for (int budget : new int[]{1, Math.max(1, capacity - 1), 2 * capacity + 1, 0}) {
                final boolean timed = budget == 0;
                final int foldSize = configuration.getSqlQueryEngine() == QueryEngine.BATCH ? capacity : 1;
                final int groupRows = (timed ? foldSize : budget) * 2 + 5;
                final int accepted = groupRows - (groupRows + 3) / 4;
                final String reference = "select ts,sym,x,sum(x) over (partition by sym order by ts range '30' second preceding) s "
                        + "from base where x%4<>1";
                execute("create table base (ts timestamp, sym symbol, x long) timestamp(ts) partition by day wal");
                final boolean[] advanceClock = {false};
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean onGet(Record rec, int count) {
                        if (advanceClock[0]) {
                            setCurrentMicros(currentMicros + 2);
                        }
                        return true;
                    }
                });
                execute("create live view lv flush every 100ms start from now as " + reference + " and test_latched_counter()");
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    for (int commit = 1; commit <= HISTORY_COMMITS; commit++) {
                        setCurrentMicros(currentMicros + 200_000);
                        execute("insert into base select '" + timestamp(commit * 10) + "'::timestamp,'a',x from long_sequence(" + groupRows + ")");
                        drainWalQueue();
                        drainJob(job);
                        drainWalQueue();
                    }
                    final long initialGeneration = generation(instance);
                    final long initialRows = durableRowCount(instance);
                    Assert.assertEquals(HISTORY_COMMITS * accepted, initialRows);
                    final long firstTs = snapshotTimeline(instance).getQuick(ENTRY_MAX_TIMESTAMP);
                    final long interval = 10_000_000;
                    setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, timed ? 0 : budget);
                    setProperty(PropertyKey.CAIRO_LIVE_VIEW_REFRESH_TURN_MAX_DURATION_MICROS, timed ? 1L : 10_000_000L);
                    try {
                        advanceClock[0] = timed;
                        setCurrentMicros(currentMicros + 200_000);
                        execute("insert into base values ('" + timestamp(25) + "','a',100)");
                        drainWalQueue();
                        int parkedTurns = 0;
                        boolean parkedInsideGroup = false;
                        long previous = 0;
                        while (job.processNotificationsForTest()) {
                            final LiveViewCheckpointRepairSession parked = instance.getSuspendedRepair();
                            if (parked == null) {
                                continue;
                            }
                            Assert.assertTrue(++parkedTurns < groupRows * 10);
                            final long ts = parked.getResumeFromTs();
                            final long skip = parked.getResumeSkipRows();
                            final long addedTs = firstTs + 15_000_000;
                            final boolean addedGroup = ts == addedTs;
                            parkedInsideGroup |= !addedGroup && skip < accepted;
                            final long folded = (addedGroup ? 2 : (ts - firstTs) / interval) * accepted
                                    + (ts > addedTs ? 1 : 0) + skip;
                            final long advance = folded - previous;
                            Assert.assertTrue("resume must advance", advance > 0);
                            Assert.assertTrue("budget=" + budget + ", advanced=" + advance,
                                    timed ? advance <= capacity : advance < (long) budget + capacity);
                            previous = folded;
                        }
                        drainWalQueue();
                        Assert.assertTrue("a turn must stop inside a timestamp group", parkedInsideGroup);
                        Assert.assertNull(instance.getSuspendedRepair());
                        Assert.assertEquals(initialGeneration + 1, generation(instance));
                        final LongList after = snapshotTimeline(instance);
                        for (int group = 0; group < HISTORY_COMMITS; group++) {
                            Assert.assertEquals("effective row position at root " + group,
                                    (group + 1L) * accepted + (group >= 2 ? 1 : 0),
                                    after.getQuick(group * ENTRY_SIZE + ENTRY_EFFECTIVE_POSITION));
                        }
                        assertSqlCursors("(" + reference + ") order by ts,x", "lv order by ts,x");
                        assertNoRefreshFaults("lv");
                    } finally {
                        TestLatchedCounterFunctionFactory.reset(null);
                    }
                }
                setProperty(PropertyKey.CAIRO_LIVE_VIEW_REFRESH_TURN_MAX_DURATION_MICROS, 10_000_000L);
                execute("drop live view lv");
                execute("drop table base");
            }
        });
    }

    @Test
    public void testLocalizedRepairYieldsAndResumesAcrossRefreshTurns() throws Exception {
        // The same localized repair as testLocalizedO3ReplaySplicesTheTimelineInPlace,
        // driven one base row per turn. The replay stops on its per-turn row budget,
        // parks the pinned snapshot, the uncommitted replacement and the roots it has
        // staged, and continues on the next turn - and what it finally publishes is
        // what the single-turn run publishes: the same rows read, the same rows
        // emitted, the same splice and the same output.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, 1);
        assertMemoryLeak(() -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                final LongList before = snapshotTimeline(instance);
                final long generationBefore = generation(instance);
                final long processedBefore = instance.getLastProcessedSeqTxn();

                setCurrentMicros(currentMicros + 200_000);
                execute("INSERT INTO base VALUES ('" + timestamp(25) + "', 'a', 100)");
                drainWalQueue();

                int turns = 0;
                int parkedTurns = 0;
                while (turns < 64 && job.processNotificationsForTest()) {
                    turns++;
                    if (instance.getSuspendedRepair() == null) {
                        continue;
                    }
                    parkedTurns++;
                    // Nothing a reader or a restart can see moves while the repair is
                    // parked: the replacement is uncommitted, so the durable output is
                    // the pre-repair one; no generation names the staged roots; and the
                    // base range stays unconsumed.
                    Assert.assertEquals(HISTORY_COMMITS, durableRowCount(instance));
                    Assert.assertEquals(generationBefore, generation(instance));
                    Assert.assertEquals(processedBefore, instance.getLastProcessedSeqTxn());
                    Assert.assertEquals(
                            "a parked repair owns its staged files through its descriptor",
                            1,
                            repairDescriptorCount()
                    );
                }
                drainWalQueue();

                Assert.assertTrue("the replay must have yielded at least once", parkedTurns > 0);
                Assert.assertNull("the repair must finish", instance.getSuspendedRepair());
                Assert.assertEquals("a published repair owes no descriptor", 0, repairDescriptorCount());

                // Identical to the single-turn run: the resume skips the rows its own
                // turn already folded, so no row is read, folded or emitted twice.
                Assert.assertEquals("the rebuild must stop at H", 6, instance.getO3ReplayScanRows());
                Assert.assertEquals("the rebuild must re-emit [R, H) only", 4, instance.getO3BoundaryReplayRows());

                final LongList after = snapshotTimeline(instance);
                Assert.assertEquals(before.size(), after.size());
                Assert.assertEquals(
                        "however many turns it took, the splice is one publication",
                        generationBefore + 1,
                        generation(instance)
                );
                assertSameRoot(before, after, 0);
                assertSameRoot(before, after, 1);
                for (int i = 2; i <= 4; i++) {
                    assertNewRoot(before, after, i);
                    Assert.assertEquals(
                            "repaired position at index " + i,
                            i + 2,
                            after.getQuick(i * ENTRY_SIZE + ENTRY_EFFECTIVE_POSITION)
                    );
                }
                assertSameRoot(before, after, 5);
                Assert.assertEquals(6 + 1, after.getQuick(5 * ENTRY_SIZE + ENTRY_EFFECTIVE_POSITION));
            }

            assertQuery("select ts, sym, s from lv order by ts")
                    .expectSize()
                    .timestamp("ts")
                    .returns("ts\tsym\ts\n" +
                            "2026-01-01T00:00:10.000000Z\ta\t1.0\n" +
                            "2026-01-01T00:00:20.000000Z\ta\t3.0\n" +
                            "2026-01-01T00:00:25.000000Z\ta\t103.0\n" +
                            "2026-01-01T00:00:30.000000Z\ta\t106.0\n" +
                            "2026-01-01T00:00:40.000000Z\ta\t110.0\n" +
                            "2026-01-01T00:00:50.000000Z\ta\t114.0\n" +
                            "2026-01-01T00:01:00.000000Z\ta\t18.0\n" +
                            "2026-01-01T00:01:10.000000Z\ta\t22.0\n" +
                            "2026-01-01T00:01:20.000000Z\ta\t26.0\n" +
                            "2026-01-01T00:01:30.000000Z\ta\t30.0\n" +
                            "2026-01-01T00:01:40.000000Z\ta\t34.0\n" +
                            "2026-01-01T00:01:50.000000Z\ta\t38.0\n" +
                            "2026-01-01T00:02:00.000000Z\ta\t42.0\n");
        });
    }

    @Test
    public void testAnUnwritableMarkerRetiresAParkedConvergingSpliceAheadOfItsCommit() throws Exception {
        // The converging repair above, parked across turns, on a filesystem that refuses its
        // repair marker. The marker is written on the turn that finishes the repair, after the
        // replay has frozen its roots into the capture, so the capture can no longer be
        // declined before the replay. The repair retires the timeline ahead of its commit
        // instead and publishes as one that holds no capture: no splice goes out unprotected,
        // and the output is the one the splicing run publishes.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, 1);
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public int rename(LPSZ from, LPSZ to) {
                if (Utf8s.containsAscii(to, LiveViewCheckpointLayout.REPAIRING_MARKER_FILE_NAME)) {
                    return Files.FILES_RENAME_ERR_OTHER;
                }
                return super.rename(from, to);
            }
        };
        assertMemoryLeak(ff, () -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                final long processedBefore = instance.getLastProcessedSeqTxn();

                setCurrentMicros(currentMicros + 200_000);
                execute("INSERT INTO base VALUES ('" + timestamp(25) + "', 'a', 100)");
                drainWalQueue();

                int turns = 0;
                int parkedTurns = 0;
                while (turns < 64 && job.processNotificationsForTest()) {
                    turns++;
                    if (instance.getSuspendedRepair() != null) {
                        parkedTurns++;
                    }
                }
                drainWalQueue();

                Assert.assertTrue("the replay must have yielded at least once", parkedTurns > 0);
                Assert.assertNull("the repair must finish", instance.getSuspendedRepair());
                Assert.assertEquals("the correction must be consumed", processedBefore + 1, instance.getLastProcessedSeqTxn());
                Assert.assertEquals("no marker, no splice", 0, instance.getCheckpointRepairRootsVersioned());
                Assert.assertEquals("a retired candidate owes no descriptor", 0, repairDescriptorCount());
                Assert.assertFalse("a retired timeline owes no marker", hasRepairMarker());
                Assert.assertTrue("the retire must have run", instance.getCheckpointTimelineResets() > 0);
                Assert.assertEquals("the rebuild must stop at H", 6, instance.getO3ReplayScanRows());
                Assert.assertEquals("the rebuild must re-emit [R, H) only", 4, instance.getO3BoundaryReplayRows());
                assertNoRefreshFaults("lv");
            }

            assertQuery("SELECT ts, sym, s FROM lv ORDER BY ts")
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tsym\ts
                            2026-01-01T00:00:10.000000Z\ta\t1.0
                            2026-01-01T00:00:20.000000Z\ta\t3.0
                            2026-01-01T00:00:25.000000Z\ta\t103.0
                            2026-01-01T00:00:30.000000Z\ta\t106.0
                            2026-01-01T00:00:40.000000Z\ta\t110.0
                            2026-01-01T00:00:50.000000Z\ta\t114.0
                            2026-01-01T00:01:00.000000Z\ta\t18.0
                            2026-01-01T00:01:10.000000Z\ta\t22.0
                            2026-01-01T00:01:20.000000Z\ta\t26.0
                            2026-01-01T00:01:30.000000Z\ta\t30.0
                            2026-01-01T00:01:40.000000Z\ta\t34.0
                            2026-01-01T00:01:50.000000Z\ta\t38.0
                            2026-01-01T00:02:00.000000Z\ta\t42.0
                            """);
        });
    }

    @Test
    public void testAForeignWorkerLeavesAParkedRepairAlone() throws Exception {
        // A parked repair holds a pinned base snapshot, a live-view writer with
        // uncommitted rows and a capture that freezes through its owner's timeline
        // store writer - all of them taken out on the owning worker's thread. Another
        // worker must therefore skip the view outright rather than plan a second
        // repair over it, and the owner must not depend on the view coming back around
        // to it: it drives its own parked repairs at the top of every run.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, 1);
        assertMemoryLeak(() -> {
            createView();
            try (
                    LiveViewRefreshJob owner = new LiveViewRefreshJob(0, engine, 1);
                    LiveViewRefreshJob foreign = new LiveViewRefreshJob(1, engine, 1)
            ) {
                final LiveViewInstance instance = buildHistory(owner);
                final long generationParked = generation(instance);

                setCurrentMicros(currentMicros + 200_000);
                execute("INSERT INTO base VALUES ('" + timestamp(25) + "', 'a', 100)");
                drainWalQueue();
                Assert.assertTrue(owner.processNotificationsForTest());
                Assert.assertNotNull("the first turn must park the repair", instance.getSuspendedRepair());

                Assert.assertFalse("a foreign worker reports no work on a parked view", drainJob(foreign));
                Assert.assertNotNull(
                        "a foreign worker must not continue - or replan - another worker's repair",
                        instance.getSuspendedRepair()
                );
                Assert.assertEquals(generationParked, generation(instance));
                Assert.assertEquals(HISTORY_COMMITS, durableRowCount(instance));

                for (int turn = 0; turn < 64 && instance.getSuspendedRepair() != null; turn++) {
                    owner.processNotificationsForTest();
                }
                Assert.assertNull("the owner must finish what it parked", instance.getSuspendedRepair());
                drainWalQueue();
                Assert.assertEquals(generationParked + 1, generation(instance));
                Assert.assertEquals(HISTORY_COMMITS + 1, durableRowCount(instance));
            }
        });
    }

    @Test
    public void testClosingTheOwningWorkerAbandonsAParkedRepair() throws Exception {
        // Only the worker that parked a repair can continue it, so a worker on its way
        // out abandons what it holds instead of leaving a pinned reader, an
        // uncommitted replacement and a staged segment behind with nobody to claim
        // them. The view keeps its pre-repair output and its timeline, the window
        // state goes back to the one that output belongs to, and the next worker
        // simply replans the same out-of-order row at a freshly pinned snapshot.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, 1);
        assertMemoryLeak(() -> {
            createView();
            final LiveViewInstance instance;
            final long generationBefore;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                instance = buildHistory(job);
                generationBefore = generation(instance);
                setCurrentMicros(currentMicros + 200_000);
                execute("INSERT INTO base VALUES ('" + timestamp(25) + "', 'a', 100)");
                drainWalQueue();
                Assert.assertTrue(job.processNotificationsForTest());
                Assert.assertNotNull(instance.getSuspendedRepair());
                Assert.assertEquals(1, repairDescriptorCount());
            }

            Assert.assertNull("a closing worker must let go of its repair", instance.getSuspendedRepair());
            Assert.assertEquals(
                    "the abandoned candidate leaves nothing for a startup sweep",
                    0,
                    repairDescriptorCount()
            );
            Assert.assertFalse("the abandoned candidate leaves no repair marker for a restart", hasRepairMarker());
            Assert.assertEquals(generationBefore, generation(instance));
            Assert.assertEquals(HISTORY_COMMITS, durableRowCount(instance));

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                drainJob(job);
                drainWalQueue();
                Assert.assertNull(instance.getSuspendedRepair());
            }

            assertQuery("select ts, sym, s from lv order by ts")
                    .expectSize()
                    .timestamp("ts")
                    .returns("ts\tsym\ts\n" +
                            "2026-01-01T00:00:10.000000Z\ta\t1.0\n" +
                            "2026-01-01T00:00:20.000000Z\ta\t3.0\n" +
                            "2026-01-01T00:00:25.000000Z\ta\t103.0\n" +
                            "2026-01-01T00:00:30.000000Z\ta\t106.0\n" +
                            "2026-01-01T00:00:40.000000Z\ta\t110.0\n" +
                            "2026-01-01T00:00:50.000000Z\ta\t114.0\n" +
                            "2026-01-01T00:01:00.000000Z\ta\t18.0\n" +
                            "2026-01-01T00:01:10.000000Z\ta\t22.0\n" +
                            "2026-01-01T00:01:20.000000Z\ta\t26.0\n" +
                            "2026-01-01T00:01:30.000000Z\ta\t30.0\n" +
                            "2026-01-01T00:01:40.000000Z\ta\t34.0\n" +
                            "2026-01-01T00:01:50.000000Z\ta\t38.0\n" +
                            "2026-01-01T00:02:00.000000Z\ta\t42.0\n");
        });
    }

    @Test
    public void testABaseSchemaRecompileDiscardsAParkedRepair() throws Exception {
        // A base-metadata recompile frees the compiled factory, and with it both the
        // window functions the parked replay is standing part-way through and the ones
        // its overlay holds the pre-repair state of. The candidate cannot outlive them:
        // resuming would continue a half-finished replay through a factory rebuilt at
        // identity, and putting the overlay back would write into freed objects. Drift
        // discards the candidate - the pinned snapshot was fine, the runtime was not -
        // and because nothing durable moved, the change is still unconsumed and the
        // timeline still describes exactly the output on disk, so the replan that
        // follows is the same localized repair rather than an age-unbounded rebuild.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, 1);
        assertMemoryLeak(() -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                final long generationBefore = generation(instance);

                setCurrentMicros(currentMicros + 200_000);
                execute("INSERT INTO base VALUES ('" + timestamp(25) + "', 'a', 100)");
                drainWalQueue();
                Assert.assertTrue(job.processNotificationsForTest());
                Assert.assertNotNull("the first turn must park the repair", instance.getSuspendedRepair());
                Assert.assertEquals(1, repairDescriptorCount());

                // What recoverFromBaseMetadataDrift does before it restores or rebuilds.
                instance.prepareForRecompile();

                Assert.assertNull("a recompile must let go of the candidate", instance.getSuspendedRepair());
                Assert.assertEquals(
                        "the discarded candidate leaves nothing for a startup sweep",
                        0,
                        repairDescriptorCount()
                );
                Assert.assertFalse("a discarded candidate is not a view failure", instance.isInvalid());
                Assert.assertEquals(generationBefore, generation(instance));
                Assert.assertEquals(HISTORY_COMMITS, durableRowCount(instance));
                Assert.assertEquals(
                        "the timeline the candidate would have spliced into survives it",
                        HISTORY_COMMITS,
                        entryCount(instance)
                );

                // The out-of-order row is still unconsumed, so the next turns replan it
                // against the surviving timeline and reach the single-turn answer.
                for (int turn = 0; turn < 64 && instance.getLastProcessedSeqTxn() < HISTORY_COMMITS + 1; turn++) {
                    job.processNotificationsForTest();
                }
                drainWalQueue();
                Assert.assertNull(instance.getSuspendedRepair());
                Assert.assertEquals(generationBefore + 1, generation(instance));
            }

            assertQuery("select ts, sym, s from lv order by ts")
                    .expectSize()
                    .timestamp("ts")
                    .returns("ts\tsym\ts\n" +
                            "2026-01-01T00:00:10.000000Z\ta\t1.0\n" +
                            "2026-01-01T00:00:20.000000Z\ta\t3.0\n" +
                            "2026-01-01T00:00:25.000000Z\ta\t103.0\n" +
                            "2026-01-01T00:00:30.000000Z\ta\t106.0\n" +
                            "2026-01-01T00:00:40.000000Z\ta\t110.0\n" +
                            "2026-01-01T00:00:50.000000Z\ta\t114.0\n" +
                            "2026-01-01T00:01:00.000000Z\ta\t18.0\n" +
                            "2026-01-01T00:01:10.000000Z\ta\t22.0\n" +
                            "2026-01-01T00:01:20.000000Z\ta\t26.0\n" +
                            "2026-01-01T00:01:30.000000Z\ta\t30.0\n" +
                            "2026-01-01T00:01:40.000000Z\ta\t34.0\n" +
                            "2026-01-01T00:01:50.000000Z\ta\t38.0\n" +
                            "2026-01-01T00:02:00.000000Z\ta\t42.0\n");
        });
    }

    @Test
    public void testACancelledTurnDiscardsTheCandidateAndKeepsTheTimeline() throws Exception {
        // DROP, invalidation and engine shutdown all trip the refresh circuit breaker, so
        // a repair in flight throws out of its replay rather than finishing. That is a
        // cancellation, not a failure: the view must not invalidate, nothing durable may
        // move, and the candidate is discarded and replanned rather than routed into a
        // full-history rebuild. The unwind used to retire the whole timeline
        // unconditionally, which would have left the replan with no anchor below the
        // correction at all.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, 1);
        assertMemoryLeak(() -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                final long generationBefore = generation(instance);
                final long processedBefore = instance.getLastProcessedSeqTxn();
                final long faultsBefore = instance.getRefreshFaultCount();

                setCurrentMicros(currentMicros + 200_000);
                execute("INSERT INTO base VALUES ('" + timestamp(25) + "', 'a', 100)");
                drainWalQueue();
                Assert.assertTrue(job.processNotificationsForTest());
                Assert.assertNotNull("the first turn must park the repair", instance.getSuspendedRepair());
                Assert.assertEquals(1, repairDescriptorCount());

                instance.cancelRefresh();
                job.processNotificationsForTest();

                Assert.assertNull("a cancelled turn must let go of the candidate", instance.getSuspendedRepair());
                Assert.assertEquals(
                        "the cancelled candidate leaves nothing for a startup sweep",
                        0,
                        repairDescriptorCount()
                );
                Assert.assertFalse("a cancellation is not a refresh failure", instance.isInvalid());
                // the fault count takes every turn that threw, a cancelled one too
                Assert.assertEquals(faultsBefore + 1, instance.getRefreshFaultCount());
                Assert.assertEquals(generationBefore, generation(instance));
                Assert.assertEquals(processedBefore, instance.getLastProcessedSeqTxn());
                Assert.assertEquals(HISTORY_COMMITS, durableRowCount(instance));
                Assert.assertEquals(
                        "a candidate that committed nothing must not take the timeline with it",
                        HISTORY_COMMITS,
                        entryCount(instance)
                );
                // Nor may it leave a repair marker standing over that timeline: a restart, or
                // the in-place restore a failure recovery tries first, would rebuild from the
                // applied base instead of restoring from roots that still describe the output.
                Assert.assertFalse("a candidate that committed nothing owes no repair marker", hasRepairMarker());
            }

            // The pre-repair output, unchanged: the replacement never committed.
            assertQuery("select ts, sym, s from lv order by ts")
                    .expectSize()
                    .timestamp("ts")
                    .returns("ts\tsym\ts\n" +
                            "2026-01-01T00:00:10.000000Z\ta\t1.0\n" +
                            "2026-01-01T00:00:20.000000Z\ta\t3.0\n" +
                            "2026-01-01T00:00:30.000000Z\ta\t6.0\n" +
                            "2026-01-01T00:00:40.000000Z\ta\t10.0\n" +
                            "2026-01-01T00:00:50.000000Z\ta\t14.0\n" +
                            "2026-01-01T00:01:00.000000Z\ta\t18.0\n" +
                            "2026-01-01T00:01:10.000000Z\ta\t22.0\n" +
                            "2026-01-01T00:01:20.000000Z\ta\t26.0\n" +
                            "2026-01-01T00:01:30.000000Z\ta\t30.0\n" +
                            "2026-01-01T00:01:40.000000Z\ta\t34.0\n" +
                            "2026-01-01T00:01:50.000000Z\ta\t38.0\n" +
                            "2026-01-01T00:02:00.000000Z\ta\t42.0\n");
        });
    }

    @Test
    public void testRangeSpliceReVersionsOnlyTheRepairedInterval() throws Exception {
        assertMemoryLeak(() -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                final LongList before = snapshotTimeline(instance);
                Assert.assertEquals(HISTORY_COMMITS * ENTRY_SIZE, before.size());
                // One row lands per commit, so the cadence positions are 1..6.
                for (int i = 0; i < HISTORY_COMMITS; i++) {
                    Assert.assertEquals(i + 1, before.getQuick(i * ENTRY_SIZE + ENTRY_EFFECTIVE_POSITION));
                }
                final long generationBefore = generation(instance);

                final LiveViewCheckpointTimelineStoreWriter.RepairResult result =
                        repair(instance, ts(timestamp(30)), ts(timestamp(50)), new long[]{4, 6}, 2);
                Assert.assertEquals(generationBefore + 1, result.getGeneration());
                Assert.assertEquals(2, result.getRootsVersioned());
                Assert.assertEquals(ts(timestamp(50)), result.getSuffixBreakpointTimestamp());
                Assert.assertTrue(result.getDataBytesAdded() > 0);

                final LongList after = snapshotTimeline(instance);
                Assert.assertEquals("the splice must not add or drop a logical entry", before.size(), after.size());
                Assert.assertEquals(generationBefore + 1, generation(instance));

                // Prefix (10s, 20s): payload roots reused by page identity, positions untouched.
                assertSameRoot(before, after, 0);
                assertSameRoot(before, after, 1);
                Assert.assertEquals(1, after.getQuick(0 * ENTRY_SIZE + ENTRY_EFFECTIVE_POSITION));
                Assert.assertEquals(2, after.getQuick(1 * ENTRY_SIZE + ENTRY_EFFECTIVE_POSITION));

                // Repaired interval (30s, 40s): same keys, new root versions, replay positions.
                assertNewRoot(before, after, 2);
                assertNewRoot(before, after, 3);
                Assert.assertEquals(4, after.getQuick(2 * ENTRY_SIZE + ENTRY_EFFECTIVE_POSITION));
                Assert.assertEquals(6, after.getQuick(3 * ENTRY_SIZE + ENTRY_EFFECTIVE_POSITION));

                // Converged suffix (50s, 60s): payload roots reused, positions corrected by
                // the range-add alone - the splice never rewrote their leaves.
                assertSameRoot(before, after, 4);
                assertSameRoot(before, after, 5);
                Assert.assertEquals(5 + 2, after.getQuick(4 * ENTRY_SIZE + ENTRY_EFFECTIVE_POSITION));
                Assert.assertEquals(6 + 2, after.getQuick(5 * ENTRY_SIZE + ENTRY_EFFECTIVE_POSITION));
            }
        });
    }

    @Test
    public void testRangeSpliceRestoresTheCapturedStateAndLeavesThePrefixIntact() throws Exception {
        assertMemoryLeak(() -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                final ObjList<WindowFunction> functions = unwrapWindowFunctions(instance);
                // The 10s root's state, taken back when the history was one commit long.
                final byte[][] prefixState = restoreRoot(instance, functions, ts(timestamp(10)), 0);
                // What the repair captures: the runtime as it stands at the end of the
                // history, deliberately different from the state either repaired root held.
                restoreRoot(instance, functions, ts(timestamp(60)), 5);
                final byte[][] capturedState = snapshotRuntime(functions);
                Assert.assertFalse(
                        "the two states must differ, or the restore assertions below prove nothing",
                        java.util.Arrays.deepEquals(prefixState, capturedState)
                );

                repair(instance, ts(timestamp(30)), ts(timestamp(50)), new long[]{4, 6}, 2);

                assertRuntimeState(capturedState, restoreRoot(instance, functions, ts(timestamp(30)), 2));
                assertRuntimeState(capturedState, restoreRoot(instance, functions, ts(timestamp(40)), 3));
                assertRuntimeState(prefixState, restoreRoot(instance, functions, ts(timestamp(10)), 0));
            }
        });
    }

    @Test
    public void testRepairPublishesThePinnedSnapshotAsTheGenerationWatermark() throws Exception {
        // The splice reuses the prefix and the converged suffix by page reference,
        // so nothing those roots carry records that they are valid against the
        // repair's pinned snapshot E. The generation watermark is the only place
        // that fact lands, and the WAL floor is what reads it back: recovery
        // replays every base transaction above the watermark, so a repair that
        // left it behind would replay its own correction against roots that
        // already incorporate it, and would pin the base WAL there for good.
        assertMemoryLeak(() -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                final long baseBefore = normalizedBaseSeqTxn(instance);
                final long lvBefore = coveredLvSeqTxn(instance);

                final LiveViewCheckpointTimelineStoreWriter.RepairResult first = repair(
                        instance,
                        ts(timestamp(30)),
                        ts(timestamp(50)),
                        new long[]{4, 6},
                        2,
                        baseBefore + 5,
                        lvBefore + 2
                );
                Assert.assertEquals(baseBefore + 5, normalizedBaseSeqTxn(instance));
                Assert.assertEquals(lvBefore + 2, coveredLvSeqTxn(instance));
                // Publication wrote the inactive slot, so the generation this
                // repair superseded is still a recovery source and still holds the
                // floor at the base it needed.
                Assert.assertEquals(baseBefore, first.getWalPurgeFloor());

                final LiveViewCheckpointTimelineStoreWriter.RepairResult second = repair(
                        instance,
                        ts(timestamp(30)),
                        ts(timestamp(50)),
                        new long[]{4, 6},
                        0,
                        baseBefore + 9,
                        lvBefore + 3
                );
                Assert.assertEquals(baseBefore + 9, normalizedBaseSeqTxn(instance));
                // The pre-repair generation has been overwritten, so the floor
                // follows the first repair's snapshot rather than staying where
                // the cadence left it.
                Assert.assertEquals(baseBefore + 5, second.getWalPurgeFloor());
            }
        });
    }

    @Test
    public void testRepairRefusesABackwardWatermarkAndAnOutOfRangeBoundary() throws Exception {
        assertMemoryLeak(() -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                final ObjList<WindowFunction> functions = unwrapWindowFunctions(instance);
                final long generationBefore = generation(instance);

                try (
                        LiveViewCheckpointTimelineStoreWriter writer =
                                new LiveViewCheckpointTimelineStoreWriter(configuration);
                        Path checkpointsDir = checkpointsDir(instance)
                ) {
                    try (LiveViewCheckpointTimelineStoreWriter.RepairCapture capture =
                                 writer.beginRepair(checkpointsDir, null, null, false)) {
                        captureRange(instance, capture, functions, ts(timestamp(30)), ts(timestamp(50)), new long[]{4, 6});
                        try {
                            // H below the boundaries the capture holds: the splice would
                            // re-version roots the suffix range-add also shifts.
                            publish(writer, capture, instance, ts(timestamp(30)), 2);
                            Assert.fail("expected an out-of-range repair boundary rejection");
                        } catch (CairoException e) {
                            TestUtils.assertContains(
                                    e.getFlyweightMessage(),
                                    "repair boundary is at or above the convergence bound"
                            );
                        }
                    }
                    try (LiveViewCheckpointTimelineStoreWriter.RepairCapture capture =
                                 writer.beginRepair(checkpointsDir, null, null, false)) {
                        try {
                            writer.publishRepair(
                                    capture,
                                    instance.getLiveViewToken().getTableId(),
                                    normalizedBaseSeqTxn(instance) - 1,
                                    coveredLvSeqTxn(instance),
                                    0,
                                    instance.getLifecycleIdentity(),
                                    true,
                                    ts(timestamp(50)),
                                    0
                            );
                            Assert.fail("expected a backward generation watermark rejection");
                        } catch (CairoException e) {
                            TestUtils.assertContains(
                                    e.getFlyweightMessage(),
                                    "generation watermarks must not move backwards"
                            );
                        }
                    }
                }
                Assert.assertEquals("a refused repair must not publish", generationBefore, generation(instance));
            }
        });
    }

    @Test
    public void testRefusedPublicationsPreserveAcceptedGenerationLifecycleState() throws Exception {
        assertMemoryLeak(() -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                final long definitionTxn = instance.getLiveViewToken().getTableId();
                final long lifecycleIdentity = instance.getLifecycleIdentity();
                final LiveViewCheckpointPurgeState state = engine.getLiveViewCheckpointPurgeState();
                final LongList pending = new LongList();
                pending.add(41);
                pending.add(42);
                state.markReconciled(lifecycleIdentity);
                state.replacePendingRetirements(lifecycleIdentity, pending);
                state.markOrphanScanCompleted(lifecycleIdentity, false);
                state.markOrphanRisk(lifecycleIdentity);
                for (int i = 0; i < 17; i++) {
                    state.incrementSweepsSinceOrphanScan(lifecycleIdentity);
                }
                final int pendingIdentity = state.getPendingRetirementIdentityForTest(lifecycleIdentity);

                try (
                        LiveViewCheckpointTimelineStoreWriter writer =
                                new LiveViewCheckpointTimelineStoreWriter(configuration, state);
                        Path checkpointsDir = checkpointsDir(instance)
                ) {
                    try {
                        writer.append(
                                checkpointsDir,
                                new ObjList<>(),
                                null,
                                definitionTxn,
                                0,
                                normalizedBaseSeqTxn(instance),
                                coveredLvSeqTxn(instance),
                                1,
                                lifecycleIdentity,
                                true,
                                0,
                                0,
                                Numbers.LONG_NULL,
                                Numbers.LONG_NULL,
                                null,
                                null
                        );
                        Assert.fail("expected append definition identity mismatch");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "append definition identity mismatch");
                    }
                    assertLifecycleStateUnchanged("append", state, lifecycleIdentity, pendingIdentity);

                    // A persisted identity mismatch must dominate even an unusable plan: the
                    // publication lifecycle cannot be armed while validating the superblock.
                    try {
                        writer.publishCompaction(
                                checkpointsDir,
                                definitionTxn,
                                1,
                                lifecycleIdentity,
                                true,
                                null,
                                null
                        );
                        Assert.fail("expected compaction definition identity mismatch");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "compaction definition identity mismatch");
                    }
                    assertLifecycleStateUnchanged("compaction", state, lifecycleIdentity, pendingIdentity);

                    try (LiveViewCheckpointTimelineStoreWriter.RepairCapture capture =
                                 writer.beginRepair(checkpointsDir, null, null, false)) {
                        try {
                            writer.publishRepair(
                                    capture,
                                    definitionTxn,
                                    normalizedBaseSeqTxn(instance),
                                    coveredLvSeqTxn(instance),
                                    1,
                                    lifecycleIdentity,
                                    true,
                                    Long.MAX_VALUE,
                                    0
                            );
                            Assert.fail("expected repair definition identity mismatch");
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "repair definition identity mismatch");
                        }
                    }
                    assertLifecycleStateUnchanged("repair", state, lifecycleIdentity, pendingIdentity);

                    // A capture the generation moved past, and watermarks that would move
                    // backwards: both refusals come before the publication carries anything. A
                    // writer on a purge state of its own moves the generation, so the engine's
                    // state stays as the case seeded it.
                    try (LiveViewCheckpointTimelineStoreWriter.RepairCapture stale =
                                 writer.beginRepair(checkpointsDir, null, null, false)) {
                        try (
                                LiveViewCheckpointTimelineStoreWriter mover = new LiveViewCheckpointTimelineStoreWriter(configuration);
                                LiveViewCheckpointTimelineStoreWriter.RepairCapture moving =
                                        mover.beginRepair(checkpointsDir, null, null, false)
                        ) {
                            mover.publishRepair(
                                    moving,
                                    definitionTxn,
                                    normalizedBaseSeqTxn(instance),
                                    coveredLvSeqTxn(instance),
                                    0,
                                    lifecycleIdentity,
                                    true,
                                    Long.MAX_VALUE,
                                    0
                            );
                        }
                        try {
                            writer.publishRepair(
                                    stale,
                                    definitionTxn,
                                    normalizedBaseSeqTxn(instance),
                                    coveredLvSeqTxn(instance),
                                    0,
                                    lifecycleIdentity,
                                    true,
                                    Long.MAX_VALUE,
                                    0
                            );
                            Assert.fail("expected the repair capture to be refused over a moved generation");
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "live view checkpoint timeline moved under the repair capture");
                        }
                    }
                    assertLifecycleStateUnchanged("repair over a moved generation", state, lifecycleIdentity, pendingIdentity);

                    try (LiveViewCheckpointTimelineStoreWriter.RepairCapture capture =
                                 writer.beginRepair(checkpointsDir, null, null, false)) {
                        try {
                            writer.publishRepair(
                                    capture,
                                    definitionTxn,
                                    normalizedBaseSeqTxn(instance) - 1,
                                    coveredLvSeqTxn(instance),
                                    0,
                                    lifecycleIdentity,
                                    true,
                                    Long.MAX_VALUE,
                                    0
                            );
                            Assert.fail("expected the repair to be refused for a backward base watermark");
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "live view checkpoint generation watermarks must not move backwards");
                        }
                    }
                    assertLifecycleStateUnchanged("repair with backward watermarks", state, lifecycleIdentity, pendingIdentity);

                    try {
                        writer.publishTruncate(
                                checkpointsDir,
                                definitionTxn,
                                1,
                                lifecycleIdentity,
                                Long.MAX_VALUE,
                                true
                        );
                        Assert.fail("expected truncate definition identity mismatch");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "truncate definition identity mismatch");
                    }
                    assertLifecycleStateUnchanged("truncate", state, lifecycleIdentity, pendingIdentity);
                }
            }
        });
    }

    @Test
    public void testARepairCarriesTheSweptEntriesOutOfTheCatalogue() throws Exception {
        assertMemoryLeak(() -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                final LiveViewCheckpointPurgeState state = engine.getLiveViewCheckpointPurgeState();
                final Set<Long> proposed = assertSweptEntriesPending(instance, state);
                final long generationBefore = publishedCheckpointGeneration(instance);
                try (
                        LiveViewCheckpointTimelineStoreWriter writer = new LiveViewCheckpointTimelineStoreWriter(configuration, state);
                        Path checkpointsDir = checkpointsDir(instance)
                ) {
                    Assert.assertTrue(retirementQueueSegmentIds(instance).containsAll(proposed));
                    publishEmptyRepair(writer, checkpointsDir, instance);
                    Assert.assertEquals(generationBefore + 1, publishedCheckpointGeneration(instance));
                    assertNoneCatalogued(instance, proposed);
                    Assert.assertNull(state.getPendingRetirements(instance.getLifecycleIdentity()));
                    // Their entries gone, the next sweep drops their durable work items.
                    writer.sweep(checkpointsDir, instance.getLiveViewToken().getTableId(), 0, instance.getLifecycleIdentity(), true);
                    final Set<Long> queued = retirementQueueSegmentIds(instance);
                    for (long segmentId : proposed) {
                        Assert.assertFalse("the sweep must drop the work item of a carried entry, segmentId=" + segmentId, queued.contains(segmentId));
                    }
                }
                assertCatalogueMatchesDisk(instance);
            }
        });
    }

    @Test
    public void testAFailedRepairKeepsTheSweptEntriesForTheNextRepair() throws Exception {
        assertMemoryLeak(() -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                final long lifecycleIdentity = instance.getLifecycleIdentity();
                final LiveViewCheckpointPurgeState state = engine.getLiveViewCheckpointPurgeState();
                final Set<Long> proposed = assertSweptEntriesPending(instance, state);
                final int pendingIdentity = state.getPendingRetirementIdentityForTest(lifecycleIdentity);
                final long generationBefore = publishedCheckpointGeneration(instance);
                try (
                        LiveViewCheckpointTimelineStoreWriter writer = new LiveViewCheckpointTimelineStoreWriter(configuration, state);
                        Path checkpointsDir = checkpointsDir(instance)
                ) {
                    writer.setTestFailureStage(LiveViewCheckpointTimelineStoreWriter.TEST_FAIL_AFTER_METADATA_PUBLISH);
                    try {
                        publishEmptyRepair(writer, checkpointsDir, instance);
                        Assert.fail("the injected failure after the metadata publication must propagate");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "test failure after live view checkpoint metadata publication");
                    }
                    // The generation that names the entries stays authoritative, and so does the
                    // proposal: the next publication carries them.
                    Assert.assertEquals(generationBefore, publishedCheckpointGeneration(instance));
                    Assert.assertTrue(catalogue(instance).containsAll(proposed));
                    Assert.assertEquals(pendingIdentity, state.getPendingRetirementIdentityForTest(lifecycleIdentity));
                    Assert.assertEquals(proposed, pendingRetirements(state, lifecycleIdentity));

                    writer.setTestFailureStage(0);
                    publishEmptyRepair(writer, checkpointsDir, instance);
                    Assert.assertEquals(generationBefore + 1, publishedCheckpointGeneration(instance));
                    assertNoneCatalogued(instance, proposed);
                    Assert.assertNull(state.getPendingRetirements(lifecycleIdentity));
                }
                // The failed attempt renamed its catalogue segment into place, and no generation
                // catalogues it, so a reconciliation reclaims it.
                Assert.assertFalse(uncataloguedMetaSegmentIds(instance).isEmpty());
                reconcile(instance);
                Assert.assertEquals(Set.of(), uncataloguedMetaSegmentIds(instance));
                assertCatalogueMatchesDisk(instance);
            }
        });
    }

    @Test
    public void testARepairRefusesToRetireAReferencedEntry() throws Exception {
        assertMemoryLeak(() -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                final LiveViewCheckpointPurgeState state = engine.getLiveViewCheckpointPurgeState();
                final long referencedSegmentId = newestReferencedDataSegmentId(instance);
                final LongList proposal = new LongList();
                proposal.add(referencedSegmentId);
                state.replacePendingRetirements(instance.getLifecycleIdentity(), proposal);
                final long generationBefore = publishedCheckpointGeneration(instance);
                try (
                        LiveViewCheckpointTimelineStoreWriter writer = new LiveViewCheckpointTimelineStoreWriter(configuration, state);
                        Path checkpointsDir = checkpointsDir(instance)
                ) {
                    try {
                        publishEmptyRepair(writer, checkpointsDir, instance);
                        Assert.fail("a repair must refuse to retire the entry of a referenced segment");
                    } catch (CairoException e) {
                        TestUtils.assertContains(
                                e.getFlyweightMessage(),
                                "cannot retire the entry of a referenced live view checkpoint segment [segmentId=" + referencedSegmentId + ","
                        );
                    }
                }
                Assert.assertEquals(generationBefore, publishedCheckpointGeneration(instance));
                Assert.assertTrue(catalogue(instance).contains(referencedSegmentId));
                assertCatalogueMatchesDisk(instance);
            }
        });
    }

    @Test
    public void testARepairSkipsAProposedEntryTheCatalogueNoLongerHolds() throws Exception {
        assertMemoryLeak(() -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                final long lifecycleIdentity = instance.getLifecycleIdentity();
                final LiveViewCheckpointPurgeState state = engine.getLiveViewCheckpointPurgeState();
                final Set<Long> proposed = assertSweptEntriesPending(instance, state);
                final LongList carried = new LongList();
                carried.addAll(state.getPendingRetirements(lifecycleIdentity));
                final long generationBefore = publishedCheckpointGeneration(instance);
                try (
                        LiveViewCheckpointTimelineStoreWriter writer = new LiveViewCheckpointTimelineStoreWriter(configuration, state);
                        Path checkpointsDir = checkpointsDir(instance)
                ) {
                    publishEmptyRepair(writer, checkpointsDir, instance);
                    assertNoneCatalogued(instance, proposed);
                    // Proposed once more, as a sweep that ran ahead of the carry would have: the
                    // entries are gone, so the next repair skips them and publishes.
                    state.replacePendingRetirements(lifecycleIdentity, carried);
                    publishEmptyRepair(writer, checkpointsDir, instance);
                    Assert.assertEquals(generationBefore + 2, publishedCheckpointGeneration(instance));
                    assertNoneCatalogued(instance, proposed);
                    Assert.assertNull(state.getPendingRetirements(lifecycleIdentity));
                }
                assertCatalogueMatchesDisk(instance);
            }
        });
    }

    private static void assertNoneCatalogued(LiveViewInstance instance, Set<Long> segmentIds) {
        final Set<Long> catalogue = catalogue(instance);
        for (long segmentId : segmentIds) {
            Assert.assertFalse("a carried entry must leave the catalogue, segmentId=" + segmentId, catalogue.contains(segmentId));
        }
    }

    /**
     * The proposal the last seal's sweep left: entries the catalogue holds whose files the sweep
     * unlinked.
     */
    private static Set<Long> assertSweptEntriesPending(LiveViewInstance instance, LiveViewCheckpointPurgeState state) {
        final Set<Long> proposed = pendingRetirements(state, instance.getLifecycleIdentity());
        Assert.assertFalse("the sweep after the last seal must have proposed entries", proposed.isEmpty());
        Assert.assertTrue(deadCatalogueEntries(instance).containsAll(proposed));
        return proposed;
    }

    // The referenced data segment with the highest id: the newest root's.
    private static long newestReferencedDataSegmentId(LiveViewInstance instance) {
        final long[] newest = {Numbers.LONG_NULL};
        try (
                Path dir = checkpointsDir(instance);
                LiveViewCheckpointMetaStore metaStore = new LiveViewCheckpointMetaStore(configuration)
        ) {
            metaStore.of(dir);
            try (
                    LiveViewCheckpointGenerationPin pin = metaStore.pin();
                    LiveViewCheckpointSegmentDirectoryReader directory = new LiveViewCheckpointSegmentDirectoryReader(configuration)
            ) {
                directory.of(dir, pin.getSegmentDirectoryRootRef());
                directory.iterateAll(entry -> {
                    if (entry.kind == LiveViewCheckpointSegmentDirectory.SEGMENT_KIND_DATA && entry.referenceCount > 0) {
                        newest[0] = Math.max(newest[0], entry.segmentId);
                    }
                });
            }
        }
        Assert.assertNotEquals(Numbers.LONG_NULL, newest[0]);
        return newest[0];
    }

    private static Set<Long> pendingRetirements(LiveViewCheckpointPurgeState state, long lifecycleIdentity) {
        final Set<Long> ids = new HashSet<>();
        final LongList pending = state.getPendingRetirements(lifecycleIdentity);
        if (pending != null) {
            for (int i = 0, n = pending.size(); i < n; i++) {
                ids.add(pending.getQuick(i));
            }
        }
        return ids;
    }

    private static void reconcile(LiveViewInstance instance) {
        try (Path dir = checkpointsDir(instance)) {
            final LiveViewCheckpointLifecycle.ReconcileResult result = LiveViewCheckpointLifecycle.reconcile(
                    configuration,
                    dir,
                    instance.getLiveViewToken().getTableId(),
                    0,
                    true
            );
            Assert.assertEquals(0, result.getFailedPurgeCount());
            Assert.assertEquals(0, result.getFailedOrphanCount());
        }
    }

    // Metadata files on disk no catalogue entry and no pending directory segment names.
    private static Set<Long> uncataloguedMetaSegmentIds(LiveViewInstance instance) {
        final Set<Long> uncatalogued = new HashSet<>(metaSegmentIds(instance));
        uncatalogued.removeAll(catalogue(instance));
        try (
                Path dir = checkpointsDir(instance);
                LiveViewCheckpointMetaStore metaStore = new LiveViewCheckpointMetaStore(configuration)
        ) {
            metaStore.of(dir);
            uncatalogued.remove(metaStore.getSuperblock().pendingDirectorySegmentId);
        }
        return uncatalogued;
    }

    private static void assertLifecycleStateUnchanged(
            String operation,
            LiveViewCheckpointPurgeState state,
            long lifecycleIdentity,
            int pendingIdentity
    ) {
        Assert.assertTrue("refused " + operation + " must preserve reconciliation",
                state.isReconciled(lifecycleIdentity));
        Assert.assertTrue("refused " + operation + " must preserve orphan completion",
                state.isOrphanScanCompleted(lifecycleIdentity));
        Assert.assertTrue("refused " + operation + " must preserve orphan risk",
                state.isOrphanScanNeeded(lifecycleIdentity));
        Assert.assertEquals("refused " + operation + " must preserve cadence",
                17, state.getSweepCountForTest(lifecycleIdentity));
        Assert.assertEquals(
                "refused " + operation + " must preserve the pending-list shell",
                pendingIdentity,
                state.getPendingRetirementIdentityForTest(lifecycleIdentity)
        );
        final LongList pending = state.getPendingRetirements(lifecycleIdentity);
        Assert.assertNotNull(pending);
        Assert.assertEquals(2, pending.size());
        Assert.assertEquals(41, pending.getQuick(0));
        Assert.assertEquals(42, pending.getQuick(1));
    }

    @Test
    public void testRepairRefusesAGenerationPublishedUnderTheCapture() throws Exception {
        // The capture holds root references resolved against one generation. A publication
        // landing in between supersedes the tree they belong to, so splicing them would graft
        // stale references onto a newer timeline.
        assertMemoryLeak(() -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                final ObjList<WindowFunction> functions = unwrapWindowFunctions(instance);

                try (
                        LiveViewCheckpointTimelineStoreWriter writer =
                                new LiveViewCheckpointTimelineStoreWriter(configuration);
                        Path checkpointsDir = checkpointsDir(instance)
                ) {
                    try (LiveViewCheckpointTimelineStoreWriter.RepairCapture capture =
                                 writer.beginRepair(checkpointsDir, null, null, false)) {
                        captureRange(instance, capture, functions, ts(timestamp(30)), ts(timestamp(50)), new long[]{4, 6});
                        // A truncate above the head drops no root and writes metadata only. A
                        // cadence seal would open the data segment id the capture holds, since
                        // neither has published it, and Windows refuses to truncate a file the
                        // capture still maps. Production never seals under an open capture: a
                        // parked repair blocks its view's refresh.
                        Assert.assertTrue(writer.publishTruncate(
                                checkpointsDir,
                                instance.getLiveViewToken().getTableId(),
                                0,
                                instance.getLifecycleIdentity(),
                                Long.MAX_VALUE,
                                true
                        ).isPublished());
                        try {
                            publish(writer, capture, instance, ts(timestamp(50)), 2);
                            Assert.fail("expected a moved-generation rejection");
                        } catch (CairoException e) {
                            TestUtils.assertContains(
                                    e.getFlyweightMessage(),
                                    "timeline moved under the repair capture"
                            );
                        }
                    }
                }
                Assert.assertEquals(HISTORY_COMMITS, entryCount(instance));
            }
        });
    }

    @Test
    public void testRangeSpliceRetiresSupersededDataSegmentsAndSharesTheCaptureSegment() throws Exception {
        assertMemoryLeak(() -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                final LongList supersededSegmentIds = new LongList();
                supersededSegmentIds.add(rootDataSegmentId(instance, ts(timestamp(30)), 2));
                supersededSegmentIds.add(rootDataSegmentId(instance, ts(timestamp(40)), 3));
                final long reusedSegmentId = rootDataSegmentId(instance, ts(timestamp(60)), 5);

                final LiveViewCheckpointTimelineStoreWriter.RepairResult result =
                        repair(instance, ts(timestamp(30)), ts(timestamp(50)), new long[]{4, 6}, 2);

                final long captureSegmentId = rootDataSegmentId(instance, ts(timestamp(30)), 2);
                Assert.assertEquals(
                        "both repaired roots must share the one segment the capture wrote",
                        captureSegmentId,
                        rootDataSegmentId(instance, ts(timestamp(40)), 3)
                );
                try (
                        LiveViewCheckpointMetaStore store = openStore(instance);
                        LiveViewCheckpointGenerationPin pin = store.pin();
                        LiveViewCheckpointSegmentDirectoryReader directory =
                                new LiveViewCheckpointSegmentDirectoryReader(configuration);
                        Path checkpointsDir = checkpointsDir(instance)
                ) {
                    directory.of(checkpointsDir, pin.getSegmentDirectoryRootRef());
                    Assert.assertEquals(2, directory.getReferenceCount(captureSegmentId));
                    Assert.assertEquals(
                            LiveViewCheckpointSegmentDirectory.RETIRE_GENERATION_NONE,
                            directory.getRetireGeneration(captureSegmentId)
                    );
                    for (int i = 0, n = supersededSegmentIds.size(); i < n; i++) {
                        final long segmentId = supersededSegmentIds.getQuick(i);
                        Assert.assertEquals(
                                "superseded root data must lose its last reference",
                                0,
                                directory.getReferenceCount(segmentId)
                        );
                        Assert.assertEquals(
                                "and retire at the publishing generation",
                                result.getGeneration(),
                                directory.getRetireGeneration(segmentId)
                        );
                    }
                    Assert.assertEquals(
                            "a reused suffix root must keep its data segment",
                            1,
                            directory.getReferenceCount(reusedSegmentId)
                    );
                }
            }
        });
    }

    @Test
    public void testRestartAfterALocalizedO3ReplayRestoresTheCorrectedSuffix() throws Exception {
        // The repaired positions are only as good as a restart's willingness to
        // believe them: recovery selects the newest root at or below the durable
        // frontier and refuses it unless its effective lvRowPosition plus the rows it
        // replays equals the live-view table's own count. The root recovery lands on
        // here is a converged suffix root, whose position moved by the range-add
        // alone - so this is that arithmetic checked against the materialization.
        assertMemoryLeak(() -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                buildHistory(job);
                appendAndRefresh(job, 25, 100);
            }

            engine.getLiveViewRegistry().clear();
            engine.buildViewGraphs();
            final LiveViewInstance reloaded = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(reloaded);

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // The first tick restores from the spliced timeline; the row then
                // appends incrementally against the state that restore produced.
                appendAndRefresh(job, 130, 13);
                Assert.assertTrue(reloaded.isCheckpointRestoreSucceeded());
                Assert.assertEquals(
                        "a root whose position the splice corrected must not send restart"
                                + " back to the START FROM boundary",
                        0,
                        reloaded.getO3BoundaryReplayRows()
                );
                Assert.assertEquals(14, reloaded.getLvRowsTotal());
            }

            assertQuery("select ts, sym, s from lv order by ts")
                    .expectSize()
                    .timestamp("ts")
                    .returns("ts\tsym\ts\n" +
                            "2026-01-01T00:00:10.000000Z\ta\t1.0\n" +
                            "2026-01-01T00:00:20.000000Z\ta\t3.0\n" +
                            "2026-01-01T00:00:25.000000Z\ta\t103.0\n" +
                            "2026-01-01T00:00:30.000000Z\ta\t106.0\n" +
                            "2026-01-01T00:00:40.000000Z\ta\t110.0\n" +
                            "2026-01-01T00:00:50.000000Z\ta\t114.0\n" +
                            "2026-01-01T00:01:00.000000Z\ta\t18.0\n" +
                            "2026-01-01T00:01:10.000000Z\ta\t22.0\n" +
                            "2026-01-01T00:01:20.000000Z\ta\t26.0\n" +
                            "2026-01-01T00:01:30.000000Z\ta\t30.0\n" +
                            "2026-01-01T00:01:40.000000Z\ta\t34.0\n" +
                            "2026-01-01T00:01:50.000000Z\ta\t38.0\n" +
                            "2026-01-01T00:02:00.000000Z\ta\t42.0\n" +
                            "2026-01-01T00:02:10.000000Z\ta\t46.0\n");
        });
    }

    @Test
    public void testRestartWithoutASpliceRestoresFromAHeadRootBelowTheFrontier() throws Exception {
        // The control for testSpliceSealsAFrontierAboveTheHeadRootItKept: on a cadence
        // that seals one root every three commits, the newest root normally sits below
        // the frontier and restart is fine, because the generation's
        // normalizedBaseSeqTxn is the one that root was sealed at and the replay of
        // (that, durableBase] re-feeds every row above it. It is the splice moving that
        // watermark - not the lagging root - that breaks the pairing.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 3);
        assertMemoryLeak(() -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildSparseHistory(job, 14);
                Assert.assertEquals(
                        "the newest root must lag the frontier for this control to mean anything",
                        ts(timestamp(130)),
                        headRootMaxTimestamp(instance)
                );
                Assert.assertEquals(ts(timestamp(140)), instance.getLatestSeenTs());
            }

            engine.getLiveViewRegistry().clear();
            engine.buildViewGraphs();
            final LiveViewInstance reloaded = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(reloaded);

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                appendAndRefresh(job, 150, 15);
                Assert.assertTrue(reloaded.isCheckpointRestoreSucceeded());
                Assert.assertEquals(
                        "the row above the newest root is replayed, so restart restores",
                        0,
                        reloaded.getO3BoundaryReplayRows()
                );
                Assert.assertEquals(15, reloaded.getLvRowsTotal());
            }
        });
    }

    @Test
    public void testSpliceSealsAFrontierAboveTheHeadRootItKept() throws Exception {
        // A splice appends no root but does move the generation's
        // normalizedBaseSeqTxn up to E, the repair's applied base point. On a cadence
        // that leaves the newest root below the runtime frontier, that pairs a root at
        // 130s with base coverage through the commit that carried 140s: restart replays
        // (E, durableBase] - empty - so the 140s row is never re-fed and the restore's
        // own invariant rejects the timeline, costing a full rebuild from the applied
        // base on an otherwise clean restart. The seal after the splice must therefore
        // put a root at the frontier.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 3);
        assertMemoryLeak(() -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildSparseHistory(job, 14);
                final long rootsBefore = entryCount(instance);
                Assert.assertEquals(ts(timestamp(130)), headRootMaxTimestamp(instance));

                // W is 30s, so the change at 25s converges one microsecond past 55s and
                // the splice keeps every root from 70s up - the newest of them still at
                // 130s, ten seconds below the frontier.
                appendAndRefresh(job, 25, 100);

                Assert.assertEquals(
                        "the frontier the splice left behind must be sealed as its own root",
                        rootsBefore + 1,
                        entryCount(instance)
                );
                Assert.assertEquals(ts(timestamp(140)), headRootMaxTimestamp(instance));
                Assert.assertEquals(
                        "the sealed root must carry every durable row",
                        durableRowCount(instance),
                        headRootEffectivePosition(instance)
                );
            }

            engine.getLiveViewRegistry().clear();
            engine.buildViewGraphs();
            final LiveViewInstance reloaded = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(reloaded);

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                appendAndRefresh(job, 150, 15);
                Assert.assertTrue(reloaded.isCheckpointRestoreSucceeded());
                Assert.assertEquals(
                        "a splice must not send restart back to a full rebuild",
                        0,
                        reloaded.getO3BoundaryReplayRows()
                );
                Assert.assertEquals(16, reloaded.getLvRowsTotal());
            }

            assertQuery("select ts, sym, s from lv order by ts")
                    .expectSize()
                    .timestamp("ts")
                    .returns("ts\tsym\ts\n" +
                            "2026-01-01T00:00:10.000000Z\ta\t1.0\n" +
                            "2026-01-01T00:00:20.000000Z\ta\t3.0\n" +
                            "2026-01-01T00:00:25.000000Z\ta\t103.0\n" +
                            "2026-01-01T00:00:30.000000Z\ta\t106.0\n" +
                            "2026-01-01T00:00:40.000000Z\ta\t110.0\n" +
                            "2026-01-01T00:00:50.000000Z\ta\t114.0\n" +
                            "2026-01-01T00:01:00.000000Z\ta\t18.0\n" +
                            "2026-01-01T00:01:10.000000Z\ta\t22.0\n" +
                            "2026-01-01T00:01:20.000000Z\ta\t26.0\n" +
                            "2026-01-01T00:01:30.000000Z\ta\t30.0\n" +
                            "2026-01-01T00:01:40.000000Z\ta\t34.0\n" +
                            "2026-01-01T00:01:50.000000Z\ta\t38.0\n" +
                            "2026-01-01T00:02:00.000000Z\ta\t42.0\n" +
                            "2026-01-01T00:02:10.000000Z\ta\t46.0\n" +
                            "2026-01-01T00:02:20.000000Z\ta\t50.0\n" +
                            "2026-01-01T00:02:30.000000Z\ta\t54.0\n");
        });
    }

    @Test
    public void testStalledApplyDefersTheRepairAndRepeatsItOnceReconciled() throws Exception {
        // The reconciliation between the replacement's commit and everything that
        // describes it. With the live view's inline apply stalled, the block sits in
        // the view's own WAL but not in its table, so the repair may not publish a
        // generation whose root positions it would read off that table, may not seal a
        // head, and may not consume the base range. It defers instead, and the deferred
        // repair simply runs again once the block lands.
        assertMemoryLeak(() -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                final long processedBefore = instance.getLastProcessedSeqTxn();
                final long rowsBefore = instance.getLvRowsTotal();
                Assert.assertEquals(HISTORY_COMMITS, rowsBefore);

                hooks(job).setSimulateRepairApplyFailure(true);
                setCurrentMicros(currentMicros + 200_000);
                execute("INSERT INTO base VALUES ('" + timestamp(25) + "', 'a', 100)");
                drainWalQueue();
                // Exactly one pass: it drains the notification and runs the repair, so
                // the fallback scan - which re-drives a view's outstanding apply - does
                // not get to run and the stalled state is observable.
                Assert.assertTrue(job.run());
                drainWalQueue();

                Assert.assertTrue(
                        "an unapplied replacement must be left for reconciliation",
                        instance.getPendingReplacementLvSeqTxn() != Numbers.LONG_NULL
                );
                Assert.assertEquals(
                        "no watermark may walk past output the live view table does not hold",
                        processedBefore,
                        instance.getLastProcessedSeqTxn()
                );
                Assert.assertEquals(
                        "the lifetime row count tracks the table, which has not moved",
                        rowsBefore,
                        instance.getLvRowsTotal()
                );
                Assert.assertFalse(
                        "the replacement supersedes what every root describes, so the"
                                + " timeline must not outlive it",
                        hasTimeline(instance)
                );

                // The deferred repair is repeated, not resumed. The base range was never
                // consumed, so the next tick re-detects the same out-of-order row and
                // rebuilds it - this time against a table that holds the replacement the
                // fallback scan's apply retry landed.
                hooks(job).setSimulateRepairApplyFailure(false);
                driveRefreshToQuiescence(job);

                Assert.assertEquals(Numbers.LONG_NULL, instance.getPendingReplacementLvSeqTxn());
                Assert.assertTrue(instance.getLastProcessedSeqTxn() > processedBefore);
                Assert.assertEquals(
                        "the repeated replacement must replace, not duplicate",
                        HISTORY_COMMITS + 1,
                        instance.getLvRowsTotal()
                );
                Assert.assertEquals(
                        "a retired timeline starts over from the post-replay seal",
                        1,
                        entryCount(instance)
                );
                Assert.assertEquals(1, generation(instance));
            }

            assertQuery("select ts, sym, s from lv order by ts")
                    .expectSize()
                    .timestamp("ts")
                    .returns("ts\tsym\ts\n" +
                            "2026-01-01T00:00:10.000000Z\ta\t1.0\n" +
                            "2026-01-01T00:00:20.000000Z\ta\t3.0\n" +
                            "2026-01-01T00:00:25.000000Z\ta\t103.0\n" +
                            "2026-01-01T00:00:30.000000Z\ta\t106.0\n" +
                            "2026-01-01T00:00:40.000000Z\ta\t110.0\n" +
                            "2026-01-01T00:00:50.000000Z\ta\t114.0\n" +
                            "2026-01-01T00:01:00.000000Z\ta\t18.0\n" +
                            "2026-01-01T00:01:10.000000Z\ta\t22.0\n" +
                            "2026-01-01T00:01:20.000000Z\ta\t26.0\n" +
                            "2026-01-01T00:01:30.000000Z\ta\t30.0\n" +
                            "2026-01-01T00:01:40.000000Z\ta\t34.0\n" +
                            "2026-01-01T00:01:50.000000Z\ta\t38.0\n" +
                            "2026-01-01T00:02:00.000000Z\ta\t42.0\n");
        });
    }

    @Test
    public void testStalledApplyKeepsThePrimaryRuntimeUsable() throws Exception {
        // The runtime half of the same ordering. A repair that converges below the
        // frontier replays through the compiled factory's own window functions, so a
        // turn that stops short of publishing still owes the runtime its state back -
        // the alternative is a factory holding the replay's state for [L, H) and
        // nothing for the frontier above it, which the following in-order rows would
        // then accumulate onto. Here the view keeps ingesting in order after the
        // stalled repair, which is what reads that state rather than the output.
        assertMemoryLeak(() -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                buildHistory(job);

                hooks(job).setSimulateRepairApplyFailure(true);
                setCurrentMicros(currentMicros + 200_000);
                execute("INSERT INTO base VALUES ('" + timestamp(25) + "', 'a', 100)");
                drainWalQueue();
                Assert.assertTrue(job.run());
                drainWalQueue();

                hooks(job).setSimulateRepairApplyFailure(false);
                driveRefreshToQuiescence(job);
                // 130s is 10 seconds past the 120s frontier, so the RANGE 30 SECOND
                // frame holds 100s, 110s, 120s and itself: 10 + 11 + 12 + 13 = 46.
                appendAndRefresh(job, 130, 13);
            }

            assertQuery("select ts, sym, s from lv order by ts")
                    .expectSize()
                    .timestamp("ts")
                    .returns("ts\tsym\ts\n" +
                            "2026-01-01T00:00:10.000000Z\ta\t1.0\n" +
                            "2026-01-01T00:00:20.000000Z\ta\t3.0\n" +
                            "2026-01-01T00:00:25.000000Z\ta\t103.0\n" +
                            "2026-01-01T00:00:30.000000Z\ta\t106.0\n" +
                            "2026-01-01T00:00:40.000000Z\ta\t110.0\n" +
                            "2026-01-01T00:00:50.000000Z\ta\t114.0\n" +
                            "2026-01-01T00:01:00.000000Z\ta\t18.0\n" +
                            "2026-01-01T00:01:10.000000Z\ta\t22.0\n" +
                            "2026-01-01T00:01:20.000000Z\ta\t26.0\n" +
                            "2026-01-01T00:01:30.000000Z\ta\t30.0\n" +
                            "2026-01-01T00:01:40.000000Z\ta\t34.0\n" +
                            "2026-01-01T00:01:50.000000Z\ta\t38.0\n" +
                            "2026-01-01T00:02:00.000000Z\ta\t42.0\n" +
                            "2026-01-01T00:02:10.000000Z\ta\t46.0\n");
        });
    }

    @Test
    public void testStalledApplyRepeatsTheRepairOverACommitTyingTheFrontier() throws Exception {
        assertStalledApplyRepeatsTheRepairOverATieCommit(false);
    }

    @Test
    public void testStalledApplyRepeatsTheRepairOverACommitTyingTheFrontierInMemory() throws Exception {
        assertStalledApplyRepeatsTheRepairOverATieCommit(true);
    }

    @Test
    public void testSuffixDeltaAccumulatesAcrossRepairs() throws Exception {
        assertMemoryLeak(() -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);

                repair(instance, ts(timestamp(20)), ts(timestamp(40)), new long[]{3, 5}, 2);
                repair(instance, ts(timestamp(40)), ts(timestamp(60)), new long[]{9, 11}, -1);

                final LongList after = snapshotTimeline(instance);
                // 10s untouched; 20s/30s from the first repair; 40s/50s from the second;
                // 60s onward carries both range-adds (+2 then -1).
                final long[] expected = {1, 3, 5, 9, 11, 7, 8, 9, 10, 11, 12, 13};
                for (int i = 0; i < HISTORY_COMMITS; i++) {
                    Assert.assertEquals(
                            "effective position at index " + i,
                            expected[i],
                            after.getQuick(i * ENTRY_SIZE + ENTRY_EFFECTIVE_POSITION)
                    );
                }
            }
        });
    }

    private static void assertNewRoot(LongList before, LongList after, int index) {
        final int base = index * ENTRY_SIZE;
        Assert.assertEquals(before.getQuick(base + ENTRY_MAX_TIMESTAMP), after.getQuick(base + ENTRY_MAX_TIMESTAMP));
        Assert.assertEquals(before.getQuick(base + ENTRY_CHECKPOINT_ID), after.getQuick(base + ENTRY_CHECKPOINT_ID));
        Assert.assertTrue(
                "the repaired root at index " + index + " must be a new physical version",
                before.getQuick(base + ENTRY_ROOT_SEGMENT) != after.getQuick(base + ENTRY_ROOT_SEGMENT)
                        || before.getQuick(base + ENTRY_ROOT_OFFSET) != after.getQuick(base + ENTRY_ROOT_OFFSET)
        );
    }

    // Asserts the splice of a frontier-root case's head miss, read at its closing seal: the root at T
    // alone, in a new version that counts position rows, whose capture imaged the window complete over
    // windowKeys keys.
    private static void assertTheFrontierRootSplice(
            LongList before,
            LongList spliced,
            CharSequence captured,
            long position,
            long windowKeys
    ) {
        Assert.assertEquals("the splice holds the root at T alone", ENTRY_SIZE, spliced.size());
        assertNewRoot(before, spliced, 0);
        Assert.assertEquals(
                "the frontier root counts the rows the view holds at or below T",
                position,
                spliced.getQuick(ENTRY_EFFECTIVE_POSITION)
        );
        TestUtils.assertEquals(
                "windowCaptures=1 windowIncremental=0 windowKeys=" + windowKeys + " functionCaptures=0 functionKeys=0",
                captured
        );
    }

    private static void assertRuntimeState(byte[][] expected, byte[][] actual) {
        Assert.assertEquals(expected.length, actual.length);
        for (int i = 0; i < expected.length; i++) {
            Assert.assertArrayEquals("function state mismatch at index " + i, expected[i], actual[i]);
        }
    }

    private static void assertSameRoot(LongList before, LongList after, int index) {
        final int base = index * ENTRY_SIZE;
        for (int field = ENTRY_MAX_TIMESTAMP; field <= ENTRY_ROOT_LENGTH; field++) {
            Assert.assertEquals(
                    "reused root field " + field + " at index " + index,
                    before.getQuick(base + field),
                    after.getQuick(base + field)
            );
        }
    }

    // Captures one boundary at its own row position and returns what that freeze added to the
    // capture's window ledger.
    private static String captureWindow(
            LiveViewCheckpointTimelineStoreWriter.RepairCapture capture,
            LiveViewCheckpointTimelineEntry boundary,
            ObjList<WindowFunction> functions,
            LiveViewWindow window
    ) {
        final LiveViewCheckpointCaptureLedger ledger = capture.getCaptureLedger();
        final long captures = ledger.getWindowCaptures();
        final long incremental = ledger.getWindowIncrementalCaptures();
        final long keys = ledger.getWindowKeysImaged();
        capture.capture(boundary, functions, window, boundary.baseLvRowPosition);
        return "captures=" + (ledger.getWindowCaptures() - captures)
                + " incremental=" + (ledger.getWindowIncrementalCaptures() - incremental)
                + " keys=" + (ledger.getWindowKeysImaged() - keys);
    }

    private static Path checkpointsDir(LiveViewInstance instance) {
        return new Path().of(configuration.getDbRoot())
                .concat(instance.getLiveViewToken())
                .concat(LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME);
    }

    private static Path checkpointsDir(Path dst) {
        return dst.of(configuration.getDbRoot())
                .concat(engine.verifyTableName("lv"))
                .concat(LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME);
    }

    private static String descriptorPath(long repairId) {
        try (Path dir = new Path(); Path path = new Path()) {
            LiveViewCheckpointLayout.repairDescriptorPath(path, checkpointsDir(dir), repairId);
            return path.toString();
        }
    }

    /**
     * @return the copy of Q the staged capture of the parked repair {@code parked} owns
     */
    private static LiveViewCheckpointOutputKeyDomain parkedCaptureKeys(LiveViewCheckpointRepairSession parked) {
        final LiveViewCheckpointTimelineStoreWriter.RepairCapture capture = parked.getCaptureForTest();
        Assert.assertNotNull("the parked repair must hold its staged capture", capture);
        return capture.getOutputKeysForTest();
    }

    /**
     * Plants the leftovers of a repair that died with its candidate staged: the
     * descriptor plus the temporary data segment it claims ownership of.
     */
    private static void plantCrashedRepair(LiveViewInstance instance, long repairId, long segmentId) {
        try (
                LiveViewCheckpointRepairState state = new LiveViewCheckpointRepairState(configuration);
                Path checkpointsDir = checkpointsDir(instance);
                Path path = new Path()
        ) {
            state.begin(
                    checkpointsDir,
                    repairId,
                    instance.getLiveViewToken().getTableId(),
                    0,
                    1,
                    repairId,
                    repairId - 1,
                    ts(timestamp(30)),
                    ts(timestamp(10)),
                    ts(timestamp(25)),
                    ts(timestamp(60)),
                    LiveViewCheckpointContracts.HighBoundTag.FINITE
            );
            state.addOwnedSegmentId(segmentId);
            LiveViewCheckpointLayout.dataSegmentTmpPath(path, checkpointsDir, segmentId);
            Assert.assertTrue(configuration.getFilesFacade().touch(path.$()));
        }
    }

    private static boolean hasRepairMarker() {
        try (Path dir = new Path()) {
            return LiveViewCheckpointRepairMarker.exists(configuration.getFilesFacade(), checkpointsDir(dir));
        }
    }

    private static int repairDescriptorCount() {
        int count = 0;
        final FilesFacade ff = configuration.getFilesFacade();
        try (Path dir = new Path(); Path repairDir = new Path()) {
            LiveViewCheckpointLayout.repairDirPath(repairDir, checkpointsDir(dir));
            if (!ff.exists(repairDir.$())) {
                return 0;
            }
            final long findPtr = ff.findFirst(repairDir.$());
            if (findPtr == 0) {
                return 0;
            }
            final StringSink name = new StringSink();
            try {
                do {
                    final long namePtr = ff.findName(findPtr);
                    name.clear();
                    if (namePtr != 0
                            && Utf8s.utf8ToUtf16Z(namePtr, name)
                            && Chars.startsWith(name, LiveViewCheckpointLayout.REPAIR_DESCRIPTOR_PREFIX)) {
                        count++;
                    }
                } while (ff.findNext(findPtr) > 0);
            } finally {
                ff.findClose(findPtr);
            }
        }
        return count;
    }

    private static boolean repairDescriptorExists(long repairId) {
        try (Path dir = new Path(); Path path = new Path()) {
            LiveViewCheckpointLayout.repairDescriptorPath(path, checkpointsDir(dir), repairId);
            return configuration.getFilesFacade().exists(path.$());
        }
    }

    private static boolean tmpDataSegmentExists(long segmentId) {
        try (Path dir = new Path(); Path path = new Path()) {
            LiveViewCheckpointLayout.dataSegmentTmpPath(path, checkpointsDir(dir), segmentId);
            return configuration.getFilesFacade().exists(path.$());
        }
    }

    private static byte[] copyBytes(MemoryCARW memory) {
        final int length = (int) memory.getAppendOffset();
        final byte[] bytes = new byte[length];
        for (int i = 0; i < length; i++) {
            bytes[i] = memory.getByte(i);
        }
        return bytes;
    }

    private static byte[][] snapshotRuntime(ObjList<WindowFunction> functions) {
        final ObjList<byte[]> states = new ObjList<>();
        for (int i = 0, n = functions.size(); i < n; i++) {
            final WindowFunction function = functions.getQuick(i);
            if (!function.supportsCheckpointState()) {
                continue;
            }
            try (MemoryCARW sink = Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)) {
                LiveViewFunctionSnapshot.write(sink, function);
                states.add(copyBytes(sink));
            }
        }
        final byte[][] result = new byte[states.size()][];
        for (int i = 0, n = states.size(); i < n; i++) {
            result[i] = states.getQuick(i);
        }
        return result;
    }

    // What a resume's restore leaves on the runtime before its chain's first freeze: the
    // provisional repair stamp on the window and every function that is not latched.
    private static void stampRepairBaseline(LiveViewWindow window, ObjList<WindowFunction> functions) {
        window.onCheckpointPersisted(window.getCheckpointLogicalStateBytes(), LiveViewCheckpointContracts.REPAIR_BASELINE_GENERATION);
        for (int i = 0, n = functions.size(); i < n; i++) {
            final WindowFunction function = functions.getQuick(i);
            if (!function.isCheckpointFullScanRequired()) {
                function.onCheckpointPersisted(function.getCheckpointLogicalStateBytes(), LiveViewCheckpointContracts.REPAIR_BASELINE_GENERATION);
            }
        }
    }

    // The SELECT of a frontier-root case's anchored view, its filter where, or nothing.
    private static String anchoredFrontierRootView(String where) {
        return "SELECT ts, sym, x, sum(x) OVER w AS s FROM base" + where + FRONTIER_ROOT_WINDOW;
    }

    // A frontier-root case's expected text, whose timestamps carry three more digits over a nanosecond
    // base.
    private static String frontierRootText(String text, boolean isNanos) {
        return isNanos ? text.replace(".000000Z", ".000000000Z") : text;
    }

    // A 2026-01-01 microsecond literal at the given second-of-day offset. The whole
    // history sits inside one calendar day, so the base's DAY partitioning never
    // enters the picture.
    private static String timestamp(int secondOfDay) {
        return String.format("2026-01-01T00:%02d:%02d.000000Z", secondOfDay / 60, secondOfDay % 60);
    }

    private void appendAndRefresh(LiveViewRefreshJob job, int second, long value) throws Exception {
        setCurrentMicros(currentMicros + 200_000);
        execute("INSERT INTO base VALUES ('" + timestamp(second) + "', 'a', " + value + ")");
        drainWalQueue();
        drainJob(job);
        drainWalQueue();
    }

    private void assertCrashBeforeSuperblockPublish(int failureStage) throws Exception {
        assertMemoryLeak(() -> {
            createView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                final ObjList<WindowFunction> functions = unwrapWindowFunctions(instance);
                final LongList before = snapshotTimeline(instance);
                final long generationBefore = generation(instance);

                try (
                        LiveViewCheckpointTimelineStoreWriter writer =
                                new LiveViewCheckpointTimelineStoreWriter(configuration);
                        Path checkpointsDir = checkpointsDir(instance)
                ) {
                    writer.setTestFailureStage(failureStage);
                    try (LiveViewCheckpointTimelineStoreWriter.RepairCapture capture =
                                 writer.beginRepair(checkpointsDir, null, null, false)) {
                        captureRange(instance, capture, functions, ts(timestamp(30)), ts(timestamp(50)), new long[]{4, 6});
                        try {
                            publish(writer, capture, instance, ts(timestamp(50)), 2);
                            Assert.fail("expected the injected publication failure");
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "test failure after");
                        }
                    }
                }

                // Immutable-file publication is not the commit point: the prior
                // generation still resolves and every root is the one it was.
                Assert.assertEquals(generationBefore, generation(instance));
                final LongList after = snapshotTimeline(instance);
                Assert.assertEquals(before.size(), after.size());
                for (int i = 0; i < HISTORY_COMMITS; i++) {
                    assertSameRoot(before, after, i);
                    Assert.assertEquals(
                            before.getQuick(i * ENTRY_SIZE + ENTRY_EFFECTIVE_POSITION),
                            after.getQuick(i * ENTRY_SIZE + ENTRY_EFFECTIVE_POSITION)
                    );
                }
            }
            execute("DROP LIVE VIEW lv");
            execute("DROP TABLE base");
        });
    }

    @Test
    public void testRowsSpliceThroughThePrimaryIsNotPriced() throws Exception {
        // testRowsSpliceLocalizesFromTheDiscoveredBounds's converging ROWS splice with the
        // isolated runtime off, so it replays through the primary copied aside. Its capture
        // carries the repair's key domain and does not chain, and the price is for chains
        // reaching the end of the table: with scan.max.keys = 1 the ring's keys would refuse
        // any priced boundary, yet the splice still re-versions the 30s, 40s and 50s roots.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_ISOLATED_RUNTIME_ENABLED, "false");
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_SCAN_MAX_KEYS, 1);
        assertMemoryLeak(() -> {
            createRowsView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                final LongList before = snapshotTimeline(instance);
                final long generationBefore = generation(instance);
                final long declinesBefore = job.getStatsForTest().get(LiveViewRefreshStats.HEAD_MISS_SPLICE_KEY_BUDGET_DECLINE_COUNT);
                final long versionedBefore = instance.getCheckpointRepairRootsVersioned();

                appendAndRefresh(job, 25, 100);

                Assert.assertEquals(4, instance.getO3BoundaryReplayRows());
                Assert.assertEquals(3, instance.getCheckpointRepairRootsVersioned() - versionedBefore);
                Assert.assertEquals(0, job.getStatsForTest().get(LiveViewRefreshStats.HEAD_MISS_SPLICE_KEY_BUDGET_DECLINE_COUNT) - declinesBefore);
                Assert.assertEquals(HISTORY_COMMITS, entryCount(instance));
                Assert.assertEquals(generationBefore + 1, generation(instance));
                final LongList after = snapshotTimeline(instance);
                assertSameRoot(before, after, 1);
                assertNewRoot(before, after, 2);
                assertNewRoot(before, after, 3);
                assertNewRoot(before, after, 4);
                assertSameRoot(before, after, 5);
                assertNoRefreshFaults("lv");
            }
            TestUtils.assertSqlCursors(
                    engine,
                    sqlExecutionContext,
                    "SELECT ts, sym, sum(x) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) s FROM base",
                    "SELECT ts, sym, s FROM lv",
                    LOG,
                    true
            );
        });
    }

    @Test
    public void testRowsSpliceLocalizesFromTheDiscoveredBounds() throws Exception {
        // The ROWS shape reaches the same splice as RANGE, by discovery rather than by
        // arithmetic. A ROWS 3 PRECEDING frame at the i-th row above the change holds
        // the changed row exactly while i <= 3, so the row at 60s - the fourth above
        // 25s - has converged and H is its timestamp. Everything in [25s, 60s) is
        // re-emitted, the row at 60s is not, and neither are the two below the floor.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute(
                    "CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM NOW AS " +
                            "SELECT ts, sym, sum(x) OVER (" +
                            "PARTITION BY sym ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW" +
                            ") s FROM base"
            );
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                final LongList before = snapshotTimeline(instance);
                final long generationBefore = generation(instance);
                Assert.assertTrue(generationBefore > 1);

                appendAndRefresh(job, 25, 100);

                Assert.assertEquals(
                        "only the rows in [R, H) are re-emitted: 25s, 30s, 40s, 50s",
                        4,
                        instance.getO3BoundaryReplayRows()
                );
                Assert.assertEquals(
                        "a spliced timeline keeps every logical entry it had",
                        HISTORY_COMMITS,
                        entryCount(instance)
                );
                Assert.assertEquals(generationBefore + 1, generation(instance));

                final LongList after = snapshotTimeline(instance);
                // Prefix (10s, 20s): below the correction floor, so nothing about them
                // changed - not their payload roots and not their positions.
                assertSameRoot(before, after, 0);
                assertSameRoot(before, after, 1);
                Assert.assertEquals(1, after.getQuick(ENTRY_EFFECTIVE_POSITION));
                Assert.assertEquals(2, after.getQuick(ENTRY_SIZE + ENTRY_EFFECTIVE_POSITION));
                // Repaired interval (30s, 40s, 50s): new root versions off the replay,
                // and positions that count the row the replay inserted at 25s.
                assertNewRoot(before, after, 2);
                assertNewRoot(before, after, 3);
                assertNewRoot(before, after, 4);
                Assert.assertEquals(4, after.getQuick(2 * ENTRY_SIZE + ENTRY_EFFECTIVE_POSITION));
                Assert.assertEquals(5, after.getQuick(3 * ENTRY_SIZE + ENTRY_EFFECTIVE_POSITION));
                Assert.assertEquals(6, after.getQuick(4 * ENTRY_SIZE + ENTRY_EFFECTIVE_POSITION));
                // Converged suffix (60s): its frame no longer reaches the change, so its
                // payload root is reused and only its cumulative position moves.
                assertSameRoot(before, after, 5);
                Assert.assertEquals(6 + 1, after.getQuick(5 * ENTRY_SIZE + ENTRY_EFFECTIVE_POSITION));
            }

            assertQuery("select ts, sym, s from lv order by ts")
                    .expectSize()
                    .timestamp("ts")
                    .returns("ts\tsym\ts\n" +
                            "2026-01-01T00:00:10.000000Z\ta\t1.0\n" +
                            "2026-01-01T00:00:20.000000Z\ta\t3.0\n" +
                            "2026-01-01T00:00:25.000000Z\ta\t103.0\n" +
                            "2026-01-01T00:00:30.000000Z\ta\t106.0\n" +
                            "2026-01-01T00:00:40.000000Z\ta\t109.0\n" +
                            "2026-01-01T00:00:50.000000Z\ta\t112.0\n" +
                            "2026-01-01T00:01:00.000000Z\ta\t18.0\n" +
                            "2026-01-01T00:01:10.000000Z\ta\t22.0\n" +
                            "2026-01-01T00:01:20.000000Z\ta\t26.0\n" +
                            "2026-01-01T00:01:30.000000Z\ta\t30.0\n" +
                            "2026-01-01T00:01:40.000000Z\ta\t34.0\n" +
                            "2026-01-01T00:01:50.000000Z\ta\t38.0\n" +
                            "2026-01-01T00:02:00.000000Z\ta\t42.0\n");
        });
    }

    @Test
    public void testAParkedRowsRepairFreesItsKeyDomainWhenDiscarded() throws Exception {
        // A ROWS repair's plan carries Q in native memory, and the capture a parked repair
        // stages holds a copy of Q that nothing else can reach once the session is
        // discarded. Discarding must free it, and the view must still converge on the repair
        // a later turn replans.
        assertMemoryLeak(() -> {
            createRowsView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                parkRowsRepair(job, instance);

                instance.discardSuspendedRepair();
                Assert.assertNull(instance.getSuspendedRepair());

                setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, 1_000_000);
                driveRefreshToQuiescence(job);
                Assert.assertNull("the replanned repair must finish", instance.getSuspendedRepair());
            }
            assertRowsSpliceOutput();
        });
    }

    @Test
    public void testAParkedRowsRepairFreesItsKeyDomainWhenItsViewIsDropped() throws Exception {
        // The drop closes the parked session on the dropping thread, under the view's
        // refresh latch rather than on the worker, and that close is the last owner of the
        // capture's Q. It has to free it there and then: the dropped view leaves the
        // registry, so no later turn visits it, and a session the drop left behind would
        // hold its copy of Q until the worker closes. The worker's own plan keeps the Q it
        // derived until it plans its next repair, like after any repair; that plan belongs
        // to the worker, which may be planning another view's repair into it, so a drop on
        // another thread leaves it alone.
        assertMemoryLeak(() -> {
            createRowsView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                parkRowsRepair(job, instance);
                final LiveViewCheckpointRepairSession parked = instance.getSuspendedRepair();
                final LiveViewCheckpointOutputKeyDomain captureKeys = parkedCaptureKeys(parked);
                Assert.assertTrue("the capture must hold Q in native memory", captureKeys.getSlotCount() > 0);

                execute("DROP LIVE VIEW lv");

                // Before the worker runs again, let alone closes.
                Assert.assertTrue(instance.isDropped());
                Assert.assertNull("the drop must let go of the parked repair", instance.getSuspendedRepair());
                Assert.assertEquals("the drop must free the capture's copy of Q", 0, captureKeys.getSlotCount());
                Assert.assertFalse("the drop must close the session's plan", parked.getPlan().hasOutputKeyDomain());
                Assert.assertNull(parked.getPlan().getOutputKeyDomain());

                drainJob(job);
            }
        });
    }

    @Test
    public void testAParkedRowsRepairFreesItsKeyDomainWhenItsWorkerCloses() throws Exception {
        // A closing worker frees its own plan, Q included, and then abandons the repair it
        // parked. The parked session reaches into nothing of that plan, and its close is the
        // last owner of the capture's Q. The next worker replans the same late row.
        assertMemoryLeak(() -> {
            createRowsView();
            final LiveViewInstance instance;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                instance = buildHistory(job);
                parkRowsRepair(job, instance);
            }
            Assert.assertNull("a closing worker must let go of its repair", instance.getSuspendedRepair());

            setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, 1_000_000);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                Assert.assertNull("the replanned repair must finish", instance.getSuspendedRepair());
            }
            assertRowsSpliceOutput();
        });
    }

    @Test
    public void testAParkedRowsRepairFreesItsKeyDomainWhenItResumesToTheEnd() throws Exception {
        assertMemoryLeak(() -> {
            createRowsView();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                parkRowsRepair(job, instance);

                final long resumesBefore = instance.getCheckpointRepairResumes();
                setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, 1_000_000);
                driveRefreshToQuiescence(job);
                Assert.assertTrue(
                        "the parked repair must resume rather than be replanned",
                        instance.getCheckpointRepairResumes() > resumesBefore
                );
                Assert.assertNull("the repair must finish", instance.getSuspendedRepair());
                // The resumed turn works from the session's copy of the plan, which records that
                // the repair proved Q and holds no keys. A turn that asked it for Q would fault,
                // and the retry would replan the repair it was meant to finish.
                assertNoRefreshFaults("lv");
            }
            assertRowsSpliceOutput();
        });
    }

    @Test
    public void testAParkedRowsRepairHoldsOneCopyOfAWideKeyDomain() throws Exception {
        // Q is as wide as the keys a ROWS repair re-emits, and a parked repair holds it for every
        // turn it waits. The staged capture keeps a native copy of its own, because the worker
        // plans its next repair into the plan Q came out of while the capture still owes its
        // publication. The session needs only the fact that Q was proved, not a second copy of
        // it: at the default key cap that copy is tens of megabytes per parked view. The test
        // measures the parked repair's key domains alone, by closing each one: the rest of what
        // the parked repair frees shares their memory tag and is no copy of Q.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL CAPACITY 8192, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute(
                    "CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM NOW AS " +
                            "SELECT ts, sym, sum(x) OVER (" +
                            "PARTITION BY sym ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW" +
                            ") s FROM base"
            );
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                final long start = ts(timestamp(0));
                for (int commit = 1; commit <= WIDE_ROWS_COMMITS; commit++) {
                    // Key 's' || x at x microseconds past the commit's second, for x in [1, keys].
                    execute(
                            "INSERT INTO base SELECT (" + (start + commit * 10_000_000L) + " + x)::timestamp,"
                                    + " concat('s', x), x FROM long_sequence(" + WIDE_ROWS_KEYS + ")"
                    );
                    driveRefreshToQuiescence(job);
                }
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(instance);
                Assert.assertEquals(WIDE_ROWS_COMMITS, entryCount(instance));

                // The late row for s1 at 25s. s1's frame has converged by its row at 60s, and
                // every key has a row in [25s, 60s), so Q is the whole key domain.
                setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, 1);
                setCurrentMicros(currentMicros + 200_000);
                execute("INSERT INTO base VALUES ('" + timestamp(25) + "', 's1', 100)");
                drainWalQueue();
                driveUntilRepairParks(job, instance);
                final LiveViewCheckpointRepairSession parked = instance.getSuspendedRepair();
                final LiveViewCheckpointOutputKeyDomain captureKeys = parkedCaptureKeys(parked);
                Assert.assertEquals("Q must span every key", WIDE_ROWS_KEYS, captureKeys.size());
                Assert.assertTrue(parked.getPlan().hasOutputKeyDomain());
                final long copyBytes;
                try (LiveViewCheckpointOutputKeyDomain copy = new LiveViewCheckpointOutputKeyDomain()) {
                    final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LIVE_VIEW_IN_MEM);
                    copy.copyFrom(captureKeys);
                    copyBytes = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LIVE_VIEW_IN_MEM) - before;
                }
                Assert.assertTrue(copyBytes > 0);

                // The session's plan holds native memory only in its key domain, which its close()
                // frees; the capture's domain is the capture's copy of Q. Both closes are
                // idempotent, so the discard below closes them again harmlessly.
                final long parkedBytes = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LIVE_VIEW_IN_MEM);
                parked.getPlan().close();
                final long planKeyBytes = parkedBytes - Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LIVE_VIEW_IN_MEM);
                captureKeys.close();
                final long keyDomainBytes = parkedBytes - Unsafe.getMemUsedByTag(MemoryTag.NATIVE_LIVE_VIEW_IN_MEM);
                final String sizes = " [copyBytes=" + copyBytes + ", planKeyBytes=" + planKeyBytes
                        + ", keyDomainBytes=" + keyDomainBytes + ']';
                Assert.assertEquals("the parked session's plan must hold no copy of Q" + sizes, 0, planKeyBytes);
                Assert.assertTrue("the capture must hold its copy of Q" + sizes, keyDomainBytes >= copyBytes);
                Assert.assertTrue("a parked repair must hold one copy of Q, not two" + sizes, keyDomainBytes < 2 * copyBytes);

                engine.getLiveViewRegistry().discardSuspendedRepairs();
                Assert.assertNull(instance.getSuspendedRepair());

                // The view still converges on the repair a later turn replans.
                setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, 1_000_000);
                driveRefreshToQuiescence(job);
                Assert.assertNull("the replanned repair must finish", instance.getSuspendedRepair());
            }
            assertQuery("SELECT count() FROM lv")
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n" + (WIDE_ROWS_COMMITS * WIDE_ROWS_KEYS + 1) + '\n');
            assertQuery("SELECT ts, s FROM lv WHERE sym = 's1' ORDER BY ts")
                    .timestamp("ts")
                    .returns("""
                            ts\ts
                            2026-01-01T00:00:10.000001Z\t1.0
                            2026-01-01T00:00:20.000001Z\t2.0
                            2026-01-01T00:00:25.000000Z\t102.0
                            2026-01-01T00:00:30.000001Z\t103.0
                            2026-01-01T00:00:40.000001Z\t103.0
                            2026-01-01T00:00:50.000001Z\t103.0
                            2026-01-01T00:01:00.000001Z\t4.0
                            2026-01-01T00:01:10.000001Z\t4.0
                            2026-01-01T00:01:20.000001Z\t4.0
                            """);
        });
    }

    @Test
    public void testLaggingRowsFrameSplicesOnTheDiscoveredCount() throws Exception {
        // The ROWS counterpart of testLaggingRangeFrameSplicesOnTheLookBehindAlone. The
        // discovery counts predecessors, not frame extent: the frame at the i-th row above
        // the change spans [i - 3, i - 1] rows back from itself, so it holds the changed row
        // while 1 <= i <= 3 and the row at 60s - the fourth above 25s - has converged. That
        // is the same H the unlagged frame discovers, and the same 4 rows are re-emitted.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute(
                    "CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM NOW AS " +
                            "SELECT ts, sym, sum(x) OVER (" +
                            "PARTITION BY sym ORDER BY ts ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING" +
                            ") s FROM base"
            );
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                final LongList before = snapshotTimeline(instance);
                final long generationBefore = generation(instance);

                appendAndRefresh(job, 25, 100);

                Assert.assertEquals(
                        "only the rows in [R, H) are re-emitted: 25s, 30s, 40s, 50s",
                        4,
                        instance.getO3BoundaryReplayRows()
                );
                Assert.assertEquals(
                        "a spliced timeline keeps every logical entry it had",
                        HISTORY_COMMITS,
                        entryCount(instance)
                );
                Assert.assertEquals(generationBefore + 1, generation(instance));

                final LongList after = snapshotTimeline(instance);
                assertSameRoot(before, after, 0);
                assertSameRoot(before, after, 1);
                assertNewRoot(before, after, 2);
                assertNewRoot(before, after, 3);
                assertNewRoot(before, after, 4);
                assertSameRoot(before, after, 5);
            }
            assertNoRefreshFaults("lv");

            // The oracle: the row at 25s enters the frame of the next three rows and leaves
            // the frame of the fourth, so 30s, 40s and 50s move and 60s does not. The
            // earliest row has no predecessor, so its frame is empty.
            assertQuery("select ts, sym, s from lv order by ts")
                    .expectSize()
                    .timestamp("ts")
                    .returns("ts\tsym\ts\n" +
                            "2026-01-01T00:00:10.000000Z\ta\tnull\n" +
                            "2026-01-01T00:00:20.000000Z\ta\t1.0\n" +
                            "2026-01-01T00:00:25.000000Z\ta\t3.0\n" +
                            "2026-01-01T00:00:30.000000Z\ta\t103.0\n" +
                            "2026-01-01T00:00:40.000000Z\ta\t105.0\n" +
                            "2026-01-01T00:00:50.000000Z\ta\t107.0\n" +
                            "2026-01-01T00:01:00.000000Z\ta\t12.0\n" +
                            "2026-01-01T00:01:10.000000Z\ta\t15.0\n" +
                            "2026-01-01T00:01:20.000000Z\ta\t18.0\n" +
                            "2026-01-01T00:01:30.000000Z\ta\t21.0\n" +
                            "2026-01-01T00:01:40.000000Z\ta\t24.0\n" +
                            "2026-01-01T00:01:50.000000Z\ta\t27.0\n" +
                            "2026-01-01T00:02:00.000000Z\ta\t30.0\n");
        });
    }

    @Test
    public void testUnboundedStartLastValueSplicesOnTheHighBoundLag() throws Exception {
        // The frame starts at UNBOUNDED PRECEDING, which is what the CREATE-time reject used
        // to turn away and what a whole-history rebuild is the fallback for. last_value
        // accumulates nothing: it emits the row 2 back, so its state is the 2 values behind
        // the current row and the discovery runs on that count rather than on the frame's.
        // Inserting at 25s leaves the 2nd predecessor of every row from 50s up where it was -
        // 30s reads 20s and 40s reads 25s, but 50s reads 30s both before and after - so only
        // the 2 rows above the change move and the repair re-emits [25s, 50s).
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute(
                    "CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM NOW AS " +
                            "SELECT ts, sym, last_value(x) OVER (" +
                            "PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING" +
                            ") l FROM base"
            );
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewInstance instance = buildHistory(job);
                final LongList before = snapshotTimeline(instance);
                final long generationBefore = generation(instance);

                appendAndRefresh(job, 25, 100);

                Assert.assertEquals(
                        "only the rows in [R, H) are re-emitted: 25s, 30s, 40s",
                        3,
                        instance.getO3BoundaryReplayRows()
                );
                Assert.assertEquals(
                        "a spliced timeline keeps every logical entry it had",
                        HISTORY_COMMITS,
                        entryCount(instance)
                );
                Assert.assertEquals(generationBefore + 1, generation(instance));

                // The prefix and the converged suffix keep their payload roots by page
                // identity, which is what separates a localized repair from the whole-history
                // rebuild an unbounded frame start took before: that one versions every root.
                final LongList after = snapshotTimeline(instance);
                assertSameRoot(before, after, 0);
                assertSameRoot(before, after, 1);
                assertNewRoot(before, after, 2);
                assertNewRoot(before, after, 3);
                assertSameRoot(before, after, 4);
                assertSameRoot(before, after, 5);
            }
            assertNoRefreshFaults("lv");

            // The oracle: every row emits the value 2 rows behind it. The insert shifts what
            // 30s and 40s read and leaves 50s onward reading the rows they already did.
            assertQuery("select ts, sym, l from lv order by ts")
                    .expectSize()
                    .timestamp("ts")
                    .returns("ts\tsym\tl\n" +
                            "2026-01-01T00:00:10.000000Z\ta\tnull\n" +
                            "2026-01-01T00:00:20.000000Z\ta\tnull\n" +
                            "2026-01-01T00:00:25.000000Z\ta\t1\n" +
                            "2026-01-01T00:00:30.000000Z\ta\t2\n" +
                            "2026-01-01T00:00:40.000000Z\ta\t100\n" +
                            "2026-01-01T00:00:50.000000Z\ta\t3\n" +
                            "2026-01-01T00:01:00.000000Z\ta\t4\n" +
                            "2026-01-01T00:01:10.000000Z\ta\t5\n" +
                            "2026-01-01T00:01:20.000000Z\ta\t6\n" +
                            "2026-01-01T00:01:30.000000Z\ta\t7\n" +
                            "2026-01-01T00:01:40.000000Z\ta\t8\n" +
                            "2026-01-01T00:01:50.000000Z\ta\t9\n" +
                            "2026-01-01T00:02:00.000000Z\ta\t10\n");
        });
    }

    // Asserts the rows of a frontier-root case's view, ordered by timestamp and key.
    private void assertFrontierRootRows(String expected, boolean isNanos) throws Exception {
        assertQuery("SELECT ts, sym, x, s FROM lv ORDER BY ts, sym")
                .noLeakCheck()
                .expectSize()
                .timestamp("ts")
                .returns(frontierRootText(expected, isNanos));
    }

    // Compares a frontier-root case's view rows above T with the anchored sum recomputed over the base
    // rows the filter where keeps, which no longer hold T's day.
    private void assertFrontierRootRowsAboveTMatchTheBase(String where) throws Exception {
        assertSqlCursors(
                "SELECT * FROM (SELECT ts, sym, x, " + FRONTIER_ROOT_ORACLE_SUM + " FROM base" + where + ") "
                        + "WHERE ts > '" + FRONTIER_ROOT_TS + "' ORDER BY ts, sym",
                "SELECT ts, sym, x, s FROM lv WHERE ts > '" + FRONTIER_ROOT_TS + "' ORDER BY ts, sym"
        );
    }

    /**
     * The output {@link #testRowsSpliceLocalizesFromTheDiscoveredBounds} pins for the
     * ROWS view once the correction at 25s is repaired, whichever way the repair got there.
     */
    private void assertRowsSpliceOutput() throws Exception {
        assertQuery("select ts, sym, s from lv order by ts")
                .expectSize()
                .timestamp("ts")
                .returns("""
                        ts\tsym\ts
                        2026-01-01T00:00:10.000000Z\ta\t1.0
                        2026-01-01T00:00:20.000000Z\ta\t3.0
                        2026-01-01T00:00:25.000000Z\ta\t103.0
                        2026-01-01T00:00:30.000000Z\ta\t106.0
                        2026-01-01T00:00:40.000000Z\ta\t109.0
                        2026-01-01T00:00:50.000000Z\ta\t112.0
                        2026-01-01T00:01:00.000000Z\ta\t18.0
                        2026-01-01T00:01:10.000000Z\ta\t22.0
                        2026-01-01T00:01:20.000000Z\ta\t26.0
                        2026-01-01T00:01:30.000000Z\ta\t30.0
                        2026-01-01T00:01:40.000000Z\ta\t34.0
                        2026-01-01T00:01:50.000000Z\ta\t38.0
                        2026-01-01T00:02:00.000000Z\ta\t42.0
                        """);
    }

    /**
     * A stalled repair replays through the frontier, so its replacement holds the output of
     * every base commit up to its pinned snapshot, the un-consumed commit of a row tying the
     * frontier included. The drain that repeats the repair once the block lands re-reads
     * that commit, on a turn of its own under a one-commit budget, and its row ties the
     * frontier the replay left the runtime at, so a strict out-of-order compare lets it
     * through. The turn's flush appended the row next to the copy the block holds, and the
     * late commit's repair on the next turn covered its own segment only, which left both
     * copies in place.
     */
    private void assertStalledApplyRepeatsTheRepairOverATieCommit(boolean isInMemory) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_REFRESH_TURN_MAX_COMMITS, 1);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL INDEX, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms " + (isInMemory ? "IN MEMORY 1h " : "")
                    + "START FROM BEGINNING AS SELECT ts, sym, rank() OVER w AS r FROM base"
                    + " WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1h', ts))");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("""
                        INSERT INTO base VALUES
                        ('2026-01-14T23:10:00.000000Z', 'AA', 1),
                        ('2026-01-14T23:40:00.000000Z', 'AA', 2),
                        ('2026-01-15T00:05:00.000000Z', 'ZZ', 3),
                        ('2026-01-15T00:09:00.000000Z', 'AA', 4)
                        """);
                drainWalQueue();
                driveRefreshToQuiescence(job);
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(instance);
                final long processedBefore = instance.getLastProcessedSeqTxn();

                // A commit whose only row ties the frontier, drained under a held flush.
                execute("INSERT INTO base VALUES ('2026-01-15T00:09:00.000000Z', 'ZZ', 5)");
                drainWalQueue();
                setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                instance.setLastFlushTimeUs(currentMicros);
                drainJob(job);
                Assert.assertEquals(
                        "the held flush must leave the tie commit unconsumed",
                        processedBefore,
                        instance.getLastProcessedSeqTxn()
                );

                // A late row a segment below, whose repair replays through the frontier.
                execute("INSERT INTO base VALUES ('2026-01-14T23:50:00.000000Z', 'ZZ', 6)");
                drainWalQueue();
                setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                instance.setLastFlushTimeUs(currentMicros);
                hooks(job).setSimulateRepairApplyFailure(true);
                // Exactly one pass, so the fallback scan does not land the replacement.
                Assert.assertTrue(job.run());
                drainWalQueue();
                Assert.assertNotEquals(
                        "the repair's replacement must stay unapplied",
                        Numbers.LONG_NULL,
                        instance.getPendingReplacementLvSeqTxn()
                );
                Assert.assertEquals(processedBefore, instance.getLastProcessedSeqTxn());

                hooks(job).setSimulateRepairApplyFailure(false);
                driveRefreshToQuiescence(job);
                Assert.assertEquals(Numbers.LONG_NULL, instance.getPendingReplacementLvSeqTxn());
            }

            assertQuery("SELECT * FROM lv ORDER BY ts, sym")
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tsym\tr
                            2026-01-14T23:10:00.000000Z\tAA\t1
                            2026-01-14T23:40:00.000000Z\tAA\t2
                            2026-01-14T23:50:00.000000Z\tZZ\t1
                            2026-01-15T00:05:00.000000Z\tZZ\t1
                            2026-01-15T00:09:00.000000Z\tAA\t1
                            2026-01-15T00:09:00.000000Z\tZZ\t2
                            """);
        });
    }

    /**
     * The filtered frontier-root case of
     * {@link #testAFilteredHeadMissAboveTheFrontierReVersionsTheFrontierRootItsTieGrew}, its head miss
     * replaying one row a turn when {@code isReplayedRowByRow}. The view keeps rows of x below 100.
     */
    private void assertTheFilteredFrontierRootCountsItsTie(boolean isReplayedRowByRow) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, FRONTIER_ROOT_CHECKPOINT_ROWS);
        final LiveViewEventRecorder events = new LiveViewEventRecorder();
        events.start();
        try {
            assertMemoryLeak(() -> {
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    final LiveViewInstance instance = seedFrontierRoot(job, "TIMESTAMP", "", anchoredFrontierRootView(" WHERE x < 100"), FRONTIER_ROOT_TIE);
                    final LongList before = snapshotTimeline(instance);
                    final long versionedBefore = instance.getCheckpointRepairRootsVersioned();
                    final LongList spliced = new LongList();
                    final StringSink captured = new StringSink();
                    probeTheSpliceAtItsClosingSeal(job, instance, spliced, captured);
                    final String filteredRows = "('2026-01-02T09:30:00.000000Z', 'a', 160.0), "
                            + "('2026-01-02T10:00:00.000000Z', 'a', 320.0), ('2026-01-02T09:20:00.000000Z', 'b', 640.0)";
                    if (isReplayedRowByRow) {
                        commitAboveTheFrontierRootRowByRow(job, instance, filteredRows, 0);
                    } else {
                        commitFrontierRootRows(job, filteredRows);
                    }
                    Assert.assertEquals("the head miss re-versions the frontier root", versionedBefore + 1, instance.getCheckpointRepairRootsVersioned());
                    // At T the replay holds a and b, which the root images complete, and counts the tie.
                    assertTheFrontierRootSplice(before, spliced, captured, 4, 2);
                    // The frontier is the root's own timestamp, where the closing seal re-stamps the head.
                    assertCheckpointLadder(instance, false, FRONTIER_ROOT_TS + " -> 4\n");
                    Assert.assertEquals("[0]", checkpointTimelineIds(instance).toString());
                    assertFrontierRootRows(FRONTIER_ROOT_ROWS_FROZEN, false);
                    // In order above T: no seal is due, so the root at T stays the newest.
                    commitFrontierRootRows(job, "('2026-01-02T09:10:00.000000Z', 'b', 16.0)");
                    assertCheckpointLadder(instance, false, FRONTIER_ROOT_TS + " -> 4\n");
                }
                // The restart restores from the root at T, and replays the row above it.
                restartLiveViewsAndRecover();
                assertRestoredFromTimeline("lv");
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    commitTheLateRowOverTheFrontierRoot(job, "('2026-01-02T09:05:00.000000Z', 'a', 1.0)", """
                            2026-01-02T09:00:00.000000Z -> 4
                            2026-01-02T09:10:00.000000Z -> 6
                            """, false);
                }
                assertFrontierRootRows("""
                        ts\tsym\tx\ts
                        2026-01-01T09:00:00.000000Z\ta\t1.0\t1.0
                        2026-01-02T08:00:00.000000Z\tb\t2.0\t2.0
                        2026-01-02T09:00:00.000000Z\ta\t4.0\t4.0
                        2026-01-02T09:00:00.000000Z\tb\t8.0\t10.0
                        2026-01-02T09:05:00.000000Z\ta\t1.0\t5.0
                        2026-01-02T09:10:00.000000Z\tb\t16.0\t26.0
                        """, false);
                assertSqlCursors(
                        "SELECT ts, sym, x, " + FRONTIER_ROOT_ORACLE_SUM + " FROM base WHERE x < 100 ORDER BY ts, sym",
                        "SELECT ts, sym, x, s FROM lv ORDER BY ts, sym"
                );
            });
            events.assertNotLoggedAtLevel(LogLevel.CRITICAL);
        } finally {
            events.stop();
        }
    }

    /**
     * The frontier-root case of
     * {@link #testAHeadMissAboveTheFrontierReVersionsTheFrontierRootTheBaseLostRowsUnder}, with
     * {@code timestampType} for the base's designated timestamp, {@code viewOptions} between the view's
     * FLUSH EVERY and START FROM, {@code where} for its filter, which keeps every row but
     * {@code spacerRow}, and {@code removal} taking T's day from the base. A {@code spacerRow}, when not
     * null, commits above T ahead of the removal. With {@code isRestartedBeforeTheLateRow} the late row
     * comes after a restart, and with {@code isReplayedRowByRow} the head miss replays one row a turn.
     */
    private void assertTheFrontierRootTheBaseLostAnchorsTheLateRow(
            String timestampType,
            String viewOptions,
            String where,
            @Nullable String spacerRow,
            String removal,
            boolean isRestartedBeforeTheLateRow,
            boolean isReplayedRowByRow
    ) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, FRONTIER_ROOT_CHECKPOINT_ROWS);
        final boolean isNanos = "TIMESTAMP_NS".equals(timestampType);
        final LiveViewEventRecorder events = new LiveViewEventRecorder();
        events.start();
        try {
            assertMemoryLeak(() -> {
                LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1);
                try {
                    final LiveViewInstance instance = seedFrontierRoot(job, timestampType, viewOptions, anchoredFrontierRootView(where), FRONTIER_ROOT_TIE);
                    if (spacerRow != null) {
                        commitFrontierRootRows(job, spacerRow);
                    }
                    removeTheFrontierRootDay(job, instance, removal);
                    final LongList before = snapshotTimeline(instance);
                    final long versionedBefore = instance.getCheckpointRepairRootsVersioned();
                    final LongList spliced = new LongList();
                    final StringSink captured = new StringSink();
                    probeTheSpliceAtItsClosingSeal(job, instance, spliced, captured);
                    if (isReplayedRowByRow) {
                        // 09:20, the first row the replay reads, lies above T, so the turn that reads it
                        // freezes the root ahead of the row.
                        commitAboveTheFrontierRootRowByRow(job, instance, FRONTIER_ROOT_ROWS_ABOVE, 1);
                    } else {
                        commitFrontierRootRows(job, FRONTIER_ROOT_ROWS_ABOVE);
                    }
                    Assert.assertEquals("the head miss re-versions the frontier root", versionedBefore + 1, instance.getCheckpointRepairRootsVersioned());
                    // The base lost every row of T's day the replay would warm the root from: it
                    // holds no key, and counts the 2 rows the view keeps below T.
                    assertTheFrontierRootSplice(before, spliced, captured, 2, 0);
                    assertCheckpointLadder(instance, isNanos, frontierRootText("""
                            2026-01-02T09:00:00.000000Z -> 2
                            2026-01-02T10:00:00.000000Z -> 5
                            """, isNanos));
                    Assert.assertEquals("[0,1]", checkpointTimelineIds(instance).toString());
                    assertFrontierRootRows(FRONTIER_ROOT_ROWS_AFTER_THE_HEAD_MISS, isNanos);
                    if (isRestartedBeforeTheLateRow) {
                        job = Misc.free(job);
                        restartLiveViewsAndRecover();
                        assertRestoredFromTimeline("lv");
                        job = new LiveViewRefreshJob(0, engine, 1);
                    }
                    commitTheLateRowOverTheFrontierRoot(job, FRONTIER_ROOT_LATE_ROW, """
                            2026-01-02T09:00:00.000000Z -> 2
                            2026-01-02T10:00:00.000000Z -> 6
                            """, isNanos);
                } finally {
                    Misc.free(job);
                }
                assertFrontierRootRows(FRONTIER_ROOT_ROWS_AFTER_THE_LATE_ROW, isNanos);
                assertFrontierRootRowsAboveTMatchTheBase(where);
                restartLiveViewsAndRecover();
                assertRestoredFromTimeline("lv");
                assertFrontierRootRows(FRONTIER_ROOT_ROWS_AFTER_THE_LATE_ROW, isNanos);
            });
            events.assertNotLoggedAtLevel(LogLevel.CRITICAL);
        } finally {
            events.stop();
        }
    }

    /**
     * The tie-only frontier-root case over anchored rank and lag, which every chained boundary images
     * whole, priced against the rows the head miss reads under a key budget of 1: {@code tieRows} at
     * T, then {@link #FRONTIER_ROOT_ROWS_ABOVE}. A null {@code declineLog} expects the splice to keep
     * the frontier root; otherwise the price refuses it, logging {@code declineLog}. Either way the
     * closing seal, whose batch reaches back to T, leaves the view the one root of {@code ladder}.
     */
    private void assertTheKeyBudgetPricesTheFrontierRoot(String tieRows, String ladder, @Nullable String declineLog) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_SCAN_MAX_KEYS, 1);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, FRONTIER_ROOT_CHECKPOINT_ROWS);
        final boolean isKept = declineLog == null;
        final String oracle = "SELECT ts, sym, x, rank() OVER (PARTITION BY sym, timestamp_floor('d', ts) ORDER BY ts) AS r, "
                + "lag(x) OVER (PARTITION BY sym, timestamp_floor('d', ts) ORDER BY ts) AS l FROM base ORDER BY ts, sym";
        final String view = "SELECT ts, sym, x, r, l FROM lv ORDER BY ts, sym";
        final LiveViewEventRecorder events = new LiveViewEventRecorder();
        events.start();
        try {
            assertMemoryLeak(() -> {
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    final LiveViewInstance instance = seedFrontierRoot(
                            job,
                            "TIMESTAMP",
                            "",
                            "SELECT ts, sym, x, rank() OVER w AS r, lag(x) OVER w AS l FROM base" + FRONTIER_ROOT_WINDOW,
                            tieRows
                    );
                    final LiveViewRefreshStats stats = job.getStatsForTest();
                    final long declinesBefore = stats.get(LiveViewRefreshStats.HEAD_MISS_SPLICE_KEY_BUDGET_DECLINE_COUNT);
                    final long versionedBefore = instance.getCheckpointRepairRootsVersioned();
                    commitFrontierRootRows(job, FRONTIER_ROOT_ROWS_ABOVE);
                    Assert.assertEquals(
                            "a kept splice re-versions the frontier root",
                            versionedBefore + (isKept ? 1 : 0),
                            instance.getCheckpointRepairRootsVersioned()
                    );
                    Assert.assertEquals(
                            "a refused one declines once",
                            declinesBefore + (isKept ? 0 : 1),
                            stats.get(LiveViewRefreshStats.HEAD_MISS_SPLICE_KEY_BUDGET_DECLINE_COUNT)
                    );
                    assertCheckpointLadder(instance, false, ladder);
                }
                assertNoRefreshFaults("lv");
                assertSqlCursors(oracle, view);
                restartLiveViewsAndRecover();
                assertRestoredFromTimeline("lv");
                assertSqlCursors(oracle, view);
            });
            if (!isKept) {
                events.assertLogged(LiveViewEvent.O3_HEAD_MISS_SPLICE_DECLINED, declineLog);
            }
            events.assertNotLoggedAtLevel(LogLevel.CRITICAL);
        } finally {
            events.stop();
        }
    }

    private LiveViewInstance buildHistory(LiveViewRefreshJob job) throws Exception {
        return buildHistory(job, HISTORY_COMMITS);
    }

    private LiveViewInstance buildHistory(LiveViewRefreshJob job, int commits) throws Exception {
        for (int commit = 1; commit <= commits; commit++) {
            appendAndRefresh(job, commit * 10, commit);
        }
        final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
        Assert.assertNotNull(instance);
        Assert.assertEquals(commits, entryCount(instance));
        return instance;
    }

    // An anchored view sealed one root per commit, all in one day: a (x = 1) at 00:10, k (x = 5)
    // at 00:20, then c, d and e at 00:30, 00:40 and 00:50 - R0 holds a, R1 a and k.
    private LiveViewInstance buildKeyHistory(LiveViewRefreshJob job) throws Exception {
        execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM NOW AS SELECT ts, sym, sum(x) OVER w s FROM base"
                + " WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')");
        final String[] syms = {"a", "k", "c", "d", "e"};
        for (int i = 0; i < syms.length; i++) {
            setCurrentMicros(currentMicros + 200_000);
            execute("INSERT INTO base VALUES ('" + timestamp((i + 1) * 10) + "', '" + syms[i] + "', " + (i == 1 ? 5 : 1) + ")");
            drainWalQueue();
            drainJob(job);
            drainWalQueue();
        }
        final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
        Assert.assertNotNull(instance);
        Assert.assertEquals(5, entryCount(instance));
        return instance;
    }

    /**
     * The same forward history {@link #buildHistory(LiveViewRefreshJob, int)}
     * drives, for a cadence coarser than one root per commit: the caller sets
     * {@code cairo.live.view.checkpoint.rows} itself and this asserts nothing
     * about the root count, so the newest root is free to lag the frontier.
     */
    private LiveViewInstance buildSparseHistory(LiveViewRefreshJob job, int commits) throws Exception {
        for (int commit = 1; commit <= commits; commit++) {
            appendAndRefresh(job, commit * 10, commit);
        }
        final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
        Assert.assertNotNull(instance);
        return instance;
    }

    private void captureRange(
            LiveViewInstance instance,
            LiveViewCheckpointTimelineStoreWriter.RepairCapture capture,
            ObjList<WindowFunction> functions,
            long lowTimestampInclusive,
            long highTimestampExclusive,
            long[] effectivePositions
    ) {
        final ObjList<LiveViewCheckpointTimelineEntry> entries = new ObjList<>();
        try (
                LiveViewCheckpointMetaStore store = openStore(instance);
                LiveViewCheckpointGenerationPin pin = store.pin();
                LiveViewCheckpointTimelineReader reader = openTimelineReader(instance)
        ) {
            reader.range(
                    pin.getTimelineRootRef(),
                    lowTimestampInclusive,
                    highTimestampExclusive,
                    entry -> entries.add(new LiveViewCheckpointTimelineEntry().copyFrom(entry))
            );
        }
        Assert.assertEquals(effectivePositions.length, entries.size());
        for (int i = 0, n = entries.size(); i < n; i++) {
            capture.capture(entries.getQuick(i), functions, instance.getAnchorWindow(), effectivePositions[i]);
        }
    }

    /**
     * Commits {@code rows} above a frontier-root case's T under a replay budget of one row, and drives
     * the head miss they take one refresh turn at a time. On every turn it parks, its one boundary is
     * the root at T, frozen {@code capturedBoundaries} times.
     */
    private void commitAboveTheFrontierRootRowByRow(
            LiveViewRefreshJob job,
            LiveViewInstance instance,
            String rows,
            int capturedBoundaries
    ) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, 1);
        try {
            execute("INSERT INTO base VALUES " + rows);
            drainWalQueue();
            int parks = 0;
            for (int turn = 0; turn < 64; turn++) {
                setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                if (!job.processNotificationsForTest()) {
                    break;
                }
                final LiveViewCheckpointRepairSession parked = instance.getSuspendedRepair();
                if (parked != null) {
                    parks++;
                    Assert.assertEquals("the splice's one boundary", 1, parked.getBoundaries().size());
                    Assert.assertEquals("is the root at T", ts(FRONTIER_ROOT_TS), parked.getBoundaries().getQuick(0).maxTimestamp);
                    Assert.assertEquals("frozen ahead of the park", capturedBoundaries, parked.getCapturedBoundaries());
                }
            }
            Assert.assertTrue("the replay must have parked", parks > 0);
            Assert.assertNull("the repair must finish", instance.getSuspendedRepair());
        } finally {
            setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, 1_000_000);
        }
        driveRefreshToQuiescence(job);
    }

    private void commitFrontierRootRows(LiveViewRefreshJob job, String rows) throws Exception {
        execute("INSERT INTO base VALUES " + rows);
        drainWalQueue();
        driveRefreshToQuiescence(job);
    }

    // Commits a late row between a frontier-root case's T and its view's frontier, and asserts its
    // repair resumed from a root below it, leaving the timeline ladder.
    private void commitTheLateRowOverTheFrontierRoot(LiveViewRefreshJob job, String row, String ladder, boolean isNanos) throws Exception {
        final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
        Assert.assertNotNull(instance);
        final long resumesBefore = job.getStatsForTest().getRouteCount(LiveViewCheckpointRepairRoute.ROUTE_RESUME_FROM_ANCHOR);
        commitFrontierRootRows(job, row);
        Assert.assertEquals(
                "the late row resumes from a root below it",
                resumesBefore + 1,
                job.getStatsForTest().getRouteCount(LiveViewCheckpointRepairRoute.ROUTE_RESUME_FROM_ANCHOR)
        );
        Assert.assertEquals(LiveViewCheckpointRepairPlan.DISPOSITION_RESUME_FROM_ANCHOR, instance.getCheckpointRepairLastDisposition());
        assertCheckpointLadder(instance, isNanos, frontierRootText(ladder, isNanos));
    }

    private long coveredLvSeqTxn(LiveViewInstance instance) {
        try (LiveViewCheckpointMetaStore store = openStore(instance)) {
            return store.getSuperblock().coveredLvSeqTxn;
        }
    }

    /**
     * The ROWS shape {@link #testRowsSpliceLocalizesFromTheDiscoveredBounds} splices: its
     * repair carries an output key domain, which a RANGE repair never does.
     */
    private void createRowsView() throws Exception {
        execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute(
                "CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM NOW AS " +
                        "SELECT ts, sym, sum(x) OVER (" +
                        "PARTITION BY sym ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW" +
                        ") s FROM base"
        );
    }

    private void createView() throws Exception {
        execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute(
                "CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM NOW AS " +
                        "SELECT ts, sym, sum(x) OVER (" +
                        "PARTITION BY sym ORDER BY ts RANGE BETWEEN '30' SECOND PRECEDING AND CURRENT ROW" +
                        ") s FROM base"
        );
    }

    /**
     * The same shape as {@link #createWideRangeView()} over a frame narrow enough that a
     * correction deep in history converges below the runtime frontier while one near the
     * head does not. That is what lets a single view produce both repairs the parked-repair
     * guard has to tell apart: a converging one, which replays in an isolated runtime and
     * leaves it cached on the view, and an end-of-frame one, which replays through the
     * primary runtime.
     */
    private void createNarrowRangeView() throws Exception {
        execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute(
                "CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM NOW AS " +
                        "SELECT ts, sym, sum(x) OVER (" +
                        "PARTITION BY sym ORDER BY ts RANGE BETWEEN '2' SECOND PRECEDING AND CURRENT ROW" +
                        ") s FROM base"
        );
    }

    /**
     * The same shape over a frame three minutes wide, which is what puts a repair behind
     * an end-of-frame bound: a correction anywhere in this history converges past the
     * runtime frontier, so the plan can name no finite {@code H}.
     * <p>
     * The width also decides where the correction has to sit. An anchor below {@code R}
     * makes the resume cheaper than a rebuild whose floor is {@code R - W}, and the plan
     * takes it - so a case about the head-miss executor has to correct below every root
     * the cadence sealed, which is what the reported view's own corrections do.
     */
    private void createWideRangeView() throws Exception {
        execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute(
                "CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM NOW AS " +
                        "SELECT ts, sym, sum(x) OVER (" +
                        "PARTITION BY sym ORDER BY ts RANGE BETWEEN '180' SECOND PRECEDING AND CURRENT ROW" +
                        ") s FROM base"
        );
    }

    /**
     * Commits the correction at 25s under a one-row replay budget and drives the ROWS
     * repair until it parks, asserting that the parked session's plan records that the
     * repair proved its one-key output domain, and that the staged capture holds that
     * domain itself.
     */
    private void parkRowsRepair(LiveViewRefreshJob job, LiveViewInstance instance) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, 1);
        setCurrentMicros(currentMicros + 200_000);
        execute("INSERT INTO base VALUES ('" + timestamp(25) + "', 'a', 100)");
        drainWalQueue();
        driveUntilRepairParks(job, instance);
        final LiveViewCheckpointRepairSession parked = instance.getSuspendedRepair();
        Assert.assertTrue(
                "a ROWS repair must carry the fact that it proved Q into the session",
                parked.getPlan().hasOutputKeyDomain()
        );
        // The staged capture holds the repair's copy of Q, which the view's tracker does not count.
        Assert.assertEquals("the correction touched key 'a' alone", 1, parkedCaptureKeys(parked).size());
    }

    /**
     * Reads, at the closing seal of the head miss {@code job} takes next, the timeline its splice
     * published, flattened as {@link #snapshotTimeline} flattens it, into {@code spliced}, and what the
     * splice's capture froze into {@code captured}. A head miss whose truncate retired the timeline
     * leaves {@code spliced} empty.
     */
    private void probeTheSpliceAtItsClosingSeal(
            LiveViewRefreshJob job,
            LiveViewInstance instance,
            LongList spliced,
            StringSink captured
    ) {
        final LiveViewCheckpointCaptureLedger ledger = instance.getCheckpointCaptureLedgerForTest();
        final long windowCaptures = ledger.getWindowCaptures();
        final long windowIncremental = ledger.getWindowIncrementalCaptures();
        final long windowKeys = ledger.getWindowKeysImaged();
        final long functionCaptures = ledger.getFunctionCaptures();
        final long functionKeys = ledger.getFunctionKeysImaged();
        hooks(job).setSimulateHeadMissHeadSealStart(() -> {
            if (hasTimeline(instance)) {
                spliced.add(snapshotTimeline(instance));
            }
            captured.put("windowCaptures=").put(ledger.getWindowCaptures() - windowCaptures)
                    .put(" windowIncremental=").put(ledger.getWindowIncrementalCaptures() - windowIncremental)
                    .put(" windowKeys=").put(ledger.getWindowKeysImaged() - windowKeys)
                    .put(" functionCaptures=").put(ledger.getFunctionCaptures() - functionCaptures)
                    .put(" functionKeys=").put(ledger.getFunctionKeysImaged() - functionKeys);
        });
    }

    /**
     * Drives the refresh job for at most {@code maxRuns} runs, advancing the clock between
     * bursts as {@link #driveRefreshToQuiescence} does.
     *
     * @return true once a burst finds no work, false when the runs ran out first
     */
    private boolean driveRefreshWithin(LiveViewRefreshJob job, int maxRuns) {
        int runs = 0;
        while (runs < maxRuns) {
            // A view backing off after a faulting turn gets the pass at its retry deadline.
            advanceClockToNextRefreshPass();
            drainWalQueue();
            boolean hasProgressed = false;
            for (int i = 0; i < 8 && runs < maxRuns; i++) {
                runs++;
                if (!job.run()) {
                    break;
                }
                hasProgressed = true;
            }
            drainWalQueue();
            if (!hasProgressed && nextRefreshRetryMicros() == Numbers.LONG_NULL) {
                return true;
            }
        }
        return false;
    }

    /**
     * Drives one refresh pass at a time until the view has a repair parked on it, so a caller
     * can read what the parked session recorded before a later turn resumes or discards it.
     * Fails if the repair never parks, which would leave every assertion after it vacuous.
     */
    private void driveUntilRepairParks(LiveViewRefreshJob job, LiveViewInstance instance) {
        for (int pass = 0; pass < 64; pass++) {
            if (!job.processNotificationsForTest()) {
                break;
            }
            if (instance.getSuspendedRepair() != null) {
                return;
            }
        }
        Assert.fail("the repair never parked on its turn budget");
    }

    /**
     * Rows the live view's own table durably holds.
     */
    private long durableRowCount(LiveViewInstance instance) {
        try (TableReader reader = engine.getReader(instance.getLiveViewToken())) {
            return reader.size();
        }
    }

    private long entryCount(LiveViewInstance instance) {
        try (
                LiveViewCheckpointMetaStore store = openStore(instance);
                LiveViewCheckpointGenerationPin pin = store.pin();
                LiveViewCheckpointTimelineReader reader = openTimelineReader(instance)
        ) {
            return reader.size(pin.getTimelineRootRef());
        }
    }

    /**
     * True while the view still has a published checkpoint timeline superblock.
     */
    private boolean hasTimeline(LiveViewInstance instance) {
        try (
                Path checkpointsDir = checkpointsDir(instance);
                Path timelinePath = new Path()
        ) {
            LiveViewCheckpointLayout.timelinePath(timelinePath, checkpointsDir);
            return configuration.getFilesFacade().exists(timelinePath.$());
        }
    }

    private long generation(LiveViewInstance instance) {
        try (LiveViewCheckpointMetaStore store = openStore(instance)) {
            return store.getSuperblock().generation;
        }
    }

    /**
     * Effective lifetime row position of the newest logical root, i.e. the row
     * count a restart selecting it would credit the view with.
     */
    private long headRootEffectivePosition(LiveViewInstance instance) {
        final LongList timeline = snapshotTimeline(instance);
        return timeline.getQuick(timeline.size() - ENTRY_SIZE + ENTRY_EFFECTIVE_POSITION);
    }

    private long headRootMaxTimestamp(LiveViewInstance instance) {
        final LongList timeline = snapshotTimeline(instance);
        return timeline.getQuick(timeline.size() - ENTRY_SIZE + ENTRY_MAX_TIMESTAMP);
    }

    private long nextSegmentId(LiveViewInstance instance) {
        try (LiveViewCheckpointMetaStore store = openStore(instance)) {
            return store.getSuperblock().nextSegmentId;
        }
    }

    // A repair that froze no boundary and moved no row, published at the generation's own watermarks.
    private void publishEmptyRepair(
            LiveViewCheckpointTimelineStoreWriter writer,
            Path checkpointsDir,
            LiveViewInstance instance
    ) {
        try (LiveViewCheckpointTimelineStoreWriter.RepairCapture capture = writer.beginRepair(checkpointsDir, null, null, false)) {
            writer.publishRepair(
                    capture,
                    instance.getLiveViewToken().getTableId(),
                    normalizedBaseSeqTxn(instance),
                    coveredLvSeqTxn(instance),
                    0,
                    instance.getLifecycleIdentity(),
                    true,
                    Long.MAX_VALUE,
                    0
            );
        }
    }

    private long normalizedBaseSeqTxn(LiveViewInstance instance) {
        try (LiveViewCheckpointMetaStore store = openStore(instance)) {
            return store.getSuperblock().normalizedBaseSeqTxn;
        }
    }

    private LiveViewCheckpointMetaStore openStore(LiveViewInstance instance) {
        final LiveViewCheckpointMetaStore store = new LiveViewCheckpointMetaStore(configuration);
        try (Path checkpointsDir = checkpointsDir(instance)) {
            store.of(checkpointsDir);
        }
        return store;
    }

    private LiveViewCheckpointTimelineReader openTimelineReader(LiveViewInstance instance) {
        final LiveViewCheckpointTimelineReader reader = new LiveViewCheckpointTimelineReader(configuration);
        try (Path checkpointsDir = checkpointsDir(instance)) {
            reader.of(checkpointsDir);
        }
        return reader;
    }

    private LiveViewCheckpointTimelineStoreWriter.RepairResult publish(
            LiveViewCheckpointTimelineStoreWriter writer,
            LiveViewCheckpointTimelineStoreWriter.RepairCapture capture,
            LiveViewInstance instance,
            long highTsExclusive,
            long suffixRowDelta
    ) {
        return publish(
                writer,
                capture,
                instance,
                highTsExclusive,
                suffixRowDelta,
                normalizedBaseSeqTxn(instance),
                coveredLvSeqTxn(instance)
        );
    }

    private LiveViewCheckpointTimelineStoreWriter.RepairResult publish(
            LiveViewCheckpointTimelineStoreWriter writer,
            LiveViewCheckpointTimelineStoreWriter.RepairCapture capture,
            LiveViewInstance instance,
            long highTsExclusive,
            long suffixRowDelta,
            long normalizedBaseSeqTxn,
            long coveredLvSeqTxn
    ) {
        return writer.publishRepair(
                capture,
                instance.getLiveViewToken().getTableId(),
                normalizedBaseSeqTxn,
                coveredLvSeqTxn,
                0,
                instance.getLifecycleIdentity(),
                true,
                highTsExclusive,
                suffixRowDelta
        );
    }

    private LiveViewCheckpointTimelineStoreWriter.RepairResult repair(
            LiveViewInstance instance,
            long lowTimestampInclusive,
            long highTsExclusive,
            long[] effectivePositions,
            long suffixRowDelta
    ) {
        return repair(
                instance,
                lowTimestampInclusive,
                highTsExclusive,
                effectivePositions,
                suffixRowDelta,
                normalizedBaseSeqTxn(instance),
                coveredLvSeqTxn(instance)
        );
    }

    private LiveViewCheckpointTimelineStoreWriter.RepairResult repair(
            LiveViewInstance instance,
            long lowTimestampInclusive,
            long highTsExclusive,
            long[] effectivePositions,
            long suffixRowDelta,
            long normalizedBaseSeqTxn,
            long coveredLvSeqTxn
    ) {
        try (
                LiveViewCheckpointTimelineStoreWriter writer =
                        new LiveViewCheckpointTimelineStoreWriter(configuration);
                Path checkpointsDir = checkpointsDir(instance)
        ) {
            try (LiveViewCheckpointTimelineStoreWriter.RepairCapture capture = writer.beginRepair(checkpointsDir, null, null, false)) {
                captureRange(
                        instance,
                        capture,
                        unwrapWindowFunctions(instance),
                        lowTimestampInclusive,
                        highTsExclusive,
                        effectivePositions
                );
                return publish(
                        writer,
                        capture,
                        instance,
                        highTsExclusive,
                        suffixRowDelta,
                        normalizedBaseSeqTxn,
                        coveredLvSeqTxn
                );
            }
        }
    }

    // Takes T's day from the base of a frontier-root case with removal, which the view walks past,
    // keeping its rows and its root.
    private void removeTheFrontierRootDay(LiveViewRefreshJob job, LiveViewInstance instance, String removal) throws Exception {
        execute(removal);
        drainWalQueue();
        driveRefreshToQuiescence(job);
        final boolean isNanos = ColumnType.isTimestampNano(instance.getDefinition().getBaseTimestampType());
        assertCheckpointLadder(instance, isNanos, frontierRootText(FRONTIER_ROOT_TS + " -> 3\n", isNanos));
        assertFrontierRootRows(FRONTIER_ROOT_ROWS_FROZEN, isNanos);
    }

    private byte[][] restoreRoot(
            LiveViewInstance instance,
            ObjList<WindowFunction> functions,
            long maxTimestamp,
            long checkpointId
    ) {
        try (
                Path checkpointsDir = checkpointsDir(instance);
                LiveViewCheckpointTimelineStoreReader reader =
                        new LiveViewCheckpointTimelineStoreReader(configuration)
        ) {
            reader.of(checkpointsDir);
            reader.restore(
                    maxTimestamp,
                    checkpointId,
                    instance.getLiveViewToken().getTableId(),
                    functions,
                    instance.getAnchorWindow()
            );
        }
        return snapshotRuntime(functions);
    }

    /**
     * The one data segment a root names. Its segment set also carries the metadata
     * segments its own boundary reaches, so the two are told apart through the
     * catalogue's kind rather than by position.
     */
    private long rootDataSegmentId(LiveViewInstance instance, long maxTimestamp, long checkpointId) {
        try (
                LiveViewCheckpointMetaStore store = openStore(instance);
                LiveViewCheckpointGenerationPin pin = store.pin();
                LiveViewCheckpointTimelineReader timeline = openTimelineReader(instance);
                LiveViewCheckpointRoot root = new LiveViewCheckpointRoot(configuration);
                LiveViewCheckpointSegmentDirectoryReader directory =
                        new LiveViewCheckpointSegmentDirectoryReader(configuration);
                Path checkpointsDir = checkpointsDir(instance)
        ) {
            final LiveViewCheckpointTimelineEntry entry = new LiveViewCheckpointTimelineEntry();
            Assert.assertTrue(timeline.findExact(pin.getTimelineRootRef(), maxTimestamp, checkpointId, entry));
            root.of(checkpointsDir, entry.rootRef);
            directory.of(checkpointsDir, pin.getSegmentDirectoryRootRef());
            final LiveViewCheckpointSegmentDirectoryEntry catalogued = new LiveViewCheckpointSegmentDirectoryEntry();
            long dataSegmentId = -1;
            for (int i = 0, n = root.getSegmentIdCount(); i < n; i++) {
                final long segmentId = root.getSegmentId(i);
                Assert.assertTrue(directory.find(segmentId, catalogued));
                if (!catalogued.isMetadata()) {
                    Assert.assertEquals("the root names more than one data segment", -1, dataSegmentId);
                    dataSegmentId = segmentId;
                }
            }
            Assert.assertNotEquals("the root names no data segment", -1, dataSegmentId);
            return dataSegmentId;
        }
    }

    /**
     * The frontier-root fixture. The base holds a (x = 1) at 2026-01-01T09:00, and b (x = 2) at 08:00
     * and a (x = 4) at T, 09:00, of 2026-01-02 before the view over {@code select} exists, so the seed
     * seals the view's one root at T, counting those 3 rows. Then {@code tieRows} at T, which the
     * runtime folds and no root records: the case runs on the default checkpoint cadence.
     */
    private LiveViewInstance seedFrontierRoot(
            LiveViewRefreshJob job,
            String timestampType,
            String viewOptions,
            String select,
            String tieRows
    ) throws Exception {
        execute("CREATE TABLE base (ts " + timestampType + ", sym SYMBOL, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO base VALUES " + FRONTIER_ROOT_SEED_ROWS);
        drainWalQueue();
        execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms " + viewOptions + "START FROM BEGINNING AS " + select);
        driveSeedToCompletion(job, "lv");
        final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
        Assert.assertNotNull(instance);
        final boolean isNanos = ColumnType.isTimestampNano(instance.getDefinition().getBaseTimestampType());
        final String ladder = frontierRootText(FRONTIER_ROOT_TS + " -> 3\n", isNanos);
        assertCheckpointLadder(instance, isNanos, ladder);
        commitFrontierRootRows(job, tieRows);
        assertCheckpointLadder(instance, isNanos, ladder);
        return instance;
    }

    /**
     * Flattens every logical entry into {@code (maxTimestamp, checkpointId, root
     * segment/offset/length, effective position)}. Root page identity is what
     * distinguishes a reused payload root from a re-versioned one.
     */
    private LongList snapshotTimeline(LiveViewInstance instance) {
        final LongList rows = new LongList();
        try (
                LiveViewCheckpointMetaStore store = openStore(instance);
                LiveViewCheckpointGenerationPin pin = store.pin();
                LiveViewCheckpointTimelineReader reader = openTimelineReader(instance);
                LiveViewCheckpointRowPositionDeltaReader deltaReader =
                        new LiveViewCheckpointRowPositionDeltaReader(configuration);
                Path checkpointsDir = checkpointsDir(instance)
        ) {
            deltaReader.of(checkpointsDir);
            reader.iterateAll(pin.getTimelineRootRef(), entry -> {
                rows.add(entry.maxTimestamp);
                rows.add(entry.checkpointId);
                rows.add(entry.rootRef.getSegmentId());
                rows.add(entry.rootRef.getOffset());
                rows.add(entry.rootRef.getLength());
                rows.add(deltaReader.effectivePosition(pin.getRowPositionDeltaRootRef(), entry));
            });
        }
        return rows;
    }

    private ObjList<LiveViewCheckpointTimelineEntry> timelineEntries(LiveViewInstance instance) {
        final ObjList<LiveViewCheckpointTimelineEntry> entries = new ObjList<>();
        try (
                LiveViewCheckpointMetaStore store = openStore(instance);
                LiveViewCheckpointGenerationPin pin = store.pin();
                LiveViewCheckpointTimelineReader reader = openTimelineReader(instance)
        ) {
            reader.iterateAll(pin.getTimelineRootRef(), entry -> entries.add(new LiveViewCheckpointTimelineEntry().copyFrom(entry)));
        }
        return entries;
    }

    /**
     * Breaches a view's refresh memory limit from inside a repair capture. Once armed with the
     * view's tracker, every open of a checkpoint data segment under its temporary suffix asks
     * that tracker for one byte more than it has left, so the tracker throws its own limit
     * breach out of the open. Armed after the history is sealed, the first such open is the one
     * a repair capture makes when its replay stages its first root.
     */
    private static final class CaptureStagingBreach extends TestFilesFacadeImpl {
        private final AtomicInteger breachCount = new AtomicInteger();
        private volatile MemoryTracker tracker;

        @Override
        public long openRW(LPSZ name, int opts) {
            final MemoryTracker tracker = this.tracker;
            if (tracker != null
                    && Utf8s.containsAscii(name, LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME)
                    && Utf8s.containsAscii(name, DATA_SEGMENT_PATH_PART)
                    && Utf8s.endsWithAscii(name, LiveViewCheckpointLayout.TMP_SUFFIX)) {
                try (MemoryCARW overflow = Vm.getCARWInstance(4096, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)) {
                    overflow.setMemoryTracker(tracker);
                    overflow.extend(tracker.getLimit() - tracker.getUsed() + 1);
                } catch (CairoException e) {
                    if (e.isOutOfMemory() && Chars.contains(e.getFlyweightMessage(), "query memory limit exceeded")) {
                        breachCount.incrementAndGet();
                    }
                    throw e;
                }
                throw new AssertionError("the view's tracker admitted a charge past its limit");
            }
            return super.openRW(name, opts);
        }

        void arm(MemoryTracker tracker) {
            Assert.assertNotNull(tracker);
            Assert.assertTrue("the view must run under a refresh memory limit", tracker.getLimit() > 0);
            this.tracker = tracker;
        }

        void disarm() {
            tracker = null;
        }

        int getBreachCount() {
            return breachCount.get();
        }
    }

    /**
     * Fails the open of a checkpoint data segment under its temporary suffix with a plain IO
     * error, for as many opens as it is armed with, the way a revoked permission would. Armed
     * after the history is sealed, the first such open is the one a repair capture makes when
     * its replay stages its first root, and while faults remain every turn's capture meets one
     * there. Unlike {@link CaptureStagingBreach} it never breaches the view's memory limit, so
     * the fault is charged to the flush-retry budget.
     * <p>
     * The failed open reports EACCES rather than whatever errno the thread last saw. A
     * file-does-not-exist errno would read as a lost base WAL segment, and an exhausted budget
     * re-derives the view from the applied base for that one instead of invalidating it.
     */
    private static final class CaptureStagingFault extends TestFilesFacadeImpl {
        private final AtomicInteger faultCount = new AtomicInteger();
        // Set by a failed open until the errno read that reports it.
        private final AtomicBoolean isErrnoInjected = new AtomicBoolean();
        // Opens still to fail; 0 while disarmed.
        private final AtomicInteger remaining = new AtomicInteger();

        @Override
        public int errno() {
            return isErrnoInjected.compareAndSet(true, false) ? CairoException.ERRNO_EACCES_LINUX : super.errno();
        }

        @Override
        public long openRW(LPSZ name, int opts) {
            if (Utf8s.containsAscii(name, LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME)
                    && Utf8s.containsAscii(name, DATA_SEGMENT_PATH_PART)
                    && Utf8s.endsWithAscii(name, LiveViewCheckpointLayout.TMP_SUFFIX)
                    && tryConsumeFault()) {
                faultCount.incrementAndGet();
                isErrnoInjected.set(true);
                return -1;
            }
            return super.openRW(name, opts);
        }

        void arm(int opens) {
            remaining.set(opens);
        }

        void disarm() {
            remaining.set(0);
        }

        int getFaultCount() {
            return faultCount.get();
        }

        private boolean tryConsumeFault() {
            while (true) {
                final int left = remaining.get();
                if (left <= 0) {
                    return false;
                }
                if (remaining.compareAndSet(left, left - 1)) {
                    return true;
                }
            }
        }
    }
}
