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
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.SingleColumnType;
import io.questdb.cairo.lv.LiveViewCheckpointContracts;
import io.questdb.cairo.lv.LiveViewCheckpointDependency;
import io.questdb.cairo.lv.LiveViewCheckpointFunctionIdentity;
import io.questdb.cairo.lv.LiveViewCheckpointGenerationPin;
import io.questdb.cairo.lv.LiveViewCheckpointLayout;
import io.questdb.cairo.lv.LiveViewCheckpointMetaStore;
import io.questdb.cairo.lv.LiveViewCheckpointRoot;
import io.questdb.cairo.lv.LiveViewCheckpointRowPositionDeltaReader;
import io.questdb.cairo.lv.LiveViewCheckpointSegmentDirectory;
import io.questdb.cairo.lv.LiveViewCheckpointSegmentDirectoryReader;
import io.questdb.cairo.lv.LiveViewCheckpointSuperblock;
import io.questdb.cairo.lv.LiveViewCheckpointTimelineEntry;
import io.questdb.cairo.lv.LiveViewCheckpointTimelineReader;
import io.questdb.cairo.lv.LiveViewCheckpointTimelineStoreReader;
import io.questdb.cairo.lv.LiveViewCheckpointTimelineStoreWriter;
import io.questdb.cairo.lv.LiveViewStatePageReader;
import io.questdb.cairo.lv.LiveViewStatePageWriter;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapRecord;
import io.questdb.cairo.map.MapRecordCursor;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.map.OrderedMap;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.WindowSPI;
import io.questdb.griffin.engine.functions.window.BaseWindowFunction;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Coverage for {@link LiveViewCheckpointTimelineStoreWriter#insertBelowHead}, the publication that adds one staged root
 * below a timeline's only root, and for the root staged for it. The cases drive the writer with a stub whose per-key
 * state each of them controls; {@link LiveViewHeadMissLowerRootTest} covers the rebuild that stages and publishes one.
 */
public class LiveViewCheckpointInsertBelowHeadTest extends AbstractCairoTest {
    private static final long BASE_SEQ_TXN = 5;
    private static final long CUT = 1_500_000;
    private static final long DEFINITION_TXN = 7;
    private static final long HEAD_TS = 2_000_000;
    private static final long LIFECYCLE_IDENTITY = 301;
    private static final long LOWER_TS = 1_000_000;
    private static final long LV_SEQ_TXN = 3;
    // Past the inline budget, so every key's state takes a data page.
    private static final int PAGE_STATE_BYTES = 32;

    @Before
    public void setUp() {
        super.setUp();
        try (Path dir = checkpointsDir(); Path path = new Path()) {
            final FilesFacade ff = configuration.getFilesFacade();
            ff.mkdirs(LiveViewCheckpointLayout.metaDirPath(path, dir).slash(), configuration.getMkDirMode());
            ff.mkdirs(LiveViewCheckpointLayout.dataDirPath(path, dir).slash(), configuration.getMkDirMode());
        }
    }

    @Test
    public void testClaimWaitsForTheReclaim() throws Exception {
        // The reclaim is first: the rebuild that comes to publish waits until the pages are gone, and publishes nothing.
        assertMemoryLeak(() -> withTrackedRoot((tracker, writer, stub, root) -> {
            claimDuringAReclaim(tracker, root, () -> Assert.assertNull(insert(writer, stub, root)));
            assertHeadUntouched();
        }));
    }

    @Test
    public void testCloseWaitsForTheReclaim() throws Exception {
        // A rebuild whose head did not seal closes the staged root without publishing it. The close frees the pages too,
        // so it must wait for a reclaim that is already freeing them.
        assertMemoryLeak(() -> withTrackedRoot((tracker, writer, stub, root) -> {
            claimDuringAReclaim(tracker, root, root::close);
            Assert.assertEquals(0, writer.getLeasedRepairScratchCountForTest());
            assertHeadUntouched();
            // A thread that took the root from the tracker before the close may ask it as late as this.
            root.reclaim();
            Assert.assertEquals(0, tracker.getUsed());
        }));
    }

    @Test
    public void testFailedPublicationLeavesTheHeadAlone() throws Exception {
        assertMemoryLeak(() -> {
            for (int stage : new int[]{
                    LiveViewCheckpointTimelineStoreWriter.TEST_FAIL_AFTER_DATA_PUBLISH,
                    LiveViewCheckpointTimelineStoreWriter.TEST_FAIL_AFTER_METADATA_PUBLISH
            }) {
                withStagedRoot(PAGE_STATE_BYTES, (writer, stub, root) -> {
                    writer.setTestFailureStage(stage);
                    assertInsertFails(writer, stub, root, "test failure after live view checkpoint "
                            + (stage == LiveViewCheckpointTimelineStoreWriter.TEST_FAIL_AFTER_DATA_PUBLISH ? "data" : "metadata") + " publication");
                    writer.setTestFailureStage(0);
                    assertTimeline(1, "2000000 id=0 position=4\n");
                    Assert.assertEquals("[]", stub.carried.toString());
                    Assert.assertEquals("{1=11, 2=20, 3=30}", restore(HEAD_TS, 0, PAGE_STATE_BYTES));

                    // The writer goes on: the next root publishes over what the failure left.
                    try (LiveViewCheckpointTimelineStoreWriter.StagedRoot retried = stage(writer, stub, null)) {
                        Assert.assertNotNull(insert(writer, stub, retried));
                    }
                    assertTimeline(2, "1000000 id=1 position=2\n2000000 id=0 position=4\n");
                    Assert.assertEquals("{1=11, 2=20, 3=30}", restore(LOWER_TS, 1, PAGE_STATE_BYTES));
                });
            }
        });
    }

    @Test
    public void testFailureAfterTheSuperblockLeavesBothRoots() throws Exception {
        assertMemoryLeak(() -> withStagedRoot(PAGE_STATE_BYTES, (writer, stub, root) -> {
            writer.setTestFailureStage(LiveViewCheckpointTimelineStoreWriter.TEST_FAIL_AFTER_SUPERBLOCK_PUBLISH);
            assertInsertFails(writer, stub, root, "test failure after live view checkpoint superblock publication");
            writer.setTestFailureStage(0);
            assertTimeline(2, "1000000 id=1 position=2\n2000000 id=0 position=4\n");
            Assert.assertEquals("{1=10, 2=20}", restore(LOWER_TS, 1, PAGE_STATE_BYTES));
            Assert.assertEquals("{1=11, 2=20, 3=30}", restore(HEAD_TS, 0, PAGE_STATE_BYTES));
        }));
    }

    @Test
    public void testInlineStateNeedsNoDataSegment() throws Exception {
        assertMemoryLeak(() -> withStagedRoot(Long.BYTES, (writer, stub, root) -> {
            final long logicalBytes = superblock(block -> block.logicalStateBytes);
            final LiveViewCheckpointTimelineStoreWriter.WatermarkResult result = insert(writer, stub, root);
            Assert.assertEquals(2, result.getGeneration());
            assertTimeline(2, "1000000 id=1 position=2\n2000000 id=0 position=4\n");
            Assert.assertEquals("[]", dataSegments().toString());
            Assert.assertEquals(0, superblock(block -> block.dataBytes));
            // Two keys of one LONG state against the head's three.
            Assert.assertEquals(logicalBytes / 3 * 5, superblock(block -> block.logicalStateBytes));
            Assert.assertEquals("{1=10, 2=20}", restore(LOWER_TS, 1, Long.BYTES));
            Assert.assertEquals("{1=11, 2=20, 3=30}", restore(HEAD_TS, 0, Long.BYTES));
        }));
    }

    @Test
    public void testLateReclaimLeavesThePagesOfAPublication() throws Exception {
        // A thread that took the root from the tracker before the claim may ask for the pages after it. Here it does when
        // the publication opens its data segment, right before it copies them there.
        final AtomicReference<Runnable> onDataSegmentOpen = new AtomicReference<>();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.containsAscii(name, LiveViewCheckpointLayout.DATA_SEGMENT_PREFIX) && Utf8s.endsWithAscii(name, LiveViewCheckpointLayout.TMP_SUFFIX)) {
                    final Runnable action = onDataSegmentOpen.getAndSet(null);
                    if (action != null) {
                        action.run();
                    }
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(ff, () -> withTrackedRoot((tracker, writer, stub, root) -> {
            final long stagedBytes = tracker.getUsed();
            final long[] used = {-1, -1};
            onDataSegmentOpen.set(() -> {
                used[0] = tracker.getUsed();
                root.reclaim();
                used[1] = tracker.getUsed();
            });
            Assert.assertNotNull(insert(writer, stub, root));
            Assert.assertArrayEquals("the reclaim must free nothing", new long[]{stagedBytes, stagedBytes}, used);
            Assert.assertFalse(root.isDropped());
            assertBothRoots();
        }));
    }

    @Test
    public void testPageStatePublishesOneDataSegment() throws Exception {
        assertMemoryLeak(() -> withStagedRoot(PAGE_STATE_BYTES, (writer, stub, root) -> {
            Assert.assertTrue(root.isStaged());
            final long metadataBytes = superblock(block -> block.metadataBytes);
            final long dataBytes = superblock(block -> block.dataBytes);
            final long nextSegmentId = superblock(block -> block.nextSegmentId);
            final String headSegments = dataSegments().toString();

            final LiveViewCheckpointTimelineStoreWriter.WatermarkResult result = insert(writer, stub, root);
            Assert.assertEquals(2, result.getGeneration());
            Assert.assertEquals(BASE_SEQ_TXN, result.getWalPurgeFloor());
            assertTimeline(2, "1000000 id=1 position=2\n2000000 id=0 position=4\n");

            // The data segment takes the first id the head left, and holds the images of two keys.
            final ObjList<String> segments = dataSegments();
            Assert.assertEquals(2, segments.size());
            Assert.assertNotEquals(headSegments, segments.toString());
            Assert.assertEquals(nextSegmentId, Long.parseLong(segments.getQuick(1).substring(LiveViewCheckpointLayout.DATA_SEGMENT_PREFIX.length())));
            Assert.assertEquals(dataBytes + 2 * PAGE_STATE_BYTES, superblock(block -> block.dataBytes));

            Assert.assertEquals(2, superblock(block -> block.nextCheckpointId));
            Assert.assertEquals(0, superblock(block -> block.retiredCheckpointCount));
            Assert.assertEquals(BASE_SEQ_TXN, superblock(block -> block.normalizedBaseSeqTxn));
            Assert.assertEquals(LV_SEQ_TXN, superblock(block -> block.coveredLvSeqTxn));
            Assert.assertEquals(DEFINITION_TXN, superblock(block -> block.definitionTxn));
            Assert.assertEquals(Numbers.LONG_NULL, superblock(block -> block.seedCursorOffset));
            Assert.assertTrue(superblock(block -> block.metadataBytes) > metadataBytes);
            Assert.assertEquals("[1:2]", stub.carried.toString());

            Assert.assertEquals("{1=10, 2=20}", restore(LOWER_TS, 1, PAGE_STATE_BYTES));
            Assert.assertEquals("{1=11, 2=20, 3=30}", restore(HEAD_TS, 0, PAGE_STATE_BYTES));

            // A seal goes on above both, and the lower root stays.
            stub.putState(4, 40);
            seal(writer, stub, 3_000_000, 5);
            assertTimeline(3, """
                    1000000 id=1 position=2
                    2000000 id=0 position=4
                    3000000 id=2 position=5
                    """);
            Assert.assertEquals("{1=10, 2=20}", restore(LOWER_TS, 1, PAGE_STATE_BYTES));
            Assert.assertEquals("{1=11, 2=20, 3=30, 4=40}", restore(3_000_000, 2, PAGE_STATE_BYTES));
        }));
    }

    @Test
    public void testPendingRetirementsLeaveWithTheLowerRoot() throws Exception {
        // A sweep after the head's seal leaves catalogue entries to drop with the next publication, which is the lower
        // root's.
        assertMemoryLeak(() -> {
            try (
                    StateStub stub = new StateStub(PAGE_STATE_BYTES);
                    LiveViewCheckpointTimelineStoreWriter writer = new LiveViewCheckpointTimelineStoreWriter(configuration);
                    Path dir = checkpointsDir()
            ) {
                stub.putState(1, 10);
                stub.putState(2, 20);
                try (LiveViewCheckpointTimelineStoreWriter.StagedRoot root = stage(writer, stub, null)) {
                    // Four seals, each of a batch that reaches down to the cut: each replaces the root before it.
                    for (int i = 0; i < 4; i++) {
                        stub.putState(1, 11 + i);
                        seal(writer, stub, HEAD_TS - 3 + i, 4, CUT);
                    }
                    writer.sweep(dir, DEFINITION_TXN, 0, LIFECYCLE_IDENTITY, true);
                    Assert.assertTrue("the sweep must leave entries without a file", cataloguedDataSegments().size() > dataSegments().size());
                    Assert.assertNotNull(insert(writer, stub, root, HEAD_TS, superblock(block -> block.nextCheckpointId) - 1));
                    Assert.assertEquals(dataSegments().toString(), cataloguedDataSegments().toString());
                }
                Assert.assertEquals("{1=10, 2=20}", restore(LOWER_TS, superblock(block -> block.nextCheckpointId) - 1, PAGE_STATE_BYTES));
            }
        });
    }

    @Test
    public void testReclaimFreesTheStagedPages() throws Exception {
        // The staged pages are on the view's tracker. A reclaim returns them and nothing publishes; a second one and the
        // close find nothing left.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_REFRESH_MEMORY_LIMIT_BYTES, 16_777_216);
        assertMemoryLeak(() -> {
            final MemoryTracker tracker = acquireRefreshTracker();
            try (
                    StateStub stub = new StateStub(PAGE_STATE_BYTES);
                    LiveViewCheckpointTimelineStoreWriter writer = new LiveViewCheckpointTimelineStoreWriter(configuration)
            ) {
                stub.putState(1, 10);
                stub.putState(2, 20);
                try (LiveViewCheckpointTimelineStoreWriter.StagedRoot root = stage(writer, stub, tracker)) {
                    Assert.assertEquals(1, tracker.getReclaimerCount());
                    Assert.assertTrue("the staged pages must be on the tracker", tracker.getUsed() > 0);
                    stub.putState(1, 11);
                    stub.putState(3, 30);
                    seal(writer, stub, HEAD_TS, 4);
                    root.reclaim();
                    Assert.assertEquals(0, tracker.getUsed());
                    Assert.assertTrue(root.isDropped());
                    root.reclaim();
                    Assert.assertNull(insert(writer, stub, root));
                    Assert.assertEquals(0, tracker.getReclaimerCount());
                }
                Assert.assertEquals(0, tracker.getUsed());
                assertTimeline(1, "2000000 id=0 position=4\n");
                Assert.assertEquals(0, writer.getLeasedRepairScratchCountForTest());
            } finally {
                tracker.close();
            }
        });
    }

    @Test
    public void testReclaimRacesTheClaim() throws Exception {
        // Another worker's allocation reclaims the staged pages while the rebuild claims them to publish. One of the two
        // wins whole: the pages are gone and no root publishes, or the root publishes with its state intact. The
        // scheduler picks the winner, so testClaimWaitsForTheReclaim, testReclaimWaitsForTheClaim and
        // testLateReclaimLeavesThePagesOfAPublication force each order. Here the two start together in a third of the
        // rounds, and in the others one of them starts later, by more each round: whichever side the machine favours, some
        // rounds bring the two close.
        assertMemoryLeak(() -> {
            for (int i = 0; i < 50; i++) {
                final long delayNanos = i * 400L;
                final long reclaimDelayNanos = i % 3 == 1 ? delayNanos : 0;
                final long claimDelayNanos = i % 3 == 2 ? delayNanos : 0;
                withTrackedRoot((tracker, writer, stub, root) -> {
                    final CyclicBarrier barrier = new CyclicBarrier(2);
                    final AtomicReference<Throwable> error = new AtomicReference<>();
                    final Thread reclaimer = AbstractLiveViewTest.startThread("lv-reclaimer", error, () -> {
                        TestUtils.await(barrier);
                        busyWait(reclaimDelayNanos);
                        root.reclaim();
                    });
                    barrier.await();
                    busyWait(claimDelayNanos);
                    final boolean isPublished = insert(writer, stub, root) != null;
                    AbstractLiveViewTest.joinWithoutError(reclaimer, error);
                    Assert.assertEquals(isPublished, !root.isDropped());
                    if (isPublished) {
                        assertBothRoots();
                    } else {
                        assertHeadUntouched();
                    }
                });
            }
        });
    }

    @Test
    public void testReclaimWaitsForTheClaim() throws Exception {
        // The claim is first, though an allocation past the limit has already asked the root for its pages. The
        // allocation waits for the claim, gets nothing and fails alone, and the root publishes with its state intact.
        assertMemoryLeak(() -> withTrackedRoot((tracker, writer, stub, root) -> {
            final long stagedBytes = tracker.getUsed();
            final AtomicBoolean isRoomMade = new AtomicBoolean(true);
            final AtomicReference<Throwable> error = new AtomicReference<>();
            final Thread allocator;
            final LiveViewCheckpointTimelineStoreWriter.WatermarkResult result;
            final boolean isAllocatorWaiting;
            synchronized (root) {
                allocator = AbstractLiveViewTest.startThread("lv-allocator", error, () -> isRoomMade.set(AbstractLiveViewTest.reclaimRefreshMemory(tracker)));
                awaitBlockedOn(allocator, root);
                result = insert(writer, stub, root);
                isAllocatorWaiting = AbstractLiveViewTest.isBlockedOn(allocator, root);
            }
            AbstractLiveViewTest.joinWithoutError(allocator, error);
            Assert.assertTrue("the allocation must wait for the root", isAllocatorWaiting);
            Assert.assertNotNull(result);
            Assert.assertFalse("a claimed root must make no room", isRoomMade.get());
            Assert.assertFalse(root.isDropped());
            Assert.assertEquals("the staged pages stay until the root closes", stagedBytes, tracker.getUsed());
            assertBothRoots();
        }));
    }

    @Test
    public void testRowPositionCountsWhatLaterRepairsMoved() throws Exception {
        // A repair's row-position delta applies to every root at or above its timestamp, and the caller names the position
        // the lower root has with it. Here three rows arrive at the lower root's timestamp after the head's seal.
        assertMemoryLeak(() -> withStagedRoot(PAGE_STATE_BYTES, (writer, stub, root) -> {
            try (Path dir = checkpointsDir()) {
                try (LiveViewCheckpointTimelineStoreWriter.RepairCapture capture = writer.beginRepair(dir, null, null, true)) {
                    writer.publishRepair(capture, DEFINITION_TXN, BASE_SEQ_TXN, LV_SEQ_TXN, 0, LIFECYCLE_IDENTITY, true, LOWER_TS, 3);
                }
            }
            assertTimeline(2, "2000000 id=0 position=7\n");
            Assert.assertNotNull(insert(writer, stub, root));
            assertTimeline(3, "1000000 id=1 position=2\n2000000 id=0 position=7\n");
        }));
    }

    @Test
    public void testScalarStatePublishesItsPage() throws Exception {
        // A function without a key keeps its one state in a page of the data segment.
        assertMemoryLeak(() -> {
            try (
                    StateStub stub = new StateStub(PAGE_STATE_BYTES, true);
                    StateStub restored = new StateStub(PAGE_STATE_BYTES, true);
                    LiveViewCheckpointTimelineStoreWriter writer = new LiveViewCheckpointTimelineStoreWriter(configuration)
            ) {
                stub.scalarState = 10;
                try (LiveViewCheckpointTimelineStoreWriter.StagedRoot root = stage(writer, stub, null)) {
                    stub.scalarState = 11;
                    seal(writer, stub, HEAD_TS, 4);
                    Assert.assertNotNull(insert(writer, stub, root));
                }
                assertTimeline(2, "1000000 id=1 position=2\n2000000 id=0 position=4\n");
                Assert.assertEquals(2, dataSegments().size());
                Assert.assertEquals(2 * PAGE_STATE_BYTES, superblock(block -> block.dataBytes));
                restore(LOWER_TS, 1, restored);
                Assert.assertEquals(10, restored.scalarState);
                restore(HEAD_TS, 0, restored);
                Assert.assertEquals(11, restored.scalarState);
            }
        });
    }

    @Test
    public void testSegmentsOfAReplacedLowerRootAreReclaimed() throws Exception {
        // The catalogue counts the lower root's segments as it counts any root's. Once a repair re-versions the root, a
        // sweep unlinks the data segment it had, and the timeline segments the two publications replaced.
        assertMemoryLeak(() -> withStagedRoot(PAGE_STATE_BYTES, (writer, stub, root) -> {
            final long headTimelineSegmentId = timelineSegmentId();
            Assert.assertNotNull(insert(writer, stub, root));
            final long insertTimelineSegmentId = timelineSegmentId();
            final String lowerDataSegment = dataSegments().getQuick(1);

            // Each root has a data, a function root and a checkpoint root segment of its own.
            final TreeMap<Long, Long> rootCounts = referenceCounts(true);
            Assert.assertEquals(6, rootCounts.size());
            rootCounts.forEach((segmentId, count) -> Assert.assertEquals("segment " + segmentId, 1, (long) count));
            assertCatalogueCountsRoots();
            // One timeline page names both roots, and the head's page is gone.
            Assert.assertEquals(0, (long) referenceCounts(false).get(headTimelineSegmentId));
            Assert.assertEquals(1, (long) referenceCounts(false).get(insertTimelineSegmentId));

            try (
                    Path dir = checkpointsDir();
                    StateStub repaired = new StateStub(PAGE_STATE_BYTES);
                    LiveViewCheckpointTimelineStoreWriter.RepairCapture capture = writer.beginRepair(dir, null, null, false)
            ) {
                repaired.putState(1, 12);
                repaired.putState(2, 20);
                final ObjList<LiveViewCheckpointTimelineEntry> boundaries = new ObjList<>();
                capture.collectBoundaries(LOWER_TS, HEAD_TS, boundaries);
                Assert.assertEquals(1, boundaries.size());
                capture.capture(boundaries.getQuick(0), functions(repaired), null, 2);
                writer.publishRepair(capture, DEFINITION_TXN, BASE_SEQ_TXN, LV_SEQ_TXN, 0, LIFECYCLE_IDENTITY, true, HEAD_TS, 0);
            }
            assertCatalogueCountsRoots();

            // Two seals move both superblock slots past the repair's generation.
            stub.putState(4, 40);
            seal(writer, stub, 3_000_000, 5);
            stub.putState(5, 50);
            seal(writer, stub, 4_000_000, 6);
            assertTimeline(5, """
                    1000000 id=1 position=2
                    2000000 id=0 position=4
                    3000000 id=2 position=5
                    4000000 id=3 position=6
                    """);
            assertCatalogueCountsRoots();
            Assert.assertTrue(dataSegments().contains(lowerDataSegment));
            Assert.assertTrue(isMetaSegmentOnDisk(headTimelineSegmentId));
            Assert.assertTrue(isMetaSegmentOnDisk(insertTimelineSegmentId));

            try (Path dir = checkpointsDir()) {
                writer.sweep(dir, DEFINITION_TXN, 0, LIFECYCLE_IDENTITY, true);
            }
            Assert.assertFalse(dataSegments().contains(lowerDataSegment));
            Assert.assertFalse(isMetaSegmentOnDisk(headTimelineSegmentId));
            Assert.assertFalse(isMetaSegmentOnDisk(insertTimelineSegmentId));
            Assert.assertEquals("{1=12, 2=20}", restore(LOWER_TS, 1, PAGE_STATE_BYTES));
            Assert.assertEquals("{1=11, 2=20, 3=30}", restore(HEAD_TS, 0, PAGE_STATE_BYTES));
            Assert.assertEquals("{1=11, 2=20, 3=30, 4=40}", restore(3_000_000, 2, PAGE_STATE_BYTES));
            Assert.assertEquals("{1=11, 2=20, 3=30, 4=40, 5=50}", restore(4_000_000, 3, PAGE_STATE_BYTES));
        }));
    }

    @Test
    public void testStagedRootWithoutARowBelowTheCut() throws Exception {
        // The cut is at or below the view's first row: nothing to keep, and that is no drop.
        assertMemoryLeak(() -> {
            try (
                    StateStub stub = new StateStub(PAGE_STATE_BYTES);
                    LiveViewCheckpointTimelineStoreWriter writer = new LiveViewCheckpointTimelineStoreWriter(configuration);
                    LiveViewCheckpointTimelineStoreWriter.StagedRoot root = writer.stageRoot("v", new LiveViewTestRefreshHooks(), null, CUT)
            ) {
                root.capture(root.getBoundaries().getQuick(0), functions(stub), null, Numbers.LONG_NULL);
                Assert.assertFalse(root.isStaged());
                Assert.assertFalse(root.isDropped());
                Assert.assertEquals(0, writer.getLeasedRepairScratchCountForTest());
                // Rows above the cut come after the freeze and belong to no lower root.
                root.stamp(1, CUT);
                Assert.assertFalse(root.isStaged());
            }
        });
    }

    @Test
    public void testTheStagedRootMustStandRightBelowTheOnlyRoot() throws Exception {
        assertMemoryLeak(() -> {
            // No generation at all.
            try (
                    StateStub stub = new StateStub(PAGE_STATE_BYTES);
                    LiveViewCheckpointTimelineStoreWriter writer = new LiveViewCheckpointTimelineStoreWriter(configuration)
            ) {
                stub.putState(1, 10);
                try (LiveViewCheckpointTimelineStoreWriter.StagedRoot root = stage(writer, stub, null)) {
                    assertInsertFails(writer, stub, root, "cannot add a root to a live view checkpoint timeline with no valid generation");
                }
                Assert.assertEquals("[]", dataSegments().toString());
            }
            withStagedRoot(PAGE_STATE_BYTES, (writer, stub, root) -> {
                assertInsertFails(writer, stub, root, DEFINITION_TXN + 1, 0, HEAD_TS, 0, "live view checkpoint lower root definition identity mismatch");
                assertHeadUntouched();
            });
            withStagedRoot(PAGE_STATE_BYTES, (writer, stub, root) -> {
                assertInsertFails(writer, stub, root, DEFINITION_TXN, 1, HEAD_TS, 0, "live view checkpoint lower root definition identity mismatch");
                assertHeadUntouched();
            });
            withStagedRoot(PAGE_STATE_BYTES, (writer, stub, root) -> {
                assertInsertFails(writer, stub, root, DEFINITION_TXN, 0, HEAD_TS + 1, 0,
                        "live view checkpoint lower root names a head that is not the newest root [maxTimestamp=2000001, checkpointId=0]");
                assertHeadUntouched();
            });
            withStagedRoot(PAGE_STATE_BYTES, (writer, stub, root) -> {
                assertInsertFails(writer, stub, root, DEFINITION_TXN, 0, HEAD_TS, 1,
                        "live view checkpoint lower root names a head that is not the newest root [maxTimestamp=2000000, checkpointId=1]");
                assertHeadUntouched();
            });
            // A second root stands in the timeline.
            withStagedRoot(PAGE_STATE_BYTES, (writer, stub, root) -> {
                seal(writer, stub, 3_000_000, 5);
                assertInsertFails(writer, stub, root, DEFINITION_TXN, 0, 3_000_000, 1,
                        "live view checkpoint lower root needs a timeline that holds its head alone [headTimestamp=3000000, lowerTimestamp=1000000]");
                assertTimeline(2, "2000000 id=0 position=4\n3000000 id=1 position=5\n");
            });
            // The head stands at the staged root's timestamp, and below it.
            for (long headTs : new long[]{LOWER_TS, LOWER_TS - 1}) {
                try (
                        StateStub stub = new StateStub(PAGE_STATE_BYTES);
                        LiveViewCheckpointTimelineStoreWriter writer = new LiveViewCheckpointTimelineStoreWriter(configuration)
                ) {
                    stub.putState(1, 10);
                    try (LiveViewCheckpointTimelineStoreWriter.StagedRoot root = stage(writer, stub, null)) {
                        seal(writer, stub, headTs, 4);
                        assertInsertFails(writer, stub, root, DEFINITION_TXN, 0, headTs, 0,
                                "live view checkpoint lower root needs a timeline that holds its head alone [headTimestamp=" + headTs + ", lowerTimestamp=1000000]");
                    }
                    assertTimeline(1, headTs + " id=0 position=4\n");
                }
                clearCheckpointsDir();
            }
        });
    }

    @Test
    public void testTimelineEntryAndByteTotals() throws Exception {
        // The state bytes of the lower root's entry price a keyed resume from it.
        assertMemoryLeak(() -> {
            for (int stateBytes : new int[]{Long.BYTES, PAGE_STATE_BYTES}) {
                withStagedRoot(stateBytes, (writer, stub, root) -> {
                    final long metadataBytes = superblock(block -> block.metadataBytes);
                    final long metaFileBytes = metaFileBytes();
                    Assert.assertNotNull(insert(writer, stub, root));

                    final ObjList<LiveViewCheckpointTimelineEntry> entries = timelineEntries();
                    Assert.assertEquals(2, entries.size());
                    final LiveViewCheckpointTimelineEntry lower = entries.getQuick(0);
                    final LiveViewCheckpointTimelineEntry head = entries.getQuick(1);
                    Assert.assertEquals(LOWER_TS, lower.maxTimestamp);
                    Assert.assertEquals(1, lower.checkpointId);
                    Assert.assertEquals(LV_SEQ_TXN, lower.createdLvSeqTxn);
                    // A key takes its LONG and its state: two keys in the lower root, three in the head.
                    Assert.assertEquals(2 * (Long.BYTES + stateBytes), lower.logicalStateBytes);
                    Assert.assertEquals(3 * (Long.BYTES + stateBytes), head.logicalStateBytes);
                    Assert.assertEquals(5 * (Long.BYTES + stateBytes), superblock(block -> block.logicalStateBytes));
                    // The publication unlinks nothing, so the files grow by the segments it wrote.
                    Assert.assertEquals(metaFileBytes() - metaFileBytes, superblock(block -> block.metadataBytes) - metadataBytes);
                });
            }
        });
    }

    // Spins until the thread blocks entering the monitor of the staged root, which the caller holds. Gives up before
    // AbstractLiveViewTest.joinWithoutError() does, so that this is the failure a test reports.
    private static void awaitBlockedOn(Thread thread, LiveViewCheckpointTimelineStoreWriter.StagedRoot root) {
        final long deadlineNanos = System.nanoTime() + AbstractLiveViewTest.THREAD_JOIN_MILLIS / 2 * 1_000_000L;
        while (!AbstractLiveViewTest.isBlockedOn(thread, root)) {
            if (thread.getState() == Thread.State.TERMINATED || System.nanoTime() > deadlineNanos) {
                Assert.fail(thread.getName() + " never waited for the staged root [state=" + thread.getState() + ']');
            }
            Os.pause();
        }
    }

    private static void busyWait(long nanos) {
        final long deadlineNanos = System.nanoTime() + nanos;
        while (System.nanoTime() < deadlineNanos) {
            Thread.onSpinWait();
        }
    }

    // The data segments the published catalogue names, ascending by id.
    private static ObjList<String> cataloguedDataSegments() {
        final ObjList<String> names = new ObjList<>();
        try (
                Path dir = checkpointsDir();
                LiveViewCheckpointMetaStore metaStore = new LiveViewCheckpointMetaStore(configuration);
                LiveViewCheckpointSegmentDirectoryReader directory = new LiveViewCheckpointSegmentDirectoryReader(configuration);
                Path path = new Path()
        ) {
            metaStore.of(dir);
            try (LiveViewCheckpointGenerationPin pin = metaStore.pin()) {
                directory.of(dir, pin.getSegmentDirectoryRootRef());
                directory.iterateAll(entry -> {
                    if (!entry.isMetadata()) {
                        names.add(new File(LiveViewCheckpointLayout.dataSegmentPath(path, dir, entry.segmentId).toString()).getName());
                    }
                });
            }
        }
        return names;
    }

    private static Path checkpointsDir() {
        return new Path().of(configuration.getDbRoot()).concat("lv_insert_below_head").concat(LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME);
    }

    // Runs the claim, which takes the pages of the staged root, on this thread while a reclaim holds the root's monitor.
    // The reclaim frees the pages only once the claim has left the tracker and waits for the monitor, so it wins.
    private static void claimDuringAReclaim(
            MemoryTracker tracker,
            LiveViewCheckpointTimelineStoreWriter.StagedRoot root,
            Runnable claim
    ) throws InterruptedException {
        final Thread claimer = Thread.currentThread();
        final CountDownLatch reclaimStarted = new CountDownLatch(1);
        final AtomicReference<Throwable> error = new AtomicReference<>();
        final Thread reclaimer = AbstractLiveViewTest.startThread("lv-reclaimer", error, () -> {
            synchronized (root) {
                reclaimStarted.countDown();
                awaitBlockedOn(claimer, root);
                Assert.assertEquals("the claim must leave the tracker before it waits", 0, tracker.getReclaimerCount());
                root.reclaim();
            }
        });
        reclaimStarted.await();
        try {
            claim.run();
        } finally {
            AbstractLiveViewTest.joinWithoutError(reclaimer, error);
        }
        Assert.assertTrue(root.isDropped());
        Assert.assertEquals(0, tracker.getUsed());
    }

    // The published data segments, ascending by id.
    private static ObjList<String> dataSegments() {
        final TreeMap<Long, String> segments = new TreeMap<>();
        try (Path dir = checkpointsDir(); Path dataDir = new Path()) {
            final String[] files = new File(LiveViewCheckpointLayout.dataDirPath(dataDir, dir).toString()).list();
            Assert.assertNotNull(files);
            for (String file : files) {
                if (!file.endsWith(LiveViewCheckpointLayout.TMP_SUFFIX)) {
                    segments.put(Long.parseLong(file.substring(LiveViewCheckpointLayout.DATA_SEGMENT_PREFIX.length())), file);
                }
            }
        }
        final ObjList<String> names = new ObjList<>();
        segments.values().forEach(names::add);
        return names;
    }

    private static ObjList<WindowFunction> functions(StateStub stub) {
        final ObjList<WindowFunction> functions = new ObjList<>();
        functions.add(stub);
        return functions;
    }

    private static LiveViewCheckpointTimelineStoreWriter.WatermarkResult insert(
            LiveViewCheckpointTimelineStoreWriter writer,
            StateStub stub,
            LiveViewCheckpointTimelineStoreWriter.StagedRoot root
    ) {
        return insert(writer, stub, root, HEAD_TS, 0);
    }

    private static LiveViewCheckpointTimelineStoreWriter.WatermarkResult insert(
            LiveViewCheckpointTimelineStoreWriter writer,
            StateStub stub,
            LiveViewCheckpointTimelineStoreWriter.StagedRoot root,
            long headTs,
            long headId
    ) {
        try (Path dir = checkpointsDir()) {
            return writer.insertBelowHead(dir, DEFINITION_TXN, 0, LIFECYCLE_IDENTITY, headTs, headId, 2, functions(stub), null, root);
        }
    }

    private static boolean isMetaSegmentOnDisk(long segmentId) {
        try (Path dir = checkpointsDir(); Path path = new Path()) {
            return configuration.getFilesFacade().exists(LiveViewCheckpointLayout.metaSegmentPath(path, dir, segmentId).$());
        }
    }

    // The size of every metadata segment on disk.
    private static long metaFileBytes() {
        try (Path dir = checkpointsDir(); Path metaDir = new Path()) {
            final File[] files = new File(LiveViewCheckpointLayout.metaDirPath(metaDir, dir).toString()).listFiles();
            Assert.assertNotNull(files);
            long bytes = 0;
            for (File file : files) {
                bytes += file.length();
            }
            return bytes;
        }
    }

    // The reference count of every segment the published catalogue holds, by id: of those a root names, or of those the
    // timeline and the catalogue itself are in.
    private static TreeMap<Long, Long> referenceCounts(boolean isNamedByRoots) {
        final TreeMap<Long, Long> counts = new TreeMap<>();
        try (
                Path dir = checkpointsDir();
                LiveViewCheckpointMetaStore metaStore = new LiveViewCheckpointMetaStore(configuration);
                LiveViewCheckpointSegmentDirectoryReader directory = new LiveViewCheckpointSegmentDirectoryReader(configuration)
        ) {
            metaStore.of(dir);
            try (LiveViewCheckpointGenerationPin pin = metaStore.pin()) {
                directory.of(dir, pin.getSegmentDirectoryRootRef());
                directory.iterateAll(entry -> {
                    if (isNamedByRoots == (entry.kind != LiveViewCheckpointSegmentDirectory.SEGMENT_KIND_META)) {
                        counts.put(entry.segmentId, entry.referenceCount);
                    }
                });
            }
        }
        return counts;
    }

    // The state of every key the root holds, read into a fresh function.
    private static String restore(long maxTimestamp, long checkpointId, int stateBytes) {
        try (StateStub restored = new StateStub(stateBytes)) {
            restore(maxTimestamp, checkpointId, restored);
            return restored.states();
        }
    }

    private static void restore(long maxTimestamp, long checkpointId, StateStub restored) {
        try (
                Path dir = checkpointsDir();
                LiveViewCheckpointTimelineStoreReader reader = new LiveViewCheckpointTimelineStoreReader(configuration)
        ) {
            reader.of(dir);
            reader.restore(maxTimestamp, checkpointId, DEFINITION_TXN, functions(restored), null);
        }
    }

    private static void seal(LiveViewCheckpointTimelineStoreWriter writer, StateStub stub, long maxTimestamp, long position) {
        seal(writer, stub, maxTimestamp, position, maxTimestamp);
    }

    private static void seal(LiveViewCheckpointTimelineStoreWriter writer, StateStub stub, long maxTimestamp, long position, long batchMinTimestamp) {
        try (Path dir = checkpointsDir()) {
            writer.append(
                    dir, functions(stub), null, DEFINITION_TXN, LV_SEQ_TXN, BASE_SEQ_TXN, LV_SEQ_TXN, 0, LIFECYCLE_IDENTITY, true,
                    maxTimestamp, position, batchMinTimestamp, Numbers.LONG_NULL, null, null
            );
        }
    }

    // Freezes the stub's state at the second of two rows, the last below the cut.
    private static LiveViewCheckpointTimelineStoreWriter.StagedRoot stage(
            LiveViewCheckpointTimelineStoreWriter writer,
            StateStub stub,
            MemoryTracker tracker
    ) {
        final LiveViewCheckpointTimelineStoreWriter.StagedRoot root = writer.stageRoot("v", new LiveViewTestRefreshHooks(), tracker, CUT);
        Assert.assertEquals(1, root.getBoundaries().size());
        Assert.assertEquals(CUT - 1, root.getBoundaries().getQuick(0).maxTimestamp);
        root.stamp(1, LOWER_TS - 500_000);
        root.stamp(2, LOWER_TS);
        root.capture(root.getBoundaries().getQuick(0), functions(stub), null, Numbers.LONG_NULL);
        // The replay goes on, and its rows no longer reach the staged root.
        root.stamp(3, CUT);
        Assert.assertTrue(root.isStaged());
        Assert.assertFalse(root.isDropped());
        return root;
    }

    private static long superblock(SuperblockField field) {
        try (Path dir = checkpointsDir(); LiveViewCheckpointSuperblock superblock = new LiveViewCheckpointSuperblock(configuration)) {
            superblock.of(dir);
            Assert.assertTrue(superblock.isValid());
            return field.get(superblock);
        }
    }

    // Copies of the published timeline's entries, oldest first.
    private static ObjList<LiveViewCheckpointTimelineEntry> timelineEntries() {
        final ObjList<LiveViewCheckpointTimelineEntry> entries = new ObjList<>();
        try (
                Path dir = checkpointsDir();
                LiveViewCheckpointMetaStore metaStore = new LiveViewCheckpointMetaStore(configuration);
                LiveViewCheckpointTimelineReader timeline = new LiveViewCheckpointTimelineReader(configuration)
        ) {
            metaStore.of(dir);
            try (LiveViewCheckpointGenerationPin pin = metaStore.pin()) {
                timeline.of(dir);
                timeline.iterateAll(pin.getTimelineRootRef(), entry -> entries.add(new LiveViewCheckpointTimelineEntry().copyFrom(entry)));
            }
        }
        return entries;
    }

    private static long timelineSegmentId() {
        return superblock(block -> block.timelineRootRef.getSegmentId());
    }

    private MemoryTracker acquireRefreshTracker() {
        return engine.getMemoryTrackerProvider().acquire(AllowAllSecurityContext.INSTANCE, 1, MemoryTrackerWorkload.LIVE_VIEW_REFRESH);
    }

    // The lower root of withStagedRoot() stands below its head, and both give their state back.
    private void assertBothRoots() {
        assertTimeline(2, "1000000 id=1 position=2\n2000000 id=0 position=4\n");
        Assert.assertEquals("{1=10, 2=20}", restore(LOWER_TS, 1, PAGE_STATE_BYTES));
        Assert.assertEquals("{1=11, 2=20, 3=30}", restore(HEAD_TS, 0, PAGE_STATE_BYTES));
    }

    // Every data and boundary segment counts the published roots that name it, and those no root names count none.
    private void assertCatalogueCountsRoots() {
        final TreeMap<Long, Long> expected = new TreeMap<>();
        final ObjList<LiveViewCheckpointTimelineEntry> entries = timelineEntries();
        try (Path dir = checkpointsDir(); LiveViewCheckpointRoot root = new LiveViewCheckpointRoot(configuration)) {
            for (int i = 0, n = entries.size(); i < n; i++) {
                root.of(dir, entries.getQuick(i).rootRef);
                for (int s = 0, m = root.getSegmentIdCount(); s < m; s++) {
                    expected.merge(root.getSegmentId(s), 1L, Long::sum);
                }
            }
        }
        final TreeMap<Long, Long> actual = referenceCounts(true);
        actual.values().removeIf(count -> count == 0);
        Assert.assertEquals(expected, actual);
    }

    private void assertHeadUntouched() {
        assertTimeline(1, "2000000 id=0 position=4\n");
        Assert.assertEquals("only the head's segment may be on disk", 1, dataSegments().size());
        Assert.assertEquals("{1=11, 2=20, 3=30}", restore(HEAD_TS, 0, PAGE_STATE_BYTES));
    }

    private void assertInsertFails(
            LiveViewCheckpointTimelineStoreWriter writer,
            StateStub stub,
            LiveViewCheckpointTimelineStoreWriter.StagedRoot root,
            String message
    ) {
        assertInsertFails(writer, stub, root, DEFINITION_TXN, 0, HEAD_TS, 0, message);
    }

    private void assertInsertFails(
            LiveViewCheckpointTimelineStoreWriter writer,
            StateStub stub,
            LiveViewCheckpointTimelineStoreWriter.StagedRoot root,
            long definitionTxn,
            long historyEpoch,
            long headTs,
            long headId,
            String message
    ) {
        try (Path dir = checkpointsDir()) {
            writer.insertBelowHead(dir, definitionTxn, historyEpoch, LIFECYCLE_IDENTITY, headTs, headId, 2, functions(stub), null, root);
            Assert.fail("expected: " + message);
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), message);
        }
    }

    // The selected generation and its roots, oldest first, each with its position after the row-position deltas.
    private void assertTimeline(long generation, String expected) {
        final StringSink actual = new StringSink();
        try (
                Path dir = checkpointsDir();
                LiveViewCheckpointMetaStore metaStore = new LiveViewCheckpointMetaStore(configuration);
                LiveViewCheckpointTimelineReader timeline = new LiveViewCheckpointTimelineReader(configuration);
                LiveViewCheckpointRowPositionDeltaReader deltas = new LiveViewCheckpointRowPositionDeltaReader(configuration)
        ) {
            metaStore.of(dir);
            Assert.assertTrue(metaStore.isValid());
            try (LiveViewCheckpointGenerationPin pin = metaStore.pin()) {
                Assert.assertEquals(generation, pin.getGeneration());
                timeline.of(dir);
                deltas.of(dir);
                timeline.iterateAll(pin.getTimelineRootRef(), entry -> actual.put(entry.maxTimestamp).put(" id=").put(entry.checkpointId)
                        .put(" position=").put(deltas.effectivePosition(pin.getRowPositionDeltaRootRef(), entry)).put('\n'));
            }
        }
        TestUtils.assertEquals(expected, actual);
    }

    private void clearCheckpointsDir() {
        try (Path dir = checkpointsDir(); Path path = new Path()) {
            final FilesFacade ff = configuration.getFilesFacade();
            ff.rmdir(path.of(dir).slash());
            ff.mkdirs(LiveViewCheckpointLayout.metaDirPath(path, dir).slash(), configuration.getMkDirMode());
            ff.mkdirs(LiveViewCheckpointLayout.dataDirPath(path, dir).slash(), configuration.getMkDirMode());
        }
    }

    /**
     * Stages a root with the states {1=10, 2=20} at {@link #LOWER_TS}, seals the head with {1=11, 2=20, 3=30} at
     * {@link #HEAD_TS}, and runs the code in an empty layout of its own.
     */
    private void withStagedRoot(int stateBytes, StagedRootCode code) throws Exception {
        withStagedRoot(stateBytes, null, code);
    }

    // The staged pages are on the tracker, and closing the root must leave none of them there.
    private void withStagedRoot(int stateBytes, MemoryTracker tracker, StagedRootCode code) throws Exception {
        try (
                StateStub stub = new StateStub(stateBytes);
                LiveViewCheckpointTimelineStoreWriter writer = new LiveViewCheckpointTimelineStoreWriter(configuration)
        ) {
            stub.putState(1, 10);
            stub.putState(2, 20);
            try (LiveViewCheckpointTimelineStoreWriter.StagedRoot root = stage(writer, stub, tracker)) {
                stub.putState(1, 11);
                stub.putState(3, 30);
                seal(writer, stub, HEAD_TS, 4);
                assertTimeline(1, "2000000 id=0 position=4\n");
                code.run(writer, stub, root);
            }
            Assert.assertEquals("the staged root must return its scratch", 0, writer.getLeasedRepairScratchCountForTest());
            if (tracker != null) {
                Assert.assertEquals(0, tracker.getUsed());
                Assert.assertEquals(0, tracker.getReclaimerCount());
            }
        }
        clearCheckpointsDir();
    }

    // Like withStagedRoot(), with the staged pages on a view's tracker, whose limit can ask for them back.
    private void withTrackedRoot(TrackedRootCode code) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_REFRESH_MEMORY_LIMIT_BYTES, 16_777_216);
        final MemoryTracker tracker = acquireRefreshTracker();
        try {
            withStagedRoot(PAGE_STATE_BYTES, tracker, (writer, stub, root) -> {
                Assert.assertEquals(1, tracker.getReclaimerCount());
                Assert.assertTrue("the staged pages must be on the tracker", tracker.getUsed() > 0);
                code.run(tracker, writer, stub, root);
            });
        } finally {
            tracker.close();
        }
    }

    @FunctionalInterface
    private interface StagedRootCode {
        void run(
                LiveViewCheckpointTimelineStoreWriter writer,
                StateStub stub,
                LiveViewCheckpointTimelineStoreWriter.StagedRoot root
        ) throws Exception;
    }

    @FunctionalInterface
    private interface SuperblockField {
        long get(LiveViewCheckpointSuperblock superblock);
    }

    @FunctionalInterface
    private interface TrackedRootCode {
        void run(
                MemoryTracker tracker,
                LiveViewCheckpointTimelineStoreWriter writer,
                StateStub stub,
                LiveViewCheckpointTimelineStoreWriter.StagedRoot root
        ) throws Exception;
    }

    /**
     * A function over a LONG key with one LONG of state, imaged in {@code stateBytes} bytes: 8 go into the partition
     * entry, more into a data page.
     */
    private static final class StateStub extends BaseWindowFunction {
        private static final ColumnTypes TYPES = new SingleColumnType(ColumnType.LONG);
        // Every generation move the writer announced, as from:to.
        private final ObjList<String> carried = new ObjList<>();
        // Whether the function has one state and no key, kept in scalarState rather than in the map.
        private final boolean isScalar;
        private final Map map = new OrderedMap(1_024, TYPES, TYPES, 16, 0.7, 8);
        private final int stateBytes;
        private long scalarState;

        private StateStub(int stateBytes) {
            this(stateBytes, false);
        }

        private StateStub(int stateBytes, boolean isScalar) {
            super(null);
            this.stateBytes = stateBytes;
            this.isScalar = isScalar;
            setCheckpointCompilerMetadata(
                    new LiveViewCheckpointFunctionIdentity("w0", "state_stub()", 0, "k", "ts asc", "state-stub-v1"),
                    new LiveViewCheckpointDependency(
                            LiveViewCheckpointContracts.DependencyKind.FIXED_ANCHOR_SEGMENT,
                            "k",
                            "ts asc",
                            0,
                            0,
                            0,
                            ColumnType.TIMESTAMP,
                            false,
                            false,
                            false,
                            LiveViewCheckpointDependency.StructuralConvergence.EXACT,
                            LiveViewCheckpointDependency.NumericConvergence.EXACT
                    )
            );
        }

        @Override
        public int checkpointStateFixedLength() {
            return stateBytes == Long.BYTES ? stateBytes : -1;
        }

        @Override
        public int checkpointStateFormatVersion() {
            return 1;
        }

        @Override
        public void close() {
            super.close();
            Misc.free(map);
        }

        @Override
        public void freezeCheckpointState(LiveViewStatePageWriter sink, MapValue value) {
            final long state = isScalar ? scalarState : value.getLong(0);
            for (int i = 0; i < stateBytes; i += Long.BYTES) {
                sink.putLong(state + i);
            }
        }

        @Override
        public ColumnTypes getCheckpointKeyColumnTypes() {
            return TYPES;
        }

        @Override
        public int getCheckpointKeyStartIndex() {
            return 1;
        }

        @Override
        public String getName() {
            return "state_stub";
        }

        @Override
        public Map getPartitionMap() {
            return isScalar ? null : map;
        }

        @Override
        public int getType() {
            return ColumnType.LONG;
        }

        @Override
        public void onCheckpointBaselineCarried(long fromGeneration, long toGeneration) {
            carried.add(fromGeneration + ":" + toGeneration);
        }

        @Override
        public void onCheckpointRestoreBegin() {
            map.clear();
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
        }

        @Override
        public long restoreCheckpointState(LiveViewStatePageReader source, long offset, MapValue value) {
            final long state = source.getLong(offset);
            for (int i = 0; i < stateBytes; i += Long.BYTES) {
                Assert.assertEquals(state + i, source.getLong(offset + i));
            }
            if (isScalar) {
                scalarState = state;
            } else {
                value.putLong(0, state);
            }
            return stateBytes;
        }

        @Override
        public boolean supportsCheckpointState() {
            return true;
        }

        private void putState(long key, long state) {
            final MapKey mapKey = map.withKey();
            mapKey.putLong(key);
            mapKey.createValue().putLong(0, state);
        }

        private String states() {
            final TreeMap<Long, Long> states = new TreeMap<>();
            try (MapRecordCursor cursor = map.getCursor()) {
                final MapRecord record = cursor.getRecord();
                while (cursor.hasNext()) {
                    states.put(record.getLong(1), record.getValue().getLong(0));
                }
            }
            return states.toString();
        }
    }
}
