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

import io.questdb.ParanoiaState;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.FullPartitionFrameCursorFactory;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.lv.LiveViewCheckpointLayout;
import io.questdb.cairo.lv.LiveViewInMemoryBuffer;
import io.questdb.cairo.lv.LiveViewInMemoryTier;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.security.DenyAllSecurityContext;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TableDescriptor;
import io.questdb.cairo.sql.TimeFrameCursor;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCMARW;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.EmptyTableRecordCursorFactory;
import io.questdb.griffin.engine.QueryProgress;
import io.questdb.griffin.engine.lv.LiveViewPageFrameCursor;
import io.questdb.griffin.engine.lv.LiveViewRecordCursor;
import io.questdb.griffin.engine.lv.LiveViewRecordCursorFactory;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rows;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.Closeable;
import java.util.concurrent.atomic.AtomicBoolean;

import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_ASC;
import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_DESC;

/**
 * Phase-3a in-memory-tier read path.
 * <p>
 * Step 1 (fence): a query may serve the in-mem tier (rather than disk) for a
 * slot solely when the slot's stamped LV-table seqTxn matches the disk reader's
 * seqTxn. The {@code testFence*} tests pin the fence predicate
 * (LiveViewRecordCursor.isRoutingEligible) and the stamp coordinate.
 * <p>
 * Step 2 (Mode B routing): when the fence holds the cursor serves disk rows with
 * {@code ts < seamTs} and the entire pinned slot for {@code ts >= seamTs}. The
 * {@code testModeB*} tests assert the tier actually serves rows (via the
 * in-mem-rows-served counter) and run a differential oracle - the same SELECT
 * must return byte-identical results with the tier on (Mode B) and forced off
 * (disk-only) - across full scans, LIMIT, WHERE, ORDER BY, a seam split, the
 * rowId round-trip, and a toTop re-read.
 */
public class LiveViewInMemReadTest extends AbstractLiveViewTest {

    // Marks the failures the pin-lifetime error-path arms inject through the read
    // path's test hooks, so an assertion cannot mistake an unrelated CairoException
    // for the one it armed.
    private static final String INJECTED_OPEN_FAILURE = "injected cursor open failure";

    // A non-SEED view drops rows below its CREATE wall-clock floor; pin the
    // clock below the (2026) test data so every row stays in-frame.
    @Before
    public void pinClockBelowTestData() {
        setCurrentMicros(0L);
    }

    @Test
    public void testReversePageFrameNegativeLimitWithIntervalFilter() throws Exception {
        assertMemoryLeak(() -> {
            createSeamSplitLv();
            // Add an un-flushed lead batch so the in-memory tier leads disk.
            final long dataStart = 1_700_000_000_000_000L;
            final long leadStart = dataStart + 5_000_000L;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base (ts, x) VALUES " +
                        "(" + (leadStart + 3) + ", 6), (" + (leadStart + 4) + ", 7)");
                drainWalQueue();
                // Within FLUSH EVERY 100ms so the refresh publishes to the in-mem lead without flushing to disk.
                setCurrentMicros(550_000L);
                drainJob(job);
            }

            final String ascSql = "SELECT x FROM lv WHERE ts >= " + (dataStart + 2) + " AND ts <= " + (leadStart + 4) + " LIMIT -3";
            final String descSql = "SELECT x FROM lv WHERE ts >= " + (dataStart + 2) + " AND ts <= " + (leadStart + 4) + " ORDER BY ts DESC LIMIT -3";

            try (RecordCursorFactory ascFactory = select(ascSql)) {
                Assert.assertTrue(unwrapLvFactory(ascFactory).supportsReversePageFrameScan());
            }
            try (RecordCursorFactory descFactory = select(descSql)) {
                Assert.assertTrue(unwrapLvFactory(descFactory).supportsReversePageFrameScan());
            }

            assertLvQuery(ascSql, "x\n5\n6\n7\n");
            assertLvQuery(descSql, "x\n4\n3\n2\n");
        });
    }

    @Test
    public void testFenceEligibleAndStampMatchesReaderSeqTxn() throws Exception {
        assertMemoryLeak(() -> {
            createIngestRefresh();
            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            LiveViewInMemoryTier tier = instance.getInMemoryTier();
            Assert.assertNotNull("tier must be allocated after refresh", tier);
            LiveViewInMemoryBuffer slot = tier.getSlot(tier.getPublishedIdx());
            Assert.assertTrue("published slot must hold rows", slot.rowCount() > 0);

            // The stamp source (sequencer writerTxn) must equal what a query
            // reader reports via getSeqTxn() - this is what the fence compares.
            try (TableReader reader = engine.getReader(instance.getLiveViewToken())) {
                Assert.assertEquals(reader.getSeqTxn(), slot.lvSeqTxn());
            }

            // Aligned identity read: same LV-table version on both sides.
            try (
                    RecordCursorFactory factory = select("SELECT * FROM lv");
                    LiveViewRecordCursor cursor = openLvCursor(factory)
            ) {
                Assert.assertTrue("aligned identity read must be routing-eligible", cursor.isRoutingEligible());
            }
        });
    }

    @Test
    public void testTimestampPrunedProjectionRoutesLeadOnly() throws Exception {
        assertMemoryLeak(() -> {
            createIngestRefresh();
            // Pruning the designated timestamp leaves the seam split nothing to cut the
            // disk scan on (timestampColumnIndex < 0), so the read falls back to lead-only
            // rather than to disk-only: that mode serves the disk scan in full plus the
            // lead band, which needs no timestamp anywhere. Pruning any OTHER column keeps
            // the seam - the cursor resolves each projected column to its tier column
            // through the scan's mapping.
            try (
                    RecordCursorFactory factory = select("SELECT rn FROM lv");
                    LiveViewRecordCursor cursor = openLvCursor(factory)
            ) {
                Assert.assertEquals("timestamp-pruned projection must route lead-only",
                        LiveViewRecordCursor.ROUTING_LEAD_ONLY_FWD, cursor.routingMode());
            }
            try (
                    RecordCursorFactory factory = select("SELECT ts, rn FROM lv");
                    LiveViewRecordCursor cursor = openLvCursor(factory)
            ) {
                Assert.assertEquals("timestamp-bearing pruned projection must keep the seam",
                        LiveViewRecordCursor.ROUTING_SEAM, cursor.routingMode());
            }
        });
    }

    @Test
    public void testFenceNotEligibleOnSeqTxnMismatch() throws Exception {
        assertMemoryLeak(() -> {
            createIngestRefresh();
            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            LiveViewInMemoryTier tier = instance.getInMemoryTier();
            Assert.assertNotNull(tier);
            LiveViewInMemoryBuffer slot = tier.getSlot(tier.getPublishedIdx());
            Assert.assertTrue(slot.rowCount() > 0);

            // Force a mismatch: stamp the slot with a seqTxn the reader cannot
            // report. The fence must fall back to disk-only.
            slot.setLvSeqTxn(slot.lvSeqTxn() + 1000);
            try (
                    RecordCursorFactory factory = select("SELECT * FROM lv");
                    LiveViewRecordCursor cursor = openLvCursor(factory)
            ) {
                Assert.assertFalse("seqTxn mismatch must not be routing-eligible", cursor.isRoutingEligible());
            }
        });
    }

    @Test
    public void testTierPinTracksRoutingNotSeamEligibility() throws Exception {
        // Who holds the slot pin follows one rule: a read that can never engage the fence
        // releases it in LiveViewRecordCursor.of() rather than holding it for the cursor's
        // whole lifetime, and every read that CAN route holds it until close. Sustained
        // concurrent unpinned-worthy reads straddling a tier swap would otherwise pin BOTH
        // slots, so the refresh worker's publishToInMemoryTier fails and it
        // emergency-flushes the lead every cycle.
        //
        // Lead-only widened which reads fall on the holding side, and that is the cost side
        // of the mode: a timestamp-pruned projection and a backward scan both used to be
        // statically disk-only and release the pin at open. They now route, so they hold
        // it - more shapes see the lead, and more shapes contend for the two slots.
        assertMemoryLeak(() -> {
            createIngestRefresh();
            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            LiveViewInMemoryTier tier = instance.getInMemoryTier();
            Assert.assertNotNull(tier);
            Assert.assertTrue("published slot must hold rows", tier.getSlot(tier.getPublishedIdx()).rowCount() > 0);
            Assert.assertFalse("no reader open -> slot unpinned", isPublishedSlotReaderPinned(tier));

            // A seam read holds the pin for its lifetime, released on close.
            try (
                    RecordCursorFactory factory = select("SELECT * FROM lv");
                    LiveViewRecordCursor cursor = openLvCursor(factory)
            ) {
                Assert.assertEquals("aligned identity read must seam",
                        LiveViewRecordCursor.ROUTING_SEAM, cursor.routingMode());
                Assert.assertTrue("a routing read must hold the slot pin", isPublishedSlotReaderPinned(tier));
            }
            Assert.assertFalse("closing the routing read releases the pin", isPublishedSlotReaderPinned(tier));

            // A timestamp-pruned projection routes lead-only, so it holds the pin too.
            try (
                    RecordCursorFactory factory = select("SELECT rn FROM lv");
                    LiveViewRecordCursor cursor = openLvCursor(factory)
            ) {
                Assert.assertEquals("timestamp-pruned projection must route lead-only",
                        LiveViewRecordCursor.ROUTING_LEAD_ONLY_FWD, cursor.routingMode());
                Assert.assertTrue("a lead-only pruned read must hold the slot pin", isPublishedSlotReaderPinned(tier));
            }
            Assert.assertFalse("closing the pruned read releases the pin", isPublishedSlotReaderPinned(tier));

            // So does a backward scan.
            try (
                    RecordCursorFactory factory = select("SELECT * FROM lv ORDER BY ts DESC");
                    LiveViewRecordCursor cursor = openLvCursor(factory)
            ) {
                Assert.assertEquals("backward scan must route lead-only descending",
                        LiveViewRecordCursor.ROUTING_LEAD_ONLY_DESC, cursor.routingMode());
                Assert.assertTrue("a lead-only backward read must hold the slot pin", isPublishedSlotReaderPinned(tier));
            }
            Assert.assertFalse("closing the backward read releases the pin", isPublishedSlotReaderPinned(tier));

            // An interval-filtered scan routes lead-only too - the slot's band is cut by
            // the same intervals - so it pins like any other routed read. It cannot seam:
            // the interval narrows the disk scan beneath the wrapper, so the scan's
            // trailing rows are no longer the slot's overlap band.
            try (
                    RecordCursorFactory factory = select("SELECT * FROM lv WHERE ts >= '2020-01-01'");
                    LiveViewRecordCursor cursor = openLvCursor(factory)
            ) {
                Assert.assertEquals("an interval-filtered scan must route lead-only forward",
                        LiveViewRecordCursor.ROUTING_LEAD_ONLY_FWD, cursor.routingMode());
                Assert.assertTrue("a routed interval read must hold the slot pin", isPublishedSlotReaderPinned(tier));
            }
            Assert.assertFalse("closing the interval read releases the pin", isPublishedSlotReaderPinned(tier));

            // The release side needs a shape no mode can serve, and an interval is no longer
            // one. LATEST BY still is: it plans as a LatestByAllFiltered rather than a
            // page-frame scan, so there is no row cursor factory to cross-check and no
            // LV-table seqTxn to fence against. It stays statically disk-only and hands the
            // slot straight back - the control that keeps both sides of the rule here.
            try (
                    RecordCursorFactory factory = select("SELECT * FROM lv LATEST ON ts PARTITION BY x");
                    LiveViewRecordCursor cursor = openLvCursor(factory)
            ) {
                Assert.assertEquals("a non-page-frame scan must be disk-only",
                        LiveViewRecordCursor.ROUTING_DISK_ONLY, cursor.routingMode());
                Assert.assertFalse("a disk-only read must not hold the slot pin", isPublishedSlotReaderPinned(tier));
            }
        });
    }

    @Test
    public void testDiskOnlyFenceMissReleasesTierPin() throws Exception {
        // M1: a version-fence miss that serves ROUTING_DISK_ONLY but where the slot is NOT
        // newer than the disk snapshot (slot older / empty / unstamped) will not trip
        // getCursor's isSlotNewerThanDisk() staleness retry, so nothing downstream ever
        // reads the slot. The record path used to keep the tier slot pinned for the cursor's
        // whole lifetime anyway - unlike the frame path, which releases on every non-routing
        // outcome. Sustained concurrent such reads straddling a tier swap pin BOTH slots, so
        // the refresh worker's publishToInMemoryTier fails and it emergency-flushes every cycle.
        //
        // Companion to testTierPinTracksRoutingNotSeamEligibility, which covers the statically
        // disk-only release (a shape no mode can serve); this covers the fence-miss release.
        assertMemoryLeak(() -> {
            createIngestRefresh();
            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            LiveViewInMemoryTier tier = instance.getInMemoryTier();
            Assert.assertNotNull(tier);
            LiveViewInMemoryBuffer slot = tier.getSlot(tier.getPublishedIdx());
            Assert.assertTrue("published slot must hold rows", slot.rowCount() > 0);
            Assert.assertFalse("no reader open -> slot unpinned", isPublishedSlotReaderPinned(tier));

            // Force a fence miss with the slot OLDER than the disk snapshot: the fence
            // disengages (serves disk-only) and isSlotNewerThanDisk() is false, so getCursor
            // returns on the first attempt with no staleness retry. An identity forward scan
            // has a routing candidate mode, so this exercises of()'s fence-miss branch (not
            // the statically-disk-only branch that already releases at open).
            slot.setLvSeqTxn(slot.lvSeqTxn() - 1);
            try (
                    RecordCursorFactory factory = select("SELECT * FROM lv");
                    LiveViewRecordCursor cursor = openLvCursor(factory)
            ) {
                Assert.assertEquals("an older-slot fence miss must serve disk-only",
                        LiveViewRecordCursor.ROUTING_DISK_ONLY, cursor.routingMode());
                Assert.assertFalse("a disk-only fence-miss read must not hold the slot pin",
                        isPublishedSlotReaderPinned(tier));
            }
            // The pin is balanced after close either way.
            Assert.assertFalse("closing the read leaves the slot unpinned", isPublishedSlotReaderPinned(tier));
        });
    }

    @Test
    public void testIntervalFilteredReadRoutesAndHoldsTierPin() throws Exception {
        // A designated-timestamp predicate (SELECT * FROM lv WHERE ts >= '...') is pushed
        // into the page-frame scan as an interval filter, so the disk side yields only the
        // rows inside the interval. This used to be permanently disk-only: the slot had no
        // filter of its own, so serving its band whole next to that scan would have emitted
        // rows the query excluded. It routes lead-only now, because the same intervals cut
        // the slot's band - and so it holds the pin for its lifetime, like any routed read.
        // The seam stays out of reach: the interval narrows the disk scan beneath the
        // wrapper, so its trailing rows are no longer the slot's overlap band.
        assertMemoryLeak(() -> {
            createIngestRefresh();
            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            LiveViewInMemoryTier tier = instance.getInMemoryTier();
            Assert.assertNotNull(tier);
            Assert.assertTrue("published slot must hold rows", tier.getSlot(tier.getPublishedIdx()).rowCount() > 0);

            try (
                    RecordCursorFactory factory = select("SELECT * FROM lv WHERE ts >= '2026-05-12T00:00:00.000000Z'");
                    LiveViewRecordCursor cursor = openLvCursor(factory)
            ) {
                Assert.assertEquals("an interval-filtered read must route lead-only forward",
                        LiveViewRecordCursor.ROUTING_LEAD_ONLY_FWD, cursor.routingMode());
                Assert.assertTrue(
                        "a routed interval read must hold the slot pin",
                        isPublishedSlotReaderPinned(tier)
                );
            }
            Assert.assertFalse(
                    "closing the interval read releases the slot pin",
                    isPublishedSlotReaderPinned(tier)
            );

            // An unsized scan cannot report a size, and the interval cursor never can - so
            // the read gives up LIMIT pushdown rather than reporting a wrong number.
            try (
                    RecordCursorFactory factory = select("SELECT * FROM lv WHERE ts >= '2026-05-12T00:00:00.000000Z'");
                    LiveViewRecordCursor cursor = openLvCursor(factory)
            ) {
                Assert.assertEquals("an interval-filtered read cannot size itself", -1, cursor.size());
            }

            // The rows themselves are unchanged - this fixture's slot carries no un-flushed
            // lead, so the interval read's answer was already right and only its route
            // changed. testIntervalFilteredReadServesLeadFromRam covers the lead itself.
            assertQuery("SELECT ts, x, rn FROM lv WHERE ts >= '2026-05-12T00:00:00.000000Z'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tx\trn
                            2026-05-12T00:00:00.000001Z\t4\t1
                            2026-05-12T00:00:00.000002Z\t9\t2
                            """);
        });
    }

    @Test
    public void testVersionFenceMissKeepsTierPin() throws Exception {
        // M3 guard: a version-fence miss (full-schema projection + ascending scan,
        // but the slot is stamped NEWER than the disk snapshot) serves disk-only
        // yet must KEEP the slot pinned, so getCursor's isSlotNewerThanDisk()
        // staleness retry still sees the slot. Only the STATIC disk-only cases
        // (projection shape / scan direction) release the pin early.
        assertMemoryLeak(() -> {
            createIngestRefresh();
            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            LiveViewInMemoryTier tier = instance.getInMemoryTier();
            Assert.assertNotNull(tier);
            LiveViewInMemoryBuffer slot = tier.getSlot(tier.getPublishedIdx());
            Assert.assertTrue(slot.rowCount() > 0);

            // Force the slot newer than any reader's snapshot: the fence disengages
            // but the slot must stay pinned for the retry.
            slot.setLvSeqTxn(slot.lvSeqTxn() + 1000);
            try (
                    RecordCursorFactory factory = select("SELECT * FROM lv");
                    LiveViewRecordCursor cursor = openLvCursor(factory)
            ) {
                Assert.assertFalse("seqTxn mismatch must not route", cursor.isRoutingEligible());
                Assert.assertTrue("a version-fence miss must keep the slot pinned for the retry", isPublishedSlotReaderPinned(tier));
            }
        });
    }

    @Test
    public void testRecordReadFailurePathsReleaseTierPin() throws Exception {
        // The record path's error paths, per the repo's resource-cleanup convention. Both
        // are real forks the code carries: a throw before of() runs (openBoundCursor owns
        // the disk cursor and nothing else does), and a throw inside of() once it has
        // pinned a slot (only Misc.free(cursor) -> close() -> releaseSlot gives that slot
        // back). A missed pin is worse than a missed close: the refresh worker's
        // tryAcquireWrite fails against it forever, so publishToInMemoryTier
        // emergency-flushes the lead every cycle for the rest of the view's life, and the
        // tier's native memory can never free (its close is deferred until the last pin
        // drains). Nothing else fails visibly, which is why it needs its own arm.
        assertMemoryLeak(() -> {
            createIngestRefresh();
            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            LiveViewInMemoryTier tier = instance.getInMemoryTier();
            Assert.assertNotNull(tier);
            Assert.assertTrue("published slot must hold rows", tier.getSlot(tier.getPublishedIdx()).rowCount() > 0);

            // Before the pin: the disk cursor is open and owned by nobody, so the catch
            // must free it. assertMemoryLeak's busy-reader check is what proves it did.
            try (RecordCursorFactory factory = select("SELECT * FROM lv")) {
                assertOpenFailsBeforePin(() -> unwrapLvFactory(factory).getCursor(sqlExecutionContext));
                Assert.assertFalse(
                        "a failure before the pin must leave the slot unpinned",
                        isPublishedSlotReaderPinned(tier)
                );
            }

            // With the pin held: of() adopted the disk cursor and the slot before this
            // throws, so close() is the only thing that can release either.
            try (RecordCursorFactory factory = select("SELECT * FROM lv")) {
                assertOpenFailsWithPinHeld(() -> unwrapLvFactory(factory).getCursor(sqlExecutionContext));
                Assert.assertFalse(
                        "a failure while the slot is pinned must release the pin",
                        isPublishedSlotReaderPinned(tier)
                );
            }

            // The injected failures are per-open, not sticky: the next read routes.
            try (
                    RecordCursorFactory factory = select("SELECT * FROM lv");
                    LiveViewRecordCursor cursor = openLvCursor(factory)
            ) {
                Assert.assertTrue("a read after the injected failures must still route", cursor.isRoutingEligible());
            }
        });
    }

    @Test
    public void testPageFrameReadFailurePathsReleaseTierPin() throws Exception {
        // The frame path's twin of testRecordReadFailurePathsReleaseTierPin, and the pin
        // matters more here: getPageFrameCursor takes it in its own right, so every throw
        // between the acquireRead and the of() that adopts it has to hand the slot back by
        // hand. See that test for what a leaked pin costs.
        //
        // The catch's other fork - cursor != null, i.e. of() threw after adopting - is
        // deliberately not driven here: of() takes ownership in its first statements and
        // only its own asserts can throw past them, so there is nothing to inject that
        // does not amount to asserting an assert.
        assertMemoryLeak(() -> {
            createIngestRefresh();
            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            LiveViewInMemoryTier tier = instance.getInMemoryTier();
            Assert.assertNotNull(tier);
            Assert.assertTrue("published slot must hold rows", tier.getSlot(tier.getPublishedIdx()).rowCount() > 0);

            try (RecordCursorFactory factory = select("SELECT * FROM lv")) {
                assertOpenFailsBeforePin(
                        () -> unwrapLvFactory(factory).getPageFrameCursor(sqlExecutionContext, ORDER_ASC)
                );
                Assert.assertFalse(
                        "a failure before the pin must leave the slot unpinned",
                        isPublishedSlotReaderPinned(tier)
                );
            }

            try (RecordCursorFactory factory = select("SELECT * FROM lv")) {
                assertOpenFailsWithPinHeld(
                        () -> unwrapLvFactory(factory).getPageFrameCursor(sqlExecutionContext, ORDER_ASC)
                );
                Assert.assertFalse(
                        "a failure while the slot is pinned must release the pin",
                        isPublishedSlotReaderPinned(tier)
                );
            }

            try (
                    RecordCursorFactory factory = select("SELECT * FROM lv");
                    PageFrameCursor cursor = unwrapLvFactory(factory).getPageFrameCursor(sqlExecutionContext, ORDER_ASC)
            ) {
                Assert.assertTrue(
                        "a read after the injected failures must still route",
                        cursor instanceof LiveViewPageFrameCursor
                );
            }
        });
    }

    @Test
    public void testPageFrameFilteredReadServesLeadAcrossSplitSlotFrames() throws Exception {
        // The arm below, once the page-frame row bounds are narrower than the slot - which
        // is what a wide IN MEMORY window makes the DEFAULT bounds do. The slot then tiles
        // into several frames, each one past the first rebased onto its own rows, and the
        // parallel filter has to see every slot row exactly once across them.
        assertMemoryLeak(() -> {
            buildSymbolFlushedPlusLead();
            sqlExecutionContext.changePageFrameSizes(2, 2);
            try {
                // The seam skips every disk frame, so RAM serves all five slot rows.
                // The two-row maximum requires [0, 2), [2, 4), [4, 5), even after
                // trailing-frame rounding. Assert the split because the filters below
                // also pass when the cursor emits a single frame.
                try (
                        RecordCursorFactory factory = select("SELECT * FROM lv");
                        PageFrameCursor cursor = unwrapLvFactory(factory).getPageFrameCursor(sqlExecutionContext, ORDER_ASC)
                ) {
                    Assert.assertTrue(cursor instanceof LiveViewPageFrameCursor);
                    LongList ranges = new LongList();
                    PageFrame frame;
                    while ((frame = cursor.next()) != null) {
                        ranges.add(frame.getPartitionLo());
                        ranges.add(frame.getPartitionHi());
                    }
                    Assert.assertEquals("slot frame ranges", "[0,2,2,4,4,5]", ranges.toString());
                }

                // rn=2 sits in the first slot frame and rn=5 in the third, so a filter
                // matching both proves a worker read past the one frame the whole-slot case
                // handed it. rn=5 exists only in the tier.
                assertLvQuery("SELECT * FROM lv WHERE g = 'bb'",
                        """
                                ts\tg\trn
                                2026-05-12T00:00:02.000000Z\tbb\t2
                                2026-05-12T00:00:05.000000Z\tbb\t5
                                """);

                // 'cc' is lead-only AND in the second slot frame: the overlay is bound per
                // cursor, not per frame, so it must resolve from any frame the cursor emits.
                // A miss here reads as an empty result rather than a wrong one.
                assertLvQuery("SELECT * FROM lv WHERE g = 'cc'",
                        """
                                ts\tg\trn
                                2026-05-12T00:00:04.000000Z\tcc\t4
                                """);

                assertLvMatchesOracle("SELECT * FROM lv WHERE rn > 1",
                        "SELECT * FROM (SELECT ts, g, count(*) OVER (PARTITION BY pg ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base) WHERE rn > 1");
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testPageFrameFilteredReadServesLeadFromRam() throws Exception {
        // The payoff of routing the page-frame path: a filtered read is fresh AND fast.
        // The factory used to fork - supportsPageFrameCursor() returned
        // !inMemRoutable - so a routable read kept the single-threaded interpreted
        // record cursor and a read that took the parallel filter got the base's frames
        // and no lead. Now the filter runs over the tier's own synthetic frame, the same
        // way it runs over a native partition.
        assertMemoryLeak(() -> {
            buildSymbolFlushedPlusLead();

            // The plan proves the read takes BOTH: an Async (parallel) filter above a
            // LiveView that reports itself routable. Without it the data assertions
            // below would still pass on the record-cursor path, testing nothing new.
            assertQuery("SELECT * FROM lv WHERE g = 'bb'")
                    .noLeakCheck()
                    .assertsPlanContaining("Async", "Filter", "LiveView", "inMemory: true");

            // g='bb' matches one disk-overlap row (rn=2) and one un-flushed lead row
            // (rn=5). rn=5 exists only in the tier, so its presence proves a filter
            // worker read the slot frame - and the aa/cc rows are dropped, so it
            // filtered rather than just appended the tier's rows.
            StringSink bb = new StringSink();
            printSql("SELECT * FROM lv WHERE g = 'bb'", bb);
            Assert.assertEquals("""
                    ts\tg\trn
                    2026-05-12T00:00:02.000000Z\tbb\t2
                    2026-05-12T00:00:05.000000Z\tbb\t5
                    """, bb.toString());

            // 'cc' is LEAD-ONLY: it was first interned by the refresh worker and is not
            // in the disk reader's symbol table at all. A filter worker resolves the
            // key through the frame cursor's own symbol tables, so a frame path that
            // bound no lead overlay returns nothing here rather than something wrong.
            StringSink cc = new StringSink();
            printSql("SELECT * FROM lv WHERE g = 'cc'", cc);
            Assert.assertEquals("""
                    ts\tg\trn
                    2026-05-12T00:00:04.000000Z\tcc\t4
                    """, cc.toString());

            // Differential oracle over the same shapes: a from-scratch recompute from base.
            assertLvMatchesOracle("SELECT * FROM lv WHERE rn > 1",
                    "SELECT * FROM (SELECT ts, g, count(*) OVER (PARTITION BY pg ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base) WHERE rn > 1");
        });
    }

    @Test
    public void testPageFrameReadPinsTierSlotOnlyWhileRouting() throws Exception {
        // The frame path's pin lifetime. A routed frame cursor publishes the slot's raw
        // native addresses, so it must hold the pin for its whole life - a filter worker
        // touching a released slot reads freed memory. Every non-routing outcome must
        // release it at open instead: sustained concurrent readers straddling a tier swap
        // would otherwise pin BOTH slots, failing publishToInMemoryTier and forcing the
        // refresh worker to emergency-flush the lead every cycle.
        assertMemoryLeak(() -> {
            createIngestRefresh();
            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            LiveViewInMemoryTier tier = instance.getInMemoryTier();
            Assert.assertNotNull(tier);
            Assert.assertTrue("published slot must hold rows", tier.getSlot(tier.getPublishedIdx()).rowCount() > 0);
            Assert.assertFalse("no reader open -> slot unpinned", isPublishedSlotReaderPinned(tier));

            try (
                    RecordCursorFactory factory = select("SELECT * FROM lv");
                    PageFrameCursor cursor = unwrapLvFactory(factory).getPageFrameCursor(sqlExecutionContext, ORDER_ASC)
            ) {
                Assert.assertTrue("an aligned identity read must route through the tier's frame",
                        cursor instanceof LiveViewPageFrameCursor);
                Assert.assertTrue("a routed frame cursor must hold the slot pin", isPublishedSlotReaderPinned(tier));
            }
            Assert.assertFalse("closing the routed frame cursor releases the pin", isPublishedSlotReaderPinned(tier));

            // An interval filter is pushed into the scan. The frame path routes it lead-only
            // and cuts the slot's band by the same intervals, so it pins like any other
            // routed read.
            try (
                    RecordCursorFactory factory = select("SELECT * FROM lv WHERE ts >= '2026-05-12T00:00:00.000000Z'");
                    PageFrameCursor cursor = unwrapLvFactory(factory).getPageFrameCursor(sqlExecutionContext, ORDER_ASC)
            ) {
                Assert.assertTrue("an interval-filtered read must route",
                        cursor instanceof LiveViewPageFrameCursor);
                Assert.assertTrue("a routed interval frame read must hold the slot pin", isPublishedSlotReaderPinned(tier));
            }
            Assert.assertFalse("closing the interval frame read releases the pin", isPublishedSlotReaderPinned(tier));

            // A backward frame order cannot serve the SEAM cut - it takes the scan's
            // leading rows, which descending are the newest - but it routes lead-only
            // instead of falling back to disk, and so pins the slot like any other routed
            // read. The order is the consumer's ask, not the base's shape, so the same
            // factory answers it either way.
            try (
                    RecordCursorFactory factory = select("SELECT * FROM lv");
                    PageFrameCursor cursor = unwrapLvFactory(factory).getPageFrameCursor(sqlExecutionContext, ORDER_DESC)
            ) {
                Assert.assertTrue("a backward frame order must route lead-only",
                        cursor instanceof LiveViewPageFrameCursor);
                Assert.assertTrue("a routed backward frame cursor must hold the slot pin", isPublishedSlotReaderPinned(tier));
            }
            Assert.assertFalse("closing the backward frame cursor releases the pin", isPublishedSlotReaderPinned(tier));

            // A version-fence miss does not route either. Unlike the record path - which
            // keeps the pin so getCursor's staleness retry can still read the slot - the
            // frame path makes that retry decision before it returns, so nothing
            // downstream needs the pin and it releases like any other miss.
            LiveViewInMemoryBuffer slot = tier.getSlot(tier.getPublishedIdx());
            long seqTxn = slot.lvSeqTxn();
            slot.setLvSeqTxn(mismatch(seqTxn));
            try (
                    RecordCursorFactory factory = select("SELECT * FROM lv");
                    PageFrameCursor cursor = unwrapLvFactory(factory).getPageFrameCursor(sqlExecutionContext, ORDER_ASC)
            ) {
                Assert.assertFalse("a seqTxn mismatch must not route", cursor instanceof LiveViewPageFrameCursor);
                Assert.assertFalse("a fence-miss frame read must not hold the slot pin", isPublishedSlotReaderPinned(tier));
            } finally {
                slot.setLvSeqTxn(seqTxn);
            }
        });
    }

    @Test
    public void testTimeFrameReadPinLifetime() throws Exception {
        // getTimeFrameCursor's twin of the frame-path arm above. It routes over the same
        // LiveViewPageFrameCursor and so inherits the same pin, but through one more layer -
        // the TimeFrameCursorImpl it hands back owns the routed cursor, so it is that
        // cursor's close() that has to reach the tier. Nothing else drops the pin: the
        // factory keeps no reference to either.
        assertMemoryLeak(() -> {
            createIngestRefresh();
            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            LiveViewInMemoryTier tier = instance.getInMemoryTier();
            Assert.assertNotNull(tier);
            Assert.assertFalse("no reader open -> slot unpinned", isPublishedSlotReaderPinned(tier));

            try (
                    RecordCursorFactory factory = select("SELECT * FROM lv");
                    TimeFrameCursor cursor = unwrapLvFactory(factory).getTimeFrameCursor(sqlExecutionContext)
            ) {
                Assert.assertNotNull(cursor);
                Assert.assertTrue("a routed time-frame read must hold the slot pin", isPublishedSlotReaderPinned(tier));
            }
            Assert.assertFalse("closing the time-frame cursor releases the pin", isPublishedSlotReaderPinned(tier));

            // A version-fence miss does not route, and releases the pin inside the bind the
            // way the frame path does - the time-frame cursor above it never sees the slot.
            LiveViewInMemoryBuffer slot = tier.getSlot(tier.getPublishedIdx());
            long seqTxn = slot.lvSeqTxn();
            slot.setLvSeqTxn(mismatch(seqTxn));
            try (
                    RecordCursorFactory factory = select("SELECT * FROM lv");
                    TimeFrameCursor cursor = unwrapLvFactory(factory).getTimeFrameCursor(sqlExecutionContext)
            ) {
                Assert.assertNotNull(cursor);
                Assert.assertFalse("a fence-miss time-frame read must not hold the slot pin", isPublishedSlotReaderPinned(tier));
            } finally {
                slot.setLvSeqTxn(seqTxn);
            }
        });
    }

    @Test
    public void testTimeFrameReadFailurePathsReleaseTierPin() throws Exception {
        // The time-frame twin of testPageFrameReadFailurePathsReleaseTierPin. It carries one
        // failure window the other two paths do not: the routed frame cursor is already
        // bound - pin and all - when the TimeFrameCursorImpl above it is built, so a throw
        // there strands the slot unless that step hands it back itself.
        assertMemoryLeak(() -> {
            createIngestRefresh();
            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            LiveViewInMemoryTier tier = instance.getInMemoryTier();
            Assert.assertNotNull(tier);
            Assert.assertTrue("published slot must hold rows", tier.getSlot(tier.getPublishedIdx()).rowCount() > 0);

            try (RecordCursorFactory factory = select("SELECT * FROM lv")) {
                assertOpenFailsBeforePin(
                        () -> unwrapLvFactory(factory).getTimeFrameCursor(sqlExecutionContext)
                );
                Assert.assertFalse(
                        "a failure before the pin must leave the slot unpinned",
                        isPublishedSlotReaderPinned(tier)
                );
            }

            try (RecordCursorFactory factory = select("SELECT * FROM lv")) {
                assertOpenFailsWithPinHeld(
                        () -> unwrapLvFactory(factory).getTimeFrameCursor(sqlExecutionContext)
                );
                Assert.assertFalse(
                        "a failure while the slot is pinned must release the pin",
                        isPublishedSlotReaderPinned(tier)
                );
            }

            try (
                    RecordCursorFactory factory = select("SELECT * FROM lv");
                    TimeFrameCursor cursor = unwrapLvFactory(factory).getTimeFrameCursor(sqlExecutionContext)
            ) {
                Assert.assertNotNull("a read after the injected failures must still open", cursor);
                Assert.assertTrue(
                        "a read after the injected failures must still route",
                        isPublishedSlotReaderPinned(tier)
                );
            }
        });
    }

    @Test
    public void testTimeFrameReadOverAColdReaderTakesTheLazyPartitionWalk() throws Exception {
        // TimeFrameCursorImpl builds its disk side two ways, and the difference is invisible
        // to every other arm here. A partition the reader has ALREADY opened is enumerated
        // at build time and marked opened, so ensurePartitionOpened - the walk whose
        // frame-count check the lead's pseudo-partition has to keep bounded by where the
        // lead frames START rather than by the whole cache - never fires. A cold reader
        // takes the lazy branch and does fire it. Every other LV arm reads the view before
        // joining it, which opens the partition; dropping the readers is what leaves it
        // cold, and it is the only reason this arm exists next to
        // testAsOfJoinRhsSeesTheUnflushedLead.
        assertMemoryLeak(() -> {
            buildFlushedPlusLead(); // disk: ts 01..03 x=1..3; lead (RAM): ts 04,05 x=4,5
            execute("CREATE TABLE probe (ts TIMESTAMP, id INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO probe (ts, id) VALUES ('2026-05-12T00:00:06.000000Z', 1)");
            drainWalQueue();

            // Cold: the LV table's partition is unopened, so the frame model is pre-computed
            // from partition metadata and patched in per partition on first access.
            Assert.assertTrue(engine.releaseAllReaders());

            StringSink sink = new StringSink();
            printSql("SELECT p.ts, p.id, lv.x FROM probe p ASOF JOIN lv", sink);
            Assert.assertEquals(
                    """
                            ts\tid\tx
                            2026-05-12T00:00:06.000000Z\t1\t5
                            """,
                    sink.toString());
        });
    }

    @Test
    public void testHorizonJoinSlaveOverAnIntervalFilteredLiveViewSeesTheUnflushedLead() throws Exception {
        // The interval-filtered twin of testHorizonJoinSlaveSeesTheUnflushedLead, and the
        // horizon analogue of testWindowJoinSlaveOverAnIntervalFilteredLiveViewSeesTheUnflushedLead.
        // An interval filter on the slave selects ConcurrentTimeFrameState's eager walk
        // (buildFrameCacheEagerly enumerates every frame), a different route to the lead than
        // the lazy per-partition walk the plain arm takes - and the walk where routing an
        // interval-filtered read once crashed a join on an out-of-bounds partition index. This
        // arm proves the horizon consumer survives it, keeps the interval, and still sees the
        // lead.
        assertMemoryLeak(() -> {
            buildFlushedPlusLead(); // disk x = 1,2,3 (ts 01,02,03); un-flushed lead x = 4,5 (ts 04,05)
            execute("CREATE TABLE probe (ts TIMESTAMP, id INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO probe VALUES ('2026-05-12T00:00:03.000000Z', 1)");
            drainWalQueue();

            // Offsets -2..2 land the ASOF match at ts 01,02,03,04,05. The interval keeps ts
            // >= 02, so offset -2 (ts 01) finds nothing and reports null; the rest name both
            // what the interval admitted and which tier answered: offsets 1 and 2 are the
            // lead's x = 4, 5, which arrive here only through the eager walk's lead frames.
            assertQuery("SELECT h.offset / 1_000_000 AS sec_offs, sum(l.x) AS agg " +
                    "FROM probe t " +
                    "HORIZON JOIN (SELECT * FROM lv WHERE ts >= '2026-05-12T00:00:02.000000Z') l " +
                    "RANGE FROM -2s TO 2s STEP 1s AS h " +
                    "ORDER BY sec_offs")
                    .noLeakCheck()
                    .assertsPlanContaining("Horizon Join", "LiveView");

            StringSink sink = new StringSink();
            printSql("SELECT h.offset / 1_000_000 AS sec_offs, sum(l.x) AS agg " +
                    "FROM probe t " +
                    "HORIZON JOIN (SELECT * FROM lv WHERE ts >= '2026-05-12T00:00:02.000000Z') l " +
                    "RANGE FROM -2s TO 2s STEP 1s AS h " +
                    "ORDER BY sec_offs", sink);
            Assert.assertEquals(
                    """
                            sec_offs\tagg
                            -2\tnull
                            -1\t2
                            0\t3
                            1\t4
                            2\t5
                            """,
                    sink.toString());
        });
    }

    @Test
    public void testHorizonJoinSlaveSeesTheUnflushedLead() throws Exception {
        // The HORIZON JOIN analogue of testWindowJoinSlaveSeesTheUnflushedLead. A not-keyed
        // HORIZON JOIN slave takes the parallel path
        // (AsyncHorizonJoinNotKeyedRecordCursor), which asks the LV factory for page
        // frames, casts the result to TablePageFrameCursor, and drives it through
        // ConcurrentTimeFrameState - the same bridge the window join uses, but with the
        // horizon atom's own construct/seek/close of that state. The state used to build its
        // whole frame model from the LV table's per-partition row counts, missing the in-mem
        // slot; it now takes the lead from the cursor's lead-scoped walk under a
        // pseudo-partition of its own.
        assertMemoryLeak(() -> {
            buildFlushedPlusLead(); // disk x = 1,2,3 (ts 01,02,03); un-flushed lead x = 4,5 (ts 04,05)
            execute("CREATE TABLE probe (ts TIMESTAMP, id INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO probe VALUES ('2026-05-12T00:00:03.000000Z', 1)");
            drainWalQueue();

            final String horizonSql = "SELECT h.offset / 1_000_000 AS sec_offs, sum(lv.x) AS agg " +
                    "FROM probe t " +
                    "HORIZON JOIN lv " +
                    "RANGE FROM 0s TO 2s STEP 1s AS h " +
                    "ORDER BY sec_offs";

            // Pin the parallel horizon path over the LV, so this exercises the frame bridge
            // and ConcurrentTimeFrameState rather than the single-threaded time-frame path the
            // ASOF / LT arms cover.
            assertQuery(horizonSql).noLeakCheck().assertsPlanContaining("Async Horizon Join", "LiveView");

            // Offset 0 -> ASOF ts 03 -> disk x = 3. Offset 1 -> ASOF ts 04 -> lead x = 4.
            // Offset 2 -> ASOF ts 05 -> lead x = 5. So the per-offset sum names which tier
            // answered: 3,4,5 is every match once. 3,3,3 would mean the lead never arrived.
            StringSink sink = new StringSink();
            printSql(horizonSql, sink);
            Assert.assertEquals(
                    """
                            sec_offs\tagg
                            0\t3
                            1\t4
                            2\t5
                            """,
                    sink.toString());
        });
    }

    @Test
    public void testWindowJoinSlaveOverAnEvictedOverlapSeesEveryRowOnce() throws Exception {
        // The arm above proves the lead arrives; this one proves the OVERLAP does not arrive
        // twice, which the other fixture cannot ask. buildEvictedOverlapPlusLead is the only
        // one where leadStart, the slot's row count and the disk size are three different
        // numbers - the slot is a PROPER suffix of disk plus a lead - so a model that took
        // the slot's whole band would serve the overlap from both tiers and nothing else
        // would notice.
        assertMemoryLeak(() -> {
            buildEvictedOverlapPlusLead(); // disk x = 1..5; slot = overlap x = 4, 5 then lead x = 6, 7
            execute("CREATE TABLE probe (ts TIMESTAMP, id INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO probe VALUES (1700000005000000, 1)");
            drainWalQueue();

            // The probe's +/-10s window spans every LV row, so the sum is the whole view
            // exactly once: 1+2+3+4+5+6+7 = 28. 15 would mean the lead never arrived, and 37
            // that the overlap (x = 4, 5) came from the slot on top of disk's copy of it.
            StringSink sink = new StringSink();
            printSql("SELECT p.ts, sum(lv.x) AS agg FROM probe p " +
                    "WINDOW JOIN lv RANGE BETWEEN 10 seconds PRECEDING AND 10 seconds FOLLOWING " +
                    "EXCLUDE PREVAILING ORDER BY p.ts", sink);
            Assert.assertEquals("""
                    ts\tagg
                    2023-11-14T22:13:25.000000Z\t28
                    """, sink.toString());
        });
    }

    @Test
    public void testWindowJoinSlaveOverAnIntervalFilteredLiveViewSeesTheUnflushedLead() throws Exception {
        // The interval-filtered twin of testWindowJoinSlaveSeesTheUnflushedLead, and it is
        // not a variation - it reaches ConcurrentTimeFrameState through a DIFFERENT walk.
        // hasIntervalFilter() selects buildFrameCacheEagerly(), which enumerates every frame
        // the cursor has rather than pre-computing counts from partition metadata and
        // walking one partition at a time. So the lead's frames arrive there by a different
        // route (the eager walk skips them and addLeadFrames takes them back) than in the
        // lazy branch (which never sees them at all), and only this arm covers the first.
        // The walk is also where routing an interval-filtered read once crashed the join on
        // "Index 524287 out of bounds for length 16" - the slot frame's reserved partition
        // index landing in a model indexed by real ones.
        assertMemoryLeak(() -> {
            buildFlushedPlusLead(); // disk x = 1, 2, 3; un-flushed lead x = 4, 5
            execute("CREATE TABLE probe (ts TIMESTAMP, id INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO probe VALUES ('2026-05-12T00:00:03.000000Z', 1)");
            drainWalQueue();

            // The probe's +/-10s window spans every LV row; the interval keeps x >= 2. So
            // the sum names both what the interval admitted and which tiers answered: 14 is
            // disk's x = 2, 3 plus the lead's x = 4, 5. 5 would mean the lead never arrived,
            // 15 that the interval never reached it, and 20 that the slot's whole band came
            // through and served x = 2, 3 from both tiers.
            StringSink sink = new StringSink();
            printSql("SELECT p.ts, sum(l.x) agg FROM probe p " +
                    "WINDOW JOIN (SELECT * FROM lv WHERE ts >= '2026-05-12T00:00:02.000000Z') l " +
                    "RANGE BETWEEN 10 seconds PRECEDING AND 10 seconds FOLLOWING " +
                    "EXCLUDE PREVAILING ORDER BY p.ts", sink);
            Assert.assertEquals("""
                    ts\tagg
                    2026-05-12T00:00:03.000000Z\t14
                    """, sink.toString());
        });
    }

    @Test
    public void testWindowJoinSlaveSeesTheUnflushedLead() throws Exception {
        // A WINDOW JOIN slave asks its factory for page frames and casts the result to
        // TablePageFrameCursor, then drives it through ConcurrentTimeFrameState - which
        // builds its whole frame model from the table reader's per-partition row counts and
        // walks one partition at a time (toPartition). The in-mem slot is not a partition of
        // that table, so it used to stay out of that walk entirely and the join saw only the
        // applied prefix. This arm's verdict is inverted: the state now takes the lead from
        // the cursor's own lead-scoped walk, under a pseudo-partition of its own.
        //
        // The disk-only stance was not merely a limitation, it was masking a bug: the LV
        // factory's own `assert !inMemRoutable` fired here, because supportsTimeFrameCursor()
        // (which gates the parallel window join) is true for very nearly the same shapes
        // inMemRoutable is. Nothing covered it.
        assertMemoryLeak(() -> {
            buildFlushedPlusLead();
            execute("CREATE TABLE probe (ts TIMESTAMP, id INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO probe VALUES ('2026-05-12T00:00:03.000000Z', 1)");
            drainWalQueue();

            // The probe's +/-10s window spans every LV row, flushed (x=1,2,3) and un-flushed
            // lead (x=4,5) alike, so the sum names which tiers the slave read: 15 is every
            // row exactly once. 6 would mean the lead never arrived, and 21 that the slot's
            // whole band did - serving x = 1, 2, 3 from disk AND from the overlap.
            StringSink sink = new StringSink();
            printSql("SELECT p.ts, sum(lv.x) AS agg FROM probe p " +
                    "WINDOW JOIN lv RANGE BETWEEN 10 seconds PRECEDING AND 10 seconds FOLLOWING " +
                    "EXCLUDE PREVAILING ORDER BY p.ts", sink);
            Assert.assertEquals("""
                    ts\tagg
                    2026-05-12T00:00:03.000000Z\t15
                    """, sink.toString());
        });
    }

    @Test
    public void testReorderedSameTypeProjectionServesLeadFromRam() throws Exception {
        // C1 regression, re-pointed at the column mapping. The in-mem tier stores
        // the LV's output row in declared column order, and MergedRecord used to
        // index the buffer by OUTPUT position. A reordered projection over two
        // same-typed columns (SELECT ts, b, a FROM lv, with a and b both INT)
        // shares the buffer's column count and its per-position types, so a count +
        // type gate cannot tell the two apart and would serve a where b is
        // expected: the optimiser fuses the reorder into the page-frame scan as a
        // reordered column mapping ([0, 2, 1, 3]), leaving no SelectedRecord
        // wrapper to correct it. That is why the shape was fenced to disk-only.
        //
        // MergedRecord now resolves each output column to its tier column through
        // that same mapping, so the reorder both routes AND reads the right
        // column. Rows 3-4 are an un-flushed lead that exists nowhere but RAM, so a
        // mapping regression surfaces as swapped values on them rather than as a
        // silently disk-served read.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, a INT, b INT, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            setCurrentMicros(0L);
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s IN MEMORY 30m START FROM NOW AS " +
                    "SELECT ts, a, b, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base (ts, a, b) VALUES " +
                        "('2026-05-12T00:00:01.000000Z', 10, 20), " +
                        "('2026-05-12T00:00:02.000000Z', 11, 21)");
                drainWalQueue();
                drainJob(job); // clock 0: first tick flushes rows 1-2 to disk

                execute("INSERT INTO base (ts, a, b) VALUES " +
                        "('2026-05-12T00:00:03.000000Z', 12, 22), " +
                        "('2026-05-12T00:00:04.000000Z', 13, 23)");
                drainWalQueue();
                drainJob(job); // clock still 0: refresh as the un-flushed lead, no flush
            }

            // Control: the in-declared-order read routes and leads disk.
            InnerRead ordered = readInner("SELECT ts, a, b, rn FROM lv");
            Assert.assertTrue("in-declared-order read must route through the tier", ordered.routingEligible);
            Assert.assertEquals("two un-flushed lead rows served from RAM", 2, ordered.leadRowsServed);

            InnerRead reordered = readInner("SELECT ts, b, a, rn FROM lv");
            Assert.assertTrue("reordered same-type projection must route through the tier", reordered.routingEligible);
            Assert.assertEquals("two un-flushed lead rows served from RAM", 2, reordered.leadRowsServed);

            // Differential oracle plus an explicit expectation: b then a, on the
            // disk-backed overlap (rn 1-2) and the RAM-only lead (rn 3-4) alike.
            assertLvMatchesOracle("SELECT ts, b, a, rn FROM lv",
                    "SELECT ts, b, a, rn FROM (SELECT ts, a, b, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base)");
            StringSink sink = new StringSink();
            printSql("SELECT ts, b, a, rn FROM lv", sink);
            Assert.assertEquals("""
                    ts\tb\ta\trn
                    2026-05-12T00:00:01.000000Z\t20\t10\t1
                    2026-05-12T00:00:02.000000Z\t21\t11\t2
                    2026-05-12T00:00:03.000000Z\t22\t12\t3
                    2026-05-12T00:00:04.000000Z\t23\t13\t4
                    """, sink.toString());
        });
    }

    @Test
    public void testPrunedProjectionServesLeadFromRam() throws Exception {
        // A projection that keeps the designated timestamp but prunes other columns
        // (SELECT ts, g FROM lv over an lv of ts, x, g, rn) is the ordinary shape a
        // user writes, and it used to be permanently blind to the un-flushed lead:
        // the routing gate demanded every output column, in declared order. The tier
        // stores the full output row, so the pruned read is just a subset of what the
        // slot already holds - each output column resolves to its tier column through
        // the scan's column mapping ([0, 2] here).
        assertMemoryLeak(() -> {
            buildMixedFlushedPlusLead();

            // The pruned read leads disk: rows 4-5 exist only in RAM. The projection
            // shifts g from tier column 2 to output column 1, so a record that indexed
            // the buffer by output position would read x's int as g's symbol id.
            InnerRead pruned = readInner("SELECT ts, g FROM lv");
            Assert.assertTrue("pruned projection must route through the tier", pruned.routingEligible);
            Assert.assertEquals("all rows served from the tier", 5, pruned.inMemRowsServed);
            Assert.assertEquals("two un-flushed lead rows served from RAM", 2, pruned.leadRowsServed);
            assertLvMatchesOracle("SELECT ts, g FROM lv",
                    "SELECT ts, g FROM (SELECT ts, x, g, count(*) OVER (PARTITION BY pg ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base)");

            // Pruning around a fixed-width column routes the same way.
            InnerRead prunedInt = readInner("SELECT ts, rn FROM lv");
            Assert.assertTrue("pruned fixed-width projection must route", prunedInt.routingEligible);
            Assert.assertEquals("two un-flushed lead rows served from RAM", 2, prunedInt.leadRowsServed);
            assertLvMatchesOracle("SELECT ts, rn FROM lv",
                    "SELECT ts, rn FROM (SELECT ts, x, g, count(*) OVER (PARTITION BY pg ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base)");

            // Pruned AND reordered, with the timestamp no longer first.
            InnerRead reordered = readInner("SELECT g, ts FROM lv");
            Assert.assertTrue("pruned + reordered projection must route", reordered.routingEligible);
            Assert.assertEquals("two un-flushed lead rows served from RAM", 2, reordered.leadRowsServed);
            assertLvMatchesOracle("SELECT g, ts FROM lv",
                    "SELECT g, ts FROM (SELECT ts, x, g, count(*) OVER (PARTITION BY pg ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base)");

            // Explicit expectation on the symbol values: 'cc' (rn=4) is a lead-only
            // symbol that lives solely in the tier's cache, so the overlay must
            // resolve it through the TIER column (2), not the output column (1).
            StringSink sink = new StringSink();
            printSql("SELECT ts, g FROM lv", sink);
            Assert.assertEquals("""
                    ts\tg
                    2026-05-12T00:00:01.000000Z\taa
                    2026-05-12T00:00:02.000000Z\tbb
                    2026-05-12T00:00:03.000000Z\taa
                    2026-05-12T00:00:04.000000Z\tcc
                    2026-05-12T00:00:05.000000Z\tbb
                    """, sink.toString());
        });
    }

    @Test
    public void testPrunedSymbolProjectionFiltersOnLeadOnlyValue() throws Exception {
        // The symbol overlay and the tier's symbol cache both key off the TIER
        // column, while the disk symbol table is fetched by OUTPUT column - the two
        // diverge the moment a projection prunes a column ahead of the SYMBOL. This
        // drives the raw-int-key path (WHERE / GROUP BY resolve a value to a key via
        // getSymbolTable.keyOf, rather than reading each record's string), which is
        // where a mis-keyed overlay does not merely return a wrong string but silently
        // matches nothing: 'cc' is a lead-only symbol whose id exists in no disk
        // symbol table, so only the overlay's cache band can resolve it.
        assertMemoryLeak(() -> {
            buildMixedFlushedPlusLead();

            // g sits at tier column 2, output column 1.
            InnerRead pruned = readInner("SELECT ts, g FROM lv");
            Assert.assertTrue("pruned projection must route through the tier", pruned.routingEligible);
            Assert.assertEquals("two un-flushed lead rows served from RAM", 2, pruned.leadRowsServed);

            // A lead-only symbol: the row exists only in RAM and its id only in the cache.
            assertLvMatchesOracle("SELECT ts, g FROM lv WHERE g = 'cc'",
                    "SELECT ts, g FROM (SELECT ts, x, g, count(*) OVER (PARTITION BY pg ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base) WHERE g = 'cc'");
            StringSink cc = new StringSink();
            printSql("SELECT ts, g FROM lv WHERE g = 'cc'", cc);
            Assert.assertEquals("""
                    ts\tg
                    2026-05-12T00:00:04.000000Z\tcc
                    """, cc.toString());

            // A committed symbol that re-occurs in the lead: one overlap row from disk
            // (rn=2) and one RAM-only lead row (rn=5), both under the same committed id.
            StringSink bb = new StringSink();
            printSql("SELECT ts, g FROM lv WHERE g = 'bb'", bb);
            Assert.assertEquals("""
                    ts\tg
                    2026-05-12T00:00:02.000000Z\tbb
                    2026-05-12T00:00:05.000000Z\tbb
                    """, bb.toString());

            // A symbol the lead never carries returns its overlap rows and nothing else.
            StringSink aa = new StringSink();
            printSql("SELECT ts, g FROM lv WHERE g = 'aa'", aa);
            Assert.assertEquals("""
                    ts\tg
                    2026-05-12T00:00:01.000000Z\taa
                    2026-05-12T00:00:03.000000Z\taa
                    """, aa.toString());

            // A value absent from both bands must not match a neighbouring column's
            // int read as a symbol id.
            StringSink none = new StringSink();
            printSql("SELECT ts, g FROM lv WHERE g = 'zz'", none);
            Assert.assertEquals("""
                    ts\tg
                    """, none.toString());
        });
    }

    @Test
    public void testInMemRowIdRoundTrip() throws Exception {
        assertMemoryLeak(() -> {
            createSeamSplitLv();
            try (RecordCursorFactory factory = select("SELECT * FROM lv")) {
                LiveViewRecordCursorFactory lvf = unwrapLvFactory(factory);
                try (LiveViewRecordCursor cursor = (LiveViewRecordCursor) lvf.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue("seam-split read must be Mode B", cursor.isRoutingEligible());
                    RecordMetadata md = lvf.getMetadata();
                    Record record = cursor.getRecord();

                    // Forward pass: capture each row's id and printed content.
                    // Both tiers' ids are frame-encoded: disk rows (below the seam)
                    // carry the base scan's own frame indices, in-mem rows (at/above
                    // the seam) carry the reserved slot frame index. Every id must be
                    // non-negative - a light ASOF / LT JOIN treats Long.MIN_VALUE as "no
                    // slave row", so an in-mem id colliding with it drops the match
                    // (see testAsOfJoinLinearRhsMatchesFirstTierRow). Disk ids start at
                    // 0 (frame 0, row 0), so 0 itself is ordinary.
                    LongList rowIds = new LongList();
                    ObjList<String> forwardRows = new ObjList<>();
                    int diskRowIds = 0;
                    int inMemRowIds = 0;
                    while (cursor.hasNext()) {
                        long rowId = record.getRowId();
                        Assert.assertTrue("rowId must be non-negative, was " + rowId, rowId >= 0);
                        if (Rows.toPartitionIndex(rowId) == Rows.MAX_SAFE_PARTITION_INDEX) {
                            inMemRowIds++;
                        } else {
                            diskRowIds++;
                        }
                        rowIds.add(rowId);
                        StringSink rowSink = new StringSink();
                        TestUtils.println(record, md, rowSink);
                        forwardRows.add(rowSink.toString());
                    }
                    Assert.assertTrue("expected disk-below-seam rows", diskRowIds > 0);
                    Assert.assertTrue("expected in-mem rows", inMemRowIds > 0);

                    // Random-access each captured id via recordB; the round-trip
                    // must reproduce the forward row exactly for both tiers.
                    Record recordB = cursor.getRecordB();
                    for (int i = 0, n = rowIds.size(); i < n; i++) {
                        cursor.recordAt(recordB, rowIds.getQuick(i));
                        StringSink rowSink = new StringSink();
                        TestUtils.println(recordB, md, rowSink);
                        Assert.assertEquals("rowId round-trip mismatch at row " + i, forwardRows.get(i), rowSink.toString());
                    }
                }
            }
        });
    }

    @Test
    public void testInMemVarSizeRecordsAreIndependent() throws Exception {
        // recordA and recordB must be independent consumers: a var-size value read
        // from recordA has to survive positioning recordB elsewhere. The disk read
        // path honours this because recordA and recordB delegate to two separate
        // disk records, each with its own column flyweights. The in-mem tier,
        // however, routes BOTH records' getStrA/getVarcharA to the same per-column
        // buffer flyweight (the data/aux column's csviewA / utf8SplitViewA), keyed
        // on the getter name rather than the record, so recordB's read re-points and
        // clobbers recordA's still-live value. This is a single-thread, deterministic
        // proof of the aliasing that also lets two concurrent reader cursors tear
        // each other's var-size reads (they share the one pinned slot's flyweights).
        assertMemoryLeak(() -> {
            createVarSizeSeamSplitLv();
            try (RecordCursorFactory factory = select("SELECT * FROM lv")) {
                LiveViewRecordCursorFactory lvf = unwrapLvFactory(factory);
                try (LiveViewRecordCursor cursor = (LiveViewRecordCursor) lvf.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue("view must serve the in-mem tier (Mode B)", cursor.isRoutingEligible());
                    Record recordA = cursor.getRecord();

                    // Forward pass: collect the in-mem row ids (they carry the reserved
                    // slot frame index) and a
                    // stable copy of each in-mem row's var-size values.
                    LongList inMemIds = new LongList();
                    ObjList<String> expectedStr = new ObjList<>();
                    ObjList<String> expectedVarchar = new ObjList<>();
                    while (cursor.hasNext()) {
                        long rowId = recordA.getRowId();
                        if (Rows.toPartitionIndex(rowId) == Rows.MAX_SAFE_PARTITION_INDEX) { // in-mem row
                            inMemIds.add(rowId);
                            expectedStr.add(recordA.getStrA(1).toString());
                            Utf8Sequence vc = recordA.getVarcharA(2);
                            expectedVarchar.add(vc == null ? null : vc.toString());
                        }
                    }
                    Assert.assertTrue(
                            "need at least two in-mem rows for the aliasing check",
                            inMemIds.size() >= 2
                    );
                    // Without distinct values the clobber assertions below pass even
                    // when the flyweights DO alias, because recordB's read would
                    // re-point them at an identical value. The SYMBOL siblings pin
                    // this the same way.
                    Assert.assertNotEquals(
                            "need two in-mem rows with distinct STRINGs, or the aliasing check is vacuous",
                            expectedStr.get(0), expectedStr.get(1)
                    );
                    Assert.assertNotEquals(
                            "need two in-mem rows with distinct VARCHARs, or the aliasing check is vacuous",
                            expectedVarchar.get(0), expectedVarchar.get(1)
                    );

                    Record recordB = cursor.getRecordB();

                    // Position recordA at the first in-mem row and read its values.
                    cursor.recordAt(recordA, inMemIds.getQuick(0));
                    CharSequence strA = recordA.getStrA(1);
                    Utf8Sequence vcharA = recordA.getVarcharA(2);
                    Assert.assertEquals(expectedStr.get(0), strA.toString());
                    Assert.assertEquals(expectedVarchar.get(0), vcharA.toString());

                    // Position recordB at a different in-mem row and read its values.
                    // If the flyweights alias, this re-points the very objects strA /
                    // vcharA still reference.
                    cursor.recordAt(recordB, inMemIds.getQuick(1));
                    CharSequence strB = recordB.getStrA(1);
                    Utf8Sequence vcharB = recordB.getVarcharA(2);
                    Assert.assertEquals(expectedStr.get(1), strB.toString());
                    Assert.assertEquals(expectedVarchar.get(1), vcharB.toString());

                    // recordA's values must be unchanged by recordB's reads.
                    Assert.assertEquals(
                            "recordA STRING clobbered by recordB read (in-mem flyweight aliasing)",
                            expectedStr.get(0), strA.toString()
                    );
                    Assert.assertEquals(
                            "recordA VARCHAR clobbered by recordB read (in-mem flyweight aliasing)",
                            expectedVarchar.get(0), vcharA.toString()
                    );
                }
            }
        });
    }

    @Test
    public void testInMemSymbolGetSymBIndependentOfGetSymA() throws Exception {
        // getSymB must resolve through the symbol table's B-flyweight, not the A one.
        // A consumer that holds getSymA of one in-mem row and getSymB of another (a
        // self ASOF/LT-join RHS, an A/B comparator) reads both from the ONE overlay
        // this cursor exposes via getSymbolTable(col). With a non-cached SYMBOL column
        // the overlay's disk base returns two distinct reused flyweights for
        // valueOf/valueBOf; routing getSymB through valueOf (the bug) would re-point
        // the very flyweight getSymA still references, so the second read clobbers the
        // first. This is the SYMBOL analogue of testInMemVarSizeRecordsAreIndependent.
        assertMemoryLeak(() -> {
            createSymbolSeamSplitLvNoCache();
            try (RecordCursorFactory factory = select("SELECT * FROM lv")) {
                LiveViewRecordCursorFactory lvf = unwrapLvFactory(factory);
                try (LiveViewRecordCursor cursor = (LiveViewRecordCursor) lvf.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue("view must serve the in-mem tier (Mode B)", cursor.isRoutingEligible());
                    Record recordA = cursor.getRecord();

                    // Forward pass: collect the in-mem row ids (they carry the reserved
                    // slot frame index) and a
                    // stable copy of each in-mem row's symbol value. The slot rows are
                    // flushed (overlap), so the symbol resolves via the disk base.
                    LongList inMemIds = new LongList();
                    ObjList<String> expectedSym = new ObjList<>();
                    while (cursor.hasNext()) {
                        long rowId = recordA.getRowId();
                        if (Rows.toPartitionIndex(rowId) == Rows.MAX_SAFE_PARTITION_INDEX) { // in-mem row
                            inMemIds.add(rowId);
                            CharSequence sym = recordA.getSymA(1);
                            expectedSym.add(sym == null ? null : sym.toString());
                        }
                    }
                    Assert.assertTrue(
                            "need at least two in-mem rows with distinct symbols",
                            inMemIds.size() >= 2
                    );
                    Assert.assertNotEquals(
                            "the two probed in-mem symbols must differ",
                            expectedSym.get(0), expectedSym.get(1)
                    );

                    Record recordB = cursor.getRecordB();

                    // recordA reads the first in-mem row's symbol via getSymA.
                    cursor.recordAt(recordA, inMemIds.getQuick(0));
                    CharSequence symA = recordA.getSymA(1);
                    Assert.assertEquals(expectedSym.get(0), symA.toString());

                    // recordB reads a different in-mem row's symbol via getSymB. If
                    // getSymB aliased the A-flyweight, this re-points the object symA
                    // still references.
                    cursor.recordAt(recordB, inMemIds.getQuick(1));
                    CharSequence symB = recordB.getSymB(1);
                    Assert.assertEquals(expectedSym.get(1), symB.toString());

                    // symA must be unchanged by recordB's getSymB read.
                    Assert.assertEquals(
                            "recordA SYMBOL clobbered by recordB getSymB (A/B flyweight aliasing)",
                            expectedSym.get(0), symA.toString()
                    );
                }
            }
        });
    }

    @Test
    public void testInMemSymbolGetSymAIndependentAcrossRecords() throws Exception {
        // recordA and recordB are independent random-access consumers, so a
        // getSymA read off recordA must survive a getSymA read off recordB. The disk
        // path honours this (each record clones its own symbol table). Routing both
        // through the ONE cursor-level overlay shares its single valueOf flyweight -
        // a reused DirectString with a NOCACHE column - so recordB's getSymA re-points
        // the object recordA's getSymA still holds. Cross-record analogue of
        // testInMemSymbolGetSymBIndependentOfGetSymA (which only covers within-cursor A/B).
        assertMemoryLeak(() -> {
            createSymbolSeamSplitLvNoCache();
            try (RecordCursorFactory factory = select("SELECT * FROM lv")) {
                LiveViewRecordCursorFactory lvf = unwrapLvFactory(factory);
                try (LiveViewRecordCursor cursor = (LiveViewRecordCursor) lvf.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue("view must serve the in-mem tier (Mode B)", cursor.isRoutingEligible());
                    Record recordA = cursor.getRecord();

                    LongList inMemIds = new LongList();
                    ObjList<String> expectedSym = new ObjList<>();
                    while (cursor.hasNext()) {
                        long rowId = recordA.getRowId();
                        if (Rows.toPartitionIndex(rowId) == Rows.MAX_SAFE_PARTITION_INDEX) { // in-mem row
                            inMemIds.add(rowId);
                            CharSequence sym = recordA.getSymA(1);
                            expectedSym.add(sym == null ? null : sym.toString());
                        }
                    }
                    Assert.assertTrue(
                            "need at least two in-mem rows with distinct symbols",
                            inMemIds.size() >= 2
                    );
                    Assert.assertNotEquals(
                            "the two probed in-mem symbols must differ",
                            expectedSym.get(0), expectedSym.get(1)
                    );

                    Record recordB = cursor.getRecordB();

                    // recordA reads the first in-mem row's symbol via getSymA.
                    cursor.recordAt(recordA, inMemIds.getQuick(0));
                    CharSequence symA = recordA.getSymA(1);
                    Assert.assertEquals(expectedSym.get(0), symA.toString());

                    // recordB reads a DIFFERENT in-mem row's symbol via getSymA (the same
                    // accessor). If the two records shared one overlay, this re-points the
                    // object symA still references.
                    cursor.recordAt(recordB, inMemIds.getQuick(1));
                    CharSequence symB = recordB.getSymA(1);
                    Assert.assertEquals(expectedSym.get(1), symB.toString());

                    // symA must be unchanged by recordB's getSymA read.
                    Assert.assertEquals(
                            "recordA SYMBOL clobbered by recordB getSymA (shared overlay aliasing)",
                            expectedSym.get(0), symA.toString()
                    );
                }
            }
        });
    }

    @Test
    public void testBackwardScanRoutesLeadOnlyNotSeam() throws Exception {
        assertMemoryLeak(() -> {
            createSeamSplitLv();
            // ORDER BY ts DESC pushes a backward scan into the base. The seam split assumes
            // ascending ts, so taking it here would drop the disk rows below the seam - the
            // cursor must fall back to lead-only descending instead, which serves the
            // reversed lead and then the whole disk scan and so needs no ordering
            // assumption of its own.
            try (
                    RecordCursorFactory factory = select("SELECT * FROM lv ORDER BY ts DESC");
                    LiveViewRecordCursor cursor = openLvCursor(factory)
            ) {
                Assert.assertEquals("backward scan must route lead-only descending",
                        LiveViewRecordCursor.ROUTING_LEAD_ONLY_DESC, cursor.routingMode());
            }
        });
    }

    @Test
    public void testBackwardScanServesLeadFromRam() throws Exception {
        // SELECT * FROM lv ORDER BY ts DESC was permanently blind to the un-flushed lead:
        // the seam split assumes an ascending disk scan, and a backward scan therefore
        // fenced the read disk-only for good. Lead-only needs no ordering assumption - it
        // serves the reversed lead and then the whole disk scan - so the read now leads
        // disk while still coming back in descending order.
        assertMemoryLeak(() -> {
            buildFlushedPlusLead(); // disk: ts 01/1, 02/2, 03/3; un-flushed lead: ts 04/4, 05/5

            InnerRead desc = readInner("SELECT * FROM lv ORDER BY ts DESC");
            Assert.assertEquals("backward scan must route lead-only descending",
                    LiveViewRecordCursor.ROUTING_LEAD_ONLY_DESC, desc.routingMode);
            // Lead-only serves the lead band ALONE - the overlap stays on disk, which is
            // the hot-tail skip this mode gives up. Both counters therefore agree, unlike
            // under the seam where inMemRowsServed also counts the overlap.
            Assert.assertEquals("only the lead band comes from RAM", 2, desc.inMemRowsServed);
            Assert.assertEquals("two un-flushed lead rows served from RAM", 2, desc.leadRowsServed);
            // The rows themselves, in full: the lead's 5 and 4 lead the disk scan's 3-2-1,
            // and nothing is duplicated across the boundary.
            Assert.assertEquals("""
                    ts\tx\trn
                    2026-05-12T00:00:05.000000Z\t5\t5
                    2026-05-12T00:00:04.000000Z\t4\t4
                    2026-05-12T00:00:03.000000Z\t3\t3
                    2026-05-12T00:00:02.000000Z\t2\t2
                    2026-05-12T00:00:01.000000Z\t1\t1
                    """, desc.output);
            // The oracle projects the pass-through columns only. rn cannot appear in a
            // recompute that sorts differently: the optimiser pushes the ORDER BY under the
            // window, so row_number() OVER () numbers the DESCENDING rows and hands back
            // 1..5 top-down - a different view from the one the refresh worker materialised
            // in arrival order. The full-row assertion above is what pins rn here.
            assertLvMatchesOracle("SELECT ts, x FROM lv ORDER BY ts DESC",
                    "SELECT ts, x FROM base ORDER BY ts DESC");
        });
    }

    @Test
    public void testTimestampPrunedProjectionServesLeadFromRam() throws Exception {
        // The mirror shape: a projection that prunes the designated timestamp leaves the
        // seam nothing to cut on, and was disk-only for good. Lead-only never reads a
        // timestamp, so it routes.
        assertMemoryLeak(() -> {
            buildFlushedPlusLead();

            InnerRead pruned = readInner("SELECT rn FROM lv");
            Assert.assertEquals("timestamp-pruned projection must route lead-only",
                    LiveViewRecordCursor.ROUTING_LEAD_ONLY_FWD, pruned.routingMode);
            Assert.assertEquals("only the lead band comes from RAM", 2, pruned.inMemRowsServed);
            Assert.assertEquals("two un-flushed lead rows served from RAM", 2, pruned.leadRowsServed);
            // Disk in full FIRST, then the lead appended - the opposite band order to the
            // descending arm above.
            Assert.assertEquals("""
                    rn
                    1
                    2
                    3
                    4
                    5
                    """, pruned.output);
            assertLvMatchesOracle("SELECT rn FROM lv",
                    "SELECT rn FROM (SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base)");
        });
    }

    @Test
    public void testTimestampPrunedAggregateSeesLeadThroughPageFrames() throws Exception {
        // SELECT max(rn) FROM lv never reaches LiveViewRecordCursor at all: the aggregate
        // plans as an Async Group By, which takes the page-frame path. So the record
        // cursor's lead-only mode cannot fix this shape - what does is that the frame
        // path's seam cut is taken by ROW COUNT (base.size() - leadStart) and never reads
        // a timestamp, so pruning the designated timestamp was never a reason to fence it
        // disk-only. It returned max=3 (the applied prefix) while the lead held 4 and 5.
        assertMemoryLeak(() -> {
            buildFlushedPlusLead();

            assertLvMatchesOracle("SELECT max(rn) FROM lv",
                    "SELECT max(rn) FROM (SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base)");
            assertLvMatchesOracle("SELECT sum(x) FROM lv",
                    "SELECT sum(x) FROM (SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base)");
            assertLvMatchesOracle("SELECT count() FROM lv",
                    "SELECT count() FROM (SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base)");
            // Pin the values outright: an oracle that silently went disk-only on BOTH sides
            // would still match. The lead's rows are 4 and 5, so every one of these differs
            // from its applied-prefix answer (3, 6 and 3).
            StringSink sink = new StringSink();
            printSql("SELECT max(rn), sum(x), count() FROM lv", sink);
            Assert.assertEquals("""
                    max\tsum\tcount
                    5\t15\t5
                    """, sink.toString());
        });
    }

    @Test
    public void testEvictedOverlapPlusLeadFixtureGeometry() throws Exception {
        // Pins the fixture the band-arithmetic arms rest on. Its whole value is that
        // leadStart, disk size and slot rowCount are three DIFFERENT numbers; if a refresh
        // or eviction change collapsed any two, those arms would keep passing while the
        // modes they distinguish became indistinguishable. Fail here instead.
        assertMemoryLeak(() -> {
            buildEvictedOverlapPlusLead();
            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            LiveViewInMemoryTier tier = instance.getInMemoryTier();
            Assert.assertNotNull(tier);
            LiveViewInMemoryBuffer slot = tier.getSlot(tier.getPublishedIdx());
            Assert.assertEquals("slot holds 2 overlap + 2 lead rows", 4, slot.rowCount());
            Assert.assertEquals("2 of the slot's rows are the un-flushed lead", 2, slot.leadRowCount());
            final long leadStart = slot.rowCount() - slot.leadRowCount();
            Assert.assertEquals("the overlap band is 2 rows", 2, leadStart);

            try (TableReader reader = getReader("lv")) {
                Assert.assertEquals("disk holds the 5 applied rows", 5, reader.size());
                Assert.assertTrue("the overlap must be a PROPER suffix of disk, else the seam's "
                        + "disk band and lead-only's collapse into each other", leadStart < reader.size());
            }
            // The read itself: 5 applied rows plus the 2-row lead, each row once.
            assertLvQuery("SELECT x FROM lv", """
                    x
                    1
                    2
                    3
                    4
                    5
                    6
                    7
                    """);
        });
    }

    @Test
    public void testLeadNullSymbolEqualityAcrossOverlayColumns() throws Exception {
        // A SYMBOL value is NULL only in the un-flushed lead; the committed disk symbol
        // table has never seen a NULL. This test pins interpreted equality semantics across
        // two overlay columns: EqSymFunctionFactory compares their translated int keys, so
        // VALUE_IS_NULL must equal VALUE_IS_NULL and must not compare unequal. It does not
        // consume StaticSymbolTable.containsNullValue(); the keyed linear ASOF test below
        // separately covers that NULL-domain flag through SymbolToSymbolJoinKeyMapping.
        // Disable JIT to keep the interpreted equality path covered as its own behavior.
        node1.setProperty(PropertyKey.CAIRO_SQL_JIT_MODE, SqlJitMode.toString(SqlJitMode.JIT_MODE_DISABLED));
        assertMemoryLeak(() -> {
            buildTwoSymbolFlushedPlusNullLead();

            // The plain read routes through the tier and serves the 2-row lead, so a
            // filter failure below is the comparator's NULL handling, not lost routing.
            InnerRead plain = readInner("SELECT ts, g, h FROM lv");
            Assert.assertTrue("read must route through the tier", plain.routingEligible);
            Assert.assertEquals("two un-flushed lead rows served from RAM", 2, plain.leadRowsServed);
            assertLvMatchesOracle("SELECT ts, g, h FROM lv", "SELECT ts, g, h FROM base");

            // g = h: only the RAM-only (NULL,NULL) lead row matches; every disk row and
            // the non-NULL lead row have g != h. The oracle reads the fully-applied base,
            // whose committed symbol table DOES contain the NULL, so it is the reference.
            assertLvMatchesOracle("SELECT ts FROM lv WHERE g = h", "SELECT ts FROM base WHERE g = h");
            assertLvQuery("SELECT ts FROM lv WHERE g = h", """
                    ts
                    2026-05-12T00:00:04.000000Z
                    """);

            // g != h: the (NULL,NULL) row must be excluded (NULL != NULL is false).
            assertLvMatchesOracle("SELECT ts FROM lv WHERE g != h", "SELECT ts FROM base WHERE g != h");
            assertLvQuery("SELECT ts FROM lv WHERE g != h",
                    """
                            ts
                            2026-05-12T00:00:01.000000Z
                            2026-05-12T00:00:02.000000Z
                            2026-05-12T00:00:03.000000Z
                            2026-05-12T00:00:05.000000Z
                            """);
        });
    }

    @Test
    public void testLeadOnlySkipRowsLandsInEveryBand() throws Exception {
        // skipRows() splits the skip across the two bands a mode serves, and lead-only
        // reverses the split the seam uses: the seam's disk band is diskSize - leadStart
        // (its overlap is served from the slot), while lead-only forward serves the WHOLE
        // disk scan first and lead-only DESCENDING serves the lead FIRST and disk after.
        // Three different band orders, so an offset must be checked against each - a skip
        // that used the seam's arithmetic here would land on the wrong row rather than
        // fail loudly.
        //
        // size() needs no such split and is asserted through these too: it is
        // diskSize + leadRowCount for every mode (the seam serves diskSize - leadStart disk
        // rows plus the whole slot; lead-only serves every disk row plus the lead), and the
        // LIMIT rewrite turns a negative limit into an offset off that value.
        assertMemoryLeak(() -> {
            // disk: x = 1..5; slot: x = 4, 5 (overlap) then 6, 7 (lead). leadStart = 2,
            // diskSize = 5, slot rowCount = 4 - three distinct numbers, so each mode's
            // band boundary falls in a different place and a skip that used another mode's
            // arithmetic lands on the wrong row.
            buildEvictedOverlapPlusLead();

            // Lead-only forward (timestamp pruned): the whole disk scan, then the lead.
            // Offsets landing inside the disk band, exactly on the band boundary (5), inside
            // the lead, and past the end.
            assertLvQuery("SELECT rn FROM lv", """
                    rn
                    1
                    2
                    3
                    4
                    5
                    6
                    7
                    """);
            assertLvQuery("SELECT rn FROM lv LIMIT 2,4", """
                    rn
                    3
                    4
                    """);
            assertLvQuery("SELECT rn FROM lv LIMIT 4,6", """
                    rn
                    5
                    6
                    """);
            assertLvQuery("SELECT rn FROM lv LIMIT 5,7", """
                    rn
                    6
                    7
                    """);
            assertLvQuery("SELECT rn FROM lv LIMIT 6,7", """
                    rn
                    7
                    """);
            assertLvQuery("SELECT rn FROM lv LIMIT 7,9", """
                    rn
                    """);
            // A negative limit is an offset from the END, so it reads size() first - the
            // one place the mode-independent diskSize + leadRowCount sum has to be right.
            assertLvQuery("SELECT rn FROM lv LIMIT -2", """
                    rn
                    6
                    7
                    """);
            assertLvQuery("SELECT rn FROM lv LIMIT -9", """
                    rn
                    1
                    2
                    3
                    4
                    5
                    6
                    7
                    """);

            // Lead-only descending walks the same two bands in the OPPOSITE order, so an
            // offset of 2 lands on the first disk row rather than inside the lead.
            assertLvQuery("SELECT x FROM lv ORDER BY ts DESC", """
                    x
                    7
                    6
                    5
                    4
                    3
                    2
                    1
                    """);
            assertLvQuery("SELECT x FROM lv ORDER BY ts DESC LIMIT 2", """
                    x
                    7
                    6
                    """);
            assertLvQuery("SELECT x FROM lv ORDER BY ts DESC LIMIT 1,3", """
                    x
                    6
                    5
                    """);
            assertLvQuery("SELECT x FROM lv ORDER BY ts DESC LIMIT 2,5", """
                    x
                    5
                    4
                    3
                    """);
            assertLvQuery("SELECT x FROM lv ORDER BY ts DESC LIMIT 7,9", """
                    x
                    """);
            assertLvQuery("SELECT x FROM lv ORDER BY ts DESC LIMIT -2", """
                    x
                    2
                    1
                    """);

            // The seam's own split still holds, as the control: it cuts disk at
            // diskSize - leadStart = 3 and serves the whole slot after it, so the same
            // offsets reach the same rows through entirely different arithmetic.
            Assert.assertEquals("a timestamp-bearing forward read must still seam",
                    LiveViewRecordCursor.ROUTING_SEAM, readInner("SELECT ts, x FROM lv").routingMode);
            assertLvQuery("SELECT x FROM lv LIMIT 2,4", """
                    x
                    3
                    4
                    """);
            assertLvQuery("SELECT x FROM lv LIMIT 4,6", """
                    x
                    5
                    6
                    """);
            assertLvQuery("SELECT x FROM lv LIMIT -2", """
                    x
                    6
                    7
                    """);

            // The rows above cannot pin WHICH band the skip landed in: the fence makes the
            // slot's overlap hold the same values as disk, so a skip that walks into the
            // overlap instead of stopping at the lead prints identical output. Drive the
            // cursor's own skipRows and assert the tier counters, which do separate them.
            //
            // Lead-only forward serves 5 disk rows then 2 lead rows, so a skip of 4 must
            // leave one DISK row (x=5) plus the lead - one row from disk, two from RAM. A
            // skip using the seam's disk band (diskSize - leadStart = 3) would exhaust disk
            // and serve slot rows 1..3 instead: the same x values 5, 6, 7, but 3 rows from
            // RAM rather than 2.
            InnerRead fwd = readInnerAfterSkip("SELECT rn FROM lv", 4);
            Assert.assertEquals(LiveViewRecordCursor.ROUTING_LEAD_ONLY_FWD, fwd.routingMode);
            Assert.assertEquals("""
                    rn
                    5
                    6
                    7
                    """, fwd.output);
            Assert.assertEquals("the skip must stop inside the DISK band, so only the "
                    + "2 lead rows come from RAM", 2, fwd.inMemRowsServed);

            // A skip that spans the whole disk band lands inside the lead itself.
            InnerRead intoLead = readInnerAfterSkip("SELECT rn FROM lv", 6);
            Assert.assertEquals("""
                    rn
                    7
                    """, intoLead.output);
            Assert.assertEquals("one lead row left", 1, intoLead.inMemRowsServed);

            // Lead-only descending: the lead comes FIRST, so a skip of 1 leaves one lead
            // row (x=6) and then all 5 disk rows. The LV factory under the ORDER BY still
            // projects ts - the sort needs it - so the inner read carries both columns
            // where the query-level arms above see the outer projection's x alone.
            InnerRead desc = readInnerAfterSkip("SELECT x FROM lv ORDER BY ts DESC", 1);
            Assert.assertEquals(LiveViewRecordCursor.ROUTING_LEAD_ONLY_DESC, desc.routingMode);
            Assert.assertEquals("""
                    x\tts
                    6\t2023-11-14T22:13:25.000003Z
                    5\t2023-11-14T22:13:25.000002Z
                    4\t2023-11-14T22:13:25.000001Z
                    3\t2023-11-14T22:13:20.000003Z
                    2\t2023-11-14T22:13:20.000002Z
                    1\t2023-11-14T22:13:20.000001Z
                    """, desc.output);
            Assert.assertEquals("one lead row left before disk takes over", 1, desc.inMemRowsServed);

            // A skip past the whole lead hands the remainder to the disk cursor.
            InnerRead descIntoDisk = readInnerAfterSkip("SELECT x FROM lv ORDER BY ts DESC", 3);
            Assert.assertEquals("""
                    x\tts
                    4\t2023-11-14T22:13:25.000001Z
                    3\t2023-11-14T22:13:20.000003Z
                    2\t2023-11-14T22:13:20.000002Z
                    1\t2023-11-14T22:13:20.000001Z
                    """, descIntoDisk.output);
            Assert.assertEquals("the lead is fully skipped, so nothing comes from RAM",
                    0, descIntoDisk.inMemRowsServed);
        });
    }

    @Test
    public void testBackwardFilteredReadServesEveryDiskRowViaPageFrames() throws Exception {
        assertMemoryLeak(() -> {
            createSeamSplitLv();
            // A backward FRAME read routes lead-only: the reversed lead, then the disk scan
            // in FULL. This fixture is the case that pins the "in full" - its slot carries
            // no lead at all (both cycles flushed), and holds only the 2 most recent rows
            // as overlap while disk holds all 5. So the lead band is empty and disk must
            // still serve every row: a mode that cut the disk band at the seam, or served
            // the whole slot, would drop or duplicate the 3 rows below the overlap.
            assertQuery("SELECT ts, x FROM lv WHERE x > 2 ORDER BY ts DESC")
                    .noLeakCheck()
                    .assertsPlanContaining("Async", "Filter", "LiveView", "inMemory: true", "Row backward scan");
            assertQuery("SELECT ts, x FROM lv WHERE x > 2 ORDER BY ts DESC")
                    .timestampDesc("ts")
                    .returns("""
                            ts\tx
                            2023-11-14T22:13:25.000002Z\t5
                            2023-11-14T22:13:25.000001Z\t4
                            2023-11-14T22:13:20.000003Z\t3
                            """);
            // The same read with LIMIT, the shape that pushes the limit into the
            // filter, still stops on the right rows.
            assertQuery("SELECT ts, x FROM lv WHERE x > 2 ORDER BY ts DESC LIMIT 2")
                    .timestampDesc("ts")
                    .returns("""
                            ts\tx
                            2023-11-14T22:13:25.000002Z\t5
                            2023-11-14T22:13:25.000001Z\t4
                            """);
        });
    }

    @Test
    public void testBackwardFilteredReadServesLeadFromRamViaPageFrames() throws Exception {
        // The read this step exists for, and the one shape the goal "no query shape is
        // permanently blind to the lead" still missed: a filtered ORDER BY ts DESC - the
        // dashboard's "show me the latest" - takes the parallel filter's frame path, which
        // refused a backward order outright and served the applied prefix. The lead is
        // exactly the rows that read wants most.
        assertMemoryLeak(() -> {
            buildEvictedOverlapPlusLead();

            // The plan proves it takes both: an Async filter over frames, and a LiveView
            // that routes. Without it the row assertions below would pass on the record
            // path and test nothing new.
            assertQuery("SELECT ts, x FROM lv WHERE x > 2 ORDER BY ts DESC")
                    .noLeakCheck()
                    .assertsPlanContaining("Async", "Filter", "LiveView", "inMemory: true", "Row backward scan");

            // Every arm here must skip the leak check: its battery calls engine.clear(),
            // which drops the live-view registry and with it the un-flushed lead, so a
            // checked arm silently asserts the disk-only read instead. That is what makes
            // these assertions worth anything - x = 6 and 7 come back only while the tier
            // is alive.
            //
            // x = 6 and 7 are the un-flushed lead: they exist nowhere but the slot, so a
            // filter worker can only have read them off the tier's frame. x = 4, 5 are the
            // slot's overlap and x = 3 sits below it on disk alone - all five must come
            // back exactly once, in descending order across the band boundary.
            assertQuery("SELECT ts, x FROM lv WHERE x > 2 ORDER BY ts DESC")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .returns("""
                            ts\tx
                            2023-11-14T22:13:25.000004Z\t7
                            2023-11-14T22:13:25.000003Z\t6
                            2023-11-14T22:13:25.000002Z\t5
                            2023-11-14T22:13:25.000001Z\t4
                            2023-11-14T22:13:20.000003Z\t3
                            """);

            // LIMIT pushed into the filter: it stops inside the lead band, which is the
            // half of the stream a disk-only read could not reach at all.
            assertQuery("SELECT ts, x FROM lv WHERE x > 2 ORDER BY ts DESC LIMIT 2")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .returns("""
                            ts\tx
                            2023-11-14T22:13:25.000004Z\t7
                            2023-11-14T22:13:25.000003Z\t6
                            """);

            // A NEGATIVE limit is the shape where the requested frame order and the base's
            // own scan direction part company: the base scan is FORWARD and the async
            // filter asks it for descending frames so it can take the last N. Routing keys
            // off the order argument alone, so this routes lead-only over a forward base -
            // and the rows come back ascending, as the negative-limit cursor reverses them.
            assertQuery("SELECT ts, x FROM lv WHERE x > 2 LIMIT -2")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tx
                            2023-11-14T22:13:25.000003Z\t6
                            2023-11-14T22:13:25.000004Z\t7
                            """);
        });
    }

    @Test
    public void testEmptyLeadBandSkipsRowsAndServesDiskInFull() throws Exception {
        // A lead-only read whose slot carries NO lead: the band is empty, so the slot side
        // has to read as exhausted on the first ask, in both directions, and the disk scan
        // must still serve every row. This is the ordinary steady state - the refresh worker
        // has just flushed - not a corner, and it is also the shape that separates "the band
        // is empty" from "the band is cut": the skip's fast path reads the slot side off
        // leadStart / slotRowCount rather than off the bands, and only an empty band keeps
        // the two answers the same.
        assertMemoryLeak(() -> {
            createSeamSplitLv(); // 5 disk rows (x = 1..5); the slot's 2 rows are all overlap

            // Forward, timestamp-pruned so it routes lead-only rather than seaming.
            InnerRead fwd = readInner("SELECT rn FROM lv");
            Assert.assertEquals(LiveViewRecordCursor.ROUTING_LEAD_ONLY_FWD, fwd.routingMode);
            Assert.assertEquals("no lead means no in-mem row is served", 0, fwd.inMemRowsServed);
            Assert.assertEquals("""
                    rn
                    1
                    2
                    3
                    4
                    5
                    """, fwd.output);

            // ...and the skip walks the disk band alone, landing where an empty slot band
            // leaves nothing behind it.
            InnerRead skipped = readInnerAfterSkip("SELECT rn FROM lv", 3);
            Assert.assertEquals("""
                    rn
                    4
                    5
                    """, skipped.output);
            Assert.assertEquals(0, skipped.inMemRowsServed);

            // Descending: the empty band must not stop the disk scan that follows it. The
            // ORDER BY pulls ts back into the LV factory's own projection, so the inner read
            // prints both columns whatever the outer SELECT asks for.
            InnerRead desc = readInner("SELECT rn FROM lv ORDER BY ts DESC");
            Assert.assertEquals(LiveViewRecordCursor.ROUTING_LEAD_ONLY_DESC, desc.routingMode);
            Assert.assertEquals(0, desc.inMemRowsServed);
            Assert.assertEquals("""
                    rn\tts
                    5\t2023-11-14T22:13:25.000002Z
                    4\t2023-11-14T22:13:25.000001Z
                    3\t2023-11-14T22:13:20.000003Z
                    2\t2023-11-14T22:13:20.000002Z
                    1\t2023-11-14T22:13:20.000001Z
                    """, desc.output);
            InnerRead descSkipped = readInnerAfterSkip("SELECT rn FROM lv ORDER BY ts DESC", 2);
            Assert.assertEquals("""
                    rn\tts
                    3\t2023-11-14T22:13:20.000003Z
                    2\t2023-11-14T22:13:20.000002Z
                    1\t2023-11-14T22:13:20.000001Z
                    """, descSkipped.output);
        });
    }

    @Test
    public void testIntervalCutsTheLeadIntoTwoBandsAndWalksBoth() throws Exception {
        // Two intervals landing inside the LEAD with a gap between them cut its band into
        // two, and the record path's walk has to cross that boundary. Nothing else here
        // produces more than one slot band: an interval set whose windows fall on different
        // TIERS still leaves the lead a single band, so a walk that stopped at the first one
        // would pass every other arm in this file. The gap is what makes it a walk rather
        // than a range.
        assertMemoryLeak(() -> {
            buildFlushedPlusLead(); // disk ts 01..03 (x=1..3), un-flushed lead ts 04, 05

            // ts = 04 OR ts = 05 resolves to two point intervals a second apart, so they do
            // not merge - the lead's band [3,5) cuts into [3,4) and [4,5).
            final String bothLeadRows =
                    "ts = '2026-05-12T00:00:04.000000Z' OR ts = '2026-05-12T00:00:05.000000Z'";
            InnerRead fwd = readInner("SELECT ts, x, rn FROM lv WHERE " + bothLeadRows);
            Assert.assertEquals(LiveViewRecordCursor.ROUTING_LEAD_ONLY_FWD, fwd.routingMode);
            // Both lead rows, from RAM: a walk that stopped at the first band serves x = 4
            // alone, and one that ignored the cut would drag disk's rows in too.
            Assert.assertEquals(2, fwd.inMemRowsServed);
            Assert.assertEquals(2, fwd.leadRowsServed);
            Assert.assertEquals("""
                    ts\tx\trn
                    2026-05-12T00:00:04.000000Z\t4\t4
                    2026-05-12T00:00:05.000000Z\t5\t5
                    """, fwd.output);

            // The descending walk crosses the same boundary the other way.
            InnerRead desc = readInner("SELECT ts, x, rn FROM lv WHERE " + bothLeadRows + " ORDER BY ts DESC");
            Assert.assertEquals(LiveViewRecordCursor.ROUTING_LEAD_ONLY_DESC, desc.routingMode);
            Assert.assertEquals(2, desc.leadRowsServed);
            Assert.assertEquals("""
                    ts\tx\trn
                    2026-05-12T00:00:05.000000Z\t5\t5
                    2026-05-12T00:00:04.000000Z\t4\t4
                    """, desc.output);

            // And a band per tier - one interval on disk, one in the lead - which is the
            // shape that looks like it covers the above and does not.
            InnerRead split = readInner("SELECT ts, x, rn FROM lv WHERE " +
                    "ts = '2026-05-12T00:00:02.000000Z' OR ts = '2026-05-12T00:00:05.000000Z'");
            Assert.assertEquals(1, split.leadRowsServed);
            Assert.assertEquals("""
                    ts\tx\trn
                    2026-05-12T00:00:02.000000Z\t2\t2
                    2026-05-12T00:00:05.000000Z\t5\t5
                    """, split.output);
        });
    }

    @Test
    public void testIntervalFilteredReadCutsTheLeadByTheInterval() throws Exception {
        // The cut itself, at the boundary that decides it. The lead is x = 6 (ts ...3Z) and
        // x = 7 (ts ...4Z), so an upper bound BETWEEN the two must take one and drop the
        // other - which no band-level decision can fake: serving the lead whole gives 7,
        // dropping it gives 5, and only a ts search over the slot's ladder gives 6.
        assertMemoryLeak(() -> {
            buildEvictedOverlapPlusLead();

            // Bound above the whole lead: every lead row survives.
            assertLvQuery("SELECT x FROM lv WHERE ts <= '2023-11-14T22:13:25.000004Z'",
                    """
                            x
                            1
                            2
                            3
                            4
                            5
                            6
                            7
                            """);
            // Bound INSIDE the lead: x = 6 is in, x = 7 is out. A cut that rounded either
            // way lands on a whole-band answer instead.
            assertLvQuery("SELECT x FROM lv WHERE ts <= '2023-11-14T22:13:25.000003Z'",
                    """
                            x
                            1
                            2
                            3
                            4
                            5
                            6
                            """);
            // Bound below the lead: it drops out entirely, and disk still serves in full.
            assertLvQuery("SELECT x FROM lv WHERE ts <= '2023-11-14T22:13:25.000002Z'",
                    """
                            x
                            1
                            2
                            3
                            4
                            5
                            """);
            // The interval's ends are CLOSED, so a bound sitting exactly on a lead row's
            // timestamp includes that row. Asserted from below as well, since the two ends
            // come from different searches.
            assertLvQuery("SELECT x FROM lv WHERE ts >= '2023-11-14T22:13:25.000003Z'",
                    """
                            x
                            6
                            7
                            """);
            assertLvQuery("SELECT x FROM lv WHERE ts > '2023-11-14T22:13:25.000003Z'",
                    """
                            x
                            7
                            """);
        });
    }

    @Test
    public void testIntervalFilteredReadMatchesOracleAcrossShapes() throws Exception {
        // A from-scratch recompute over the base table is the oracle: whatever the tier
        // does, an interval-filtered live-view read must return exactly what the same
        // interval over the base returns. Covers the shapes that take different paths -
        // bare (record path), filtered (the parallel filter's frame path), descending, and
        // aggregated - against one bound that splits the lead.
        assertMemoryLeak(() -> {
            buildEvictedOverlapPlusLead();
            final String bound = "'2023-11-14T22:13:25.000003Z'";
            assertLvMatchesOracle(
                    "SELECT ts, x FROM lv WHERE ts <= " + bound,
                    "SELECT ts, x FROM base WHERE ts <= " + bound);
            assertLvMatchesOracle(
                    "SELECT ts, x FROM lv WHERE ts <= " + bound + " AND x > 1",
                    "SELECT ts, x FROM base WHERE ts <= " + bound + " AND x > 1");
            assertLvMatchesOracle(
                    "SELECT ts, x FROM lv WHERE ts <= " + bound + " ORDER BY ts DESC",
                    "SELECT ts, x FROM base WHERE ts <= " + bound + " ORDER BY ts DESC");
            assertLvMatchesOracle(
                    "SELECT count(), sum(x), max(x) FROM lv WHERE ts <= " + bound,
                    "SELECT count(), sum(x), max(x) FROM base WHERE ts <= " + bound);
            // A multi-interval filter: two disjoint windows, one landing on disk alone and
            // one inside the lead. The slot's band cuts into two sub-bands, so this is the
            // arm that proves the walk crosses a band boundary rather than stopping at the
            // first one.
            assertLvMatchesOracle(
                    "SELECT ts, x FROM lv WHERE ts IN '2023-11-14T22:13:20;1s' OR ts IN '2023-11-14T22:13:25.000004Z;1s'",
                    "SELECT ts, x FROM base WHERE ts IN '2023-11-14T22:13:20;1s' OR ts IN '2023-11-14T22:13:25.000004Z;1s'");
        });
    }

    @Test
    public void testIntervalFilteredReadServesLeadFromRamViaPageFrames() throws Exception {
        // The table row phase 3 was supposed to fix and did not: an interval-filtered read
        // was blind to the lead by construction, on every execution, forever. The filter
        // here puts it on the parallel filter's FRAME path, so a filter worker reads the
        // lead off the tier's own frame - the interval having been applied to that frame's
        // band as well as to the disk scan.
        assertMemoryLeak(() -> {
            buildEvictedOverlapPlusLead();

            // The plan proves the read takes both: an Async filter over frames, and a
            // LiveView that routes. Without it the row assertions below could pass on the
            // record path and test nothing about the frame cursor.
            assertQuery("SELECT ts, x FROM lv WHERE ts > '2023-11-14T22:13:20.000002Z' AND x > 2")
                    .noLeakCheck()
                    .assertsPlanContaining("Async", "Filter", "LiveView", "inMemory: true", "Interval forward scan");

            // Every arm here must skip the leak check: its battery calls engine.clear(),
            // which drops the live-view registry and with it the un-flushed lead, so a
            // checked arm silently asserts the disk-only read instead. x = 6 and 7 are the
            // un-flushed lead - they exist nowhere but the slot.
            assertQuery("SELECT ts, x FROM lv WHERE ts > '2023-11-14T22:13:20.000002Z' AND x > 2")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tx
                            2023-11-14T22:13:20.000003Z\t3
                            2023-11-14T22:13:25.000001Z\t4
                            2023-11-14T22:13:25.000002Z\t5
                            2023-11-14T22:13:25.000003Z\t6
                            2023-11-14T22:13:25.000004Z\t7
                            """);

            // The interval and the residual filter compose: the interval bounds the scan
            // and the slot's band, the filter runs over both tiers' frames.
            assertQuery("SELECT ts, x FROM lv WHERE ts <= '2023-11-14T22:13:25.000003Z' AND x % 2 = 0")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tx
                            2023-11-14T22:13:20.000002Z\t2
                            2023-11-14T22:13:25.000001Z\t4
                            2023-11-14T22:13:25.000003Z\t6
                            """);

            // Descending, the dashboard's shape: the interval-cut lead band goes out first,
            // reversed, then the interval-filtered disk scan.
            assertQuery("SELECT ts, x FROM lv WHERE ts <= '2023-11-14T22:13:25.000003Z' AND x > 2 ORDER BY ts DESC")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .returns("""
                            ts\tx
                            2023-11-14T22:13:25.000003Z\t6
                            2023-11-14T22:13:25.000002Z\t5
                            2023-11-14T22:13:25.000001Z\t4
                            2023-11-14T22:13:20.000003Z\t3
                            """);
        });
    }

    @Test
    public void testModeBRoutesIntervalFilterLeadOnly() throws Exception {
        assertMemoryLeak(() -> {
            createSeamSplitLv();
            // A WHERE on the designated timestamp pushes an interval into the disk scan, so
            // the disk side returns only a sub-range. Mode B routes it lead-only and cuts
            // the slot's band by the same interval; the seam is out, because the narrowed
            // scan's trailing rows are no longer the slot's overlap band.
            try (
                    RecordCursorFactory factory = select("SELECT * FROM lv WHERE ts >= '2023-11-14T22:13:25.000000Z'");
                    LiveViewRecordCursor cursor = openLvCursor(factory)
            ) {
                Assert.assertEquals("interval-filtered scan must route lead-only forward",
                        LiveViewRecordCursor.ROUTING_LEAD_ONLY_FWD, cursor.routingMode());
            }
            // And it returns exactly the in-interval rows, no more: this fixture's slot
            // carries no un-flushed lead, so the cut must not add anything to the disk scan.
            assertQuery("SELECT ts, x FROM lv WHERE ts >= '2023-11-14T22:13:25.000000Z' ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tx
                            2023-11-14T22:13:25.000001Z\t4
                            2023-11-14T22:13:25.000002Z\t5
                            """);
        });
    }

    @Test
    public void testModeBEnabledForSymbolColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, pg SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            setCurrentMicros(0L);
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s IN MEMORY 30m START FROM NOW AS " +
                    "SELECT ts, g, count(*) OVER (PARTITION BY pg ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            execute("INSERT INTO base (ts, g) VALUES " +
                    "('2026-05-12T00:00:00.000001Z', 'aa'), " +
                    "('2026-05-12T00:00:00.000002Z', 'bb')");
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                drainJob(job);
            }
            drainWalQueue();

            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            Assert.assertNotNull("tier allocated for SYMBOL schemas", instance.getInMemoryTier());

            // The refresh worker eager-interned the symbols into the LV table's id
            // space, and the first tick flushed them to disk, so the slot is a
            // subset of disk and the in-mem branch resolves the SYMBOL through the
            // overlay (committed ids via the disk reader's symbol table).
            InnerRead modeB = readInner("SELECT * FROM lv");
            Assert.assertTrue("SYMBOL output must be routing-eligible", modeB.routingEligible);
            Assert.assertEquals("every row served from the in-mem tier", 2, modeB.inMemRowsServed);

            assertModeBMatchesDiskOnly("SELECT * FROM lv");
            assertQuery("SELECT * FROM lv")
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tg\trn
                            2026-05-12T00:00:00.000001Z\taa\t1
                            2026-05-12T00:00:00.000002Z\tbb\t2
                            """);
        });
    }

    @Test
    public void testModeBSymbolIdsAreLvSpaceNotSegmentLocal() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, keep INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            setCurrentMicros(0L);
            // The WHERE drops the first 'aa' row, so the LV first sees 'bb' then
            // 'aa'. LV-table symbol ids (bb=0, aa=1) are therefore the reverse of
            // the base segment's first-appearance ids (aa=0, bb=1). A tier that
            // stored the base segment-local id would resolve both symbols to the
            // wrong string; storing LV-space ids is what makes Mode B == disk-only.
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s IN MEMORY 30m START FROM NOW AS " +
                    "SELECT ts, g, count(*) OVER (PARTITION BY keep ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base WHERE keep > 0");
            execute("INSERT INTO base (ts, g, keep) VALUES " +
                    "('2026-05-12T00:00:00.000001Z', 'aa', 0), " +
                    "('2026-05-12T00:00:00.000002Z', 'bb', 1), " +
                    "('2026-05-12T00:00:00.000003Z', 'aa', 1)");
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                drainJob(job);
            }
            drainWalQueue();

            InnerRead modeB = readInner("SELECT * FROM lv");
            Assert.assertTrue("SYMBOL output must be routing-eligible", modeB.routingEligible);
            Assert.assertEquals("both surviving rows served from the tier", 2, modeB.inMemRowsServed);

            // With segment-local ids the two symbols would print swapped; the
            // oracle and the explicit expectation both pin the correct strings.
            assertModeBMatchesDiskOnly("SELECT * FROM lv");
            assertQuery("SELECT * FROM lv")
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tg\trn
                            2026-05-12T00:00:00.000002Z\tbb\t1
                            2026-05-12T00:00:00.000003Z\taa\t2
                            """);
        });
    }

    @Test
    public void testModeBSymbolSurvivesO3Rebuild() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, keep INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            // Pin the CREATE clock below the data so the non-seed floor admits
            // the back-dated O3 row.
            setCurrentMicros(0L);
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 30m START FROM NOW AS " +
                    "SELECT ts, g, count(*) OVER (PARTITION BY keep ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base WHERE keep > 0");
            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Cycle 1: the dropped 'aa' row again reverses base vs LV symbol
                // order, so the normal-cycle translation is under test, not just
                // an identity mapping.
                execute("INSERT INTO base (ts, g, keep) VALUES " +
                        "('2026-05-12T00:00:01.000000Z', 'aa', 0), " +
                        "('2026-05-12T00:00:02.000000Z', 'bb', 1), " +
                        "('2026-05-12T00:00:03.000000Z', 'aa', 1)");
                drainWalQueue();
                setCurrentMicros(250_000L);
                drainJob(job);
                drainWalQueue();

                // O3: a back-dated row carrying a fresh symbol forces a head-miss
                // replay (REPLACE_RANGE) that rewrites the LV table and rebuilds
                // the in-mem tier from disk (LV-space ids by construction).
                instance.setLastFlushTimeUs(Numbers.LONG_NULL);
                execute("INSERT INTO base (ts, g, keep) VALUES ('2026-05-12T00:00:00.000000Z', 'cc', 1)");
                drainWalQueue();
                setCurrentMicros(500_000L);
                drainJob(job);
                drainWalQueue();
            }

            // The rebuilt tier serves Mode B and resolves every symbol correctly.
            // The rebuild reads LV-space ids straight from the rewritten LV table,
            // so this is end-to-end O3 + SYMBOL + Mode B regression coverage (the
            // normal-cycle translation is pinned separately by
            // testModeBSymbolIdsAreLvSpaceNotSegmentLocal).
            InnerRead modeB = readInner("SELECT * FROM lv");
            Assert.assertTrue("post-O3 cursor must regain Mode B", modeB.routingEligible);
            Assert.assertTrue("rebuilt tier serves in-mem rows", modeB.inMemRowsServed > 0);

            assertModeBMatchesDiskOnly("SELECT * FROM lv");
            assertQuery("SELECT ts, g, rn FROM lv ORDER BY ts")
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tg\trn
                            2026-05-12T00:00:00.000000Z\tcc\t1
                            2026-05-12T00:00:02.000000Z\tbb\t2
                            2026-05-12T00:00:03.000000Z\taa\t3
                            """);
        });
    }

    @Test
    public void testModeBMatchesDiskOnlyAcrossShapes() throws Exception {
        assertMemoryLeak(() -> {
            createSeamSplitLv();
            // Seam in the middle: disk serves the older prefix, in-mem the recent
            // suffix. Each routing-eligible shape must both engage the tier (its
            // inner cursor serves in-mem rows) AND match the disk-only path byte for
            // byte. The engagement gate matters: the differential oracle alone would
            // still pass if a fence regression silently routed a shape disk-only,
            // because both sides would then read disk.
            assertModeBEngagesAndMatchesDiskOnly("SELECT * FROM lv");
            assertModeBEngagesAndMatchesDiskOnly("SELECT * FROM lv LIMIT 3");
            assertModeBEngagesAndMatchesDiskOnly("SELECT * FROM lv LIMIT -2");
            assertModeBEngagesAndMatchesDiskOnly("SELECT * FROM lv WHERE x > 2");
            // ORDER BY ts DESC routes lead-only rather than seam-split, so it is NOT Mode B
            // coverage - assert that rather than let the line read as if it were. This
            // fixture flushed both cycles, so the slot is pure overlap with an EMPTY lead:
            // lead-only has nothing to add and must serve exactly the disk scan. That makes
            // it the sharpest arm for the mode's boundary condition - a lead-only walk that
            // mis-starts its band (at 0 rather than leadStart) would re-serve the slot's 2
            // overlap rows on top of disk's 5 and this would fail with duplicates.
            InnerRead desc = readInner("SELECT * FROM lv ORDER BY ts DESC");
            Assert.assertEquals("backward scan must route lead-only descending",
                    LiveViewRecordCursor.ROUTING_LEAD_ONLY_DESC, desc.routingMode);
            Assert.assertEquals("an empty lead band must serve no tier rows", 0, desc.inMemRowsServed);
            assertModeBMatchesDiskOnly("SELECT * FROM lv ORDER BY ts DESC");
        });
    }

    @Test
    public void testModeBSeamSplitServesDiskBelowAndInMemAbove() throws Exception {
        assertMemoryLeak(() -> {
            createSeamSplitLv();
            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            LiveViewInMemoryTier tier = instance.getInMemoryTier();
            Assert.assertNotNull(tier);
            LiveViewInMemoryBuffer slot = tier.getSlot(tier.getPublishedIdx());
            // The 1s IN MEMORY window evicted the first cycle; only the 2 recent
            // rows remain in the slot, while disk still holds all 5.
            Assert.assertEquals("published slot retains only the recent cycle", 2, slot.rowCount());

            InnerRead modeB = readInner("SELECT * FROM lv");
            Assert.assertTrue(modeB.routingEligible);
            Assert.assertEquals("in-mem serves only the recent suffix", 2, modeB.inMemRowsServed);

            // The full result (5 rows) must equal the disk-only path.
            assertModeBMatchesDiskOnly("SELECT * FROM lv");
        });
    }

    @Test
    public void testSeamCutIsByRowCountNotSeamTs() throws Exception {
        // The seam serves the disk scan's leading (diskSize - leadStart) rows, cut by
        // ROW COUNT - the identity size(), skipRows() and LiveViewPageFrameCursor all
        // use. seamTs names the same boundary while the write side keeps them aligned
        // (the retention cut is firstRowAtOrAbove, which never splits a run of equal
        // timestamps), but nothing enforced that alignment on the read side, so the
        // record path and the frame path could disagree. Stamping a seamTs that
        // disagrees with the row count pins which of the two the read obeys: a
        // timestamp cut would serve all 5 disk rows and then the slot on top, emitting
        // the 2 overlap rows twice while size() still said 5.
        assertMemoryLeak(() -> {
            createSeamSplitLv();
            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            LiveViewInMemoryTier tier = instance.getInMemoryTier();
            Assert.assertNotNull(tier);
            LiveViewInMemoryBuffer slot = tier.getSlot(tier.getPublishedIdx());
            Assert.assertEquals("published slot retains only the recent cycle", 2, slot.rowCount());
            Assert.assertEquals("both slot rows are flushed overlap, not lead", 0, slot.leadRowCount());

            slot.setSeamTs(Long.MAX_VALUE);

            InnerRead read = readInner("SELECT * FROM lv");
            Assert.assertEquals(LiveViewRecordCursor.ROUTING_SEAM, read.routingMode);
            Assert.assertEquals("the slot's 2 rows still come from RAM", 2, read.inMemRowsServed);
            assertModeBMatchesDiskOnly("SELECT * FROM lv");
            assertQuery("SELECT ts, x FROM lv")
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tx
                            2023-11-14T22:13:20.000001Z\t1
                            2023-11-14T22:13:20.000002Z\t2
                            2023-11-14T22:13:20.000003Z\t3
                            2023-11-14T22:13:25.000001Z\t4
                            2023-11-14T22:13:25.000002Z\t5
                            """);
        });
    }

    @Test
    public void testModeBServesEntireSlotWhenWindowCoversAll() throws Exception {
        assertMemoryLeak(() -> {
            createIngestRefresh();
            // Both rows sit inside the 30m IN MEMORY window, so the seam is the
            // minimum timestamp: disk-below-seam is empty and the entire result
            // comes from the in-mem slot.
            InnerRead modeB = readInner("SELECT * FROM lv");
            Assert.assertTrue("aligned identity read must be Mode B", modeB.routingEligible);
            Assert.assertEquals("every row served from the in-mem tier", 2, modeB.inMemRowsServed);

            assertModeBMatchesDiskOnly("SELECT * FROM lv");
        });
    }

    @Test
    public void testO3RebuildSkipThenForwardCycleDropsStaleRows() throws Exception {
        // Reproduces the both-slots-pinned O3-rebuild-skip stale-restamp gap. When
        // the O3 rebuild cannot acquire either slot (both reader-pinned), the
        // published slot keeps its pre-O3 rows stamped with the pre-O3 seqTxn -
        // correctly fenced disk-only while stale. The bug: a later forward cycle
        // copies / appends onto those stale rows and re-stamps them with the new
        // (matching) seqTxn, so Mode B would then serve pre-O3 rows the O3 replay
        // re-sequenced on disk. The tierStale flag routes that next lead publish
        // through a flush-to-disk plus a full tier rebuild (see finishLeadRefresh),
        // so the slot reflects only disk-consistent rows again.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, x INT, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            setCurrentMicros(0L);
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 30m START FROM NOW AS " +
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Cycle 1: three in-order rows fast-path appended into slot 0,
                // which stays published.
                execute("INSERT INTO base (ts, x) VALUES " +
                        "('2026-05-12T00:00:01.000000Z', 1), " +
                        "('2026-05-12T00:00:02.000000Z', 2), " +
                        "('2026-05-12T00:00:03.000000Z', 3)");
                drainWalQueue();
                setCurrentMicros(250_000L);
                drainJob(job);
                drainWalQueue();

                LiveViewInMemoryTier tier = instance.getInMemoryTier();
                Assert.assertNotNull(tier);
                Assert.assertEquals("cycle 1 publishes slot 0", 0, tier.getPublishedIdx());

                // Pin the published slot 0, then drive a slow-path cycle so the
                // worker swaps the publish to slot 1. Now pin slot 1 too: both
                // slots are reader-pinned, exactly the state that makes the O3
                // rebuild skip.
                final int pinA = tier.acquireRead();
                Assert.assertEquals(0, pinA);
                instance.setLastFlushTimeUs(Numbers.LONG_NULL);
                execute("INSERT INTO base (ts, x) VALUES ('2026-05-12T00:00:04.000000Z', 4)");
                drainWalQueue();
                setCurrentMicros(500_000L);
                drainJob(job); // slot 0 pinned -> slow-path swap to slot 1
                drainWalQueue();
                Assert.assertEquals("cycle 2 slow-path swaps to slot 1", 1, tier.getPublishedIdx());
                final int pinB = tier.acquireRead();
                Assert.assertEquals(1, pinB);

                // O3 cycle: a back-dated row forces a head-miss replay that
                // rewrites the LV table (re-sequencing rn) and tries to rebuild
                // the in-mem tier. Both slots are pinned, so the rebuild is
                // skipped - the published slot 1 keeps its stale pre-O3 rows.
                instance.setLastFlushTimeUs(Numbers.LONG_NULL);
                execute("INSERT INTO base (ts, x) VALUES ('2026-05-12T00:00:00.000000Z', 99)");
                drainWalQueue();
                setCurrentMicros(750_000L);
                drainJob(job);
                drainWalQueue();
                Assert.assertEquals("rebuild skipped, published slot unchanged", 1, tier.getPublishedIdx());

                // While both slots are still pinned a fresh cursor must route
                // disk-only: the stale slot's pre-O3 seqTxn no longer matches the
                // rewritten disk, so the fence correctly refuses Mode B.
                try (
                        RecordCursorFactory factory = select("SELECT * FROM lv");
                        LiveViewRecordCursor cursor = openLvCursor(factory)
                ) {
                    Assert.assertFalse("stale slot must fence disk-only", cursor.isRoutingEligible());
                }

                // Release both pins, then run a forward cycle. This is the publish
                // that, before the fix, re-stamped the stale pre-O3 rows with the
                // current seqTxn and exposed them to Mode B.
                tier.releaseRead(pinA);
                tier.releaseRead(pinB);
                instance.setLastFlushTimeUs(Numbers.LONG_NULL);
                execute("INSERT INTO base (ts, x) VALUES ('2026-05-12T00:00:05.000000Z', 5)");
                drainWalQueue();
                setCurrentMicros(1_000_000L);
                drainJob(job);
                drainWalQueue();
            }

            // Mode B is back (the forward cycle re-stamped a slot the disk reader
            // agrees with) and serves only disk-consistent rows: equal to the
            // disk-only path and to the O3 re-sequenced recompute. Before the fix
            // the slot still held the stale pre-O3 rows, so Mode B diverged here.
            InnerRead modeB = readInner("SELECT * FROM lv");
            Assert.assertTrue("forward cycle must restore Mode B", modeB.routingEligible);
            Assert.assertTrue("Mode B must serve in-mem rows", modeB.inMemRowsServed > 0);
            assertModeBMatchesDiskOnly("SELECT * FROM lv");
            assertQuery("SELECT ts, x, rn FROM lv ORDER BY ts")
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tx\trn
                            2026-05-12T00:00:00.000000Z\t99\t1
                            2026-05-12T00:00:01.000000Z\t1\t2
                            2026-05-12T00:00:02.000000Z\t2\t3
                            2026-05-12T00:00:03.000000Z\t3\t4
                            2026-05-12T00:00:04.000000Z\t4\t5
                            2026-05-12T00:00:05.000000Z\t5\t6
                            """);
        });
    }

    @Test
    public void testO3RebuildSkipThenAdditiveFrontierTieKeepsAllRows() throws Exception {
        // M1a: the both-slots-pinned O3-rebuild-skip leaves tierStale set. The next
        // lead publish used to take the dropRetained path, which drops the overlap
        // and seams a pure-lead slot at the lead's minimum timestamp. When that
        // minimum equals a disk row's timestamp - an additive same-ts row at the
        // frontier, not diverted to O3 (its trigger is a strict below-frontier
        // compare) - the disk row at exactly the seam is served by neither disk
        // (which stops strictly below the seam) nor the slot (which holds only the
        // lead), so it is silently lost and size() overcounts. The fix flushes the
        // lead to disk and rebuilds the tier as a clean subset, keeping the overlap
        // so no row falls in the gap.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, x INT, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            setCurrentMicros(0L);
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 30m START FROM NOW AS " +
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base (ts, x) VALUES " +
                        "('2026-05-12T00:00:01.000000Z', 1), " +
                        "('2026-05-12T00:00:02.000000Z', 2), " +
                        "('2026-05-12T00:00:03.000000Z', 3)");
                drainWalQueue();
                setCurrentMicros(250_000L);
                drainJob(job);
                drainWalQueue();

                LiveViewInMemoryTier tier = instance.getInMemoryTier();
                Assert.assertNotNull(tier);

                // Pin slot 0, slow-path swap to slot 1, then pin slot 1 too.
                final int pinA = tier.acquireRead();
                instance.setLastFlushTimeUs(Numbers.LONG_NULL);
                execute("INSERT INTO base (ts, x) VALUES ('2026-05-12T00:00:04.000000Z', 4)");
                drainWalQueue();
                setCurrentMicros(500_000L);
                drainJob(job);
                drainWalQueue();
                final int pinB = tier.acquireRead();
                Assert.assertNotEquals("both slots must be pinned", pinA, pinB);

                // O3 row: a back-dated head-miss replay rewrites the LV table
                // (frontier stays at ts=04) and tries to rebuild the tier. Both slots
                // are pinned, so the rebuild is skipped and tierStale is set.
                instance.setLastFlushTimeUs(Numbers.LONG_NULL);
                execute("INSERT INTO base (ts, x) VALUES ('2026-05-12T00:00:00.000000Z', 99)");
                drainWalQueue();
                setCurrentMicros(750_000L);
                drainJob(job);
                drainWalQueue();
                Assert.assertTrue("tier must be stale after the rebuild skip", instance.isTierStale());

                tier.releaseRead(pinA);
                tier.releaseRead(pinB);

                // Forward cycle: an ADDITIVE same-ts row at exactly the disk frontier
                // (ts=04). leadMin == diskMaxTs - the case a pure-lead seam would drop
                // the existing disk row at ts=04.
                instance.setLastFlushTimeUs(Numbers.LONG_NULL);
                execute("INSERT INTO base (ts, x) VALUES ('2026-05-12T00:00:04.000000Z', 6)");
                drainWalQueue();
                setCurrentMicros(1_000_000L);
                drainJob(job);
                drainWalQueue();
            }

            // Both rows at ts=04 must survive: Mode B must equal disk-only and size()
            // must match the iterated count.
            assertModeBMatchesDiskOnly("SELECT * FROM lv");
            assertQuery("SELECT ts, x, rn FROM lv")
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tx\trn
                            2026-05-12T00:00:00.000000Z\t99\t1
                            2026-05-12T00:00:01.000000Z\t1\t2
                            2026-05-12T00:00:02.000000Z\t2\t3
                            2026-05-12T00:00:03.000000Z\t3\t4
                            2026-05-12T00:00:04.000000Z\t4\t5
                            2026-05-12T00:00:04.000000Z\t6\t6
                            """);
        });
    }

    @Test
    public void testEvictedOverlapWithAdditiveFrontierTieKeepsAllRows() throws Exception {
        // The eviction clamp's other half. The slow path retains every overlap row at
        // or above the minimum timestamp of whatever ends up above it, so a group
        // straddling the seam stays resident. That minimum used to be read only off
        // the un-flushed lead, so a slot with NO lead - the state a flush leaves,
        // since restampSlotAfterFlush zeroes the count - clamped at nothing and let
        // the whole overlap age out.
        //
        // Reaching it needs one batch wider than the IN MEMORY window, so its own max
        // pushes the retain threshold past every overlap row, plus an additive same-ts
        // row at the frontier (a strict below-frontier O3 compare admits it as a
        // forward append) to put a disk row on the resulting seam. The seam then lands
        // on that timestamp with the slot holding only the new rows, so the disk row
        // there is served by neither tier while size() still counts it.
        assertMemoryLeak(() -> {
            // Growth budget 0 compacts on every publish, so the publish takes the
            // evict-and-swap slow path rather than appending in place.
            setProperty(PropertyKey.CAIRO_LIVE_VIEW_IN_MEMORY_BUFFER_GROWTH_BYTES, 0);
            execute("CREATE TABLE base (ts TIMESTAMP, x INT, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            setCurrentMicros(0L);
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 1s START FROM NOW AS " +
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);

            final long dataStart = 1_700_000_000_000_000L;
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base (ts, x) VALUES " +
                        "(" + (dataStart + 1) + ", 1), (" + (dataStart + 2) + ", 2), (" + (dataStart + 3) + ", 3)");
                drainWalQueue();
                setCurrentMicros(250_000L); // > FLUSH EVERY 100ms: flushes x = 1..3, so the slot carries no lead
                drainJob(job);
                drainWalQueue();

                // Inside FLUSH EVERY, so this batch stays the un-flushed lead. Its
                // minimum ties the frontier and its max sits 5s on, five times the
                // IN MEMORY window, so the retain threshold clears every overlap row.
                execute("INSERT INTO base (ts, x) VALUES " +
                        "(" + (dataStart + 3) + ", 4), (" + (dataStart + 5_000_000L) + ", 5)");
                drainWalQueue();
                setCurrentMicros(300_000L);
                drainJob(job);
                drainWalQueue();
            }

            // Disk holds only the flushed prefix here, so the read is compared against
            // a from-base recompute rather than against the disk-only path.
            assertLvMatchesOracle("SELECT * FROM lv",
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            try (RecordCursorFactory factory = select("SELECT * FROM lv")) {
                try (LiveViewRecordCursor cursor = openLvCursor(factory)) {
                    long streamed = 0;
                    while (cursor.hasNext()) {
                        streamed++;
                    }
                    Assert.assertEquals("eviction must not carry the seam past the disk row it ties with",
                            5, streamed);
                    Assert.assertEquals("size() must agree with the rows the cursor actually serves",
                            streamed, cursor.size());
                }
            }

            // The clamp's shape: the tie row is the one overlap row eviction spared,
            // so the slot straddles the seam instead of starting above it.
            LiveViewInMemoryTier tier = instance.getInMemoryTier();
            Assert.assertNotNull(tier);
            LiveViewInMemoryBuffer slot = tier.getSlot(tier.getPublishedIdx());
            Assert.assertEquals("the two lead rows plus the retained tie row", 3, slot.rowCount());
            Assert.assertEquals("only the batch is un-flushed", 2, slot.leadRowCount());
            assertNoRefreshFaults("lv");
        });
    }

    @Test
    public void testNestedLatestByIncludesUnflushedLead() throws Exception {
        assertMemoryLeak(() -> {
            buildMixedFlushedPlusLead();
            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            Assert.assertEquals(2, instance.getLeadRowCount());
            try (TableReader reader = engine.getReader(instance.getLiveViewToken())) {
                Assert.assertEquals(3, reader.size());
            }

            final String sql = "SELECT g, x FROM (SELECT * FROM lv) LATEST ON ts PARTITION BY g ORDER BY g";
            final String expected = """
                    g\tx
                    aa\t3
                    bb\t5
                    cc\t4
                    """;
            assertQuery(sql).expectSize().noLeakCheck().returns(expected);

            // Advancing the test clock flushes the lead; the same query must still return the same rows.
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                setCurrentMicros(1_000_000L);
                drainJob(job);
            }
            drainWalQueue();
            Assert.assertEquals(0, instance.getLeadRowCount());
            assertQuery(sql).expectSize().noLeakCheck().returns(expected);
        });
    }

    @Test
    public void testNestedLatestByIncludesUnflushedNullKey() throws Exception {
        assertMemoryLeak(() -> {
            buildTwoSymbolFlushedPlusNullLead();
            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            Assert.assertEquals(2, instance.getLeadRowCount());
            assertQuery("SELECT g, rn FROM (SELECT * FROM lv) LATEST ON ts PARTITION BY g ORDER BY g")
                    .expectSize().noLeakCheck().returns("""
                            g\trn
                            \t4
                            aa\t3
                            bb\t2
                            cc\t5
                            """);
        });
    }

    @Test
    public void testNonCapableO3ResyncsLeadRowCount() throws Exception {
        // M1b: finishLeadRefresh zeroes instance.leadRowCount before o3Replay because
        // the capable path rebuilds the tier as a pure disk subset. The non-capable
        // o3Replay branch rewrites nothing on disk and leaves the slot's un-flushed
        // lead in place, so instance.leadRowCount used to stay 0 while the slot still
        // stamped L. The next publish then reclassified those L never-flushed rows as
        // overlap: size() under-reported by L while iteration served them as phantoms.
        // The fix resyncs instance.leadRowCount to the untouched slot.
        //
        // CREATE rejects every non-snapshot-capable window shape (each
        // WindowFunction.supportsCheckpointState() folds in the anchor key type check), so a
        // freshly-validated view never reaches the non-capable branch - it is a
        // defensive path for a runtime-non-capable view (e.g. a restored view whose
        // function lost snapshot support). This test forces that state directly via
        // setSnapshotCapability(false) to exercise the branch and pin the resync.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, x INT, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            setCurrentMicros(0L);
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s IN MEMORY 30m START FROM NOW AS " +
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);

            // Pin the clock, then pin the flush clock to it before every cycle so the
            // FLUSH EVERY 1s cadence never fires and the lead stays un-flushed in RAM.
            setCurrentMicros(1_000L);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Cycle 1: two in-order rows build an un-flushed lead (L = 2).
                execute("INSERT INTO base (ts, x) VALUES " +
                        "('2026-05-12T00:00:01.000000Z', 1), " +
                        "('2026-05-12T00:00:02.000000Z', 2)");
                drainWalQueue();
                instance.setLastFlushTimeUs(currentMicros);
                drainJob(job);
                drainWalQueue();
                Assert.assertTrue("cycle 1 must build an un-flushed lead", instance.getLeadRowCount() >= 2);

                LiveViewInMemoryTier tier = instance.getInMemoryTier();
                Assert.assertNotNull(tier);
                final long slotLead = tier.getSlot(tier.getPublishedIdx()).leadRowCount();
                Assert.assertEquals("the slot must stamp the un-flushed lead", 2, slotLead);

                // Force the runtime-non-capable state CREATE normally gates, so the
                // next O3 takes o3Replay's non-capable branch (advance watermarks, no
                // rebuild) instead of the capable replay.
                instance.setSnapshotCapability(false);

                // Cycle 2: a back-dated O3 row -> non-capable branch. It leaves the
                // slot untouched (its stamped leadRowCount stays L=2). Pre-fix
                // instance.leadRowCount stayed at the pre-o3Replay 0, desyncing from
                // the slot; the fix resyncs it back to the slot's L.
                execute("INSERT INTO base (ts, x) VALUES ('2026-05-12T00:00:00.000000Z', 99)");
                drainWalQueue();
                instance.setLastFlushTimeUs(currentMicros);
                drainJob(job);
                drainWalQueue();

                Assert.assertEquals(
                        "the non-capable branch must resync instance.leadRowCount to the untouched slot",
                        tier.getSlot(tier.getPublishedIdx()).leadRowCount(),
                        instance.getLeadRowCount()
                );

                // Cycle 3: a forward row. Its publish computes newLeadRowCount from
                // instance.leadRowCount; only a resynced count keeps the slot's lead
                // classification correct (all three rows are still un-flushed lead, not
                // two of them silently reclassified as overlap).
                execute("INSERT INTO base (ts, x) VALUES ('2026-05-12T00:00:03.000000Z', 3)");
                drainWalQueue();
                instance.setLastFlushTimeUs(currentMicros);
                drainJob(job);
                drainWalQueue();

                LiveViewInMemoryBuffer pub = tier.getSlot(tier.getPublishedIdx());
                Assert.assertEquals("all three rows are un-flushed lead", 3, pub.rowCount());
                Assert.assertEquals("no lead row may be reclassified as overlap", 3, pub.leadRowCount());
                Assert.assertEquals("instance and slot lead counts must agree", 3, instance.getLeadRowCount());
            }
        });
    }

    @Test
    public void testTierStaleEmergencyFlushThenNonCapableO3DoesNotDuplicate() throws Exception {
        // Regression for the M1a x M1b interaction: a non-snapshot-capable, lead-eligible
        // view whose tier went stale via an EMERGENCY FLUSH must not re-flush the stale
        // slot's already-durable lead rows on the next forward cycle.
        //
        // Cycle A: both tier slots reader-pinned -> a forward lead publish stalls, so the
        //   emergency flush writes the un-flushed lead straight to disk, sets tierStale, and
        //   zeroes instance.leadRowCount -- but leaves the published slot STILL stamped with
        //   its now-durable leadRowCount P.
        // Cycle B: a back-dated O3 on a (forced) non-capable view takes o3Replay's
        //   non-capable branch. Its M1b resync must NOT copy the stale slot's P back into
        //   instance.leadRowCount (those P rows are already on disk, not an un-flushed lead).
        // Cycle C: a forward row hits finishLeadRefresh's tierStale branch, whose flushLead
        //   trusts leadRowCount to be the un-flushed lead. Pre-fix, priorLead = P re-flushed
        //   the P rows already written in cycle A -> duplicate rows on disk + size() overcount.
        //
        // ensureLeadEligible gates on designated-timestamp + tier-storable types only, NOT
        // snapshot capability, so a non-capable view genuinely reaches this lead path.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, x INT, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            setCurrentMicros(0L);
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s IN MEMORY 30m START FROM NOW AS " +
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);

            // Pin the flush clock before each cycle so FLUSH EVERY 1s never fires and the
            // lead stays un-flushed in RAM until the emergency flush.
            setCurrentMicros(1_000L);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Cycle 0: build a two-row un-flushed lead in slot A.
                execute("INSERT INTO base (ts, x) VALUES " +
                        "('2026-05-12T00:00:01.000000Z', 1), " +
                        "('2026-05-12T00:00:02.000000Z', 2)");
                drainWalQueue();
                instance.setLastFlushTimeUs(currentMicros);
                drainJob(job);
                drainWalQueue();

                LiveViewInMemoryTier tier = instance.getInMemoryTier();
                Assert.assertNotNull(tier);
                final int pinA = tier.acquireRead();

                // Cycle 1: A is pinned, so this forward publish slow-path swaps to slot B
                // (the lead is now three rows: 01, 02, 03).
                execute("INSERT INTO base (ts, x) VALUES ('2026-05-12T00:00:03.000000Z', 3)");
                drainWalQueue();
                instance.setLastFlushTimeUs(currentMicros);
                drainJob(job);
                drainWalQueue();
                final int pinB = tier.acquireRead();
                Assert.assertNotEquals("both slots must be pinned", pinA, pinB);
                Assert.assertTrue("the published slot must stamp its un-flushed lead",
                        tier.getSlot(tier.getPublishedIdx()).leadRowCount() > 0);

                // Cycle A: both slots pinned -> the forward lead publish stalls and the
                // emergency flush writes rows 01-04 to disk, sets tierStale, and zeroes
                // instance.leadRowCount. The published slot keeps its now-durable lead stamp.
                execute("INSERT INTO base (ts, x) VALUES ('2026-05-12T00:00:04.000000Z', 4)");
                drainWalQueue();
                instance.setLastFlushTimeUs(currentMicros);
                drainJob(job);
                drainWalQueue();
                Assert.assertTrue("emergency flush must mark the tier stale", instance.isTierStale());
                Assert.assertEquals("emergency flush zeroes instance.leadRowCount", 0, instance.getLeadRowCount());
                Assert.assertTrue("the stale slot still stamps its now-durable lead",
                        tier.getSlot(tier.getPublishedIdx()).leadRowCount() > 0);

                tier.releaseRead(pinA);
                tier.releaseRead(pinB);

                // Force the runtime-non-capable state so the next O3 takes o3Replay's
                // non-capable branch (the M1b resync path).
                instance.setSnapshotCapability(false);

                // Cycle B: a back-dated O3 -> non-capable branch. The M1b resync must skip
                // the tierStale slot; instance.leadRowCount must stay 0 (pre-fix it was
                // re-armed to the stale slot's 3).
                execute("INSERT INTO base (ts, x) VALUES ('2026-05-12T00:00:00.000000Z', 99)");
                drainWalQueue();
                instance.setLastFlushTimeUs(currentMicros);
                drainJob(job);
                drainWalQueue();
                Assert.assertEquals(
                        "a tierStale slot's stamped lead is already on disk; M1b must not re-arm leadRowCount from it",
                        0, instance.getLeadRowCount()
                );

                // Cycle C: a forward row hits the tierStale branch. Pre-fix priorLead = 3
                // re-flushed rows 01-03 as duplicates.
                execute("INSERT INTO base (ts, x) VALUES ('2026-05-12T00:00:05.000000Z', 5)");
                drainWalQueue();
                instance.setLastFlushTimeUs(currentMicros);
                drainJob(job);
                drainWalQueue();
            }

            // The emergency-flushed rows 01, 02, 03 must each appear exactly once, so the
            // count over them is 3. Pre-fix the cycle-C tierStale re-flush wrote them a
            // second time (count = 6).
            assertQuery("SELECT count() n FROM lv WHERE x >= 1 AND x <= 3")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            n
                            3
                            """);
        });
    }

    @Test
    public void testNormalFlushRestampFailThenNonCapableO3DoesNotDuplicate() throws Exception {
        // Sibling of testTierStaleEmergencyFlushThenNonCapableO3DoesNotDuplicate: the
        // SAME on-disk duplication reached through a NORMAL cadence flush whose restamp
        // CAS fails instead of an emergency flush. When one reader pins the published
        // slot across a normal flush, restampSlotAfterFlush's 0 -> -1 CAS loses, so the
        // slot keeps its now-durable leadRowCount stamp -- but a normal flush never sets
        // tierStale. An o3Replay non-capable resync gated only on !tierStale would then
        // re-arm instance.leadRowCount from that durable stamp, and the next flush would
        // re-flush the already-durable rows as on-disk duplicates. The resync instead
        // gates on the slot's stamped seqTxn still matching the applied disk seqTxn,
        // which excludes this stale-stamped slot as well as the tierStale one.
        //
        // Cycle 0: build a two-row un-flushed lead in the published slot.
        // Cycle A: pin the published slot, then a fully-filtered commit (0 output rows)
        //   fires the cadence flush without a publish/swap -> the same slot stays
        //   published, its restamp CAS fails, and tierStale stays FALSE.
        // Cycle B: a back-dated O3 on a (forced) non-capable view. The resync must NOT
        //   re-arm instance.leadRowCount from the stale-stamped slot.
        // Cycle C: a forward row + flush must not re-flush rows 01-02.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, x INT, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            setCurrentMicros(0L);
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s IN MEMORY 30m START FROM NOW AS " +
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base WHERE x > 0");
            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);

            setCurrentMicros(1_000L);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Cycle 0: build a two-row un-flushed lead in the published slot.
                execute("INSERT INTO base (ts, x) VALUES " +
                        "('2026-05-12T00:00:01.000000Z', 1), " +
                        "('2026-05-12T00:00:02.000000Z', 2)");
                drainWalQueue();
                instance.setLastFlushTimeUs(currentMicros); // suppress the cadence flush
                drainJob(job);
                drainWalQueue();

                LiveViewInMemoryTier tier = instance.getInMemoryTier();
                Assert.assertNotNull(tier);
                Assert.assertEquals("two-row un-flushed lead", 2, instance.getLeadRowCount());
                final int publishedIdx = tier.getPublishedIdx();

                // Pin the published slot so the upcoming NORMAL flush's restamp CAS fails.
                final int pin = tier.acquireRead();

                // Cycle A: a fully-filtered commit (x <= 0 -> 0 output rows) advances head
                // so refreshInstance runs and the cadence flush fires, but there is no
                // publish/swap, so the SAME slot stays published. flushLead writes the 2
                // lead rows to disk and zeroes instance.leadRowCount; restampSlotAfterFlush's
                // CAS fails (slot pinned), so the slot keeps its now-durable leadRowCount=2
                // stamp, and a normal flush never sets tierStale.
                instance.setLastFlushTimeUs(Numbers.LONG_NULL); // force the flush due
                execute("INSERT INTO base (ts, x) VALUES ('2026-05-12T00:00:03.000000Z', -1)");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();
                Assert.assertEquals("published slot unchanged", publishedIdx, tier.getPublishedIdx());
                Assert.assertFalse("a normal flush never sets tierStale", instance.isTierStale());
                Assert.assertEquals("normal flush zeroes instance.leadRowCount", 0, instance.getLeadRowCount());
                Assert.assertTrue("the slot keeps its now-durable lead stamp (restamp CAS failed)",
                        tier.getSlot(tier.getPublishedIdx()).leadRowCount() > 0);

                tier.releaseRead(pin);

                // Force the runtime-non-capable state so the next O3 takes o3Replay's
                // non-capable branch (the resync path).
                instance.setSnapshotCapability(false);

                // Cycle B: a back-dated O3 -> non-capable branch. The slot's stamped
                // seqTxn no longer matches the applied disk seqTxn (the normal flush
                // advanced disk while the restamp CAS failed), so the resync must leave
                // instance.leadRowCount at 0 -- those rows are already durable.
                instance.setLastFlushTimeUs(currentMicros); // suppress the flush this cycle
                execute("INSERT INTO base (ts, x) VALUES ('2026-05-12T00:00:00.000000Z', 99)");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();
                Assert.assertEquals(
                        "a stale-stamped slot's lead is already on disk; the resync must not re-arm leadRowCount",
                        0, instance.getLeadRowCount()
                );

                // Cycle C: a forward row + flush. Pre-fix, priorLead = 2 re-flushed rows
                // 01-02 as duplicates.
                instance.setLastFlushTimeUs(Numbers.LONG_NULL);
                execute("INSERT INTO base (ts, x) VALUES ('2026-05-12T00:00:05.000000Z', 5)");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();
            }

            // Rows 01 and 02 must each appear exactly once (count = 2). Pre-fix the
            // cycle-C re-flush wrote them a second time (count = 4).
            assertQuery("SELECT count() n FROM lv WHERE x >= 1 AND x <= 2")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            n
                            2
                            """);
        });
    }

    @Test
    public void testO3ReplayRebuildOracleSurvivesRestart() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, x INT, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            // Pin the CREATE clock below the data so the non-seed floor admits
            // every row, including the back-dated O3 row.
            setCurrentMicros(0L);
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 30m START FROM NOW AS " +
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base (ts, x) VALUES " +
                        "('2026-05-12T00:00:01.000000Z', 1), " +
                        "('2026-05-12T00:00:02.000000Z', 2), " +
                        "('2026-05-12T00:00:03.000000Z', 3)");
                drainWalQueue();
                setCurrentMicros(250_000L);
                drainJob(job);
                drainWalQueue();

                // A back-dated row forces an O3 head-miss replay (REPLACE_RANGE)
                // that rebuilds the in-mem tier from the rewritten LV table.
                LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(instance);
                instance.setLastFlushTimeUs(Numbers.LONG_NULL);
                execute("INSERT INTO base (ts, x) VALUES ('2026-05-12T00:00:00.000000Z', 4)");
                drainWalQueue();
                setCurrentMicros(500_000L);
                drainJob(job);
                drainWalQueue();
            }

            // The rebuilt tier (pre-restart) serves Mode B and agrees with disk-only.
            assertModeBMatchesDiskOnly("SELECT * FROM lv");

            // Simulated restart: drop the in-memory registry (and its tier) and
            // rebuild it from on-disk state. The O3-rewritten rows live in the LV
            // table, so the re-read must still match the recompute.
            engine.getLiveViewRegistry().clear();
            engine.buildViewGraphs();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Settle the restored view (rehydrate window state from the head
                // checkpoint), then ingest one in-order row so the fresh tier repopulates
                // through the normal publish path post-restart.
                setCurrentMicros(750_000L);
                drainJob(job);
                drainWalQueue();
                LiveViewInstance restored = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(restored);
                restored.setLastFlushTimeUs(Numbers.LONG_NULL);
                execute("INSERT INTO base (ts, x) VALUES ('2026-05-12T00:00:04.000000Z', 5)");
                drainWalQueue();
                setCurrentMicros(1_000_000L);
                drainJob(job);
                drainWalQueue();
            }

            // Post-restart reads agree with disk-only across the restart boundary,
            // and the LV's content reflects the O3 re-sequencing plus the new row.
            assertModeBMatchesDiskOnly("SELECT * FROM lv");
            assertQuery("SELECT ts, x, rn FROM lv ORDER BY ts")
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tx\trn
                            2026-05-12T00:00:00.000000Z\t4\t1
                            2026-05-12T00:00:01.000000Z\t1\t2
                            2026-05-12T00:00:02.000000Z\t2\t3
                            2026-05-12T00:00:03.000000Z\t3\t4
                            2026-05-12T00:00:04.000000Z\t5\t5
                            """);
        });
    }

    @Test
    public void testO3ReplayRebuildBoundsToInMemoryWindow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, x INT, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            // Pin the CREATE clock below the data so the non-seed floor admits
            // every row, including the back-dated O3 row.
            setCurrentMicros(0L);
            // A tight 2s IN MEMORY window: after O3 the rewritten LV table spans
            // two day-partitions, but only the recent 2s suffix is resident.
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 2s START FROM NOW AS " +
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            final IntList openedLvPartitions = new IntList();

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Cycle 1: four in-order rows on day 2026-05-12.
                execute("INSERT INTO base (ts, x) VALUES " +
                        "('2026-05-12T00:00:00.000000Z', 1), " +
                        "('2026-05-12T00:00:01.000000Z', 2), " +
                        "('2026-05-12T00:00:02.000000Z', 3), " +
                        "('2026-05-12T00:00:03.000000Z', 4)");
                drainWalQueue();
                setCurrentMicros(250_000L);
                drainJob(job);
                drainWalQueue();

                // O3: a row back-dated onto the previous day forces a head-miss
                // replay that rewrites the LV table across both day-partitions.
                instance.setLastFlushTimeUs(Numbers.LONG_NULL);
                execute("INSERT INTO base (ts, x) VALUES ('2026-05-11T23:59:59.000000Z', 5)");
                drainWalQueue();
                engine.releaseAllReaders();
                engine.setReaderListener((reader, partitionIndex) -> {
                    if (instance.getLiveViewToken().equals(reader.getTableToken())) {
                        openedLvPartitions.add(partitionIndex);
                    }
                });
                setCurrentMicros(500_000L);
                try {
                    drainJob(job);
                } finally {
                    engine.setReaderListener(null);
                }
                drainWalQueue();
            }

            Assert.assertEquals("O3 tier rebuild must open only retained LV partitions",
                    "[1]", openedLvPartitions.toString());

            // The rebuild's tail read skips the 2026-05-11 partition entirely
            // (its newest row is below maxTs - 2s) and binary-searches the
            // 2026-05-12 partition for the window's lower edge (00:00:01), so the
            // slot holds only the recent three rows, not all five.
            LiveViewInMemoryTier tier = instance.getInMemoryTier();
            Assert.assertNotNull(tier);
            Assert.assertEquals(
                    "rebuilt slot holds only the IN MEMORY window suffix",
                    3,
                    tier.getSlot(tier.getPublishedIdx()).rowCount()
            );

            InnerRead modeB = readInner("SELECT * FROM lv");
            Assert.assertTrue("post-O3 cursor must regain Mode B", modeB.routingEligible);
            Assert.assertEquals("in-mem serves only the recent suffix", 3, modeB.inMemRowsServed);

            assertModeBMatchesDiskOnly("SELECT * FROM lv");
            // Disk serves the two below-seam rows, the tier the three above it.
            assertQuery("SELECT ts, x, rn FROM lv ORDER BY ts")
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tx\trn
                            2026-05-11T23:59:59.000000Z\t5\t1
                            2026-05-12T00:00:00.000000Z\t1\t2
                            2026-05-12T00:00:01.000000Z\t2\t3
                            2026-05-12T00:00:02.000000Z\t3\t4
                            2026-05-12T00:00:03.000000Z\t4\t5
                            """);
        });
    }

    @Test
    public void testO3ReplayRebuildRegainsModeB() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, x INT, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            // Pin the CREATE clock below the data so the non-seed floor admits
            // every row, including the back-dated O3 row.
            setCurrentMicros(0L);
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 30m START FROM NOW AS " +
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Cycle 1: three in-order rows, forward-appended; the tier is
                // populated and the O3 watermark advances to the newest ts.
                execute("INSERT INTO base (ts, x) VALUES " +
                        "('2026-05-12T00:00:01.000000Z', 1), " +
                        "('2026-05-12T00:00:02.000000Z', 2), " +
                        "('2026-05-12T00:00:03.000000Z', 3)");
                drainWalQueue();
                setCurrentMicros(250_000L);
                drainJob(job);
                drainWalQueue();

                // Cycle 2: a back-dated row below the watermark forces an O3 replay
                // (head-miss - any head's maxTs >= the late row's ts), rewriting
                // the LV table via REPLACE_RANGE and rebuilding the in-mem tier.
                instance.setLastFlushTimeUs(Numbers.LONG_NULL);
                execute("INSERT INTO base (ts, x) VALUES ('2026-05-12T00:00:00.000000Z', 4)");
                drainWalQueue();
                setCurrentMicros(500_000L);
                drainJob(job);
                drainWalQueue();
            }

            // The rebuild repopulated the tier from the rewritten LV table: a
            // cursor opened right after the O3 cycle regains Mode B and serves the
            // whole window (all four rows fit the 30m IN MEMORY window).
            InnerRead modeB = readInner("SELECT * FROM lv");
            Assert.assertTrue("post-O3 cursor must regain Mode B", modeB.routingEligible);
            Assert.assertEquals("rebuilt tier serves the whole window", 4, modeB.inMemRowsServed);

            assertModeBMatchesDiskOnly("SELECT * FROM lv");
            // The O3 replay re-sequenced the rows; the rebuilt tier reflects it.
            assertQuery("SELECT ts, x, rn FROM lv ORDER BY ts")
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tx\trn
                            2026-05-12T00:00:00.000000Z\t4\t1
                            2026-05-12T00:00:01.000000Z\t1\t2
                            2026-05-12T00:00:02.000000Z\t2\t3
                            2026-05-12T00:00:03.000000Z\t3\t4
                            """);
        });
    }

    @Test
    public void testO3ReplayRebuildStagesEveryTierColumnType() throws Exception {
        // rebuildInMemoryTier -> stageInMemoryWindowFromDisk copies the LV table's IN MEMORY
        // window back into the staging buffer column-major: one memcpy per fixed-width column
        // over the partition's whole row range, and a per-row re-append for the var-size ones.
        // The memcpy is sound only because a native column file and the staging buffer place a
        // fixed-width value at the same row * size offset - for EVERY type the tier stores,
        // including the wide ones (LONG256 / DECIMAL256 at row << 5, UUID / DECIMAL128 at
        // row << 4) and the sub-int ones (CHAR at row << 1, BOOLEAN / BYTE / DECIMAL8 at row).
        // Project all of them through one view and force an O3 replay so the rebuild stages
        // every column from disk. A stride or byte-order mismatch in any single column shows up
        // as the tier read diverging from the disk-only read, or from a from-scratch recompute.
        assertMemoryLeak(() -> {
            // Derive the base schema from the rnd_* outputs themselves (an empty CTAS), so the
            // column types cannot drift from the values the INSERT below generates.
            execute("CREATE TABLE base AS (" + everyTierTypeSelect(0, 0) + ") " +
                    "TIMESTAMP(ts) PARTITION BY DAY WAL");
            // Pin the CREATE clock below the data so the non-seed floor admits every row,
            // including the back-dated O3 row.
            setCurrentMicros(0L);
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 30m START FROM NOW AS " +
                    "SELECT " + everyTierTypeColumns() + ", count(*) OVER (PARTITION BY pg ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Cycle 1: four in-order rows, forward-appended; the tier is populated and the
                // O3 watermark advances to the newest ts.
                execute("INSERT INTO base " + everyTierTypeSelect(1_000_000L, 4));
                drainWalQueue();
                setCurrentMicros(250_000L);
                drainJob(job);
                drainWalQueue();

                // Cycle 2: two back-dated rows below the watermark force an O3 replay, which
                // rewrites the LV table via REPLACE_RANGE and rebuilds the in-mem tier from
                // disk - the stager under test.
                instance.setLastFlushTimeUs(Numbers.LONG_NULL);
                execute("INSERT INTO base " + everyTierTypeSelect(0L, 2));
                drainWalQueue();
                setCurrentMicros(500_000L);
                drainJob(job);
                drainWalQueue();
            }

            // The rebuilt tier must serve the whole window (all six rows fit IN MEMORY 30m)
            // and agree with disk column for column.
            InnerRead modeB = readInner("SELECT * FROM lv");
            Assert.assertTrue("post-O3 cursor must regain Mode B", modeB.routingEligible);
            Assert.assertEquals("rebuilt tier serves the whole window", 6, modeB.inMemRowsServed);
            assertModeBMatchesDiskOnly("SELECT * FROM lv");
            assertLvMatchesOracle("SELECT * FROM lv",
                    "SELECT *, row_number() OVER () AS rn FROM base");
            // The oracle above passes even when every refresh cycle throws, because
            // handleRefreshFailure recomputes the window from the applied base and the
            // recompute is what the oracle compares against. Pin the incremental path.
            assertNoRefreshFaults("lv");
        });
    }

    @Test
    public void testDedupOverlapRebuildUsesOwnSchemaNotSiblingViews() throws Exception {
        // C2 regression. The staging buffer (stagingBuffer / stagingColumnTypes in
        // LiveViewRefreshJob) is a per-WORKER field shared across every view a
        // refresh worker serves, reshaped only in ensureStagingAndTier. The dedup
        // overlap branch of drainAppliedBase used to run o3Replay ->
        // rebuildInMemoryTier BEFORE calling ensureStagingAndTier, so it staged
        // THIS view's LV disk columns through whatever schema the worker last served
        // (a sibling view), then stamped the rebuilt slot with the current disk
        // seqTxn - so the read fence held and the tier served corrupt rows.
        //
        // Two views on one job with the SAME output column count but a different
        // type at column index 1 (DOUBLE for the victim, INT for the sibling). Same
        // count means the stale-schema stager does not fault on an index mismatch;
        // the wider-victim (8 bytes) read through the narrower sibling stride (4
        // bytes) corrupts the val column silently. Drive the sibling last so the
        // shared staging buffer holds its INT shape, then force the dedup view onto
        // the overlap rebuild with a below-frontier UPSERT. Pre-fix the rebuilt
        // tier's val column diverges from disk; post-fix the up-front reshape makes
        // the rebuild read the victim's own DOUBLE schema.
        assertMemoryLeak(() -> {
            // Victim: DOUBLE val over a DEDUP base -> the coupled applied-reader path.
            execute("CREATE TABLE base_a (sym SYMBOL, val DOUBLE, ts TIMESTAMP) " +
                    "TIMESTAMP(ts) PARTITION BY HOUR WAL DEDUP UPSERT KEYS(ts, sym)");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s IN MEMORY 30m START FROM NOW AS " +
                    "SELECT sym, val, ts, count(*) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base_a");
            // Sibling: INT at the same column index, same total column count.
            execute("CREATE TABLE base_b (sym SYMBOL, val INT, ts TIMESTAMP) " +
                    "TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("CREATE LIVE VIEW lvb FLUSH EVERY 1s IN MEMORY 30m START FROM NOW AS " +
                    "SELECT sym, val, ts, count(*) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base_b");

            LiveViewInstance instanceA = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instanceA);

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Cycle 1: the victim's initial forward append. Flushes 3 rows to the
                // LV table, populates the tier, and sets the frontier to ts=03.
                execute("INSERT INTO base_a (sym, val, ts) VALUES " +
                        "('a', 10.0, '2026-01-01T00:00:01.000000Z'), " +
                        "('a', 20.0, '2026-01-01T00:00:02.000000Z'), " +
                        "('a', 30.0, '2026-01-01T00:00:03.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();

                // Cycle 2: refresh the SIBLING. Its ensureStagingAndTier reshapes the
                // shared worker staging buffer to the INT schema - the stale shape the
                // victim's overlap rebuild must NOT reuse.
                setCurrentMicros(2_000_000L);
                execute("INSERT INTO base_b (sym, val, ts) VALUES " +
                        "('a', 1, '2026-01-01T00:00:01.000000Z'), " +
                        "('a', 2, '2026-01-01T00:00:02.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();

                // Cycle 3: a below-frontier dedup UPSERT on base_a (ts=02, val 20 ->
                // 999) forces the victim onto drainAppliedBase's overlap branch ->
                // o3Replay -> rebuildInMemoryTier. The disk REPLACE_RANGE is correct
                // either way; only the in-mem rebuild reads the staging schema, which
                // is still the sibling's INT shape until the fix reshapes it.
                setCurrentMicros(4_000_000L);
                execute("INSERT INTO base_a (sym, val, ts) VALUES ('a', 999.0, '2026-01-01T00:00:02.000000Z')");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();
            }

            // A cursor opened right after the overlap rebuild routes through the tier:
            // the slot was stamped with the current disk seqTxn, so the fence holds.
            InnerRead afterOverlap = readInner("SELECT * FROM lv");
            Assert.assertTrue("overlap rebuild must keep the tier routable", afterOverlap.routingEligible);
            Assert.assertTrue("the rebuilt tier must serve in-mem rows", afterOverlap.inMemRowsServed > 0);

            // The served tier must equal disk (fence forced off). Pre-fix the DOUBLE
            // val column was staged through the sibling's INT stride, so they diverge.
            assertModeBMatchesDiskOnly("SELECT * FROM lv");
            // ... and equal a from-scratch recompute over the post-dedup base.
            assertLvMatchesOracle("SELECT * FROM lv",
                    "SELECT sym, val, ts, count(*) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base_a");

            assertQuery("SELECT sym, val, ts, rn FROM lv ORDER BY ts")
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            sym\tval\tts\trn
                            a\t10.0\t2026-01-01T00:00:01.000000Z\t1
                            a\t999.0\t2026-01-01T00:00:02.000000Z\t2
                            a\t30.0\t2026-01-01T00:00:03.000000Z\t3
                            """);
        });
    }

    @Test
    public void testToTopReReadIsConsistent() throws Exception {
        assertMemoryLeak(() -> {
            createSeamSplitLv();
            try (RecordCursorFactory factory = select("SELECT * FROM lv")) {
                LiveViewRecordCursorFactory lvf = unwrapLvFactory(factory);
                try (LiveViewRecordCursor cursor = (LiveViewRecordCursor) lvf.getCursor(sqlExecutionContext)) {
                    RecordMetadata md = lvf.getMetadata();
                    StringSink first = new StringSink();
                    println(md, cursor, first);
                    long firstServed = cursor.inMemRowsServed();
                    Assert.assertTrue("first pass must serve in-mem rows", firstServed > 0);

                    cursor.toTop();
                    StringSink second = new StringSink();
                    println(md, cursor, second);

                    Assert.assertEquals("toTop re-read must reproduce the first pass", first.toString(), second.toString());
                    // The counter is cumulative, so the second pass doubles it.
                    Assert.assertEquals(2 * firstServed, cursor.inMemRowsServed());
                }
            }
        });
    }

    @Test
    public void testServesUnflushedLeadFromRam() throws Exception {
        assertMemoryLeak(() -> {
            buildFlushedPlusLead();

            // The tier leads disk: the cursor serves the 2 un-flushed lead rows
            // from RAM on top of the 3 applied rows. The whole 30m window is
            // resident, so all 5 rows come from the slot, but 2 are the lead.
            InnerRead lead = readInner("SELECT * FROM lv");
            Assert.assertTrue("lead read must be routing-eligible", lead.routingEligible);
            Assert.assertEquals("all rows served from the tier", 5, lead.inMemRowsServed);
            Assert.assertEquals("two un-flushed lead rows served from RAM", 2, lead.leadRowsServed);

            // Differential oracle: the lead read equals a from-scratch recompute
            // over the base table. printSql preserves the tier; assertQuery cannot
            // be used here because its battery calls engine.clear() up front, which
            // drops the LV registry entry and with it the un-flushed lead.
            assertLvMatchesOracle("SELECT * FROM lv",
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");

            // Forcing the tier off (stamp mismatch) drops to the applied prefix:
            // disk holds only the 3 flushed rows, not the lead.
            assertDiskOnlyMatchesOracle("SELECT * FROM lv",
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base LIMIT 3");
        });
    }

    @Test
    public void testFilteredReadFiltersUnflushedLead() throws Exception {
        // Regression guard for a filter-bypass concern flagged in review: does a
        // WHERE over an LV skip tier rows (the disk-backed overlap and the
        // un-flushed lead served from RAM) and over-return them?
        //
        // It does not, and cannot, with the current pushdown rules. A predicate that
        // an LV read cannot turn into an intrinsic index scan (LV tables never carry
        // an index) stays in the residual ScanFactoryGenerator leaves and is applied by a Filter node
        // wrapping the LiveView; the base cursor the LiveView routes through is an
        // unfiltered full forward scan. So every row the tier yields - overlap AND
        // lead - passes through the outer filter. (A timestamp-interval predicate is
        // the one shape pushed under the tier, and the routing fence disables tier
        // routing for it; a backward LATEST BY scan is disabled by the ascending-scan
        // fence.) This test pins that a filtered read matches a from-scratch oracle
        // and never leaks a non-matching tier row, including a lead-only symbol.
        assertMemoryLeak(() -> {
            buildSymbolFlushedPlusLead();

            // The tier is actively leading disk: 5 rows resident, 2 of them the
            // un-flushed lead (cc @ rn=4, bb @ rn=5). This is the state under which a
            // filter bypass would surface as over-returned tier rows.
            InnerRead lead = readInner("SELECT * FROM lv");
            Assert.assertTrue("lead read must be routing-eligible", lead.routingEligible);
            Assert.assertEquals("all rows served from the tier", 5, lead.inMemRowsServed);
            Assert.assertEquals("two un-flushed lead rows served from RAM", 2, lead.leadRowsServed);

            // The read keeps the designated timestamp so it routes through the tier
            // and serves the lead; a timestamp-pruned projection (e.g. SELECT g) would
            // fence to disk-only and never see the lead. g='bb' matches one disk-overlap row
            // (rn=2) and one un-flushed lead row (rn=5). rn=5 lives only in RAM, so
            // its presence in the filtered output proves the lead is both served AND
            // filtered; the aa/cc rows must be dropped even though the tier serves
            // every one of them from RAM. Differential oracle (a from-scratch recompute
            // over base) plus an explicit expectation. printSql, not assertQuery: the
            // latter's battery clears the engine and drops the un-flushed lead.
            assertLvMatchesOracle("SELECT * FROM lv WHERE g = 'bb'",
                    "SELECT * FROM (SELECT ts, g, count(*) OVER (PARTITION BY pg ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base) WHERE g = 'bb'");
            StringSink bb = new StringSink();
            printSql("SELECT * FROM lv WHERE g = 'bb'", bb);
            Assert.assertEquals("""
                    ts\tg\trn
                    2026-05-12T00:00:02.000000Z\tbb\t2
                    2026-05-12T00:00:05.000000Z\tbb\t5
                    """, bb.toString());

            // A lead-only symbol ('cc', first seen in the un-flushed lead) is returned
            // through the filter - the freshest match, correctly filtered.
            StringSink cc = new StringSink();
            printSql("SELECT * FROM lv WHERE g = 'cc'", cc);
            Assert.assertEquals("""
                    ts\tg\trn
                    2026-05-12T00:00:04.000000Z\tcc\t4
                    """, cc.toString());

            // A disk-only symbol ('aa', never in the lead) returns just its overlap rows.
            StringSink aa = new StringSink();
            printSql("SELECT * FROM lv WHERE g = 'aa'", aa);
            Assert.assertEquals("""
                    ts\tg\trn
                    2026-05-12T00:00:01.000000Z\taa\t1
                    2026-05-12T00:00:03.000000Z\taa\t3
                    """, aa.toString());
        });
    }

    @Test
    public void testArrayDimLengthServedFromRam() throws Exception {
        // dim_length() reaches MergedRecord.getArrayDimLen, which DelegatingRecord
        // otherwise delegates hard to the disk record - unlike Record's own default,
        // which routes through the virtual getArray the merge record does override.
        // Two distinct failures follow, and the lead rows carry dimension lengths that
        // differ from the last disk row's so both are visible:
        //   - forward: every tier-served row reports the last disk row's length;
        //   - ORDER BY ts DESC: the slot band is served before the disk cursor is ever
        //     positioned, so the delegated read dereferences a null aux address.
        // The page-frame path answers correctly either way, so the two read paths on
        // the same query must agree with the base oracle.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, a1 DOUBLE[], a2 DOUBLE[][], g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            setCurrentMicros(0L);
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s IN MEMORY 30m START FROM NOW AS " +
                    "SELECT ts, a1, a2, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1_000_000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Cycle 1: three flushed rows on disk, last one of length 3.
                execute("INSERT INTO base (ts, a1, a2) VALUES " +
                        "('2026-05-12T00:00:01.000000Z', ARRAY[1.0, 2.0], ARRAY[[10.0, 11.0], [12.0, 13.0]]), " +
                        "('2026-05-12T00:00:02.000000Z', ARRAY[3.0], ARRAY[[14.0]]), " +
                        "('2026-05-12T00:00:03.000000Z', ARRAY[4.0, 5.0, 6.0], ARRAY[[15.0, 16.0]])");
                drainWalQueue();
                drainJob(job); // clock 0: first tick flushes the batch to disk

                // Cycle 2: a 2-row un-flushed lead. Every length differs from the last
                // disk row's, so a delegated read is visibly wrong rather than
                // accidentally right, and the NULL row must report NULL not inherit one.
                execute("INSERT INTO base (ts, a1, a2) VALUES " +
                        "('2026-05-12T00:00:04.000000Z', ARRAY[7.0, 8.0, 9.0, 10.0], ARRAY[[17.0], [18.0], [19.0]]), " +
                        "('2026-05-12T00:00:05.000000Z', NULL, NULL)");
                drainWalQueue();
                drainJob(job); // clock still 0: refresh the lead, no flush
            }

            // dim 2 of a DOUBLE[][] pins the 1-based dim -> 0-based getDimLen conversion:
            // an off-by-one reads the wrong extent here, while ArrayView's own range assert
            // only fires under -ea and so would not catch it in a production build.
            final String projection = "ts, dim_length(a1, 1) AS d1, dim_length(a2, 1) AS d2, dim_length(a2, 2) AS d3";
            assertLvMatchesOracle(
                    "SELECT " + projection + " FROM lv",
                    "SELECT " + projection + " FROM base"
            );
            assertLvMatchesOracle(
                    "SELECT " + projection + " FROM lv ORDER BY ts DESC",
                    "SELECT " + projection + " FROM base ORDER BY ts DESC"
            );
        });
    }

    @Test
    public void testArrayPassthroughServesLeadFromRam() throws Exception {
        // Passthrough DOUBLE[] output column: the tier carries the raw arrays from
        // RAM via ArrayTypeDriver, so an array LV gets the same lead-serving
        // behaviour as a purely-numeric one. Exercises the (data, aux) write path,
        // the flush flyweight, the merge-record getArray accessor, and
        // reset()/footprint end to end across the normal / null cases.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, arr DOUBLE[], g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            setCurrentMicros(0L);
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s IN MEMORY 30m START FROM NOW AS " +
                    "SELECT ts, arr, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Cycle 1: three flushed rows on disk.
                execute("INSERT INTO base (ts, arr) VALUES " +
                        "('2026-05-12T00:00:01.000000Z', ARRAY[1.0, 2.0]), " +
                        "('2026-05-12T00:00:02.000000Z', ARRAY[3.0]), " +
                        "('2026-05-12T00:00:03.000000Z', ARRAY[4.0, 5.0, 6.0])");
                drainWalQueue();
                drainJob(job); // clock 0: first tick flushes the batch to disk

                // Cycle 2: a 2-row un-flushed lead within FLUSH EVERY. One lead row
                // carries NULL.
                execute("INSERT INTO base (ts, arr) VALUES " +
                        "('2026-05-12T00:00:04.000000Z', ARRAY[7.0, 8.0]), " +
                        "('2026-05-12T00:00:05.000000Z', NULL)");
                drainWalQueue();
                drainJob(job); // clock still 0: refresh the lead, no flush
            }

            // The tier leads disk: all 5 rows are resident, 2 of them the lead.
            InnerRead lead = readInner("SELECT * FROM lv");
            Assert.assertTrue("var-size lead read must be routing-eligible", lead.routingEligible);
            Assert.assertEquals("all rows served from the tier", 5, lead.inMemRowsServed);
            Assert.assertEquals("two un-flushed lead rows served from RAM", 2, lead.leadRowsServed);

            // size() folds the lead on top of the applied disk prefix.
            try (
                    RecordCursorFactory factory = select("SELECT * FROM lv");
                    LiveViewRecordCursor cursor = openLvCursor(factory)
            ) {
                Assert.assertTrue(cursor.isRoutingEligible());
                Assert.assertEquals("size() = applied rows on disk + un-flushed lead", 5, cursor.size());
            }

            // Differential oracle: the in-mem read (incl. the lead's arrays and the
            // NULL row) equals a from-scratch recompute over base.
            assertLvMatchesOracle("SELECT * FROM lv",
                    "SELECT ts, arr, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");

            // Forcing the tier off drops to the applied prefix: the lead's arrays are
            // absent from disk.
            assertDiskOnlyMatchesOracle("SELECT * FROM lv",
                    "SELECT ts, arr, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base LIMIT 3");

            // A flush lands the lead on disk; the tier read then equals the
            // disk-only read byte for byte.
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                setCurrentMicros(1_000_000L);
                drainJob(job);
            }
            drainWalQueue();
            assertModeBMatchesDiskOnly("SELECT * FROM lv");
        });
    }

    @Test
    public void testArrayElementFilterServedFromRamModeB() throws Exception {
        // A WHERE predicate on an array element - a1[i] / a2[i][j] - reaches
        // MergedRecord.getArrayDouble1d2d, the direct-index fast path
        // DoubleArrayAccessFunctionFactory takes when the array argument is a column
        // read straight off the routed cursor's record. (A projected a1[i] instead
        // resolves through the whole-array getArray slow path, already covered by
        // testArrayPassthroughServesLeadFromRam; the filter is what forces the
        // element-index override.) The read stays a full-schema projection
        // (SELECT ts, a1, a2, rn) so the seam fence routes it Mode B, and the filter
        // must decode each row's element out of the tier's (data, aux) region: the
        // predicate keeps an un-flushed LEAD row (absent from disk), so a wrong
        // decode - or a fall-back to the disk record - drops or mismatches it against
        // the base oracle. Covers the 1-D element, the 2-D [row][col] element, and
        // the NULL array -> NaN -> predicate-false branch.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, a1 DOUBLE[], a2 DOUBLE[][], g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            setCurrentMicros(0L);
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s IN MEMORY 30m START FROM NOW AS " +
                    "SELECT ts, a1, a2, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Cycle 1: three flushed rows on disk, mixed 1-D and 2-D shapes.
                execute("INSERT INTO base (ts, a1, a2) VALUES " +
                        "('2026-05-12T00:00:01.000000Z', ARRAY[1.0, 2.0, 3.0], ARRAY[[10.0, 11.0], [12.0, 13.0]]), " +
                        "('2026-05-12T00:00:02.000000Z', ARRAY[4.0], ARRAY[[14.0]]), " +
                        "('2026-05-12T00:00:03.000000Z', ARRAY[5.0, 6.0], ARRAY[[15.0, 16.0]])");
                drainWalQueue();
                drainJob(job); // clock 0: first tick flushes the batch to disk

                // Cycle 2: a 2-row un-flushed lead within FLUSH EVERY. One lead row
                // carries NULL arrays (the isNull -> NaN branch).
                execute("INSERT INTO base (ts, a1, a2) VALUES " +
                        "('2026-05-12T00:00:04.000000Z', ARRAY[7.0, 8.0], ARRAY[[17.0, 18.0], [19.0, 20.0]]), " +
                        "('2026-05-12T00:00:05.000000Z', NULL, NULL)");
                drainWalQueue();
                drainJob(job); // clock still 0: refresh the lead, no flush
            }

            // The unfiltered full-schema read routes Mode B and serves the 2-row
            // lead, so a filter over the same read sees the lead rows in RAM.
            InnerRead lead = readInner("SELECT * FROM lv");
            Assert.assertTrue("array-filter base read must be routing-eligible", lead.routingEligible);
            Assert.assertEquals("all rows served from the tier", 5, lead.inMemRowsServed);
            Assert.assertEquals("two un-flushed lead rows served from RAM", 2, lead.leadRowsServed);

            // 1-D element predicate: a1[1] > 4.5 keeps disk-overlap row 3 (a1[1]=5)
            // and lead row 4 (a1[1]=7), and drops the NULL-array lead row 5
            // (NaN > 4.5 false). The differential over base proves getArrayDouble1d2d
            // decodes the 1-D element - including the lead row's - out of the tier
            // correctly. Row 4 is un-flushed, so its presence proves the tier fed the
            // filter, not disk.
            // The oracle computes rn over all base rows in a subquery, then filters,
            // so it reproduces the LV's stored rn (a bare row_number() OVER () under a
            // WHERE would renumber the filtered rows and mismatch the materialized rn).
            assertLvMatchesOracle(
                    "SELECT ts, a1, a2, rn FROM lv WHERE a1[1] > 4.5",
                    "SELECT * FROM (SELECT ts, a1, a2, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base) WHERE a1[1] > 4.5");

            // Pin the 1-D element at a non-zero index: a1[2] = 8 matches only lead
            // row 4 (a1=[7,8]). A wrong 1-D offset would read 7 (or NaN) and drop the
            // row, mismatching the oracle.
            assertLvMatchesOracle(
                    "SELECT ts, a1, a2, rn FROM lv WHERE a1[2] = 8.0",
                    "SELECT * FROM (SELECT ts, a1, a2, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base) WHERE a1[2] = 8.0");

            // 2-D element predicate pins the exact value: a2[2][2] = 20 matches only
            // lead row 4 (a2=[[17,18],[19,20]]). The equality catches a wrong 2-D
            // flat-index (a bad stride would read 17 / 18 / 19, none of which equal
            // 20), so a broken row-major decode drops the row and mismatches the
            // oracle. The flushed rows' a2[2][2] are 13 (row 1) and NaN (rows 2 / 3
            // are 1-row so idx0 is out of bounds), and the NULL row is NaN.
            assertLvMatchesOracle(
                    "SELECT ts, a1, a2, rn FROM lv WHERE a2[2][2] = 20.0",
                    "SELECT * FROM (SELECT ts, a1, a2, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base) WHERE a2[2][2] = 20.0");

            // Forcing the tier off drops the lead: the disk-only scan holds only the
            // 3 flushed rows, none of which have a2[2][2] = 20, so the result is
            // empty. Contrast with the Mode B read above (which returns lead row 4) -
            // that difference is exactly the row the override decoded out of RAM.
            // The oracle's predicate is deliberately unsatisfiable (no row carries
            // 99999.0), which is how it yields the empty expected result. The
            // literal keeps no thousands separator on purpose: QuestDB parses
            // underscores in integer literals but not in floating-point ones, so
            // 99_999.0 is rejected as an invalid constant.
            assertDiskOnlyMatchesOracle(
                    "SELECT ts, a1, a2, rn FROM lv WHERE a2[2][2] = 20.0",
                    "SELECT * FROM (SELECT ts, a1, a2, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base) WHERE a2[2][2] = 99999.0");

            // A flush lands the lead on disk; the Mode B filtered read then equals the
            // disk-only filtered read byte for byte.
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                setCurrentMicros(1_000_000L);
                drainJob(job);
            }
            drainWalQueue();
            assertModeBMatchesDiskOnly("SELECT ts, a1, a2, rn FROM lv WHERE a1[1] > 4.5");
        });
    }

    @Test
    public void testStringBinaryPassthroughServesLeadFromRam() throws Exception {
        // Passthrough STRING + BINARY output columns: the tier carries the raw
        // values from RAM, so a var-size LV gets the same lead-serving behaviour as
        // a purely-numeric one. Exercises the (data, aux) write path, the flush
        // flyweight, the merge-record accessors, and reset()/footprint end to end.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, s STRING, b BINARY, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            setCurrentMicros(0L);
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s IN MEMORY 30m START FROM NOW AS " +
                    "SELECT ts, s, b, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Cycle 1: three flushed rows on disk (rnd_bin is evaluated once at
                // insert, so the stored bytes are fixed for both reads below).
                execute("INSERT INTO base (ts, s, b) VALUES " +
                        "('2026-05-12T00:00:01.000000Z', 'aaa', rnd_bin(4, 16, 0)), " +
                        "('2026-05-12T00:00:02.000000Z', 'bb', rnd_bin(4, 16, 0)), " +
                        "('2026-05-12T00:00:03.000000Z', 'c', rnd_bin(4, 16, 0))");
                drainWalQueue();
                drainJob(job); // clock 0: first tick flushes the batch to disk

                // Cycle 2: a 2-row un-flushed lead within FLUSH EVERY. One lead row
                // carries NULL for both var-size columns.
                execute("INSERT INTO base (ts, s, b) VALUES " +
                        "('2026-05-12T00:00:04.000000Z', 'dddd', rnd_bin(4, 16, 0)), " +
                        "('2026-05-12T00:00:05.000000Z', NULL, NULL)");
                drainWalQueue();
                drainJob(job); // clock still 0: refresh the lead, no flush
            }

            // The tier leads disk: all 5 rows are resident, 2 of them the lead.
            InnerRead lead = readInner("SELECT * FROM lv");
            Assert.assertTrue("var-size lead read must be routing-eligible", lead.routingEligible);
            Assert.assertEquals("all rows served from the tier", 5, lead.inMemRowsServed);
            Assert.assertEquals("two un-flushed lead rows served from RAM", 2, lead.leadRowsServed);

            // size() folds the lead on top of the applied disk prefix.
            try (
                    RecordCursorFactory factory = select("SELECT * FROM lv");
                    LiveViewRecordCursor cursor = openLvCursor(factory)
            ) {
                Assert.assertTrue(cursor.isRoutingEligible());
                Assert.assertEquals("size() = applied rows on disk + un-flushed lead", 5, cursor.size());
            }

            // Differential oracle: the in-mem read (incl. the lead's STRING/BINARY
            // and the NULL row) equals a from-scratch recompute over base.
            assertLvMatchesOracle("SELECT * FROM lv",
                    "SELECT ts, s, b, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");

            // Forcing the tier off drops to the applied prefix: the lead's var-size
            // values are absent from disk.
            assertDiskOnlyMatchesOracle("SELECT * FROM lv",
                    "SELECT ts, s, b, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base LIMIT 3");

            // A flush lands the lead on disk; the tier read then equals the
            // disk-only read byte for byte.
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                setCurrentMicros(1_000_000L);
                drainJob(job);
            }
            drainWalQueue();
            assertModeBMatchesDiskOnly("SELECT * FROM lv");
        });
    }

    @Test
    public void testVarcharPassthroughServesLeadFromRam() throws Exception {
        // Passthrough VARCHAR output column: the tier carries the raw values from
        // RAM via VarcharTypeDriver, so a VARCHAR LV gets the same lead-serving
        // behaviour as a purely-numeric one. Exercises the (data, aux) write path,
        // the flush flyweight, the merge-record accessors, and reset()/footprint end
        // to end across the inlined / split / null cases.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, v VARCHAR, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            setCurrentMicros(0L);
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s IN MEMORY 30m START FROM NOW AS " +
                    "SELECT ts, v, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Cycle 1: three flushed rows on disk. A short inlined value, a long
                // value forced through the split (data-region) path, and an empty.
                execute("INSERT INTO base (ts, v) VALUES " +
                        "('2026-05-12T00:00:01.000000Z', 'aaa'), " +
                        "('2026-05-12T00:00:02.000000Z', 'a long value beyond the inlined prefix'), " +
                        "('2026-05-12T00:00:03.000000Z', '')");
                drainWalQueue();
                drainJob(job); // clock 0: first tick flushes the batch to disk

                // Cycle 2: a 2-row un-flushed lead within FLUSH EVERY. One lead row
                // carries NULL.
                execute("INSERT INTO base (ts, v) VALUES " +
                        "('2026-05-12T00:00:04.000000Z', 'dddd'), " +
                        "('2026-05-12T00:00:05.000000Z', NULL)");
                drainWalQueue();
                drainJob(job); // clock still 0: refresh the lead, no flush
            }

            // The tier leads disk: all 5 rows are resident, 2 of them the lead.
            InnerRead lead = readInner("SELECT * FROM lv");
            Assert.assertTrue("var-size lead read must be routing-eligible", lead.routingEligible);
            Assert.assertEquals("all rows served from the tier", 5, lead.inMemRowsServed);
            Assert.assertEquals("two un-flushed lead rows served from RAM", 2, lead.leadRowsServed);

            // size() folds the lead on top of the applied disk prefix.
            try (
                    RecordCursorFactory factory = select("SELECT * FROM lv");
                    LiveViewRecordCursor cursor = openLvCursor(factory)
            ) {
                Assert.assertTrue(cursor.isRoutingEligible());
                Assert.assertEquals("size() = applied rows on disk + un-flushed lead", 5, cursor.size());
            }

            // Differential oracle: the in-mem read (incl. the lead's VARCHAR and the
            // NULL row) equals a from-scratch recompute over base.
            assertLvMatchesOracle("SELECT * FROM lv",
                    "SELECT ts, v, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");

            // Forcing the tier off drops to the applied prefix: the lead's var-size
            // values are absent from disk.
            assertDiskOnlyMatchesOracle("SELECT * FROM lv",
                    "SELECT ts, v, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base LIMIT 3");

            // A flush lands the lead on disk; the tier read then equals the
            // disk-only read byte for byte.
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                setCurrentMicros(1_000_000L);
                drainJob(job);
            }
            drainWalQueue();
            assertModeBMatchesDiskOnly("SELECT * FROM lv");
        });
    }

    @Test
    public void testLeadSizeAndLimitPushdown() throws Exception {
        assertMemoryLeak(() -> {
            buildFlushedPlusLead(); // disk (applied): ts 01..03; lead (RAM): ts 04,05

            // Full scan: size() = disk.size() + leadRowCount = 5; the read serves
            // all five rows, matching the recompute.
            assertLvMatchesOracle("SELECT * FROM lv",
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            // A head LIMIT inside the overlap never reaches the lead.
            assertLvMatchesOracle("SELECT * FROM lv LIMIT 2",
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base LIMIT 2");
            // A head LIMIT exactly at the overlap/lead boundary.
            assertLvMatchesOracle("SELECT * FROM lv LIMIT 3",
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base LIMIT 3");
            // A head LIMIT crosses the overlap/lead boundary cleanly.
            assertLvMatchesOracle("SELECT * FROM lv LIMIT 4",
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base LIMIT 4");
            // A head LIMIT past size() returns every row, no over-read.
            assertLvMatchesOracle("SELECT * FROM lv LIMIT 10",
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base LIMIT 10");
            // A tail LIMIT uses size() to find the offset, so it lands on the
            // un-flushed lead rows.
            assertLvMatchesOracle("SELECT * FROM lv LIMIT -2",
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base LIMIT -2");
            // A tail LIMIT that crosses the lead/overlap boundary back into disk.
            assertLvMatchesOracle("SELECT * FROM lv LIMIT -4",
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base LIMIT -4");
            // A bounded range LIMIT straddling the overlap/lead boundary.
            assertLvMatchesOracle("SELECT * FROM lv LIMIT 2,5",
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base LIMIT 2,5");
        });
    }

    @Test
    public void testLeadSizeReportsDiskPlusLead() throws Exception {
        // size() must fold the un-flushed lead on top of the disk (applied) row
        // count so a LIMIT pushdown sees every served row. Asserts the raw value
        // in both modes, the disk-only fallback (fence forced off) reporting only
        // the applied prefix.
        assertMemoryLeak(() -> {
            buildFlushedPlusLead(); // disk (applied): 3 rows; lead (RAM): +2 rows

            // Routing-eligible: size() = disk.size() (3) + leadRowCount (2) = 5.
            try (
                    RecordCursorFactory factory = select("SELECT * FROM lv");
                    LiveViewRecordCursor cursor = openLvCursor(factory)
            ) {
                Assert.assertTrue("lead read must be routing-eligible", cursor.isRoutingEligible());
                Assert.assertEquals("size() = applied rows on disk + un-flushed lead", 5, cursor.size());
            }

            // Disk-only (both slot stamps mismatched): size() reports only the
            // applied prefix on disk - the lead is invisible.
            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            LiveViewInMemoryTier tier = instance.getInMemoryTier();
            Assert.assertNotNull(tier);
            long s0 = tier.getSlot(0).lvSeqTxn();
            long s1 = tier.getSlot(1).lvSeqTxn();
            tier.getSlot(0).setLvSeqTxn(mismatch(s0));
            tier.getSlot(1).setLvSeqTxn(mismatch(s1));
            try (
                    RecordCursorFactory factory = select("SELECT * FROM lv");
                    LiveViewRecordCursor cursor = openLvCursor(factory)
            ) {
                Assert.assertFalse("stamp mismatch must fence disk-only", cursor.isRoutingEligible());
                Assert.assertEquals("disk-only size() = applied prefix only", 3, cursor.size());
            } finally {
                tier.getSlot(0).setLvSeqTxn(s0);
                tier.getSlot(1).setLvSeqTxn(s1);
            }
        });
    }

    @Test
    public void testFullEvictionKeepsSameTsOverlapRow() throws Exception {
        // C4 regression: a full in-memory eviction (the whole overlap ages out and
        // only the un-flushed lead survives) must not drop a disk-backed overlap
        // row that shares the lead's minimum timestamp. Such an additive same-ts
        // frontier row is admitted because the O3 trigger is a strict
        // below-frontier compare (txnMinTs < latestSeen): it lands on disk as
        // overlap AND again in the lead at the same timestamp. Pre-fix the eviction
        // seamed the lead-only slot at lead_min and evicted the on-disk overlap
        // copy, so the reader served neither - the disk scan stops strictly below
        // the seam and the slot holds only the lead - dropping the row while size()
        // still counted it, which breaks LIMIT. The fix clamps the eviction
        // threshold to lead_min so the same-ts overlap group stays resident at the
        // seam. The fuzz suite cannot catch this: it uses unique timestamps by
        // construction.
        assertMemoryLeak(() -> {
            // growth.bytes = 0 forces the slow-path (and its IN MEMORY eviction) on
            // every publish.
            setProperty(PropertyKey.CAIRO_LIVE_VIEW_IN_MEMORY_BUFFER_GROWTH_BYTES, 0);
            execute("CREATE TABLE base (ts TIMESTAMP, x INT, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            setCurrentMicros(0L);
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s IN MEMORY 1s START FROM NOW AS " +
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Cycle 1: flush three in-order rows to disk. The frontier is ts=03.
                execute("INSERT INTO base (ts, x) VALUES " +
                        "('2026-05-12T00:00:01.000000Z', 1), " +
                        "('2026-05-12T00:00:02.000000Z', 2), " +
                        "('2026-05-12T00:00:03.000000Z', 3)");
                drainWalQueue();
                drainJob(job); // clock 0: first tick flushes the batch to disk
                drainWalQueue();

                // Cycle 2: an additive same-ts row at the frontier (ts=03 ==
                // latestSeen) is NOT O3, so it lands as an un-flushed lead on top of
                // the on-disk overlap that also holds ts=03. FLUSH EVERY 1s has not
                // elapsed since the cycle-1 flush (clock still 0), so it stays
                // un-flushed.
                execute("INSERT INTO base (ts, x) VALUES ('2026-05-12T00:00:03.000000Z', 4)");
                drainWalQueue();
                drainJob(job); // clock still 0: refresh only, lead in RAM
                drainWalQueue();

                LiveViewInMemoryTier tier = instance.getInMemoryTier();
                Assert.assertNotNull(tier);
                LiveViewInMemoryBuffer pre = tier.getSlot(tier.getPublishedIdx());
                // The slot carries the additive same-ts frontier: an overlap row at
                // ts=03 (on disk) directly below the lead row at ts=03 (RAM only).
                Assert.assertEquals("one un-flushed lead row before the far cycle", 1, pre.leadRowCount());
                final int tsCol = pre.getTimestampColumnIndex();
                final long leadStart = pre.rowCount() - pre.leadRowCount();
                final long leadMin = pre.getLong(leadStart, tsCol);
                final long overlapMax = pre.getLong(leadStart - 1, tsCol);
                Assert.assertEquals("overlap max must share the lead's minimum timestamp", leadMin, overlapMax);

                // Cycle 3: two rows far beyond lead_min + IN MEMORY push the eviction
                // threshold above the whole overlap, so it ages out entirely. Pre-fix
                // the seam lands at lead_min (ts=03) with only the lead retained; the
                // fix keeps the ts=03 overlap row resident at the seam.
                execute("INSERT INTO base (ts, x) VALUES " +
                        "('2026-05-12T00:00:10.000000Z', 5), " +
                        "('2026-05-12T00:00:11.000000Z', 6)");
                drainWalQueue();
                drainJob(job); // clock still 0: refresh only, full eviction of the overlap
                drainWalQueue();
            }

            // The tier still routes and the read matches a from-scratch recompute -
            // the additive same-ts disk row at ts=03 is served, not dropped.
            InnerRead read = readInner("SELECT * FROM lv");
            Assert.assertTrue("post-eviction read must stay routing-eligible", read.routingEligible);
            assertLvMatchesOracle("SELECT * FROM lv",
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");

            // size() must equal the served row count so LIMIT pushdown is exact.
            // Pre-fix the vanished disk row left size() one over the rows actually
            // served, so a LIMIT past the boundary diverged from the oracle.
            try (
                    RecordCursorFactory factory = select("SELECT * FROM lv");
                    LiveViewRecordCursor cursor = openLvCursor(factory)
            ) {
                Assert.assertTrue(cursor.isRoutingEligible());
                Assert.assertEquals("size() must count every served row exactly once", 6, cursor.size());
            }
            assertLvMatchesOracle("SELECT * FROM lv LIMIT 6",
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base LIMIT 6");

            // Explicit full result: both ts=03 rows present - the disk overlap
            // (rn=3) and the lead (rn=4) - in ts then rn order.
            StringSink out = new StringSink();
            printSql("SELECT * FROM lv", out);
            Assert.assertEquals("""
                    ts\tx\trn
                    2026-05-12T00:00:01.000000Z\t1\t1
                    2026-05-12T00:00:02.000000Z\t2\t2
                    2026-05-12T00:00:03.000000Z\t3\t3
                    2026-05-12T00:00:03.000000Z\t4\t4
                    2026-05-12T00:00:10.000000Z\t5\t5
                    2026-05-12T00:00:11.000000Z\t6\t6
                    """, out.toString());
        });
    }

    @Test
    public void testAsOfJoinLinearRhsMatchesFirstTierRow() throws Exception {
        // The asof_linear hint forces the AsOfJoinLight fallback, which is the one
        // ASOF shape that consumes the LV's RECORD cursor (the fast path takes the
        // time-frame cursor, which is disk-only - see
        // testAsOfJoinRhsSeesAppliedPrefixNotLead). The light join remembers its
        // running slave match as a rowId and treats Long.MIN_VALUE as "no slave row
        // yet", so an in-mem rowId must never be that value: the tier's buffer row 0
        // is a perfectly ordinary row and a master row can match it.
        assertMemoryLeak(() -> {
            buildFlushedPlusLead(); // disk: ts 01..03 x=1..3; lead (RAM): ts 04,05 x=4,5

            // The whole slot is resident (IN MEMORY 30m covers ts 01..05), so the seam
            // sits at ts 01 and buffer row 0 IS the ts-01 row - the match below.
            InnerRead direct = readInner("SELECT * FROM lv");
            Assert.assertEquals("every lv row must be served from the tier", 5, direct.inMemRowsServed);

            execute("CREATE TABLE probe (ts TIMESTAMP, id INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO probe (ts, id) VALUES " +
                    "('2026-05-12T00:00:01.500000Z', 1), " +
                    "('2026-05-12T00:00:04.500000Z', 2)");
            drainWalQueue();

            final String sql = "SELECT /*+ asof_linear(p lv) */ p.ts, p.id, lv.x FROM probe p ASOF JOIN lv";
            // Pin the record-cursor light path: the fast time-frame join would not
            // read the tier at all and the test would prove nothing.
            assertQuery(sql).noLeakCheck().assertsPlanContaining("AsOf Join", "LiveView");

            // id 1 matches the ts-01 lv row (buffer row 0, x=1); id 2 matches the
            // ts-04 lead row (buffer row 3, x=4).
            StringSink sink = new StringSink();
            printSql(sql, sink);
            Assert.assertEquals(
                    """
                            ts\tid\tx
                            2026-05-12T00:00:01.500000Z\t1\t1
                            2026-05-12T00:00:04.500000Z\t2\t4
                            """,
                    sink.toString());
        });
    }

    @Test
    public void testAsOfJoinLinearKeyedRhsMatchesFirstTierRow() throws Exception {
        // The keyed light ASOF reaches the sentinel from a different angle than the
        // non-keyed one: it stores matched rowIds in a map (which round-trips any
        // value verbatim), but carries the first slave row PAST the current master as
        // a dangling lastSlaveRowID, and replays it into the map on the next master
        // row only "if (lastSlaveRowID != Numbers.LONG_NULL)". So the tier's buffer
        // row 0 has to be the dangling row for the bug to show, which needs a master
        // row BELOW it (id 1 here) followed by one above it (id 2).
        assertMemoryLeak(() -> {
            buildMixedFlushedPlusLead(); // disk: ts 01 aa/1, 02 bb/2, 03 aa/3; lead: ts 04 cc/4, 05 bb/5

            InnerRead direct = readInner("SELECT * FROM lv");
            Assert.assertEquals("every lv row must be served from the tier", 5, direct.inMemRowsServed);

            execute("CREATE TABLE probe (ts TIMESTAMP, id INT, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO probe (ts, id, g) VALUES " +
                    "('2026-05-12T00:00:00.500000Z', 1, 'aa'), " +
                    "('2026-05-12T00:00:01.500000Z', 2, 'aa')");
            drainWalQueue();

            final String sql = "SELECT /*+ asof_linear(p lv) */ p.ts, p.id, lv.x " +
                    "FROM probe p ASOF JOIN lv ON g";
            assertQuery(sql).noLeakCheck().assertsPlanContaining("AsOf Join", "LiveView");

            // id 1 sits below every lv row, so it has no match and leaves the ts-01 row
            // (buffer row 0) dangling. id 2 must then match it.
            StringSink sink = new StringSink();
            printSql(sql, sink);
            Assert.assertEquals(
                    """
                            ts\tid\tx
                            2026-05-12T00:00:00.500000Z\t1\tnull
                            2026-05-12T00:00:01.500000Z\t2\t1
                            """,
                    sink.toString());
        });
    }

    @Test
    public void testAsOfJoinLinearKeyedRhsMatchesLeadNullSymbol() throws Exception {
        // This is public SQL coverage of LiveViewSymbolTable.containsNullValue():
        // SymbolToSymbolJoinKeyMapping asks the RHS symbol table whether its key domain
        // contains NULL before it maps a NULL probe key. Here only the live view's
        // un-flushed lead contains NULL, while its committed disk symbol table reports
        // false. The cc row is a preservation/translation control: it proves ordinary
        // cross-table symbol translation still reaches the non-NULL lead row.
        assertMemoryLeak(() -> {
            buildTwoSymbolFlushedPlusNullLead();

            execute("CREATE TABLE probe (ts TIMESTAMP, id INT, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO probe (ts, id, g) VALUES " +
                    "('2026-05-12T00:00:04.500000Z', 1, NULL), " +
                    "('2026-05-12T00:00:05.500000Z', 2, 'cc')");
            drainWalQueue();

            final String sql = "SELECT /*+ asof_linear(p lv) */ p.id, p.g AS probe_g, lv.rn AS rhs_rn " +
                    "FROM probe p ASOF JOIN lv ON (p.g = lv.g)";
            // noLeakCheck must preserve the un-flushed lead while the combined result and
            // plan assertion pins the record-cursor light join and its in-memory live-view RHS.
            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("AsOf Join Light", "LiveView", "inMemory: true")
                    .returns("""
                            id\tprobe_g\trhs_rn
                            1\t\t4
                            2\tcc\t5
                            """);
        });
    }

    @Test
    public void testProjectionSortKeyMaterializationOverTierRowZero() throws Exception {
        // The third consumer of an in-mem rowId, and the one that fails hardest:
        // SortKeyMaterializingRecordCursor keys its rowId -> ordinal map with
        // noEntryKey = Long.MIN_VALUE, so a rowId of that value is stored but never
        // found again, get() falls back to noEntryValue = -1, and MaterializedRecord
        // turns the -1 ordinal into a NEGATIVE native offset. That is an out-of-bounds
        // read, not a wrong answer. A projection over an LV reaches it (VirtualRecord
        // delegates getRowId to the LV's record).
        //
        // Both properties force the path deterministically rather than hoping the
        // optimiser picks it: encoded sort would otherwise win, and the default
        // complexity threshold (3) would not materialize this cheap key. The plan
        // assertion below is the guard that we actually got there.
        node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, false);
        node1.setProperty(PropertyKey.CAIRO_SQL_SORT_KEY_MATERIALIZATION_THRESHOLD, 0);
        assertMemoryLeak(() -> {
            buildFlushedPlusLead(); // disk: ts 01..03 x=1..3; lead (RAM): ts 04,05 x=4,5

            InnerRead direct = readInner("SELECT * FROM lv");
            Assert.assertEquals("every lv row must be served from the tier", 5, direct.inMemRowsServed);

            // Descending sort key, so buffer row 0 (x=1) sorts LAST - it has to survive
            // the map round-trip to land there at all.
            final String sql = "SELECT ts, (100 - x * 7) AS k FROM lv ORDER BY k DESC";
            assertQuery(sql).noLeakCheck().assertsPlanContaining("Materialize sort keys", "LiveView");

            StringSink sink = new StringSink();
            printSql(sql, sink);
            Assert.assertEquals(
                    """
                            ts\tk
                            2026-05-12T00:00:01.000000Z\t93
                            2026-05-12T00:00:02.000000Z\t86
                            2026-05-12T00:00:03.000000Z\t79
                            2026-05-12T00:00:04.000000Z\t72
                            2026-05-12T00:00:05.000000Z\t65
                            """,
                    sink.toString());
        });
    }

    @Test
    public void testAsOfJoinRhsSeesTheUnflushedLead() throws Exception {
        // ASOF JOIN with the LV on the RHS consumes the LV's TIME-frame cursor, which used
        // to be disk-only: the join matched the applied prefix and trailed the lead by up to
        // one flush cycle, while a record-cursor read at the same instant served it. That
        // arm's verdict is inverted here - the time-frame cursor routes now, so the join
        // matches the lead rows the tier holds and the two paths agree again.
        assertMemoryLeak(() -> {
            buildFlushedPlusLead(); // disk (applied): ts 01..03 x=1..3; lead (RAM): ts 04,05 x=4,5

            // The lead is live in the tier: a record-cursor read serves it from RAM.
            InnerRead direct = readInner("SELECT * FROM lv");
            Assert.assertEquals("two un-flushed lead rows live in the tier", 2, direct.leadRowsServed);

            // Probe rows land at and after the lead's timestamps.
            execute("CREATE TABLE probe (ts TIMESTAMP, id INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO probe (ts, id) VALUES " +
                    "('2026-05-12T00:00:04.500000Z', 1), " +
                    "('2026-05-12T00:00:06.000000Z', 2)");
            drainWalQueue();

            final String asofSql = "SELECT p.ts, p.id, lv.x FROM probe p ASOF JOIN lv";

            // The plan pins the fast (time-frame) ASOF path over the LV, so this is testing
            // the bridged time frames and not the record-cursor light path, which sees the
            // lead by an entirely different mechanism.
            assertQuery(asofSql).noLeakCheck().assertsPlanContaining("AsOf Join Fast", "LiveView");

            // Each probe row matches the last lv row at or below it, lead included: ts 04.5
            // takes the lead's ts 04 (x=4) and ts 06 the lead's ts 05 (x=5). Disk's last row
            // is ts 03 / x=3, which is the answer the disk-only cursor gave for both.
            // printSql keeps the tier alive, so this reads the live lead rather than a
            // flushed copy of it.
            StringSink sink = new StringSink();
            printSql(asofSql, sink);
            Assert.assertEquals(
                    """
                            ts\tid\tx
                            2026-05-12T00:00:04.500000Z\t1\t4
                            2026-05-12T00:00:06.000000Z\t2\t5
                            """,
                    sink.toString());

            // The flush moves those same rows from the lead band to disk. The answer must
            // not budge: it is the same row either way, and a model that took the whole slot
            // band rather than the lead would start double-counting the overlap here.
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                setCurrentMicros(1_000_000L);
                drainJob(job);
            }
            drainWalQueue();

            StringSink flushed = new StringSink();
            printSql(asofSql, flushed);
            Assert.assertEquals("the flush must not move the match", sink.toString(), flushed.toString());
        });
    }

    @Test
    public void testLtJoinRhsSeesTheUnflushedLead() throws Exception {
        // The LT-JOIN twin of testAsOfJoinRhsSeesTheUnflushedLead. LT JOIN with the LV on the
        // RHS and no ON key takes the same time-frame fast path
        // (LtJoinNoKeyFastRecordCursorFactory -> getTimeFrameCursor), which now routes the
        // un-flushed lead. LT differs from ASOF only at the boundary: it matches the last RHS
        // row STRICTLY BELOW the probe ts and rejects an equal one. The equal-ts probe below
        // pins that difference on a lead row - it must fall back to the previous lead row, not
        // take the equal-ts lead row an ASOF would - so the arm covers both the routed lead
        // and LT's strict boundary in one pass.
        assertMemoryLeak(() -> {
            buildFlushedPlusLead(); // disk (applied): ts 01..03 x=1..3; lead (RAM): ts 04,05 x=4,5

            // The lead is live in the tier: a record-cursor read serves it from RAM.
            InnerRead direct = readInner("SELECT * FROM lv");
            Assert.assertEquals("two un-flushed lead rows live in the tier", 2, direct.leadRowsServed);

            // Probe rows: one strictly inside the lead, one exactly on a lead ts (the LT
            // boundary), and one past the lead. Every LT match lands on a lead row.
            execute("CREATE TABLE probe (ts TIMESTAMP, id INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO probe (ts, id) VALUES " +
                    "('2026-05-12T00:00:04.500000Z', 1), " +
                    "('2026-05-12T00:00:05.000000Z', 2), " +
                    "('2026-05-12T00:00:06.000000Z', 3)");
            drainWalQueue();

            final String ltSql = "SELECT p.ts, p.id, lv.x FROM probe p LT JOIN lv";

            // Pin the fast (time-frame) LT path over the LV, so this exercises the bridged
            // time frames and not the record-cursor light path, which sees the lead by an
            // entirely different mechanism.
            assertQuery(ltSql).noLeakCheck().assertsPlanContaining("Lt Join Fast", "LiveView");

            // ts 04.5 -> last lv ts < 04.5 = lead ts 04 (x=4). ts 05.0 -> LT REJECTS the equal
            // lead ts 05 and takes lead ts 04 (x=4); an ASOF here would take x=5. ts 06.0 ->
            // last lv ts < 06 = lead ts 05 (x=5). Disk's last row is ts 03 / x=3, the answer a
            // disk-only cursor gave for all three. printSql keeps the tier alive, so this
            // reads the live lead rather than a flushed copy of it.
            StringSink sink = new StringSink();
            printSql(ltSql, sink);
            Assert.assertEquals(
                    """
                            ts\tid\tx
                            2026-05-12T00:00:04.500000Z\t1\t4
                            2026-05-12T00:00:05.000000Z\t2\t4
                            2026-05-12T00:00:06.000000Z\t3\t5
                            """,
                    sink.toString());

            // The flush moves those same rows from the lead band to disk. The answer must not
            // budge: it is the same row either way, and a model taking the whole slot band
            // rather than the lead would start double-counting the overlap here.
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                setCurrentMicros(1_000_000L);
                drainJob(job);
            }
            drainWalQueue();

            StringSink flushed = new StringSink();
            printSql(ltSql, flushed);
            Assert.assertEquals("the flush must not move the match", sink.toString(), flushed.toString());
        });
    }

    @Test
    public void testFlushPromotesLeadToOverlap() throws Exception {
        assertMemoryLeak(() -> {
            buildFlushedPlusLead();

            // Before the flush the 2 recent rows are the un-flushed lead.
            InnerRead before = readInner("SELECT * FROM lv");
            Assert.assertEquals("two lead rows before flush", 2, before.leadRowsServed);

            // Advance the clock past FLUSH EVERY and tick once: the flush lands the
            // lead on disk and re-stamps the slot as a subset of disk.
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                setCurrentMicros(1_000_000L);
                drainJob(job);
            }
            drainWalQueue();

            // The lead is now overlap: the cursor still routes through the tier,
            // serves all 5 rows, but none of them are an un-flushed lead anymore.
            InnerRead after = readInner("SELECT * FROM lv");
            Assert.assertTrue("post-flush read must stay routing-eligible", after.routingEligible);
            Assert.assertEquals("all rows still served from the tier", 5, after.inMemRowsServed);
            Assert.assertEquals("no un-flushed lead after the flush", 0, after.leadRowsServed);

            // Disk now holds every row, so the tier read and the disk-only read
            // agree, and the tier read still matches the recompute.
            assertModeBMatchesDiskOnly("SELECT * FROM lv");
            assertLvMatchesOracle("SELECT * FROM lv",
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
        });
    }

    @Test
    public void testRestartWithAdditiveFrontierTieKeepsAllRows() throws Exception {
        // The seam contract is "the slot holds every output row with ts >= seamTs": hasNext
        // serves disk strictly below seamTs and DISCARDS the first disk row at or above it,
        // trusting the slot to carry it. A post-restart slot is pure lead - see
        // testRestartRecoversUnflushedLeadFromBaseWal, which asserts only the rebuilt lead
        // is resident - and a pure-lead slot stamps seamTs = the lead's own minimum ts, so
        // it carries ZERO overlap. Give disk a row at exactly that timestamp and it is
        // served by neither tier: hasNext drops it, and the slot never had it. size() still
        // counts it (diskSize + leadRowCount), so the stream and the count disagree and a
        // LIMIT near the seam reads short.
        //
        // The trigger is an ordinary additive append whose minimum ts equals the frontier,
        // on any base with duplicate microsecond timestamps. LiveViewFuzzTest cannot catch
        // it: its generator gives every row a distinct, strictly-increasing timestamp.
        assertMemoryLeak(() -> {
            buildFlushedPlusLeadWithFrontierTie();

            engine.getLiveViewRegistry().clear();
            engine.buildViewGraphs();
            LiveViewInstance restored = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(restored);
            restored.setLastFlushTimeUs(0L); // keep the rebuilt lead un-flushed

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                drainJob(job);
            }

            // Every row survives the seam, and size() agrees with what the stream yields.
            assertLvMatchesOracle("SELECT * FROM lv",
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            try (RecordCursorFactory factory = select("SELECT * FROM lv")) {
                try (LiveViewRecordCursor cursor = openLvCursor(factory)) {
                    long streamed = 0;
                    while (cursor.hasNext()) {
                        streamed++;
                    }
                    Assert.assertEquals("the seam must not drop the disk row at the lead's minimum ts",
                            5, streamed);
                    Assert.assertEquals("size() must agree with the rows the cursor actually serves",
                            streamed, cursor.size());
                }
            }
            assertNoRefreshFaults("lv");
        });
    }

    @Test
    public void testRestartThenFlushWithAdditiveFrontierTieKeepsAllRows() throws Exception {
        // The sequel to testRestartWithAdditiveFrontierTieKeepsAllRows. There the
        // post-restart slot is PURE lead, which hasNext's leadStart == 0 branch serves by
        // handing the whole disk over. Flush that lead and the slot stops being pure lead:
        // restampSlotAfterFlush drops leadRowCount to 0, so every slot row becomes overlap,
        // leadStart == rowCount, and the seam cut re-engages at the slot's minimum ts.
        //
        // The slot's minimum is the frontier the tie sits on, and the slot carries only the
        // rows the post-restart drain produced - not the pre-restart disk row at that same
        // timestamp. Disk stops strictly below the seam and the slot never held that row, so
        // it is served by neither tier, while size() (diskSize - leadStart + rowCount) still
        // counts it.
        assertMemoryLeak(() -> {
            buildFlushedPlusLeadWithFrontierTie();

            engine.getLiveViewRegistry().clear();
            engine.buildViewGraphs();
            LiveViewInstance restored = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(restored);
            restored.setLastFlushTimeUs(0L); // suppress the flush on the restore tick

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                drainJob(job); // restore, then rebuild the lead from the retained base WAL
                setCurrentMicros(2_000_000L); // past FLUSH EVERY 1s: the lead lands on disk
                drainJob(job);
            }

            LiveViewInMemoryTier tier = restored.getInMemoryTier();
            Assert.assertNotNull(tier);
            Assert.assertEquals("the flush must leave the slot a pure disk subset",
                    0, tier.getSlot(tier.getPublishedIdx()).leadRowCount());

            assertLvMatchesOracle("SELECT * FROM lv",
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            try (RecordCursorFactory factory = select("SELECT * FROM lv")) {
                try (LiveViewRecordCursor cursor = openLvCursor(factory)) {
                    long streamed = 0;
                    while (cursor.hasNext()) {
                        streamed++;
                    }
                    Assert.assertEquals("the re-engaged seam must not drop the disk row at the slot's minimum ts",
                            5, streamed);
                    Assert.assertEquals("size() must agree with the rows the cursor actually serves",
                            streamed, cursor.size());
                }
            }
            assertNoRefreshFaults("lv");
        });
    }

    @Test
    public void testRestartRecoversUnflushedLeadFromBaseWal() throws Exception {
        // Crash between refresh and flush: the un-flushed lead lives only in RAM,
        // so a restart loses it. The base WAL is retained up to the applied point
        // (lvConsumedSeqTxn == applied), so the first post-restart refresh rebuilds
        // the lead by draining the retained base WAL forward. No row is lost and
        // the read matches a from-scratch recompute.
        assertMemoryLeak(() -> {
            buildFlushedPlusLead(); // 3 flushed rows on disk + 2 un-flushed lead rows in RAM

            // Sanity: the lead is resident before the "crash".
            InnerRead before = readInner("SELECT * FROM lv");
            Assert.assertEquals("two un-flushed lead rows before restart", 2, before.leadRowsServed);

            // Simulated crash + restart: drop the in-memory registry (and its tier,
            // so the RAM lead is gone) and rebuild from on-disk state. Disk holds
            // only the 3 flushed rows; the checkpoint sits at the applied point (no gap).
            engine.getLiveViewRegistry().clear();
            engine.buildViewGraphs();
            LiveViewInstance restored = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(restored);
            // Keep the rebuilt lead un-flushed: lastFlushTimeUs is in-RAM and resets
            // to LONG_NULL on restart, which would otherwise flush on the first tick.
            // With the clock pinned at 0 and FLUSH EVERY 1s this suppresses the flush.
            restored.setLastFlushTimeUs(0L);

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                drainJob(job); // restore from the checkpoint, then drain the base WAL forward to rebuild the lead
            }

            // The lead is back in RAM (2 rows) and the read equals the recompute.
            // The first post-restart cycle seeds the empty slot from the LV table
            // (stageInMemoryTierWhenEmpty) before the drain publishes into it, so the
            // overlap - the 3 flushed rows, all inside the 30m IN MEMORY window - is
            // resident too and all 5 rows come from the tier.
            InnerRead after = readInner("SELECT * FROM lv");
            Assert.assertTrue("post-restart read must be routing-eligible", after.routingEligible);
            Assert.assertEquals("the staged overlap plus the rebuilt lead are resident after restart",
                    5, after.inMemRowsServed);
            Assert.assertEquals("two un-flushed lead rows recovered from the base WAL", 2, after.leadRowsServed);
            assertLvMatchesOracle("SELECT * FROM lv",
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            // Disk still holds only the applied prefix (the lead is in RAM again).
            assertDiskOnlyMatchesOracle("SELECT * FROM lv",
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base LIMIT 3");
        });
    }

    @Test
    public void testSeededDiskPrefixStitchesWithRamLeadUnderStartFromBoundary() throws Exception {
        // IN MEMORY through the initial seed. Every other tier test in this class builds its
        // on-disk prefix with a FLUSH; here the prefix is what the SEED sweep wrote, under a
        // START FROM boundary that cuts the base in half.
        //
        // The seed deliberately does not populate the tier - it appends straight to the LV WAL and
        // applies inline - so the tier is empty when the view flips ACTIVE. The first drain after
        // it seeds the slot from the LV table (stageInMemoryTierWhenEmpty) and the IN MEMORY window
        // then ages the oldest of those rows back out, so the read stitches a RAM lead and a
        // partial overlap onto a disk prefix that runs older than either. The seam has to be cut in
        // the VIEW's row space, not the base's: four base rows sit below the boundary and are in
        // neither tier. A seam derived from base rows would land four rows off and either duplicate
        // the boundary row or drop it.
        assertMemoryLeak(() -> {
            // Compact on every publish so the IN MEMORY window actually evicts, leaving a disk
            // band below the seam. Without it every row stays resident and the seam degenerates
            // into the lead-only split, which cannot tell a mis-cut seam apart.
            setProperty(PropertyKey.CAIRO_LIVE_VIEW_IN_MEMORY_BUFFER_GROWTH_BYTES, 0);
            execute("CREATE TABLE base (ts TIMESTAMP, x INT, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            // Four rows below the boundary, four at or above it.
            execute("INSERT INTO base (ts, x) VALUES " +
                    "('2026-04-01T00:00:01.000000Z', 1)," +
                    "('2026-04-01T00:00:02.000000Z', 2)," +
                    "('2026-04-01T00:00:03.000000Z', 3)," +
                    "('2026-04-01T00:00:04.000000Z', 4)," +
                    "('2026-04-01T00:00:05.000000Z', 5)," +
                    "('2026-04-01T00:00:06.000000Z', 6)," +
                    "('2026-04-01T00:00:07.000000Z', 7)," +
                    "('2026-04-01T00:00:08.000000Z', 8)");
            drainWalQueue();
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s IN MEMORY 5s START FROM '2026-04-01T00:00:05.000000Z' AS " +
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Seed: the four admitted rows land on disk, and nothing lands in the tier.
                driveSeedToCompletion(job, "lv");

                LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(instance);
                Assert.assertEquals("the seed must admit exactly the rows at or above the boundary",
                        4, instance.getLvRowsTotal());

                // The seed leaves lastFlushTimeUs unset so the first drain after it flushes
                // immediately, whatever the clock says.
                execute("INSERT INTO base (ts, x) VALUES " +
                        "('2026-04-01T00:00:10.000000Z', 10)," +
                        "('2026-04-01T00:00:11.000000Z', 11)");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();

                // Two more rows, with the clock still pinned at 0 and FLUSH EVERY at 1s: the
                // deadline has not come round again since that flush, so these stay in the RAM
                // lead on top of a disk prefix that is the seeded rows plus the flushed pair.
                execute("INSERT INTO base (ts, x) VALUES " +
                        "('2026-04-01T00:00:12.000000Z', 12)," +
                        "('2026-04-01T00:00:13.000000Z', 13)");
                drainWalQueue();
                drainJob(job);
            }

            // The seam. The post-seed stage brought the seeded rows into the slot, and the 5s
            // IN MEMORY window has since aged the oldest of them back out, so the slot is a
            // PROPER suffix of disk plus the lead: three RAM rows sit below the applied point and
            // two above it, over a 6-row disk prefix whose first four rows only the seed wrote.
            // Three disk rows therefore fall below the seam and are served from disk alone.
            InnerRead read = readInner("SELECT * FROM lv");
            Assert.assertTrue("the post-seed read must route through the tier", read.routingEligible);
            Assert.assertEquals("the resident window is the IN MEMORY suffix plus the lead",
                    5, read.inMemRowsServed);
            Assert.assertEquals("two un-flushed lead rows served from RAM", 2, read.leadRowsServed);

            // The stitched read equals a from-scratch recompute over the admitted base rows, with
            // one gapless row_number() spanning the seam.
            assertLvMatchesOracle("SELECT * FROM lv",
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base " +
                            "WHERE ts >= '2026-04-01T00:00:05.000000Z'");

            // Forcing the tier off drops to the applied prefix: the four seeded rows plus the
            // flushed pair, and none of the four below the boundary.
            assertDiskOnlyMatchesOracle("SELECT * FROM lv",
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base " +
                            "WHERE ts >= '2026-04-01T00:00:05.000000Z' AND ts <= '2026-04-01T00:00:11.000000Z'");
        });
    }

    @Test
    public void testRestartReplaysCheckpointCadenceGap() throws Exception {
        // The head checkpoint is written on a cadence (rows / duration), not every flush,
        // so its base seqTxn can lag the applied point: the on-disk LV table holds
        // rows the checkpoint's accumulators do not. On restart the restore must replay the
        // base WAL over (head, applied] WITHOUT re-emitting to advance the
        // accumulators to the disk state, then resume at the applied point so
        // drain-forward only rebuilds the un-flushed lead. Without replay-to-applied
        // the restore would resume at the head and re-emit the rows disk already
        // holds, duplicating them once the rebuilt lead is flushed.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, x INT, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            setCurrentMicros(0L);
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 30m START FROM NOW AS " +
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Batch 1 -> flush 1. The first flush always writes a head checkpoint
                // (firstCp), stamped at the applied point.
                execute("INSERT INTO base (ts, x) VALUES " +
                        "('2026-05-12T00:00:01.000000Z', 1), ('2026-05-12T00:00:02.000000Z', 2)");
                drainWalQueue();
                drainJob(job); // clock 0: refresh batch 1 then flush (firstCp -> checkpoint written)

                // Batch 2 -> flush 2. Past FLUSH EVERY so it flushes, but neither the
                // row cadence (default 1M) nor the duration cadence (default 5m) is
                // met, so flush 2 does NOT write a fresh checkpoint. The checkpoint now lags applied.
                setCurrentMicros(200_000L);
                execute("INSERT INTO base (ts, x) VALUES " +
                        "('2026-05-12T00:00:03.000000Z', 3), ('2026-05-12T00:00:04.000000Z', 4)");
                drainWalQueue();
                drainJob(job);

                // Batch 3 -> un-flushed lead (within FLUSH EVERY of flush 2).
                setCurrentMicros(250_000L);
                execute("INSERT INTO base (ts, x) VALUES " +
                        "('2026-05-12T00:00:05.000000Z', 5), ('2026-05-12T00:00:06.000000Z', 6)");
                drainWalQueue();
                drainJob(job);
            }
            drainWalQueue();

            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            // The cadence gap exists: head checkpoint base seqTxn < applied watermark.
            Assert.assertTrue(
                    "test must create a checkpoint-cadence gap (head < applied)",
                    instance.getHeadCheckpointLvSeqTxn() < instance.getAppliedWatermark()
            );
            InnerRead before = readInner("SELECT * FROM lv");
            Assert.assertEquals("two un-flushed lead rows before restart", 2, before.leadRowsServed);

            // Simulated restart: the RAM lead (batch 3) is lost; disk holds batches
            // 1 + 2 at the applied point; the checkpoint sits at batch 1.
            engine.getLiveViewRegistry().clear();
            engine.buildViewGraphs();
            LiveViewInstance restored = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(restored);
            restored.setLastFlushTimeUs(250_000L); // suppress an immediate flush so the lead stays in RAM

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                setCurrentMicros(250_000L);
                drainJob(job); // restore checkpoint@batch1 -> replay-to-applied (batch 2) -> drain forward (batch 3)
            }

            // The rebuilt view matches the recompute, and the disk-only (applied)
            // prefix holds batches 1 + 2 exactly once - replay-to-applied did not
            // re-emit batch 2.
            InnerRead after = readInner("SELECT * FROM lv");
            Assert.assertTrue("post-restart read must be routing-eligible", after.routingEligible);
            Assert.assertEquals("two un-flushed lead rows recovered (batch 3)", 2, after.leadRowsServed);
            assertLvMatchesOracle("SELECT * FROM lv",
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            assertDiskOnlyMatchesOracle("SELECT * FROM lv",
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base LIMIT 4");

            // Flush the rebuilt lead and confirm disk holds all six rows exactly
            // once (no duplicate batch 2). assertQuery is safe now: the lead is on
            // disk, so engine.clear() loses nothing.
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                setCurrentMicros(1_000_000L);
                drainJob(job);
            }
            drainWalQueue();
            assertQuery("SELECT ts, x, rn FROM lv ORDER BY ts")
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tx\trn
                            2026-05-12T00:00:01.000000Z\t1\t1
                            2026-05-12T00:00:02.000000Z\t2\t2
                            2026-05-12T00:00:03.000000Z\t3\t3
                            2026-05-12T00:00:04.000000Z\t4\t4
                            2026-05-12T00:00:05.000000Z\t5\t5
                            2026-05-12T00:00:06.000000Z\t6\t6
                            """);
        });
    }

    @Test
    public void testRestartWithCorruptHeadCheckpointRebuildsFromBase() throws Exception {
        // C2 regression: a STRUCTURALLY corrupt checkpoint timeline on restart
        // (bit rot / truncation / a renamed window-function class) leaves the
        // restore with no generation it may trust. The danger is what happens
        // next: falling through to the incremental drain from the applied
        // watermark with COLD window accumulators makes row_number() (and every
        // cumulative window function) recompute the post-watermark rows from zero
        // and durably flush the wrong values (disk rn 1..3 + a cold-restart lead
        // rn 1..2 instead of 4..5). The restart must instead rebuild the whole
        // view from the applied base snapshot, exactly as an ABSENT timeline
        // already does, and must NOT invalidate the view (the corruption is
        // recoverable).
        assertMemoryLeak(() -> {
            buildFlushedPlusLead(); // rn 1..3 flushed on disk, rn 4..5 un-flushed lead in RAM

            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            // The first flush always seals a boundary; corrupt the superblock that
            // publishes it, so neither A/B slot validates.
            Assert.assertTrue("the first flush must have sealed a boundary",
                    instance.getHeadCheckpointLvSeqTxn() != Numbers.LONG_NULL);
            corruptCheckpointTimeline(instance.getLiveViewToken());

            // Simulated restart: the RAM lead (rn 4..5) is lost; disk holds rn 1..3;
            // the timeline is present but unreadable.
            engine.getLiveViewRegistry().clear();
            engine.buildViewGraphs();
            LiveViewInstance restored = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(restored);

            // First refresh cycle: the restore finds no valid generation and (with
            // the fix) rebuilds the whole view from the applied base via
            // o3HeadMissReplay instead of draining forward from cold state.
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                drainJob(job);
            }
            drainWalQueue();

            // The corruption is recoverable, so the view stays valid ...
            Assert.assertFalse("a recoverable corrupt timeline must not invalidate the view", restored.isInvalid());
            // ... and equals a from-scratch recompute: row_number continues 1..5, not a
            // cold-restart 1..3 (disk) + 1..2 (lead).
            assertLvMatchesOracle("SELECT * FROM lv",
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            // The rebuild opened a fresh history over the unreadable one.
            Assert.assertTrue("a fresh boundary must be sealed after the rebuild",
                    restored.getHeadCheckpointLvSeqTxn() != Numbers.LONG_NULL);

            // o3HeadMissReplay flushed the full view to disk, so assertQuery's
            // engine.clear() battery loses nothing. Confirm rn 1..5 exactly once.
            assertQuery("SELECT ts, x, rn FROM lv ORDER BY ts")
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tx\trn
                            2026-05-12T00:00:01.000000Z\t1\t1
                            2026-05-12T00:00:02.000000Z\t2\t2
                            2026-05-12T00:00:03.000000Z\t3\t3
                            2026-05-12T00:00:04.000000Z\t4\t4
                            2026-05-12T00:00:05.000000Z\t5\t5
                            """);
        });
    }

    @Test
    public void testSymbolLvIsLeadEligible() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, x INT, pg SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            setCurrentMicros(0L);
            // SYMBOL output is now lead-eligible: eager interning gives the lead's
            // symbols LV-table-consistent ids the read path resolves from RAM.
            execute("CREATE LIVE VIEW lv_sym FLUSH EVERY 1s IN MEMORY 30m START FROM NOW AS " +
                    "SELECT ts, g, count(*) OVER (PARTITION BY pg ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            execute("CREATE LIVE VIEW lv_num FLUSH EVERY 1s IN MEMORY 30m START FROM NOW AS " +
                    "SELECT ts, x, count(*) OVER (PARTITION BY pg ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            execute("INSERT INTO base (ts, g, x) VALUES " +
                    "('2026-05-12T00:00:01.000000Z', 'aa', 1), " +
                    "('2026-05-12T00:00:02.000000Z', 'bb', 2)");
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                drainJob(job);
            }
            drainWalQueue();

            LiveViewInstance sym = engine.getLiveViewRegistry().getViewInstance("lv_sym");
            LiveViewInstance num = engine.getLiveViewRegistry().getViewInstance("lv_num");
            Assert.assertNotNull(sym);
            Assert.assertNotNull(num);
            Assert.assertTrue("lead eligibility must be computed", sym.isLeadEligibilityComputed());
            Assert.assertTrue("SYMBOL output is lead-eligible", sym.isLeadEligible());
            Assert.assertTrue("fixed-width output is lead-eligible", num.isLeadEligible());

            assertQuery("SELECT * FROM lv_sym")
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tg\trn
                            2026-05-12T00:00:01.000000Z\taa\t1
                            2026-05-12T00:00:02.000000Z\tbb\t2
                            """);
        });
    }

    @Test
    public void testSymbolLvServesUnflushedLeadFromRam() throws Exception {
        assertMemoryLeak(() -> {
            buildSymbolFlushedPlusLead();

            // The lead carries a SYMBOL value ('cc') that is new - not on disk - plus
            // a re-occurring committed value ('bb'). Both resolve from RAM: 'cc' via
            // the tier's symbol cache, 'bb' via the disk reader's committed table,
            // through the one-id-space overlay.
            InnerRead lead = readInner("SELECT * FROM lv");
            Assert.assertTrue("lead read must be routing-eligible", lead.routingEligible);
            Assert.assertEquals("all rows served from the tier", 5, lead.inMemRowsServed);
            Assert.assertEquals("two un-flushed lead rows served from RAM", 2, lead.leadRowsServed);

            // Differential oracle: the lead read equals a from-scratch recompute.
            assertLvMatchesOracle("SELECT * FROM lv",
                    "SELECT ts, g, count(*) OVER (PARTITION BY pg ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");

            // Forcing the tier off drops to the applied prefix (the 3 flushed rows);
            // the lead-only 'cc' value is absent from that prefix.
            assertDiskOnlyMatchesOracle("SELECT * FROM lv",
                    "SELECT ts, g, count(*) OVER (PARTITION BY pg ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base LIMIT 3");
        });
    }

    @Test
    public void testSymbolLvLeadFilterOnLeadOnlyValue() throws Exception {
        assertMemoryLeak(() -> {
            buildSymbolFlushedPlusLead();

            // A WHERE on the lead-only SYMBOL value resolves the constant through
            // the same overlay (keyOf finds 'cc' in the cache), and the per-row int
            // key matches, so the lead row is returned - not dropped or mismatched.
            // This pins the raw-int-key (path b) resolution, not just getSymA. The
            // oracle filters the LV's pre-computed row_number projection (a plain
            // recompute would re-rank after the filter and disagree on rn).
            assertLvMatchesOracle("SELECT * FROM lv WHERE g = 'cc'",
                    "SELECT * FROM (SELECT ts, g, count(*) OVER (PARTITION BY pg ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base) WHERE g = 'cc'");
            // A WHERE on a committed value spanning the overlap and the lead.
            assertLvMatchesOracle("SELECT * FROM lv WHERE g = 'bb'",
                    "SELECT * FROM (SELECT ts, g, count(*) OVER (PARTITION BY pg ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base) WHERE g = 'bb'");
            // ORDER BY the SYMBOL column: the static-symbol sort ranks by the raw
            // int key over the overlay's symbol count, which spans the lead's ids.
            assertLvMatchesOracle("SELECT * FROM lv ORDER BY g, ts",
                    "SELECT * FROM (SELECT ts, g, count(*) OVER (PARTITION BY pg ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base) ORDER BY g, ts");
        });
    }

    @Test
    public void testSymbolLeadFlushPromotesToOverlap() throws Exception {
        assertMemoryLeak(() -> {
            buildSymbolFlushedPlusLead();

            InnerRead before = readInner("SELECT * FROM lv");
            Assert.assertEquals("two lead rows before flush", 2, before.leadRowsServed);

            // Flush: the lead's new symbol 'cc' becomes committed at the id the
            // drain assigned, so the slot's ids still agree with disk.
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                setCurrentMicros(1_000_000L);
                drainJob(job);
            }
            drainWalQueue();

            InnerRead after = readInner("SELECT * FROM lv");
            Assert.assertTrue("post-flush read must stay routing-eligible", after.routingEligible);
            Assert.assertEquals("all rows still served from the tier", 5, after.inMemRowsServed);
            Assert.assertEquals("no un-flushed lead after the flush", 0, after.leadRowsServed);

            assertModeBMatchesDiskOnly("SELECT * FROM lv");
            assertLvMatchesOracle("SELECT * FROM lv",
                    "SELECT ts, g, count(*) OVER (PARTITION BY pg ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
        });
    }

    @Test
    public void testSymbolLeadRecoversFromBaseWalOnRestart() throws Exception {
        assertMemoryLeak(() -> {
            buildSymbolFlushedPlusLead(); // 3 flushed rows + 2 un-flushed lead rows (incl. new 'cc')

            // Simulated crash + restart: the RAM lead (and its symbol cache) is gone.
            engine.getLiveViewRegistry().clear();
            engine.buildViewGraphs();
            LiveViewInstance restored = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(restored);
            restored.setLastFlushTimeUs(0L); // keep the rebuilt lead un-flushed (clock at 0)

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                drainJob(job); // drain the base WAL forward, re-interning the lead's symbols afresh
            }

            // The lead is back (2 rows) with correct symbol resolution: re-interning
            // re-derives 'cc' (new) and 'bb' (committed) against a fresh cache + the
            // restored disk symbol table. The post-restart stage
            // (stageInMemoryTierWhenEmpty) puts the 3 flushed rows in the slot too, so the
            // resident window mixes disk-resolved symbol ids with the freshly interned ones.
            InnerRead after = readInner("SELECT * FROM lv");
            Assert.assertTrue("post-restart read must be routing-eligible", after.routingEligible);
            Assert.assertEquals("the staged overlap plus the rebuilt lead are resident after restart",
                    5, after.inMemRowsServed);
            Assert.assertEquals("two un-flushed lead rows recovered", 2, after.leadRowsServed);
            assertLvMatchesOracle("SELECT * FROM lv",
                    "SELECT ts, g, count(*) OVER (PARTITION BY pg ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
        });
    }

    @Test
    public void testSymbolLeadSurvivesO3() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, keep INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            setCurrentMicros(0L);
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 30m START FROM NOW AS " +
                    "SELECT ts, g, count(*) OVER (PARTITION BY keep ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base WHERE keep > 0");
            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Cycle 1: flush an in-order batch (the dropped 'aa' reverses base vs
                // LV symbol order, so the lead's interned ids are not identity).
                execute("INSERT INTO base (ts, g, keep) VALUES " +
                        "('2026-05-12T00:00:01.000000Z', 'aa', 0), " +
                        "('2026-05-12T00:00:02.000000Z', 'bb', 1), " +
                        "('2026-05-12T00:00:03.000000Z', 'aa', 1)");
                drainWalQueue();
                setCurrentMicros(250_000L);
                drainJob(job);
                drainWalQueue();

                // Refresh a lead with a fresh symbol 'cc' but do NOT flush it.
                execute("INSERT INTO base (ts, g, keep) VALUES ('2026-05-12T00:00:04.000000Z', 'cc', 1)");
                drainWalQueue();
                instance.setLastFlushTimeUs(250_000L); // within FLUSH EVERY 100ms: refresh only
                drainJob(job);

                // O3: a back-dated row carrying another new symbol 'dd' forces a
                // head-miss replay that rewrites the LV table and rebuilds the tier
                // from disk; the un-flushed 'cc' lead is recomputed from base.
                instance.setLastFlushTimeUs(Numbers.LONG_NULL);
                execute("INSERT INTO base (ts, g, keep) VALUES ('2026-05-12T00:00:00.000000Z', 'dd', 1)");
                drainWalQueue();
                setCurrentMicros(500_000L);
                drainJob(job);
                drainWalQueue();
            }

            InnerRead modeA = readInner("SELECT * FROM lv");
            Assert.assertTrue("post-O3 cursor must regain routing", modeA.routingEligible);
            Assert.assertTrue("rebuilt tier serves in-mem rows", modeA.inMemRowsServed > 0);

            assertModeBMatchesDiskOnly("SELECT * FROM lv");
            assertQuery("SELECT ts, g, rn FROM lv ORDER BY ts")
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tg\trn
                            2026-05-12T00:00:00.000000Z\tdd\t1
                            2026-05-12T00:00:02.000000Z\tbb\t2
                            2026-05-12T00:00:03.000000Z\taa\t3
                            2026-05-12T00:00:04.000000Z\tcc\t4
                            """);
        });
    }

    @Test
    public void testLeadO3HeadHitReplaysAboveHead() throws Exception {
        // O3 detected with a non-empty un-flushed lead, routed to the head-hit
        // branch. A first flush writes a head checkpoint at maxTs=03; a lead (ts 10,11)
        // is then refreshed above it without flushing, so headMaxTs stays at 03
        // while the lead leads disk in RAM. A back-dated row at ts=05 sits
        // strictly above headMaxTs (03) and below latestSeenTs (11): it is O3 and
        // head-hit eligible. finishLeadRefresh discards the RAM lead and o3Replay
        // recomputes the tail from base (the lead's base rows are retained, since
        // lvConsumedSeqTxn == applied), so the formerly-RAM-only lead rows land on
        // disk via REPLACE_RANGE and the rebuilt tier regains Mode A.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, x INT, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            setCurrentMicros(0L);
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s IN MEMORY 30m START FROM NOW AS " +
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Cycle 1: flush three in-order rows. The first flush always writes
                // a head checkpoint; its maxTs is the batch maximum (03).
                execute("INSERT INTO base (ts, x) VALUES " +
                        "('2026-05-12T00:00:01.000000Z', 1), " +
                        "('2026-05-12T00:00:02.000000Z', 2), " +
                        "('2026-05-12T00:00:03.000000Z', 3)");
                drainWalQueue();
                drainJob(job); // clock 0: refresh + first flush -> disk holds 3 rows, head checkpoint maxTs=03
                drainWalQueue();
                Assert.assertNotEquals("first flush must write a head checkpoint",
                        Numbers.LONG_NULL, instance.getHeadCheckpointLvSeqTxn());
                Assert.assertEquals("head checkpoint sits at the flushed batch max",
                        MicrosFormatUtils.parseUTCTimestamp("2026-05-12T00:00:03.000000Z"),
                        instance.getHeadCheckpointMaxTs());

                // Cycle 2: refresh a lead (ts 10,11) above the head without flushing.
                execute("INSERT INTO base (ts, x) VALUES " +
                        "('2026-05-12T00:00:10.000000Z', 10), " +
                        "('2026-05-12T00:00:11.000000Z', 11)");
                drainWalQueue();
                drainJob(job); // clock still 0: within FLUSH EVERY 1s -> refresh only, lead in RAM

                // Precondition: the lead is resident (2 rows) and the head checkpoint
                // still sits at 03, so the next O3 row at 05 routes head-hit.
                InnerRead beforeO3 = readInner("SELECT * FROM lv");
                Assert.assertEquals("two un-flushed lead rows before O3", 2, beforeO3.leadRowsServed);
                Assert.assertEquals("head still at the flushed batch max",
                        MicrosFormatUtils.parseUTCTimestamp("2026-05-12T00:00:03.000000Z"),
                        instance.getHeadCheckpointMaxTs());

                // Cycle 3: a back-dated row at ts=05 (03 < 05 < 11) is O3 and
                // head-hit eligible. The lead is discarded and recomputed from base.
                execute("INSERT INTO base (ts, x) VALUES ('2026-05-12T00:00:05.000000Z', 5)");
                drainWalQueue();
                drainJob(job); // clock still 0: O3 in the lead drain -> o3Replay head-hit
                drainWalQueue();
            }

            // Post-O3: the lead was absorbed into disk, the tier rebuilt from disk,
            // and a fresh cursor regains Mode A serving the whole window from RAM.
            InnerRead afterO3 = readInner("SELECT * FROM lv");
            Assert.assertTrue("post-O3 cursor must regain Mode A", afterO3.routingEligible);
            Assert.assertEquals("rebuilt tier serves the whole window", 6, afterO3.inMemRowsServed);
            Assert.assertEquals("no un-flushed lead after the O3 recompute", 0, afterO3.leadRowsServed);

            assertModeBMatchesDiskOnly("SELECT * FROM lv");
            assertLvMatchesOracle("SELECT * FROM lv",
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            assertQuery("SELECT ts, x, rn FROM lv ORDER BY ts")
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tx\trn
                            2026-05-12T00:00:01.000000Z\t1\t1
                            2026-05-12T00:00:02.000000Z\t2\t2
                            2026-05-12T00:00:03.000000Z\t3\t3
                            2026-05-12T00:00:05.000000Z\t5\t4
                            2026-05-12T00:00:10.000000Z\t10\t5
                            2026-05-12T00:00:11.000000Z\t11\t6
                            """);
        });
    }

    @Test
    public void testLeadO3HeadMissRecomputesFromBase() throws Exception {
        // O3 detected with a non-empty un-flushed lead, routed to the head-miss
        // branch. The back-dated row sits at/below the head's maxTs, so head-hit
        // is not eligible and the replay recomputes the whole view from the lower
        // bound. The RAM-only lead is discarded and recomputed from base (retained
        // because lvConsumedSeqTxn == applied); the rebuilt tier regains Mode A.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, x INT, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            setCurrentMicros(0L);
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s IN MEMORY 30m START FROM NOW AS " +
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base (ts, x) VALUES " +
                        "('2026-05-12T00:00:01.000000Z', 1), " +
                        "('2026-05-12T00:00:02.000000Z', 2), " +
                        "('2026-05-12T00:00:03.000000Z', 3)");
                drainWalQueue();
                drainJob(job); // cycle 1: refresh + first flush -> disk holds 3 rows
                drainWalQueue();

                execute("INSERT INTO base (ts, x) VALUES " +
                        "('2026-05-12T00:00:10.000000Z', 10), " +
                        "('2026-05-12T00:00:11.000000Z', 11)");
                drainWalQueue();
                drainJob(job); // cycle 2: refresh the lead, no flush

                InnerRead beforeO3 = readInner("SELECT * FROM lv");
                Assert.assertEquals("two un-flushed lead rows before O3", 2, beforeO3.leadRowsServed);

                // Cycle 3: a row back-dated to ts=00 sits below headMaxTs=03, so
                // the replay is head-miss (full recompute from the lower bound).
                execute("INSERT INTO base (ts, x) VALUES ('2026-05-12T00:00:00.000000Z', 99)");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();
            }

            InnerRead afterO3 = readInner("SELECT * FROM lv");
            Assert.assertTrue("post-O3 cursor must regain Mode A", afterO3.routingEligible);
            Assert.assertEquals("rebuilt tier serves the whole window", 6, afterO3.inMemRowsServed);
            Assert.assertEquals("no un-flushed lead after the O3 recompute", 0, afterO3.leadRowsServed);

            assertModeBMatchesDiskOnly("SELECT * FROM lv");
            assertLvMatchesOracle("SELECT * FROM lv",
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
            assertQuery("SELECT ts, x, rn FROM lv ORDER BY ts")
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tx\trn
                            2026-05-12T00:00:00.000000Z\t99\t1
                            2026-05-12T00:00:01.000000Z\t1\t2
                            2026-05-12T00:00:02.000000Z\t2\t3
                            2026-05-12T00:00:03.000000Z\t3\t4
                            2026-05-12T00:00:10.000000Z\t10\t5
                            2026-05-12T00:00:11.000000Z\t11\t6
                            """);
        });
    }

    @Test
    public void testLeadO3OracleSurvivesRestart() throws Exception {
        // O3 with a non-empty lead, then a simulated restart. The O3 replay folded
        // the RAM-only lead onto disk (REPLACE_RANGE) and wrote a fresh post-O3
        // head checkpoint, so after a restart that drops the in-memory tier the on-disk
        // LV table still holds every row and the re-read matches a from-scratch
        // recompute across the restart boundary.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, x INT, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            setCurrentMicros(0L);
            execute("CREATE LIVE VIEW lv FLUSH EVERY 1s IN MEMORY 30m START FROM NOW AS " +
                    "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base (ts, x) VALUES " +
                        "('2026-05-12T00:00:01.000000Z', 1), " +
                        "('2026-05-12T00:00:02.000000Z', 2), " +
                        "('2026-05-12T00:00:03.000000Z', 3)");
                drainWalQueue();
                drainJob(job); // cycle 1: refresh + first flush
                drainWalQueue();

                execute("INSERT INTO base (ts, x) VALUES " +
                        "('2026-05-12T00:00:10.000000Z', 10), " +
                        "('2026-05-12T00:00:11.000000Z', 11)");
                drainWalQueue();
                drainJob(job); // cycle 2: refresh the lead, no flush

                LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(instance);
                Assert.assertEquals("lead is non-empty before O3", 2, instance.getLeadRowCount());

                // Cycle 3: O3 head-miss folds the lead onto disk.
                execute("INSERT INTO base (ts, x) VALUES ('2026-05-12T00:00:00.000000Z', 99)");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();
            }

            assertModeBMatchesDiskOnly("SELECT * FROM lv");

            // Simulated restart: drop the in-memory registry (and its tier) and
            // rebuild from on-disk state.
            engine.getLiveViewRegistry().clear();
            engine.buildViewGraphs();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // Settle the restored view (rehydrate from the post-O3 head checkpoint),
                // then ingest one in-order row so the fresh tier repopulates
                // through the normal publish path post-restart.
                drainJob(job);
                drainWalQueue();
                LiveViewInstance restored = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(restored);
                restored.setLastFlushTimeUs(Numbers.LONG_NULL);
                execute("INSERT INTO base (ts, x) VALUES ('2026-05-12T00:00:12.000000Z', 12)");
                drainWalQueue();
                drainJob(job);
                drainWalQueue();
            }

            // Post-restart reads agree with disk-only across the restart boundary,
            // and the LV's content reflects the O3 re-sequencing plus the new row.
            assertModeBMatchesDiskOnly("SELECT * FROM lv");
            assertQuery("SELECT ts, x, rn FROM lv ORDER BY ts")
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tx\trn
                            2026-05-12T00:00:00.000000Z\t99\t1
                            2026-05-12T00:00:01.000000Z\t1\t2
                            2026-05-12T00:00:02.000000Z\t2\t3
                            2026-05-12T00:00:03.000000Z\t3\t4
                            2026-05-12T00:00:10.000000Z\t10\t5
                            2026-05-12T00:00:11.000000Z\t11\t6
                            2026-05-12T00:00:12.000000Z\t12\t7
                            """);
        });
    }

    @Test
    public void testSkipRowsDiskOnlyDelegatesToBase() throws Exception {
        // With the fence forced off (mismatched stamps) the read is a pure
        // pass-through of the disk cursor, so skipRows must delegate straight to
        // the base's frame skip and never touch the tier.
        assertMemoryLeak(() -> {
            createSeamSplitLv(); // disk: 5 rows (x 1..5)
            LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            LiveViewInMemoryTier tier = instance.getInMemoryTier();
            Assert.assertNotNull(tier);
            long s0 = tier.getSlot(0).lvSeqTxn();
            long s1 = tier.getSlot(1).lvSeqTxn();
            tier.getSlot(0).setLvSeqTxn(mismatch(s0));
            tier.getSlot(1).setLvSeqTxn(mismatch(s1));
            try (
                    RecordCursorFactory factory = select("SELECT * FROM lv");
                    LiveViewRecordCursor cursor = openLvCursor(factory)
            ) {
                Assert.assertFalse("mismatched stamps must fence disk-only", cursor.isRoutingEligible());
                RecordCursor.Counter counter = new RecordCursor.Counter();
                counter.set(3);
                cursor.skipRows(counter, RecordCursor.UNBOUNDED_ROW_COUNT);
                Assert.assertEquals("disk skip consumes all requested rows", 0, counter.get());
                Assert.assertEquals("disk-only skip serves nothing from the tier", 0, cursor.inMemRowsServed());

                Record record = cursor.getRecord();
                LongList xs = new LongList();
                while (cursor.hasNext()) {
                    xs.add(record.getInt(1));
                }
                Assert.assertEquals(2, xs.size());
                Assert.assertEquals(4, xs.get(0));
                Assert.assertEquals(5, xs.get(1));
                Assert.assertEquals("disk-only read never serves the tier", 0, cursor.inMemRowsServed());
            } finally {
                tier.getSlot(0).setLvSeqTxn(s0);
                tier.getSlot(1).setLvSeqTxn(s1);
            }
        });
    }

    @Test
    public void testSkipRowsFallsBackAfterIterationStarts() throws Exception {
        // The frame-skip fast path assumes a fresh cursor. Once iteration has
        // begun (the disk cursor may have advanced) skipRows must fall back to the
        // row-by-row default and still land on the correct rows.
        assertMemoryLeak(() -> {
            buildFlushedPlusLead(); // 5 rows (x 1..5), all served through the slot
            try (
                    RecordCursorFactory factory = select("SELECT * FROM lv");
                    LiveViewRecordCursor cursor = openLvCursor(factory)
            ) {
                Assert.assertTrue(cursor.isRoutingEligible());
                Record record = cursor.getRecord();
                // Advance one row so the cursor is no longer fresh.
                Assert.assertTrue(cursor.hasNext());
                Assert.assertEquals(1, record.getInt(1)); // x=1
                Assert.assertEquals(1, cursor.inMemRowsServed());

                // Mid-iteration skip: falls back to the default, walking x=2,3.
                RecordCursor.Counter counter = new RecordCursor.Counter();
                counter.set(2);
                cursor.skipRows(counter, RecordCursor.UNBOUNDED_ROW_COUNT);
                Assert.assertEquals(0, counter.get());

                LongList xs = new LongList();
                while (cursor.hasNext()) {
                    xs.add(record.getInt(1));
                }
                Assert.assertEquals(2, xs.size());
                Assert.assertEquals(4, xs.get(0));
                Assert.assertEquals(5, xs.get(1));
                // The fallback walked every slot row (1 read + 2 skipped + 2 read),
                // in contrast to the fast path which positions without serving.
                Assert.assertEquals("fallback walks the skipped rows", 5, cursor.inMemRowsServed());
            }
        });
    }

    @Test
    public void testSkipRowsFrameSkipsDiskRegion() throws Exception {
        // A skip that lands inside the disk region (below the seam) is handed to
        // the disk cursor's frame skip; the pinned slot is left untouched.
        assertMemoryLeak(() -> {
            createSeamSplitLv(); // disk: 5 rows (x 1..5); slot: 2 recent (x 4,5); seam after x=3
            try (
                    RecordCursorFactory factory = select("SELECT * FROM lv");
                    LiveViewRecordCursor cursor = openLvCursor(factory)
            ) {
                Assert.assertTrue(cursor.isRoutingEligible());
                // Skip 2 of the 3 below-seam disk rows.
                RecordCursor.Counter counter = new RecordCursor.Counter();
                counter.set(2);
                cursor.skipRows(counter, RecordCursor.UNBOUNDED_ROW_COUNT);
                Assert.assertEquals(0, counter.get());
                Assert.assertEquals("skipping the disk region serves nothing from the tier", 0, cursor.inMemRowsServed());

                // Remaining: disk row x=3 (below seam), then the 2 slot rows (x 4,5).
                Record record = cursor.getRecord();
                LongList xs = new LongList();
                while (cursor.hasNext()) {
                    xs.add(record.getInt(1));
                }
                Assert.assertEquals(3, xs.size());
                Assert.assertEquals(3, xs.get(0)); // disk, below the seam
                Assert.assertEquals(4, xs.get(1)); // slot overlap
                Assert.assertEquals(5, xs.get(2)); // slot overlap
                Assert.assertEquals("only the two slot rows served from the tier", 2, cursor.inMemRowsServed());
                Assert.assertEquals("both slot rows are flushed overlap, not lead", 0, cursor.leadRowsServed());
            }
        });
    }

    @Test
    public void testEmptyBaseScanNotWrappedAndDirectWrapperDelegatesIsEmpty() throws Exception {
        assertMemoryLeak(() -> {
            Assert.assertTrue("PLAN_PARANOIA_MODE must be active", ParanoiaState.PLAN_PARANOIA_MODE);
            buildMixedFlushedPlusLead();
            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            final LiveViewInMemoryTier tier = instance.getInMemoryTier();
            Assert.assertNotNull(tier);
            Assert.assertTrue("tier must hold rows", tier.getSlot(tier.getPublishedIdx()).rowCount() > 0);
            Assert.assertTrue("live view must have unflushed lead rows", instance.getLeadRowCount() > 0);

            final String[] bareEmptySqls = {
                    "SELECT * FROM lv WHERE ts = '2026-01-05' AND ts = '2026-01-01'",
                    "SELECT * FROM lv WHERE ts = '2026-01-05' AND ts = '2026-01-01' AND x > 0",
                    "SELECT * FROM lv WHERE ts = '2026-01-05' AND ts = '2026-01-01' LATEST ON ts PARTITION BY g",
                    "SELECT * FROM lv WHERE ts > ts LATEST ON ts PARTITION BY g",
                    "SELECT * FROM lv WHERE ts > ts",
                    "SELECT * FROM lv WHERE false"
            };
            final String emptyHeader = "ts\tx\tg\trn\n";
            final String expectedAllRows = """
                    ts\tx\tg\trn
                    2026-05-12T00:00:01.000000Z\t1\taa\t1
                    2026-05-12T00:00:02.000000Z\t2\tbb\t2
                    2026-05-12T00:00:03.000000Z\t3\taa\t3
                    2026-05-12T00:00:04.000000Z\t4\tcc\t4
                    2026-05-12T00:00:05.000000Z\t5\tbb\t5
                    """;
            final AtomicBoolean slotPinned = new AtomicBoolean();

            try {
                for (boolean isLegacyPlanner : new boolean[]{false, true}) {
                    setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, isLegacyPlanner ? "true" : "false");
                    for (String sql : bareEmptySqls) {
                        slotPinned.set(false);
                        LiveViewRecordCursorFactory.setOnSlotPinnedHook(() -> slotPinned.set(true));
                        try {
                            assertQuery(sql)
                                    .noLeakCheck()
                                    .timestamp("ts")
                                    .withPlanContaining("Empty table")
                                    .withPlanNotContaining("LiveView")
                                    .returns(emptyHeader);

                            try (RecordCursorFactory factory = select(sql)) {
                                final RecordCursorFactory compiled = factory instanceof QueryProgress ? factory.getBaseFactory() : factory;
                                Assert.assertTrue("empty live-view query must report isEmpty(): " + sql, compiled.isEmpty());
                                for (RecordCursorFactory f = compiled; f != null; f = f.getBaseFactory()) {
                                    Assert.assertFalse("empty scan must not be wrapped in LiveViewRecordCursorFactory: " + sql,
                                            f instanceof LiveViewRecordCursorFactory);
                                }
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    Assert.assertFalse(cursor.hasNext());
                                    Assert.assertFalse("empty scan must not pin tier: " + sql, slotPinned.get());
                                    Assert.assertFalse("empty scan must not hold tier pin: " + sql, isPublishedSlotReaderPinned(tier));
                                }
                            }
                        } finally {
                            LiveViewRecordCursorFactory.setOnSlotPinnedHook(null);
                        }
                        Assert.assertFalse("tier must remain unpinned after cursor close", isPublishedSlotReaderPinned(tier));
                    }

                    // Empty live-view scans composed under outer operators also succeed without tier pinning.
                    assertQuery("SELECT g, count(*) FROM lv WHERE ts = '2026-01-05' AND ts = '2026-01-01' GROUP BY g")
                            .noLeakCheck()
                            .withPlanContaining("Empty table")
                            .withPlanNotContaining("LiveView")
                            .returns("g\tcount\n");
                    assertQuery("SELECT * FROM lv WHERE ts = '2026-01-05' AND ts = '2026-01-01' ORDER BY ts DESC LIMIT 5")
                            .noLeakCheck()
                            .timestampDesc("ts")
                            .withPlanContaining("Empty table")
                            .withPlanNotContaining("LiveView")
                            .returns(emptyHeader);
                    Assert.assertFalse("tier must remain unpinned", isPublishedSlotReaderPinned(tier));

                    // Contrast: non-empty live-view scans wrap in LiveViewRecordCursorFactory, report
                    // isEmpty() == false, and route unflushed in-memory lead rows under both planners.
                    assertQuery("SELECT * FROM lv")
                            .noLeakCheck()
                            .timestamp("ts")
                            .expectSize()
                            .withPlanContaining("LiveView")
                            .returns(expectedAllRows);
                    try (RecordCursorFactory factory = select("SELECT * FROM lv")) {
                        final LiveViewRecordCursorFactory lvf = unwrapLvFactory(factory);
                        Assert.assertFalse("non-empty LiveViewRecordCursorFactory must report isEmpty() == false", lvf.isEmpty());
                        try (LiveViewRecordCursor cursor = (LiveViewRecordCursor) lvf.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.isRoutingEligible());
                            int count = 0;
                            while (cursor.hasNext()) {
                                count++;
                            }
                            Assert.assertEquals(5, count);
                            Assert.assertEquals(2, cursor.leadRowsServed());
                        }
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "false");
            }

            // Direct wrapper contract: a LiveViewRecordCursorFactory constructed over an empty base
            // delegates isEmpty(), reports inMemory: false, and short-circuits cursor opens without
            // pinning the tier while still delegating base.getCursor() checks (authorization and
            // circuit breaker).
            final GenericRecordMetadata emptyMeta = new GenericRecordMetadata()
                    .add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP))
                    .add(new TableColumnMetadata("x", ColumnType.INT));
            emptyMeta.setTimestampIndex(0);
            final TableToken lvToken = instance.getLiveViewToken();
            final ObjList<PartitionFrameCursorFactory> frames = new ObjList<>(1);
            try (TableReader reader = engine.getReader(lvToken)) {
                frames.add(new FullPartitionFrameCursorFactory(
                        lvToken,
                        reader.getMetadataVersion(),
                        TableDescriptor.of(reader.getMetadata()),
                        ORDER_ASC,
                        null,
                        false
                ));
            }
            final EmptyTableRecordCursorFactory emptyBase = new EmptyTableRecordCursorFactory(emptyMeta, frames);
            try (LiveViewRecordCursorFactory wrapper = new LiveViewRecordCursorFactory(engine, lvToken, emptyBase)) {
                Assert.assertTrue("wrapper over empty base must report isEmpty()", wrapper.isEmpty());
                final TextPlanSink planSink = new TextPlanSink();
                planSink.of(wrapper, sqlExecutionContext);
                TestUtils.assertContains(planSink.getSink().toString(), "inMemory: false");

                slotPinned.set(false);
                LiveViewRecordCursorFactory.setOnSlotPinnedHook(() -> slotPinned.set(true));
                try {
                    try (RecordCursor cursor = wrapper.getCursor(sqlExecutionContext)) {
                        Assert.assertFalse(cursor.hasNext());
                        Assert.assertFalse("empty wrapper getCursor must not pin tier", slotPinned.get());
                        Assert.assertFalse("empty wrapper must not hold tier pin", isPublishedSlotReaderPinned(tier));
                    }
                    Assert.assertNull(wrapper.getPageFrameCursor(sqlExecutionContext, ORDER_ASC));
                    Assert.assertNull(wrapper.getTimeFrameCursor(sqlExecutionContext));
                    Assert.assertFalse("empty wrapper frame/time-frame opens must not pin tier", slotPinned.get());

                    final SqlExecutionContextImpl deniedCtx = new SqlExecutionContextImpl(engine, 1);
                    deniedCtx.with(DenyAllSecurityContext.INSTANCE);
                    try (RecordCursor ignored = wrapper.getCursor(deniedCtx)) {
                        Assert.fail("expected permission denied from base.getCursor()");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "permission denied");
                    }
                    Assert.assertFalse("denied empty wrapper getCursor must not pin tier", slotPinned.get());
                    Assert.assertFalse("denied empty wrapper must not hold tier pin", isPublishedSlotReaderPinned(tier));

                    final AtomicBooleanCircuitBreaker cancelledBreaker = new AtomicBooleanCircuitBreaker(engine);
                    cancelledBreaker.cancel();
                    final SqlExecutionContextImpl cancelledCtx = new SqlExecutionContextImpl(engine, 1);
                    cancelledCtx.with(AllowAllSecurityContext.INSTANCE, null, null, -1, cancelledBreaker);
                    try (RecordCursor ignored = wrapper.getCursor(cancelledCtx)) {
                        Assert.fail("expected query cancelled from base.getCursor()");
                    } catch (CairoException e) {
                        Assert.assertTrue("expected cancelled error, got: " + e.getFlyweightMessage(), e.isCancellation());
                    }
                    Assert.assertFalse("cancelled empty wrapper getCursor must not pin tier", slotPinned.get());
                    Assert.assertFalse("cancelled empty wrapper must not hold tier pin", isPublishedSlotReaderPinned(tier));
                } finally {
                    LiveViewRecordCursorFactory.setOnSlotPinnedHook(null);
                }
            }
        });
    }

    @Test
    public void testSkipRowsFrameSkipsIntoSlotTail() throws Exception {
        // The whole disk region sits inside the IN MEMORY window (seam at the
        // minimum ts), so every row routes through the slot. A tail skip must land
        // directly on the slot's tail WITHOUT walking the skipped rows through
        // hasNext() - the row-by-row default would have counted them.
        assertMemoryLeak(() -> {
            buildFlushedPlusLead(); // disk: x 1..3; lead (RAM): x 4,5; diskRoutedCount == 0
            try (
                    RecordCursorFactory factory = select("SELECT * FROM lv");
                    LiveViewRecordCursor cursor = openLvCursor(factory)
            ) {
                Assert.assertTrue(cursor.isRoutingEligible());
                Assert.assertEquals("size folds the lead onto disk", 5, cursor.size());

                // Emulate LIMIT -2: skip 3, take 2.
                RecordCursor.Counter counter = new RecordCursor.Counter();
                counter.set(3);
                cursor.skipRows(counter, 2);
                Assert.assertEquals("skip consumes exactly the requested rows", 0, counter.get());
                Assert.assertEquals("fast path positions without serving", 0, cursor.inMemRowsServed());
                Assert.assertEquals(0, cursor.leadRowsServed());

                // The two surviving rows are the un-flushed lead (x 4,5).
                Record record = cursor.getRecord();
                LongList xs = new LongList();
                while (cursor.hasNext()) {
                    xs.add(record.getInt(1));
                }
                Assert.assertEquals(2, xs.size());
                Assert.assertEquals(4, xs.get(0));
                Assert.assertEquals(5, xs.get(1));
                Assert.assertEquals("only the two tail rows served from the tier", 2, cursor.inMemRowsServed());
                Assert.assertEquals("both tail rows are un-flushed lead", 2, cursor.leadRowsServed());
            }
        });
    }

    // Builds an LV with 3 flushed rows (A) on disk and 2 un-flushed lead rows (B)
    // in the tier: cycle 1 flushes A (the first tick always flushes); cycle 2
    // refreshes B within the FLUSH EVERY window, so the refresh publishes B as the
    // lead without flushing. The clock stays at 0 (set in the class @Before) so the
    // second refresh is inside FLUSH EVERY relative to the first flush at t=0.
    // buildFlushedPlusLead with the lead's minimum timestamp TIED to the last flushed
    // row's. crossCommitO3 compares txnMinTs < latestSeen strictly, so a commit whose
    // minimum equals the frontier is an ordinary additive append, not an O3 rewrite: the
    // extra ts=03 row lands on top as lead. Disk therefore holds a row at exactly the
    // lead's minimum timestamp - the ts the post-restart pure-lead slot stamps as its seam.
    private void buildFlushedPlusLeadWithFrontierTie() throws Exception {
        execute("CREATE TABLE base (ts TIMESTAMP, x INT, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
        setCurrentMicros(0L);
        execute("CREATE LIVE VIEW lv FLUSH EVERY 1s IN MEMORY 30m START FROM NOW AS " +
                "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            execute("INSERT INTO base (ts, x) VALUES " +
                    "('2026-05-12T00:00:01.000000Z', 1), " +
                    "('2026-05-12T00:00:02.000000Z', 2), " +
                    "('2026-05-12T00:00:03.000000Z', 3)");
            drainWalQueue();
            drainJob(job); // clock 0: first tick flushes rows 1-3 to disk

            execute("INSERT INTO base (ts, x) VALUES " +
                    "('2026-05-12T00:00:03.000000Z', 4), " +
                    "('2026-05-12T00:00:04.000000Z', 5)");
            drainWalQueue();
            drainJob(job); // clock still 0: refresh as the un-flushed lead, no flush
        }
    }

    // The only fixture where all three of leadStart, diskSize and slot rowCount differ, so
    // it is the one that can tell the routing modes' band arithmetic apart. The IN MEMORY
    // window evicts the first cycle (as createSeamSplitLv's does) AND a final refresh lands
    // inside FLUSH EVERY, so the slot ends up a PROPER suffix of disk plus a lead:
    //
    //   disk    : 5 applied rows, x = 1..5
    //   slot    : 4 rows - x = 4, 5 (the overlap, also on disk) then x = 6, 7 (the lead)
    //   leadStart = 2, slot rowCount = 4, disk size = 5, total = 7 rows
    //
    // buildFlushedPlusLead cannot substitute: its 30m window keeps everything resident, so
    // the slot holds every row and leadStart == diskSize. The seam's disk band
    // (diskSize - leadStart) is then 0 while lead-only's is the whole disk, and the two
    // degenerate into each other - a lead-only skip using the seam's arithmetic still lands
    // on the right row there, and the arm passes while testing nothing.
    private void buildEvictedOverlapPlusLead() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_IN_MEMORY_BUFFER_GROWTH_BYTES, 0);
        execute("CREATE TABLE base (ts TIMESTAMP, x INT, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
        setCurrentMicros(0L);
        execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 1s START FROM NOW AS " +
                "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
        final long dataStart = 1_700_000_000_000_000L;
        final long cycle2Start = dataStart + 5_000_000L; // 5s on, so the first cycle falls out of the 1s window
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            execute("INSERT INTO base (ts, x) VALUES " +
                    "(" + (dataStart + 1) + ", 1), (" + (dataStart + 2) + ", 2), (" + (dataStart + 3) + ", 3)");
            drainWalQueue();
            setCurrentMicros(250_000L); // > FLUSH EVERY 100ms: flushes x = 1..3
            drainJob(job);

            execute("INSERT INTO base (ts, x) VALUES " +
                    "(" + (cycle2Start + 1) + ", 4), (" + (cycle2Start + 2) + ", 5)");
            drainWalQueue();
            setCurrentMicros(500_000L); // 250ms on: flushes x = 4, 5 and evicts x = 1..3 from the slot
            drainJob(job);

            execute("INSERT INTO base (ts, x) VALUES " +
                    "(" + (cycle2Start + 3) + ", 6), (" + (cycle2Start + 4) + ", 7)");
            drainWalQueue();
            setCurrentMicros(550_000L); // only 50ms on, inside FLUSH EVERY: x = 6, 7 stay the un-flushed lead
            drainJob(job);
        }
        drainWalQueue();
    }

    private void buildFlushedPlusLead() throws Exception {
        execute("CREATE TABLE base (ts TIMESTAMP, x INT, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
        setCurrentMicros(0L);
        execute("CREATE LIVE VIEW lv FLUSH EVERY 1s IN MEMORY 30m START FROM NOW AS " +
                "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            execute("INSERT INTO base (ts, x) VALUES " +
                    "('2026-05-12T00:00:01.000000Z', 1), " +
                    "('2026-05-12T00:00:02.000000Z', 2), " +
                    "('2026-05-12T00:00:03.000000Z', 3)");
            drainWalQueue();
            drainJob(job); // clock 0: first tick flushes A to disk

            execute("INSERT INTO base (ts, x) VALUES " +
                    "('2026-05-12T00:00:04.000000Z', 4), " +
                    "('2026-05-12T00:00:05.000000Z', 5)");
            drainWalQueue();
            drainJob(job); // clock still 0: refresh B as the un-flushed lead, no flush
        }
    }

    // Four-column variant of buildFlushedPlusLead (ts, x INT, g SYMBOL, rn LONG) so a
    // projection can prune or reorder AROUND a column and move g off its tier index:
    // SELECT ts, g maps output 1 to tier column 2. 3 flushed rows on disk (symbols
    // aa=0, bb=1 in LV id space), then a 2-row un-flushed lead where 'cc' is brand new
    // (id 2, resolvable only from the tier's symbol cache) and 'bb' re-occurs
    // (committed id 1, resolvable via the disk reader).
    private void buildMixedFlushedPlusLead() throws Exception {
        execute("CREATE TABLE base (ts TIMESTAMP, x INT, g SYMBOL, pg SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
        setCurrentMicros(0L);
        execute("CREATE LIVE VIEW lv FLUSH EVERY 1s IN MEMORY 30m START FROM NOW AS " +
                "SELECT ts, x, g, count(*) OVER (PARTITION BY pg ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            execute("INSERT INTO base (ts, x, g) VALUES " +
                    "('2026-05-12T00:00:01.000000Z', 1, 'aa'), " +
                    "('2026-05-12T00:00:02.000000Z', 2, 'bb'), " +
                    "('2026-05-12T00:00:03.000000Z', 3, 'aa')");
            drainWalQueue();
            drainJob(job); // clock 0: first tick flushes the batch to disk (aa=0, bb=1)

            execute("INSERT INTO base (ts, x, g) VALUES " +
                    "('2026-05-12T00:00:04.000000Z', 4, 'cc'), " +
                    "('2026-05-12T00:00:05.000000Z', 5, 'bb')");
            drainWalQueue();
            drainJob(job); // clock still 0: refresh the lead (cc new, bb committed), no flush
        }
    }

    // SYMBOL variant of buildFlushedPlusLead: 3 flushed rows (symbols aa=0, bb=1 in
    // LV id space) on disk, then a 2-row un-flushed lead where 'cc' is brand new
    // (assigned id 2, resolvable only from the tier's symbol cache) and 'bb'
    // re-occurs (committed id 1, resolvable via the disk reader). Exercises both
    // overlay bands.
    private void buildSymbolFlushedPlusLead() throws Exception {
        execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, pg SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
        setCurrentMicros(0L);
        execute("CREATE LIVE VIEW lv FLUSH EVERY 1s IN MEMORY 30m START FROM NOW AS " +
                "SELECT ts, g, count(*) OVER (PARTITION BY pg ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            execute("INSERT INTO base (ts, g) VALUES " +
                    "('2026-05-12T00:00:01.000000Z', 'aa'), " +
                    "('2026-05-12T00:00:02.000000Z', 'bb'), " +
                    "('2026-05-12T00:00:03.000000Z', 'aa')");
            drainWalQueue();
            drainJob(job); // clock 0: first tick flushes the batch to disk (aa=0, bb=1)

            execute("INSERT INTO base (ts, g) VALUES " +
                    "('2026-05-12T00:00:04.000000Z', 'cc'), " +
                    "('2026-05-12T00:00:05.000000Z', 'bb')");
            drainWalQueue();
            drainJob(job); // clock still 0: refresh the lead (cc new, bb committed), no flush
        }
    }

    // Two-SYMBOL variant: 3 flushed rows (all g != h, no NULLs, so both committed symbol
    // tables report containsNullValue() == false) on disk, then a 2-row un-flushed lead
    // whose first row is (NULL, NULL) - a value that exists as a symbol NULL only in RAM -
    // and whose second row is a non-NULL g != h pair. Supplies the lead-only NULL for both
    // interpreted SYMBOL equality semantics and keyed ASOF NULL-domain mapping coverage.
    private void buildTwoSymbolFlushedPlusNullLead() throws Exception {
        execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, h SYMBOL, pg SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
        setCurrentMicros(0L);
        execute("CREATE LIVE VIEW lv FLUSH EVERY 1s IN MEMORY 30m START FROM NOW AS " +
                "SELECT ts, g, h, count(*) OVER (PARTITION BY pg ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            execute("INSERT INTO base (ts, g, h) VALUES " +
                    "('2026-05-12T00:00:01.000000Z', 'aa', 'xx'), " +
                    "('2026-05-12T00:00:02.000000Z', 'bb', 'yy'), " +
                    "('2026-05-12T00:00:03.000000Z', 'aa', 'xx')");
            drainWalQueue();
            drainJob(job); // clock 0: first tick flushes the batch to disk (no NULLs committed)

            execute("INSERT INTO base (ts, g, h) VALUES " +
                    "('2026-05-12T00:00:04.000000Z', NULL, NULL), " +
                    "('2026-05-12T00:00:05.000000Z', 'cc', 'dd')");
            drainWalQueue();
            drainJob(job); // clock still 0: refresh the lead (NULL,NULL new to RAM), no flush
        }
    }

    // Asserts a QUERY-LEVEL LV read - the LIMIT / filter wrappers above the LV factory
    // included, unlike readInner, which drains the LV cursor directly and so never sees
    // them (a LIMIT asserted through readInner silently tests nothing). printSql, not
    // assertQuery, for the same reason as assertLvMatchesOracle below.
    private static void assertLvQuery(String sql, String expected) throws SqlException {
        StringSink sink = new StringSink();
        printSql(sql, sink);
        Assert.assertEquals("LV read mismatch for: " + sql, expected, sink.toString());
    }

    // Asserts the LV read (tier on) is byte-identical to an oracle SQL - a
    // from-scratch recompute over the base table. Uses printSql (not assertQuery,
    // whose battery calls engine.clear() and so wipes the un-flushed lead).
    private static void assertLvMatchesOracle(String lvSql, String oracleSql) throws SqlException {
        StringSink lv = new StringSink();
        printSql(lvSql, lv);
        StringSink oracle = new StringSink();
        printSql(oracleSql, oracle);
        Assert.assertEquals("LV read must match oracle [" + lvSql + "] vs [" + oracleSql + "]",
                oracle.toString(), lv.toString());
    }

    // Fails `open` at the point the disk cursor is open but the tier slot is not yet
    // pinned, and asserts the failure propagates instead of handing back a cursor. The
    // hook is single-shot but disarmed anyway: an open that throws before it fires would
    // otherwise leave it armed for the next read.
    private static void assertOpenFailsBeforePin(LvCursorOpen open) {
        LiveViewRecordCursorFactory.setOnDiskCursorOpenedHook(LiveViewInMemReadTest::throwInjectedOpenFailure);
        try {
            assertInjectedOpenFailure(open);
        } finally {
            LiveViewRecordCursorFactory.setOnDiskCursorOpenedHook(null);
        }
    }

    // Fails `open` with the tier slot pinned - the window where only the read's own
    // release can give the slot back.
    private static void assertOpenFailsWithPinHeld(LvCursorOpen open) {
        LiveViewRecordCursorFactory.setOnSlotPinnedHook(LiveViewInMemReadTest::throwInjectedOpenFailure);
        try {
            assertInjectedOpenFailure(open);
        } finally {
            LiveViewRecordCursorFactory.setOnSlotPinnedHook(null);
        }
    }

    // Asserts the armed injection reaches the caller and that the failed open took the
    // disk cursor down with it. The Misc.free is unreachable while the injection fires -
    // it exists so that a fire point the open never reaches fails as a missing exception
    // rather than as a leaked cursor on top of it.
    // <p>
    // The busy-reader count is the assertion that carries the disk cursor here, not
    // assertMemoryLeak: the base factory OWNS the cursor instance it hands out and frees
    // it on its own close(), so a strand shows up only while the factory is still open -
    // which is exactly the window a cached factory leaves a live server in.
    private static void assertInjectedOpenFailure(LvCursorOpen open) {
        try {
            Misc.free(open.open());
            Assert.fail("the injected failure must propagate out of the cursor open");
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), INJECTED_OPEN_FAILURE);
        } catch (SqlException e) {
            throw new AssertionError("unexpected compile-time failure", e);
        }
        Assert.assertEquals("a failed open must not strand the disk reader", 0, engine.getBusyReaderCount());
    }

    private static void throwInjectedOpenFailure() {
        throw CairoException.critical(0).put(INJECTED_OPEN_FAILURE);
    }

    // Runs the LV SELECT with the fence forced off (disk-only, by mismatching both
    // slots' stamps) and asserts the output equals an oracle SQL - the applied
    // prefix. Restores the stamps afterwards.
    private static void assertDiskOnlyMatchesOracle(String lvSql, String oracleSql) throws SqlException {
        LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
        Assert.assertNotNull(instance);
        LiveViewInMemoryTier tier = instance.getInMemoryTier();
        Assert.assertNotNull(tier);
        long s0 = tier.getSlot(0).lvSeqTxn();
        long s1 = tier.getSlot(1).lvSeqTxn();
        tier.getSlot(0).setLvSeqTxn(mismatch(s0));
        tier.getSlot(1).setLvSeqTxn(mismatch(s1));
        StringSink diskOnly = new StringSink();
        try {
            printSql(lvSql, diskOnly);
        } finally {
            tier.getSlot(0).setLvSeqTxn(s0);
            tier.getSlot(1).setLvSeqTxn(s1);
        }
        StringSink oracle = new StringSink();
        printSql(oracleSql, oracle);
        Assert.assertEquals("disk-only read must match oracle for: " + lvSql, oracle.toString(), diskOnly.toString());
    }

    // Proves a routing-eligible shape actually engages the tier before running the
    // differential oracle: the inner cursor must be routing-eligible and serve at
    // least one in-mem row, otherwise a fence regression that silently routed the
    // shape disk-only would still pass assertModeBMatchesDiskOnly (both sides read
    // disk). The inner read walks the whole LiveView cursor, so a LIMIT / outer
    // WHERE wrapper does not suppress the counter.
    private static void assertModeBEngagesAndMatchesDiskOnly(String sql) throws SqlException {
        InnerRead read = readInner(sql);
        Assert.assertTrue("shape must stay routing-eligible: " + sql, read.routingEligible);
        Assert.assertTrue("shape must serve in-mem rows: " + sql, read.inMemRowsServed > 0);
        assertModeBMatchesDiskOnly(sql);
    }

    // Runs the SELECT with the tier on (Mode B) and then with the fence forced
    // off (disk-only, achieved by mismatching both slots' stamps), and asserts
    // the two outputs are byte-identical. Restores the stamps afterwards.
    private static void assertModeBMatchesDiskOnly(String sql) throws SqlException {
        StringSink modeB = new StringSink();
        printSql(sql, modeB);

        LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
        Assert.assertNotNull(instance);
        LiveViewInMemoryTier tier = instance.getInMemoryTier();
        Assert.assertNotNull(tier);
        long s0 = tier.getSlot(0).lvSeqTxn();
        long s1 = tier.getSlot(1).lvSeqTxn();
        tier.getSlot(0).setLvSeqTxn(mismatch(s0));
        tier.getSlot(1).setLvSeqTxn(mismatch(s1));
        StringSink diskOnly = new StringSink();
        try {
            printSql(sql, diskOnly);
        } finally {
            tier.getSlot(0).setLvSeqTxn(s0);
            tier.getSlot(1).setLvSeqTxn(s1);
        }
        Assert.assertEquals("Mode B vs disk-only mismatch for: " + sql, diskOnly.toString(), modeB.toString());
    }

    // Overwrites the checkpoint timeline's whole superblock so neither A/B slot
    // passes its own checksum and the restore finds no generation it may trust.
    // This is the recoverable STRUCTURAL corruption class (bit rot / truncation / a
    // renamed window-function class) - distinct from a version-mismatch
    // compatibility break, which the restore reports separately and which
    // invalidates the view.
    private static void corruptCheckpointTimeline(TableToken liveViewToken) {
        final CairoConfiguration cfg = configuration;
        try (Path checkpointsDir = new Path(); Path timelinePath = new Path()) {
            checkpointsDir.of(cfg.getDbRoot())
                    .concat(liveViewToken)
                    .concat(LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME);
            LiveViewCheckpointLayout.timelinePath(timelinePath, checkpointsDir);
            Assert.assertTrue("the timeline superblock must exist on disk: " + timelinePath,
                    cfg.getFilesFacade().exists(timelinePath.$()));
            final long length = cfg.getFilesFacade().length(timelinePath.$());
            Assert.assertTrue(length > 0);
            try (MemoryCMARW mem = Vm.getCMARWInstance()) {
                mem.of(
                        cfg.getFilesFacade(),
                        timelinePath.$(),
                        cfg.getFilesFacade().getPageSize(),
                        length,
                        MemoryTag.MMAP_DEFAULT,
                        CairoConfiguration.O_NONE
                );
                for (long i = 0; i < length; i++) {
                    mem.putByte(i, (byte) 0xAB);
                }
                mem.sync(false);
            }
        }
    }

    // Creates a fixed-width LV with the in-mem tier on, ingests two rows, and
    // drives one refresh cycle so the published slot is populated and stamped.
    private void createIngestRefresh() throws Exception {
        execute("CREATE TABLE base (ts TIMESTAMP, x INT, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE LIVE VIEW lv FLUSH EVERY 1s IN MEMORY 30m START FROM NOW AS " +
                "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base WHERE x > 0");
        execute("INSERT INTO base (ts, x) VALUES " +
                "('2026-05-12T00:00:00.000001Z', 4), " +
                "('2026-05-12T00:00:00.000002Z', 9)");
        drainWalQueue();
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            drainJob(job);
        }
        drainWalQueue();
    }

    // Builds an LV whose published in-mem slot holds only a recent suffix while
    // disk holds the full history, so the seam falls in the middle. growth.bytes
    // = 0 forces the slow-path (and its IN MEMORY eviction) every cycle; the two
    // ingest cycles are 5s apart, beyond the 1s IN MEMORY window, so cycle 2
    // evicts cycle 1 from the slot. Result: disk has 5 rows, the slot has the 2
    // most recent (seam = cycle-2 minimum).
    private void createSeamSplitLv() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_IN_MEMORY_BUFFER_GROWTH_BYTES, 0);
        execute("CREATE TABLE base (ts TIMESTAMP, x INT, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
        // Pin the CREATE wall clock below the data so every row stays in-frame.
        setCurrentMicros(0L);
        execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 1s START FROM NOW AS " +
                "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base WHERE x > 0");
        final long dataStart = 1_700_000_000_000_000L;
        final long cycle2Start = dataStart + 5_000_000L; // 5s later, beyond IN MEMORY 1s
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            execute("INSERT INTO base (ts, x) VALUES " +
                    "(" + (dataStart + 1) + ", 1), (" + (dataStart + 2) + ", 2), (" + (dataStart + 3) + ", 3)");
            drainWalQueue();
            setCurrentMicros(250_000L); // > FLUSH EVERY 100ms
            drainJob(job);

            execute("INSERT INTO base (ts, x) VALUES " +
                    "(" + (cycle2Start + 1) + ", 4), (" + (cycle2Start + 2) + ", 5)");
            drainWalQueue();
            setCurrentMicros(500_000L);
            drainJob(job);
        }
        drainWalQueue();
    }

    // Like createSeamSplitLv, but the base carries var-size passthrough columns
    // (vs STRING, vv VARCHAR) so the in-mem slot holds var-length (data, aux)
    // regions. Disk ends up with the first 3 rows, the pinned slot with the 2 most
    // recent; each row's var-size values are distinct (and of different lengths) so
    // an aliased read across records surfaces as a value mismatch.
    private void createVarSizeSeamSplitLv() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_IN_MEMORY_BUFFER_GROWTH_BYTES, 0);
        execute("CREATE TABLE base (ts TIMESTAMP, vs STRING, vv VARCHAR, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
        setCurrentMicros(0L);
        execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 1s START FROM NOW AS " +
                "SELECT ts, vs, vv, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
        final long dataStart = 1_700_000_000_000_000L;
        final long cycle2Start = dataStart + 5_000_000L; // 5s later, beyond IN MEMORY 1s
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            execute("INSERT INTO base (ts, vs, vv) VALUES " +
                    "(" + (dataStart + 1) + ", 'a1', 'v1'), " +
                    "(" + (dataStart + 2) + ", 'a2', 'v2'), " +
                    "(" + (dataStart + 3) + ", 'a3', 'v3')");
            drainWalQueue();
            setCurrentMicros(250_000L); // > FLUSH EVERY 100ms
            drainJob(job);

            execute("INSERT INTO base (ts, vs, vv) VALUES " +
                    "(" + (cycle2Start + 1) + ", 'bbbb4', 'vvvv4'), " +
                    "(" + (cycle2Start + 2) + ", 'ccccc5', 'wwwww5')");
            drainWalQueue();
            setCurrentMicros(500_000L);
            drainJob(job);
        }
        drainWalQueue();
    }

    // Like createSeamSplitLv, but the base carries a non-cached SYMBOL passthrough
    // column so the pinned slot's flushed (overlap) rows resolve their symbol
    // through the LV table's disk symbol table. With the cache off that base hands
    // out two distinct reused flyweights for valueOf/valueBOf, which is what makes
    // getSymA vs getSymB aliasing observable. Disk ends up with the first 3 rows,
    // the slot with the 2 most recent - each carrying a distinct symbol.
    private void createSymbolSeamSplitLvNoCache() throws Exception {
        setProperty(PropertyKey.CAIRO_DEFAULT_SYMBOL_CACHE_FLAG, "false");
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_IN_MEMORY_BUFFER_GROWTH_BYTES, 0);
        execute("CREATE TABLE base (ts TIMESTAMP, s SYMBOL, x INT, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
        setCurrentMicros(0L);
        execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms IN MEMORY 1s START FROM NOW AS " +
                "SELECT ts, s, x, count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base WHERE x > 0");
        final long dataStart = 1_700_000_000_000_000L;
        final long cycle2Start = dataStart + 5_000_000L; // 5s later, beyond IN MEMORY 1s
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            execute("INSERT INTO base (ts, s, x) VALUES " +
                    "(" + (dataStart + 1) + ", 'aaa', 1), " +
                    "(" + (dataStart + 2) + ", 'bbb', 2), " +
                    "(" + (dataStart + 3) + ", 'ccc', 3)");
            drainWalQueue();
            setCurrentMicros(250_000L); // > FLUSH EVERY 100ms
            drainJob(job);

            execute("INSERT INTO base (ts, s, x) VALUES " +
                    "(" + (cycle2Start + 1) + ", 'ddd', 4), " +
                    "(" + (cycle2Start + 2) + ", 'eee', 5)");
            drainWalQueue();
            setCurrentMicros(500_000L);
            drainJob(job);
        }
        drainWalQueue();
    }

    // A SELECT of rowCount rows carrying one column of every type the in-mem tier stores: each
    // fixed-width width (1 / 2 / 4 / 8 / 16 / 32 bytes, across the plain, GEOHASH and DECIMAL
    // families), SYMBOL, and all four var-size types. Non-zero null rates keep the per-type NULL
    // sentinels in the data - a fixed-width NULL is just a byte pattern the tier's memcpy has to
    // carry through verbatim. Doubles as the empty-CTAS schema source (rowCount 0), so the
    // declared column types cannot drift from the values inserted into them.
    // Every column everyTierTypeSelect projects, named explicitly and in table order. A live
    // view cannot use a wildcard - it would re-expand against the base metadata on a recompile
    // - so its CREATE has to name them. The oracle query keeps its "*", which expands to this
    // same order.
    private static String everyTierTypeColumns() {
        return "a_boolean, a_byte, a_short, a_char, an_int, a_long, a_float, a_double," +
                " a_symbol, an_ipv4, a_uuid, a_long256, a_geo_byte, a_geo_short, a_geo_int," +
                " a_geo_long, a_decimal8, a_decimal16, a_decimal32, a_decimal64, a_decimal128," +
                " a_decimal256, a_string, a_varchar, a_bin, an_array, a_date, ts, pg";
    }

    private static String everyTierTypeSelect(long startMicros, long rowCount) {
        return "SELECT" +
                " rnd_boolean() a_boolean," +
                " rnd_byte() a_byte," +
                " rnd_short() a_short," +
                " rnd_char() a_char," +
                " rnd_int(-1000, 1000, 3) an_int," +
                " rnd_long(-1000, 1000, 3) a_long," +
                " rnd_float(3) a_float," +
                " rnd_double(3) a_double," +
                " rnd_symbol(4, 1, 8, 3) a_symbol," +
                " rnd_ipv4() an_ipv4," +
                " rnd_uuid4() a_uuid," +
                " rnd_long256() a_long256," +
                " rnd_geohash(4) a_geo_byte," +
                " rnd_geohash(12) a_geo_short," +
                " rnd_geohash(24) a_geo_int," +
                " rnd_geohash(40) a_geo_long," +
                " rnd_decimal(2, 1, 3) a_decimal8," +
                " rnd_decimal(4, 2, 3) a_decimal16," +
                " rnd_decimal(9, 2, 3) a_decimal32," +
                " rnd_decimal(18, 3, 3) a_decimal64," +
                " rnd_decimal(38, 7, 3) a_decimal128," +
                " rnd_decimal(76, 10, 3) a_decimal256," +
                " rnd_str(1, 8, 3) a_string," +
                " rnd_varchar(1, 12, 3) a_varchar," +
                " rnd_bin(4, 16, 3) a_bin," +
                " rnd_double_array(1) an_array," +
                " CAST(timestamp_sequence(" + startMicros + ", 100_000) AS DATE) a_date," +
                " timestamp_sequence(" + startMicros + ", 100_000) ts," +
                " CAST(NULL AS SYMBOL) pg" +
                " FROM long_sequence(" + rowCount + ")";
    }

    // Maps a slot stamp to a value the disk reader can never report, forcing the
    // fence off. LONG_NULL slots map to 1 (any non-null mismatch will do).
    private static long mismatch(long seqTxn) {
        return seqTxn == Numbers.LONG_NULL ? 1 : seqTxn + 1_000_000;
    }

    // Unwraps any QueryProgress wrapper to the LiveViewRecordCursorFactory and
    // opens its cursor, so the test can read the fence predicate directly.
    // Probes whether the tier's published slot currently carries a reader pin,
    // without disturbing it: tryAcquireWrite takes the writer sentinel via a
    // 0 -> -1 CAS that succeeds only when no reader holds the slot, in which case
    // the sentinel is released straight back to 0.
    private static boolean isPublishedSlotReaderPinned(LiveViewInMemoryTier tier) {
        final int idx = tier.getPublishedIdx();
        if (tier.tryAcquireWrite(idx) == null) {
            return true;
        }
        tier.releaseWriteWithoutPublish(idx);
        return false;
    }

    private static LiveViewRecordCursor openLvCursor(RecordCursorFactory factory) throws SqlException {
        return (LiveViewRecordCursor) unwrapLvFactory(factory).getCursor(sqlExecutionContext);
    }

    // Opens a fresh inner LiveViewRecordCursor for the SELECT, drains it, and
    // reports the printed output alongside the Mode B observability counters.
    private static InnerRead readInner(String sql) throws SqlException {
        try (RecordCursorFactory factory = select(sql)) {
            LiveViewRecordCursorFactory lvf = unwrapLvFactory(factory);
            try (LiveViewRecordCursor cursor = (LiveViewRecordCursor) lvf.getCursor(sqlExecutionContext)) {
                StringSink out = new StringSink();
                println(lvf.getMetadata(), cursor, out);
                return new InnerRead(
                        out.toString(),
                        cursor.inMemRowsServed(),
                        cursor.leadRowsServed(),
                        cursor.isRoutingEligible(),
                        cursor.routingMode()
                );
            }
        }
    }

    // Drives the LV cursor's OWN skipRows() - the frame-level band split the LIMIT rewrite
    // reaches - then drains what is left, reporting the rows alongside the routing
    // counters. Two things make this necessary rather than a LIMIT query:
    //  - readInner cannot apply a LIMIT at all (the wrapper sits above the LV factory it
    //    unwraps to), and
    //  - a LIMIT query cannot tell WHICH tier served a row. The seqTxn fence guarantees the
    //    slot's overlap band holds the same values as disk, so a skip that lands in the
    //    wrong band still prints the right rows. Only inMemRowsServed separates them.
    private static InnerRead readInnerAfterSkip(String sql, long skip) throws SqlException {
        try (RecordCursorFactory factory = select(sql)) {
            LiveViewRecordCursorFactory lvf = unwrapLvFactory(factory);
            try (LiveViewRecordCursor cursor = (LiveViewRecordCursor) lvf.getCursor(sqlExecutionContext)) {
                RecordCursor.Counter counter = new RecordCursor.Counter();
                counter.add(skip);
                cursor.skipRows(counter, Long.MAX_VALUE);
                Assert.assertEquals("skipRows must consume the whole skip for: " + sql, 0, counter.get());
                StringSink out = new StringSink();
                println(lvf.getMetadata(), cursor, out);
                return new InnerRead(
                        out.toString(),
                        cursor.inMemRowsServed(),
                        cursor.leadRowsServed(),
                        cursor.isRoutingEligible(),
                        cursor.routingMode()
                );
            }
        }
    }

    private static LiveViewRecordCursorFactory unwrapLvFactory(RecordCursorFactory factory) {
        RecordCursorFactory f = factory;
        while (f != null && !(f instanceof LiveViewRecordCursorFactory)) {
            f = f.getBaseFactory();
        }
        Assert.assertNotNull("expected a LiveViewRecordCursorFactory in the plan", f);
        return (LiveViewRecordCursorFactory) f;
    }

    // One inner-cursor open, over either read path: getCursor or getPageFrameCursor. Both
    // hand back a Closeable and both can throw SqlException, so the error-path arms can
    // drive either through the same helper.
    @FunctionalInterface
    private interface LvCursorOpen {
        Closeable open() throws SqlException;
    }

    // Captured output and routing observability counters from one inner-cursor read.
    private static final class InnerRead {
        final long inMemRowsServed;
        final long leadRowsServed;
        final String output;
        final boolean routingEligible;
        // Which LiveViewRecordCursor.ROUTING_* mode the read took. routingEligible alone
        // cannot tell the seam split from a lead-only fallback, and the two serve the
        // slot's bands differently, so a test that cares which one engaged must say so.
        final int routingMode;

        InnerRead(String output, long inMemRowsServed, long leadRowsServed, boolean routingEligible, int routingMode) {
            this.output = output;
            this.inMemRowsServed = inMemRowsServed;
            this.leadRowsServed = leadRowsServed;
            this.routingEligible = routingEligible;
            this.routingMode = routingMode;
        }
    }
}
