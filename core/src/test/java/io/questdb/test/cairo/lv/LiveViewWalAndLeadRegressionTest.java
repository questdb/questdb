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
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.lv.LiveViewRefreshTask;
import io.questdb.cairo.lv.LiveViewStateStore;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.wal.WalDataCursor;
import io.questdb.cairo.wal.WalReader;
import io.questdb.cairo.wal.WalTxnType;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.Numbers;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8s;
import io.questdb.test.std.TestFilesFacadeImpl;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Regression tests for live view WAL segment reading, fd-cache bypass on WalReader,
 * emergency flush behind an un-flushed lead, and fail-closed WAL event I/O handling
 * in applied-base refresh.
 */
public class LiveViewWalAndLeadRegressionTest extends AbstractLiveViewTest {

    private static final String COUNT_VIEW = "SELECT ts, x, count(*) OVER (PARTITION BY g ORDER BY ts "
            + "ROWS BETWEEN 1_000_000 PRECEDING AND CURRENT ROW) AS rn FROM base";

    @Test
    public void testDrainAppliedBaseFailsClosedOnWalEventIoFaultAboveEffectiveSeqTxn() throws Exception {
        final WalEventOpenFault ff = new WalEventOpenFault(WalUtils.WAL_NAME_BASE + "2", false);
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE base (ts TIMESTAMP, x LONG, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base (ts, x, g) VALUES ('2026-01-01T00:00:00.000000Z', 7, 'a')");
            drainWalQueue();

            execute("CREATE LIVE VIEW lv FLUSH EVERY 1h START FROM BEGINNING AS " + COUNT_VIEW);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                // Perform one initial flushed cycle so lastFlushTimeUs is anchored; subsequent
                // commits within the 1h cadence accumulate in RAM as an un-flushed lead.
                execute("INSERT INTO base (ts, x, g) VALUES ('2026-01-01T00:00:00.500000Z', 8, 'a')");
                drainWalQueue();
                driveRefreshToQuiescence(job);

                // Build an un-flushed RAM lead (within the 1h flush interval).
                execute("""
                        INSERT INTO base (ts, x, g) VALUES
                        ('2026-01-01T00:00:01.000000Z', 1, 'a'),
                        ('2026-01-02T00:00:01.000000Z', 11, 'a')""");
                drainWalQueue();
                driveRefreshWithoutFlush(job, "lv");
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(instance);
                Assert.assertTrue("expected an un-flushed RAM lead", instance.getLeadRowCount() > 0);

                // Flip base to DEDUP and apply up to that commit (effectiveSeqTxn).
                execute("ALTER TABLE base DEDUP ENABLE UPSERT KEYS(ts)");
                drainWalQueue();

                // Hold wal1 open so the next INSERT commits into wal2, and leave it unapplied
                // so its seqTxn sits above effectiveSeqTxn (reader.getSeqTxn()).
                final TableToken baseToken = engine.verifyTableName("base");
                try (WalWriter held = engine.getWalWriter(baseToken)) {
                    Assert.assertNotNull(held);
                    execute("INSERT INTO base (ts, x, g) VALUES ('2026-01-02T00:00:05.000000Z', 15, 'a')");
                }

                // Arm I/O fault on wal2/_event while draining the applied base.
                // leadRemovalCheck walks to the end of the sequencer log (past effectiveSeqTxn)
                // and hits the fault; drainAppliedBase must fail closed by flushing the lead
                // instead of throwing an uncaught CairoException and invalidating the view.
                ff.arm();
                setCurrentMicros(currentMicros + 2L * 3600L * 1_000_000L);
                drainJobThroughRetryBackoff(job);
                ff.disarm();

                Assert.assertTrue("expected leadRemovalCheck to hit the injected wal2 _event fault", ff.getFailedOpens() > 0);
                Assert.assertFalse("live view must stay valid after failing closed", instance.isInvalid());
                Assert.assertEquals("failed-closed flush must have zeroed the RAM lead", 0, instance.getLeadRowCount());
                Assert.assertEquals("failed-closed flush must not charge flush retry budget", 0, instance.getFlushRetryCount());
                Assert.assertEquals("failed-closed flush must not arm refresh retry backoff", Numbers.LONG_NULL, instance.getRefreshRetryNotBeforeUs());

                // Apply the trailing commit and verify full convergence.
                final long faultsBeforeConvergence = instance.getRefreshFaultCount();
                drainWalQueue();
                setCurrentMicros(currentMicros + 2L * 3600L * 1_000_000L);
                driveRefreshToQuiescence(job);
                Assert.assertEquals(faultsBeforeConvergence, instance.getRefreshFaultCount());
            }

            assertQuery("SELECT ts, x, rn FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx\trn
                            2026-01-01T00:00:00.000000Z\t7\t1
                            2026-01-01T00:00:00.500000Z\t8\t2
                            2026-01-01T00:00:01.000000Z\t1\t3
                            2026-01-02T00:00:01.000000Z\t11\t4
                            2026-01-02T00:00:05.000000Z\t15\t5
                            """);
        });
    }

    @Test
    public void testDrainAppliedBaseFailsClosedOnTransientWalEventIoFaultWithinEffectiveSeqTxn() throws Exception {
        final WalEventOpenFault ff = new WalEventOpenFault(WalUtils.WAL_NAME_BASE + "2", true);
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE base (ts TIMESTAMP, x LONG, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base (ts, x, g) VALUES ('2026-01-01T00:00:00.000000Z', 7, 'a')");
            drainWalQueue();

            execute("CREATE LIVE VIEW lv FLUSH EVERY 1h START FROM BEGINNING AS " + COUNT_VIEW);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                execute("INSERT INTO base (ts, x, g) VALUES ('2026-01-01T00:00:00.500000Z', 8, 'a')");
                drainWalQueue();
                driveRefreshToQuiescence(job);

                // Build an un-flushed RAM lead.
                execute("""
                        INSERT INTO base (ts, x, g) VALUES
                        ('2026-01-01T00:00:01.000000Z', 1, 'a'),
                        ('2026-01-02T00:00:01.000000Z', 11, 'a')""");
                drainWalQueue();
                driveRefreshWithoutFlush(job, "lv");
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(instance);
                Assert.assertTrue("expected an un-flushed RAM lead", instance.getLeadRowCount() > 0);

                // Flip to DEDUP and commit a deduplicated row plus a new row in wal2
                // (txn <= effectiveSeqTxn). The deduplication makes isRangeProvablyClean()
                // return false so refresh enters drainAppliedBase directly.
                execute("ALTER TABLE base DEDUP ENABLE UPSERT KEYS(ts)");
                final TableToken baseToken = engine.verifyTableName("base");
                try (WalWriter held = engine.getWalWriter(baseToken)) {
                    Assert.assertNotNull(held);
                    execute("""
                            INSERT INTO base (ts, x, g) VALUES
                            ('2026-01-02T00:00:01.000000Z', 11, 'a'),
                            ('2026-01-02T00:00:05.000000Z', 15, 'a')""");
                }
                drainWalQueue();

                // Inject a one-shot I/O fault on the first open of wal2/_event (hit by
                // leadRemovalCheck during drainAppliedBase). Failing closed flushes the RAM
                // lead and recurses into drainAppliedBase, where the second read succeeds
                // without hitting any retry backoff.
                ff.arm();
                setCurrentMicros(currentMicros + 2L * 3600L * 1_000_000L);
                drainJob(job);
                ff.disarm();

                Assert.assertEquals("expected exactly one injected fault on leadRemovalCheck", 1, ff.getFailedOpens());
                Assert.assertFalse("live view must stay valid", instance.isInvalid());
                Assert.assertEquals("failed-closed flush must have zeroed the RAM lead", 0, instance.getLeadRowCount());
                Assert.assertEquals("must converge without charging flush retry budget", 0, instance.getFlushRetryCount());
                Assert.assertEquals("must converge without arming refresh retry backoff", Numbers.LONG_NULL, instance.getRefreshRetryNotBeforeUs());
            }

            assertQuery("SELECT ts, x, rn FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx\trn
                            2026-01-01T00:00:00.000000Z\t7\t1
                            2026-01-01T00:00:00.500000Z\t8\t2
                            2026-01-01T00:00:01.000000Z\t1\t3
                            2026-01-02T00:00:01.000000Z\t11\t4
                            2026-01-02T00:00:05.000000Z\t15\t5
                            """);
        });
    }

    @Test
    public void testIncrementalRefreshEmergencyFlushBehindLeadWithDualPinnedSlots() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, x LONG, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base (ts, x, g) VALUES ('2026-01-01T00:00:00.000000Z', 7, 'a')");
            drainWalQueue();

            execute("CREATE LIVE VIEW lv FLUSH EVERY 1h START FROM BEGINNING AS " + COUNT_VIEW);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                // Anchor lastFlushTimeUs with a flushed commit so subsequent commits build a RAM lead.
                execute("INSERT INTO base (ts, x, g) VALUES ('2026-01-01T00:00:00.500000Z', 8, 'a')");
                drainWalQueue();
                driveRefreshToQuiescence(job);

                // Publish first lead batch into slot A.
                execute("""
                        INSERT INTO base (ts, x, g) VALUES
                        ('2026-01-01T00:00:01.000000Z', 1, 'a'),
                        ('2026-01-02T00:00:01.000000Z', 11, 'a'),
                        ('2026-01-02T00:00:03.000000Z', 13, 'a')""");
                drainWalQueue();
                driveRefreshWithoutFlush(job, "lv");

                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(instance);
                Assert.assertTrue("expected an un-flushed RAM lead", instance.getLeadRowCount() > 0);

                // Pin slot A with cursor 1, publish a second lead batch into slot B, and pin
                // slot B with cursor 2 so both tier slots are reader-pinned.
                try (
                        RecordCursorFactory factory1 = select("SELECT ts, x, rn FROM lv");
                        RecordCursor cursor1 = factory1.getCursor(sqlExecutionContext)
                ) {
                    Assert.assertTrue(cursor1.hasNext());

                    execute("INSERT INTO base (ts, x, g) VALUES ('2026-01-02T00:00:04.000000Z', 14, 'a')");
                    drainWalQueue();
                    driveRefreshWithoutFlush(job, "lv");

                    try (
                            RecordCursorFactory factory2 = select("SELECT ts, x, rn FROM lv");
                            RecordCursor cursor2 = factory2.getCursor(sqlExecutionContext)
                    ) {
                        Assert.assertTrue(cursor2.hasNext());

                        // Queue in-order commit (seqTxn=5), a removing commit (DROP PARTITION,
                        // seqTxn=6), and an O3 commit (seqTxn=7), then drop the per-commit
                        // notification for seqTxn=5 so scanForLaggingViews() drives all three in
                        // a single incrementalRefresh pass [4..7]. The drain stops behind the
                        // served lead with appendedRows=1, finishLeadRefresh takes an emergency
                        // flush because both slots are pinned (setting refreshedUpTo == lastProcessed),
                        // and incrementalRefresh must hand off to the repair without asserting.
                        execute("INSERT INTO base (ts, x, g) VALUES ('2026-01-02T00:00:05.000000Z', 15, 'a')");
                        execute("ALTER TABLE base DROP PARTITION LIST '2026-01-01'");
                        execute("INSERT INTO base (ts, x, g) VALUES ('2026-01-02T00:00:02.000000Z', 12, 'a')");
                        drainWalQueue();
                        clearQueuedRefreshNotifications();

                        driveRefreshWithoutFlush(job, "lv");
                        Assert.assertFalse("live view must stay valid", instance.isInvalid());
                        assertNoRefreshFaults("lv");
                    }
                }
            }

            assertQuery("SELECT ts, x, rn FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx\trn
                            2026-01-01T00:00:00.000000Z\t7\t1
                            2026-01-01T00:00:00.500000Z\t8\t2
                            2026-01-01T00:00:01.000000Z\t1\t3
                            2026-01-02T00:00:01.000000Z\t11\t1
                            2026-01-02T00:00:02.000000Z\t12\t2
                            2026-01-02T00:00:03.000000Z\t13\t3
                            2026-01-02T00:00:04.000000Z\t14\t4
                            2026-01-02T00:00:05.000000Z\t15\t5
                            """);
        });
    }

    @Test
    public void testDrainBaseWalLowestRowTsAtOrAboveStraddlingStartFrom() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, x LONG, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base (ts, x, g) VALUES ('2026-01-01T00:10:00.000000Z', 10, 'a')");
            drainWalQueue();

            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM '2026-01-01T00:05:00.000000Z' AS " + COUNT_VIEW);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                driveRefreshToQuiescence(job);

                // Commit 2 in wal1/0 (startRow = 1) straddles START FROM with unsorted rows
                // above the boundary (00:09 then 00:06); lowestRowTsAtOrAbove must find 00:06
                // (< latestSeenTs 00:10) and trigger O3 repair.
                execute("""
                        INSERT INTO base (ts, x, g) VALUES
                        ('2026-01-01T00:01:00.000000Z', 1, 'a'),
                        ('2026-01-01T00:09:00.000000Z', 9, 'a'),
                        ('2026-01-01T00:06:00.000000Z', 6, 'a')""");
                drainWalQueue();
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");

                // Commit 3 in wal1/0 (startRow = 4) straddles START FROM with its in-view row
                // strictly above latestSeenTs (00:12 > 00:10); must append forward without O3.
                execute("""
                        INSERT INTO base (ts, x, g) VALUES
                        ('2026-01-01T00:02:00.000000Z', 2, 'a'),
                        ('2026-01-01T00:12:00.000000Z', 12, 'a')""");
                drainWalQueue();
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
            }

            assertQuery("SELECT ts, x, rn FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx\trn
                            2026-01-01T00:06:00.000000Z\t6\t1
                            2026-01-01T00:09:00.000000Z\t9\t2
                            2026-01-01T00:10:00.000000Z\t10\t3
                            2026-01-01T00:12:00.000000Z\t12\t4
                            """);
        });
    }

    @Test
    public void testLowestRowTsAtOrAboveTruncatedTimestampFileFailsCleanly() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, x LONG, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base (ts, x, g) VALUES ('2026-01-01T00:10:00.000000Z', 10, 'a')");
            drainWalQueue();

            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM '2026-01-01T00:05:00.000000Z' AS " + COUNT_VIEW);
            try (LiveViewRefreshJob job = newReplicaRefreshJob()) {
                driveSeedToCompletion(job, "lv");
                driveRefreshToQuiescence(job);

                execute("""
                        INSERT INTO base (ts, x, g) VALUES
                        ('2026-01-01T00:01:00.000000Z', 1, 'a'),
                        ('2026-01-01T00:08:00.000000Z', 8, 'a')""");
                drainWalQueue();

                // Release pooled writers before truncating ts.d; Windows rejects SetEndOfFile on mmapped WAL files.
                engine.releaseAllWalWriters();
                engine.releaseAllWriters();

                // Truncate ts.d shorter than endRow * 16 bytes so lowestRowTsAtOrAbove rejects
                // it cleanly with a CairoException instead of SIGBUS or an assertion failure.
                final TableToken baseToken = engine.verifyTableName("base");
                final File tsFile = new File(
                        configuration.getDbRoot()
                                + File.separator + baseToken.getDirName()
                                + File.separator + WalUtils.WAL_NAME_BASE + "1"
                                + File.separator + "0"
                                + File.separator + "ts.d"
                );
                Assert.assertTrue(tsFile.exists());
                try (RandomAccessFile raf = new RandomAccessFile(tsFile, "rw")) {
                    raf.setLength(16);
                }

                setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                drainJobThroughRetryBackoff(job);

                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(instance);
                Assert.assertTrue("corrupt truncated ts.d must exhaust retries and invalidate cleanly", instance.isInvalid());
            }
        });
    }

    @Test
    public void testLowestRowTsAtOrAboveMissingTimestampFileRederivesFromAppliedBase() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, x LONG, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base (ts, x, g) VALUES ('2026-01-01T00:10:00.000000Z', 10, 'a')");
            drainWalQueue();

            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM '2026-01-01T00:05:00.000000Z' AS " + COUNT_VIEW);
            try (LiveViewRefreshJob job = newReplicaRefreshJob()) {
                driveSeedToCompletion(job, "lv");
                driveRefreshToQuiescence(job);

                // Commit straddling START FROM (00:01 below, 00:08 above).
                execute("""
                        INSERT INTO base (ts, x, g) VALUES
                        ('2026-01-01T00:01:00.000000Z', 1, 'a'),
                        ('2026-01-01T00:08:00.000000Z', 8, 'a')""");
                drainWalQueue();

                // Release pooled writers before deleting ts.d so Windows holds no open handles on the segment file.
                engine.releaseAllWalWriters();
                engine.releaseAllWriters();

                // Remove ts.d from the WAL segment so lowestRowTsAtOrAbove hits ENOENT
                // and triggers rederiveFromAppliedBaseAfterWalLoss once retries exhaust.
                final TableToken baseToken = engine.verifyTableName("base");
                final File tsFile = new File(
                        configuration.getDbRoot()
                                + File.separator + baseToken.getDirName()
                                + File.separator + WalUtils.WAL_NAME_BASE + "1"
                                + File.separator + "0"
                                + File.separator + "ts.d"
                );
                Assert.assertTrue("expected segment ts.d to exist", tsFile.exists());
                Assert.assertTrue("failed to delete ts.d", tsFile.delete());

                setCurrentMicros(currentMicros + CLOCK_ADVANCE_MICROS);
                drainJobThroughRetryBackoff(job);

                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(instance);
                Assert.assertFalse("live view must recover via rederive instead of invalidating", instance.isInvalid());
            }

            assertQuery("SELECT ts, x, rn FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx\trn
                            2026-01-01T00:08:00.000000Z\t8\t1
                            2026-01-01T00:10:00.000000Z\t10\t2
                            """);
        });
    }

    @Test
    public void testReplicaDrainAppliedBaseStraddlingStartFromWithTrimmedEventFile() throws Exception {
        setProperty(PropertyKey.CAIRO_WAL_MAX_SEGMENT_FILE_DESCRIPTORS_CACHE, 0);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, x LONG, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base (ts, x, g) VALUES ('2026-01-01T00:10:00.000000Z', 10, 'a')");
            drainWalQueue();

            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM '2026-01-01T00:05:00.000000Z' AS " + COUNT_VIEW);
            try (LiveViewRefreshJob job = newReplicaRefreshJob()) {
                driveSeedToCompletion(job, "lv");
                driveRefreshToQuiescence(job);

                // First commit in segment 0 sits at row 0; this second commit starts at startRow = 1
                // and straddles START FROM (00:01 < 00:05, 00:09 >= 00:05, 00:06 >= 00:05).
                // Its rows are unsorted so lowestRowTsAtOrAbove must scan [startRow, endRow) to
                // find 00:06 (not 00:09), which overlaps latestSeenTs (00:10).
                execute("""
                        INSERT INTO base (ts, x, g) VALUES
                        ('2026-01-01T00:01:00.000000Z', 1, 'a'),
                        ('2026-01-01T00:09:00.000000Z', 9, 'a'),
                        ('2026-01-01T00:06:00.000000Z', 6, 'a')""");
                drainWalQueue();

                // Mimic an Enterprise replica uploader-trimmed _event file: keep all committed
                // records intact (indexed by _event.i up to maxTxn), and place a trimmed trailing
                // DATA record right at committedEnd so WalEventReader.of(path, -1) -> hasNext()
                // fails with "WAL event file is too small", whereas WalEventReader.of(path, segmentTxn)
                // still reads the committed record cleanly.
                final TableToken baseToken = engine.verifyTableName("base");
                trimWalEventFileTrailingCommit(baseToken, 1, 0);

                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");

                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(instance);
                Assert.assertFalse("live view must stay valid on trimmed _event", instance.isInvalid());
            }

            assertQuery("SELECT ts, x, rn FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx\trn
                            2026-01-01T00:06:00.000000Z\t6\t1
                            2026-01-01T00:09:00.000000Z\t9\t2
                            2026-01-01T00:10:00.000000Z\t10\t3
                            """);
        });
    }

    @Test
    public void testReplicaDrainAppliedBaseStraddlingStartFromNanosecondsWithTrimmedEventFile() throws Exception {
        setProperty(PropertyKey.CAIRO_WAL_MAX_SEGMENT_FILE_DESCRIPTORS_CACHE, 0);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP_NS, x LONG, g SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base (ts, x, g) VALUES ('2026-01-01T00:10:00.000000100Z', 10, 'a')");
            drainWalQueue();

            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM '2026-01-01T00:05:00.000000500Z' AS " + COUNT_VIEW);
            try (LiveViewRefreshJob job = newReplicaRefreshJob()) {
                driveSeedToCompletion(job, "lv");
                driveRefreshToQuiescence(job);

                execute("""
                        INSERT INTO base (ts, x, g) VALUES
                        ('2026-01-01T00:05:00.000000499Z', 1, 'a'),
                        ('2026-01-01T00:09:00.000000900Z', 9, 'a'),
                        ('2026-01-01T00:05:00.000000500Z', 5, 'a')""");
                drainWalQueue();

                final TableToken baseToken = engine.verifyTableName("base");
                trimWalEventFileTrailingCommit(baseToken, 1, 0);

                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
            }

            assertQuery("SELECT ts, x, rn FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tx\trn
                            2026-01-01T00:05:00.000000500Z\t5\t1
                            2026-01-01T00:09:00.000000900Z\t9\t2
                            2026-01-01T00:10:00.000000100Z\t10\t3
                            """);
        });
    }

    @Test
    public void testWalReaderRespectsBypassWalFdCache() throws Exception {
        final AtomicInteger cachedColumnOpens = new AtomicInteger();
        final AtomicInteger noCacheColumnOpens = new AtomicInteger();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (isWalSegmentColumnFile(name)) {
                    cachedColumnOpens.incrementAndGet();
                }
                return super.openRO(name);
            }

            @Override
            public long openRONoCache(LPSZ name) {
                if (isWalSegmentColumnFile(name)) {
                    noCacheColumnOpens.incrementAndGet();
                }
                return super.openRONoCache(name);
            }

            private boolean isWalSegmentColumnFile(LPSZ name) {
                return Utf8s.containsAscii(name, Files.SEPARATOR + "base~")
                        && Utf8s.containsAscii(name, Files.SEPARATOR + WalUtils.WAL_NAME_BASE)
                        && (Utf8s.endsWithAscii(name, ".d") || Utf8s.endsWithAscii(name, ".i"));
            }
        };

        setProperty(PropertyKey.CAIRO_WAL_MAX_SEGMENT_FILE_DESCRIPTORS_CACHE, 0);
        assertMemoryLeak(ff, () -> {
            Assert.assertTrue("expected getBypassWalFdCache() == true", configuration.getBypassWalFdCache());
            execute("CREATE TABLE base (ts TIMESTAMP, x LONG, s STRING) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken baseToken = engine.verifyTableName("base");
            try (WalWriter walWriter = engine.getWalWriter(baseToken)) {
                TableWriter.Row row1 = walWriter.newRow(1_000_000L);
                row1.putLong(1, 10L);
                row1.putStr(2, "first");
                row1.append();
                walWriter.commit();

                cachedColumnOpens.set(0);
                noCacheColumnOpens.set(0);

                try (WalReader reader = new WalReader(configuration)) {
                    reader.of(baseToken, walWriter.getWalName(), 0, 1);
                    final WalDataCursor cursor = reader.getDataCursor();
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1_000_000L, cursor.getRecord().getTimestamp(0));
                    Assert.assertEquals(10L, cursor.getRecord().getLong(1));
                    Assert.assertEquals("first", cursor.getRecord().getStrA(2).toString());
                    Assert.assertFalse(cursor.hasNext());

                    Assert.assertEquals("WalReader must not open column files through fd cache when bypassWalFdCache is true", 0, cachedColumnOpens.get());
                    Assert.assertTrue("WalReader must open column files via openRONoCache", noCacheColumnOpens.get() >= 4);

                    // Rebind same segment after a second commit (exercises mem != null reuse path).
                    final int opensBeforeRebind = noCacheColumnOpens.get();
                    TableWriter.Row row2 = walWriter.newRow(2_000_000L);
                    row2.putLong(1, 20L);
                    row2.putStr(2, "second");
                    row2.append();
                    walWriter.commit();

                    reader.of(baseToken, walWriter.getWalName(), 0, 2);
                    final WalDataCursor cursor2 = reader.getDataCursor();
                    Assert.assertTrue(cursor2.hasNext());
                    Assert.assertEquals(10L, cursor2.getRecord().getLong(1));
                    Assert.assertTrue(cursor2.hasNext());
                    Assert.assertEquals(20L, cursor2.getRecord().getLong(1));
                    Assert.assertEquals("second", cursor2.getRecord().getStrA(2).toString());
                    Assert.assertFalse(cursor2.hasNext());

                    Assert.assertEquals(0, cachedColumnOpens.get());
                    Assert.assertTrue(noCacheColumnOpens.get() > opensBeforeRebind);
                }
            }
        });
    }

    private void clearQueuedRefreshNotifications() {
        final LiveViewStateStore stateStore = engine.getLiveViewStateStore();
        final LiveViewRefreshTask task = new LiveViewRefreshTask();
        while (stateStore.tryDequeueRefreshTask(task)) {
            // Drain queued single-commit notifications so scanForLaggingViews() drives the
            // accumulated commits up to the current base head in one pass.
        }
    }

    private static void driveRefreshWithoutFlush(LiveViewRefreshJob job, String viewName) {
        for (int i = 0; i < REFRESH_QUIESCENCE_PASSES; i++) {
            if (!job.run()) {
                return;
            }
        }
        Assert.fail("live view '" + viewName + "' refresh did not settle within " + REFRESH_QUIESCENCE_PASSES + " passes");
    }

    /**
     * Rewrites the tail of a WAL segment's {@code _event} file right after its last committed
     * entry (as indexed by {@code _event.i} up to {@code maxTxn}) to carry a trimmed trailing
     * DATA record whose body is cut off past EOF. Reading any committed transaction via
     * {@code WalEventReader.of(path, segmentTxn)} succeeds, while walking the whole file via
     * {@code WalReader.of -> WalEventReader.of(path, -1) -> hasNext()} throws
     * {@code WAL event file is too small}.
     */
    private void trimWalEventFileTrailingCommit(TableToken baseToken, int walId, int segmentId) throws Exception {
        // Release pooled writers before truncating _event; Windows rejects SetEndOfFile on mmapped WAL files.
        engine.releaseAllWalWriters();
        engine.releaseAllWriters();

        final File segDir = new File(
                configuration.getDbRoot()
                        + File.separator + baseToken.getDirName()
                        + File.separator + WalUtils.WAL_NAME_BASE + walId
                        + File.separator + segmentId
        );
        final File eventFile = new File(segDir, WalUtils.EVENT_FILE_NAME);
        final File eventIndexFile = new File(segDir, WalUtils.EVENT_INDEX_FILE_NAME);
        Assert.assertTrue(eventFile.exists());
        Assert.assertTrue(eventIndexFile.exists());

        final int maxTxn;
        try (RandomAccessFile raf = new RandomAccessFile(eventFile, "r")) {
            final byte[] header = new byte[WalUtils.WALE_HEADER_SIZE];
            raf.readFully(header);
            maxTxn = ByteBuffer.wrap(header).order(ByteOrder.LITTLE_ENDIAN).getInt((int) WalUtils.WALE_MAX_TXN_OFFSET_32);
        }
        Assert.assertTrue("expected at least one committed txn in _event", maxTxn >= 0);

        final long committedEnd;
        try (RandomAccessFile idx = new RandomAccessFile(eventIndexFile, "r")) {
            idx.seek((maxTxn + 1L) * Long.BYTES);
            final byte[] buf = new byte[Long.BYTES];
            idx.readFully(buf);
            committedEnd = ByteBuffer.wrap(buf).order(ByteOrder.LITTLE_ENDIAN).getLong(0);
        }
        Assert.assertTrue(committedEnd >= WalUtils.WALE_HEADER_SIZE);

        // Write a truncated trailing DATA record (length=12, txn=maxTxn+1, type=DATA) right at
        // committedEnd so readDataInfo() hits checkMemSize() and throws "WAL event file is too small".
        final int stubBytes = Integer.BYTES + Long.BYTES + Byte.BYTES;
        try (RandomAccessFile raf = new RandomAccessFile(eventFile, "rw")) {
            raf.setLength(committedEnd + stubBytes);
            raf.seek(committedEnd);
            final byte[] trailing = ByteBuffer.allocate(stubBytes)
                    .order(ByteOrder.LITTLE_ENDIAN)
                    .putInt(12)
                    .putLong(maxTxn + 1L)
                    .put(WalTxnType.DATA)
                    .array();
            raf.write(trailing);
        }
    }

    private LiveViewRefreshJob newReplicaRefreshJob() {
        return new LiveViewRefreshJob(0, engine, 1) {
            @Override
            protected boolean prefersAppliedBaseRefresh(TableToken baseTableToken) {
                return true;
            }
        };
    }

    private static final class WalEventOpenFault extends TestFilesFacadeImpl {
        private final AtomicInteger failedOpens = new AtomicInteger();
        private final AtomicBoolean isArmed = new AtomicBoolean();
        private final boolean isOneShot;
        private final String walDirFragment;

        private WalEventOpenFault(String walDirName, boolean isOneShot) {
            this.walDirFragment = Files.SEPARATOR + walDirName + Files.SEPARATOR;
            this.isOneShot = isOneShot;
        }

        @Override
        public long openRO(LPSZ name) {
            if (shouldFail(name)) {
                return -1;
            }
            return super.openRO(name);
        }

        @Override
        public long openRONoCache(LPSZ name) {
            if (shouldFail(name)) {
                return -1;
            }
            return super.openRONoCache(name);
        }

        void arm() {
            isArmed.set(true);
        }

        void disarm() {
            isArmed.set(false);
        }

        int getFailedOpens() {
            return failedOpens.get();
        }

        private boolean shouldFail(LPSZ name) {
            if (isArmed.get()
                    && Utf8s.containsAscii(name, Files.SEPARATOR + "base~")
                    && Utf8s.containsAscii(name, walDirFragment)
                    && Utf8s.endsWithAscii(name, Files.SEPARATOR + WalUtils.EVENT_FILE_NAME)) {
                if (isOneShot && !isArmed.compareAndSet(true, false)) {
                    return false;
                }
                failedOpens.incrementAndGet();
                return true;
            }
            return false;
        }
    }
}
