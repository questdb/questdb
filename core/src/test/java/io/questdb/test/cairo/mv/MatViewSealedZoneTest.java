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

package io.questdb.test.cairo.mv;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.DatabaseCheckpointAgent;
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.O3PartitionJob;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.RowExpiryCleanupJob;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.TxWriter;
import io.questdb.cairo.file.BlockFileReader;
import io.questdb.cairo.mv.ForwardingMatViewStateStore;
import io.questdb.cairo.mv.MatViewBackfillValidator;
import io.questdb.cairo.mv.MatViewRefreshJob;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.mv.MatViewStateReader;
import io.questdb.cairo.mv.MatViewStateStore;
import io.questdb.cairo.mv.MatViewStateStoreImpl;
import io.questdb.cairo.mv.NoOpMatViewStateStore;
import io.questdb.cairo.mv.WalTxnRangeLoader;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.cairo.wal.WalEventCursor;
import io.questdb.cairo.wal.WalPreCommitValidator;
import io.questdb.cairo.wal.WalTxnType;
import io.questdb.cairo.wal.WalTxnTypeHandler;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.ops.AlterOperation;
import io.questdb.griffin.engine.ops.AlterOperationBuilder;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.Job;
import io.questdb.std.Files;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.TestTimestampType;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.After;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.time.DayOfWeek;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.time.temporal.TemporalAdjusters;
import java.util.Arrays;
import java.util.Collection;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * The sealed zone: the read-only partitions of a materialized view, which a storage policy seals in Enterprise, are
 * final. The refresh job does not recompute the buckets whose rows sit in them, a full refresh clears only the
 * writable partitions before rebuilding them (except when REFRESH LIMIT preserves the frozen zone), and a backfill
 * into a read-only partition is refused. The WAL apply skips them in a replace commit the same way however it batches
 * the view's transactions, also when the view has upsert keys, as every view that QuestDB 8.2.3 to 8.3.3 created does.
 * It keeps them through the view's TRUNCATE, and the row expiry cleanup leaves them alone. A refresh opens the view's
 * reader to look for them only while the view can have one, see {@link SeqTxnTracker#isReadOnlyPartitionPossible()},
 * and then only when it starts before the end of the newest one, or is the first one after a seal, see
 * {@link MatViewState#recordSealedZone(long, long)}. So does the check of a backfill, and then only for rows outside
 * of the interval that the WAL writer's last look found writable.
 * <p>
 * The tests seal a view partition the way Enterprise does: with an event in the view's WAL, whose apply sets the
 * partition's read-only flag. The engine of this class applies the event. Two more events make a partition
 * delta-active or remotely served, the other states Enterprise's cold storage leaves a partition in. The sequencer
 * keeps the timestamp range and the row count of each WAL transaction, so the tests can tell which buckets a refresh
 * wrote.
 */
@RunWith(Parameterized.class)
public class MatViewSealedZoneTest extends AbstractCairoTest {
    // the backfills of a round of testBackfillCheckFollowsPartitionFlagsFuzz()
    private static final int BACKFILLS_PER_SEALED_LAYOUT = 40;
    // A WAL event type of a downstream distribution, see WalTxnType. Its payload is the timestamp of the partition
    // that its apply makes delta-active, as Enterprise's PARTITION_DELTA_SWITCH does.
    private static final byte DELTA_SWITCH_TXN_TYPE = 65;
    private static final String FOUR_DAYS = """
            ts\tsym\tprice
            2024-01-01T00:00:00.000000Z\ta\t1.0
            2024-01-02T00:00:00.000000Z\tb\t2.0
            2024-01-03T00:00:00.000000Z\tc\t3.0
            2024-01-04T00:00:00.000000Z\td\t4.0
            """;
    // FOUR_DAYS after insertLateRowsIntoDaysTwoAndThree() with 2024-01-02 sealed
    private static final String FOUR_DAYS_WITH_LATE_DAY_THREE = """
            ts\tsym\tprice
            2024-01-01T00:00:00.000000Z\ta\t1.0
            2024-01-02T00:00:00.000000Z\tb\t2.0
            2024-01-03T00:00:00.000000Z\tc\t33.0
            2024-01-04T00:00:00.000000Z\td\t4.0
            """;
    // The log line of the WAL apply of a TRUNCATE that removes all partitions, for the given table.
    private static final String FULL_TRUNCATE_LOG = " I i\\.q\\.c\\.TableWriter removed all partitions \\(soft truncated\\) \\[name=%s~";
    // The log line of the WAL apply of a materialized view's TRUNCATE that keeps the read-only partitions, for the
    // given view.
    private static final String KEEPING_TRUNCATE_LOG = " I i\\.q\\.c\\.TableWriter removed partitions that are not read-only \\(soft truncated\\) \\[name=%s~";
    private static final Log LOG = LogFactory.getLog(MatViewSealedZoneTest.class);
    // For each of PARTITION_UNITS, a partition: its unit, its first timestamp, and the first one after it.
    private static final String[][] PARTITION_OF_EACH_UNIT = {
            {"15 MINUTES", "2024-02-29T05:15:00", "2024-02-29T05:30:00"},
            {"HOUR", "2024-02-29T05:00:00", "2024-02-29T06:00:00"},
            {"DAY", "2024-02-29T00:00:00", "2024-03-01T00:00:00"},
            {"WEEK", "2024-02-26T00:00:00", "2024-03-04T00:00:00"},
            {"MONTH", "2024-02-01T00:00:00", "2024-03-01T00:00:00"},
            {"YEAR", "2024-01-01T00:00:00", "2025-01-01T00:00:00"}
    };
    private static final String[] PARTITION_UNITS = {"15 MINUTES", "HOUR", "DAY", "WEEK", "MONTH", "YEAR"};
    // The log line of the WAL apply's skip of a read-only partition, at the given level, for the given table.
    private static final String READ_ONLY_SKIP_LOG = " %s i\\.q\\.c\\.TableWriter o3 ignoring write on read-only partition \\[table=%s~";
    // As DELTA_SWITCH_TXN_TYPE, converts the partition to Parquet and marks it as uploaded, so that it reads as
    // remotely served, as after Enterprise's cold switch, but without the read-only flag.
    private static final byte REMOTE_SWITCH_TXN_TYPE = 66;
    // As DELTA_SWITCH_TXN_TYPE, makes the partition read-only, as Enterprise's PARTITION_SEAL does.
    private static final byte SEAL_TXN_TYPE = 64;
    private static final String VIEW_SQL = "SELECT ts, sym, last(price) AS price FROM base SAMPLE BY 1h";
    // What the next partition event of a table's WAL does right before its commit, or null, see applyPartitionEvent().
    private static final AtomicReference<Runnable> beforePartitionEventCommit = new AtomicReference<>();
    // What the next engine.getReader() of a table, not of a view, does before it opens the reader, or null, see
    // SealedZoneEngine.
    private static final AtomicReference<Runnable> beforeTableReaderOpened = new AtomicReference<>();
    // What the next engine.getReader() of a view does once the reader is open, or null, see SealedZoneEngine.
    private static final AtomicReference<Runnable> onViewReaderOpened = new AtomicReference<>();
    // The failure that the next engine.getReader() of a view throws, or null, see SealedZoneEngine.
    private static final AtomicReference<Supplier<CairoException>> viewReaderFailure = new AtomicReference<>();
    // Exclusive upper bound in view timestamp units returned by SealedZoneEngine.getMatViewDroppedPartitionCutoff(),
    // or Long.MIN_VALUE when disabled.
    private static volatile long droppedPartitionCutoff = Long.MIN_VALUE;
    // Reader-less upper bound returned by SealedZoneEngine.getMatViewDroppedPartitionCutoffUpperBound(), or
    // Long.MIN_VALUE to fall back to droppedPartitionCutoff.
    private static volatile long droppedPartitionCutoffUpperBound = Long.MIN_VALUE;
    // View name for which SealedZoneEngine reports droppedPartitionCutoff, or null when disabled.
    private static volatile String droppedPartitionCutoffView;
    // How many read-only flags of partitions the callers of engine.getReader() for a view read from the reader, or -1 while
    // no test counts them, see FlagCountingReader.
    private static final AtomicInteger viewReaderFlagReads = new AtomicInteger(-1);
    // The calls of engine.getReader() for a view, the failed ones included, see SealedZoneEngine.
    private static final AtomicInteger viewReaderOpens = new AtomicInteger();
    private final TestTimestampType timestampType;

    public MatViewSealedZoneTest(TestTimestampType timestampType) {
        this.timestampType = timestampType;
    }

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> params() {
        return Arrays.asList(new Object[][]{
                {TestTimestampType.MICRO}, {TestTimestampType.NANO}
        });
    }

    @BeforeClass
    public static void setUpStatic() throws Exception {
        AbstractCairoTest.engineFactory = SealedZoneEngine::new;
        AbstractCairoTest.setUpStatic();
    }

    @Override
    @Before
    public void setUp() {
        // The tests count INFO lines of TableWriter. The async log drops such a line while its ring is full, and a count
        // of 0 would then miss a truncate that applied.
        LogFactory.enableGuaranteedLogging(TableWriter.class);
        beforePartitionEventCommit.set(null);
        beforeTableReaderOpened.set(null);
        onViewReaderOpened.set(null);
        viewReaderFailure.set(null);
        viewReaderFlagReads.set(-1);
        droppedPartitionCutoff = Long.MIN_VALUE;
        droppedPartitionCutoffUpperBound = Long.MIN_VALUE;
        droppedPartitionCutoffView = null;
        super.setUp();
        // wal_transactions() reports the timestamp range and the row count of a transaction only from the chunked
        // sequencer log
        setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 100);
    }

    @Override
    @After
    public void tearDown() throws Exception {
        try {
            super.tearDown();
        } finally {
            LogFactory.disableGuaranteedLogging(TableWriter.class);
        }
    }

    @Test
    public void testBackfillAfterDropOfOnlySealedDayLooksOnce() throws Exception {
        // A refresh of the view's newest day looks for read-only partitions, and finds the sealed 2024-01-03. Once that
        // day is dropped, the next refresh of the newest day does not look, as it starts past the end that the first
        // one kept, so nothing says that the view has no read-only partition any more. The backfill of a WAL writer
        // whose check has not looked yet does it then, once: its row lands in the dropped day, and so does the next
        // one.
        assertMemoryLeak(() -> {
            createBackfillablePassthroughView();
            seal("v", "2024-01-03");
            // REFRESH LIMIT counts from the view's newest row, which takes a reader of its own
            assertRefresh("v", "INSERT INTO base VALUES ('a', 21.0, '2024-01-20T00:20:00.000000Z')", 2, walTxn("2024-01-20T00:20:00", 1));
            execute("ALTER MATERIALIZED VIEW v DROP PARTITION LIST '2024-01-03'");
            drainWalQueue();
            assertRefresh("v", "INSERT INTO base VALUES ('a', 22.0, '2024-01-20T00:30:00.000000Z')", 1, walTxn("2024-01-20T00:30:00", 1));

            final Backfills backfills = new Backfills();
            try (WalWriter walWriter = engine.getWalWriter(engine.verifyTableName("v"))) {
                assertAppliedBackfillOpensViewReader(1, () -> backfills.assertAccepted(walWriter, ts("2024-01-03T05:00:00")));
                assertAppliedBackfillOpensViewReader(0, () -> backfills.assertAccepted(walWriter, ts("2024-01-03T06:00:00")));
            }
            backfills.assertRows();
            assertWalApplied("v");
            assertViewValid("v");
        });
    }

    @Test
    public void testBackfillAtEdgesOfSealedPartitionOfEachUnit() throws Exception {
        // For each partition unit, a read-only partition refuses its first and its last timestamp, and the timestamps
        // right before and right after it land. The view has no partition next to the read-only one, so the unit alone
        // tells where it starts and ends. The partition refuses its edges again right after the timestamps next to them
        // landed, as the writable intervals that the checks of those found end there. The check answers the same with a
        // free reader of the view, and from the view's files while queries hold them all.
        assertMemoryLeak(() -> {
            currentMicros = parseFloorPartialTimestamp("2030-01-01T00:00:00.000000Z");
            for (String[] sealedPartition : PARTITION_OF_EACH_UNIT) {
                final long lo = ts(sealedPartition[1]);
                final long hi = ts(sealedPartition[2]);
                createViewWithSealedPartition(sealedPartition[0], lo, "SET REFRESH LIMIT 1 DAY");

                final Backfills backfills = new Backfills();
                for (boolean isViewReaderBusy : new boolean[]{false, true}) {
                    if (isViewReaderBusy) {
                        failViewReaders();
                    }
                    backfills.assertRefused(lo, lo);
                    backfills.assertRefused(lo, hi - 1);
                    backfills.assertAccepted(lo - 1);
                    backfills.assertRefused(lo, lo);
                    backfills.assertAccepted(hi);
                    backfills.assertRefused(lo, hi - 1);
                    viewReaderFailure.set(null);
                }
                drainWalQueue();
                backfills.assertRows();
                execute("DROP MATERIALIZED VIEW v");
                execute("DROP TABLE base");
                drainWalQueue();
            }
        });
    }

    @Test
    public void testBackfillBehindSealSuspendsViewWithUpsertKeys() throws Exception {
        // As testBackfillDroppedByLaterSealLogsCritical(), for a view with upsert keys. The user's row would replace the
        // row of the sealed day that has its keys, so the apply does not drop it: as for a table with upsert keys, the
        // view's WAL suspends at the backfill. Once RESUME WAL FROM TXN skips it, the view takes the next one.
        assertMemoryLeak(() -> {
            createBackfillableView();
            addUpsertKeys("price_1h");
            appendSeal("price_1h", "2024-01-03");
            execute("INSERT INTO price_1h VALUES ('" + tsLiteral("2024-01-03T00:00:00") + "', 'c', 10.0)");
            drainWalQueue();
            assertSuspendedAtReadOnlyPartition("price_1h", "2024-01-03");
            assertViewRows("price_1h", FOUR_DAYS + "2024-01-09T00:00:00.000000Z\ti\t9.0\n");

            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL FROM TXN " + nextSeqTxn("price_1h"));
            execute("INSERT INTO price_1h VALUES ('" + tsLiteral("2024-01-04T05:00:00") + "', 'x', 20.0)");
            drainWalQueue();
            assertWalApplied("price_1h");
            assertViewRows("price_1h", FOUR_DAYS + """
                    2024-01-04T05:00:00.000000Z\tx\t20.0
                    2024-01-09T00:00:00.000000Z\ti\t9.0
                    """);
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testBackfillCheckFollowsPartitionFlagsFuzz() throws Exception {
        // See runSealedLayoutRound(). The first round's view has so many partitions that its _txn file outgrows a page.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final int rounds = Integer.getInteger("questdb.fuzz.matview.backfill.rounds", 3);
        final SealedLayoutCounts counts = new SealedLayoutCounts();
        assertMemoryLeak(() -> {
            runSealedLayoutRound(rnd, "HOUR", 300, counts);
            for (int round = 0; round < rounds; round++) {
                runSealedLayoutRound(rnd, PARTITION_UNITS[rnd.nextInt(PARTITION_UNITS.length)], 1 + rnd.nextInt(12), counts);
            }
        });
        LOG.info().$("fuzz: backfills around sealed partitions ").$(counts.toString()).$();
        Assert.assertTrue(counts.toString(), counts.acceptedWithFreeReader > 0);
        Assert.assertTrue(counts.toString(), counts.acceptedWithBusyReader > 0);
        Assert.assertTrue(counts.toString(), counts.refusedWithFreeReader > 0);
        Assert.assertTrue(counts.toString(), counts.refusedWithBusyReader > 0);
    }

    @Test
    public void testBackfillCheckFuzzReachesEveryShape() throws Exception {
        // Pins, over a fixed seed, how often testBackfillCheckFollowsPartitionFlagsFuzz() accepts and refuses backfills
        // with a free and with a busy reader of the view, and refuses them at a Parquet partition, and at a partition
        // that follows the one its walk starts at. And how often a check needs no look at the view's partitions, looks
        // at them through a pooled reader and through the view's files, refuses rows in a partition that was sealed
        // after the last look found it writable, and accepts rows in a sealed partition that was dropped.
        final Rnd rnd = new Rnd(4248, 48);
        final SealedLayoutCounts counts = new SealedLayoutCounts();
        assertMemoryLeak(() -> {
            for (String unit : PARTITION_UNITS) {
                runSealedLayoutRound(rnd, unit, 12, counts);
            }
        });
        LOG.info().$("fuzz: backfills around sealed partitions ").$(counts.toString()).$();
        // the seed gives 43, 85, 55, 57, 52, 54, 49, 78, 113, 8 and 12 for TIMESTAMP, and 45, 87, 53, 55, 52, 55, 44,
        // 78, 118, 10 and 14 for TIMESTAMP_NS; the floors are half of the lower ones or more
        Assert.assertTrue(counts.toString(), counts.acceptedWithFreeReader >= 21);
        Assert.assertTrue(counts.toString(), counts.acceptedWithBusyReader >= 42);
        Assert.assertTrue(counts.toString(), counts.refusedWithFreeReader >= 31);
        Assert.assertTrue(counts.toString(), counts.refusedWithBusyReader >= 27);
        Assert.assertTrue(counts.toString(), counts.refusedAtParquetPartition >= 38);
        Assert.assertTrue(counts.toString(), counts.refusedPastFirstRow >= 33);
        Assert.assertTrue(counts.toString(), counts.acceptedWithoutLook >= 22);
        Assert.assertTrue(counts.toString(), counts.looksWithFreeReader >= 39);
        Assert.assertTrue(counts.toString(), counts.looksWithBusyReader >= 56);
        Assert.assertTrue(counts.toString(), counts.refusedInPartitionSealedAfterLook >= 4);
        Assert.assertTrue(counts.toString(), counts.acceptedInDroppedSealedPartition >= 6);
    }

    @Test
    public void testBackfillCheckOpensViewFilesOnlyWithoutFreeReader() throws Exception {
        // A check that looks at the view's partitions reads them from a pooled reader of the view, which keeps the
        // view's files open. Only when queries hold every reader does it open the view's _meta and _txn itself, once
        // each, however many rows the backfill has. What it finds there serves the writer's next backfill on the same
        // side of the sealed day, as with a free reader: that one opens neither.
        final ViewFileOpensFacade ff = new ViewFileOpensFacade();
        assertMemoryLeak(ff, () -> {
            createBackfillablePassthroughView();
            seal("v", "2024-01-04");
            // opens a WAL writer and a reader of the view, and leaves them in their pools
            execute("INSERT INTO v VALUES ('x', 1.0, '2024-01-05')");
            ff.ofView("v");
            for (int rowCount : new int[]{1, 10_000}) {
                final String rows = "SELECT 'x', x, timestamp_sequence('%s', 1_000_000L) FROM long_sequence(" + rowCount + ")";
                final String insertBeforeSealedDay = "INSERT INTO v " + rows.formatted("2024-01-03");
                final String insertAfterSealedDay = "INSERT INTO v " + rows.formatted("2024-01-05");

                assertViewReaderOpens(1, () -> execute(insertBeforeSealedDay));
                ff.assertOpens(0, 0);

                failViewReaders();
                assertViewReaderOpens(1, () -> execute(insertAfterSealedDay));
                ff.assertOpens(1, 1);
                assertViewReaderOpens(0, () -> execute(insertAfterSealedDay));
                ff.assertOpens(0, 0);
                viewReaderFailure.set(null);
            }
            drainWalQueue();
            assertQuery("SELECT timestamp_floor('1d', ts) AS day, count() FROM v WHERE sym = 'x' ORDER BY day")
                    .noLeakCheck()
                    .timestamp("day")
                    .noRandomAccess()
                    .returns(replaceTs("""
                            day\tcount
                            2024-01-03T00:00:00.000000Z\t10001
                            2024-01-05T00:00:00.000000Z\t20003
                            """));
        });
    }

    @Test
    public void testBackfillDroppedByLaterSealLogsCritical() throws Exception {
        // The backfill check reads the view's applied partitions, so a seal that the view's WAL holds but has not
        // applied lets a backfill into the sealed day through. The seal applies first, and the apply drops the
        // backfilled row. Unlike a refresh's replace commit, that loses rows a user wrote, so it logs at CRITICAL.
        assertMemoryLeak(() -> {
            currentMicros = parseFloorPartialTimestamp("2024-01-10T00:00:00.000000Z");
            createBaseAndView();
            execute("INSERT INTO base VALUES ('i', 9.0, '2024-01-09T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 2 DAYS");
            drainWalAndMatViewQueues();
            appendSeal("price_1h", "2024-01-03");
            execute("INSERT INTO price_1h VALUES ('" + tsLiteral("2024-01-03T05:00:00") + "', 'x', 10.0)");
            final LogCapture capture = new LogCapture();
            capture.start();
            try {
                drainWalQueue();
                capture.drain();
                Assert.assertEquals(1, capture.countLoggedRE(String.format(READ_ONLY_SKIP_LOG, "C", "price_1h")));
                Assert.assertEquals(0, capture.countLoggedRE(String.format(READ_ONLY_SKIP_LOG, "I", "price_1h")));
            } finally {
                capture.stop();
            }
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    2024-01-09T00:00:00.000000Z\ti\t9.0
                    """);
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("price_1h")));
        });
    }

    @Test
    public void testBackfillFollowsSealAndDropWithinInterval() throws Exception {
        // Two WAL writers of the view are open at once, and each keeps what its own last look found. A look at the row
        // of 2024-01-04 finds the days after the sealed 2024-01-03 writable, which serves the writer until the view's
        // WAL applies the next event: a seal of 2024-01-04 turns both writers away from the day, though it lies in the
        // interval they kept, and a look at the row of 2024-01-05 gives each a new one. The drop of the sealed day is
        // no event, but the day lies outside of the new interval, so one more look opens it to each writer. Once a
        // refresh has found no read-only partition in the view, a third writer needs no look at all.
        assertMemoryLeak(() -> {
            createBackfillablePassthroughView();
            seal("v", "2024-01-03");
            final TableToken viewToken = engine.verifyTableName("v");
            final long dayFour = ts("2024-01-04T00:00:00");
            final long dayFourRow = ts("2024-01-04T05:00:00");
            final long dayFiveRow = ts("2024-01-05T05:00:00");
            final Backfills backfills = new Backfills();
            try (WalWriter walWriter1 = engine.getWalWriter(viewToken); WalWriter walWriter2 = engine.getWalWriter(viewToken)) {
                final WalWriter[] walWriters = {walWriter1, walWriter2};
                for (int expectedOpens = 1; expectedOpens >= 0; expectedOpens--) {
                    for (WalWriter walWriter : walWriters) {
                        assertAppliedBackfillOpensViewReader(expectedOpens, () -> backfills.assertAccepted(walWriter, dayFourRow));
                    }
                }

                seal("v", "2024-01-04");
                for (WalWriter walWriter : walWriters) {
                    assertAppliedBackfillOpensViewReader(1, () -> backfills.assertRefused(walWriter, dayFour, dayFourRow));
                }
                for (WalWriter walWriter : walWriters) {
                    assertAppliedBackfillOpensViewReader(1, () -> backfills.assertAccepted(walWriter, dayFiveRow));
                    assertAppliedBackfillOpensViewReader(0, () -> backfills.assertAccepted(walWriter, dayFiveRow));
                }

                execute("ALTER MATERIALIZED VIEW v DROP PARTITION LIST '2024-01-04'");
                drainWalQueue();
                backfills.removeRows(dayFour, ts("2024-01-05T00:00:00"));
                for (WalWriter walWriter : walWriters) {
                    assertAppliedBackfillOpensViewReader(1, () -> backfills.assertAccepted(walWriter, dayFourRow));
                    assertAppliedBackfillOpensViewReader(0, () -> backfills.assertAccepted(walWriter, dayFourRow));
                }

                execute("ALTER MATERIALIZED VIEW v DROP PARTITION LIST '2024-01-03'");
                execute("INSERT INTO base VALUES ('a', 21.0, '2024-01-20T00:20:00.000000Z')");
                drainWalAndMatViewQueues();
                try (WalWriter walWriter3 = engine.getWalWriter(viewToken)) {
                    assertAppliedBackfillOpensViewReader(0, () -> backfills.assertAccepted(walWriter3, ts("2024-01-03T05:00:00")));
                }
            }
            backfills.assertRows();
            assertWalApplied("v");
            assertViewValid("v");
        });
    }

    @Test
    public void testBackfillIntoDaySealedDuringRoleSwitchIsRefused() throws Exception {
        // A WAL writer outlives the role switch of its node, see assertSealLeftOutAfterPromote(). It takes a row of
        // 2024-01-04 while the node is primary. The node demotes, a seal of the day applies while the node runs on the
        // no-op state store of a replica, and the node promotes: the writer refuses its next row of the day, and takes
        // one of another day.
        assertMemoryLeak(() -> {
            createBackfillablePassthroughView();
            engine.releaseInactive();
            engine.releaseAllWriters();
            try (
                    CairoEngine node = newRoleSwitchEngine();
                    SqlExecutionContext context = TestUtils.createSqlExecutionCtx(node)
            ) {
                node.load();
                node.buildViewGraphs();
                final Backfills backfills = new Backfills(node, context);
                try (WalWriter walWriter = node.getWalWriter(node.verifyTableName("v"))) {
                    assertViewReaderOpens(1, () -> backfills.assertAccepted(walWriter, ts("2024-01-04T05:00:00")));
                    assertViewReaderOpens(0, () -> backfills.assertAccepted(walWriter, ts("2024-01-04T06:00:00")));

                    final ForwardingMatViewStateStore stateStore = (ForwardingMatViewStateStore) node.getMatViewStateStore();
                    Misc.free(stateStore.swapDelegate(NoOpMatViewStateStore.INSTANCE));
                    appendPartitionEvent(node, "v", SEAL_TXN_TYPE, ts("2024-01-04T00:00:00"));
                    drainWalQueue(node);
                    final MatViewStateStoreImpl promotedStore = new MatViewStateStoreImpl(node);
                    node.hydrateMatViewStateStore(promotedStore);
                    Misc.free(stateStore.swapDelegate(promotedStore));

                    assertViewReaderOpens(1, () -> backfills.assertRefused(walWriter, ts("2024-01-04T00:00:00"), ts("2024-01-04T07:00:00")));
                    assertViewReaderOpens(1, () -> backfills.assertAccepted(walWriter, ts("2024-01-05T05:00:00")));
                }
                drainWalQueue(node);
                backfills.assertRows();
            }
        });
    }

    @Test
    public void testBackfillIntoSealedDayRefusedAfterRebaseWal() throws Exception {
        // REBASE WAL moves the view to a new directory, which keeps the read-only flag of the sealed 2024-01-04, and
        // gives it a new WAL without the seal, whose seqTxns start again. The rebased view refuses a row of the sealed
        // day and takes one of 2024-01-05, until the seal of that day in the new WAL applies.
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            createBackfillablePassthroughView();
            final Backfills backfills = new Backfills();
            assertAppliedBackfillOpensViewReader(0, () -> backfills.assertAccepted(ts("2024-01-04T05:00:00")));
            seal("v", "2024-01-04");
            execute("ALTER MATERIALIZED VIEW v SUSPEND WAL");
            execute("ALTER MATERIALIZED VIEW v REBASE WAL");
            drainWalQueue();

            assertAppliedBackfillOpensViewReader(1, () -> backfills.assertRefused(ts("2024-01-04T00:00:00"), ts("2024-01-04T06:00:00")));
            assertAppliedBackfillOpensViewReader(1, () -> backfills.assertAccepted(ts("2024-01-05T05:00:00")));
            assertAppliedBackfillOpensViewReader(0, () -> backfills.assertAccepted(ts("2024-01-05T06:00:00")));
            seal("v", "2024-01-05");
            assertAppliedBackfillOpensViewReader(1, () -> backfills.assertRefused(ts("2024-01-05T00:00:00"), ts("2024-01-05T07:00:00")));
            backfills.assertRows();
            assertWalApplied("v");
            assertViewValid("v");
        });
    }

    @Test
    public void testBackfillIntoSealedDayRefusedAfterRestart() throws Exception {
        assertBackfillIntoSealedDayRefusedAfterRestart(true);
    }

    @Test
    public void testBackfillIntoSealedDayRefusedAfterRestartWithUnappliedSeal() throws Exception {
        assertBackfillIntoSealedDayRefusedAfterRestart(false);
    }

    @Test
    public void testBackfillIntoSealedPartitionIsRefused() throws Exception {
        assertBackfillFollowsReadOnlyPartitions(false);
    }

    @Test
    public void testBackfillIntoSplitPartitionWithSealedFirstPart() throws Exception {
        assertBackfillIntoSplitPartition(true);
    }

    @Test
    public void testBackfillIntoSplitPartitionWithSealedLastPart() throws Exception {
        assertBackfillIntoSplitPartition(false);
    }

    @Test
    public void testBackfillIntoViewReplacedDuringCheckFails() throws Exception {
        // The view is dropped and created again while the check of a commit runs, here as the check reads the newest
        // row of the base. The WAL writer belongs to the dropped view, so its commit fails and the new view gets no row
        // of it, although the check needs no look at the view's partitions: a refresh found no read-only one, or, with
        // another day sealed, the writer's last look found the row's day writable.
        assertMemoryLeak(() -> {
            for (boolean isOtherDaySealed : new boolean[]{false, true}) {
                createBackfillablePassthroughView();
                if (isOtherDaySealed) {
                    seal("v", "2024-01-02");
                }
                final TableToken viewToken = engine.verifyTableName("v");
                final Backfills backfills = new Backfills();
                try (WalWriter walWriter = engine.getWalWriter(viewToken)) {
                    backfills.assertAccepted(walWriter, ts("2024-01-04T05:00:00"));
                    // the check reads the base's newest row again only once the base has moved on
                    execute("INSERT INTO base VALUES ('a', 21.0, '2024-01-20T00:20:00.000000Z')");
                    drainWalQueue();
                    beforeTableReaderOpened.set(() -> {
                        try {
                            execute("DROP MATERIALIZED VIEW v");
                            execute("CREATE MATERIALIZED VIEW v AS (SELECT * FROM base) PARTITION BY DAY");
                        } catch (Exception e) {
                            throw new AssertionError(e);
                        }
                    });
                    backfills.append(walWriter, ts("2024-01-04T06:00:00"));
                    try {
                        walWriter.commit();
                        Assert.fail("expected the failure of a commit into a dropped view");
                    } catch (TableReferenceOutOfDateException e) {
                        final int newViewId = engine.verifyTableName("v").getTableId();
                        TestUtils.assertEquals(
                                "cached query plan cannot be used because table schema has changed [table=v', expectedTableId=" + viewToken.getTableId()
                                        + ", actualTableId=" + newViewId + ", expectedMetadataVersion=" + newViewId + ", actualMetadataVersion=-1]",
                                e.getMessage()
                        );
                    }
                    Assert.assertNull("the check must read the base", beforeTableReaderOpened.get());
                }
                drainWalAndMatViewQueues();
                // the rows of the base alone
                assertQuery("SELECT sym, count() FROM v").noLeakCheck().expectSize().returns("sym\tcount\na\t9\n");
                assertViewValid("v");
                execute("DROP MATERIALIZED VIEW v");
                execute("DROP TABLE base");
                drainWalQueue();
            }
        });
    }

    @Test
    public void testBackfillLooksWhileSealWaitsForItsCommit() throws Exception {
        // The WAL apply, on another thread, has begun to apply a seal of 2024-01-03 and waits right before its commit.
        // The day is still writable, and the view takes rows of it, but what their checks find speaks for the
        // transaction before the seal alone: each of them looks. Once the seal has committed, the view refuses the next
        // row of the day, and the apply drops the rows that the view's WAL took in between.
        assertMemoryLeak(() -> {
            createBackfillablePassthroughView();
            appendSeal("v", "2024-01-03");
            final Backfills backfills = new Backfills();
            final CountDownLatch isSealWaiting = new CountDownLatch(1);
            final CountDownLatch areBackfillsDone = new CountDownLatch(1);
            beforePartitionEventCommit.set(() -> {
                isSealWaiting.countDown();
                await(areBackfillsDone);
            });
            final CompletableFuture<Void> walApply = applyWalAsync();
            try {
                await(isSealWaiting);
                assertViewReaderOpens(1, () -> backfills.assertAccepted(ts("2024-01-03T05:00:00")));
                assertViewReaderOpens(1, () -> backfills.assertAccepted(ts("2024-01-03T06:00:00")));
            } finally {
                areBackfillsDone.countDown();
                walApply.join();
            }
            assertViewReaderOpens(1, () -> backfills.assertRefused(ts("2024-01-03T00:00:00"), ts("2024-01-03T07:00:00")));
            drainWalQueue();
            backfills.removeRows(ts("2024-01-03T00:00:00"), ts("2024-01-04T00:00:00"));
            backfills.assertRows();
            assertWalApplied("v");
            assertViewValid("v");
        });
    }

    @Test
    public void testBackfillOfSealedViewLooksOncePerInterval() throws Exception {
        // The view's third and sixth day are sealed. The check of a row between them opens a reader of the view, and
        // finds the interval from the start of the fourth day to the end of the fifth one writable. The writer's later
        // rows in it need no look, up to its edges, although the view's WAL applies each backfill. Rows that reach out
        // of it do: the view refuses those that meet a sealed day, which leaves the interval as it is, and one on the
        // other side of a sealed day gives the writer the interval there, before the first sealed day or after the last
        // one, which have no end and include days without a partition.
        assertMemoryLeak(() -> {
            createBackfillablePassthroughView();
            seal("v", "2024-01-03");
            seal("v", "2024-01-06");
            final long dayThree = ts("2024-01-03T00:00:00");
            final long dayFour = ts("2024-01-04T00:00:00");
            final long daySix = ts("2024-01-06T00:00:00");
            final Backfills backfills = new Backfills();
            assertAppliedBackfillOpensViewReader(1, () -> backfills.assertAccepted(ts("2024-01-04T05:00:00")));
            assertAppliedBackfillOpensViewReader(0, () -> backfills.assertAccepted(daySix - 1));
            assertAppliedBackfillOpensViewReader(0, () -> backfills.assertAccepted(dayFour));
            assertAppliedBackfillOpensViewReader(0, () -> backfills.assertAccepted(dayFour, daySix - 1));

            assertAppliedBackfillOpensViewReader(1, () -> backfills.assertRefused(daySix, daySix));
            assertAppliedBackfillOpensViewReader(1, () -> backfills.assertRefused(dayThree, dayFour - 1));
            assertAppliedBackfillOpensViewReader(0, () -> backfills.assertAccepted(ts("2024-01-05T05:00:00")));
            assertAppliedBackfillOpensViewReader(1, () -> backfills.assertRefused(dayThree, ts("2024-01-02T05:00:00"), ts("2024-01-04T05:00:00")));
            assertAppliedBackfillOpensViewReader(1, () -> backfills.assertRefused(daySix, ts("2024-01-05T05:00:00"), ts("2024-01-07T05:00:00")));

            assertAppliedBackfillOpensViewReader(1, () -> backfills.assertAccepted(ts("2024-01-12T05:00:00")));
            assertAppliedBackfillOpensViewReader(0, () -> backfills.assertAccepted(ts("2024-01-07T00:00:00")));
            assertAppliedBackfillOpensViewReader(1, () -> backfills.assertAccepted(ts("2024-01-01T05:00:00")));
            assertAppliedBackfillOpensViewReader(0, () -> backfills.assertAccepted(ts("2023-12-20T05:00:00")));
            backfills.assertRows();
            assertWalApplied("v");
            assertViewValid("v");
        });
    }

    @Test
    public void testBackfillOfViewNoRefreshLookedAtLooksOnce() throws Exception {
        // No refresh has looked for read-only partitions in a view that waits for its first one, nor in a built view
        // since its server started. The first backfill into either opens a reader of the view and finds none, and the
        // ones after it open none, although the view's WAL applies each, the first partition of the view included.
        assertMemoryLeak(() -> {
            currentMicros = parseFloorPartialTimestamp("2024-01-21T00:00:00.000000Z");
            createBase();
            execute("CREATE MATERIALIZED VIEW v REFRESH MANUAL DEFERRED AS (SELECT * FROM base) PARTITION BY DAY");
            execute("INSERT INTO base VALUES ('a', 20.0, '2024-01-20T00:10:00.000000Z')");
            execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 2 DAYS");
            drainWalAndMatViewQueues();
            assertPartitions("v", "name\treadOnly\n");
            assertOnlyFirstBackfillOpensViewReader(engine, sqlExecutionContext);
            execute("DROP MATERIALIZED VIEW v");
            execute("DROP TABLE base");
            drainWalQueue();

            createBackfillablePassthroughView();
            restart(this::assertOnlyFirstBackfillOpensViewReader);
        });
    }

    @Test
    public void testBackfillOpensNoViewReaderWithoutReadOnlyPartition() throws Exception {
        // The refresh that built the view found no read-only partition, and only the apply of an event of the view's
        // WAL can make one. So no backfill opens a reader of the view, however many rows and commits it has, and
        // whatever changed the view since: the apply of earlier backfills, a new column, the drop of a partition. Nor
        // does the pool keep an idle reader of a view that nobody queries.
        assertMemoryLeak(() -> {
            createBackfillablePassthroughView();
            assertBackfillsOpenNoViewReader("refreshed");
            assertBackfillsOpenNoViewReader("backfilled");
            execute("ALTER MATERIALIZED VIEW v ADD COLUMN amount DOUBLE");
            drainWalQueue();
            assertBackfillsOpenNoViewReader("column added");
            execute("ALTER MATERIALIZED VIEW v DROP PARTITION LIST '2024-01-04'");
            drainWalQueue();
            assertBackfillsOpenNoViewReader("partition dropped");

            engine.releaseAllReaders();
            execute("INSERT INTO v (sym, price, ts) VALUES ('x', 1.0, '2024-01-04T05:00')");
            drainWalQueue();
            assertQuery("SELECT count() FROM reader_pool() WHERE table_name = 'v'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n0\n");
            assertViewValid("v");
        });
    }

    @Test
    public void testBackfillRefusalCarriesSchemaMismatchMarker() throws Exception {
        assertBackfillRefusalCarriesSchemaMismatchMarker(false);
    }

    @Test
    public void testBackfillRefusalWithBusyViewReaderCarriesSchemaMismatchMarker() throws Exception {
        assertBackfillRefusalCarriesSchemaMismatchMarker(true);
    }

    @Test
    public void testBackfillWithBusyViewReaderAndUnreadableViewMeta() throws Exception {
        // Queries hold every pooled reader of the view, so the check reads the view's partition unit from its _meta
        // file. As a table reader does, it waits for a file that is missing for a moment, and the backfill lands. A
        // file that stays missing past the spin lock timeout refuses the backfill, and the view's WAL gets nothing.
        // Each open of the missing file moves the clock on by a second, as the wait compares the clock with its
        // deadline. The backfills lie on both sides of a sealed day, so that the check looks for it each time.
        final AtomicInteger failingOpens = new AtomicInteger();
        final AtomicInteger opens = new AtomicInteger();
        final StringSink viewMetaFile = new StringSink();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            private boolean isErrnoPending;

            @Override
            public int errno() {
                if (isErrnoPending) {
                    isErrnoPending = false;
                    return CairoException.ERRNO_FILE_DOES_NOT_EXIST;
                }
                return super.errno();
            }

            @Override
            public long openRO(LPSZ name) {
                if (viewMetaFile.length() > 0 && Utf8s.endsWithAscii(name, viewMetaFile)) {
                    opens.incrementAndGet();
                    if (failingOpens.get() > 0) {
                        failingOpens.decrementAndGet();
                        currentMicros += 1_000_000L;
                        isErrnoPending = true;
                        return -1;
                    }
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            createBackfillableView();
            seal("price_1h", "2024-01-03");
            viewMetaFile.put(engine.verifyTableName("price_1h").getDirName()).put(Files.SEPARATOR).put(TableUtils.META_FILE_NAME);
            final long viewTxns = walTxnCount("price_1h");

            failViewReaders();
            opens.set(0);
            failingOpens.set(1);
            execute("INSERT INTO price_1h VALUES ('" + tsLiteral("2024-01-02T05:00:00") + "', 'x', 10.0)");
            Assert.assertEquals("the check must open the view's _meta again", 2, opens.get());
            Assert.assertEquals(viewTxns + 1, walTxnCount("price_1h"));

            failingOpens.set(Integer.MAX_VALUE);
            assertExceptionNoLeakCheck(
                    "INSERT INTO price_1h VALUES ('" + tsLiteral("2024-01-04T05:00:00") + "', 'x', 10.0)",
                    0,
                    "Metadata read timeout [src=writer, timeout=" + configuration.getSpinLockTimeout()
                            + "ms, err=could not open, file does not exist: " + configuration.getDbRoot() + Files.SEPARATOR + viewMetaFile + "]]"
            );
            failingOpens.set(0);
            Assert.assertEquals(viewTxns + 1, walTxnCount("price_1h"));

            viewReaderFailure.set(null);
            drainWalAndMatViewQueues();
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-02T05:00:00.000000Z\tx\t10.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    2024-01-09T00:00:00.000000Z\ti\t9.0
                    """);
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testBackfillWithBusyViewReaderAndUnreadableViewTxnIsRefused() throws Exception {
        // Queries hold every pooled reader of the view, and the check cannot open the view's _txn file either, so it
        // cannot tell the read-only partitions: it refuses the backfill with that failure, and the view's WAL gets
        // nothing. The same INSERT then lands, while the readers are still busy.
        final UnreadableViewTxnFacade ff = new UnreadableViewTxnFacade();
        assertMemoryLeak(ff, () -> {
            createBackfillableView();
            seal("price_1h", "2024-01-03");
            ff.ofView("price_1h");
            final long viewTxns = walTxnCount("price_1h");
            final String insertSql = "INSERT INTO price_1h VALUES ('" + tsLiteral("2024-01-02T05:00:00") + "', 'x', 10.0)";

            failViewReaders();
            ff.isFailureArmed.set(true);
            assertExceptionNoLeakCheck(
                    insertSql,
                    0,
                    "could not open txn file [path=" + configuration.getDbRoot() + Files.SEPARATOR + ff.viewTxnFile + ", len=-1, errno="
            );
            Assert.assertFalse("the check must read the view's _txn", ff.isFailureArmed.get());
            Assert.assertEquals(viewTxns, walTxnCount("price_1h"));

            execute(insertSql);
            Assert.assertEquals(viewTxns + 1, walTxnCount("price_1h"));
            viewReaderFailure.set(null);
            drainWalAndMatViewQueues();
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-02T05:00:00.000000Z\tx\t10.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    2024-01-09T00:00:00.000000Z\ti\t9.0
                    """);
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testBackfillWithBusyViewReaderFollowsReadOnlyPartitions() throws Exception {
        // Queries can hold every pooled reader of the view, which says nothing about the rows: the check then reads the
        // view's read-only partitions from the view's files, and answers as with a free reader.
        assertBackfillFollowsReadOnlyPartitions(true);
    }

    @Test
    public void testBackfillWithBusyViewReaderFollowsSealAndDropOfDay() throws Exception {
        // While queries hold every pooled reader of the view, a day takes a row while it is writable, which needs no
        // look at the view's partitions, as a refresh found no read-only one. The day refuses the same row once its
        // seal has applied, and takes it once the drop of the sealed day has: both checks read the view's applied
        // partitions from its files.
        assertMemoryLeak(() -> {
            createBackfillableView();
            failViewReaders();
            final String insertSql = "INSERT INTO price_1h VALUES ('" + tsLiteral("2024-01-03T05:00:00") + "', 'x', 10.0)";
            execute(insertSql);
            seal("price_1h", "2024-01-03");
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-03T05:00:00.000000Z\tx\t10.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    2024-01-09T00:00:00.000000Z\ti\t9.0
                    """);

            final long viewTxns = walTxnCount("price_1h");
            assertExceptionNoLeakCheck(
                    insertSql,
                    0,
                    sealedRefusal("price_1h", ts("2024-01-03T05:00:00"), ts("2024-01-03T05:00:00"), ts("2024-01-03T00:00:00"))
            );
            Assert.assertEquals(viewTxns, walTxnCount("price_1h"));

            execute("ALTER MATERIALIZED VIEW price_1h DROP PARTITION LIST '2024-01-03'");
            drainWalQueue();
            execute(insertSql);
            viewReaderFailure.set(null);
            drainWalAndMatViewQueues();
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T05:00:00.000000Z\tx\t10.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    2024-01-09T00:00:00.000000Z\ti\t9.0
                    """);
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testBackfillWithBusyViewReaderMeetsSealThatAppliesDuringCheck() throws Exception {
        // The view's WAL holds a seal of the day that a backfill writes into, and queries hold every pooled reader of
        // the view. The WAL apply, on a thread of its own, applies the seal at the moment the check opens the view's
        // _txn file: the check reads the partition as read-only, and refuses the row that the apply would drop. An
        // earlier seal, of a day that was dropped since, makes the check look at the view's partitions at all: no
        // refresh has looked at them after that seal.
        final AtomicBoolean isApplyArmed = new AtomicBoolean();
        final StringSink viewTxnFile = new StringSink();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (viewTxnFile.length() > 0 && Utf8s.endsWithAscii(name, viewTxnFile) && isApplyArmed.compareAndSet(true, false)) {
                    applyWalAsync().join();
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            createBackfillableView();
            seal("price_1h", "2024-01-01");
            execute("ALTER MATERIALIZED VIEW price_1h DROP PARTITION LIST '2024-01-01'");
            drainWalQueue();
            viewTxnFile.put(engine.verifyTableName("price_1h").getDirName()).put(Files.SEPARATOR).put(TableUtils.TXN_FILE_NAME);
            appendSeal("price_1h", "2024-01-03");
            final long viewTxns = walTxnCount("price_1h");

            failViewReaders();
            isApplyArmed.set(true);
            try {
                assertExceptionNoLeakCheck(
                        "INSERT INTO price_1h VALUES ('" + tsLiteral("2024-01-03T05:00:00") + "', 'x', 10.0)",
                        0,
                        sealedRefusal("price_1h", ts("2024-01-03T05:00:00"), ts("2024-01-03T05:00:00"), ts("2024-01-03T00:00:00"))
                );
                Assert.assertFalse("the check must open the view's _txn", isApplyArmed.get());
            } finally {
                isApplyArmed.set(false);
            }
            viewReaderFailure.set(null);
            Assert.assertEquals(viewTxns, walTxnCount("price_1h"));
            assertPartitions("price_1h", """
                    name\treadOnly
                    2024-01-02\tfalse
                    2024-01-03\ttrue
                    2024-01-04\tfalse
                    2024-01-09\tfalse
                    """);
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testBackfillWithViewReaderFailureIsRefused() throws Exception {
        // The backfill check opens the view's reader to read its read-only partitions. A failure there refuses the
        // commit with the failure, and the view's WAL gets nothing. The same INSERT then lands.
        assertMemoryLeak(() -> {
            currentMicros = parseFloorPartialTimestamp("2024-01-10T00:00:00.000000Z");
            createBaseAndView();
            execute("INSERT INTO base VALUES ('i', 9.0, '2024-01-09T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 2 DAYS");
            drainWalAndMatViewQueues();
            seal("price_1h", "2024-01-03");
            final long viewTxns = walTxnCount("price_1h");

            final String insertSql = "INSERT INTO price_1h VALUES ('" + tsLiteral("2024-01-02T05:00:00") + "', 'x', 10.0)";
            failNextViewReader(false);
            assertExceptionNoLeakCheck(insertSql, 0, "simulated view reader failure");
            Assert.assertNull("the backfill check must open the view's reader", viewReaderFailure.get());
            drainWalQueue();
            Assert.assertEquals(viewTxns, walTxnCount("price_1h"));

            execute(insertSql);
            drainWalAndMatViewQueues();
            Assert.assertEquals(viewTxns + 1, walTxnCount("price_1h"));
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-02T05:00:00.000000Z\tx\t10.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    2024-01-09T00:00:00.000000Z\ti\t9.0
                    """);
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testBackfillWithoutReadOnlyPartitionNeedsNoViewReader() throws Exception {
        // The refresh that built the view found no read-only partition, so a backfill lands although no reader of the
        // view can open, or queries hold them all.
        assertMemoryLeak(() -> {
            createBackfillablePassthroughView();
            final Backfills backfills = new Backfills();
            for (boolean isRetriable : new boolean[]{false, true}) {
                failNextViewReader(isRetriable);
                backfills.assertAccepted(ts("2024-01-04T05:00:00"));
                Assert.assertNotNull("the check must not open the view's reader", viewReaderFailure.getAndSet(null));
            }
            drainWalQueue();
            backfills.assertRows();
            assertViewValid("v");
        });
    }

    @Test
    public void testBucketsStraddlingEndOfSealedZone() throws Exception {
        // Daily buckets that start at 10:00, and ones that start at 05:00, midnight in New York. 2024-01-01 is sealed,
        // and the bucket that starts in it reaches into 2024-01-02. The first refresh finds where the sealed day ends.
        // A row that lies past that end, but in the bucket that starts before it, makes the refresh look again and
        // write nothing: the bucket's row sits in the sealed day. A row at the start of the next bucket needs no look.
        assertMemoryLeak(() -> {
            // SAMPLE BY's alignment, the hour at which its buckets start, and an hour before it
            final String[][] grids = {
                    {"WITH OFFSET '10:00'", "10", "08"},
                    {"TIME ZONE 'America/New_York'", "05", "03"}
            };
            for (String[] grid : grids) {
                createBase();
                execute("CREATE MATERIALIZED VIEW v AS (SELECT ts, sym, last(price) AS price FROM base SAMPLE BY 1d ALIGN TO CALENDAR "
                        + grid[0] + ") PARTITION BY DAY");
                execute("""
                        INSERT INTO base VALUES
                        ('a', 1.0, '2024-01-01T12:00:00.000000Z'),
                        ('a', 2.0, '2024-01-02T12:00:00.000000Z'),
                        ('a', 3.0, '2024-01-03T12:00:00.000000Z')
                        """);
                drainWalAndMatViewQueues();
                seal("v", "2024-01-01");

                final String dayTwoBucket = walTxn("2024-01-02T" + grid[1] + ":00:00", 1);
                assertRefresh("v", "INSERT INTO base VALUES ('a', 20.0, '2024-01-02T13:00:00.000000Z')", 1, dayTwoBucket);
                assertRefresh("v", "INSERT INTO base VALUES ('a', 10.0, '2024-01-02T" + grid[2] + ":00:00.000000Z')", 1, "");
                assertRefresh("v", "INSERT INTO base VALUES ('a', 19.0, '2024-01-02T" + grid[1] + ":00:00.000000Z')", 0, dayTwoBucket);
                assertViewRows("v", """
                        ts\tsym\tprice
                        2024-01-01T%1$s:00:00.000000Z\ta\t1.0
                        2024-01-02T%1$s:00:00.000000Z\ta\t20.0
                        2024-01-03T%1$s:00:00.000000Z\ta\t3.0
                        """.formatted(grid[1]));
                assertViewValid("v");
                assertViewCaughtUp("v");
                execute("DROP MATERIALIZED VIEW v");
                execute("DROP TABLE base");
                drainWalQueue();
            }
        });
    }

    @Test
    public void testCheckpointKeepsChangeOfSealedParentPartitionForLaggingChildView() throws Exception {
        // An incremental checkpoint does not copy the parent's WAL, so it writes the parent's changes that the child has
        // not refreshed into the child's checkpointed state. The parent's FULL keeps the sealed day, and with it the
        // change that the day got before the seal, so the child's state holds the range of that change too.
        Assume.assumeTrue(Os.type != Os.WINDOWS);
        assertMemoryLeak(() -> {
            createParentWithLaggingChild(false);
            seal("price_1h", "2024-01-01");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainParentAndChild();

            engine.checkpointCreate(sqlExecutionContext.getCircuitBreaker(), true);
            try (Path path = new Path(); BlockFileReader reader = new BlockFileReader(configuration)) {
                final TableToken childToken = engine.verifyTableName("price_1d");
                path.of(configuration.getCheckpointRoot()).concat(configuration.getDbDirectory()).concat(childToken).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME);
                reader.of(path.$());
                final MatViewStateReader stateReader = new MatViewStateReader().of(reader, childToken);
                Assert.assertEquals(engine.getTableSequencerAPI().lastTxn(engine.verifyTableName("price_1h")), stateReader.getRefreshIntervalsBaseTxn());
                final LongList expected = new LongList();
                expected.add(ts("2024-01-01T00:00:00"), ts("2024-01-01T01:00:00") - 1);
                expected.add(ts("2024-01-02T00:00:00"), ts("2024-01-04T01:00:00") - 1);
                TestUtils.assertEquals(expected, stateReader.getRefreshIntervals());
            } finally {
                execute("CHECKPOINT RELEASE");
            }
            dropParentAndChild();

            // When the child already cached a pre-truncate interval that spans both a sealed month and a writable
            // month whose oldest days the base drops before the parent's TRUNCATE/FULL, the checkpoint trims the
            // cached interval to the sealed month -- both when the parent's FULL writes post-truncate rows and when
            // the parent only applied a TRUNCATE with no post-truncate rows.
            for (boolean isRebuild : new boolean[]{true, false}) {
                createBase();
                execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY MONTH");
                execute("CREATE MATERIALIZED VIEW price_1d REFRESH MANUAL AS (SELECT ts, sym, max(price) AS price FROM price_1h SAMPLE BY 1d) PARTITION BY DAY");
                execute("""
                        INSERT INTO base VALUES
                            ('z', 0.5, '2023-12-31T00:10:00.000000Z'),
                            ('a', 1.0, '2024-01-01T00:10:00.000000Z'),
                            ('b', 2.0, '2024-01-02T00:10:00.000000Z'),
                            ('c', 3.0, '2024-01-03T00:10:00.000000Z'),
                            ('d', 4.0, '2024-01-04T00:10:00.000000Z')
                        """);
                drainParentAndChild();
                execute("REFRESH MATERIALIZED VIEW price_1d INCREMENTAL");
                drainParentAndChild();

                // Earlier FULL of price_1h spans both 2023-12 and 2024-01, cached in price_1d before the seal.
                execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                drainParentAndChild();
                updateRefreshIntervals("price_1d");
                seal("price_1h", "2023-12", ts("2023-12-01T00:00:00"));
                execute("ALTER TABLE base DROP PARTITION LIST '2023-12-31', '2024-01-01', '2024-01-02', '2024-01-03'");
                if (isRebuild) {
                    execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                } else {
                    truncateSoft("price_1h");
                }
                drainParentAndChild();

                engine.checkpointCreate(sqlExecutionContext.getCircuitBreaker(), true);
                try (Path path = new Path(); BlockFileReader reader = new BlockFileReader(configuration)) {
                    final TableToken childToken = engine.verifyTableName("price_1d");
                    path.of(configuration.getCheckpointRoot()).concat(configuration.getDbDirectory()).concat(childToken).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME);
                    reader.of(path.$());
                    final MatViewStateReader stateReader = new MatViewStateReader().of(reader, childToken);
                    final LongList expected = new LongList();
                    expected.add(ts("2023-12-31T00:00:00"), ts("2024-01-01T00:00:00") - 1);
                    if (isRebuild) {
                        expected.add(ts("2024-01-04T00:00:00"), ts("2024-01-04T01:00:00") - 1);
                    }
                    TestUtils.assertEquals(expected, stateReader.getRefreshIntervals());
                } finally {
                    execute("CHECKPOINT RELEASE");
                }
                if (isRebuild) {
                    // Non-data parent txn (seal of 2024-01) after updating cache: scan sees neither data
                    // intervals nor a truncate, so checkpoint keeps the child's existing cached intervals as-is.
                    updateRefreshIntervals("price_1d");
                    seal("price_1h", "2024-01", ts("2024-01-01T00:00:00"));
                    engine.checkpointCreate(sqlExecutionContext.getCircuitBreaker(), true);
                    try (Path path = new Path(); BlockFileReader reader = new BlockFileReader(configuration)) {
                        final TableToken childToken = engine.verifyTableName("price_1d");
                        path.of(configuration.getCheckpointRoot()).concat(configuration.getDbDirectory()).concat(childToken).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME);
                        reader.of(path.$());
                        final MatViewStateReader stateReader = new MatViewStateReader().of(reader, childToken);
                        final LongList expected = new LongList();
                        expected.add(ts("2023-12-31T00:00:00"), ts("2024-01-01T00:00:00") - 1);
                        expected.add(ts("2024-01-04T00:00:00"), ts("2024-01-04T01:00:00") - 1);
                        TestUtils.assertEquals(expected, stateReader.getRefreshIntervals());
                    } finally {
                        execute("CHECKPOINT RELEASE");
                    }
                }
                dropParentAndChild();
            }
        });
    }

    @Test
    public void testCheckpointReadsParentTxnFromCheckpointWhenSealedPartitionDroppedConcurrently() throws Exception {
        // When a sealed parent partition is dropped on the live database between Phase 1 (which checkpointed the
        // parent's _txn with that partition still present and read-only) and Phase 2 (which scans the parent's WAL
        // to update the lagging child's checkpointed state), the checkpoint reads the parent's _txn from the
        // checkpoint rather than the live database so the child keeps its pending change for that sealed day.
        Assume.assumeTrue(Os.type != Os.WINDOWS);
        assertMemoryLeak(() -> {
            createParentWithLaggingChild(false);
            seal("price_1h", "2024-01-01");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainParentAndChild();

            DatabaseCheckpointAgent.setOnBeforeMatViewIntervalMergeForTesting(() -> {
                try {
                    execute("ALTER MATERIALIZED VIEW price_1h DROP PARTITION LIST '2024-01-01'");
                    drainWalQueue();
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });
            try {
                engine.checkpointCreate(sqlExecutionContext.getCircuitBreaker(), true);
                try (Path path = new Path(); BlockFileReader reader = new BlockFileReader(configuration)) {
                    final TableToken childToken = engine.verifyTableName("price_1d");
                    path.of(configuration.getCheckpointRoot()).concat(configuration.getDbDirectory()).concat(childToken).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME);
                    reader.of(path.$());
                    final MatViewStateReader stateReader = new MatViewStateReader().of(reader, childToken);
                    final LongList expected = new LongList();
                    expected.add(ts("2024-01-01T00:00:00"), ts("2024-01-01T01:00:00") - 1);
                    expected.add(ts("2024-01-02T00:00:00"), ts("2024-01-04T01:00:00") - 1);
                    TestUtils.assertEquals(expected, stateReader.getRefreshIntervals());
                } finally {
                    execute("CHECKPOINT RELEASE");
                }
            } finally {
                DatabaseCheckpointAgent.setOnBeforeMatViewIntervalMergeForTesting(null);
            }
        });
    }

    @Test
    public void testChildViewFollowsParentWithSealedPartition() throws Exception {
        // The parent keeps the row of its sealed day, and the child, which reads the parent, follows the parent.
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("CREATE MATERIALIZED VIEW price_1d AS (SELECT ts, sym, max(price) AS price FROM price_1h SAMPLE BY 1d) PARTITION BY DAY");
            drainParentAndChild();
            seal("price_1h", "2024-01-02");

            insertLateRowsIntoDaysTwoAndThree();
            drainParentAndChild();
            assertQuery("price_1d ORDER BY ts, sym").timestamp("ts").noLeakCheck().expectSize().returns(replaceTs("""
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t33.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """));
            assertSqlEquals("price_1d ORDER BY ts, sym", "(SELECT ts, sym, max(price) AS price FROM price_1h SAMPLE BY 1d) ORDER BY ts, sym");
            assertViewValid("price_1h");
            assertViewValid("price_1d");
        });
    }

    @Test
    public void testChildViewKeepsItsOwnSealedPartition() throws Exception {
        // Late rows reach two days of the parent, which are writable, while the child has sealed one of them. A sealed
        // partition is final in a view on a view as well: the refresh of the child writes the other day alone, and the
        // child keeps the row of its sealed day, which differs from the parent's now.
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("CREATE MATERIALIZED VIEW price_1d AS (SELECT ts, sym, max(price) AS price FROM price_1h SAMPLE BY 1d) PARTITION BY DAY");
            drainParentAndChild();
            seal("price_1d", "2024-01-03");
            final long childTxns = walTxnCount("price_1d");

            insertLateRowsIntoDaysTwoAndThree();
            drainParentAndChild();
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t22.0
                    2024-01-03T00:00:00.000000Z\tc\t33.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """);
            assertViewRows("price_1d", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t22.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """);
            assertViewTxns("price_1d", childTxns, """
                    minTimestamp\tmaxTimestamp\trowCount
                    \t\tnull
                    2024-01-02T00:00:00.000000Z\t2024-01-02T00:00:00.000000Z\t1
                    """);
            assertViewValid("price_1h");
            assertViewValid("price_1d");
        });
    }

    @Test
    public void testColumnChangesKeepSealedPartitionRows() throws Exception {
        // View DROP COLUMN, ADD COLUMN and ALTER ... AS change the columns and the SQL of every partition of the view,
        // but only a refresh writes rows, and no refresh writes into a sealed partition. So the sealed day keeps the
        // rows of the SQL it was sealed under, and reads NULL in a column added after the seal, in a native and in a
        // Parquet partition alike. The writable days take each change from their next refresh on, and a FULL refresh
        // brings them all to the new SQL. Dropping the sealed partition and a RANGE refresh, the repair path of a
        // sealed day, recompute the day under the new SQL too.
        assertMemoryLeak(() -> {
            // A fixed clock keeps the views' refresh timestamps, and so their status, deterministic.
            currentMicros = parseFloorPartialTimestamp("2024-01-05T00:00:00.000000Z");
            execute("CREATE TABLE base (sym SYMBOL, price DOUBLE, amount DOUBLE, ts " + tsType() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String viewSql = "SELECT ts, sym, last(price) AS price, sum(amount) AS amount FROM base SAMPLE BY 1h";
            execute("CREATE MATERIALIZED VIEW native_1h AS (" + viewSql + ") PARTITION BY DAY");
            execute("CREATE MATERIALIZED VIEW parquet_1h AS (" + viewSql + ") PARTITION BY DAY FORMAT PARQUET");
            final String[] views = {"native_1h", "parquet_1h"};
            execute("""
                    INSERT INTO base VALUES
                    ('a', 1.0, 10.0, '2024-01-01T00:10:00.000000Z'),
                    ('b', 2.0, 20.0, '2024-01-02T00:10:00.000000Z'),
                    ('c', 3.0, 30.0, '2024-01-03T00:10:00.000000Z'),
                    ('d', 4.0, 40.0, '2024-01-04T00:10:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            for (String view : views) {
                seal(view, "2024-01-02");
                // the SQL still produces amount, which refresh no longer writes
                execute("ALTER MATERIALIZED VIEW " + view + " DROP COLUMN amount");
            }
            drainWalAndMatViewQueues();
            execute("""
                    INSERT INTO base VALUES
                    ('a', 11.0, 1.0, '2024-01-01T00:20:00.000000Z'),
                    ('b', 22.0, 2.0, '2024-01-02T00:20:00.000000Z'),
                    ('c', 33.0, 3.0, '2024-01-03T00:20:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            for (String view : views) {
                assertViewRows(view, """
                        ts\tsym\tprice
                        2024-01-01T00:00:00.000000Z\ta\t11.0
                        2024-01-02T00:00:00.000000Z\tb\t2.0
                        2024-01-03T00:00:00.000000Z\tc\t33.0
                        2024-01-04T00:00:00.000000Z\td\t4.0
                        """);
                // refresh writes the SQL's amount into the new column from the next refresh on
                execute("ALTER MATERIALIZED VIEW " + view + " ADD COLUMN amount DOUBLE");
            }
            drainWalAndMatViewQueues();
            execute("""
                    INSERT INTO base VALUES
                    ('a', 12.0, 2.0, '2024-01-01T00:30:00.000000Z'),
                    ('b', 0.5, 3.0, '2024-01-02T00:30:00.000000Z'),
                    ('c', 0.5, 4.0, '2024-01-03T00:30:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            final String newViewSql = "SELECT ts, sym, max(price) AS price, sum(amount) AS amount FROM base SAMPLE BY 1h";
            for (String view : views) {
                assertViewRows(view, """
                        ts\tsym\tprice\tamount
                        2024-01-01T00:00:00.000000Z\ta\t12.0\t13.0
                        2024-01-02T00:00:00.000000Z\tb\t2.0\tnull
                        2024-01-03T00:00:00.000000Z\tc\t0.5\t37.0
                        2024-01-04T00:00:00.000000Z\td\t4.0\tnull
                        """);
                execute("ALTER MATERIALIZED VIEW " + view + " AS (" + newViewSql + ")");
            }
            drainWalAndMatViewQueues();
            execute("""
                    INSERT INTO base VALUES
                    ('a', 0.25, 4.0, '2024-01-01T00:40:00.000000Z'),
                    ('b', 0.25, 5.0, '2024-01-02T00:40:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            for (String view : views) {
                // the late row reaches 2024-01-01 alone, which takes the new SQL's max(price)
                assertViewRows(view, """
                        ts\tsym\tprice\tamount
                        2024-01-01T00:00:00.000000Z\ta\t12.0\t17.0
                        2024-01-02T00:00:00.000000Z\tb\t2.0\tnull
                        2024-01-03T00:00:00.000000Z\tc\t0.5\t37.0
                        2024-01-04T00:00:00.000000Z\td\t4.0\tnull
                        """);
                execute("REFRESH MATERIALIZED VIEW " + view + " FULL");
            }
            drainWalAndMatViewQueues();
            for (String view : views) {
                assertViewRows(view, """
                        ts\tsym\tprice\tamount
                        2024-01-01T00:00:00.000000Z\ta\t12.0\t17.0
                        2024-01-02T00:00:00.000000Z\tb\t2.0\tnull
                        2024-01-03T00:00:00.000000Z\tc\t33.0\t37.0
                        2024-01-04T00:00:00.000000Z\td\t4.0\t40.0
                        """);
                assertQuery("SELECT name, readOnly, isParquet FROM table_partitions('" + view + "') ORDER BY name")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                name\treadOnly\tisParquet
                                2024-01-01\tfalse\t%1$s
                                2024-01-02\ttrue\t%1$s
                                2024-01-03\tfalse\t%1$s
                                2024-01-04\tfalse\t%1$s
                                """.formatted(view.equals("parquet_1h")));
                assertWalApplied(view);
                assertViewValid(view);
                assertViewCaughtUp(view);

                execute("ALTER MATERIALIZED VIEW " + view + " DROP PARTITION LIST '2024-01-02'");
            }
            drainWalAndMatViewQueues();
            for (String view : views) {
                execute("REFRESH MATERIALIZED VIEW " + view + " RANGE FROM '2024-01-02T00:00' TO '2024-01-02T23:59'");
            }
            drainWalAndMatViewQueues();
            for (String view : views) {
                assertViewRows(view, """
                        ts\tsym\tprice\tamount
                        2024-01-01T00:00:00.000000Z\ta\t12.0\t17.0
                        2024-01-02T00:00:00.000000Z\tb\t22.0\t30.0
                        2024-01-03T00:00:00.000000Z\tc\t33.0\t37.0
                        2024-01-04T00:00:00.000000Z\td\t4.0\t40.0
                        """);
                assertSqlEquals(view + " ORDER BY ts, sym", "(" + newViewSql + ") ORDER BY ts, sym");
                assertQuery("SELECT DISTINCT readOnly, isParquet FROM table_partitions('" + view + "')")
                        .noLeakCheck()
                        .expectSize()
                        .returns("readOnly\tisParquet\nfalse\t" + view.equals("parquet_1h") + '\n');
                assertWalApplied(view);
                assertViewValid(view);
            }
        });
    }

    @Test
    public void testDropPartitionRemovesSealedRemotelyServedPartition() throws Exception {
        // An Enterprise storage policy's DROP REMOTE removes a cold view partition, which is read-only and remotely
        // served, with ALTER MATERIALIZED VIEW ... DROP PARTITION. The drop removes it, and the view stays valid. A
        // view chained on it keeps its row of the dropped day, as a view keeps the rows of a dropped base partition,
        // and stays valid. A RANGE refresh then recomputes the day from the base, late rows the seal kept out
        // included, into a writable partition, and the chained view follows: the repair path of a sealed day.
        assertMemoryLeak(() -> {
            // A fixed clock keeps the views' refresh timestamps, and so their status, deterministic.
            currentMicros = parseFloorPartialTimestamp("2024-01-05T00:00:00.000000Z");
            createBaseAndView();
            execute("CREATE MATERIALIZED VIEW price_1d AS (SELECT ts, sym, max(price) AS price FROM price_1h SAMPLE BY 1d) PARTITION BY DAY");
            drainParentAndChild();
            seal("price_1h", "2024-01-01");
            applyPartitionEvent("price_1h", REMOTE_SWITCH_TXN_TYPE, "2024-01-01");
            assertQuery("SELECT name, readOnly, isParquet, isRemotelyServed FROM table_partitions('price_1h') ORDER BY name")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            name\treadOnly\tisParquet\tisRemotelyServed
                            2024-01-01\ttrue\ttrue\ttrue
                            2024-01-02\tfalse\tfalse\tfalse
                            2024-01-03\tfalse\tfalse\tfalse
                            2024-01-04\tfalse\tfalse\tfalse
                            """);
            // the seal keeps the late row out of both views
            execute("INSERT INTO base VALUES ('a', 11.0, '2024-01-01T00:20:00.000000Z')");
            drainParentAndChild();
            assertViewRows("price_1h", FOUR_DAYS);
            assertViewRows("price_1d", FOUR_DAYS);

            execute("ALTER MATERIALIZED VIEW price_1h DROP PARTITION LIST '2024-01-01'");
            drainParentAndChild();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("price_1h")));
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """);
            assertPartitions("price_1h", """
                    name\treadOnly
                    2024-01-02\tfalse
                    2024-01-03\tfalse
                    2024-01-04\tfalse
                    """);
            assertViewRows("price_1d", FOUR_DAYS);
            assertViewValid("price_1h");
            assertViewValid("price_1d");
            assertViewCaughtUp("price_1h");
            assertViewCaughtUp("price_1d");

            execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-01-01T00:00' TO '2024-01-01T23:59'");
            drainParentAndChild();
            final String repaired = """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t11.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """;
            assertViewRows("price_1h", repaired);
            assertQuery("SELECT name, readOnly, isParquet, isRemotelyServed FROM table_partitions('price_1h') WHERE name = '2024-01-01'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            name\treadOnly\tisParquet\tisRemotelyServed
                            2024-01-01\tfalse\tfalse\tfalse
                            """);
            assertViewRows("price_1d", repaired);
            assertSqlEquals("price_1d ORDER BY ts, sym", "(SELECT ts, sym, max(price) AS price FROM price_1h SAMPLE BY 1d) ORDER BY ts, sym");
            assertViewValid("price_1h");
            assertViewValid("price_1d");
        });
    }

    @Test
    public void testDroppedPartitionCutoffPastUpperBoundOpensNoViewReader() throws Exception {
        // When the drop policy's reader-less upper bound is at or below the first bucket of a refresh, the refresh
        // skips opening the view's reader and leaves no idle reader in the pool. When no reader-less bound is
        // available (Long.MAX_VALUE), the refresh opens the reader and checks the exact cutoff.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, price DOUBLE, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW hourly AS (SELECT ts, sum(price) AS sum_p FROM base SAMPLE BY 1h) PARTITION BY DAY");
            execute("""
                    INSERT INTO base VALUES
                    ('a', 10.0, '2024-01-01T08:00:00'),
                    ('a', 20.0, '2024-01-02T08:00:00'),
                    ('a', 5.0,  '2024-01-03T00:00:00'),
                    ('a', 6.0,  '2024-01-04T00:00:00')
                    """);
            drainWalQueue();
            runRefreshJob(1);
            drainWalQueue();
            engine.releaseAllReaders();

            droppedPartitionCutoffView = "hourly";
            droppedPartitionCutoff = ts("2024-01-03T00:00:00");

            // Live rows at or after the upper bound open no view reader and leave no idle reader in the pool.
            execute("""
                    INSERT INTO base VALUES
                    ('a', 1.0, '2024-01-03T00:10:00'),
                    ('a', 2.0, '2024-01-04T01:00:00'),
                    ('a', 7.0, '2024-01-05T00:00:00')
                    """);
            drainWalQueue();
            runRefreshJob(0);
            drainWalQueue();
            assertQuery("SELECT count() FROM reader_pool() WHERE table_name = 'hourly'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n0\n");

            // Without a reader-less bound (Long.MAX_VALUE, e.g. wall-clock TTL disabled), the refresh opens the
            // view reader once, skips clipping when the exact cutoff is at or below the refresh start, leaves rows
            // intact when all partitions below the cutoff still exist, and clips dropped partitions below the cutoff.
            droppedPartitionCutoffUpperBound = Long.MAX_VALUE;
            execute("INSERT INTO base VALUES ('a', 3.0, '2024-01-05T00:30:00')");
            drainWalQueue();
            runRefreshJob(1);
            drainWalQueue();

            execute("INSERT INTO base VALUES ('a', 1.5, '2024-01-01T08:30:00')");
            drainWalQueue();
            runRefreshJob(1);
            drainWalQueue();

            execute("ALTER MATERIALIZED VIEW hourly DROP PARTITION LIST '2024-01-02'");
            drainWalQueue();
            execute("""
                    INSERT INTO base VALUES
                    ('a', 99.0, '2024-01-02T12:00:00'),
                    ('a', 4.0,  '2024-01-05T01:00:00')
                    """);
            drainWalQueue();
            runRefreshJob(1);
            drainWalQueue();

            assertQuery("SELECT name FROM table_partitions('hourly')")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            name
                            2024-01-01
                            2024-01-03
                            2024-01-04
                            2024-01-05
                            """);
            final String tsSuffix = timestampType == TestTimestampType.NANO ? "000Z" : "Z";
            assertQuery("SELECT ts, sum_p FROM hourly ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tsum_p
                            2024-01-01T08:00:00.000000%s\t11.5
                            2024-01-03T00:00:00.000000%s\t6.0
                            2024-01-04T00:00:00.000000%s\t6.0
                            2024-01-04T01:00:00.000000%s\t2.0
                            2024-01-05T00:00:00.000000%s\t10.0
                            2024-01-05T01:00:00.000000%s\t4.0
                            """.formatted(tsSuffix, tsSuffix, tsSuffix, tsSuffix, tsSuffix, tsSuffix));
            assertViewValid("hourly");
            assertViewCaughtUp("hourly");
        });
    }

    @Test
    public void testDroppedPartitionCutoffSkipsGapBeforeExistingExpiredPartition() throws Exception {
        // When a dropped partition (2024-01-01) sits before an existing expired partition (2024-01-02) below the
        // cutoff (2024-01-03), incremental refresh skips the missing 2024-01-01 gap while updating 2024-01-02.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, price DOUBLE, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW hourly AS (SELECT ts, sum(price) AS sum_p FROM base SAMPLE BY 1h) PARTITION BY DAY");
            execute("CREATE MATERIALIZED VIEW daily WITH BASE hourly AS (SELECT ts, sum(sum_p) AS sum_p FROM hourly SAMPLE BY 1d) PARTITION BY DAY");
            execute("""
                    INSERT INTO base VALUES
                    ('a', 100.0, '2024-01-01T08:00:00'),
                    ('a', 90.0,  '2024-01-01T12:00:00'),
                    ('a', 10.0,  '2024-01-02T08:00:00'),
                    ('a', 20.0,  '2024-01-02T12:00:00'),
                    ('a', 5.0,   '2024-01-03T00:00:00'),
                    ('a', 6.0,   '2024-01-04T00:00:00')
                    """);
            drainWalAndMatViewQueues();
            drainWalAndMatViewQueues();

            // Drop 2024-01-01 (leaving a leading gap before existing 2024-01-02) and keep cutoff at 2024-01-03.
            execute("ALTER MATERIALIZED VIEW hourly DROP PARTITION LIST '2024-01-01'");
            drainWalQueue();
            droppedPartitionCutoffView = "hourly";
            droppedPartitionCutoff = ts("2024-01-03T00:00:00");

            execute("""
                    INSERT INTO base VALUES
                    ('a', 99.0, '2024-01-01T23:50:00'),
                    ('a', 1.0,  '2024-01-02T12:30:00')
                    """);
            drainWalAndMatViewQueues();
            drainWalAndMatViewQueues();

            assertQuery("SELECT name FROM table_partitions('hourly')")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            name
                            2024-01-02
                            2024-01-03
                            2024-01-04
                            """);
            final String tsSuffix = timestampType == TestTimestampType.NANO ? "000Z" : "Z";
            assertQuery("daily")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tsum_p
                            2024-01-01T00:00:00.000000%s\t190.0
                            2024-01-02T00:00:00.000000%s\t31.0
                            2024-01-03T00:00:00.000000%s\t5.0
                            2024-01-04T00:00:00.000000%s\t6.0
                            """.formatted(tsSuffix, tsSuffix, tsSuffix, tsSuffix));
            assertViewValid("hourly");
            assertViewCaughtUp("hourly");
            assertViewValid("daily");
            assertViewCaughtUp("daily");
        });
    }

    @Test
    public void testDroppedPartitionCutoffSkipsMissingPartitionsOnIncrementalRefresh() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, price DOUBLE, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW hourly AS (SELECT ts, sum(price) AS sum_p FROM base SAMPLE BY 1h) PARTITION BY DAY");
            execute("CREATE MATERIALIZED VIEW daily WITH BASE hourly AS (SELECT ts, sum(sum_p) AS sum_p FROM hourly SAMPLE BY 1d) PARTITION BY DAY");
            execute("""
                    INSERT INTO base VALUES
                    ('a', 100.0, '2024-01-01T08:00:00'),
                    ('a', 90.0,  '2024-01-01T12:00:00'),
                    ('a', 10.0,  '2024-01-02T08:00:00'),
                    ('a', 20.0,  '2024-01-02T12:00:00'),
                    ('a', 5.0,   '2024-01-03T00:00:00'),
                    ('a', 6.0,   '2024-01-04T00:00:00')
                    """);
            drainWalAndMatViewQueues();
            drainWalAndMatViewQueues();

            // Drop 2024-01-02 (leaving 2024-01-01 existing and 2024-01-02 missing) and set cutoff at 2024-01-03.
            execute("ALTER MATERIALIZED VIEW hourly DROP PARTITION LIST '2024-01-02'");
            drainWalQueue();
            droppedPartitionCutoffView = "hourly";
            droppedPartitionCutoff = ts("2024-01-03T00:00:00");

            // Late row for existing 2024-01-01 and live rows from the cutoff on (2024-01-03..05) update hourly
            // and daily; late row for missing 2024-01-02 is skipped so daily keeps its original 2024-01-02 total (30.0).
            execute("""
                    INSERT INTO base VALUES
                    ('a', 1.0,  '2024-01-01T12:30:00'),
                    ('a', 99.0, '2024-01-02T23:50:00'),
                    ('a', 1.0,  '2024-01-03T00:10:00'),
                    ('a', 2.0,  '2024-01-04T01:00:00'),
                    ('a', 7.0,  '2024-01-05T00:00:00')
                    """);
            drainWalAndMatViewQueues();
            drainWalAndMatViewQueues();

            assertQuery("SELECT name FROM table_partitions('hourly')")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            name
                            2024-01-01
                            2024-01-03
                            2024-01-04
                            2024-01-05
                            """);
            final String tsSuffix = timestampType == TestTimestampType.NANO ? "000Z" : "Z";
            assertQuery("daily")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tsum_p
                            2024-01-01T00:00:00.000000%s\t191.0
                            2024-01-02T00:00:00.000000%s\t30.0
                            2024-01-03T00:00:00.000000%s\t6.0
                            2024-01-04T00:00:00.000000%s\t8.0
                            2024-01-05T00:00:00.000000%s\t7.0
                            """.formatted(tsSuffix, tsSuffix, tsSuffix, tsSuffix, tsSuffix));

            // A commit whose rows all fall inside the dropped partition clips to empty and still advances the view.
            execute("INSERT INTO base VALUES ('a', 50.0, '2024-01-02T10:00:00')");
            drainWalAndMatViewQueues();
            drainWalAndMatViewQueues();
            assertQuery("SELECT name FROM table_partitions('hourly')")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            name
                            2024-01-01
                            2024-01-03
                            2024-01-04
                            2024-01-05
                            """);
            assertViewValid("hourly");
            assertViewCaughtUp("hourly");

            // Explicit RANGE refresh still repairs the dropped day whole from base.
            execute("REFRESH MATERIALIZED VIEW hourly RANGE FROM '2024-01-02' TO '2024-01-03'");
            drainWalAndMatViewQueues();
            drainWalAndMatViewQueues();
            assertQuery("daily")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tsum_p
                            2024-01-01T00:00:00.000000%s\t191.0
                            2024-01-02T00:00:00.000000%s\t179.0
                            2024-01-03T00:00:00.000000%s\t6.0
                            2024-01-04T00:00:00.000000%s\t8.0
                            2024-01-05T00:00:00.000000%s\t7.0
                            """.formatted(tsSuffix, tsSuffix, tsSuffix, tsSuffix, tsSuffix));
        });
    }

    @Test
    public void testDroppedPartitionCutoffSkipsMissingPartitionsOnPeriodView() throws Exception {
        // Both incremental refreshes of an IMMEDIATE PERIOD view and timer refreshes of a TIMER PERIOD view
        // skip dropped partitions below the cutoff while keeping live rows from the cutoff on.
        assertMemoryLeak(() -> {
            currentMicros = parseFloorPartialTimestamp("2024-01-05T12:00:00.000000Z");
            execute("CREATE TABLE base (sym SYMBOL, price DOUBLE, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW imm_period REFRESH IMMEDIATE PERIOD (LENGTH 1d) AS (SELECT ts, sum(price) AS sum_p FROM base SAMPLE BY 1h) PARTITION BY DAY");
            execute("""
                    INSERT INTO base VALUES
                    ('a', 100.0, '2024-01-01T08:00:00'),
                    ('a', 10.0,  '2024-01-02T08:00:00'),
                    ('a', 5.0,   '2024-01-03T00:00:00'),
                    ('a', 6.0,   '2024-01-04T00:00:00')
                    """);
            drainWalAndMatViewQueues();

            execute("ALTER MATERIALIZED VIEW imm_period DROP PARTITION LIST '2024-01-02'");
            drainWalQueue();
            droppedPartitionCutoffView = "imm_period";
            droppedPartitionCutoff = ts("2024-01-03T00:00:00");

            execute("""
                    INSERT INTO base VALUES
                    ('a', 99.0, '2024-01-02T12:00:00'),
                    ('a', 1.0,  '2024-01-03T00:10:00')
                    """);
            drainWalAndMatViewQueues();

            assertQuery("SELECT name FROM table_partitions('imm_period')")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            name
                            2024-01-01
                            2024-01-03
                            2024-01-04
                            """);
            final String tsSuffix = timestampType == TestTimestampType.NANO ? "000Z" : "Z";
            assertQuery("imm_period")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tsum_p
                            2024-01-01T08:00:00.000000%s\t100.0
                            2024-01-03T00:00:00.000000%s\t6.0
                            2024-01-04T00:00:00.000000%s\t6.0
                            """.formatted(tsSuffix, tsSuffix, tsSuffix));
            assertViewValid("imm_period");
            assertViewCaughtUp("imm_period");

            // Timer refresh of a PERIOD (LENGTH 1d) view spanning days on both sides of the cutoff skips the
            // missing day below the cutoff and materializes the day from the cutoff on.
            currentMicros = parseFloorPartialTimestamp("2024-01-02T12:00:00.000000Z");
            execute("CREATE MATERIALIZED VIEW timer_period REFRESH EVERY 1h PERIOD (LENGTH 1d) AS (SELECT ts, sum(price) AS sum_p FROM base SAMPLE BY 1h) PARTITION BY DAY");
            final TableToken timerViewToken = engine.verifyTableName("timer_period");
            engine.getMatViewStateStore().enqueueIncrementalRefresh(timerViewToken);
            drainWalAndMatViewQueues();
            Assert.assertEquals(ts("2024-01-02T00:00:00"), getViewState(timerViewToken).getLastPeriodHi());

            droppedPartitionCutoffView = "timer_period";
            droppedPartitionCutoff = ts("2024-01-03T00:00:00");
            currentMicros = parseFloorPartialTimestamp("2024-01-04T12:00:00.000000Z");
            engine.getMatViewStateStore().enqueueRangeRefresh(timerViewToken, Numbers.LONG_NULL, ts("2024-01-04T00:00:00") - 1);
            drainWalAndMatViewQueues();

            Assert.assertEquals(ts("2024-01-04T00:00:00"), getViewState(timerViewToken).getLastPeriodHi());
            assertQuery("SELECT name FROM table_partitions('timer_period')")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            name
                            2024-01-01
                            2024-01-03
                            """);
            assertQuery("timer_period")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tsum_p
                            2024-01-01T08:00:00.000000%s\t100.0
                            2024-01-03T00:00:00.000000%s\t6.0
                            """.formatted(tsSuffix, tsSuffix));
            assertViewValid("timer_period");
        });
    }

    @Test
    public void testFailedParentTruncateBeforeTxnCommitKeepsChildDroppedDays() throws Exception {
        // When a parent view's TRUNCATE fails before committing to _txn (suspending the parent WAL), WAL apply must
        // revert the speculative seqTxn so the sequencer does not advance past the uncommitted TRUNCATE. A child's
        // cache update while the parent is suspended then stays before the TRUNCATE, and after RESUME WAL applies the
        // TRUNCATE, the child applies the cut and keeps rows of base days dropped before the parent's FULL.
        final AtomicBoolean isFailingParentTruncate = new AtomicBoolean();
        final StringSink parentDirPrefix = new StringSink();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (isFailingParentTruncate.get()
                        && parentDirPrefix.length() > 0
                        && Utf8s.containsAscii(name, parentDirPrefix)
                        && Utf8s.endsWithAscii(name, "ts.d")) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            createBase();
            execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY MONTH");
            execute("CREATE MATERIALIZED VIEW price_1d REFRESH MANUAL AS (SELECT ts, sym, max(price) AS price FROM price_1h SAMPLE BY 1d) PARTITION BY DAY");
            execute("""
                    INSERT INTO base VALUES
                        ('z', 0.5, '2023-12-31T00:10:00.000000Z'),
                        ('a', 1.0, '2024-01-01T00:10:00.000000Z'),
                        ('b', 2.0, '2024-01-02T00:10:00.000000Z'),
                        ('c', 3.0, '2024-01-03T00:10:00.000000Z'),
                        ('d', 4.0, '2024-01-04T00:10:00.000000Z')
                    """);
            drainParentAndChild();
            execute("REFRESH MATERIALIZED VIEW price_1d INCREMENTAL");
            drainParentAndChild();

            // Seal 2023-12 so removeWritablePartitions() drops writable 2024-01 and reads 2023-12/ts.d for maxTimestamp
            // before committing _txn. Also leave a pending change in dropped day 2024-01-01 for the child.
            seal("price_1h", "2023-12", ts("2023-12-01T00:00:00"));
            execute("INSERT INTO base VALUES ('a', 10.0, '2024-01-01T00:20:00.000000Z')");
            drainParentAndChild();

            // Base drops its oldest partitions (2023-12-31..2024-01-03); drain any incremental notification on parent
            // before FULL runs so FULL's TRUNCATE is the very next transaction (parentAppliedBeforeFull + 1).
            execute("ALTER TABLE base DROP PARTITION LIST '2023-12-31', '2024-01-01', '2024-01-02', '2024-01-03'");
            drainParentAndChild();
            final TableToken parentToken = engine.verifyTableName("price_1h");
            final long parentAppliedBeforeFull = engine.getTableSequencerAPI().getTxnTracker(parentToken).getWriterTxn();
            parentDirPrefix.put(parentToken.getDirName()).put(Files.SEPARATOR).put("2023-12");

            // Fail parent's TRUNCATE apply before _txn commits.
            isFailingParentTruncate.set(true);
            try {
                execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                drainMatViewQueue(engine);
                drainWalQueue();
            } finally {
                isFailingParentTruncate.set(false);
            }

            // Parent WAL must be suspended and its sequencer writerTxn must NOT have advanced past the failed TRUNCATE.
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(parentToken));
            Assert.assertEquals(parentAppliedBeforeFull, engine.getTableSequencerAPI().getTxnTracker(parentToken).getWriterTxn());

            // Child's cache update runs while parent is suspended (simulating the 15s timer).
            updateRefreshIntervals("price_1d");

            // Resume parent WAL and drain; then refresh child incrementally.
            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainParentAndChild();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(parentToken));

            execute("REFRESH MATERIALIZED VIEW price_1d INCREMENTAL");
            drainParentAndChild();

            assertViewRows("price_1d", """
                    ts\tsym\tprice
                    2023-12-31T00:00:00.000000Z\tz\t0.5
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """);
            assertViewValid("price_1d");
            assertViewCaughtUp("price_1d");
        });
    }

    @Test
    public void testFailedSealKeepsBackfillsLooking() throws Exception {
        assertFailedSealKeepsBackfillsLooking(false);
    }

    @Test
    public void testFailedSealKeepsRefreshesLooking() throws Exception {
        assertFailedSealKeepsRefreshesLooking(false);
    }

    @Test
    public void testFailedSealKeepsRefreshesOfViewWithUpsertKeysLooking() throws Exception {
        assertFailedSealKeepsRefreshesLooking(true);
    }

    @Test
    public void testFailedSealSkippedByResumeWalEndsBackfillLooks() throws Exception {
        assertFailedSealKeepsBackfillsLooking(true);
    }

    @Test
    public void testFailedSealSkippedByResumeWalEndsLooking() throws Exception {
        // As testFailedSealKeepsRefreshesLooking(), but RESUME WAL FROM TXN skips the seal, so the day stays writable
        // and the view follows the late rows. The next refresh looks at a view that is past the seal and has no
        // read-only partition, and the one after it needs no reader of the view.
        assertMemoryLeak(() -> {
            final long sealSeqTxn = createViewWithFailedSeal(false);
            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL FROM TXN " + (sealSeqTxn + 1));
            drainWalQueue();
            assertWalApplied("price_1h");
            assertViewRows("price_1h", fourDays(30, 30));
            assertRefreshWritesBothDays(40, 1);
            assertRefreshWritesBothDays(50, 0);
            assertViewRows("price_1h", fourDays(50, 50));
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testFailedTruncateAfterTxnCommitKeepsCommittedSeqTxn() throws Exception {
        // When TRUNCATE fails AFTER _txn has already committed seqTxn (e.g. a post-commit msync failure under
        // CommitMode.SYNC), WAL apply must keep writer.getSeqTxn() at seqTxn so the sequencer matches _txn on disk
        // and RESUME WAL proceeds cleanly on the next transaction.
        final AtomicBoolean isFailingTxnSync = new AtomicBoolean();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public void msync(long addr, long len, boolean async) {
                super.msync(addr, len, async);
                if (isFailingTxnSync.compareAndSet(true, false)) {
                    throw CairoException.critical(0).put("injected msync failure after txn commit");
                }
            }
        };
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE t (ts " + timestampType.getTypeName() + ", v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("t");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 1)");
            drainWalQueue();

            final long truncateSeqTxn;
            try (WalWriter w = engine.getWalWriter(token)) {
                w.truncateSoft();
                truncateSeqTxn = w.getLastSeqTxn();
            }
            isFailingTxnSync.set(true);
            drainWalQueue();

            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(token));
            // _txn already committed truncateSeqTxn before msync failed, so writerTxn must stay at truncateSeqTxn.
            Assert.assertEquals(truncateSeqTxn, engine.getTableSequencerAPI().getTxnTracker(token).getWriterTxn());

            execute("INSERT INTO t VALUES ('2024-01-02T00:00:00.000000Z', 2)");
            execute("ALTER TABLE t RESUME WAL");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertQuery("SELECT ts, v FROM t").timestamp("ts").noLeakCheck().expectSize().returns(replaceTs("""
                    ts\tv
                    2024-01-02T00:00:00.000000Z\t2
                    """));
        });
    }

    @Test
    public void testFullRefreshClearsPendingViewWalRowsWhileKeepingSealedPartition() throws Exception {
        // An incremental refresh writes 2024-01-05 into the view's WAL, and before the view's WAL applies, the base
        // drops 2024-01-05 and a FULL refresh runs. Because FULL truncates the view, the truncate applies after the
        // pending refresh commit, clears every writable partition (2024-01-05 included) and keeps the sealed
        // 2024-01-01, and the rebuild populates the writable partitions from the base alone.
        assertMemoryLeak(() -> {
            createBaseAndView();
            seal("price_1h", "2024-01-01");
            execute("INSERT INTO base VALUES ('e', 5.0, '2024-01-05T00:10:00.000000Z')");
            applyBaseWal();
            drainMatViewQueue(engine);
            // the view's WAL now holds the unapplied commit of 2024-01-05
            execute("ALTER TABLE base DROP PARTITION LIST '2024-01-05'");
            applyBaseWal();
            assertAppliedTruncates("price_1h", 1, 0, () -> {
                execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                drainWalAndMatViewQueues();
            });
            assertViewRows("price_1h", FOUR_DAYS);
            assertPartitions("price_1h", """
                    name\treadOnly
                    2024-01-01\ttrue
                    2024-01-02\tfalse
                    2024-01-03\tfalse
                    2024-01-04\tfalse
                    """);
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testFullRefreshKeepingSealedPartitionCatchesUpWithBase() throws Exception {
        // The MANUAL view has not taken the base's last two rows: one lies on the day before the view's first day, the
        // other on the day after its last day. The view's 2024-01-02 is sealed; a full refresh truncates the writable
        // partitions while keeping 2024-01-02, and rebuilds the writable days across the base's full range.
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH MANUAL");
            drainWalAndMatViewQueues();
            seal("price_1h", "2024-01-02");
            execute("INSERT INTO base VALUES ('z', 0.5, '2023-12-31T00:10:00.000000Z'), ('e', 5.0, '2024-01-05T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertViewRows("price_1h", FOUR_DAYS);
            assertAppliedTruncates("price_1h", 1, 0, () -> {
                execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                drainWalAndMatViewQueues();
            });
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2023-12-31T00:00:00.000000Z\tz\t0.5
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    2024-01-05T00:00:00.000000Z\te\t5.0
                    """);
            assertPartitions("price_1h", """
                    name\treadOnly
                    2023-12-31\tfalse
                    2024-01-01\tfalse
                    2024-01-02\ttrue
                    2024-01-03\tfalse
                    2024-01-04\tfalse
                    2024-01-05\tfalse
                    """);
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testFullRefreshKeepingSealedPartitionKeepsRowsOlderThanLimit() throws Exception {
        // Because REFRESH LIMIT is set, a full refresh does not truncate the view and preserves the frozen zone: it
        // keeps the rows older than the limit, including the dropped 2024-01-01, the sealed 2024-01-02 and the
        // backfilled row on 2024-01-03. The dropped 2024-01-08 lies within the managed zone and the base's range, so
        // the refresh removes its row.
        assertMemoryLeak(() -> {
            createBackfillableView();
            execute("INSERT INTO base VALUES ('h', 8.0, '2024-01-08T00:10:00.000000Z')");
            execute("INSERT INTO price_1h VALUES ('" + tsLiteral("2024-01-03T05:00:00") + "', 'x', 10.0)");
            drainWalAndMatViewQueues();
            seal("price_1h", "2024-01-02");
            execute("ALTER TABLE base DROP PARTITION LIST '2024-01-01', '2024-01-08'");
            drainWalAndMatViewQueues();
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-03T05:00:00.000000Z\tx\t10.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    2024-01-08T00:00:00.000000Z\th\t8.0
                    2024-01-09T00:00:00.000000Z\ti\t9.0
                    """);
            assertAppliedTruncates("price_1h", 0, 0, () -> {
                execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                drainWalAndMatViewQueues();
            });
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-03T05:00:00.000000Z\tx\t10.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    2024-01-09T00:00:00.000000Z\ti\t9.0
                    """);
            assertPartitions("price_1h", """
                    name\treadOnly
                    2024-01-01\tfalse
                    2024-01-02\ttrue
                    2024-01-03\tfalse
                    2024-01-04\tfalse
                    2024-01-09\tfalse
                    """);
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testFullRefreshKeepsSealedLastPartition() throws Exception {
        // The view's last partition is its only read-only one. A full refresh truncates the writable partitions while
        // keeping the sealed last one: of the two days that the base dropped, it keeps the sealed one and drops the
        // other.
        assertMemoryLeak(() -> {
            createBaseAndView();
            seal("price_1h", "2024-01-04");
            execute("ALTER TABLE base DROP PARTITION LIST '2024-01-03', '2024-01-04'");
            drainWalAndMatViewQueues();
            assertViewRows("price_1h", FOUR_DAYS);
            assertAppliedTruncates("price_1h", 1, 0, () -> {
                execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                drainWalAndMatViewQueues();
            });
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """);
            assertPartitions("price_1h", """
                    name\treadOnly
                    2024-01-01\tfalse
                    2024-01-02\tfalse
                    2024-01-04\ttrue
                    """);
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testFullRefreshKeepsSealedPartition() throws Exception {
        // The base drops the days 2024-01-01, 2024-01-02 and 2024-01-05, its first two and its last, and the view keeps
        // their rows. The view's 2024-01-01 is sealed. A full refresh truncates the writable partitions while keeping
        // the sealed day, and rebuilds the rest from the base, so the rows of 2024-01-02 and 2024-01-05 are gone. Once
        // a TRUNCATE has emptied the base, the next full refresh removes all writable partitions, leaving only the
        // sealed day.
        assertMemoryLeak(() -> assertFullRefreshKeepsSealedPartition(null));
    }

    @Test
    public void testFullRefreshKeepsSealedPartitionOfPeriodView() throws Exception {
        // A full refresh of a period view, whose five days are all complete periods, clears the writable partitions
        // while keeping the sealed one.
        assertMemoryLeak(() -> assertFullRefreshKeepsSealedPartition("SET REFRESH IMMEDIATE PERIOD (LENGTH 1d)"));
    }

    @Test
    public void testFullRefreshKeepsSealedPartitionWithRefreshLimit() throws Exception {
        // REFRESH LIMIT keeps a full refresh from truncating the view, whether or not it has a read-only partition.
        // Rows dropped from the base inside the base's range (2024-01-03) are removed, the sealed day (2024-01-01)
        // stays, and rows outside the base's range (2024-01-05) stay too, matching a view without a sealed partition.
        assertMemoryLeak(() -> {
            currentMicros = parseFloorPartialTimestamp("2024-01-06T00:00:00.000000Z");
            createBaseAndView();
            execute("INSERT INTO base VALUES ('e', 5.0, '2024-01-05T05:10:00.000000Z')");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 30 DAYS");
            drainWalAndMatViewQueues();
            seal("price_1h", "2024-01-01");
            execute("ALTER TABLE base DROP PARTITION LIST '2024-01-01', '2024-01-03', '2024-01-05'");
            execute("INSERT INTO base VALUES ('b', 22.0, '2024-01-02T00:20:00.000000Z')");
            drainWalAndMatViewQueues();

            assertAppliedTruncates("price_1h", 0, 0, () -> {
                execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                drainWalAndMatViewQueues();
            });
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t22.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    2024-01-05T05:00:00.000000Z\te\t5.0
                    """);
            assertPartitions("price_1h", """
                    name\treadOnly
                    2024-01-01\ttrue
                    2024-01-02\tfalse
                    2024-01-04\tfalse
                    2024-01-05\tfalse
                    """);
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testFullRefreshKeepsSealedPartitionWithWallClockRefreshLimit() throws Exception {
        // cairo.mat.view.refresh.limit.wall.clock.enabled makes a full refresh of a view with REFRESH LIMIT truncate
        // the view; the truncate clears the writable partitions and keeps the read-only one.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED, "true");
        assertMemoryLeak(() -> assertFullRefreshKeepsSealedPartition("SET REFRESH LIMIT 30 DAYS"));
    }

    @Test
    public void testFullRefreshOfEmptyView() throws Exception {
        // A full refresh of an empty view sequences a TRUNCATE (a no-op at apply on an empty view), writes no rows,
        // stays valid, and takes later inserts.
        assertMemoryLeak(() -> {
            createBase();
            execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalAndMatViewQueues();
            final long viewTxns = walTxnCount("price_1h");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            // the truncate, the reset state event, and the refresh position event
            assertViewTxns("price_1h", viewTxns, """
                    minTimestamp\tmaxTimestamp\trowCount
                    \t\tnull
                    \t\tnull
                    \t\tnull
                    """);
            assertViewRows("price_1h", "ts\tsym\tprice\n");
            assertViewValid("price_1h");

            insertFourDays("base");
            drainWalAndMatViewQueues();
            assertViewRows("price_1h", FOUR_DAYS);
        });
    }

    @Test
    public void testFullRefreshOfPeriodViewClearsOpenPeriodWhileKeepingSealedPartition() throws Exception {
        // A view switched to PERIOD already holds rows in the open period 2024-01-04, while 2024-01-01 is sealed.
        // A FULL refresh before 2024-01-04 ends truncates the writable partitions (clearing the stale open-period
        // rows of 2024-01-04), keeps the sealed 2024-01-01, and rebuilds the complete periods 2024-01-02 and
        // 2024-01-03 from the base.
        assertMemoryLeak(() -> {
            currentMicros = parseFloorPartialTimestamp("2024-01-04T12:00:00.000000Z");
            createBaseAndView();
            seal("price_1h", "2024-01-01");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH IMMEDIATE PERIOD (LENGTH 1d)");
            drainWalAndMatViewQueues();
            execute("INSERT INTO base VALUES ('c', 33.0, '2024-01-03T00:20:00.000000Z')");
            execute("ALTER TABLE base DROP PARTITION LIST '2024-01-04'");
            drainWalAndMatViewQueues();
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t33.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """);

            assertAppliedTruncates("price_1h", 1, 0, () -> {
                execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                drainWalAndMatViewQueues();
            });
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t33.0
                    """);
            assertPartitions("price_1h", """
                    name\treadOnly
                    2024-01-01\ttrue
                    2024-01-02\tfalse
                    2024-01-03\tfalse
                    """);
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testFullRefreshOfViewWithoutSealedPartitionTruncates() throws Exception {
        // Without read-only partitions, a full refresh removes all partitions and rebuilds from the base, so the view
        // loses the rows of the days its base dropped.
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("ALTER TABLE base DROP PARTITION LIST '2024-01-01'");
            drainWalAndMatViewQueues();
            assertViewRows("price_1h", FOUR_DAYS);
            assertAppliedTruncates("price_1h", 0, 1, () -> {
                execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                drainWalAndMatViewQueues();
            });
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """);
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testFullRefreshTruncateFailureKeepsViewUntilResume() throws Exception {
        // The truncate of testFullRefreshTruncateKeepsUnappliedSealOfFirstPartition() fails when it reads the sealed
        // day's timestamps, which it needs once it removes the last partition. The WAL apply suspends the view's WAL,
        // and the view keeps its rows and the sealed day. RESUME WAL applies the truncate again, and the refresh's
        // commits after it.
        final AtomicBoolean isFailureArmed = new AtomicBoolean();
        final StringSink sealedTimestampFile = new StringSink();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (sealedTimestampFile.length() > 0 && Utf8s.containsAscii(name, sealedTimestampFile)
                        && Utf8s.endsWithAscii(name, Files.SEPARATOR + "ts.d") && isFailureArmed.compareAndSet(true, false)) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            createBaseAndView();
            sealedTimestampFile.put(engine.verifyTableName("price_1h").getDirName()).put(Files.SEPARATOR).put("2024-01-01");
            execute("ALTER TABLE base DROP PARTITION LIST '2024-01-01', '2024-01-03'");
            drainWalAndMatViewQueues();
            appendSeal("price_1h", "2024-01-01");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            isFailureArmed.set(true);
            drainWalQueue();
            Assert.assertFalse(isFailureArmed.get());
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("price_1h")));
            try (
                    RecordCursorFactory factory = select("SELECT errorMessage FROM wal_tables() WHERE name = 'price_1h'");
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertTrue(cursor.hasNext());
                // the partition directory carries a version suffix
                final CharSequence errorMessage = cursor.getRecord().getStrA(0);
                TestUtils.assertContains(errorMessage, sealedTimestampFile);
                TestUtils.assertContains(errorMessage, Files.SEPARATOR + "ts.d");
            }
            assertViewRows("price_1h", FOUR_DAYS);
            assertPartitions("price_1h", """
                    name\treadOnly
                    2024-01-01\ttrue
                    2024-01-02\tfalse
                    2024-01-03\tfalse
                    2024-01-04\tfalse
                    """);

            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainWalAndMatViewQueues();
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """);
            assertPartitions("price_1h", """
                    name\treadOnly
                    2024-01-01\ttrue
                    2024-01-02\tfalse
                    2024-01-04\tfalse
                    """);
            assertWalApplied("price_1h");
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testFullRefreshTruncateKeepsSplitPartitionWithSealedFirstPart() throws Exception {
        assertTruncateKeepsSplitPartitionWithSealedPart(true);
    }

    @Test
    public void testFullRefreshTruncateKeepsSplitPartitionWithSealedLastPart() throws Exception {
        assertTruncateKeepsSplitPartitionWithSealedPart(false);
    }

    @Test
    public void testFullRefreshTruncateKeepsUnappliedSealOfFirstPartition() throws Exception {
        assertMemoryLeak(() -> assertTruncateKeepsUnappliedSealOfFirstPartition(false));
    }

    @Test
    public void testFullRefreshTruncateKeepsUnappliedSealOfParquetFirstPartition() throws Exception {
        assertMemoryLeak(() -> assertTruncateKeepsUnappliedSealOfFirstPartition(true));
    }

    @Test
    public void testFullRefreshTruncateKeepsUnappliedSealsOfMiddleAndLastPartitions() throws Exception {
        // As testFullRefreshTruncateKeepsUnappliedSealOfFirstPartition(), with the seals of 2024-01-02 and 2024-01-04,
        // the last partition, and a base that no longer holds 2024-01-01 and 2024-01-03. The truncate keeps the sealed
        // days and removes the others, and the refresh writes nothing that applies. A later base row of 2024-01-03
        // brings its partition back between the sealed ones, and one of 2024-01-05 adds a partition after them.
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("ALTER TABLE base DROP PARTITION LIST '2024-01-01', '2024-01-03'");
            drainWalAndMatViewQueues();
            appendSeal("price_1h", "2024-01-02");
            appendSeal("price_1h", "2024-01-04");
            assertAppliedTruncates("price_1h", 1, 0, () -> {
                execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                drainMatViewQueue(engine);
                drainWalQueue();
            });
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """);
            assertPartitions("price_1h", """
                    name\treadOnly
                    2024-01-02\ttrue
                    2024-01-04\ttrue
                    """);
            assertMinMaxTimestamps("price_1h", "2024-01-02T00:00:00", "2024-01-04T00:00:00");
            assertWalApplied("price_1h");
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");

            execute("INSERT INTO base VALUES ('c', 33.0, '2024-01-03T00:20:00.000000Z'), ('e', 5.0, '2024-01-05T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t33.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    2024-01-05T00:00:00.000000Z\te\t5.0
                    """);
            assertPartitions("price_1h", """
                    name\treadOnly
                    2024-01-02\ttrue
                    2024-01-03\tfalse
                    2024-01-04\ttrue
                    2024-01-05\tfalse
                    """);
            assertWalApplied("price_1h");
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testFullRefreshTruncateOfFullySealedViewRemovesNothing() throws Exception {
        // All four days of the view are sealed by seals that have not applied when a full refresh truncates the view.
        // The truncate keeps all of them and commits nothing, and the view's WAL moves past it.
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("ALTER TABLE base DROP PARTITION LIST '2024-01-02'");
            drainWalAndMatViewQueues();
            for (String day : new String[]{"2024-01-01", "2024-01-02", "2024-01-03", "2024-01-04"}) {
                appendSeal("price_1h", day);
            }
            assertAppliedTruncates("price_1h", 1, 0, () -> {
                execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                drainMatViewQueue(engine);
                drainWalQueue();
            });
            assertViewRows("price_1h", FOUR_DAYS);
            assertPartitions("price_1h", """
                    name\treadOnly
                    2024-01-01\ttrue
                    2024-01-02\ttrue
                    2024-01-03\ttrue
                    2024-01-04\ttrue
                    """);
            assertMinMaxTimestamps("price_1h", "2024-01-01T00:00:00", "2024-01-04T00:00:00");
            assertWalApplied("price_1h");
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testFullRefreshWithBusyViewReaderCompletes() throws Exception {
        // A full refresh does not depend on the view's reader pool, which queries over the view can exhaust. Of a view
        // that its first build found without a read-only partition, it needs no reader of the view, truncates and
        // rebuilds, see testRefreshLooksAgainAfterBusyViewReader() for one that asks for a reader and meets a busy one.
        // Of a view with a read-only partition, it meets the busy reader and still truncates the writable partitions
        // while keeping the sealed day, rebuilds the rest and lets WAL apply skip the sealed day.
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("ALTER TABLE base DROP PARTITION LIST '2024-01-01'");
            drainWalAndMatViewQueues();
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            failViewReaders();
            drainMatViewQueue(engine);
            viewReaderFailure.set(null);
            drainWalQueue();
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """);
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");

            seal("price_1h", "2024-01-03");
            execute("ALTER TABLE base DROP PARTITION LIST '2024-01-02'");
            execute("INSERT INTO base VALUES ('c', 33.0, '2024-01-03T00:20:00.000000Z'), ('d', 44.0, '2024-01-04T00:20:00.000000Z')");
            // the full refresh covers the late rows too
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            failViewReaders();
            assertAppliedTruncates("price_1h", 1, 0, () -> {
                drainMatViewQueue(engine);
                viewReaderFailure.set(null);
                drainWalQueue();
            });
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-04T00:00:00.000000Z\td\t44.0
                    """);
            assertPartitions("price_1h", """
                    name\treadOnly
                    2024-01-03\ttrue
                    2024-01-04\tfalse
                    """);
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testFullRefreshWithRefreshLimitAndWithoutSealedPartitionKeepsRowsOutsideBase() throws Exception {
        // Without a read-only partition, a full refresh of a view with REFRESH LIMIT neither truncates the view nor
        // recomputes its rows outside the base table's range: the view keeps the row of the day its base dropped.
        assertMemoryLeak(() -> {
            currentMicros = parseFloorPartialTimestamp("2024-01-05T00:00:00.000000Z");
            createBaseAndView();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 30 DAYS");
            execute("ALTER TABLE base DROP PARTITION LIST '2024-01-01'");
            drainWalAndMatViewQueues();
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            assertViewRows("price_1h", FOUR_DAYS);
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testIndexAndSymbolCapacityChangesKeepSealedPartition() throws Exception {
        // ADD INDEX indexes every partition of the view, a sealed one included, as it does a read-only partition of a
        // table: the index describes the rows that the partition holds and changes none of them. A filter on the
        // column then finds the sealed day's row through the index, in a native and in a Parquet partition. SYMBOL
        // CAPACITY rebuilds the column's symbol table, which the sealed day's keys still resolve against. Through each
        // change the view's WAL applies, the sealed day keeps its row and its flag, and refreshes leave it out.
        assertMemoryLeak(() -> {
            createBase();
            execute("CREATE MATERIALIZED VIEW native_1h AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("CREATE MATERIALIZED VIEW parquet_1h AS (" + VIEW_SQL + ") PARTITION BY DAY FORMAT PARQUET");
            final String[] views = {"native_1h", "parquet_1h"};
            insertFourDays("base");
            drainWalAndMatViewQueues();
            final String sealedRow = """
                    ts\tsym\tprice
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    """;
            for (String view : views) {
                seal(view, "2024-01-02");
                execute("ALTER MATERIALIZED VIEW " + view + " ALTER COLUMN sym ADD INDEX");
            }
            drainWalAndMatViewQueues();
            for (String view : views) {
                assertSymbolRows(view, "b", true, sealedRow);
            }

            // the late rows of a new symbol reach the writable 2024-01-03 alone
            execute("INSERT INTO base VALUES ('e', 5.0, '2024-01-02T01:10:00.000000Z'), ('e', 6.0, '2024-01-03T01:10:00.000000Z')");
            drainWalAndMatViewQueues();
            for (String view : views) {
                assertSymbolRows(view, "e", true, """
                        ts\tsym\tprice
                        2024-01-03T01:00:00.000000Z\te\t6.0
                        """);
                execute("ALTER MATERIALIZED VIEW " + view + " ALTER COLUMN sym SYMBOL CAPACITY 1024");
            }
            drainWalAndMatViewQueues();
            execute("INSERT INTO base VALUES ('f', 7.0, '2024-01-02T02:10:00.000000Z'), ('f', 8.0, '2024-01-01T02:10:00.000000Z')");
            drainWalAndMatViewQueues();
            for (String view : views) {
                assertSymbolRows(view, "b", true, sealedRow);
                assertSymbolRows(view, "f", true, """
                        ts\tsym\tprice
                        2024-01-01T02:00:00.000000Z\tf\t8.0
                        """);
                assertSymbolColumn(view, "true\t1024");
                execute("ALTER MATERIALIZED VIEW " + view + " ALTER COLUMN sym DROP INDEX");
            }
            drainWalAndMatViewQueues();
            execute("INSERT INTO base VALUES ('g', 9.0, '2024-01-02T03:10:00.000000Z'), ('g', 10.0, '2024-01-04T03:10:00.000000Z')");
            drainWalAndMatViewQueues();
            for (String view : views) {
                assertSymbolRows(view, "b", false, sealedRow);
                assertSymbolColumn(view, "false\t1024");
                assertViewRows(view, """
                        ts\tsym\tprice
                        2024-01-01T00:00:00.000000Z\ta\t1.0
                        2024-01-01T02:00:00.000000Z\tf\t8.0
                        2024-01-02T00:00:00.000000Z\tb\t2.0
                        2024-01-03T00:00:00.000000Z\tc\t3.0
                        2024-01-03T01:00:00.000000Z\te\t6.0
                        2024-01-04T00:00:00.000000Z\td\t4.0
                        2024-01-04T03:00:00.000000Z\tg\t10.0
                        """);
                assertQuery("SELECT name, readOnly, isParquet FROM table_partitions('" + view + "') ORDER BY name")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                name\treadOnly\tisParquet
                                2024-01-01\tfalse\t%1$s
                                2024-01-02\ttrue\t%1$s
                                2024-01-03\tfalse\t%1$s
                                2024-01-04\tfalse\t%1$s
                                """.formatted(view.equals("parquet_1h")));
                assertWalApplied(view);
                assertViewValid(view);
                assertViewCaughtUp(view);
            }
        });
    }

    @Test
    public void testIncrementalRefreshAtEdgesOfSealedPartitionOfEachUnit() throws Exception {
        // For each partition unit, one late batch has a row at the first and at the last timestamp of a sealed
        // partition, and one right before and right after it. As in
        // testBackfillAtEdgesOfSealedPartitionOfEachUnit(), the unit alone tells where the partition ends. The refresh
        // writes the rows before and after the partition, with a commit for each, and leaves out the two in it.
        assertMemoryLeak(() -> {
            for (String[] sealedPartition : PARTITION_OF_EACH_UNIT) {
                final long lo = ts(sealedPartition[1]);
                final long hi = ts(sealedPartition[2]);
                createViewWithSealedPartition(sealedPartition[0], lo, null);
                final long viewTxns = walTxnCount("v");

                execute("INSERT INTO base VALUES ('x', 10.0, '" + tsLiteral(lo - 1) + "'), ('x', 20.0, '" + tsLiteral(lo)
                        + "'), ('x', 30.0, '" + tsLiteral(hi - 1) + "'), ('x', 40.0, '" + tsLiteral(hi) + "')");
                drainWalAndMatViewQueues();
                // wal_transactions() gives microseconds for TIMESTAMP_NS too
                final String lastMicroBeforeLo = LocalDateTime.parse(sealedPartition[1]).minusNanos(1_000) + "Z";
                assertViewTxns("v", viewTxns, """
                        minTimestamp\tmaxTimestamp\trowCount
                        \t\tnull
                        %1$s\t%1$s\t1
                        %2$s.000000Z\t%2$s.000000Z\t1
                        """.formatted(lastMicroBeforeLo, sealedPartition[2]));
                assertViewRows("v", """
                        sym\tprice\tts
                        a\t1.0\t2020-06-15T00:00:00.000000Z
                        x\t10.0\t%s
                        b\t2.0\t%s
                        x\t40.0\t%s
                        c\t3.0\t2029-06-15T00:00:00.000000Z
                        """.formatted(tsLiteral(lo - 1), tsLiteral(lo), tsLiteral(hi)));
                assertViewValid("v");
                assertViewCaughtUp("v");
                execute("DROP MATERIALIZED VIEW v");
                execute("DROP TABLE base");
                drainWalQueue();
            }
        });
    }

    @Test
    public void testIncrementalRefreshEndingAtEdgeOfSealedPartition() throws Exception {
        // Two late batches end exactly at an edge of the sealed 2024-01-02. The bucket that starts where the day ends
        // sits in the writable 2024-01-03, and the refresh writes it. The bucket that starts where the day starts sits
        // in the sealed day, and the refresh leaves it out.
        assertMemoryLeak(() -> {
            createBaseAndView();
            seal("price_1h", "2024-01-02");
            long viewTxns = walTxnCount("price_1h");
            execute("INSERT INTO base VALUES ('b', 22.0, '2024-01-02T00:20:00.000000Z'), ('x', 30.0, '2024-01-03T00:00:00.000000Z')");
            drainWalAndMatViewQueues();
            assertViewTxns("price_1h", viewTxns, """
                    minTimestamp\tmaxTimestamp\trowCount
                    \t\tnull
                    2024-01-03T00:00:00.000000Z\t2024-01-03T00:00:00.000000Z\t2
                    """);

            viewTxns = walTxnCount("price_1h");
            execute("INSERT INTO base VALUES ('a', 11.0, '2024-01-01T00:20:00.000000Z'), ('x', 20.0, '2024-01-02T00:00:00.000000Z')");
            drainWalAndMatViewQueues();
            assertViewTxns("price_1h", viewTxns, """
                    minTimestamp\tmaxTimestamp\trowCount
                    \t\tnull
                    2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z\t1
                    """);
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t11.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-03T00:00:00.000000Z\tx\t30.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """);
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testIncrementalRefreshOfSplitPartitionWithSealedFirstPart() throws Exception {
        assertIncrementalRefreshOfSplitPartition(true);
    }

    @Test
    public void testIncrementalRefreshOfSplitPartitionWithSealedLastPart() throws Exception {
        assertIncrementalRefreshOfSplitPartition(false);
    }

    @Test
    public void testIncrementalRefreshSkipsSealedLastPartition() throws Exception {
        // The sealed partition is the view's last one, so the clip takes its end from its partition ceiling.
        assertMemoryLeak(() -> {
            createBaseAndView();
            seal("price_1h", "2024-01-04");
            final long viewTxns = walTxnCount("price_1h");

            execute("INSERT INTO base VALUES ('c', 33.0, '2024-01-03T00:20:00.000000Z'), ('d', 44.0, '2024-01-04T00:20:00.000000Z')");
            drainWalAndMatViewQueues();
            assertViewTxns("price_1h", viewTxns, """
                    minTimestamp\tmaxTimestamp\trowCount
                    \t\tnull
                    2024-01-03T00:00:00.000000Z\t2024-01-03T00:00:00.000000Z\t1
                    """);
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t33.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """);
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testIncrementalRefreshSkipsSealedPartition() throws Exception {
        // Late base rows into 2024-01-02, whose view partition is sealed, and into 2024-01-03 arrive in one commit.
        // The refresh writes only the bucket of 2024-01-03, and the view stays valid and caught up. The refreshes of
        // late rows before and after the sealed day write their buckets as without it.
        assertMemoryLeak(() -> {
            createBaseAndView();
            seal("price_1h", "2024-01-02");
            long viewTxns = walTxnCount("price_1h");

            insertLateRowsIntoDaysTwoAndThree();
            drainWalAndMatViewQueues();
            assertViewTxns("price_1h", viewTxns, """
                    minTimestamp\tmaxTimestamp\trowCount
                    \t\tnull
                    2024-01-03T00:00:00.000000Z\t2024-01-03T00:00:00.000000Z\t1
                    """);
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t33.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """);
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");

            for (String lateRow : new String[]{"('a', 11.0, '2024-01-01T05:00:00.000000Z')", "('d', 44.0, '2024-01-04T05:00:00.000000Z')"}) {
                viewTxns = walTxnCount("price_1h");
                execute("INSERT INTO base VALUES " + lateRow);
                drainWalAndMatViewQueues();
                assertViewTxns("price_1h", viewTxns, lateRow.contains("01-01") ? """
                        minTimestamp\tmaxTimestamp\trowCount
                        \t\tnull
                        2024-01-01T05:00:00.000000Z\t2024-01-01T05:00:00.000000Z\t1
                        """ : """
                        minTimestamp\tmaxTimestamp\trowCount
                        \t\tnull
                        2024-01-04T05:00:00.000000Z\t2024-01-04T05:00:00.000000Z\t1
                        """);
            }
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-01T05:00:00.000000Z\ta\t11.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t33.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    2024-01-04T05:00:00.000000Z\td\t44.0
                    """);
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testIncrementalRefreshSkipsSeveralSealedPartitions() throws Exception {
        // The view's 2024-01-01 and 2024-01-03 are sealed, and late base rows arrive into all four days in one
        // commit. The refresh writes the buckets of 2024-01-02 and 2024-01-04, with a commit for each.
        assertMemoryLeak(() -> {
            createBaseAndView();
            seal("price_1h", "2024-01-01");
            seal("price_1h", "2024-01-03");
            final long viewTxns = walTxnCount("price_1h");

            execute("""
                    INSERT INTO base VALUES
                    ('a', 11.0, '2024-01-01T00:20:00.000000Z'),
                    ('b', 22.0, '2024-01-02T00:20:00.000000Z'),
                    ('c', 33.0, '2024-01-03T00:20:00.000000Z'),
                    ('d', 44.0, '2024-01-04T00:20:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            assertViewTxns("price_1h", viewTxns, """
                    minTimestamp\tmaxTimestamp\trowCount
                    \t\tnull
                    2024-01-02T00:00:00.000000Z\t2024-01-02T00:00:00.000000Z\t1
                    2024-01-04T00:00:00.000000Z\t2024-01-04T00:00:00.000000Z\t1
                    """);
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t22.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-04T00:00:00.000000Z\td\t44.0
                    """);
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testIncrementalRefreshWithOnlySealedRowsWritesNoRows() throws Exception {
        // Every late base row falls into the sealed day. The refresh recomputes nothing and commits only its refresh
        // position, so the view stays valid and caught up.
        assertMemoryLeak(() -> {
            createBaseAndView();
            seal("price_1h", "2024-01-02");
            final long viewTxns = walTxnCount("price_1h");

            execute("INSERT INTO base VALUES ('b', 22.0, '2024-01-02T00:20:00.000000Z'), ('b', 23.0, '2024-01-02T05:00:00.000000Z')");
            drainWalAndMatViewQueues();
            assertViewTxns("price_1h", viewTxns, """
                    minTimestamp\tmaxTimestamp\trowCount
                    \t\tnull
                    \t\tnull
                    """);
            assertViewRows("price_1h", FOUR_DAYS);
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testIncrementalRefreshWithBusyViewReaderRecomputesSealedDay() throws Exception {
        // A refresh that reaches the sealed zone, or is the first one after a seal, opens the view's reader to find the
        // read-only partitions. A busy reader neither fails nor delays it: the refresh recomputes the late rows of the
        // sealed day too, and the WAL apply of its commit skips them.
        assertMemoryLeak(() -> {
            createBaseAndView();
            seal("price_1h", "2024-01-02");
            insertLateRowsIntoDaysTwoAndThree();
            drainWalQueue();
            final long viewTxns = walTxnCount("price_1h");

            failNextViewReader(true);
            drainMatViewQueue(engine);
            Assert.assertNull("the refresh must open the view's reader", viewReaderFailure.get());
            drainWalQueue();
            assertViewTxns("price_1h", viewTxns, """
                    minTimestamp\tmaxTimestamp\trowCount
                    \t\tnull
                    2024-01-02T00:00:00.000000Z\t2024-01-03T00:00:00.000000Z\t2
                    """);
            assertViewRows("price_1h", FOUR_DAYS_WITH_LATE_DAY_THREE);
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testIncrementalRefreshWithUnappliedViewWal() throws Exception {
        // A refresh that finds earlier refresh commits unapplied in the view's WAL still leaves the sealed day out, since
        // no such commit can drop it. When it cannot read the WAL, it cannot rule out a drop: it recomputes the late
        // rows of the sealed day too, and the WAL apply of its commit skips them.
        final AtomicBoolean isEventReadFailing = new AtomicBoolean();
        final AtomicBoolean hasEventReadFailed = new AtomicBoolean();
        final TestFilesFacadeImpl ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (isEventReadFailing.get() && Utf8s.containsAscii(name, "price_1h") && Utf8s.endsWithAscii(name, WalUtils.EVENT_FILE_NAME)) {
                    hasEventReadFailed.set(true);
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            createBaseAndView();
            seal("price_1h", "2024-01-02");
            final long viewTxns = walTxnCount("price_1h");
            insertLateRowsIntoDaysTwoAndThree();
            applyBaseWal();
            drainMatViewQueue(engine);
            execute("INSERT INTO base VALUES ('b', 23.0, '2024-01-02T00:30:00.000000Z'), ('c', 34.0, '2024-01-03T00:30:00.000000Z')");
            applyBaseWal();
            drainMatViewQueue(engine);
            execute("INSERT INTO base VALUES ('b', 24.0, '2024-01-02T00:40:00.000000Z'), ('c', 35.0, '2024-01-03T00:40:00.000000Z')");
            applyBaseWal();
            isEventReadFailing.set(true);
            drainMatViewQueue(engine);
            isEventReadFailing.set(false);
            Assert.assertTrue("the refresh must read the view's WAL", hasEventReadFailed.get());
            assertViewTxns("price_1h", viewTxns, """
                    minTimestamp\tmaxTimestamp\trowCount
                    \t\tnull
                    2024-01-03T00:00:00.000000Z\t2024-01-03T00:00:00.000000Z\t1
                    \t\tnull
                    2024-01-03T00:00:00.000000Z\t2024-01-03T00:00:00.000000Z\t1
                    \t\tnull
                    2024-01-02T00:00:00.000000Z\t2024-01-03T00:00:00.000000Z\t2
                    """);

            drainWalQueue();
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t35.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """);
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testIncrementalRefreshWithViewReaderFailureInvalidatesView() throws Exception {
        // A refresh that reaches the sealed zone, or is the first one after a seal, opens the view's reader to find the
        // read-only partitions. Any other failure there invalidates the view, as a failure of the base table's reader
        // does, before the refresh writes a row. RESUME refreshes the view from its refresh position, without the
        // sealed day.
        assertMemoryLeak(() -> {
            createBaseAndView();
            seal("price_1h", "2024-01-02");
            insertLateRowsIntoDaysTwoAndThree();
            drainWalQueue();

            failNextViewReader(false);
            drainMatViewQueue(engine);
            Assert.assertNull("the refresh must open the view's reader", viewReaderFailure.get());
            drainWalQueue();
            assertViewRows("price_1h", FOUR_DAYS);
            assertViewStatus("invalid", "[-1]: simulated view reader failure");
            execute("REFRESH MATERIALIZED VIEW price_1h RESUME");
            drainWalAndMatViewQueues();
            assertViewRows("price_1h", FOUR_DAYS_WITH_LATE_DAY_THREE);
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testLaggingChildViewFollowsParentFullWithSealedPartition() throws Exception {
        // The parent's FULL keeps its sealed day, with the change that the day got before the seal and that the child has
        // not refreshed yet. So the child still reads that change: a MANUAL child, and an invalid one that resumes, each
        // with the change's range in its cache already, or only in the parent's WAL.
        assertMemoryLeak(() -> {
            for (boolean isInvalid : new boolean[]{false, true}) {
                for (boolean isCached : new boolean[]{false, true}) {
                    createParentWithLaggingChild(isInvalid);
                    if (isCached) {
                        updateRefreshIntervals("price_1d");
                    }
                    seal("price_1h", "2024-01-01");
                    execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                    drainParentAndChild();
                    if (isInvalid) {
                        execute("REFRESH MATERIALIZED VIEW price_1d RESUME");
                    }
                    execute("REFRESH MATERIALIZED VIEW price_1d INCREMENTAL");
                    drainParentAndChild();

                    assertViewRows("price_1d", """
                            ts\tsym\tprice
                            2024-01-01T00:00:00.000000Z\ta\t11.0
                            2024-01-02T00:00:00.000000Z\tb\t2.0
                            2024-01-03T00:00:00.000000Z\tc\t3.0
                            2024-01-04T00:00:00.000000Z\td\t4.0
                            """);
                    assertViewValid("price_1d");
                    assertViewCaughtUp("price_1d");
                    dropParentAndChild();
                }
            }
        });
    }

    @Test
    public void testLaggingChildViewFollowsParentFuzz() throws Exception {
        // A MANUAL child refreshes at random points among late base rows, seals of the parent's partitions, FULL and
        // RANGE refreshes of the parent, and oldest-day drops of the base table, while its cached refresh intervals
        // follow the parent at other ones. Every day that the parent still holds must match the parent's SQL, and
        // every day that the child already held before the base dropped it must stay in the child.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        assertMemoryLeak(() -> {
            final String childSql = "SELECT ts, sym, max(price) AS price FROM price_1h SAMPLE BY 1d";
            final String[] allDays = {
                    "2023-12-30", "2023-12-31",
                    "2024-01-01", "2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05", "2024-01-06"
            };
            for (int round = 0; round < 8; round++) {
                final boolean isMonthlyParent = (round & 1) == 1;
                createBase();
                execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY "
                        + (isMonthlyParent ? "MONTH" : "DAY")
                        + (rnd.nextBoolean() ? " FORMAT PARQUET" : ""));
                execute("CREATE MATERIALIZED VIEW price_1d REFRESH MANUAL AS (" + childSql + ") PARTITION BY DAY");
                int price = 0;
                // Seed all days and refresh the child once so every day exists in both parent and child.
                for (String day : allDays) {
                    execute("INSERT INTO base VALUES ('a', " + ++price + ", '" + day + "T01:10:00.000000Z')");
                }
                drainParentAndChild();
                execute("REFRESH MATERIALIZED VIEW price_1d INCREMENTAL");
                drainParentAndChild();

                // Track the oldest remaining base day index (only oldest days are dropped, as TTL does),
                // and whether 2023-12 is sealed in a monthly parent.
                int firstLiveDay = 0;
                boolean isDecSealed = false;
                for (int step = 0; step < 30; step++) {
                    switch (rnd.nextInt(8)) {
                        case 0, 1 -> {
                            for (int i = rnd.nextInt(3); i > -1; i--) {
                                final int dayIdx = firstLiveDay + rnd.nextInt(allDays.length - firstLiveDay);
                                execute("INSERT INTO base VALUES ('a', " + ++price + ", '" + allDays[dayIdx] + "T0" + rnd.nextInt(10) + ":10:00.000000Z')");
                            }
                        }
                        case 2 -> {
                            if (isMonthlyParent) {
                                // Seal the older month 2023-12 whenever it still exists, including after a parent
                                // FULL already rebuilt it without dropped days (verifying the post-FULL seal cut).
                                if (!isDecSealed) {
                                    final long decTs = ts("2023-12-01T00:00:00");
                                    boolean hasDec;
                                    try (TableReader reader = engine.getReader("price_1h")) {
                                        hasDec = reader.getPartitionCount() > 0 && reader.getPartitionTimestampByIndex(0) == decTs;
                                    }
                                    if (hasDec) {
                                        seal("price_1h", "2023-12", decTs);
                                        isDecSealed = true;
                                    }
                                }
                            } else {
                                sealRandomPartition(rnd, "price_1h");
                            }
                        }
                        case 3 -> execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                        case 4 -> {
                            final int fromIdx = rnd.nextInt(allDays.length);
                            final int toIdx = fromIdx + rnd.nextInt(allDays.length - fromIdx);
                            execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '" + allDays[fromIdx] + "T00:00:00' TO '" + allDays[toIdx] + "T23:59:59'");
                        }
                        case 5 -> {
                            // Drop the oldest remaining day from base, keeping at least the last day so FULL rebuilds.
                            if (firstLiveDay < allDays.length - 1) {
                                execute("ALTER TABLE base DROP PARTITION LIST '" + allDays[firstLiveDay] + "'");
                                firstLiveDay++;
                            }
                        }
                        case 6 -> execute("REFRESH MATERIALIZED VIEW price_1d INCREMENTAL");
                        default -> updateRefreshIntervals("price_1d");
                    }
                    drainParentAndChild();
                }
                execute("REFRESH MATERIALIZED VIEW price_1d INCREMENTAL");
                drainParentAndChild();

                // Every day must still exist in the child (never deleted by a parent FULL after base drops),
                // and every day that the parent still holds must match the parent's aggregate.
                final LongList childDays = new LongList();
                final LongList parentDays = new LongList();
                try (
                        RecordCursorFactory childFactory = select("SELECT ts, price FROM price_1d ORDER BY ts");
                        RecordCursor childCursor = childFactory.getCursor(sqlExecutionContext)
                ) {
                    while (childCursor.hasNext()) {
                        childDays.add(childCursor.getRecord().getTimestamp(0));
                        childDays.add((long) childCursor.getRecord().getDouble(1));
                    }
                }
                try (
                        RecordCursorFactory parentFactory = select("SELECT ts, max(price) AS price FROM price_1h SAMPLE BY 1d ORDER BY ts");
                        RecordCursor parentCursor = parentFactory.getCursor(sqlExecutionContext)
                ) {
                    while (parentCursor.hasNext()) {
                        parentDays.add(parentCursor.getRecord().getTimestamp(0));
                        parentDays.add((long) parentCursor.getRecord().getDouble(1));
                    }
                }
                Assert.assertEquals("child lost one or more days [round=" + round + ", isMonthlyParent=" + isMonthlyParent + "]", allDays.length * 2, childDays.size());
                for (int d = 0; d < allDays.length; d++) {
                    Assert.assertEquals("missing day " + allDays[d], ts(allDays[d] + "T00:00:00"), childDays.getQuick(d * 2));
                }
                // Verify every day present in parent equals the child's row for that day.
                int ci = 0;
                for (int pi = 0; pi < parentDays.size(); pi += 2) {
                    final long pTs = parentDays.getQuick(pi);
                    final long pPrice = parentDays.getQuick(pi + 1);
                    while (ci < childDays.size() && childDays.getQuick(ci) < pTs) {
                        ci += 2;
                    }
                    Assert.assertTrue("child missing parent day", ci < childDays.size() && childDays.getQuick(ci) == pTs);
                    Assert.assertEquals("child price mismatch for parent day", pPrice, childDays.getQuick(ci + 1));
                }
                Assert.assertFalse(engine.getMatViewStateStore().getViewState(engine.verifyTableName("price_1h")).isInvalid());
                assertViewValid("price_1d");
                assertViewCaughtUp("price_1d");
                dropParentAndChild();
            }
        });
    }

    @Test
    public void testLaggingChildViewKeepsDroppedDaysWhenParentPartitionSealedAfterFull() throws Exception {
        // When a parent partition was writable during FULL (so TRUNCATE removed it and FULL rebuilt only the
        // surviving days after base dropped older days), and a storage policy then seals that rebuilt partition
        // before the lagging child scans the parent's WAL, the child still drops pre-truncate changes for that
        // partition and keeps its rows for the dropped days -- both for a single FULL and when a second FULL runs
        // after the seal.
        assertMemoryLeak(() -> {
            for (boolean isCached : new boolean[]{false, true}) {
                for (boolean isSecondFull : new boolean[]{false, true}) {
                    createBase();
                    execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY MONTH");
                    execute("CREATE MATERIALIZED VIEW price_1d REFRESH MANUAL AS (SELECT ts, sym, max(price) AS price FROM price_1h SAMPLE BY 1d) PARTITION BY DAY");
                    execute("""
                            INSERT INTO base VALUES
                                ('y', 0.25, '2023-12-30T00:10:00.000000Z'),
                                ('z', 0.5, '2023-12-31T00:10:00.000000Z'),
                                ('a', 1.0, '2024-01-01T00:10:00.000000Z'),
                                ('b', 2.0, '2024-01-02T00:10:00.000000Z')
                            """);
                    drainParentAndChild();
                    execute("REFRESH MATERIALIZED VIEW price_1d INCREMENTAL");
                    drainParentAndChild();

                    // Pending change on 2023-12-30 before base drops it.
                    execute("INSERT INTO base VALUES ('y', 9.25, '2023-12-30T00:20:00.000000Z')");
                    drainParentAndChild();
                    if (isCached) {
                        updateRefreshIntervals("price_1d");
                    }

                    // Base drops 2023-12-30, parent runs FULL (rebuilding 2023-12 with only 2023-12-31), and 2023-12
                    // is sealed right after FULL before the child scans the parent.
                    execute("ALTER TABLE base DROP PARTITION LIST '2023-12-30'");
                    execute("INSERT INTO base VALUES ('z', 5.5, '2023-12-31T00:20:00.000000Z')");
                    execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                    drainParentAndChild();
                    seal("price_1h", "2023-12", ts("2023-12-01T00:00:00"));

                    if (isSecondFull) {
                        // Drop oldest base days 2023-12-31 and 2024-01-01 and run a second FULL; 2023-12 is now kept
                        // by the second FULL while still having been removed by the first FULL, so 2023-12-31's
                        // rebuild survives and 2023-12-30's pre-first-FULL change stays dropped.
                        execute("ALTER TABLE base DROP PARTITION LIST '2023-12-31', '2024-01-01'");
                        execute("INSERT INTO base VALUES ('b', 22.0, '2024-01-02T00:20:00.000000Z')");
                        execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                        drainParentAndChild();
                    }

                    execute("REFRESH MATERIALIZED VIEW price_1d INCREMENTAL");
                    drainParentAndChild();

                    final String expectedJan2 = isSecondFull ? "22.0" : "2.0";
                    assertViewRows("price_1d", """
                            ts\tsym\tprice
                            2023-12-30T00:00:00.000000Z\ty\t0.25
                            2023-12-31T00:00:00.000000Z\tz\t5.5
                            2024-01-01T00:00:00.000000Z\ta\t1.0
                            2024-01-02T00:00:00.000000Z\tb\t""" + expectedJan2 + "\n");
                    assertViewValid("price_1d");
                    assertViewCaughtUp("price_1d");
                    dropParentAndChild();
                }
            }
        });
    }

    @Test
    public void testLaggingChildViewOverSparseParentRespectsMaxClustersAfterRestart() throws Exception {
        // A lagging view over a sparse parent view (missing partitions, no parent TRUNCATE cut) persists
        // hasTruncateKeptIntervals=false, so after a restart its cache stays capped and its incremental
        // refresh still respects cairo.mat.view.refresh.max.clusters.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_MAX_CLUSTERS, 4);
        setProperty(PropertyKey.CAIRO_MAT_VIEW_MAX_REFRESH_INTERVALS, 8);
        assertMemoryLeak(() -> {
            createBase();
            execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("CREATE MATERIALIZED VIEW price_1d REFRESH MANUAL AS (SELECT ts, sym, max(price) AS price FROM price_1h SAMPLE BY 1d) PARTITION BY MONTH");
            for (int i = 0; i < 20; i++) {
                final String day = String.format("2024-%02d-%02d", 1 + (i * 2) / 28, 1 + (i * 2) % 28);
                execute("INSERT INTO base VALUES ('a', " + (i + 1) + ".0, '" + day + "T01:10:00.000000Z')");
            }
            drainParentAndChild();
            execute("REFRESH MATERIALIZED VIEW price_1d INCREMENTAL");
            drainParentAndChild();

            for (int i = 0; i < 20; i++) {
                final String day = String.format("2024-%02d-%02d", 1 + (i * 2) / 28, 1 + (i * 2) % 28);
                execute("INSERT INTO base VALUES ('a', " + (100 + i) + ".0, '" + day + "T01:20:00.000000Z')");
                drainParentAndChild();
            }
            // Persist the cached intervals via a view state event, as the timer job does every 15s.
            updateRefreshIntervals("price_1d");
            final MatViewState childStateBefore = engine.getMatViewStateStore().getViewState(engine.verifyTableName("price_1d"));
            Assert.assertNotNull(childStateBefore);
            Assert.assertFalse(childStateBefore.hasTruncateKeptIntervals());
            Assert.assertTrue(childStateBefore.getRefreshIntervals().size() > 0);
            Assert.assertTrue(childStateBefore.getRefreshIntervals().size() <= 16);

            restart((restarted, context) -> {
                final TableToken childToken = restarted.verifyTableName("price_1d");
                final MatViewState childStateAfter = restarted.getMatViewStateStore().getViewState(childToken);
                Assert.assertNotNull(childStateAfter);
                Assert.assertFalse(childStateAfter.hasTruncateKeptIntervals());
                Assert.assertTrue(childStateAfter.getRefreshIntervals().size() > 0);

                // More late writes on new days after restart must still stay within maxRefreshIntervals.
                for (int i = 0; i < 5; i++) {
                    final String day = String.format("2023-12-%02d", 1 + i * 2);
                    restarted.execute("INSERT INTO base VALUES ('a', " + (200 + i) + ".0, '" + day + "T01:30:00.000000Z')", context);
                    drainWalAndMatViewQueues(restarted);
                }
                restarted.getMatViewStateStore().enqueueUpdateRefreshIntervals(childToken);
                drainWalAndMatViewQueues(restarted);
                Assert.assertFalse(childStateAfter.hasTruncateKeptIntervals());
                Assert.assertTrue(childStateAfter.getRefreshIntervals().size() <= 16);

                final long childTxnBefore = restarted.getTableSequencerAPI().lastTxn(childToken);
                restarted.execute("REFRESH MATERIALIZED VIEW price_1d INCREMENTAL", context);
                drainWalAndMatViewQueues(restarted);

                long dataCommits = 0;
                try (
                        RecordCursorFactory factory = restarted.select("SELECT count() FROM wal_transactions('price_1d') WHERE sequencerTxn > " + childTxnBefore + " AND rowCount > 0", context);
                        RecordCursor cursor = factory.getCursor(context)
                ) {
                    if (cursor.hasNext()) {
                        dataCommits = cursor.getRecord().getLong(0);
                    }
                }
                Assert.assertTrue("expected at most 4 data commits after restart, got " + dataCommits, dataCommits >= 1 && dataCommits <= 4);
                TestUtils.assertSqlCursors(
                        restarted,
                        context,
                        "SELECT ts, sym, max(price) AS price FROM price_1h SAMPLE BY 1d ORDER BY ts",
                        "SELECT ts, sym, price FROM price_1d ORDER BY ts",
                        LOG
                );
            });
        });
    }

    @Test
    public void testTruncateKeptIntervalsFlagSurvivesRestart() throws Exception {
        // When a lagging child caches pre-truncate intervals kept across a parent view's TRUNCATE cut, the
        // hasTruncateKeptIntervals flag persists in the view's state and stays active across a restart so
        // clustering still respects parent partition barriers until the cache drains.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_MAX_CLUSTERS, 1);
        assertMemoryLeak(() -> {
            createBase();
            execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY MONTH");
            execute("CREATE MATERIALIZED VIEW price_1d REFRESH MANUAL AS (SELECT ts, sym, max(price) AS price FROM price_1h SAMPLE BY 1d) PARTITION BY DAY");
            execute("""
                    INSERT INTO base VALUES
                        ('z', 0.5, '2023-12-31T00:10:00.000000Z'),
                        ('a', 1.0, '2024-01-01T00:10:00.000000Z'),
                        ('b', 2.0, '2024-01-02T00:10:00.000000Z'),
                        ('c', 3.0, '2024-01-03T00:10:00.000000Z'),
                        ('d', 4.0, '2024-01-04T00:10:00.000000Z')
                    """);
            drainParentAndChild();
            execute("REFRESH MATERIALIZED VIEW price_1d INCREMENTAL");
            drainParentAndChild();

            execute("INSERT INTO base VALUES ('z', 9.5, '2023-12-31T00:20:00.000000Z')");
            drainParentAndChild();
            seal("price_1h", "2023-12", ts("2023-12-01T00:00:00"));
            execute("ALTER TABLE base DROP PARTITION LIST '2023-12-31', '2024-01-01', '2024-01-02', '2024-01-03'");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainParentAndChild();
            updateRefreshIntervals("price_1d");

            final MatViewState childStateBefore = engine.getMatViewStateStore().getViewState(engine.verifyTableName("price_1d"));
            Assert.assertNotNull(childStateBefore);
            Assert.assertTrue(childStateBefore.hasTruncateKeptIntervals());

            restart((restarted, context) -> {
                final TableToken childToken = restarted.verifyTableName("price_1d");
                final MatViewState childStateAfter = restarted.getMatViewStateStore().getViewState(childToken);
                Assert.assertNotNull(childStateAfter);
                Assert.assertTrue(childStateAfter.hasTruncateKeptIntervals());

                restarted.execute("REFRESH MATERIALIZED VIEW price_1d INCREMENTAL", context);
                drainWalAndMatViewQueues(restarted);

                Assert.assertFalse(childStateAfter.hasTruncateKeptIntervals());
                assertQuery("price_1d ORDER BY ts, sym")
                        .withEngine(restarted)
                        .withContext(context)
                        .timestamp("ts")
                        .noLeakCheck()
                        .expectSize()
                        .returns(replaceTs("""
                                ts\tsym\tprice
                                2023-12-31T00:00:00.000000Z\tz\t9.5
                                2024-01-01T00:00:00.000000Z\ta\t1.0
                                2024-01-02T00:00:00.000000Z\tb\t2.0
                                2024-01-03T00:00:00.000000Z\tc\t3.0
                                2024-01-04T00:00:00.000000Z\td\t4.0
                                """));
            });
        });
    }

    @Test
    public void testLaggingChildViewOverSparseParentRespectsMaxClusters() throws Exception {
        // Without a parent TRUNCATE cut that kept sealed-partition changes, a view over a sparse parent view
        // (with missing partitions between late rows) still clusters down to cairo.mat.view.refresh.max.clusters.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_MAX_CLUSTERS, 4);
        assertMemoryLeak(() -> {
            createBase();
            execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("CREATE MATERIALIZED VIEW price_1d REFRESH MANUAL AS (SELECT ts, sym, max(price) AS price FROM price_1h SAMPLE BY 1d) PARTITION BY MONTH");
            // Seed 20 sparse days (every other day so missing partitions sit between every pair of days).
            for (int i = 0; i < 20; i++) {
                final String day = String.format("2024-%02d-%02d", 1 + (i * 2) / 28, 1 + (i * 2) % 28);
                execute("INSERT INTO base VALUES ('a', " + (i + 1) + ".0, '" + day + "T01:10:00.000000Z')");
            }
            drainParentAndChild();
            execute("REFRESH MATERIALIZED VIEW price_1d INCREMENTAL");
            drainParentAndChild();

            // Write 20 separate late commits, one per sparse day.
            for (int i = 0; i < 20; i++) {
                final String day = String.format("2024-%02d-%02d", 1 + (i * 2) / 28, 1 + (i * 2) % 28);
                execute("INSERT INTO base VALUES ('a', " + (100 + i) + ".0, '" + day + "T01:20:00.000000Z')");
                drainParentAndChild();
            }

            final long childTxnBefore = walTxnCount("price_1d");
            execute("REFRESH MATERIALIZED VIEW price_1d INCREMENTAL");
            drainParentAndChild();

            // Count data commits made by the single incremental refresh: must stay <= maxClusters (4), not 20.
            long dataCommits = 0;
            try (
                    RecordCursorFactory factory = select("SELECT count() FROM wal_transactions('price_1d') WHERE sequencerTxn > " + childTxnBefore + " AND rowCount > 0");
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                if (cursor.hasNext()) {
                    dataCommits = cursor.getRecord().getLong(0);
                }
            }
            Assert.assertTrue("expected at most 4 data commits, got " + dataCommits, dataCommits >= 1 && dataCommits <= 4);
            assertSqlEquals("SELECT ts, sym, price FROM price_1d ORDER BY ts", "SELECT ts, sym, max(price) AS price FROM price_1h SAMPLE BY 1d ORDER BY ts");
            assertViewValid("price_1d");
            assertViewCaughtUp("price_1d");
        });
    }

    @Test
    public void testLaggingChildViewWithMaxRefreshIntervalsKeepsDroppedDays() throws Exception {
        // When a lagging child holds cairo.mat.view.max.refresh.intervals disjoint pending intervals inside a
        // sealed parent month and the parent runs FULL after the base dropped the first days of the next month,
        // capping the interval cache does not bridge the sealed month and the post-truncate rebuild across the
        // dropped days -- across normal refresh, invalid+resumed backlog, incremental checkpoint, and a second
        // non-truncate scan that overflows the cache after a TRUNCATE-only scan.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_MAX_REFRESH_INTERVALS, 4);
        assertMemoryLeak(() -> {
            // Mode 0: valid MANUAL child (MatViewRefreshJob.updateRefreshIntervals0)
            // Mode 1: invalid child with backlog + RESUME (MatViewBacklog.update)
            // Mode 2: valid MANUAL child with two scans (TRUNCATE-only then rebuild overflow, Situation B)
            // Mode 3: invalid child backlog with two scans (TRUNCATE-only then rebuild overflow, Situation B)
            for (int mode = 0; mode < 4; mode++) {
                final boolean isInvalid = mode == 1 || mode == 3;
                final boolean isTwoScan = mode == 2 || mode == 3;
                createBase();
                execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY MONTH");
                execute("CREATE MATERIALIZED VIEW price_1d REFRESH MANUAL AS (SELECT ts, sym, max(price) AS price FROM price_1h SAMPLE BY 1d) PARTITION BY DAY");
                execute("""
                        INSERT INTO base VALUES
                            ('a', 1.0, '2023-12-01T00:10:00.000000Z'),
                            ('b', 2.0, '2023-12-05T00:10:00.000000Z'),
                            ('c', 3.0, '2023-12-10T00:10:00.000000Z'),
                            ('d', 4.0, '2023-12-15T00:10:00.000000Z'),
                            ('e', 5.0, '2024-01-01T00:10:00.000000Z'),
                            ('f', 6.0, '2024-01-02T00:10:00.000000Z'),
                            ('g', 7.0, '2024-01-03T00:10:00.000000Z'),
                            ('h', 8.0, '2024-01-04T00:10:00.000000Z')
                        """);
                drainParentAndChild();
                execute("REFRESH MATERIALIZED VIEW price_1d INCREMENTAL");
                drainParentAndChild();
                if (isInvalid) {
                    engine.getMatViewStateStore().enqueueInvalidate(engine.verifyTableName("price_1d"), "test invalidation");
                    drainParentAndChild();
                }

                // 4 disjoint intervals (== maxRefreshIntervals) inside 2023-12 before sealing 2023-12.
                execute("INSERT INTO base VALUES ('a', 11.0, '2023-12-01T00:20:00.000000Z')");
                drainParentAndChild();
                execute("INSERT INTO base VALUES ('b', 12.0, '2023-12-05T00:20:00.000000Z')");
                drainParentAndChild();
                execute("INSERT INTO base VALUES ('c', 13.0, '2023-12-10T00:20:00.000000Z')");
                drainParentAndChild();
                execute("INSERT INTO base VALUES ('d', 14.0, '2023-12-15T00:20:00.000000Z')");
                drainParentAndChild();
                seal("price_1h", "2023-12", ts("2023-12-01T00:00:00"));

                execute("ALTER TABLE base DROP PARTITION LIST '2023-12-01', '2023-12-05', '2023-12-10', '2023-12-15', '2024-01-01', '2024-01-02', '2024-01-03'");
                if (isTwoScan) {
                    // First scan sees TRUNCATE only (caches 4 intervals in sealed 2023-12, sets hasTruncateKeptIntervals).
                    truncateSoft("price_1h");
                    drainParentAndChild();
                    updateRefreshIntervals("price_1d");
                    // Second scan sees a non-truncate write into 2024-01-04 (5th interval overflows cap 4).
                    execute("INSERT INTO base VALUES ('h', 88.0, '2024-01-04T00:20:00.000000Z')");
                    drainParentAndChild();
                    updateRefreshIntervals("price_1d");
                } else {
                    execute("INSERT INTO base VALUES ('h', 88.0, '2024-01-04T00:20:00.000000Z')");
                    execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                    drainParentAndChild();
                    updateRefreshIntervals("price_1d");
                }

                if (isInvalid) {
                    execute("REFRESH MATERIALIZED VIEW price_1d RESUME");
                }
                execute("REFRESH MATERIALIZED VIEW price_1d INCREMENTAL");
                drainParentAndChild();

                assertViewRows("price_1d", """
                        ts\tsym\tprice
                        2023-12-01T00:00:00.000000Z\ta\t11.0
                        2023-12-05T00:00:00.000000Z\tb\t12.0
                        2023-12-10T00:00:00.000000Z\tc\t13.0
                        2023-12-15T00:00:00.000000Z\td\t14.0
                        2024-01-01T00:00:00.000000Z\te\t5.0
                        2024-01-02T00:00:00.000000Z\tf\t6.0
                        2024-01-03T00:00:00.000000Z\tg\t7.0
                        2024-01-04T00:00:00.000000Z\th\t88.0
                        """);
                assertViewValid("price_1d");
                assertViewCaughtUp("price_1d");
                dropParentAndChild();
            }

            if (Os.type != Os.WINDOWS) {
                // Checkpoint path: both truncate-cut overflow and non-truncate overflow after a TRUNCATE-only cache.
                for (boolean isNonTruncateOverflow : new boolean[]{false, true}) {
                    createBase();
                    execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY MONTH");
                    execute("CREATE MATERIALIZED VIEW price_1d REFRESH MANUAL AS (SELECT ts, sym, max(price) AS price FROM price_1h SAMPLE BY 1d) PARTITION BY DAY");
                    execute("""
                            INSERT INTO base VALUES
                                ('a', 1.0, '2023-12-01T00:10:00.000000Z'),
                                ('b', 2.0, '2023-12-05T00:10:00.000000Z'),
                                ('c', 3.0, '2023-12-10T00:10:00.000000Z'),
                                ('d', 4.0, '2023-12-15T00:10:00.000000Z'),
                                ('e', 5.0, '2024-01-01T00:10:00.000000Z'),
                                ('h', 8.0, '2024-01-04T00:10:00.000000Z')
                            """);
                    drainParentAndChild();
                    execute("REFRESH MATERIALIZED VIEW price_1d INCREMENTAL");
                    drainParentAndChild();
                    execute("INSERT INTO base VALUES ('a', 11.0, '2023-12-01T00:20:00.000000Z')");
                    drainParentAndChild();
                    execute("INSERT INTO base VALUES ('b', 12.0, '2023-12-05T00:20:00.000000Z')");
                    drainParentAndChild();
                    execute("INSERT INTO base VALUES ('c', 13.0, '2023-12-10T00:20:00.000000Z')");
                    drainParentAndChild();
                    execute("INSERT INTO base VALUES ('d', 14.0, '2023-12-15T00:20:00.000000Z')");
                    drainParentAndChild();
                    seal("price_1h", "2023-12", ts("2023-12-01T00:00:00"));
                    execute("ALTER TABLE base DROP PARTITION LIST '2023-12-01', '2023-12-05', '2023-12-10', '2023-12-15', '2024-01-01'");
                    if (isNonTruncateOverflow) {
                        truncateSoft("price_1h");
                        drainParentAndChild();
                        updateRefreshIntervals("price_1d");
                        execute("INSERT INTO base VALUES ('h', 88.0, '2024-01-04T00:20:00.000000Z')");
                        drainParentAndChild();
                    } else {
                        execute("INSERT INTO base VALUES ('h', 88.0, '2024-01-04T00:20:00.000000Z')");
                        execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                        drainParentAndChild();
                    }

                    engine.checkpointCreate(sqlExecutionContext.getCircuitBreaker(), true);
                    try (Path path = new Path(); BlockFileReader reader = new BlockFileReader(configuration)) {
                        final TableToken childToken = engine.verifyTableName("price_1d");
                        path.of(configuration.getCheckpointRoot()).concat(configuration.getDbDirectory()).concat(childToken).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME);
                        reader.of(path.$());
                        final MatViewStateReader stateReader = new MatViewStateReader().of(reader, childToken);
                        final LongList cpIntervals = stateReader.getRefreshIntervals();
                        Assert.assertEquals(8, cpIntervals.size());
                        // Third interval stays inside 2023-12; fourth interval is 2024-01-04 (never bridged across 2024-01-01).
                        Assert.assertTrue(cpIntervals.getQuick(5) < ts("2024-01-01T00:00:00"));
                        Assert.assertEquals(ts("2024-01-04T00:00:00"), cpIntervals.getQuick(6));
                    } finally {
                        execute("CHECKPOINT RELEASE");
                    }
                    dropParentAndChild();
                }
            }
        });
    }

    @Test
    public void testLaggingChildViewKeepsRowsThatParentFullLoses() throws Exception {
        // The base drops oldest days of 2024-01, and the parent (PARTITION BY MONTH) runs FULL, losing those days while
        // keeping its 2024-01 partition for later days. Both without and with an older sealed month (2023-12), the
        // lagging child keeps its rows for the dropped days: the per-partition TRUNCATE cut drops pre-truncate
        // intervals outside sealed partitions, and cluster barriers keep clustering from bridging a sealed partition's
        // pre-truncate interval and the post-truncate rebuild across the dropped days.
        assertMemoryLeak(() -> {
            // Part 1: no sealed partition on parent (cached and uncached).
            for (boolean isCached : new boolean[]{false, true}) {
                createParentWithLaggingChild(false, "MONTH");
                if (isCached) {
                    updateRefreshIntervals("price_1d");
                }
                execute("ALTER TABLE base DROP PARTITION LIST '2024-01-01'");
                execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                drainParentAndChild();
                assertViewRows("price_1h", """
                        ts\tsym\tprice
                        2024-01-02T00:00:00.000000Z\tb\t2.0
                        2024-01-03T00:00:00.000000Z\tc\t3.0
                        2024-01-04T00:00:00.000000Z\td\t4.0
                        """);
                execute("REFRESH MATERIALIZED VIEW price_1d INCREMENTAL");
                drainParentAndChild();

                assertViewRows("price_1d", FOUR_DAYS);
                assertViewValid("price_1d");
                assertViewCaughtUp("price_1d");
                dropParentAndChild();
            }

            // Part 2: parent has a sealed older month (2023-12) and writable 2024-01.
            // Exercises all three pending-change shapes (late row on a dropped day, earlier FULL/RANGE spanning
            // 2023-12..2024-01 plus a late row in sealed 2023-12, and invalid+resumed backlog), with intervals
            // uncached, cached before FULL, or cached after FULL before INCREMENTAL.
            // mode 0: late row on dropped day 2024-01-01
            // mode 1: earlier FULL of parent + late row in 2023-12 before seal
            // mode 2: earlier RANGE of parent + late row in 2023-12 before seal
            for (int mode = 0; mode < 3; mode++) {
                for (boolean isInvalid : new boolean[]{false, true}) {
                    for (int cacheMode = 0; cacheMode < 3; cacheMode++) {
                        // cacheMode 0: never cached before INCREMENTAL
                        // cacheMode 1: cached before FULL (pre-truncate intervals in cache)
                        // cacheMode 2: cached before FULL AND again after FULL (TRUNCATE already scanned before INCREMENTAL)
                        createBase();
                        execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY MONTH");
                        execute("CREATE MATERIALIZED VIEW price_1d REFRESH MANUAL AS (SELECT ts, sym, max(price) AS price FROM price_1h SAMPLE BY 1d) PARTITION BY DAY");
                        execute("""
                                INSERT INTO base VALUES
                                    ('z', 0.5, '2023-12-31T00:10:00.000000Z'),
                                    ('a', 1.0, '2024-01-01T00:10:00.000000Z'),
                                    ('b', 2.0, '2024-01-02T00:10:00.000000Z'),
                                    ('c', 3.0, '2024-01-03T00:10:00.000000Z'),
                                    ('d', 4.0, '2024-01-04T00:10:00.000000Z')
                                """);
                        drainParentAndChild();
                        execute("REFRESH MATERIALIZED VIEW price_1d INCREMENTAL");
                        drainParentAndChild();
                        if (isInvalid) {
                            engine.getMatViewStateStore().enqueueInvalidate(engine.verifyTableName("price_1d"), "test invalidation");
                            drainParentAndChild();
                        }

                        if (mode == 0) {
                            seal("price_1h", "2023-12", ts("2023-12-01T00:00:00"));
                            execute("INSERT INTO base VALUES ('a', 11.0, '2024-01-01T00:20:00.000000Z')");
                            drainParentAndChild();
                        } else if (mode == 1) {
                            execute("INSERT INTO base VALUES ('z', 9.5, '2023-12-31T00:20:00.000000Z')");
                            drainParentAndChild();
                            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                            drainParentAndChild();
                            seal("price_1h", "2023-12", ts("2023-12-01T00:00:00"));
                        } else {
                            execute("INSERT INTO base VALUES ('z', 9.5, '2023-12-31T00:20:00.000000Z')");
                            drainParentAndChild();
                            execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2023-12-31T00:00:00' TO '2024-01-04T23:59:59'");
                            drainParentAndChild();
                            seal("price_1h", "2023-12", ts("2023-12-01T00:00:00"));
                        }

                        if (cacheMode >= 1) {
                            updateRefreshIntervals("price_1d");
                        }
                        execute("ALTER TABLE base DROP PARTITION LIST '2023-12-31', '2024-01-01', '2024-01-02', '2024-01-03'");
                        execute("INSERT INTO base VALUES ('d', 44.0, '2024-01-04T00:20:00.000000Z')");
                        execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                        drainParentAndChild();

                        if (cacheMode == 2) {
                            updateRefreshIntervals("price_1d");
                        }
                        if (isInvalid) {
                            execute("REFRESH MATERIALIZED VIEW price_1d RESUME");
                        }
                        execute("REFRESH MATERIALIZED VIEW price_1d INCREMENTAL");
                        drainParentAndChild();

                        final String expectedDecPrice = mode == 0 ? "0.5" : "9.5";
                        assertViewRows("price_1d", """
                                ts\tsym\tprice
                                2023-12-31T00:00:00.000000Z\tz\t""" + expectedDecPrice + """
                                \n2024-01-01T00:00:00.000000Z\ta\t1.0
                                2024-01-02T00:00:00.000000Z\tb\t2.0
                                2024-01-03T00:00:00.000000Z\tc\t3.0
                                2024-01-04T00:00:00.000000Z\td\t44.0
                                """);
                        assertViewValid("price_1d");
                        assertViewCaughtUp("price_1d");
                        dropParentAndChild();
                    }
                }
            }
        });
    }

    @Test
    public void testLaggingChildViewKeepsDroppedDaysWithMaxClustersOneAndDroppedSealedParent() throws Exception {
        // Exercises clustering-barrier edge cases on a child view:
        // 1. maxClusters=1 still refuses to merge across a sealed parent partition boundary.
        // 2. If only the sealed parent month (2023-12) is dropped, leaving a gap between 2023-11 and 2024-01,
        //    the missing-partition barrier at 2023-12-01..2024-01-01 stops clustering from dragging 2024-01-01..03.
        // 3. If both 2023-11 and 2023-12 are dropped, leaving only 2024-01, the outer-run barrier at 2024-01-01
        //    still stops clustering from dragging 2024-01-01..03 into the refresh.
        // 4. Parent with 0 partitions or only partitions after the child's cached intervals leaves child rows intact.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_MAX_CLUSTERS, 1);
        assertMemoryLeak(() -> {
            final String[] dropLists = new String[]{null, "'2023-12'", "'2023-11', '2023-12'"};
            for (String dropList : dropLists) {
                createBase();
                execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY MONTH");
                execute("CREATE MATERIALIZED VIEW price_1d REFRESH MANUAL AS (SELECT ts, sym, max(price) AS price FROM price_1h SAMPLE BY 1d) PARTITION BY DAY");
                execute("""
                        INSERT INTO base VALUES
                            ('y', 0.25, '2023-11-30T00:10:00.000000Z'),
                            ('z', 0.5, '2023-12-31T00:10:00.000000Z'),
                            ('a', 1.0, '2024-01-01T00:10:00.000000Z'),
                            ('b', 2.0, '2024-01-02T00:10:00.000000Z'),
                            ('c', 3.0, '2024-01-03T00:10:00.000000Z'),
                            ('d', 4.0, '2024-01-04T00:10:00.000000Z')
                        """);
                drainParentAndChild();
                execute("REFRESH MATERIALIZED VIEW price_1d INCREMENTAL");
                drainParentAndChild();

                // Earlier FULL covers 2023-11..2024-01; seal both 2023-11 and 2023-12.
                execute("INSERT INTO base VALUES ('z', 9.5, '2023-12-31T00:20:00.000000Z')");
                drainParentAndChild();
                execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                drainParentAndChild();
                seal("price_1h", "2023-11", ts("2023-11-01T00:00:00"));
                seal("price_1h", "2023-12", ts("2023-12-01T00:00:00"));

                execute("ALTER TABLE base DROP PARTITION LIST '2023-11-30', '2023-12-31', '2024-01-01', '2024-01-02', '2024-01-03'");
                execute("REFRESH MATERIALIZED VIEW price_1h FULL");
                drainParentAndChild();
                updateRefreshIntervals("price_1d");
                if (dropList != null) {
                    execute("ALTER MATERIALIZED VIEW price_1h DROP PARTITION LIST " + dropList);
                    drainParentAndChild();
                }

                execute("REFRESH MATERIALIZED VIEW price_1d INCREMENTAL");
                drainParentAndChild();

                final String expectedDecPrice = dropList != null ? "0.5" : "9.5";
                assertViewRows("price_1d", """
                        ts\tsym\tprice
                        2023-11-30T00:00:00.000000Z\ty\t0.25
                        2023-12-31T00:00:00.000000Z\tz\t""" + expectedDecPrice + """
                        \n2024-01-01T00:00:00.000000Z\ta\t1.0
                        2024-01-02T00:00:00.000000Z\tb\t2.0
                        2024-01-03T00:00:00.000000Z\tc\t3.0
                        2024-01-04T00:00:00.000000Z\td\t4.0
                        """);
                assertViewValid("price_1d");
                assertViewCaughtUp("price_1d");
                dropParentAndChild();
            }

            // Parent with 0 partitions and parent whose only remaining partition starts strictly after the child's
            // cached intervals: both leave the child's rows intact when refreshing multiple cached intervals.
            for (boolean isParentEmpty : new boolean[]{true, false}) {
                createBase();
                execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY MONTH");
                execute("CREATE MATERIALIZED VIEW price_1d REFRESH MANUAL AS (SELECT ts, sym, max(price) AS price FROM price_1h SAMPLE BY 1d) PARTITION BY DAY");
                execute("""
                        INSERT INTO base VALUES
                            ('y', 0.25, '2023-12-01T00:10:00.000000Z'),
                            ('z', 0.5, '2023-12-10T00:10:00.000000Z'),
                            ('a', 1.0, '2024-01-01T00:10:00.000000Z')
                        """);
                drainParentAndChild();
                execute("REFRESH MATERIALIZED VIEW price_1d INCREMENTAL");
                drainParentAndChild();

                // Two disjoint intervals in 2023-12 kept across a TRUNCATE, then 2023-12 (and optionally 2024-01)
                // is dropped from parent before INCREMENTAL runs with hasTruncateKeptIntervals=true.
                execute("INSERT INTO base VALUES ('y', 1.25, '2023-12-01T00:20:00.000000Z')");
                drainParentAndChild();
                execute("INSERT INTO base VALUES ('z', 1.5, '2023-12-10T00:20:00.000000Z')");
                drainParentAndChild();
                seal("price_1h", "2023-12", ts("2023-12-01T00:00:00"));
                truncateSoft("price_1h");
                drainParentAndChild();
                updateRefreshIntervals("price_1d");
                if (isParentEmpty) {
                    execute("ALTER MATERIALIZED VIEW price_1h DROP PARTITION LIST '2023-12'");
                } else {
                    execute("INSERT INTO base VALUES ('a', 1.0, '2024-01-01T00:20:00.000000Z')");
                    drainParentAndChild();
                    execute("ALTER MATERIALIZED VIEW price_1h DROP PARTITION LIST '2023-12'");
                }
                drainParentAndChild();

                execute("REFRESH MATERIALIZED VIEW price_1d INCREMENTAL");
                drainParentAndChild();
                assertViewRows("price_1d", """
                        ts\tsym\tprice
                        2023-12-01T00:00:00.000000Z\ty\t0.25
                        2023-12-10T00:00:00.000000Z\tz\t0.5
                        2024-01-01T00:00:00.000000Z\ta\t1.0
                        """);
                assertViewValid("price_1d");
                assertViewCaughtUp("price_1d");
                dropParentAndChild();
            }
        });
    }

    @Test
    public void testLaggingChildViewWithUnreadableParentTxnRecomputesParent() throws Exception {
        // The scan of the parent's WAL meets the TRUNCATE of the parent's FULL and cannot open the parent's _txn, so it
        // cannot tell whether the parent kept rows. The child then recomputes the parent's whole range, as it does when
        // it cannot read the parent's WAL, and gets the change of the sealed day.
        setProperty(PropertyKey.DEBUG_MAT_VIEW_REFRESH_MISSING_WAL_FILES_FATAL, "false");
        final UnreadableViewTxnFacade ff = new UnreadableViewTxnFacade();
        assertMemoryLeak(ff, () -> {
            createParentWithLaggingChild(false);
            seal("price_1h", "2024-01-01");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainParentAndChild();
            ff.ofView("price_1h");

            ff.isFailureArmed.set(true);
            execute("REFRESH MATERIALIZED VIEW price_1d INCREMENTAL");
            drainParentAndChild();
            Assert.assertFalse("the scan must read the parent's _txn", ff.isFailureArmed.get());
            assertViewRows("price_1d", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t11.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """);
            assertViewValid("price_1d");
            assertViewCaughtUp("price_1d");
        });
    }

    @Test
    public void testOffsetBucketsStraddlingSealedPartition() throws Exception {
        // Daily buckets WITH OFFSET '10:00' start at 10:00, so the bucket of the view's row at 2023-12-31T10:00, in a
        // writable partition, reaches into the sealed 2024-01-01 up to 10:00, and the bucket of the row at
        // 2024-01-01T10:00 sits in it. The refresh recomputes the first and not the second.
        assertMemoryLeak(() -> assertStraddlingBuckets(
                "SAMPLE BY 1d ALIGN TO CALENDAR WITH OFFSET '10:00'",
                """
                        ('a', 10.0, '2024-01-01T08:00:00.000000Z'),
                        ('a', 20.0, '2024-01-01T20:00:00.000000Z'),
                        ('a', 30.0, '2024-01-03T08:00:00.000000Z')
                        """,
                """
                        ts\tsym\tprice
                        2023-12-31T10:00:00.000000Z\ta\t10.0
                        2024-01-01T10:00:00.000000Z\ta\t2.0
                        2024-01-02T10:00:00.000000Z\ta\t30.0
                        2024-01-03T10:00:00.000000Z\ta\t4.0
                        """,
                """
                        minTimestamp\tmaxTimestamp\trowCount
                        \t\tnull
                        2023-12-31T10:00:00.000000Z\t2023-12-31T10:00:00.000000Z\t1
                        2024-01-02T10:00:00.000000Z\t2024-01-02T10:00:00.000000Z\t1
                        """
        ));
    }

    @Test
    public void testParquetGapCheckLeavesSealedPartitionClosed() throws Exception {
        // The view's SQL gives no row of 2024-01-02, so its partition before the gap of 2024-01-03 is the sealed
        // 2024-01-01, in Parquet. The file of a sealed partition can be remote, so the refresh does not read it to learn
        // that the view holds no row in the gap, and commits on each side of the gap. The gap of 2024-01-05 lies behind
        // a writable Parquet partition, which the refresh reads, so it costs no commit.
        assertMemoryLeak(() -> {
            // a clock past the base's newest row keeps the view's refresh timestamps, and so its status, deterministic
            currentMicros = parseFloorPartialTimestamp("2024-01-07T00:00:00.000000Z");
            createBase();
            execute("CREATE MATERIALIZED VIEW price_1h AS (SELECT ts, sym, last(price) AS price FROM base WHERE price > 0 SAMPLE BY 1h) PARTITION BY DAY FORMAT PARQUET");
            execute("""
                    INSERT INTO base VALUES
                    ('a', 1.0, '2024-01-01T00:10:00.000000Z'),
                    ('b', -2.0, '2024-01-02T00:10:00.000000Z'),
                    ('d', 4.0, '2024-01-04T00:10:00.000000Z'),
                    ('f', 6.0, '2024-01-06T00:10:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            assertQuery("SELECT name, isParquet FROM table_partitions('price_1h') ORDER BY name")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            name\tisParquet
                            2024-01-01\ttrue
                            2024-01-04\ttrue
                            2024-01-06\ttrue
                            """);
            seal("price_1h", "2024-01-01");

            final long viewTxns = walTxnCount("price_1h");
            execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-01-01' TO '2024-01-07'");
            drainWalAndMatViewQueues();
            assertViewTxns("price_1h", viewTxns, """
                    minTimestamp\tmaxTimestamp\trowCount
                    \t\tnull
                    2024-01-04T00:00:00.000000Z\t2024-01-06T00:00:00.000000Z\t2
                    """);
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    2024-01-06T00:00:00.000000Z\tf\t6.0
                    """);
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testPassthroughViewSkipsSealedPartition() throws Exception {
        // A passthrough view's bucket is one timestamp unit, and its rows are the base's.
        assertMemoryLeak(() -> {
            createBase();
            execute("CREATE MATERIALIZED VIEW base_copy AS (SELECT * FROM base) PARTITION BY DAY");
            insertFourDays("base");
            drainWalAndMatViewQueues();
            seal("base_copy", "2024-01-02");
            final long viewTxns = walTxnCount("base_copy");

            insertLateRowsIntoDaysTwoAndThree();
            drainWalAndMatViewQueues();
            assertViewTxns("base_copy", viewTxns, """
                    minTimestamp\tmaxTimestamp\trowCount
                    \t\tnull
                    2024-01-03T00:10:00.000000Z\t2024-01-03T00:20:00.000000Z\t2
                    """);
            assertQuery("base_copy ORDER BY ts").timestamp("ts").noLeakCheck().expectSize().returns(replaceTs("""
                    sym\tprice\tts
                    a\t1.0\t2024-01-01T00:10:00.000000Z
                    b\t2.0\t2024-01-02T00:10:00.000000Z
                    c\t3.0\t2024-01-03T00:10:00.000000Z
                    c\t33.0\t2024-01-03T00:20:00.000000Z
                    d\t4.0\t2024-01-04T00:10:00.000000Z
                    """));
            assertViewValid("base_copy");
            assertViewCaughtUp("base_copy");
        });
    }

    @Test
    public void testPeriodTimerRefreshOfSealedPeriodCommitsOnlyThePeriod() throws Exception {
        // A user RANGE has filled the period of 2024-01-02 of a TIMER period view before the period timer reached it,
        // and the view's 2024-01-02 is sealed. The period timer's refresh of 2024-01-02 has nothing to recompute: it
        // commits one view state event that moves the period, and the view keeps its rows. It also finds where the
        // sealed day ends. The next period starts right there, so its refresh writes the row of 2024-01-03 without
        // another look.
        assertMemoryLeak(() -> {
            currentMicros = parseFloorPartialTimestamp("2024-01-01T00:00:00.000000Z");
            createBase();
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH EVERY 1h PERIOD (LENGTH 1d) AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("""
                    INSERT INTO base VALUES
                    ('a', 1.0, '2024-01-01T00:10:00.000000Z'),
                    ('b', 2.0, '2024-01-02T00:10:00.000000Z'),
                    ('c', 3.0, '2024-01-03T00:10:00.000000Z')
                    """);
            drainWalQueue();
            currentMicros = parseFloorPartialTimestamp("2024-01-02T12:00:00.000000Z");
            final TableToken viewToken = engine.verifyTableName("price_1h");
            engine.getMatViewStateStore().enqueueIncrementalRefresh(viewToken);
            drainWalAndMatViewQueues();
            execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-01-02T00:00:00.000000Z' TO '2024-01-02T23:59:59.000000Z'");
            drainWalAndMatViewQueues();
            final String expectedRows = """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    """;
            assertViewRows("price_1h", expectedRows);
            Assert.assertEquals(ts("2024-01-02T00:00:00"), getViewState(viewToken).getLastPeriodHi());
            seal("price_1h", "2024-01-02");

            final long viewTxns = walTxnCount("price_1h");
            currentMicros = parseFloorPartialTimestamp("2024-01-03T00:00:00.000000Z");
            engine.getMatViewStateStore().enqueueRangeRefresh(viewToken, Numbers.LONG_NULL, ts("2024-01-03T00:00:00") - 1);
            drainWalAndMatViewQueues();
            assertViewTxns("price_1h", viewTxns, """
                    minTimestamp\tmaxTimestamp\trowCount
                    \t\tnull
                    """);
            Assert.assertEquals(ts("2024-01-03T00:00:00"), getViewState(viewToken).getLastPeriodHi());
            assertViewRows("price_1h", expectedRows);
            assertViewValid("price_1h");

            final long nextPeriodViewTxns = walTxnCount("price_1h");
            currentMicros = parseFloorPartialTimestamp("2024-01-04T00:00:00.000000Z");
            engine.getMatViewStateStore().enqueueRangeRefresh(viewToken, Numbers.LONG_NULL, ts("2024-01-04T00:00:00") - 1);
            runRefreshJob(0);
            drainWalQueue();
            assertViewTxns("price_1h", nextPeriodViewTxns, """
                    minTimestamp\tmaxTimestamp\trowCount
                    2024-01-03T00:00:00.000000Z\t2024-01-03T00:00:00.000000Z\t1
                    \t\tnull
                    """);
            Assert.assertEquals(ts("2024-01-04T00:00:00"), getViewState(viewToken).getLastPeriodHi());
            assertViewRows("price_1h", expectedRows + "2024-01-03T00:00:00.000000Z\tc\t3.0\n");
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testPeriodTimerRefreshOpensNoViewReaderWithoutReadOnlyPartition() throws Exception {
        // As testRefreshOpensNoViewReaderWithoutReadOnlyPartition(), for the refresh of a period that the timer of a
        // period view completes.
        assertMemoryLeak(() -> {
            currentMicros = parseFloorPartialTimestamp("2024-01-02T12:00:00.000000Z");
            createBase();
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH EVERY 1h PERIOD (LENGTH 1d) AS (" + VIEW_SQL + ") PARTITION BY DAY");
            insertFourDays("base");
            drainWalQueue();
            final TableToken viewToken = engine.verifyTableName("price_1h");
            engine.getMatViewStateStore().enqueueIncrementalRefresh(viewToken);
            runRefreshJob(1);
            drainWalQueue();
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    """);

            currentMicros = parseFloorPartialTimestamp("2024-01-03T00:00:00.000000Z");
            engine.getMatViewStateStore().enqueueRangeRefresh(viewToken, Numbers.LONG_NULL, ts("2024-01-03T00:00:00") - 1);
            runRefreshJob(0);
            drainWalQueue();
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    """);
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testPeriodViewSkipsSealedPartition() throws Exception {
        // A period view refreshes the complete periods: all four days, at a clock on 2024-01-05.
        assertMemoryLeak(() -> {
            currentMicros = parseFloorPartialTimestamp("2024-01-05T12:00:00.000000Z");
            createBase();
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH IMMEDIATE PERIOD (LENGTH 1d) AS (" + VIEW_SQL + ") PARTITION BY DAY");
            insertFourDays("base");
            drainWalAndMatViewQueues();
            assertViewRows("price_1h", FOUR_DAYS);
            seal("price_1h", "2024-01-02");
            final long viewTxns = walTxnCount("price_1h");

            insertLateRowsIntoDaysTwoAndThree();
            drainWalAndMatViewQueues();
            assertViewTxns("price_1h", viewTxns, """
                    minTimestamp\tmaxTimestamp\trowCount
                    \t\tnull
                    2024-01-03T00:00:00.000000Z\t2024-01-03T00:00:00.000000Z\t1
                    """);
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t33.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """);
            assertViewValid("price_1h");
        });
    }

    @Test
    public void testPostSealReplaceRangeDoesNotDropPreTruncateSealedChange() throws Exception {
        // Exercises the writeTxnIndex < effectiveLastDownstreamTxnIndex check in WalTxnRangeLoader:
        // a pending change in 2023-12 before sealing 2023-12 and running FULL on the parent must survive even when
        // another partition (2023-11) is sealed after FULL and a later REPLACE_RANGE commits rows into another day of
        // the already-sealed 2023-12 after that seal.
        assertMemoryLeak(() -> {
            createBase();
            execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY MONTH");
            execute("CREATE MATERIALIZED VIEW price_1d REFRESH MANUAL AS (SELECT ts, sym, max(price) AS price FROM price_1h SAMPLE BY 1d) PARTITION BY DAY");
            execute("""
                    INSERT INTO base VALUES
                        ('a', 0.5, '2023-11-15T00:10:00.000000Z'),
                        ('b', 1.0, '2023-12-01T00:10:00.000000Z'),
                        ('c', 2.0, '2023-12-15T00:10:00.000000Z'),
                        ('d', 3.0, '2024-01-01T00:10:00.000000Z')
                    """);
            drainParentAndChild();
            execute("REFRESH MATERIALIZED VIEW price_1d INCREMENTAL");
            drainParentAndChild();

            final TableToken parentToken = engine.verifyTableName("price_1h");
            final long parentTxnBeforeLateRow = engine.getTableSequencerAPI().lastTxn(parentToken);

            // Pending change in 2023-12 (applied to parent, not yet refreshed into child).
            execute("INSERT INTO base VALUES ('b', 9.5, '2023-12-01T00:20:00.000000Z')");
            drainParentAndChild();
            seal("price_1h", "2023-12", ts("2023-12-01T00:00:00"));
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainParentAndChild();
            seal("price_1h", "2023-11", ts("2023-11-01T00:00:00"));

            // Commit a REPLACE_RANGE into another day of already-sealed 2023-12 after the 2023-11 seal.
            commitReplaceRange("price_1h", "2023-12-15T00:00:00", "2023-12-16T00:00:00", "2023-12-15T00:00:00");
            drainWalQueue();

            // Verify the scan itself keeps all of 2023-12 in truncateKeptIntervals; without the
            // writeTxnIndex < effectiveLastDownstreamTxnIndex check, the post-seal REPLACE_RANGE drops 2023-12.
            final LongList expectedKept = new LongList();
            expectedKept.add(ts("2023-12-01T00:00:00"), ts("2024-01-01T00:00:00") - 1);
            try (WalTxnRangeLoader loader = new WalTxnRangeLoader(configuration); Path path = new Path()) {
                final LongList scanned = new LongList();
                loader.load(engine, path, parentToken, scanned, parentTxnBeforeLateRow, engine.getTableSequencerAPI().lastTxn(parentToken));
                Assert.assertTrue(loader.hasTruncate());
                TestUtils.assertEquals(expectedKept, loader.getTruncateKeptIntervals());
            }

            execute("REFRESH MATERIALIZED VIEW price_1d INCREMENTAL");
            drainParentAndChild();

            assertViewRows("price_1d", """
                    ts\tsym\tprice
                    2023-11-15T00:00:00.000000Z\ta\t0.5
                    2023-12-01T00:00:00.000000Z\tb\t9.5
                    2023-12-15T00:00:00.000000Z\tc\t2.0
                    2024-01-01T00:00:00.000000Z\td\t3.0
                    """);
            assertViewValid("price_1d");
            assertViewCaughtUp("price_1d");
        });
    }

    @Test
    public void testRefreshAfterDropOfNewestSealedDayFindsLowerEnd() throws Exception {
        // 2024-01-01 and 2024-01-03 are sealed, and a refresh of 2024-01-04 found where the latter ends. Once
        // 2024-01-03 is dropped, a refresh of 2024-01-02 looks, as it starts before that end, and finds that the sealed
        // zone ends with 2024-01-01 now. So the next one of the day needs no look, and one that reaches 2024-01-01
        // leaves it out.
        assertMemoryLeak(() -> {
            createBaseAndView();
            seal("price_1h", "2024-01-01");
            seal("price_1h", "2024-01-03");
            assertRefresh("price_1h", "INSERT INTO base VALUES ('d', 40.0, '2024-01-04T00:20:00.000000Z')", 1, walTxn("2024-01-04T00:00:00", 1));
            execute("ALTER MATERIALIZED VIEW price_1h DROP PARTITION LIST '2024-01-03'");
            drainWalQueue();

            final String dayTwo = walTxn("2024-01-02T00:00:00", 1);
            assertRefresh("price_1h", "INSERT INTO base VALUES ('b', 20.0, '2024-01-02T00:20:00.000000Z')", 1, dayTwo);
            assertRefresh("price_1h", "INSERT INTO base VALUES ('b', 21.0, '2024-01-02T00:30:00.000000Z')", 0, dayTwo);
            assertRefresh(
                    "price_1h",
                    "INSERT INTO base VALUES ('a', 10.0, '2024-01-01T00:20:00.000000Z'), ('b', 22.0, '2024-01-02T00:40:00.000000Z')",
                    1,
                    dayTwo
            );
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t22.0
                    2024-01-04T00:00:00.000000Z\td\t40.0
                    """);
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testRefreshAroundSealedDayLeavesItOutNext() throws Exception {
        // A refresh of 2024-01-01 alone and one of 2024-01-04 alone, neither of which reaches the sealed 2024-01-02.
        // The first starts before the sealed day, so it looks for read-only partitions. The second starts past the end
        // of the day, which the refreshes before it found, so it does not. The refresh after each reaches the sealed
        // day, looks again, and leaves it out.
        assertMemoryLeak(() -> {
            createBaseAndView();
            seal("price_1h", "2024-01-02");
            execute("INSERT INTO base VALUES ('a', 11.0, '2024-01-01T00:20:00.000000Z')");
            drainWalQueue();
            runRefreshJob(1);
            drainWalQueue();
            assertRefreshLeavesSealedDayOut(20);

            execute("INSERT INTO base VALUES ('d', 44.0, '2024-01-04T00:20:00.000000Z')");
            drainWalQueue();
            runRefreshJob(0);
            drainWalQueue();
            assertRefreshLeavesSealedDayOut(30);
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t11.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t30.0
                    2024-01-04T00:00:00.000000Z\td\t44.0
                    """);
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testRefreshAtEndOfSealedZoneOfEachUnit() throws Exception {
        // For each partition unit, a refresh of the view's newest partition finds where the sealed one ends. As in
        // testBackfillAtEdgesOfSealedPartitionOfEachUnit(), the unit alone tells. A refresh of the first timestamp
        // after the sealed partition writes its row without a look. One of the partition's last timestamp looks, and
        // writes nothing.
        assertMemoryLeak(() -> {
            for (String[] sealedPartition : PARTITION_OF_EACH_UNIT) {
                final long lo = ts(sealedPartition[1]);
                final long hi = ts(sealedPartition[2]);
                createViewWithSealedPartition(sealedPartition[0], lo, null);
                assertRefresh("v", "INSERT INTO base VALUES ('x', 10.0, '2029-06-15T00:00:01.000000Z')", 1, walTxn("2029-06-15T00:00:01", 1));
                assertRefresh("v", "INSERT INTO base VALUES ('x', 20.0, '" + tsLiteral(hi) + "')", 0, walTxn(sealedPartition[2], 1));
                assertRefresh("v", "INSERT INTO base VALUES ('x', 30.0, '" + tsLiteral(hi - 1) + "')", 1, "");
                assertViewRows("v", """
                        sym\tprice\tts
                        a\t1.0\t2020-06-15T00:00:00.000000Z
                        b\t2.0\t%s
                        x\t20.0\t%s
                        c\t3.0\t2029-06-15T00:00:00.000000Z
                        x\t10.0\t2029-06-15T00:00:01.000000Z
                        """.formatted(tsLiteral(lo), tsLiteral(hi)));
                assertViewValid("v");
                assertViewCaughtUp("v");
                execute("DROP MATERIALIZED VIEW v");
                execute("DROP TABLE base");
                drainWalQueue();
            }
        });
    }

    @Test
    public void testRefreshBehindAppliedDropSkipsSealedPartition() throws Exception {
        // The last transaction that the view's WAL applied is the DROP PARTITION of another day. Only a statement that
        // still waits in the view's WAL makes a refresh recompute the sealed day, so the refresh of a late row of
        // 2024-01-02 leaves it out.
        assertMemoryLeak(() -> {
            createBaseAndView();
            seal("price_1h", "2024-01-02");
            execute("ALTER MATERIALIZED VIEW price_1h DROP PARTITION LIST '2024-01-01'");
            drainWalQueue();
            final long viewTxns = walTxnCount("price_1h");

            execute("INSERT INTO base VALUES ('b', 22.0, '2024-01-02T00:20:00.000000Z')");
            drainWalAndMatViewQueues();
            assertViewTxns("price_1h", viewTxns, """
                    minTimestamp\tmaxTimestamp\trowCount
                    \t\tnull
                    \t\tnull
                    """);
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """);
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testRefreshBehindUnappliedDropAmongRefreshCommits() throws Exception {
        // Four refreshes run, each of late rows into the sealed 2024-01-02 and into 2024-01-03, while the view's WAL
        // applies nothing. After the first one, which leaves the sealed day out, the DROP PARTITION of the day joins their
        // commits, in their WAL or in one of its own. It keeps waiting there, so each of the other three finds it behind
        // ever more commits, and writes both days. Once all of it applied, the view has the rows of its SQL.
        assertMemoryLeak(() -> {
            for (boolean isDropInOwnWal : new boolean[]{false, true}) {
                createBaseAndView();
                seal("price_1h", "2024-01-02");
                final TableToken viewToken = engine.verifyTableName("price_1h");
                final long viewTxns = walTxnCount("price_1h");
                for (int minute : new int[]{20, 30, 40, 50}) {
                    if (minute == 30) {
                        // the statement takes a WAL of its own while the refreshes' WAL writer is busy
                        try (WalWriter ignored = isDropInOwnWal ? engine.getWalWriter(viewToken) : null) {
                            execute("ALTER MATERIALIZED VIEW price_1h DROP PARTITION LIST '2024-01-02'");
                        }
                    }
                    insertLateRows(engine, sqlExecutionContext, minute);
                    applyBaseWal();
                    drainMatViewQueue(engine);
                }
                assertQuery("SELECT walId, minTimestamp, maxTimestamp, rowCount FROM wal_transactions('price_1h') WHERE sequencerTxn > " + viewTxns)
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("""
                                walId\tminTimestamp\tmaxTimestamp\trowCount
                                1\t\t\tnull
                                1\t2024-01-03T00:00:00.000000Z\t2024-01-03T00:00:00.000000Z\t1
                                %d\t\t\tnull
                                1\t\t\tnull
                                1\t2024-01-02T00:00:00.000000Z\t2024-01-03T00:00:00.000000Z\t2
                                1\t\t\tnull
                                1\t2024-01-02T00:00:00.000000Z\t2024-01-03T00:00:00.000000Z\t2
                                1\t\t\tnull
                                1\t2024-01-02T00:00:00.000000Z\t2024-01-03T00:00:00.000000Z\t2
                                """.formatted(isDropInOwnWal ? 2 : 1));

                drainWalAndMatViewQueues();
                assertViewRows("price_1h", fourDays(50, 50));
                assertSqlEquals("price_1h ORDER BY ts, sym", "(" + VIEW_SQL + ") ORDER BY ts, sym");
                assertViewValid("price_1h");
                assertViewCaughtUp("price_1h");
                execute("DROP MATERIALIZED VIEW price_1h");
                execute("DROP TABLE base");
                drainWalAndMatViewQueues();
            }
        });
    }

    @Test
    public void testRefreshBehindUnappliedDropRecomputesSealedPartition() throws Exception {
        // DROP PARTITION and a REFRESH ... RANGE right after it are the repair path of a sealed day. The refresh job can
        // run before the view's WAL applies the drop, while the view's _txn still lists the sealed partition. The drop
        // applies first, so a refresh of any kind that left the day out would lose its rows.
        assertMemoryLeak(() -> {
            // A fixed clock keeps the view's refresh timestamps, and so its status, deterministic.
            currentMicros = parseFloorPartialTimestamp("2024-01-05T00:00:00.000000Z");
            for (String refresh : new String[]{"RANGE FROM '2024-01-02' TO '2024-01-03'", "FULL", "INCREMENTAL"}) {
                createBaseAndView();
                seal("price_1h", "2024-01-02");
                execute("ALTER MATERIALIZED VIEW price_1h DROP PARTITION LIST '2024-01-02'");
                execute("INSERT INTO base VALUES ('b', 22.0, '2024-01-02T00:20:00.000000Z')");
                applyBaseWal();
                final TableToken viewToken = engine.verifyTableName("price_1h");
                final SeqTxnTracker viewTracker = engine.getTableSequencerAPI().getTxnTracker(viewToken);
                Assert.assertTrue("the drop must wait in the view's WAL", viewTracker.getWriterTxn() < viewTracker.getSeqTxn());
                execute("REFRESH MATERIALIZED VIEW price_1h " + refresh);
                drainMatViewQueue(engine);
                Assert.assertTrue("the drop must wait in the view's WAL", viewTracker.getWriterTxn() < viewTracker.getSeqTxn());
                drainWalAndMatViewQueues();
                assertViewRows("price_1h", """
                        ts\tsym\tprice
                        2024-01-01T00:00:00.000000Z\ta\t1.0
                        2024-01-02T00:00:00.000000Z\tb\t22.0
                        2024-01-03T00:00:00.000000Z\tc\t3.0
                        2024-01-04T00:00:00.000000Z\td\t4.0
                        """);
                assertPartitions("price_1h", """
                        name\treadOnly
                        2024-01-01\tfalse
                        2024-01-02\tfalse
                        2024-01-03\tfalse
                        2024-01-04\tfalse
                        """);
                assertViewValid("price_1h");
                assertViewCaughtUp("price_1h");
                execute("DROP MATERIALIZED VIEW price_1h");
                execute("DROP TABLE base");
                drainWalAndMatViewQueues();
            }
        });
    }

    @Test
    public void testRefreshFollowsSealAndDropPastSealedZone() throws Exception {
        // 2024-01-01 is sealed, and a refresh of 2024-01-03 and 2024-01-04 found where it ends, so the next one of the
        // two days needs no look. A seal of 2024-01-03 applies: the refreshes of both days look, and leave the sealed
        // one out, while those of 2024-01-04 need no look again. 2024-01-02, between the sealed days, starts before the
        // end of the newest one, so its refresh looks, and writes it. Then both sealed days are dropped. A refresh of
        // 2024-01-04 still starts past the end that the last look found. One of 2024-01-03 looks, finds no read-only
        // partition, and writes the day, and from then on no refresh looks.
        assertMemoryLeak(() -> {
            createBaseAndView();
            seal("price_1h", "2024-01-01");
            final String dayTwo = walTxn("2024-01-02T00:00:00", 1);
            final String dayThree = walTxn("2024-01-03T00:00:00", 1);
            final String dayFour = walTxn("2024-01-04T00:00:00", 1);
            final String daysThreeAndFour = walTxn("2024-01-03T00:00:00", "2024-01-04T00:00:00", 2);
            assertRefresh("price_1h", insertDaysThreeAndFourSql(20), 1, daysThreeAndFour);
            assertRefresh("price_1h", insertDaysThreeAndFourSql(25), 0, daysThreeAndFour);

            seal("price_1h", "2024-01-03");
            assertRefresh("price_1h", insertDaysThreeAndFourSql(30), 1, dayFour);
            assertRefresh("price_1h", insertDaysThreeAndFourSql(35), 1, dayFour);
            assertRefresh("price_1h", "INSERT INTO base VALUES ('d', 40.0, '2024-01-04T00:40:00.000000Z')", 0, dayFour);
            assertRefresh("price_1h", "INSERT INTO base VALUES ('b', 40.0, '2024-01-02T00:40:00.000000Z')", 1, dayTwo);
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t40.0
                    2024-01-03T00:00:00.000000Z\tc\t25.0
                    2024-01-04T00:00:00.000000Z\td\t40.0
                    """);

            execute("ALTER MATERIALIZED VIEW price_1h DROP PARTITION LIST '2024-01-01', '2024-01-03'");
            drainWalQueue();
            assertRefresh("price_1h", "INSERT INTO base VALUES ('d', 45.0, '2024-01-04T00:45:00.000000Z')", 0, dayFour);
            assertRefresh("price_1h", "INSERT INTO base VALUES ('c', 50.0, '2024-01-03T00:50:00.000000Z')", 1, dayThree);
            assertRefresh("price_1h", "INSERT INTO base VALUES ('b', 50.0, '2024-01-02T00:50:00.000000Z')", 0, dayTwo);
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-02T00:00:00.000000Z\tb\t50.0
                    2024-01-03T00:00:00.000000Z\tc\t50.0
                    2024-01-04T00:00:00.000000Z\td\t45.0
                    """);
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testRefreshIntoSealedPartitionOfViewCreatedByQuestDB833() throws Exception {
        // QuestDB 8.2.3 to 8.3.3 made the timestamp and the symbols of a view upsert keys, and no later version removes
        // them. View v of a data directory that a QuestDB 8.3.3 server wrote gets late base rows for its sealed
        // 2024-01-02 and for 2024-01-03, and a refresh of each kind writes both days: while the seal waits in the view's
        // WAL, while the drop of the other day waits there, and while queries hold every reader of the view. The apply
        // skips the sealed day, and the view is up to date everywhere else.
        assumeTimestampOfQuestDB833();
        assertMemoryLeak(() -> {
            for (String refresh : new String[]{"INCREMENTAL", "FULL", "RANGE FROM '2024-01-01' TO '2024-01-05'"}) {
                for (String cause : new String[]{"unapplied seal", "unapplied drop", "busy readers"}) {
                    runOnDataOfQuestDB833((node, context) -> {
                        final boolean isIncremental = refresh.equals("INCREMENTAL");
                        if (!isIncremental) {
                            node.execute("ALTER MATERIALIZED VIEW v SET REFRESH MANUAL", context);
                        }
                        if (!cause.equals("unapplied seal")) {
                            appendPartitionEvent(node, "v", SEAL_TXN_TYPE, ts("2024-01-02T00:00:00"));
                        }
                        drainWalQueue(node);
                        insertLateRows(node, context, 20);
                        applyBaseWal(node);
                        switch (cause) {
                            case "unapplied seal" ->
                                    appendPartitionEvent(node, "v", SEAL_TXN_TYPE, ts("2024-01-02T00:00:00"));
                            case "unapplied drop" ->
                                    node.execute("ALTER MATERIALIZED VIEW v DROP PARTITION LIST '2024-01-03'", context);
                            default -> failViewReaders();
                        }
                        if (!isIncremental) {
                            node.execute("REFRESH MATERIALIZED VIEW v " + refresh, context);
                        }
                        assertRefreshSkipsSealedDay(node, context, "v", "2024-01-02", fourDays(2, 20));
                    });
                }
            }
        });
    }

    @Test
    public void testRefreshIntoSealedZoneStartsAtItsFirstBucket() throws Exception {
        // A view of 100 hours, partitioned by hour and sealed but for the last two. A late batch has a row at the last
        // timestamp of the newest sealed hour and one at the first timestamp after it, and the refresh writes the latter
        // alone. It reads the read-only flags of the last three hours to find where the sealed zone ends, and then the one
        // of the hour that its first bucket starts in, to leave that hour out, but none of the 97 before it. That bucket
        // starts at the first timestamp of the hour, or with SAMPLE BY 30m in the middle of the hour.
        // The second late batch has a row in the view's first hour, and one in the hour before, where the view has no
        // partition yet. No partition starts at or before its first bucket, so the refresh begins with the view's first
        // hour. After the flags of the last three hours, it reads the one of that hour, to leave it out, and the one of
        // the second hour, where it stops. It writes the hour before alone.
        assertMemoryLeak(() -> {
            for (String bucket : new String[]{"1h", "30m"}) {
                createBase();
                execute("CREATE MATERIALIZED VIEW v AS (" + VIEW_SQL.replace("1h", bucket) + ") PARTITION BY HOUR");
                execute("INSERT INTO base SELECT 'a', x, timestamp_sequence('2024-01-01', 3_600_000_000L) FROM long_sequence(100)");
                drainWalAndMatViewQueues();
                final LocalDateTime firstHour = LocalDateTime.parse("2024-01-01T00:00:00");
                for (int i = 0; i < 98; i++) {
                    appendPartitionEvent("v", SEAL_TXN_TYPE, ts(firstHour.plusHours(i)));
                }
                drainWalQueue();
                assertQuery("SELECT readOnly, count() FROM table_partitions('v') ORDER BY readOnly")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                readOnly\tcount
                                false\t2
                                true\t98
                                """);

                assertRefreshReadsFlags(
                        "INSERT INTO base VALUES ('a', 0.5, '" + tsLiteral(ts("2024-01-05T02:00:00") - 1) + "'), ('b', 0.5, '2024-01-05T02:00:00')",
                        4,
                        walTxn("2024-01-05T02:00:00", 2)
                );
                assertRefreshReadsFlags(
                        "INSERT INTO base VALUES ('a', 0.5, '2023-12-31T23:10:00'), ('b', 0.5, '2024-01-01T00:10:00')",
                        5,
                        walTxn("2023-12-31T23:00:00", 1)
                );
                assertViewValid("v");
                assertViewCaughtUp("v");
                execute("DROP MATERIALIZED VIEW v");
                execute("DROP TABLE base");
                drainWalQueue();
            }
        });
    }

    @Test
    public void testRefreshLooksAgainAfterBusyViewReader() throws Exception {
        // Queries hold every pooled reader of the view while it builds and while a FULL refresh rebuilds it. No refresh
        // has looked for read-only partitions yet, so both ask for a reader, and both go on without one: the view
        // builds, and the FULL truncates it and rebuilds it without the day its base dropped. The next refresh gets a
        // reader and finds no read-only partition, and the one after it needs none.
        assertMemoryLeak(() -> {
            createBase();
            execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY DAY");
            insertFourDays("base");
            drainWalQueue();
            failViewReaders();
            runRefreshJob(1);
            drainWalQueue();
            assertViewRows("price_1h", FOUR_DAYS);

            execute("ALTER TABLE base DROP PARTITION LIST '2024-01-01'");
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            assertAppliedTruncates("price_1h", 0, 1, () -> {
                runRefreshJob(1);
                drainWalQueue();
            });
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """);
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");

            viewReaderFailure.set(null);
            assertRefreshWritesBothDays(20, 1);
            assertRefreshWritesBothDays(30, 0);
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-02T00:00:00.000000Z\tb\t30.0
                    2024-01-03T00:00:00.000000Z\tc\t30.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """);
        });
    }

    @Test
    public void testRefreshOfManyPartitionsLeavesNoIdleViewReader() throws Exception {
        // A refresh of a view with 300 partitions, none of them read-only, opens no reader of the view, so the pool
        // keeps none open either, with the files of a view that nobody queries.
        assertMemoryLeak(() -> {
            createBase();
            execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY HOUR");
            execute("INSERT INTO base SELECT 'a', x, timestamp_sequence('2024-01-01', 3_600_000_000L) FROM long_sequence(300)");
            drainWalQueue();
            runRefreshJob(1);
            drainWalQueue();
            engine.releaseAllReaders();

            // the last hour
            execute("INSERT INTO base VALUES ('a', 1000.0, '2024-01-13T11:20:00.000000Z')");
            drainWalQueue();
            runRefreshJob(0);
            drainWalQueue();
            assertQuery("SELECT count() FROM reader_pool() WHERE table_name = 'price_1h'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n0\n");
            assertQuery("SELECT count() FROM table_partitions('price_1h')")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n300\n");
            assertSqlEquals("price_1h ORDER BY ts, sym", "(" + VIEW_SQL + ") ORDER BY ts, sym");
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testRefreshOfSplitDayStartsAtSealedLastPart() throws Exception {
        // 2024-01-01 is split right after 20:00, and its last part is sealed. The refresh of a late row in that part
        // writes nothing. It reads the read-only flags of the two days after the split one and of the sealed part to find
        // where the sealed zone ends, and then the one of that part again to leave it out, but not the first part's.
        assertMemoryLeak(() -> {
            final long splitPartTimestamp = createViewWithSplitPartition();
            appendPartitionEvent("v", SEAL_TXN_TYPE, splitPartTimestamp);
            drainWalQueue();
            assertRefreshReadsFlags("INSERT INTO base VALUES ('x', 21.0, '2024-01-01T21:00:30.000000Z')", 4, "");
            assertSqlEquals("v", "SELECT * FROM base WHERE ts != '2024-01-01T21:00:30'");
            assertViewValid("v");
            assertViewCaughtUp("v");
        });
    }

    @Test
    public void testRefreshOfSplitDayWithSealedFirstPartKeepsLooking() throws Exception {
        // 2024-01-01 is split right after 20:00, and its first part is sealed. The merge of the two parts makes the
        // whole day read-only, without an event in the view's WAL. So the sealed zone ends with the day, not with the
        // part: each refresh of the writable part looks, and writes its row until CONVERT PARTITION merges the parts,
        // and nothing after that. A refresh of the next day needs no look, neither before the merge nor after it.
        assertMemoryLeak(() -> {
            createViewWithSplitPartition();
            appendPartitionEvent("v", SEAL_TXN_TYPE, ts("2024-01-01T00:00:00"));
            drainWalQueue();
            assertRefresh("v", "INSERT INTO base VALUES ('x', 1.0, '2024-01-01T21:00:30.000000Z')", 1, walTxn("2024-01-01T21:00:30", 1));
            assertRefresh("v", "INSERT INTO base VALUES ('x', 2.0, '2024-01-01T21:01:30.000000Z')", 1, walTxn("2024-01-01T21:01:30", 1));
            assertRefresh("v", "INSERT INTO base VALUES ('x', 3.0, '2024-01-02T02:00:00.000000Z')", 0, walTxn("2024-01-02T02:00:00", 1));

            execute("ALTER MATERIALIZED VIEW v CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();
            // 1_320 and 200 rows, and the two late ones
            assertSplitPartitions("""
                    minTimestamp\tnumRows\treadOnly
                    2024-01-01T00:00:00.000000Z\t1522\ttrue
                    2024-01-02T01:00:00.000000Z\t2\tfalse
                    2024-01-03T01:00:00.000000Z\t1\tfalse
                    """);
            assertRefresh("v", "INSERT INTO base VALUES ('x', 4.0, '2024-01-01T21:02:30.000000Z')", 1, "");
            assertRefresh("v", "INSERT INTO base VALUES ('x', 5.0, '2024-01-02T02:10:00.000000Z')", 0, walTxn("2024-01-02T02:10:00", 1));
            assertSqlEquals("v", "SELECT * FROM base WHERE ts != '2024-01-01T21:02:30'");
            assertViewValid("v");
            assertViewCaughtUp("v");
        });
    }

    @Test
    public void testRefreshOpensNoViewReaderWithoutReadOnlyPartition() throws Exception {
        // The first build of a view opens the view's reader to look for read-only partitions, and finds none. Each
        // refresh after it does without the reader, whatever triggers it and whatever changed the view before it, and
        // leaves the view with the rows of its SQL. A view dropped and created again starts over with its first build.
        // The last two refreshes open the reader for another reason: a REFRESH LIMIT counts from the view's newest row,
        // and a refresh across a gap between base partitions, here 2024-01-05, checks the gap for view rows.
        assertMemoryLeak(() -> {
            final String tailRow = "INSERT INTO base VALUES ('d', 0.5, '2024-01-04T00:20:00.000000Z')";
            assertRefreshOpensViewReader(0, null, tailRow, VIEW_SQL);
            assertRefreshOpensViewReader(0, null, "INSERT INTO base VALUES ('a', 0.5, '2024-01-01T00:20:00.000000Z')", VIEW_SQL);
            assertRefreshOpensViewReader(0, null, "INSERT INTO base VALUES ('b', 0.5, '2024-01-02T00:20:00.000000Z'), ('c', 0.5, '2024-01-03T00:20:00.000000Z')", VIEW_SQL);
            assertRefreshOpensViewReader(0, null, "REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-01-02T00:00' TO '2024-01-02T01:00'", VIEW_SQL);
            assertRefreshOpensViewReader(0, null, "REFRESH MATERIALIZED VIEW price_1h FULL", VIEW_SQL);
            final String maxSql = VIEW_SQL.replace("last(price)", "max(price)");
            assertRefreshOpensViewReader(0, "AS (" + maxSql + ")", tailRow, maxSql);
            assertRefreshOpensViewReader(0, "ADD COLUMN x DOUBLE", tailRow, VIEW_SQL);
            // the late row brings the day of the dropped view partition back
            assertRefreshOpensViewReader(0, "DROP PARTITION LIST '2024-01-01'", "INSERT INTO base VALUES ('a', 0.5, '2024-01-01T00:20:00.000000Z')", VIEW_SQL);
            assertRefreshOpensViewReader(1, "SET REFRESH LIMIT 1 DAY", tailRow, VIEW_SQL);
            assertRefreshOpensViewReader(1, null, "INSERT INTO base VALUES ('d', 0.5, '2024-01-04T00:20:00.000000Z'), ('f', 6.0, '2024-01-06T00:10:00.000000Z')", VIEW_SQL);
        });
    }

    @Test
    public void testRefreshPastSealedZoneNeedsNoViewReader() throws Exception {
        // As testRefreshWithoutReadOnlyPartitionNeedsNoViewReader(), for refreshes of 2024-01-04 of a view whose
        // 2024-01-02 is sealed: the first one found where the sealed day ends, so a view reader that is busy, or cannot
        // open, neither fails nor delays the ones after it.
        assertMemoryLeak(() -> {
            createBaseAndView();
            seal("price_1h", "2024-01-02");
            final String dayFour = walTxn("2024-01-04T00:00:00", 1);
            assertRefresh("price_1h", "INSERT INTO base VALUES ('d', 20.0, '2024-01-04T00:20:00.000000Z')", 1, dayFour);
            int minute = 30;
            for (boolean isRetriable : new boolean[]{true, false}) {
                failNextViewReader(isRetriable);
                assertRefresh("price_1h", "INSERT INTO base VALUES ('d', %1$d.0, '2024-01-04T00:%1$d:00.000000Z')".formatted(minute), 0, dayFour);
                Assert.assertNotNull("the refresh must not open the view's reader", viewReaderFailure.getAndSet(null));
                assertViewValid("price_1h");
                assertViewCaughtUp("price_1h");
                minute += 10;
            }
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-04T00:00:00.000000Z\td\t40.0
                    """);
        });
    }

    @Test
    public void testRefreshPastSealedZoneOpensNoViewReader() throws Exception {
        // 2024-01-02 is sealed. The first refresh after the seal opens the view's reader to look for read-only
        // partitions, and keeps where the newest one ends. A refresh that starts there or later does without the
        // reader, whatever triggers it and whatever changed the view before it. One that starts before that end looks
        // again: it leaves the sealed day out, and writes the day before it. The next one past the end does not. A view
        // with a REFRESH LIMIT opens the reader once per refresh, to count from the view's newest row. Without the
        // limit, the pool keeps no idle reader of the view.
        assertMemoryLeak(() -> {
            // A fixed clock keeps the view's refresh timestamps, and so its status, deterministic.
            currentMicros = parseFloorPartialTimestamp("2024-01-06T00:00:00.000000Z");
            createBaseAndView();
            seal("price_1h", "2024-01-02");
            final String dayFour = walTxn("2024-01-04T00:00:00", 1);
            final String daysThreeAndFour = walTxn("2024-01-03T00:00:00", "2024-01-04T00:00:00", 2);
            assertRefresh("price_1h", "INSERT INTO base VALUES ('d', 40.0, '2024-01-04T00:20:00.000000Z')", 1, dayFour);
            assertRefresh("price_1h", "INSERT INTO base VALUES ('d', 41.0, '2024-01-04T00:30:00.000000Z')", 0, dayFour);
            assertRefresh("price_1h", insertDaysThreeAndFourSql(40), 0, daysThreeAndFour);
            // the first timestamp after the sealed day, then the day's last one
            assertRefresh("price_1h", "INSERT INTO base VALUES ('c', 29.0, '2024-01-03T00:00:00.000000Z')", 0, walTxn("2024-01-03T00:00:00", 1));
            assertRefresh("price_1h", "INSERT INTO base VALUES ('b', 29.0, '" + tsLiteral(ts("2024-01-03T00:00:00") - 1) + "')", 1, "");
            // a new partition
            final String dayFive = walTxn("2024-01-05T00:00:00", 1);
            assertRefresh("price_1h", "INSERT INTO base VALUES ('e', 5.0, '2024-01-05T00:10:00.000000Z')", 0, dayFive);

            assertRefresh("price_1h", "REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-01-03T00:00' TO '2024-01-04T23:00'", 0, daysThreeAndFour);
            assertRefresh("price_1h", "REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-01-02T00:00' TO '2024-01-04T23:00'", 1, daysThreeAndFour);
            assertRefresh("price_1h", "INSERT INTO base VALUES ('e', 6.0, '2024-01-05T00:15:00.000000Z')", 0, dayFive);

            execute("ALTER MATERIALIZED VIEW price_1h ADD COLUMN x DOUBLE");
            drainWalQueue();
            assertRefresh("price_1h", "INSERT INTO base VALUES ('e', 7.0, '2024-01-05T00:20:00.000000Z')", 0, dayFive);
            execute("ALTER MATERIALIZED VIEW price_1h DROP PARTITION LIST '2024-01-01'");
            drainWalQueue();
            assertRefresh("price_1h", "INSERT INTO base VALUES ('e', 8.0, '2024-01-05T00:25:00.000000Z')", 0, dayFive);
            // the day before the sealed one
            assertRefresh("price_1h", "INSERT INTO base VALUES ('a', 10.0, '2024-01-01T00:20:00.000000Z')", 1, walTxn("2024-01-01T00:00:00", 1));
            assertRefresh("price_1h", "INSERT INTO base VALUES ('e', 9.0, '2024-01-05T00:30:00.000000Z')", 0, dayFive);
            execute("ALTER MATERIALIZED VIEW price_1h AS (" + VIEW_SQL.replace("last(price)", "max(price)") + ")");
            drainWalQueue();
            assertRefresh("price_1h", "INSERT INTO base VALUES ('e', 1.0, '2024-01-05T00:35:00.000000Z')", 0, dayFive);

            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 DAY");
            drainWalAndMatViewQueues();
            assertRefresh("price_1h", "INSERT INTO base VALUES ('e', 2.0, '2024-01-05T00:40:00.000000Z')", 1, dayFive);
            assertRefresh("price_1h", "INSERT INTO base VALUES ('e', 3.0, '2024-01-05T00:45:00.000000Z')", 1, dayFive);
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 0 HOURS");
            drainWalAndMatViewQueues();
            engine.releaseAllReaders();
            assertRefresh("price_1h", "INSERT INTO base VALUES ('e', 4.0, '2024-01-05T00:50:00.000000Z')", 0, dayFive);
            assertQuery("SELECT count() FROM reader_pool() WHERE table_name = 'price_1h'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n0\n");

            // the last price of each day, and, after the ALTER, the highest one of 2024-01-05
            assertViewRows("SELECT ts, sym, price FROM price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t10.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t40.0
                    2024-01-04T00:00:00.000000Z\td\t40.0
                    2024-01-05T00:00:00.000000Z\te\t9.0
                    """);
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testRefreshPublishesStartOfItsLowestBucket() throws Exception {
        // A refresh commits its range in batches. A storage policy that sealed a partition between two of them would lose
        // the rows of the later ones, so it first asks the view, see MatViewState.hasRunningRefreshBelow(). After each
        // commit, the view reports the lowest bucket that the refresh replaces, whatever started the refresh. A REFRESH
        // LIMIT whose boundary lies far below that bucket does not lower it. The last refresh, a RANGE under that limit,
        // publishes no frozen-zone floor. It leaves out the sealed 2024-01-02, so it replaces two ranges, and the view
        // reports the start of the first one until the refresh ends.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_ROWS_PER_QUERY_ESTIMATE, 1);
        setProperty(PropertyKey.CAIRO_MAT_VIEW_INSERT_AS_SELECT_BATCH_SIZE, 1);
        assertMemoryLeak(() -> {
            createBaseAndView();
            final String lateRows = "INSERT INTO base VALUES ('b', 22.0, '2024-01-02T03:20:00.000000Z'), ('c', 33.0, '2024-01-03T05:20:00.000000Z')";
            assertRunningRefreshLo("2024-01-02T03:00:00", lateRows);
            assertRunningRefreshLo("2024-01-02T03:00:00", "REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-01-02T03:20' TO '2024-01-03T05:20'");
            assertRunningRefreshLo("2024-01-01T00:00:00", "REFRESH MATERIALIZED VIEW price_1h FULL");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 30 DAYS");
            drainWalAndMatViewQueues();
            assertRunningRefreshLo("2024-01-02T03:00:00", lateRows);
            seal("price_1h", "2024-01-02");
            assertRunningRefreshLo("2024-01-01T00:00:00", "REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-01-01T00:00' TO '2024-01-03T05:20'");
        });
    }

    @Test
    public void testRefreshReadsViewWalUpToUnappliedDrop() throws Exception {
        // The view's unapplied transactions lie in three WALs when a late row of the sealed 2024-01-02 is refreshed. The
        // refresh reads them to find a statement, and no further than the first one: behind the DROP PARTITION of the day
        // in WAL 1, it opens the event file of that WAL alone, and writes the day. When WAL 1 holds a seal instead, it opens
        // the event files of all three, and leaves the day out.
        final ViewFileOpensFacade ff = new ViewFileOpensFacade();
        assertMemoryLeak(ff, () -> {
            for (boolean isDropped : new boolean[]{true, false}) {
                createBaseAndView();
                seal("price_1h", "2024-01-02");
                final TableToken viewToken = engine.verifyTableName("price_1h");
                final long viewTxns = walTxnCount("price_1h");
                if (isDropped) {
                    execute("ALTER MATERIALIZED VIEW price_1h DROP PARTITION LIST '2024-01-02'");
                } else {
                    appendSeal("price_1h", "2024-01-01");
                }
                // each seal takes the idle WAL writer with the lowest id
                try (WalWriter ignored1 = engine.getWalWriter(viewToken)) {
                    appendSeal("price_1h", "2024-01-03");
                    try (WalWriter ignored2 = engine.getWalWriter(viewToken)) {
                        appendSeal("price_1h", "2024-01-04");
                    }
                }
                assertQuery("SELECT walId FROM wal_transactions('price_1h') WHERE sequencerTxn > " + viewTxns)
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("walId\n1\n2\n3\n");

                execute("INSERT INTO base VALUES ('b', 22.0, '2024-01-02T00:20:00.000000Z')");
                applyBaseWal();
                ff.ofView("price_1h");
                ff.eventOpens.set(0);
                drainMatViewQueue(engine);
                Assert.assertEquals("opens of the view's _event files", isDropped ? 1 : 3, ff.eventOpens.get());
                assertViewTxns("price_1h", viewTxns + 3, isDropped ? """
                        minTimestamp\tmaxTimestamp\trowCount
                        \t\tnull
                        2024-01-02T00:00:00.000000Z\t2024-01-02T00:00:00.000000Z\t1
                        """ : """
                        minTimestamp\tmaxTimestamp\trowCount
                        \t\tnull
                        \t\tnull
                        """);

                drainWalAndMatViewQueues();
                assertViewRows("price_1h", fourDays(isDropped ? 22 : 2, 3));
                assertViewValid("price_1h");
                assertViewCaughtUp("price_1h");
                execute("DROP MATERIALIZED VIEW price_1h");
                execute("DROP TABLE base");
                drainWalAndMatViewQueues();
            }
        });
    }

    @Test
    public void testRefreshWithoutReadOnlyPartitionNeedsNoViewReader() throws Exception {
        // The first build found no read-only partition in the view, so the refreshes after it need no reader of the
        // view: one that cannot open, or a pool that queries exhaust, neither fails nor delays them.
        assertMemoryLeak(() -> {
            createBaseAndView();
            int minute = 20;
            for (boolean isRetriable : new boolean[]{false, true}) {
                insertLateRows(engine, sqlExecutionContext, minute);
                drainWalQueue();
                failNextViewReader(isRetriable);
                drainMatViewQueue(engine);
                drainWalQueue();
                assertViewValid("price_1h");
                assertViewCaughtUp("price_1h");
                assertViewRows("price_1h", fourDays(minute, minute));
                Assert.assertNotNull("the refresh must not open the view's reader", viewReaderFailure.getAndSet(null));
                minute += 10;
            }
        });
    }

    @Test
    public void testRangeRefreshRightBehindUnappliedDropRecomputesSealedPartition() throws Exception {
        // The repair of a sealed day that lacks a late base row: DROP PARTITION, and a RANGE of the day right after it. The
        // RANGE writes nothing into the view's WAL before it looks for a statement there, so the drop is the view's newest
        // transaction then. The RANGE finds it and writes the day, whose rows would go with the drop otherwise.
        assertMemoryLeak(() -> {
            // A fixed clock keeps the view's refresh timestamps, and so its status, deterministic.
            currentMicros = parseFloorPartialTimestamp("2024-01-05T00:00:00.000000Z");
            createBaseAndView();
            seal("price_1h", "2024-01-02");
            execute("INSERT INTO base VALUES ('b', 22.0, '2024-01-02T00:20:00.000000Z')");
            drainWalAndMatViewQueues();
            assertViewRows("price_1h", FOUR_DAYS);

            execute("ALTER MATERIALIZED VIEW price_1h DROP PARTITION LIST '2024-01-02'");
            final long viewTxns = walTxnCount("price_1h");
            execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-01-02T00:00' TO '2024-01-02T01:00'");
            drainMatViewQueue(engine);
            assertViewTxns("price_1h", viewTxns, """
                    minTimestamp\tmaxTimestamp\trowCount
                    2024-01-02T00:00:00.000000Z\t2024-01-02T00:00:00.000000Z\t1
                    """);

            drainWalAndMatViewQueues();
            assertViewRows("price_1h", fourDays(22, 3));
            assertPartitions("price_1h", """
                    name\treadOnly
                    2024-01-01\tfalse
                    2024-01-02\tfalse
                    2024-01-03\tfalse
                    2024-01-04\tfalse
                    """);
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testRangeRefreshSkipsSealedPartition() throws Exception {
        // A user RANGE across the sealed 2024-01-02 recomputes the days around it, with a commit on each side. A
        // RANGE inside the sealed day writes nothing, and the view stays valid without a refresh error.
        assertMemoryLeak(() -> {
            // A fixed clock keeps the view's refresh timestamps, and so its status, deterministic.
            currentMicros = parseFloorPartialTimestamp("2024-01-05T00:00:00.000000Z");
            createBase();
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL AS (" + VIEW_SQL + ") PARTITION BY DAY");
            insertFourDays("base");
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainWalAndMatViewQueues();
            assertViewRows("price_1h", FOUR_DAYS);
            seal("price_1h", "2024-01-02");

            execute("""
                    INSERT INTO base VALUES
                    ('a', 11.0, '2024-01-01T00:20:00.000000Z'),
                    ('b', 22.0, '2024-01-02T00:20:00.000000Z'),
                    ('c', 33.0, '2024-01-03T00:20:00.000000Z')
                    """);
            drainWalQueue();
            long viewTxns = walTxnCount("price_1h");
            execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-01-01T00:00:00.000000Z' TO '2024-01-05T00:00:00.000000Z'");
            drainWalAndMatViewQueues();
            assertViewTxns("price_1h", viewTxns, """
                    minTimestamp\tmaxTimestamp\trowCount
                    2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z\t1
                    2024-01-03T00:00:00.000000Z\t2024-01-04T00:00:00.000000Z\t2
                    """);
            final String expectedRows = """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t11.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t33.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """;
            assertViewRows("price_1h", expectedRows);

            viewTxns = walTxnCount("price_1h");
            execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-01-02T00:00:00.000000Z' TO '2024-01-02T12:00:00.000000Z'");
            drainWalAndMatViewQueues();
            Assert.assertEquals(viewTxns, walTxnCount("price_1h"));
            assertViewRows("price_1h", expectedRows);
            assertQuery("SELECT view_status, last_refresh_error FROM materialized_views() WHERE view_name = 'price_1h'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("view_status\tlast_refresh_error\nvalid\t\n");
        });
    }

    @Test
    public void testReplaceCommitAcrossSealedAndWritablePartitions() throws Exception {
        // The commit replaces 2024-01-02, which is sealed, and 2024-01-03, with a row in each.
        assertMemoryLeak(() -> assertReplaceCommitOverSealedPartition(
                "2024-01-02",
                "2024-01-02T00:00:00",
                "2024-01-04T00:00:00",
                new String[]{"2024-01-02T05:00:00", "2024-01-03T05:00:00"},
                """
                        ts\tsym\tprice
                        2024-01-01T00:00:00.000000Z\ta\t1.0
                        2024-01-02T00:00:00.000000Z\tb\t2.0
                        2024-01-03T05:00:00.000000Z\tx\t101.0
                        2024-01-04T00:00:00.000000Z\td\t4.0
                        """,
                """
                        name\treadOnly
                        2024-01-01\tfalse
                        2024-01-02\ttrue
                        2024-01-03\tfalse
                        2024-01-04\tfalse
                        """,
                "2024-01-01T00:00:00",
                "2024-01-04T00:00:00"
        ));
    }

    @Test
    public void testReplaceCommitOverBackfillBehindSealOfViewWithUpsertKeys() throws Exception {
        // As testBackfillBehindSealSuspendsViewWithUpsertKeys(), but a refresh's replace commit, which covers the sealed day
        // and the day after it, follows the user's row. Such a commit deletes the user's rows in its range, so the WAL apply
        // skips the row when it finds the commit behind it: the view goes on, and no alarm tells of the row. When the apply
        // gets to the row before the refresh commits, it suspends there, and a plain RESUME WAL then ends the same.
        assertMemoryLeak(() -> {
            for (boolean isAppliedBeforeRefresh : new boolean[]{false, true}) {
                createBackfillableView();
                addUpsertKeys("price_1h");
                appendSeal("price_1h", "2024-01-03");
                execute("INSERT INTO price_1h VALUES ('" + tsLiteral("2024-01-03T05:00:00") + "', 'x', 10.0)");
                if (isAppliedBeforeRefresh) {
                    drainWalQueue();
                    assertSuspendedAtReadOnlyPartition("price_1h", "2024-01-03");
                }
                commitReplaceRange("price_1h", "2024-01-03T00:00:00", "2024-01-05T00:00:00", "2024-01-03T06:00:00", "2024-01-04T06:00:00");
                final LogCapture capture = new LogCapture();
                capture.start();
                try {
                    if (isAppliedBeforeRefresh) {
                        execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
                    }
                    drainWalQueue();
                    capture.drain();
                    assertWalApplied("price_1h");
                    Assert.assertEquals(1, capture.countLoggedRE(String.format(READ_ONLY_SKIP_LOG, "I", "price_1h")));
                    Assert.assertEquals(0, capture.countLoggedRE(String.format(READ_ONLY_SKIP_LOG, "C", "price_1h")));
                } finally {
                    capture.stop();
                }
                assertViewRows("price_1h", """
                        ts\tsym\tprice
                        2024-01-01T00:00:00.000000Z\ta\t1.0
                        2024-01-02T00:00:00.000000Z\tb\t2.0
                        2024-01-03T00:00:00.000000Z\tc\t3.0
                        2024-01-04T06:00:00.000000Z\tx\t101.0
                        2024-01-09T00:00:00.000000Z\ti\t9.0
                        """);
                assertViewValid("price_1h");
                execute("DROP MATERIALIZED VIEW price_1h");
                execute("DROP TABLE base");
                drainWalAndMatViewQueues();
            }
        });
    }

    @Test
    public void testReplaceCommitOverSealedFirstPartition() throws Exception {
        // The view's first partition is sealed, and the commit replaces it and 2024-01-02, with a row in each.
        assertMemoryLeak(() -> assertReplaceCommitOverSealedPartition(
                "2024-01-01",
                "2024-01-01T00:00:00",
                "2024-01-03T00:00:00",
                new String[]{"2024-01-01T05:00:00", "2024-01-02T05:00:00"},
                """
                        ts\tsym\tprice
                        2024-01-01T00:00:00.000000Z\ta\t1.0
                        2024-01-02T05:00:00.000000Z\tx\t101.0
                        2024-01-03T00:00:00.000000Z\tc\t3.0
                        2024-01-04T00:00:00.000000Z\td\t4.0
                        """,
                """
                        name\treadOnly
                        2024-01-01\ttrue
                        2024-01-02\tfalse
                        2024-01-03\tfalse
                        2024-01-04\tfalse
                        """,
                "2024-01-01T00:00:00",
                "2024-01-04T00:00:00"
        ));
    }

    @Test
    public void testReplaceCommitOverSealedLastPartition() throws Exception {
        // The view's last partition is sealed, and the commit replaces it and 2024-01-03, with a row in each. The row
        // the apply skips is later than every row the view keeps, and does not become the view's max timestamp.
        assertMemoryLeak(() -> assertReplaceCommitOverSealedPartition(
                "2024-01-04",
                "2024-01-03T00:00:00",
                "2024-01-05T00:00:00",
                new String[]{"2024-01-03T05:00:00", "2024-01-04T05:00:00"},
                """
                        ts\tsym\tprice
                        2024-01-01T00:00:00.000000Z\ta\t1.0
                        2024-01-02T00:00:00.000000Z\tb\t2.0
                        2024-01-03T05:00:00.000000Z\tx\t100.0
                        2024-01-04T00:00:00.000000Z\td\t4.0
                        """,
                """
                        name\treadOnly
                        2024-01-01\tfalse
                        2024-01-02\tfalse
                        2024-01-03\tfalse
                        2024-01-04\ttrue
                        """,
                "2024-01-01T00:00:00",
                "2024-01-04T00:00:00"
        ));
    }

    @Test
    public void testReplaceCommitOverSealedPartitionSuspendsTableWithUpsertKeys() throws Exception {
        // As testReplaceCommitOverSealedTablePartitionLogsCritical(), for a table with upsert keys. The apply skips the
        // sealed day while the commit has no row for it. A row it does not drop, as it cannot tell where the rows of a table
        // come from: the table's WAL suspends at that commit, which changes no other day either. Once RESUME WAL FROM TXN
        // skips the commit, the table takes the next one.
        assertMemoryLeak(() -> {
            createBase();
            insertFourDays("base");
            execute("ALTER TABLE base DEDUP ENABLE UPSERT KEYS(ts, sym)");
            drainWalQueue();
            seal("base", "2024-01-02");
            commitReplaceRange("base", "2024-01-02T00:00:00", "2024-01-04T00:00:00", "2024-01-03T05:00:00");
            drainWalQueue();
            assertWalApplied("base");
            commitReplaceRange("base", "2024-01-02T00:00:00", "2024-01-05T00:00:00", "2024-01-02T05:00:00", "2024-01-03T06:00:00");
            drainWalQueue();
            assertSuspendedAtReadOnlyPartition("base", "2024-01-02");
            assertQuery("base ORDER BY ts").timestamp("ts").noLeakCheck().expectSize().returns(replaceTs("""
                    sym\tprice\tts
                    a\t1.0\t2024-01-01T00:10:00.000000Z
                    b\t2.0\t2024-01-02T00:10:00.000000Z
                    x\t100.0\t2024-01-03T05:00:00.000000Z
                    d\t4.0\t2024-01-04T00:10:00.000000Z
                    """));

            execute("ALTER TABLE base RESUME WAL FROM TXN " + nextSeqTxn("base"));
            commitReplaceRange("base", "2024-01-04T00:00:00", "2024-01-05T00:00:00", "2024-01-04T07:00:00");
            drainWalQueue();
            assertWalApplied("base");
            assertQuery("base ORDER BY ts").timestamp("ts").noLeakCheck().expectSize().returns(replaceTs("""
                    sym\tprice\tts
                    a\t1.0\t2024-01-01T00:10:00.000000Z
                    b\t2.0\t2024-01-02T00:10:00.000000Z
                    x\t100.0\t2024-01-03T05:00:00.000000Z
                    x\t100.0\t2024-01-04T07:00:00.000000Z
                    """));
        });
    }

    @Test
    public void testReplaceCommitOverSealedTablePartitionLogsCritical() throws Exception {
        // A table has no refresh job that keeps its read-only partitions out of a replace commit, so the apply's skip of
        // one logs at CRITICAL, unlike for a view. The skip itself is the same.
        assertMemoryLeak(() -> {
            createBase();
            insertFourDays("base");
            drainWalQueue();
            seal("base", "2024-01-02");
            final LogCapture capture = new LogCapture();
            capture.start();
            try {
                commitReplaceRange("base", "2024-01-02T00:00:00", "2024-01-04T00:00:00", "2024-01-02T05:00:00", "2024-01-03T05:00:00");
                drainWalQueue();
                capture.drain();
                Assert.assertEquals(1, capture.countLoggedRE(String.format(READ_ONLY_SKIP_LOG, "C", "base")));
                Assert.assertEquals(0, capture.countLoggedRE(String.format(READ_ONLY_SKIP_LOG, "I", "base")));
            } finally {
                capture.stop();
            }
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("base")));
            assertQuery("base ORDER BY ts").timestamp("ts").noLeakCheck().expectSize().returns(replaceTs("""
                    sym\tprice\tts
                    a\t1.0\t2024-01-01T00:10:00.000000Z
                    b\t2.0\t2024-01-02T00:10:00.000000Z
                    x\t101.0\t2024-01-03T05:00:00.000000Z
                    d\t4.0\t2024-01-04T00:10:00.000000Z
                    """));
        });
    }

    @Test
    public void testReplaceCommitPastSealedLastPartition() throws Exception {
        // The view's last partition is sealed, and the commit replaces it and adds 2024-01-05 after it, with a row in
        // each. The new partition becomes the last one, and its row the view's max timestamp.
        assertMemoryLeak(() -> assertReplaceCommitOverSealedPartition(
                "2024-01-04",
                "2024-01-04T00:00:00",
                "2024-01-06T00:00:00",
                new String[]{"2024-01-04T05:00:00", "2024-01-05T05:00:00"},
                """
                        ts\tsym\tprice
                        2024-01-01T00:00:00.000000Z\ta\t1.0
                        2024-01-02T00:00:00.000000Z\tb\t2.0
                        2024-01-03T00:00:00.000000Z\tc\t3.0
                        2024-01-04T00:00:00.000000Z\td\t4.0
                        2024-01-05T05:00:00.000000Z\tx\t101.0
                        """,
                """
                        name\treadOnly
                        2024-01-01\tfalse
                        2024-01-02\tfalse
                        2024-01-03\tfalse
                        2024-01-04\ttrue
                        2024-01-05\tfalse
                        """,
                "2024-01-01T00:00:00",
                "2024-01-05T05:00:00"
        ));
    }

    @Test
    public void testReplaceCommitRemovesPartitionsNextToRemotelyServedOnes() throws Exception {
        // A refresh commit that removes the view's last partition, or its first, takes the view's max or min timestamp
        // from the partition next to it. A remotely served one, as an Enterprise storage policy leaves it, has no local
        // data.parquet: the timestamps come from its _pm file, and the view is not suspended.
        assertMemoryLeak(() -> {
            createBaseAndView();
            for (String day : new String[]{"2024-01-02", "2024-01-03"}) {
                seal("price_1h", day);
                applyPartitionEvent("price_1h", REMOTE_SWITCH_TXN_TYPE, day);
                removeLocalParquet("price_1h", day);
            }

            commitReplaceRange("price_1h", "2024-01-04T00:00:00", "2024-01-05T00:00:00");
            drainWalQueue();
            assertWalApplied("price_1h");
            assertPartitions("price_1h", """
                    name\treadOnly
                    2024-01-01\tfalse
                    2024-01-02\ttrue
                    2024-01-03\ttrue
                    """);
            assertMinMaxTimestamps("price_1h", "2024-01-01T00:00:00", "2024-01-03T00:00:00");

            commitReplaceRange("price_1h", "2024-01-01T00:00:00", "2024-01-02T00:00:00");
            drainWalQueue();
            assertWalApplied("price_1h");
            assertPartitions("price_1h", """
                    name\treadOnly
                    2024-01-02\ttrue
                    2024-01-03\ttrue
                    """);
            assertMinMaxTimestamps("price_1h", "2024-01-02T00:00:00", "2024-01-03T00:00:00");

            // The next refresh commits on both sides of the remotely served partitions apply.
            commitReplaceRange("price_1h", "2024-01-01T00:00:00", "2024-01-05T00:00:00", "2024-01-01T05:00:00", "2024-01-04T05:00:00");
            drainWalQueue();
            assertWalApplied("price_1h");
            assertMinMaxTimestamps("price_1h", "2024-01-01T05:00:00", "2024-01-04T05:00:00");
            assertQuery("SELECT ts, sym, price FROM price_1h WHERE ts IN '2024-01-01' OR ts IN '2024-01-04'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(replaceTs("""
                            ts\tsym\tprice
                            2024-01-01T05:00:00.000000Z\tx\t100.0
                            2024-01-04T05:00:00.000000Z\tx\t101.0
                            """));
        });
    }

    @Test
    public void testReplaceCommitWithoutRowsOverSealedFirstPartition() throws Exception {
        // A commit without rows deletes the view's sealed first partition and 2024-01-02. Only 2024-01-02 goes, and the
        // view's min timestamp stays in the sealed partition.
        assertMemoryLeak(() -> assertReplaceCommitOverSealedPartition(
                "2024-01-01",
                "2024-01-01T00:00:00",
                "2024-01-03T00:00:00",
                new String[0],
                """
                        ts\tsym\tprice
                        2024-01-01T00:00:00.000000Z\ta\t1.0
                        2024-01-03T00:00:00.000000Z\tc\t3.0
                        2024-01-04T00:00:00.000000Z\td\t4.0
                        """,
                """
                        name\treadOnly
                        2024-01-01\ttrue
                        2024-01-03\tfalse
                        2024-01-04\tfalse
                        """,
                "2024-01-01T00:00:00",
                "2024-01-04T00:00:00"
        ));
    }

    @Test
    public void testReplaceCommitWithoutRowsOverSealedLastPartition() throws Exception {
        // A commit without rows deletes 2024-01-03 and the view's sealed last partition. Only 2024-01-03 goes, and the
        // view's max timestamp stays in the sealed partition.
        assertMemoryLeak(() -> assertReplaceCommitOverSealedPartition(
                "2024-01-04",
                "2024-01-03T00:00:00",
                "2024-01-05T00:00:00",
                new String[0],
                """
                        ts\tsym\tprice
                        2024-01-01T00:00:00.000000Z\ta\t1.0
                        2024-01-02T00:00:00.000000Z\tb\t2.0
                        2024-01-04T00:00:00.000000Z\td\t4.0
                        """,
                """
                        name\treadOnly
                        2024-01-01\tfalse
                        2024-01-02\tfalse
                        2024-01-04\ttrue
                        """,
                "2024-01-01T00:00:00",
                "2024-01-04T00:00:00"
        ));
    }

    @Test
    public void testReplaceCommitWithoutRowsOverSealedPartition() throws Exception {
        // A commit without rows deletes 2024-01-02, which is sealed, and 2024-01-03. Only 2024-01-03 goes.
        assertMemoryLeak(() -> assertReplaceCommitOverSealedPartition(
                "2024-01-02",
                "2024-01-02T00:00:00",
                "2024-01-04T00:00:00",
                new String[0],
                """
                        ts\tsym\tprice
                        2024-01-01T00:00:00.000000Z\ta\t1.0
                        2024-01-02T00:00:00.000000Z\tb\t2.0
                        2024-01-04T00:00:00.000000Z\td\t4.0
                        """,
                """
                        name\treadOnly
                        2024-01-01\tfalse
                        2024-01-02\ttrue
                        2024-01-04\tfalse
                        """,
                "2024-01-01T00:00:00",
                "2024-01-04T00:00:00"
        ));
    }

    @Test
    public void testRowExpiryCleanupSkipsDeltaActivePartitions() throws Exception {
        // A replace commit cannot apply over a delta-active partition, so a cleanup commit over one would suspend the
        // view.
        assertMemoryLeak(() -> assertRowExpiryCleanupSkipsMarkedPartitions(DELTA_SWITCH_TXN_TYPE, """
                name\tnumRows\treadOnly\tisParquet\tisRemotelyServed
                2024-01-01\t2\tfalse\tfalse\tfalse
                2024-01-02\t2\tfalse\tfalse\tfalse
                2024-01-03\t1\tfalse\tfalse\tfalse
                2024-01-04\t1\tfalse\tfalse\tfalse
                """));
    }

    @Test
    public void testRowExpiryCleanupSkipsRemotelyServedPartitions() throws Exception {
        // The survivor scan of a remotely served partition would read it from the object store.
        assertMemoryLeak(() -> assertRowExpiryCleanupSkipsMarkedPartitions(REMOTE_SWITCH_TXN_TYPE, """
                name\tnumRows\treadOnly\tisParquet\tisRemotelyServed
                2024-01-01\t2\tfalse\ttrue\ttrue
                2024-01-02\t2\tfalse\ttrue\ttrue
                2024-01-03\t1\tfalse\tfalse\tfalse
                2024-01-04\t1\tfalse\tfalse\tfalse
                """));
    }

    @Test
    public void testRowExpiryCleanupSkipsSealedPartitions() throws Exception {
        // The apply would discard a cleanup commit over a sealed partition, so every sweep would write one again.
        assertMemoryLeak(() -> assertRowExpiryCleanupSkipsMarkedPartitions(SEAL_TXN_TYPE, """
                name\tnumRows\treadOnly\tisParquet\tisRemotelyServed
                2024-01-01\t2\ttrue\tfalse\tfalse
                2024-01-02\t2\ttrue\tfalse\tfalse
                2024-01-03\t1\tfalse\tfalse\tfalse
                2024-01-04\t1\tfalse\tfalse\tfalse
                """));
    }

    @Test
    public void testRowExpiryCleanupSkipsSplitPartitionWithSealedFirstPart() throws Exception {
        assertRowExpiryCleanupSkipsSplitPartition(true);
    }

    @Test
    public void testRowExpiryCleanupSkipsSplitPartitionWithSealedLastPart() throws Exception {
        assertRowExpiryCleanupSkipsSplitPartition(false);
    }

    @Test
    public void testSealAndDropOfDayTurnViewReaderOnAndOff() throws Exception {
        // Refreshes do without the view's reader until a seal of 2024-01-02 applies. From then on, each one opens it
        // and leaves the sealed day out. Once the sealed partition is dropped, the next refresh opens the reader once
        // more, finds no read-only partition and writes the day's new row, and the one after it does without the
        // reader.
        assertMemoryLeak(() -> {
            createBaseAndView();
            assertRefreshWritesBothDays(15, 0);
            assertRefreshWritesBothDays(20, 0);

            seal("price_1h", "2024-01-02");
            assertRefreshLeavesSealedDayOut(30);
            assertRefreshLeavesSealedDayOut(40);
            assertViewRows("price_1h", fourDays(20, 40));

            execute("ALTER MATERIALIZED VIEW price_1h DROP PARTITION LIST '2024-01-02'");
            drainWalQueue();
            assertRefreshWritesBothDays(50, 1);
            assertViewRows("price_1h", fourDays(50, 50));
            assertRefreshWritesBothDays(55, 0);
            assertViewRows("price_1h", fourDays(55, 55));
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testSealAppliedBeforePromoteIsLeftOut() throws Exception {
        assertSealLeftOutAfterPromote(true);
    }

    @Test
    public void testSealAppliedInPromoteWindowIsLeftOut() throws Exception {
        assertSealLeftOutAfterPromote(false);
    }

    @Test
    public void testSealAppliedWhileBackfillLooksRefusesNext() throws Exception {
        // 2024-01-02 is sealed, so the check of a row of 2024-01-04 looks at the view's partitions. While it holds the
        // view's reader, the WAL apply on another thread applies a seal of 2024-01-04. What the check found speaks for
        // the transaction its reader is at, not for the seal after it. So the row lands in the view's WAL, whose apply
        // skips it, and the check of the same row in the next INSERT looks again and refuses it.
        assertMemoryLeak(() -> {
            createBackfillablePassthroughView();
            seal("v", "2024-01-02");
            appendSeal("v", "2024-01-04");
            final long row = ts("2024-01-04T05:00:00");
            final Backfills backfills = new Backfills();
            onViewReaderOpened.set(() -> applyWalAsync().join());
            assertViewReaderOpens(1, () -> backfills.assertAccepted(row));
            assertPartitions("v", """
                    name\treadOnly
                    2024-01-01\tfalse
                    2024-01-02\ttrue
                    2024-01-03\tfalse
                    2024-01-04\ttrue
                    2024-01-05\tfalse
                    2024-01-06\tfalse
                    2024-01-07\tfalse
                    2024-01-20\tfalse
                    """);
            drainWalQueue();

            assertViewReaderOpens(1, () -> backfills.assertRefused(ts("2024-01-04T00:00:00"), row));
            assertWalApplied("v");
            // the row of the base alone
            assertQuery("SELECT sym, price, ts FROM v WHERE ts IN '2024-01-04'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns(replaceTs("""
                            sym\tprice\tts
                            a\t4.0\t2024-01-04T00:10:00.000000Z
                            """));
            assertViewValid("v");
        });
    }

    @Test
    public void testSealAppliedWhileRefreshLooksIsLeftOutNext() throws Exception {
        // A seal of 2024-01-01 made the refreshes look for read-only partitions, and a drop removed the partition
        // since. The refresh finds none, and while it holds the view's reader, the WAL apply on another thread applies
        // a seal of 2024-01-02. What the refresh found speaks for the transaction its reader is at, not for the seal
        // after it. So the refresh writes the late row of 2024-01-02, which the apply skips, and the next one looks
        // again and leaves the day out.
        assertMemoryLeak(() -> {
            createBaseAndView();
            seal("price_1h", "2024-01-01");
            execute("ALTER MATERIALIZED VIEW price_1h DROP PARTITION LIST '2024-01-01'");
            drainWalQueue();
            appendSeal("price_1h", "2024-01-02");
            final long viewTxns = walTxnCount("price_1h");
            insertLateRows(engine, sqlExecutionContext, 20);
            applyBaseWal();
            onViewReaderOpened.set(() -> applyWalAsync().join());
            runRefreshJob(1);
            assertPartitions("price_1h", """
                    name\treadOnly
                    2024-01-02\ttrue
                    2024-01-03\tfalse
                    2024-01-04\tfalse
                    """);
            assertViewTxns("price_1h", viewTxns, """
                    minTimestamp\tmaxTimestamp\trowCount
                    \t\tnull
                    2024-01-02T00:00:00.000000Z\t2024-01-03T00:00:00.000000Z\t2
                    """);
            drainWalQueue();

            assertRefreshLeavesSealedDayOut(30);
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t30.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """);
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testSealBetweenClipAndCommitKeepsSealedPartition() throws Exception {
        // The refresh reads the view's read-only partitions before it runs the query. A seal of 2024-01-03 that the
        // view's WAL sequences after the refresh's first commit, before the one that writes 2024-01-03, leaves the
        // view as a seal before the refresh would: the apply skips the rows of the sealed day.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_ROWS_PER_QUERY_ESTIMATE, 1);
        setProperty(PropertyKey.CAIRO_MAT_VIEW_INSERT_AS_SELECT_BATCH_SIZE, 1);
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("""
                    INSERT INTO base VALUES
                    ('a', 11.0, '2024-01-01T00:20:00.000000Z'),
                    ('c', 33.0, '2024-01-03T00:20:00.000000Z')
                    """);
            drainWalQueue();
            final AtomicBoolean isSealed = new AtomicBoolean();
            try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
                job.setOnBatchCommittedForTesting(() -> {
                    if (isSealed.compareAndSet(false, true)) {
                        appendSeal("price_1h", "2024-01-03");
                    }
                });
                drainMatViewQueue(job);
            }
            drainWalQueue();
            Assert.assertTrue(isSealed.get());
            assertPartitions("price_1h", """
                    name\treadOnly
                    2024-01-01\tfalse
                    2024-01-02\tfalse
                    2024-01-03\ttrue
                    2024-01-04\tfalse
                    """);
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t11.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """);
            assertViewValid("price_1h");
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("price_1h")));
        });
    }

    @Test
    public void testSealBetweenPrecheckAndCommitRefusesCommit() throws Exception {
        // An ingestion protocol checks a request's view rows before any table of the request commits. A seal of
        // 2024-01-04 applies after that check took a row of the day and before the view's commit, whose own check
        // refuses the row: the view's WAL gets nothing. The writer then commits a row of another day. The first check
        // needed no look, as a refresh found no read-only partition in the view, or, with another day sealed, it looked
        // and found the row's day writable.
        assertMemoryLeak(() -> {
            for (boolean isOtherDaySealed : new boolean[]{false, true}) {
                createBackfillablePassthroughView();
                if (isOtherDaySealed) {
                    seal("v", "2024-01-02");
                }
                final long row = ts("2024-01-04T05:00:00");
                final Backfills backfills = new Backfills();
                try (WalWriter walWriter = engine.getWalWriter(engine.verifyTableName("v"))) {
                    backfills.append(walWriter, row);
                    assertViewReaderOpens(isOtherDaySealed ? 1 : 0, walWriter::validateUncommittedUserRows);
                    seal("v", "2024-01-04");
                    final long viewTxn = backfills.lastViewTxn();
                    try {
                        walWriter.commit();
                        Assert.fail("expected the refusal of a row in a read-only partition");
                    } catch (CairoException e) {
                        backfills.assertRefusal(e, ts("2024-01-04T00:00:00"), row, row);
                    }
                    Assert.assertEquals(viewTxn, backfills.lastViewTxn());
                    backfills.assertAccepted(walWriter, ts("2024-01-05T05:00:00"));
                }
                drainWalQueue();
                backfills.assertRows();
                assertViewValid("v");
                execute("DROP MATERIALIZED VIEW v");
                execute("DROP TABLE base");
                drainWalQueue();
            }
        });
    }

    @Test
    public void testSealBetweenReplaceCommitAndTruncateAppliesAlikeInOneOrManyPasses() throws Exception {
        // A replace commit A of 2024-01-01, a seal of that day, and a TRUNCATE, as a full refresh that read the view's
        // partitions before the seal applied writes one. The WAL apply skips the transactions before a TRUNCATE when
        // it applies them in one pass, but not across the seal: A applies before the seal, and the TRUNCATE keeps the
        // sealed day, so A's row is what the view ends with. One view applies the transactions one by one, the other
        // in one pass, and both end the same.
        assertMemoryLeak(() -> {
            createBase();
            execute("CREATE MATERIALIZED VIEW stepwise AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("CREATE MATERIALIZED VIEW one_pass AS (" + VIEW_SQL + ") PARTITION BY DAY");
            insertFourDays("base");
            drainWalAndMatViewQueues();

            commitReplaceRange("stepwise", "2024-01-01T00:00:00", "2024-01-02T00:00:00", "2024-01-01T03:00:00");
            drainWalQueue();
            seal("stepwise", "2024-01-01");
            truncateSoft("stepwise");
            drainWalQueue();

            commitReplaceRange("one_pass", "2024-01-01T00:00:00", "2024-01-02T00:00:00", "2024-01-01T03:00:00");
            appendSeal("one_pass", "2024-01-01");
            truncateSoft("one_pass");
            drainWalQueue();

            for (String view : new String[]{"stepwise", "one_pass"}) {
                assertViewRows(view, """
                        ts\tsym\tprice
                        2024-01-01T03:00:00.000000Z\tx\t100.0
                        """);
                assertPartitions(view, """
                        name\treadOnly
                        2024-01-01\ttrue
                        """);
                assertMinMaxTimestamps(view, "2024-01-01T03:00:00", "2024-01-01T03:00:00");
                assertWalApplied(view);
            }
        });
    }

    @Test
    public void testSealBetweenCoveringReplaceCommitsAppliesAlikeInOneOrManyPasses() throws Exception {
        assertSealBetweenCoveringReplaceCommitsAppliesAlike(false);
    }

    @Test
    public void testSealBetweenCoveringReplaceCommitsAppliesAlikeWithUpsertKeys() throws Exception {
        assertSealBetweenCoveringReplaceCommitsAppliesAlike(true);
    }

    @Test
    public void testSealCommittedAfterRefreshLookedIsLeftOutNext() throws Exception {
        // The WAL apply, on another thread, has begun to apply a seal of 2024-01-02 and waits right before its commit
        // while a refresh runs. The refresh looks for read-only partitions, as the seal can make one, finds none yet,
        // and writes the late row of 2024-01-02, which the apply skips once the seal has committed. The next refresh
        // looks again and leaves the day out.
        assertMemoryLeak(() -> {
            createBaseAndView();
            appendSeal("price_1h", "2024-01-02");
            final long viewTxns = walTxnCount("price_1h");
            insertLateRows(engine, sqlExecutionContext, 20);
            applyBaseWal();
            runRefreshJobWhileSealWaits(1);
            assertViewTxns("price_1h", viewTxns, """
                    minTimestamp\tmaxTimestamp\trowCount
                    \t\tnull
                    2024-01-02T00:00:00.000000Z\t2024-01-03T00:00:00.000000Z\t2
                    """);
            drainWalQueue();
            assertViewRows("price_1h", fourDays(2, 20));

            assertRefreshLeavesSealedDayOut(30);
            assertViewRows("price_1h", fourDays(2, 30));
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testSealOfLaterDayAppliedWhileRefreshLooksIsLeftOutNext() throws Exception {
        assertSealOfLaterDayLeftOutNext(false);
    }

    @Test
    public void testSealOfLaterDayCommittedAfterRefreshLookedIsLeftOutNext() throws Exception {
        assertSealOfLaterDayLeftOutNext(true);
    }

    @Test
    public void testSealedDayLeftOutAfterRebaseWal() throws Exception {
        // REBASE WAL moves the view to a new directory, which keeps the read-only flag of the sealed 2024-01-02, and
        // gives it a new WAL without the seal. The first refresh of the rebased view builds it from the whole base
        // again, and leaves the sealed day out, and so does the next one.
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            createBaseAndView();
            seal("price_1h", "2024-01-02");
            execute("ALTER MATERIALIZED VIEW price_1h SUSPEND WAL");
            execute("ALTER MATERIALIZED VIEW price_1h REBASE WAL");
            drainWalQueue();
            assertPartitions("price_1h", """
                    name\treadOnly
                    2024-01-01\tfalse
                    2024-01-02\ttrue
                    2024-01-03\tfalse
                    2024-01-04\tfalse
                    """);

            final long viewTxns = walTxnCount("price_1h");
            insertLateRows(engine, sqlExecutionContext, 20);
            drainWalQueue();
            runRefreshJob(1);
            drainWalQueue();
            assertViewTxns("price_1h", viewTxns, """
                    minTimestamp\tmaxTimestamp\trowCount
                    \t\tnull
                    2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z\t1
                    2024-01-03T00:00:00.000000Z\t2024-01-04T00:00:00.000000Z\t2
                    """);
            assertViewRows("price_1h", fourDays(2, 20));

            assertRefreshLeavesSealedDayOut(30);
            assertViewRows("price_1h", fourDays(2, 30));
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testSealedDayLeftOutAfterRestart() throws Exception {
        assertSealedDayLeftOutAfterRestart(true);
    }

    @Test
    public void testSealedDayLeftOutAfterRestartWithUnappliedSeal() throws Exception {
        assertSealedDayLeftOutAfterRestart(false);
    }

    @Test
    public void testSealedPartitionWithoutBucketStartRemovesNothing() throws Exception {
        // A daily view partitioned by HOUR holds its rows in the partitions of midnight, but a backfill into its
        // frozen zone can add a partition that no bucket starts in. Sealed, that partition takes nothing from the
        // refresh of the bucket it lies in, once the view has no REFRESH LIMIT: the refresh recomputes the bucket, and
        // the apply skips the sealed partition, which keeps the backfilled row.
        assertMemoryLeak(() -> {
            currentMicros = parseFloorPartialTimestamp("2024-01-10T00:00:00.000000Z");
            createBase();
            execute("CREATE MATERIALIZED VIEW v_1d AS (SELECT ts, sym, last(price) AS price FROM base SAMPLE BY 1d) PARTITION BY HOUR");
            insertFourDays("base");
            execute("INSERT INTO base VALUES ('i', 9.0, '2024-01-09T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW v_1d SET REFRESH LIMIT 2 DAYS");
            drainWalAndMatViewQueues();
            execute("INSERT INTO v_1d VALUES ('2024-01-02T05:30:00.000000Z', 'x', 50.0)");
            drainWalAndMatViewQueues();
            seal("v_1d", "2024-01-02T05", ts("2024-01-02T05:00:00"));
            execute("ALTER MATERIALIZED VIEW v_1d SET REFRESH LIMIT 0 HOURS");
            drainWalAndMatViewQueues();

            final long viewTxns = walTxnCount("v_1d");
            execute("INSERT INTO base VALUES ('b', 22.0, '2024-01-02T07:00:00.000000Z')");
            drainWalAndMatViewQueues();
            assertViewTxns("v_1d", viewTxns, """
                    minTimestamp\tmaxTimestamp\trowCount
                    \t\tnull
                    2024-01-02T00:00:00.000000Z\t2024-01-02T00:00:00.000000Z\t1
                    """);
            assertViewRows("v_1d", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t22.0
                    2024-01-02T05:30:00.000000Z\tx\t50.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    2024-01-09T00:00:00.000000Z\ti\t9.0
                    """);
            assertViewValid("v_1d");
        });
    }

    @Test
    public void testTableTruncateRemovesReadOnlyPartition() throws Exception {
        // TRUNCATE TABLE removes every partition of a table, read-only ones included. Only the TRUNCATE of a
        // materialized view, which a full refresh writes, keeps them.
        assertMemoryLeak(() -> {
            createBase();
            insertFourDays("base");
            drainWalQueue();
            applyPartitionEvent("base", SEAL_TXN_TYPE, "2024-01-01");
            assertPartitions("base", """
                    name\treadOnly
                    2024-01-01\ttrue
                    2024-01-02\tfalse
                    2024-01-03\tfalse
                    2024-01-04\tfalse
                    """);
            assertAppliedTruncates("base", 0, 1, () -> {
                execute("TRUNCATE TABLE base");
                drainWalQueue();
            });
            assertQuery("SELECT count() FROM base").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
            assertPartitions("base", "name\treadOnly\n");
            assertWalApplied("base");
        });
    }

    @Test
    public void testTimeZoneBucketBeforeDstGapOfViewCreatedByQuestDB833() throws Exception {
        // As testRefreshIntoSealedPartitionOfViewCreatedByQuestDB833(), for view dv, whose days start at 02:30 in
        // Berlin. The clocks there skip 02:30 on 2023-03-26, so that day's bucket starts at 03:00, and the refresh
        // recomputes it together with the bucket before, whose row sits in the sealed 2023-03-25.
        assumeTimestampOfQuestDB833();
        assertMemoryLeak(() -> runOnDataOfQuestDB833((node, context) -> {
            appendPartitionEvent(node, "dv", SEAL_TXN_TYPE, ts("2023-03-25T00:00:00"));
            drainWalQueue(node);
            node.execute("""
                    INSERT INTO dbase VALUES
                    ('a', 10.0, '2023-03-25T20:00:00.000000Z'),
                    ('a', 20.0, '2023-03-26T12:00:00.000000Z'),
                    ('a', 30.0, '2023-03-27T12:00:00.000000Z')
                    """, context);
            drainWalQueue(node);
            assertRefreshSkipsSealedDay(node, context, "dv", "2023-03-25", """
                    ts\tsym\tprice
                    2023-03-25T01:30:00.000000Z\ta\t1.0
                    2023-03-26T01:00:00.000000Z\ta\t20.0
                    2023-03-27T00:30:00.000000Z\ta\t30.0
                    """);
        }));
    }

    @Test
    public void testTimeZoneBucketEndingInDstGapIsRecomputed() throws Exception {
        // Daily buckets WITH OFFSET '02:30' in Europe/Berlin: the bucket of 2023-03-25, whose row sits in the sealed
        // partition of 2023-03-25, would end at local 02:30 on 2023-03-26, inside the gap of the switch to summer
        // time, so the refresh's iterator merges it with the bucket of 2023-03-26, whose row sits in the writable
        // partition of 2023-03-26. The refresh recomputes the pair: the view follows a late row into the bucket of
        // 2023-03-26, and the apply skips the row of the sealed bucket.
        assertMemoryLeak(() -> {
            createBase();
            final String viewSql = "SELECT ts, sym, last(price) AS price FROM base SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin' WITH OFFSET '02:30'";
            execute("CREATE MATERIALIZED VIEW v AS (" + viewSql + ") PARTITION BY DAY");
            execute("""
                    INSERT INTO base VALUES
                    ('a', 1.0, '2023-03-25T06:00:00.000000Z'),
                    ('a', 2.0, '2023-03-26T06:00:00.000000Z'),
                    ('a', 3.0, '2023-03-27T06:00:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            assertPartitions("v", """
                    name\treadOnly
                    2023-03-25\tfalse
                    2023-03-26\tfalse
                    2023-03-27\tfalse
                    """);
            seal("v", "2023-03-25");

            execute("INSERT INTO base VALUES ('a', 10.0, '2023-03-25T20:00:00.000000Z'), ('a', 20.0, '2023-03-26T12:00:00.000000Z')");
            drainWalAndMatViewQueues();
            assertQuery("SELECT ts, price FROM v WHERE ts < '2023-03-26'").timestamp("ts").noLeakCheck().returns(replaceTs("""
                    ts\tprice
                    2023-03-25T01:30:00.000000Z\t1.0
                    """));
            assertSqlEquals(
                    "SELECT * FROM v WHERE ts >= '2023-03-26' ORDER BY ts, sym",
                    "SELECT * FROM (" + viewSql + ") WHERE ts >= '2023-03-26' ORDER BY ts, sym"
            );
            assertQuery("SELECT price FROM v WHERE ts IN '2023-03-26'").noLeakCheck().returns("price\n20.0\n");
            assertViewValid("v");
            assertViewCaughtUp("v");
        });
    }

    @Test
    public void testTimeZoneBucketsStraddlingSealedPartition() throws Exception {
        // Daily buckets in Europe/Berlin start at 23:00Z in winter, so the bucket of the view's row at
        // 2023-12-31T23:00, in a writable partition, reaches into the sealed 2024-01-01 up to 23:00, and the bucket of
        // the row at 2024-01-01T23:00 sits in it. The refresh recomputes the first and not the second.
        assertMemoryLeak(() -> {
            assertStraddlingBuckets(
                    "SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'",
                    """
                            ('a', 10.0, '2024-01-01T22:30:00.000000Z'),
                            ('a', 20.0, '2024-01-02T10:00:00.000000Z'),
                            ('a', 30.0, '2024-01-03T20:00:00.000000Z')
                            """,
                    """
                            ts\tsym\tprice
                            2023-12-31T23:00:00.000000Z\ta\t10.0
                            2024-01-01T23:00:00.000000Z\ta\t2.0
                            2024-01-02T23:00:00.000000Z\ta\t30.0
                            2024-01-03T23:00:00.000000Z\ta\t4.0
                            """,
                    """
                            minTimestamp\tmaxTimestamp\trowCount
                            \t\tnull
                            2023-12-31T23:00:00.000000Z\t2023-12-31T23:00:00.000000Z\t1
                            2024-01-02T23:00:00.000000Z\t2024-01-02T23:00:00.000000Z\t1
                            """
            );

            // A late row in the writable bucket alone: its range ends inside the sealed partition, before the bucket
            // that starts there, so the refresh writes its bucket as without a sealed partition.
            final long viewTxns = walTxnCount("v");
            execute("INSERT INTO base VALUES ('a', 40.0, '2024-01-01T22:40:00.000000Z')");
            drainWalAndMatViewQueues();
            assertViewTxns("v", viewTxns, """
                    minTimestamp\tmaxTimestamp\trowCount
                    \t\tnull
                    2023-12-31T23:00:00.000000Z\t2023-12-31T23:00:00.000000Z\t1
                    """);
            assertQuery("SELECT ts, price FROM v WHERE ts < '2024-01-01'").timestamp("ts").noLeakCheck().returns(replaceTs("""
                    ts\tprice
                    2023-12-31T23:00:00.000000Z\t40.0
                    """));
        });
    }

    @Test
    public void testTruncateScanKeepsChangesUntilApplyShowsWhatItRemoves() throws Exception {
        // A scan of a view's WAL, as a refresh of its child runs it, drops pre-truncate changes outside the logical
        // partitions the view's _txn shows the TRUNCATE kept. It keeps all changes while the TRUNCATE waits for its
        // apply, since a scan up to the last sequenced transaction cannot tell what the TRUNCATE will keep. Once the
        // TRUNCATE applies, pre-truncate changes survive only where they overlap a logical partition with a read-only
        // part (the whole logical partition when split, and adjacent read-only partitions merged in kept intervals).
        assertMemoryLeak(() -> {
            createBaseAndView();
            final TableToken viewToken = engine.verifyTableName("price_1h");
            final long fromTxn = engine.getTableSequencerAPI().lastTxn(viewToken);
            execute("INSERT INTO base VALUES ('a', 11.0, '2024-01-01T00:20:00.000000Z')");
            drainWalAndMatViewQueues();
            final LongList lateHour = new LongList();
            lateHour.add(ts("2024-01-01T00:00:00"), ts("2024-01-01T01:00:00") - 1);

            truncateSoft("price_1h");
            assertScannedIntervals(viewToken, fromTxn, false, lateHour);
            drainWalQueue();
            assertScannedIntervals(viewToken, fromTxn, true, new LongList());

            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            final long postFullTxn = engine.getTableSequencerAPI().lastTxn(viewToken);
            final LongList rebuilt = new LongList();
            rebuilt.add(ts("2024-01-01T00:00:00"), ts("2024-01-04T01:00:00") - 1);
            assertScannedIntervals(viewToken, fromTxn, true, rebuilt);

            seal("price_1h", "2024-01-01");
            truncateSoft("price_1h");
            assertScannedIntervals(viewToken, fromTxn, false, rebuilt);
            drainWalQueue();
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t11.0
                    """);
            final LongList dayOne = new LongList();
            dayOne.add(ts("2024-01-01T00:00:00"), ts("2024-01-02T00:00:00") - 1);
            assertScannedIntervals(viewToken, fromTxn, true, dayOne);

            // Verify getTruncateKeptIntervals() and unionCachedIntervals():
            // Scanning from fromTxn crosses the earlier FULL's TRUNCATE when 2024-01-01 was still writable (rebuilt
            // and sealed after it), so pre-fromTxn cached intervals are dropped (getTruncateKeptIntervals() is empty),
            // while scanning from postFullTxn (after that rebuild) crosses only the post-seal TRUNCATE and keeps dayOne.
            try (WalTxnRangeLoader loader = new WalTxnRangeLoader(configuration); Path path = new Path()) {
                final LongList scanned = new LongList();
                final long lastTxn = engine.getTableSequencerAPI().lastTxn(viewToken);
                // Scanning up to postFullTxn while _txn has already applied the later seal (viewTxReader.getSeqTxn() > txnHi)
                // still detects that 2024-01-01 was rebuilt after FULL's TRUNCATE and drops it from truncateKeptIntervals.
                loader.load(engine, path, viewToken, scanned, fromTxn, postFullTxn);
                Assert.assertTrue(loader.hasTruncate());
                Assert.assertEquals(0, loader.getTruncateKeptIntervals().size());
                TestUtils.assertEquals(rebuilt, scanned);

                scanned.clear();
                loader.load(engine, path, viewToken, scanned, fromTxn, lastTxn);
                Assert.assertTrue(loader.hasTruncate());
                Assert.assertTrue(loader.hasTruncateKeptChanges());
                Assert.assertEquals(0, loader.getTruncateKeptIntervals().size());
                TestUtils.assertEquals(dayOne, scanned);

                scanned.clear();
                loader.load(engine, path, viewToken, scanned, postFullTxn, lastTxn);
                Assert.assertTrue(loader.hasTruncate());
                TestUtils.assertEquals(dayOne, loader.getTruncateKeptIntervals());

                // Cached interval spanning day 1..day 4 trims to day 1; cached interval solely in day 2..3 drops.
                final LongList dst = new LongList();
                final LongList cachedSpanning = new LongList();
                cachedSpanning.add(ts("2024-01-01T00:30:00"), ts("2024-01-03T12:00:00"));
                loader.unionCachedIntervals(dst, cachedSpanning);
                Assert.assertTrue(loader.hasTruncateKeptChanges());
                final LongList expectedTrimmed = new LongList();
                expectedTrimmed.add(ts("2024-01-01T00:30:00"), ts("2024-01-02T00:00:00") - 1);
                TestUtils.assertEquals(expectedTrimmed, dst);

                dst.clear();
                final LongList cachedDropped = new LongList();
                cachedDropped.add(ts("2024-01-02T00:00:00"), ts("2024-01-03T12:00:00"));
                loader.unionCachedIntervals(dst, cachedDropped);
                Assert.assertEquals(0, dst.size());

                // Null and empty cached inputs are no-ops.
                loader.unionCachedIntervals(dst, null);
                loader.unionCachedIntervals(dst, new LongList());
                Assert.assertEquals(0, dst.size());

                // No-truncate scan keeps cached intervals whole.
                scanned.clear();
                loader.load(engine, path, viewToken, scanned, lastTxn, lastTxn);
                Assert.assertFalse(loader.hasTruncate());
                Assert.assertEquals(0, loader.getTruncateKeptIntervals().size());
                loader.unionCachedIntervals(dst, cachedSpanning);
                TestUtils.assertEquals(cachedSpanning, dst);
            }

            // Two adjacent sealed days (2024-01-01, 2024-01-02) merge in getTruncateKeptIntervals(), while a
            // non-adjacent sealed day (2024-01-04) stays separate.
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            final long postSecondFullTxn = engine.getTableSequencerAPI().lastTxn(viewToken);
            seal("price_1h", "2024-01-02");
            seal("price_1h", "2024-01-04");
            truncateSoft("price_1h");
            drainWalQueue();
            final LongList keptMultiple = new LongList();
            keptMultiple.add(ts("2024-01-01T00:00:00"), ts("2024-01-03T00:00:00") - 1);
            keptMultiple.add(ts("2024-01-04T00:00:00"), ts("2024-01-05T00:00:00") - 1);
            try (WalTxnRangeLoader loader = new WalTxnRangeLoader(configuration); Path path = new Path()) {
                final LongList scanned = new LongList();
                loader.load(engine, path, viewToken, scanned, postSecondFullTxn, engine.getTableSequencerAPI().lastTxn(viewToken));
                Assert.assertTrue(loader.hasTruncate());
                TestUtils.assertEquals(keptMultiple, loader.getTruncateKeptIntervals());
            }

            // A split partition with one or both parts read-only keeps the entire logical partition across TRUNCATE.
            execute("DROP MATERIALIZED VIEW price_1h");
            execute("DROP TABLE base");
            drainWalAndMatViewQueues();
            final long splitPartTimestamp = createViewWithSplitPartition();
            final TableToken splitViewToken = engine.verifyTableName("v");
            final long splitFromTxn = 0;
            appendPartitionEvent("v", SEAL_TXN_TYPE, splitPartTimestamp);
            drainWalQueue();
            truncateSoft("v");
            drainWalQueue();
            try (WalTxnRangeLoader loader = new WalTxnRangeLoader(configuration); Path path = new Path()) {
                final LongList scanned = new LongList();
                loader.load(engine, path, splitViewToken, scanned, splitFromTxn, engine.getTableSequencerAPI().lastTxn(splitViewToken));
                Assert.assertTrue(loader.hasTruncate());
                TestUtils.assertEquals(dayOne, loader.getTruncateKeptIntervals());

                // Seal the first part too so both parts of the logical partition are read-only.
                appendPartitionEvent("v", SEAL_TXN_TYPE, ts("2024-01-01T00:00:00"));
                drainWalQueue();
                truncateSoft("v");
                drainWalQueue();
                scanned.clear();
                loader.load(engine, path, splitViewToken, scanned, splitFromTxn, engine.getTableSequencerAPI().lastTxn(splitViewToken));
                Assert.assertTrue(loader.hasTruncate());
                TestUtils.assertEquals(dayOne, loader.getTruncateKeptIntervals());
            }
        });
    }

    @Test
    public void testTruncateAfterWriteIntoPartlySealedSplitDayAppliesAlikeInOneOrManyPasses() throws Exception {
        // When only one part of a split view day is read-only, TRUNCATE (removeWritablePartitions()) keeps both
        // parts of that day. A write into the writable part followed by TRUNCATE must produce the exact same rows
        // whether WAL apply processes them in separate passes or in a single batch (no skip across TRUNCATE).
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
            setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 4 << 10);
            setProperty(PropertyKey.CAIRO_O3_LAST_PARTITION_MAX_SPLITS, 2);
            createBase();
            execute("CREATE MATERIALIZED VIEW stepwise AS (SELECT * FROM base) PARTITION BY DAY");
            execute("CREATE MATERIALIZED VIEW one_pass AS (SELECT * FROM base) PARTITION BY DAY");
            execute("INSERT INTO base SELECT 'a', x, timestamp_sequence('2024-01-01', 60_000_000L) FROM long_sequence(1_320)");
            drainWalAndMatViewQueues();
            execute("INSERT INTO base SELECT 'b', -x, timestamp_sequence('2024-01-01T20:01', 1_000_000L) FROM long_sequence(200)");
            drainWalAndMatViewQueues();
            execute("INSERT INTO base VALUES ('c', 1.0, '2024-01-02T01:00:00.000000Z')");
            drainWalAndMatViewQueues();

            final long splitPartTs;
            try (TableReader reader = engine.getReader("stepwise")) {
                Assert.assertEquals(3, reader.getPartitionCount());
                splitPartTs = reader.getPartitionTimestampByIndex(1);
            }
            appendPartitionEvent("stepwise", SEAL_TXN_TYPE, splitPartTs);
            appendPartitionEvent("one_pass", SEAL_TXN_TYPE, splitPartTs);
            drainWalQueue();

            // Write a row into the writable first part (00:00..20:00), then soft-truncate (as FULL does).
            commitReplaceRange("stepwise", "2024-01-01T00:00:00", "2024-01-01T00:05:00", "2024-01-01T00:02:30");
            drainWalQueue();
            truncateSoft("stepwise");
            drainWalQueue();

            commitReplaceRange("one_pass", "2024-01-01T00:00:00", "2024-01-01T00:05:00", "2024-01-01T00:02:30");
            truncateSoft("one_pass");
            drainWalQueue();

            assertWalApplied("stepwise");
            assertWalApplied("one_pass");
            assertSqlEquals("SELECT ts, sym, price FROM one_pass ORDER BY ts, sym", "SELECT ts, sym, price FROM stepwise ORDER BY ts, sym");
            assertQuery("SELECT sym, price FROM one_pass WHERE ts = '2024-01-01T00:02:30.000000Z'")
                    .noLeakCheck()
                    .returns("""
                            sym\tprice
                            x\t100.0
                            """);
        });
    }

    @Test
    public void testTruncateAfterWriteIntoLeadingGapOfSealedSplitDayAppliesAlikeInOneOrManyPasses() throws Exception {
        // When a view day's only remaining physical part starts after the day's floor and is read-only (the earlier
        // split part was emptied), a write into the leading gap creates a new writable part that TRUNCATE
        // (removeWritablePartitions()) keeps. Single-pass and multi-pass WAL apply must leave the exact same rows.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
            setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 4 << 10);
            setProperty(PropertyKey.CAIRO_O3_LAST_PARTITION_MAX_SPLITS, 2);
            createBase();
            execute("CREATE MATERIALIZED VIEW stepwise AS (SELECT * FROM base) PARTITION BY DAY");
            execute("CREATE MATERIALIZED VIEW one_pass AS (SELECT * FROM base) PARTITION BY DAY");
            execute("INSERT INTO base SELECT 'a', x, timestamp_sequence('2024-01-01', 60_000_000L) FROM long_sequence(1_320)");
            drainWalAndMatViewQueues();
            execute("INSERT INTO base SELECT 'b', -x, timestamp_sequence('2024-01-01T20:01', 1_000_000L) FROM long_sequence(200)");
            drainWalAndMatViewQueues();
            execute("INSERT INTO base VALUES ('c', 1.0, '2024-01-02T01:00:00.000000Z')");
            drainWalAndMatViewQueues();

            final long splitPartTs;
            try (TableReader reader = engine.getReader("stepwise")) {
                Assert.assertEquals(3, reader.getPartitionCount());
                splitPartTs = reader.getPartitionTimestampByIndex(1);
            }
            // Seal only the second part, then empty the first part so 2024-01-01 has only the read-only suffix.
            appendPartitionEvent("stepwise", SEAL_TXN_TYPE, splitPartTs);
            appendPartitionEvent("one_pass", SEAL_TXN_TYPE, splitPartTs);
            drainWalQueue();
            for (String viewName : new String[]{"stepwise", "one_pass"}) {
                try (WalWriter w = engine.getWalWriter(engine.verifyTableName(viewName))) {
                    w.commitWithParams(ts("2024-01-01T00:00:00"), splitPartTs, WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE);
                }
            }
            drainWalQueue();
            try (TableReader reader = engine.getReader("one_pass")) {
                Assert.assertEquals(2, reader.getPartitionCount());
                Assert.assertEquals(splitPartTs, reader.getPartitionTimestampByIndex(0));
            }

            // Write a row into the leading gap before splitPartTs, then soft-truncate.
            commitReplaceRange("stepwise", "2024-01-01T00:00:00", "2024-01-01T00:05:00", "2024-01-01T00:02:30");
            drainWalQueue();
            truncateSoft("stepwise");
            drainWalQueue();

            commitReplaceRange("one_pass", "2024-01-01T00:00:00", "2024-01-01T00:05:00", "2024-01-01T00:02:30");
            truncateSoft("one_pass");
            drainWalQueue();

            assertWalApplied("stepwise");
            assertWalApplied("one_pass");
            assertSqlEquals("SELECT ts, sym, price FROM one_pass ORDER BY ts, sym", "SELECT ts, sym, price FROM stepwise ORDER BY ts, sym");
            assertQuery("SELECT sym, price FROM one_pass WHERE ts = '2024-01-01T00:02:30.000000Z'")
                    .noLeakCheck()
                    .returns("""
                            sym\tprice
                            x\t100.0
                            """);
        });
    }

    @Test
    public void testTruncateSkipsOtherDayCommitsEvenWithPartlySealedDay() throws Exception {
        // Having a partly sealed split day must not disable skipping pending commits into other writable days before
        // a TRUNCATE, while still applying any commit that reaches the partly sealed day.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
            setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 4 << 10);
            setProperty(PropertyKey.CAIRO_O3_LAST_PARTITION_MAX_SPLITS, 2);
            createBase();
            execute("CREATE MATERIALIZED VIEW v AS (SELECT * FROM base) PARTITION BY DAY");
            execute("INSERT INTO base SELECT 'a', x, timestamp_sequence('2024-01-01', 60_000_000L) FROM long_sequence(1_320)");
            drainWalAndMatViewQueues();
            execute("INSERT INTO base SELECT 'b', -x, timestamp_sequence('2024-01-01T20:01', 1_000_000L) FROM long_sequence(200)");
            drainWalAndMatViewQueues();
            execute("INSERT INTO base VALUES ('c', 1.0, '2024-01-02T01:00:00.000000Z')");
            drainWalAndMatViewQueues();

            final long splitPartTs;
            try (TableReader reader = engine.getReader("v")) {
                Assert.assertEquals(3, reader.getPartitionCount());
                splitPartTs = reader.getPartitionTimestampByIndex(1);
            }
            appendPartitionEvent("v", SEAL_TXN_TYPE, splitPartTs);
            execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 1h");
            drainWalQueue();

            final long txnBefore;
            try (TableReader reader = engine.getReader("v")) {
                txnBefore = reader.getTxn();
            }
            // Queue commits into other writable days (including a day strictly before 2024-01-01, a plain DATA
            // backfill commit, and an empty replace range), 1 commit into the partly sealed day, 20 more into other
            // days, then TRUNCATE.
            execute("INSERT INTO v VALUES ('p', 1.0, '" + tsLiteral("2023-12-31T00:30:00") + "')");
            commitReplaceRange("v", "2023-12-31T00:00:00", "2023-12-31T01:00:00", "2023-12-31T00:10:00");
            commitReplaceRange("v", "2024-01-02T00:00:00", "2024-01-02T01:00:00");
            for (int i = 0; i < 20; i++) {
                final String day = String.format("2024-01-%02d", 2 + i);
                commitReplaceRange("v", day + "T00:00:00", day + "T01:00:00", day + "T00:10:00");
            }
            commitReplaceRange("v", "2024-01-01T00:00:00", "2024-01-01T00:05:00", "2024-01-01T00:02:30");
            for (int i = 0; i < 20; i++) {
                final String day = String.format("2024-02-%02d", 1 + i);
                commitReplaceRange("v", day + "T00:00:00", day + "T01:00:00", day + "T00:10:00");
            }
            truncateSoft("v");
            drainWalQueue();

            final long txnAfter;
            try (TableReader reader = engine.getReader("v")) {
                txnAfter = reader.getTxn();
            }
            // Expected at most 4 table txns (skip first 23, apply 1 into 2024-01-01, skip next 20, apply TRUNCATE),
            // instead of 45 if skipping were disabled.
            Assert.assertTrue("expected <= 5 table txns, got " + (txnAfter - txnBefore), txnAfter - txnBefore <= 5);
            assertQuery("SELECT sym, price FROM v WHERE ts = '2024-01-01T00:02:30.000000Z'")
                    .noLeakCheck()
                    .returns("""
                            sym\tprice
                            x\t100.0
                            """);
            assertQuery("SELECT count() FROM v WHERE ts >= '2024-01-02' OR ts < '2024-01-01'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            count
                            0
                            """);

            // Empty the writable first part of 2024-01-01 so only the read-only suffix at splitPartTs remains.
            // A commit strictly inside the read-only suffix (>= splitPartTs) has no writable space and can be skipped
            // before TRUNCATE.
            try (WalWriter w = engine.getWalWriter(engine.verifyTableName("v"))) {
                w.commitWithParams(ts("2024-01-01T00:00:00"), splitPartTs, WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE);
            }
            drainWalQueue();
            final long txnBeforeSuffixSkip;
            try (TableReader reader = engine.getReader("v")) {
                txnBeforeSuffixSkip = reader.getTxn();
            }
            commitReplaceRange("v", "2024-01-01T21:00:00", "2024-01-01T22:00:00", "2024-01-01T21:30:00");
            commitReplaceRange("v", "2024-01-03T00:00:00", "2024-01-03T01:00:00", "2024-01-03T00:10:00");
            truncateSoft("v");
            drainWalQueue();
            final long txnAfterSuffixSkip;
            try (TableReader reader = engine.getReader("v")) {
                txnAfterSuffixSkip = reader.getTxn();
            }
            Assert.assertTrue("expected <= 2 table txns, got " + (txnAfterSuffixSkip - txnBeforeSuffixSkip), txnAfterSuffixSkip - txnBeforeSuffixSkip <= 2);
        });
    }

    // Makes the view's timestamp and symbols upsert keys, as they are in a view that QuestDB 8.2.3 to 8.3.3 created. SQL
    // refuses to change the keys of a view.
    static void addUpsertKeys(String viewName) {
        final TableToken viewToken = engine.verifyTableName(viewName);
        try (WalWriter walWriter = engine.getWalWriter(viewToken)) {
            final AlterOperationBuilder builder = new AlterOperationBuilder().ofDedupEnable(0, viewToken, TableUtils.DEDUP_MODE_UPSERT);
            final TableRecordMetadata metadata = walWriter.getMetadata();
            for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                if (i == metadata.getTimestampIndex() || ColumnType.isSymbol(metadata.getColumnType(i))) {
                    builder.setDedupKeyFlag(i);
                }
            }
            final AlterOperation addKeys = builder.build();
            addKeys.withContext(sqlExecutionContext);
            walWriter.apply(addKeys, true);
        }
        drainWalQueue();
    }

    private static void appendPartitionEvent(String tableName, byte walTxnType, long partitionTimestamp) {
        appendPartitionEvent(engine, tableName, walTxnType, partitionTimestamp);
    }

    private static void appendPartitionEvent(CairoEngine node, String tableName, byte walTxnType, long partitionTimestamp) {
        try (WalWriter walWriter = node.getWalWriter(node.verifyTableName(tableName))) {
            walWriter.appendCustomEvent(walTxnType, mem -> mem.putLong(partitionTimestamp));
        }
    }

    // Sequences a seal of the view's partition of the given day in the view's WAL, without applying it.
    private void appendSeal(String viewName, String day) {
        appendPartitionEvent(viewName, SEAL_TXN_TYPE, ts(day + "T00:00:00"));
    }

    // The engine's WalTxnTypeHandler: changes the partition at the event's timestamp as the event's type says, and
    // commits the change with the event's seqTxn, as Enterprise's partition events do. A refresh that sees a change of
    // a view's partitions must know that it can find a read-only one, so the WAL apply records the event before the
    // commit.
    private static int applyPartitionEvent(byte walTxnType, TableWriter writer, WalEventCursor cursor, long seqTxn) {
        final long partitionTimestamp = Unsafe.getLong(cursor.getUnknownInfo().getPayloadAddr());
        final TxWriter txWriter = writer.getTxWriter();
        switch (walTxnType) {
            case SEAL_TXN_TYPE -> txWriter.setPartitionReadOnlyByTimestamp(partitionTimestamp, true);
            case DELTA_SWITCH_TXN_TYPE -> txWriter.setPartitionDeltaActiveByTimestamp(partitionTimestamp);
            case REMOTE_SWITCH_TXN_TYPE -> {
                // the cold switch's flags, see TxReader.isPartitionRemotelyServed(); the local copy stays
                Assert.assertTrue(writer.convertPartitionNativeToParquet(partitionTimestamp, null, Double.NaN));
                txWriter.setPartitionParquetGenerated(partitionTimestamp, false);
                txWriter.setPartitionRemoteByTimestamp(partitionTimestamp, true);
            }
            default -> Assert.fail("unexpected WAL event type: " + walTxnType);
        }
        txWriter.bumpPartitionTableVersion();
        final Runnable beforeCommit = beforePartitionEventCommit.getAndSet(null);
        if (beforeCommit != null) {
            beforeCommit.run();
        }
        writer.commitSeqTxn(seqTxn);
        final TableToken tableToken = writer.getTableToken();
        if (tableToken.isMatView()) {
            Assert.assertTrue(
                    "the WAL apply must record the event before its commit",
                    writer.getEngine().getTableSequencerAPI().getTxnTracker(tableToken).isReadOnlyPartitionPossible()
            );
        }
        return 0;
    }

    // Applies the WAL of table base alone, so that the view's WAL waits.
    private static void applyBaseWal() {
        applyBaseWal(engine);
    }

    private static void applyBaseWal(CairoEngine node) {
        try (ApplyWal2TableJob walApplyJob = createWalApplyJob(node)) {
            walApplyJob.applyWalDirect(node.verifyTableName("base"), Job.RUNNING_STATUS);
        }
    }

    // Applies the partition event of the given type to the table's partition of the given day.
    private void applyPartitionEvent(String tableName, byte walTxnType, String day) {
        appendPartitionEvent(tableName, walTxnType, ts(day + "T00:00:00"));
        drainWalQueue();
    }

    // Applies the WAL of every table on another thread, as a WAL apply worker does.
    private static CompletableFuture<Void> applyWalAsync() {
        return CompletableFuture.runAsync(() -> {
            try {
                drainWalQueue();
            } finally {
                Path.clearThreadLocals();
                Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
            }
        }).orTimeout(60, TimeUnit.SECONDS);
    }

    // Runs a backfill, asserts how many times its check opens a reader of the view, and lets the view's WAL apply it.
    private static void assertAppliedBackfillOpensViewReader(int expectedOpens, TestUtils.LeakProneCode backfill) throws Exception {
        assertViewReaderOpens(expectedOpens, backfill);
        drainWalQueue();
    }

    // A view with REFRESH LIMIT takes user rows below its limit, the frozen zone. The WAL apply would skip the rows of
    // a read-only partition, so a commit whose rows can fall into one is refused, before it reaches the view's WAL. A
    // commit into a writable partition of the frozen zone, also one whose floor partition is read-only but ends before
    // the commit's first row, is accepted. isViewReaderBusy says whether queries hold every pooled reader of the view.
    private void assertBackfillFollowsReadOnlyPartitions(boolean isViewReaderBusy) throws Exception {
        assertMemoryLeak(() -> {
            currentMicros = parseFloorPartialTimestamp("2024-01-10T00:00:00.000000Z");
            createBase();
            execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("""
                    INSERT INTO base VALUES
                    ('a', 1.0, '2024-01-01T00:10:00.000000Z'),
                    ('c', 3.0, '2024-01-03T00:10:00.000000Z'),
                    ('e', 5.0, '2024-01-05T00:10:00.000000Z'),
                    ('i', 9.0, '2024-01-09T00:10:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 2 DAYS");
            drainWalAndMatViewQueues();
            seal("price_1h", "2024-01-03");
            final long viewTxns = walTxnCount("price_1h");
            if (isViewReaderBusy) {
                failViewReaders();
            }

            // into the sealed day
            assertExceptionNoLeakCheck(
                    "INSERT INTO price_1h VALUES ('" + tsLiteral("2024-01-03T05:00:00") + "', 'x', 10.0)",
                    0,
                    "backfill rows fall into a read-only partition of materialized view [view=price_1h, minRowTs="
                            + tsLiteral("2024-01-03T05:00:00") + ", maxRowTs=" + tsLiteral("2024-01-03T05:00:00")
                            + ", partitionTs=" + tsLiteral("2024-01-03T00:00:00") + ']'
            );
            // across the sealed day, without a row in it
            assertExceptionNoLeakCheck(
                    "INSERT INTO price_1h VALUES ('" + tsLiteral("2024-01-02T05:00:00") + "', 'x', 10.0), ('"
                            + tsLiteral("2024-01-04T05:00:00") + "', 'y', 20.0)",
                    0,
                    "backfill rows fall into a read-only partition of materialized view [view=price_1h, minRowTs="
                            + tsLiteral("2024-01-02T05:00:00") + ", maxRowTs=" + tsLiteral("2024-01-04T05:00:00")
                            + ", partitionTs=" + tsLiteral("2024-01-03T00:00:00") + ']'
            );
            Assert.assertEquals(viewTxns, walTxnCount("price_1h"));

            // Into a writable day without a partition. The sealed 2024-01-03 is the partition with the greatest start
            // at or before the row, and it ends before it, at its partition ceiling and before the next partition.
            execute("INSERT INTO price_1h VALUES ('" + tsLiteral("2024-01-04T05:00:00") + "', 'x', 10.0)");
            // into a writable day before the sealed one
            execute("INSERT INTO price_1h VALUES ('" + tsLiteral("2024-01-02T05:00:00") + "', 'y', 20.0)");
            viewReaderFailure.set(null);
            drainWalAndMatViewQueues();
            Assert.assertEquals(viewTxns + 2, walTxnCount("price_1h"));
            assertQuery("price_1h ORDER BY ts, sym").timestamp("ts").noLeakCheck().expectSize().returns(replaceTs("""
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T05:00:00.000000Z\ty\t20.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-04T05:00:00.000000Z\tx\t10.0
                    2024-01-05T00:00:00.000000Z\te\t5.0
                    2024-01-09T00:00:00.000000Z\ti\t9.0
                    """));
            assertViewValid("price_1h");
        });
    }

    // An engine that starts over the files of another one, as after a restart, knows neither what the other one's
    // checks found nor which events it applied. A seal of 2024-01-04 applied before the restart: the first backfill
    // into the day is refused, and one into another day lands. Or the view's WAL still holds the seal, and the
    // restarted engine applies it after it took a backfill into another day, whose check found the whole view writable:
    // the same two follow.
    private void assertBackfillIntoSealedDayRefusedAfterRestart(boolean isSealApplied) throws Exception {
        assertMemoryLeak(() -> {
            createBackfillablePassthroughView();
            appendSeal("v", "2024-01-04");
            if (isSealApplied) {
                drainWalQueue();
            }
            restart((restarted, context) -> {
                final Backfills backfills = new Backfills(restarted, context);
                if (!isSealApplied) {
                    assertViewReaderOpens(1, () -> backfills.assertAccepted(ts("2024-01-03T05:00:00")));
                    drainWalQueue(restarted);
                }
                assertViewReaderOpens(1, () -> backfills.assertRefused(ts("2024-01-04T00:00:00"), ts("2024-01-04T05:00:00")));
                assertViewReaderOpens(1, () -> backfills.assertAccepted(ts("2024-01-05T05:00:00")));
                drainWalQueue(restarted);
                backfills.assertRows();
            });
        });
    }

    // Backfills passthrough view v, whose 2024-01-01 is split right after 20:00 and has one of the two parts sealed,
    // with a free reader of the view and while queries hold them all. The view refuses rows in the sealed part and rows
    // on both sides of its edge, takes rows in the other part and, with the first part sealed, in the next day too, and
    // the sealed part keeps its rows. CONVERT PARTITION then merges the parts, which makes the whole day read-only
    // without an event in the view's WAL: the view refuses rows in the part that took them, although no seal applied
    // since, and takes rows in the next day.
    private void assertBackfillIntoSplitPartition(boolean isFirstPartSealed) throws Exception {
        assertMemoryLeak(() -> {
            currentMicros = parseFloorPartialTimestamp("2024-01-10T00:00:00.000000Z");
            final long splitPartTimestamp = createViewWithSplitPartition();
            execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 1 HOUR");
            drainWalAndMatViewQueues();
            final long firstPartTimestamp = ts("2024-01-01T00:00:00");
            appendPartitionEvent("v", SEAL_TXN_TYPE, isFirstPartSealed ? firstPartTimestamp : splitPartTimestamp);
            drainWalQueue();

            final long rowInFirstPart = ts("2024-01-01T05:00:30");
            final long lastOfFirstPart = splitPartTimestamp - 1;
            final long rowInLastPart = ts("2024-01-01T21:00:30");
            final Backfills backfills = new Backfills();
            for (boolean isViewReaderBusy : new boolean[]{false, true}) {
                if (isViewReaderBusy) {
                    failViewReaders();
                }
                if (isFirstPartSealed) {
                    backfills.assertRefused(firstPartTimestamp, rowInFirstPart);
                    backfills.assertRefused(firstPartTimestamp, lastOfFirstPart);
                    backfills.assertRefused(firstPartTimestamp, lastOfFirstPart, splitPartTimestamp);
                    backfills.assertAccepted(splitPartTimestamp);
                    backfills.assertAccepted(rowInLastPart);
                    backfills.assertAccepted(splitPartTimestamp, ts("2024-01-02T00:00:30"));
                } else {
                    backfills.assertRefused(splitPartTimestamp, splitPartTimestamp);
                    backfills.assertRefused(splitPartTimestamp, rowInLastPart);
                    backfills.assertRefused(splitPartTimestamp, rowInFirstPart, rowInLastPart);
                    backfills.assertAccepted(rowInFirstPart);
                    backfills.assertAccepted(lastOfFirstPart);
                    backfills.assertAccepted(rowInFirstPart, lastOfFirstPart);
                }
                viewReaderFailure.set(null);
            }
            drainWalAndMatViewQueues();
            backfills.assertRows();
            assertQuery("SELECT minTimestamp, numRows FROM table_partitions('v') WHERE readOnly")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns(replaceTs("minTimestamp\tnumRows\n" + (isFirstPartSealed ? "2024-01-01T00:00:00.000000Z\t1201\n" : "2024-01-01T20:01:00.000000Z\t319\n")));

            final long rowInWritablePart = isFirstPartSealed ? rowInLastPart : rowInFirstPart;
            backfills.assertAccepted(rowInWritablePart);
            execute("ALTER MATERIALIZED VIEW v CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();
            assertPartitions("v", """
                    name\treadOnly
                    2024-01-01\ttrue
                    2024-01-02\tfalse
                    2024-01-03\tfalse
                    """);
            backfills.assertRefused(firstPartTimestamp, rowInWritablePart);
            backfills.assertAccepted(ts("2024-01-02T00:00:30"));
            drainWalQueue();
            backfills.assertRows();
            assertWalApplied("v");
            assertViewValid("v");
        });
    }

    // Backfills 2024-01-04 of passthrough view v with rows of the symbol, priced from 0 on: one row, 10_000 rows, and
    // five rows with a commit for every two. None of the commits opens a reader of the view, and neither do the two
    // checks of a request on a new WAL writer, the one before any table commits and the one of the commit. Then the
    // view's WAL applies, and the view has each row once.
    private void assertBackfillsOpenNoViewReader(String symbol) throws Exception {
        assertViewReaderOpens(0, () -> execute("INSERT INTO v (sym, price, ts) VALUES ('" + symbol + "', 0.0, '2024-01-04T05:00')"));
        assertViewReaderOpens(0, () -> execute("INSERT INTO v (sym, price, ts) SELECT '" + symbol
                + "', x, timestamp_sequence('2024-01-04', 1_000_000L) FROM long_sequence(10_000)"));
        assertViewReaderOpens(0, () -> execute("INSERT BATCH 2 INTO v (sym, price, ts) SELECT '" + symbol
                + "', 10_000 + x, timestamp_sequence('2024-01-04', 1_000_000L) FROM long_sequence(5)"));
        final MatViewBackfillValidator validator = new MatViewBackfillValidator(engine, engine.verifyTableName("v"));
        final long row = ts("2024-01-04T05:00:00");
        assertViewReaderOpens(0, () -> validator.precheck(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, row, row));
        assertViewReaderOpens(0, () -> validator.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, row, row));
        drainWalQueue();
        assertQuery("SELECT count(), count_distinct(price::LONG), min(price), max(price) FROM v WHERE sym = '" + symbol + "'")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("""
                        count\tcount_distinct\tmin\tmax
                        10006\t10006\t0.0\t10005.0
                        """);
    }

    // The apply of a seal of 2024-01-04 fails before its commit, and the view's WAL suspends. The day is writable, but
    // the seal can still apply, so each backfill into it opens a reader of the view, and the view's WAL takes the rows.
    // RESUME WAL applies the seal ahead of them: the apply drops them, and the view refuses the next row of the day.
    // RESUME WAL FROM TXN skips the seal instead: the view keeps them, the next backfill looks once more, and the one
    // after it does not.
    private void assertFailedSealKeepsBackfillsLooking(boolean isSealSkipped) throws Exception {
        assertMemoryLeak(() -> {
            createBackfillablePassthroughView();
            final TableToken viewToken = engine.verifyTableName("v");
            appendSeal("v", "2024-01-04");
            final long sealSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken);
            beforePartitionEventCommit.set(() -> {
                throw CairoException.nonCritical().put("simulated seal failure");
            });
            drainWalQueue();
            Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(viewToken));
            final Backfills backfills = new Backfills();
            assertViewReaderOpens(1, () -> backfills.assertAccepted(ts("2024-01-04T05:00:00")));
            assertViewReaderOpens(1, () -> backfills.assertAccepted(ts("2024-01-04T06:00:00")));

            execute("ALTER MATERIALIZED VIEW v RESUME WAL" + (isSealSkipped ? " FROM TXN " + (sealSeqTxn + 1) : ""));
            drainWalQueue();
            assertWalApplied("v");
            if (isSealSkipped) {
                assertAppliedBackfillOpensViewReader(1, () -> backfills.assertAccepted(ts("2024-01-04T07:00:00")));
                assertAppliedBackfillOpensViewReader(0, () -> backfills.assertAccepted(ts("2024-01-04T08:00:00")));
            } else {
                backfills.removeRows(ts("2024-01-04T00:00:00"), ts("2024-01-05T00:00:00"));
                assertAppliedBackfillOpensViewReader(1, () -> backfills.assertRefused(ts("2024-01-04T00:00:00"), ts("2024-01-04T07:00:00")));
            }
            backfills.assertRows();
            assertViewValid("v");
        });
    }

    // The apply of a seal of 2024-01-02 fails before its commit, and the view's WAL suspends. The view has no read-only
    // partition, but the seal can make one once it applies, so each refresh opens the view's reader to look for one, and
    // writes both days. RESUME WAL applies the seal ahead of the refreshes' commits: the day keeps its row, and the next
    // refresh leaves it out. Upsert keys of the view change nothing in that, and RESUME WAL alone repairs it.
    private void assertFailedSealKeepsRefreshesLooking(boolean hasUpsertKeys) throws Exception {
        assertMemoryLeak(() -> {
            createViewWithFailedSeal(hasUpsertKeys);
            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainWalQueue();
            assertWalApplied("price_1h");
            assertViewRows("price_1h", fourDays(2, 30));
            assertRefreshLeavesSealedDayOut(40);
            assertViewRows("price_1h", fourDays(2, 40));
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    // Backfills three days of passthrough view v on the given engine, each once the view's WAL has applied the one
    // before. Only the first check opens a reader of the view.
    private void assertOnlyFirstBackfillOpensViewReader(CairoEngine node, SqlExecutionContext context) throws Exception {
        final Backfills backfills = new Backfills(node, context);
        for (int day = 3; day < 6; day++) {
            final long row = ts("2024-01-0" + day + "T05:00:00");
            assertViewReaderOpens(day == 3 ? 1 : 0, () -> backfills.assertAccepted(row));
            drainWalQueue(node);
        }
        backfills.assertRows();
    }

    // The refusal repeats when the client sends the same rows again, so it carries the marker that tells the ingestion
    // protocols not to retry, both in the check that a protocol runs before a request commits and in the check of the
    // commit. The read-only partition is the view's last one here: the MANUAL view has not refreshed the base's row of
    // 2024-01-09, which moves the limit past the view's last day. isViewReaderBusy says whether queries hold every
    // pooled reader of the view.
    private void assertBackfillRefusalCarriesSchemaMismatchMarker(boolean isViewReaderBusy) throws Exception {
        assertMemoryLeak(() -> {
            currentMicros = parseFloorPartialTimestamp("2024-01-10T00:00:00.000000Z");
            createBase();
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL AS (" + VIEW_SQL + ") PARTITION BY DAY");
            insertFourDays("base");
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainWalAndMatViewQueues();
            assertViewRows("price_1h", FOUR_DAYS);
            execute("INSERT INTO base VALUES ('i', 9.0, '2024-01-09T00:10:00.000000Z')");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 2 DAYS");
            drainWalAndMatViewQueues();
            seal("price_1h", "2024-01-04");
            final TableToken viewToken = engine.verifyTableName("price_1h");
            final MatViewBackfillValidator validator = new MatViewBackfillValidator(engine, viewToken);
            if (isViewReaderBusy) {
                failViewReaders();
            }
            for (boolean isPrecheck : new boolean[]{true, false}) {
                final WalPreCommitValidator check = isPrecheck ? validator::precheck : validator;
                try {
                    check.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, ts("2024-01-04T05:00:00"), ts("2024-01-04T06:00:00"));
                    Assert.fail("expected the refusal of rows in a read-only partition");
                } catch (CairoException e) {
                    TestUtils.assertEquals(
                            "backfill rows fall into a read-only partition of materialized view [view=price_1h, minRowTs="
                                    + tsLiteral("2024-01-04T05:00:00") + ", maxRowTs=" + tsLiteral("2024-01-04T06:00:00")
                                    + ", partitionTs=" + tsLiteral("2024-01-04T00:00:00") + ']',
                            e.getFlyweightMessage()
                    );
                    Assert.assertTrue(e.isSchemaMismatch());
                    Assert.assertFalse(e.isCritical());
                }
                // the refresh job's writes pass
                check.validate(WalTxnType.MAT_VIEW_DATA, WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE, ts("2024-01-04T05:00:00"), ts("2024-01-04T06:00:00"));
                check.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE, ts("2024-01-04T05:00:00"), ts("2024-01-04T06:00:00"));
                // as do rows in a writable partition of the frozen zone, and rows after the sealed last partition
                check.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, ts("2024-01-03T05:00:00"), ts("2024-01-03T06:00:00"));
                check.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, ts("2024-01-05T05:00:00"), ts("2024-01-05T06:00:00"));
                // only the check of a commit records the rows it accepts: the last bucket's end plus the limit
                Assert.assertEquals(isPrecheck ? Long.MIN_VALUE : ts("2024-01-07T07:00:00"), getViewState(viewToken).getAcceptedBackfillFrontier());
            }
            viewReaderFailure.set(null);
        });
    }

    // Seals the view's partition of sealedDay, and writes a replace commit with the given rows straight into the
    // view's WAL, as a refresh that read the view's partitions before the seal applied does. The apply skips the
    // sealed partition and applies the commit to the others, and logs the skip at INFO: for a view it is a race,
    // not an incident. The view's partitions and its min and max timestamps follow the rows it keeps.
    private void assertReplaceCommitOverSealedPartition(
            String sealedDay,
            String lo,
            String hi,
            String[] rowTimestamps,
            String expectedRows,
            String expectedPartitions,
            String expectedMinTs,
            String expectedMaxTs
    ) throws Exception {
        for (boolean hasUpsertKeys : new boolean[]{false, true}) {
            createBaseAndView();
            if (hasUpsertKeys) {
                addUpsertKeys("price_1h");
            }
            seal("price_1h", sealedDay);
            final LogCapture capture = new LogCapture();
            capture.start();
            try {
                commitReplaceRange("price_1h", lo, hi, rowTimestamps);
                drainWalQueue();
                capture.drain();
                assertWalApplied("price_1h");
                Assert.assertEquals(1, capture.countLoggedRE(String.format(READ_ONLY_SKIP_LOG, "I", "price_1h")));
                Assert.assertEquals(0, capture.countLoggedRE(String.format(READ_ONLY_SKIP_LOG, "C", "price_1h")));
            } finally {
                capture.stop();
            }
            assertViewRows("price_1h", expectedRows);
            assertPartitions("price_1h", expectedPartitions);
            try (TableReader reader = engine.getReader("price_1h")) {
                Assert.assertEquals(ts(expectedMinTs), reader.getMinTimestamp());
                Assert.assertEquals(ts(expectedMaxTs), reader.getMaxTimestamp());
            }
            assertViewValid("price_1h");
            execute("DROP MATERIALIZED VIEW price_1h");
            execute("DROP TABLE base");
            drainWalAndMatViewQueues();
        }
    }

    // A passthrough view with EXPIRE ROWS over rows on four days: 2024-01-01 and 2024-01-03 are partly expired,
    // 2024-01-02 is fully expired, and 2024-01-04 is the active partition, which the cleanup never touches. The event
    // of the given type marks 2024-01-01 and 2024-01-02, and the cleanup leaves them alone, in every sweep: it compacts
    // only 2024-01-03, in one commit. Without the skip, each sweep writes a commit for each marked day, which the apply
    // discards over a read-only partition and which suspends the view over a delta-active one.
    private void assertRowExpiryCleanupSkipsMarkedPartitions(byte walTxnType, String expectedPartitions) throws Exception {
        createBase();
        execute("CREATE MATERIALIZED VIEW v AS (SELECT * FROM base) PARTITION BY DAY EXPIRE ROWS WHEN price < 0");
        execute("""
                INSERT INTO base VALUES
                ('a', -1.0, '2024-01-01T01:00:00.000000Z'), ('a', 1.0, '2024-01-01T02:00:00.000000Z'),
                ('b', -2.0, '2024-01-02T01:00:00.000000Z'), ('b', -3.0, '2024-01-02T02:00:00.000000Z'),
                ('c', -4.0, '2024-01-03T01:00:00.000000Z'), ('c', 3.0, '2024-01-03T02:00:00.000000Z'),
                ('d', 4.0, '2024-01-04T01:00:00.000000Z')
                """);
        drainWalAndMatViewQueues();
        applyPartitionEvent("v", walTxnType, "2024-01-01");
        applyPartitionEvent("v", walTxnType, "2024-01-02");
        final long viewTxns = walTxnCount("v");

        runRowExpiryCleanup("v", true);
        assertViewTxns("v", viewTxns, """
                minTimestamp\tmaxTimestamp\trowCount
                2024-01-03T02:00:00.000000Z\t2024-01-03T02:00:00.000000Z\t1
                """);
        // the next sweep finds nothing to do
        runRowExpiryCleanup("v", false);
        Assert.assertEquals(viewTxns + 1, walTxnCount("v"));

        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("v")));
        assertQuery("SELECT name, numRows, readOnly, isParquet, isRemotelyServed FROM table_partitions('v') ORDER BY name")
                .noLeakCheck()
                .expectSize()
                .returns(expectedPartitions);
        // the read filter hides the expired rows that the marked days keep
        assertQuery("v ORDER BY ts").timestamp("ts").noLeakCheck().returns(replaceTs("""
                sym\tprice\tts
                a\t1.0\t2024-01-01T02:00:00.000000Z
                c\t3.0\t2024-01-03T02:00:00.000000Z
                d\t4.0\t2024-01-04T01:00:00.000000Z
                """));
    }

    // A passthrough view with EXPIRE ROWS whose 2024-01-01 an out-of-order write splits into two parts, both with
    // expired rows. With one of the parts read-only, the cleanup leaves the whole day alone, as a replace commit of
    // the day would replace the writable part only. It compacts 2024-01-02, in one commit. The day keeps fewer rows
    // than either part holds, so a sweep that counted only the writable part's rows would still compact it.
    private void assertRowExpiryCleanupSkipsSplitPartition(boolean isFirstPartSealed) throws Exception {
        // Merge-append folds a backdated write into the partition instead of splitting it.
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 4 << 10);
        setProperty(PropertyKey.CAIRO_O3_LAST_PARTITION_MAX_SPLITS, 2);
        assertMemoryLeak(() -> {
            createBase();
            execute("CREATE MATERIALIZED VIEW v AS (SELECT * FROM base) PARTITION BY DAY EXPIRE ROWS WHEN price < 0");
            // 1_320 rows a minute apart from 00:00, the first 1_149 expired
            execute("INSERT INTO base SELECT 'a', x - 1_150, timestamp_sequence('2024-01-01', 60_000_000L) FROM long_sequence(1_320)");
            drainWalAndMatViewQueues();
            // the out-of-order write splits 2024-01-01 at 20:01, and all its rows are expired
            execute("INSERT INTO base SELECT 'b', -x, timestamp_sequence('2024-01-01T20:01', 1_000_000L) FROM long_sequence(200)");
            drainWalAndMatViewQueues();
            execute("""
                    INSERT INTO base VALUES
                    ('c', -1.0, '2024-01-02T01:00:00.000000Z'), ('c', 1.0, '2024-01-02T02:00:00.000000Z'),
                    ('d', 1.0, '2024-01-03T01:00:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            assertSplitPartitions("""
                    minTimestamp\tnumRows\treadOnly
                    2024-01-01T00:00:00.000000Z\t1201\tfalse
                    2024-01-01T20:01:00.000000Z\t319\tfalse
                    2024-01-02T01:00:00.000000Z\t2\tfalse
                    2024-01-03T01:00:00.000000Z\t1\tfalse
                    """);
            final long splitPartTimestamp;
            try (TableReader reader = engine.getReader("v")) {
                splitPartTimestamp = reader.getPartitionTimestampByIndex(1);
            }
            // the second part starts right after the last row of the first one
            Assert.assertEquals(ts("2024-01-01T20:00:00") + 1, splitPartTimestamp);
            appendPartitionEvent("v", SEAL_TXN_TYPE, isFirstPartSealed ? ts("2024-01-01T00:00:00") : splitPartTimestamp);
            drainWalQueue();
            final long viewTxns = walTxnCount("v");

            runRowExpiryCleanup("v", true);
            assertViewTxns("v", viewTxns, """
                    minTimestamp\tmaxTimestamp\trowCount
                    2024-01-02T02:00:00.000000Z\t2024-01-02T02:00:00.000000Z\t1
                    """);
            runRowExpiryCleanup("v", false);
            Assert.assertEquals(viewTxns + 1, walTxnCount("v"));
            assertSplitPartitions("""
                    minTimestamp\tnumRows\treadOnly
                    2024-01-01T00:00:00.000000Z\t1201\t%s
                    2024-01-01T20:01:00.000000Z\t319\t%s
                    2024-01-02T02:00:00.000000Z\t1\tfalse
                    2024-01-03T01:00:00.000000Z\t1\tfalse
                    """.formatted(isFirstPartSealed, !isFirstPartSealed));
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("v")));
        });
    }

    // Runs the code and asserts the number of TRUNCATEs of the table that its WAL apply applied: ones that keep the
    // read-only partitions, and ones that remove all partitions.
    private static void assertAppliedTruncates(String tableName, int keepingCount, int fullCount, TestUtils.LeakProneCode code) throws Exception {
        final LogCapture capture = new LogCapture();
        capture.start();
        try {
            code.run();
            capture.drain();
            Assert.assertEquals(keepingCount, capture.countLoggedRE(String.format(KEEPING_TRUNCATE_LOG, tableName)));
            Assert.assertEquals(fullCount, capture.countLoggedRE(String.format(FULL_TRUNCATE_LOG, tableName)));
        } finally {
            capture.stop();
        }
    }

    private void assertMinMaxTimestamps(String tableName, String expectedMinTs, String expectedMaxTs) {
        try (TableReader reader = engine.getReader(tableName)) {
            Assert.assertEquals(ts(expectedMinTs), reader.getMinTimestamp());
            Assert.assertEquals(ts(expectedMaxTs), reader.getMaxTimestamp());
        }
    }

    // A passthrough view whose 2024-01-01 an out-of-order write splits into two parts, and whose WAL holds a seal of
    // one of them that has not applied when a full refresh truncates the view. The truncate keeps both parts of the
    // day, as it keeps the whole of a logical partition with a read-only part, and removes the other days. The
    // refresh's replace commit of the day replaces the writable part and skips the sealed one, so the view ends with
    // the base's rows: had the truncate removed the writable part, the commit could not bring its rows back. The base
    // no longer holds 2024-01-02, and neither does the view.
    private void assertTruncateKeepsSplitPartitionWithSealedPart(boolean isFirstPartSealed) throws Exception {
        assertMemoryLeak(() -> {
            final long splitPartTimestamp = createViewWithSplitPartition();
            execute("ALTER TABLE base DROP PARTITION LIST '2024-01-02'");
            drainWalAndMatViewQueues();
            assertSplitPartitions("""
                    minTimestamp\tnumRows\treadOnly
                    2024-01-01T00:00:00.000000Z\t1201\tfalse
                    2024-01-01T20:01:00.000000Z\t319\tfalse
                    2024-01-02T01:00:00.000000Z\t1\tfalse
                    2024-01-03T01:00:00.000000Z\t1\tfalse
                    """);
            appendPartitionEvent("v", SEAL_TXN_TYPE, isFirstPartSealed ? ts("2024-01-01T00:00:00") : splitPartTimestamp);

            assertAppliedTruncates("v", 1, 0, () -> {
                execute("REFRESH MATERIALIZED VIEW v FULL");
                drainMatViewQueue(engine);
                drainWalQueue();
            });
            assertSplitPartitions("""
                    minTimestamp\tnumRows\treadOnly
                    2024-01-01T00:00:00.000000Z\t1201\t%s
                    2024-01-01T20:01:00.000000Z\t319\t%s
                    2024-01-03T01:00:00.000000Z\t1\tfalse
                    """.formatted(isFirstPartSealed, !isFirstPartSealed));
            assertSqlEquals("v", "base");
            assertWalApplied("v");
            assertViewValid("v");
        });
    }

    // A full refresh while the view's WAL holds a seal of 2024-01-01 that has not applied yet: the seal applies
    // before the truncate, which keeps the sealed day and clears the writable ones, and the refresh recomputes them
    // from the base, which no longer holds 2024-01-01 and 2024-01-03. Later refreshes write into a recomputed day and
    // past the last one.
    private void assertTruncateKeepsUnappliedSealOfFirstPartition(boolean isParquet) throws Exception {
        createBaseAndView();
        if (isParquet) {
            execute("ALTER MATERIALIZED VIEW price_1h CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
        }
        execute("ALTER TABLE base DROP PARTITION LIST '2024-01-01', '2024-01-03'");
        drainWalAndMatViewQueues();
        appendSeal("price_1h", "2024-01-01");
        assertAppliedTruncates("price_1h", 1, 0, () -> {
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainMatViewQueue(engine);
            drainWalQueue();
        });
        assertViewRows("price_1h", """
                ts\tsym\tprice
                2024-01-01T00:00:00.000000Z\ta\t1.0
                2024-01-02T00:00:00.000000Z\tb\t2.0
                2024-01-04T00:00:00.000000Z\td\t4.0
                """);
        assertQuery("SELECT name, readOnly, isParquet FROM table_partitions('price_1h') ORDER BY name")
                .noLeakCheck()
                .expectSize()
                .returns("""
                        name\treadOnly\tisParquet
                        2024-01-01\ttrue\t%s
                        2024-01-02\tfalse\tfalse
                        2024-01-04\tfalse\tfalse
                        """.formatted(isParquet));
        assertMinMaxTimestamps("price_1h", "2024-01-01T00:00:00", "2024-01-04T00:00:00");
        assertWalApplied("price_1h");
        assertViewValid("price_1h");
        assertViewCaughtUp("price_1h");

        execute("INSERT INTO base VALUES ('b', 22.0, '2024-01-02T00:20:00.000000Z'), ('e', 5.0, '2024-01-05T00:10:00.000000Z')");
        drainWalAndMatViewQueues();
        assertViewRows("price_1h", """
                ts\tsym\tprice
                2024-01-01T00:00:00.000000Z\ta\t1.0
                2024-01-02T00:00:00.000000Z\tb\t22.0
                2024-01-04T00:00:00.000000Z\td\t4.0
                2024-01-05T00:00:00.000000Z\te\t5.0
                """);
        assertWalApplied("price_1h");
        assertViewValid("price_1h");
    }

    // Runs the view's ALTER, if any, and then two full refreshes, see testFullRefreshKeepsSealedPartition(). At the
    // first one, the view's newest row lies past the end of the base, five hours into its day, so that only a refresh
    // up to the row itself removes it.
    private void assertFullRefreshKeepsSealedPartition(@Nullable String alter) throws Exception {
        currentMicros = parseFloorPartialTimestamp("2024-01-06T00:00:00.000000Z");
        createBaseAndView();
        execute("INSERT INTO base VALUES ('e', 5.0, '2024-01-05T05:10:00.000000Z')");
        if (alter != null) {
            execute("ALTER MATERIALIZED VIEW price_1h " + alter);
        }
        drainWalAndMatViewQueues();
        seal("price_1h", "2024-01-01");
        execute("ALTER TABLE base DROP PARTITION LIST '2024-01-01', '2024-01-02', '2024-01-05'");
        execute("INSERT INTO base VALUES ('c', 33.0, '2024-01-03T00:20:00.000000Z')");
        drainWalAndMatViewQueues();
        assertViewRows("price_1h", """
                ts\tsym\tprice
                2024-01-01T00:00:00.000000Z\ta\t1.0
                2024-01-02T00:00:00.000000Z\tb\t2.0
                2024-01-03T00:00:00.000000Z\tc\t33.0
                2024-01-04T00:00:00.000000Z\td\t4.0
                2024-01-05T05:00:00.000000Z\te\t5.0
                """);

        assertAppliedTruncates("price_1h", 1, 0, () -> {
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
        });
        final String rebuiltRows = """
                ts\tsym\tprice
                2024-01-01T00:00:00.000000Z\ta\t1.0
                2024-01-03T00:00:00.000000Z\tc\t33.0
                2024-01-04T00:00:00.000000Z\td\t4.0
                """;
        assertViewRows("price_1h", rebuiltRows);
        assertPartitions("price_1h", """
                name\treadOnly
                2024-01-01\ttrue
                2024-01-03\tfalse
                2024-01-04\tfalse
                """);
        assertViewValid("price_1h");
        assertViewCaughtUp("price_1h");

        // the TRUNCATE of the base leaves the view's rows in place, so the full refresh's truncate removes the writable ones
        execute("TRUNCATE TABLE base");
        drainWalAndMatViewQueues();
        assertViewRows("price_1h", rebuiltRows);
        assertAppliedTruncates("price_1h", 1, 0, () -> {
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
        });
        assertViewRows("price_1h", """
                ts\tsym\tprice
                2024-01-01T00:00:00.000000Z\ta\t1.0
                """);
        assertPartitions("price_1h", """
                name\treadOnly
                2024-01-01\ttrue
                """);
        assertViewValid("price_1h");
        assertViewCaughtUp("price_1h");
    }

    // Passthrough view v, whose 2024-01-01 is split right after 20:00, has one of the two parts sealed, and one late
    // batch has a row in each part. The refresh writes the base's rows of the other part alone: from the split to the
    // late row when the first part is sealed, and from the late row to the split when the last one is. The view then
    // has all the base's rows but the late one of the sealed part.
    private void assertIncrementalRefreshOfSplitPartition(boolean isFirstPartSealed) throws Exception {
        assertMemoryLeak(() -> {
            final long splitPartTimestamp = createViewWithSplitPartition();
            appendPartitionEvent("v", SEAL_TXN_TYPE, isFirstPartSealed ? ts("2024-01-01T00:00:00") : splitPartTimestamp);
            drainWalQueue();
            final long viewTxns = walTxnCount("v");

            execute("INSERT INTO base VALUES ('x', 5.0, '2024-01-01T05:00:30.000000Z'), ('x', 21.0, '2024-01-01T21:00:30.000000Z')");
            drainWalAndMatViewQueues();
            // the late row, and the rows of the 60 minutes from 20:01 to 21:00 and of the 200 seconds from 20:01:00 on,
            // or those of the 900 minutes from 05:01 to 20:00
            assertViewTxns("v", viewTxns, "minTimestamp\tmaxTimestamp\trowCount\n\t\tnull\n" + (isFirstPartSealed
                    ? "2024-01-01T20:01:00.000000Z\t2024-01-01T21:00:30.000000Z\t261\n"
                    : "2024-01-01T05:00:30.000000Z\t2024-01-01T20:00:00.000000Z\t901\n"));
            assertSqlEquals("v", "SELECT * FROM base WHERE ts != '" + (isFirstPartSealed ? "2024-01-01T05:00:30" : "2024-01-01T21:00:30") + "'");
            assertViewValid("v");
            assertViewCaughtUp("v");
        });
    }

    // Asserts what a scan of the table's WAL from fromTxn up to its last sequenced transaction gives a refresh.
    private static void assertScannedIntervals(TableToken tableToken, long fromTxn, boolean hasTruncate, LongList expected) {
        try (WalTxnRangeLoader loader = new WalTxnRangeLoader(configuration); Path path = new Path()) {
            final LongList intervals = new LongList();
            loader.load(engine, path, tableToken, intervals, fromTxn, engine.getTableSequencerAPI().lastTxn(tableToken));
            Assert.assertEquals(hasTruncate, loader.hasTruncate());
            TestUtils.assertEquals(expected, intervals);
        }
    }

    // A replace commit A of 2024-01-01, a seal of that day, and a replace commit B of the same day. B covers A, and the
    // WAL apply skips a commit that a later one covers when it applies both in one pass. Across the seal it must not: A
    // applies before the seal, and B, after it, leaves the sealed day alone, so A's row is what the day ends with. One
    // view applies the three transactions one by one, the other in one pass, and both end the same, with or without
    // upsert keys, as a replica that batches the view's transactions apart from its primary has to.
    private void assertSealBetweenCoveringReplaceCommitsAppliesAlike(boolean hasUpsertKeys) throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            execute("CREATE MATERIALIZED VIEW stepwise AS (" + VIEW_SQL + ") PARTITION BY DAY");
            execute("CREATE MATERIALIZED VIEW one_pass AS (" + VIEW_SQL + ") PARTITION BY DAY");
            if (hasUpsertKeys) {
                addUpsertKeys("stepwise");
                addUpsertKeys("one_pass");
            }
            insertFourDays("base");
            drainWalAndMatViewQueues();

            commitReplaceRange("stepwise", "2024-01-01T00:00:00", "2024-01-02T00:00:00", "2024-01-01T03:00:00");
            drainWalQueue();
            seal("stepwise", "2024-01-01");
            commitReplaceRange("stepwise", "2024-01-01T00:00:00", "2024-01-02T00:00:00", "2024-01-01T04:00:00");
            drainWalQueue();

            commitReplaceRange("one_pass", "2024-01-01T00:00:00", "2024-01-02T00:00:00", "2024-01-01T03:00:00");
            appendSeal("one_pass", "2024-01-01");
            commitReplaceRange("one_pass", "2024-01-01T00:00:00", "2024-01-02T00:00:00", "2024-01-01T04:00:00");
            drainWalQueue();

            for (String view : new String[]{"stepwise", "one_pass"}) {
                assertWalApplied(view);
                assertViewRows(view, """
                        ts\tsym\tprice
                        2024-01-01T03:00:00.000000Z\tx\t100.0
                        2024-01-02T00:00:00.000000Z\tb\t2.0
                        2024-01-03T00:00:00.000000Z\tc\t3.0
                        2024-01-04T00:00:00.000000Z\td\t4.0
                        """);
                assertPartitions(view, """
                        name\treadOnly
                        2024-01-01\ttrue
                        2024-01-02\tfalse
                        2024-01-03\tfalse
                        2024-01-04\tfalse
                        """);
            }
        });
    }

    // Late base rows into the sealed 2024-01-02 and into 2024-01-03, see insertLateRows(): their refresh opens the
    // view's reader once, and writes the row of 2024-01-03 alone.
    private void assertRefreshLeavesSealedDayOut(int minute) throws Exception {
        assertRefreshLeavesSealedDayOut(engine, sqlExecutionContext, minute);
    }

    private void assertRefreshLeavesSealedDayOut(CairoEngine node, SqlExecutionContext context, int minute) throws Exception {
        assertRefreshOfLateRows(node, context, minute, 1, "2024-01-03T00:00:00.000000Z\t2024-01-03T00:00:00.000000Z\t1\n");
    }

    // Late base rows into 2024-01-02 and 2024-01-03, see insertLateRows(): asserts how many times their refresh opens
    // the view's reader, and the timestamp range and the row count of the transaction it writes the view's rows with.
    private void assertRefreshOfLateRows(
            CairoEngine node,
            SqlExecutionContext context,
            int minute,
            int expectedViewReaderOpens,
            String expectedTxn
    ) throws Exception {
        assertRefresh(node, context, "price_1h", insertLateRowsSql(minute), expectedViewReaderOpens, expectedTxn);
    }

    // Runs the statement, which changes the base or refreshes the view, and the refresh it triggers: asserts how many
    // times the refresh opens the view's reader, and the transactions it writes the view's rows with, see walTxn().
    private void assertRefresh(String viewName, String refreshTrigger, int expectedViewReaderOpens, String expectedTxns) throws Exception {
        assertRefresh(engine, sqlExecutionContext, viewName, refreshTrigger, expectedViewReaderOpens, expectedTxns);
    }

    private void assertRefresh(
            CairoEngine node,
            SqlExecutionContext context,
            String viewName,
            String refreshTrigger,
            int expectedViewReaderOpens,
            String expectedTxns
    ) throws Exception {
        final long viewTxn = node.getTableSequencerAPI().lastTxn(node.verifyTableName(viewName));
        node.execute(refreshTrigger, context);
        drainWalQueue(node);
        runRefreshJob(node, expectedViewReaderOpens);
        drainWalQueue(node);
        assertQuery("SELECT minTimestamp, maxTimestamp, rowCount FROM wal_transactions('" + viewName + "') WHERE sequencerTxn > " + viewTxn + " AND rowCount IS NOT NULL")
                .withEngine(node)
                .withContext(context)
                .noLeakCheck()
                .noRandomAccess()
                .returns("minTimestamp\tmaxTimestamp\trowCount\n" + expectedTxns);
    }

    // Runs the refresh that waits for the view, and applies it: it writes one row for the sealed day, which the apply skips,
    // the view has the expected rows, only the sealed day is read-only, and neither the view nor its WAL reports a failure.
    private void assertRefreshSkipsSealedDay(
            CairoEngine node,
            SqlExecutionContext context,
            String viewName,
            String sealedDay,
            String expectedRows
    ) throws Exception {
        final LogCapture capture = new LogCapture();
        capture.start();
        try {
            drainMatViewQueue(node);
            viewReaderFailure.set(null);
            drainWalQueue(node);
            capture.drain();
            assertQuery("SELECT suspended, writerTxn = sequencerTxn AS applied, errorMessage FROM wal_tables() WHERE name = '" + viewName + "'")
                    .withEngine(node)
                    .withContext(context)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("suspended\tapplied\terrorMessage\nfalse\ttrue\t\n");
            final String sealedRow = READ_ONLY_SKIP_LOG + ".*timestamp=" + sealedDay + "T00:00:00\\.000000Z, numRows=1\\b";
            Assert.assertEquals(1, capture.countLoggedRE(String.format(sealedRow, "I", viewName)));
            Assert.assertEquals(0, capture.countLoggedRE(String.format(sealedRow, "C", viewName)));
        } finally {
            capture.stop();
        }
        assertQuery(viewName + " ORDER BY ts, sym").withEngine(node).withContext(context).timestamp("ts").noLeakCheck().expectSize().returns(expectedRows);
        assertQuery("SELECT name FROM table_partitions('" + viewName + "') WHERE readOnly")
                .withEngine(node)
                .withContext(context)
                .noLeakCheck()
                .noRandomAccess()
                .returns("name\n" + sealedDay + '\n');
        assertQuery("SELECT view_status = 'invalid' AS is_invalid, last_refresh_error FROM materialized_views() WHERE view_name = '" + viewName + "'")
                .withEngine(node)
                .withContext(context)
                .noLeakCheck()
                .noRandomAccess()
                .returns("is_invalid\tlast_refresh_error\nfalse\t\n");
    }

    // Builds the base and the view of createBaseAndView(), and runs the view's ALTER, if any. Asserts how many times
    // the refresh that the statement triggers opens the view's reader, and that the view ends with the rows of viewSql.
    // The first build opens it once.
    private void assertRefreshOpensViewReader(int expectedOpens, @Nullable String alter, String refreshTrigger, String viewSql) throws Exception {
        viewReaderOpens.set(0);
        createBaseAndView();
        Assert.assertEquals("first build", 1, viewReaderOpens.get());
        if (alter != null) {
            execute("ALTER MATERIALIZED VIEW price_1h " + alter);
            drainWalAndMatViewQueues();
        }
        final long viewTxns = walTxnCount("price_1h");
        execute(refreshTrigger);
        drainWalQueue();
        viewReaderOpens.set(0);
        drainMatViewQueue(engine);
        Assert.assertEquals((alter != null ? alter + "; " : "") + refreshTrigger, expectedOpens, viewReaderOpens.get());
        Assert.assertTrue("the refresh must write into the view", walTxnCount("price_1h") > viewTxns);
        drainWalQueue();
        assertSqlEquals("SELECT ts, sym, price FROM price_1h ORDER BY ts, sym", "(" + viewSql + ") ORDER BY ts, sym");
        execute("DROP MATERIALIZED VIEW price_1h");
        execute("DROP TABLE base");
        drainWalQueue();
    }

    // Runs the statement, which changes the base or refreshes price_1h, and the refresh it triggers. After each commit of
    // the refresh but the last, the view must report that the refresh replaces nothing below expectedLo, and something
    // below the timestamp after it: the bucket that starts at expectedLo.
    private void assertRunningRefreshLo(String expectedLo, String refreshTrigger) throws Exception {
        final MatViewState viewState = getViewState(engine.verifyTableName("price_1h"));
        final long lo = ts(expectedLo);
        final TreeSet<String> answers = new TreeSet<>();
        execute(refreshTrigger);
        drainWalQueue();
        try (MatViewRefreshJob job = createMatViewRefreshJob(engine)) {
            job.setOnBatchCommittedForTesting(() -> answers.add(viewState.hasRunningRefreshBelow(lo) + " " + viewState.hasRunningRefreshBelow(lo + 1)));
            drainMatViewQueue(job);
        }
        drainWalQueue();
        Assert.assertEquals(refreshTrigger, "[false true]", answers.toString());
        assertViewCaughtUp("price_1h");
    }

    // As assertRefresh(), for a refresh of view v that opens the view's reader once: asserts how many read-only flags of
    // the view's partitions it reads there.
    private void assertRefreshReadsFlags(String refreshTrigger, int expectedFlagReads, String expectedTxns) throws Exception {
        viewReaderFlagReads.set(0);
        assertRefresh("v", refreshTrigger, 1, expectedTxns);
        Assert.assertEquals("read-only flags", expectedFlagReads, viewReaderFlagReads.getAndSet(-1));
    }

    // Late base rows into 2024-01-02 and 2024-01-03, see insertLateRows(): their refresh opens the view's reader as
    // many times as expected, and writes the rows of both days in one transaction.
    private void assertRefreshWritesBothDays(int minute, int expectedViewReaderOpens) throws Exception {
        assertRefreshOfLateRows(
                engine,
                sqlExecutionContext,
                minute,
                expectedViewReaderOpens,
                "2024-01-02T00:00:00.000000Z\t2024-01-03T00:00:00.000000Z\t2\n"
        );
    }

    // A node demotes and promotes, see switchRole(). A seal of 2024-01-02 applies meanwhile, before the promote loads
    // the views or after, and either way no view state hears of it. The refresh after the promote leaves the sealed day
    // out all the same. Then the node switches its role once more, with a seal of 2024-01-03. The old view state knows
    // where 2024-01-02 ends, and the new one starts over: the first refresh of 2024-01-04 looks, the next one does not,
    // and one of the two sealed days writes nothing.
    private void assertSealLeftOutAfterPromote(boolean isSealAppliedBeforeLoad) throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView();
            engine.releaseInactive();
            engine.releaseAllWriters();
            try (
                    CairoEngine node = newRoleSwitchEngine();
                    SqlExecutionContext context = TestUtils.createSqlExecutionCtx(node)
            ) {
                node.load();
                node.buildViewGraphs();
                // the node's first refresh looks for read-only partitions, and the next one no more
                final String bothDays = "2024-01-02T00:00:00.000000Z\t2024-01-03T00:00:00.000000Z\t2\n";
                assertRefreshOfLateRows(node, context, 15, 1, bothDays);
                assertRefreshOfLateRows(node, context, 20, 0, bothDays);

                switchRole(node, "2024-01-02", isSealAppliedBeforeLoad);
                assertRefreshLeavesSealedDayOut(node, context, 30);
                assertRefreshLeavesSealedDayOut(node, context, 40);
                assertViewRows(node, context, fourDays(20, 40));

                switchRole(node, "2024-01-03", isSealAppliedBeforeLoad);
                assertOnlyFirstRefreshPastSealedZoneLooks(node, context);
                assertRefreshOfLateRows(node, context, 50, 1, "");
            }
        });
    }

    // 2024-01-01 is sealed, so a refresh of 2024-01-03 and 2024-01-04 finds where it ends. Meanwhile, the WAL apply on
    // another thread applies a seal of 2024-01-03, while the refresh holds the view's reader, or it has begun to and
    // waits right before its commit. Either way the refresh writes both days, and the apply skips the row of the sealed
    // one. The end that the refresh found speaks for the transaction its reader is at, not for the seal after it. So
    // the next refresh of the two days looks again and leaves the sealed one out, and one of 2024-01-04 alone after it
    // does not.
    private void assertSealOfLaterDayLeftOutNext(boolean isSealWaiting) throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView();
            seal("price_1h", "2024-01-01");
            appendSeal("price_1h", "2024-01-03");
            final long viewTxns = walTxnCount("price_1h");
            execute(insertDaysThreeAndFourSql(20));
            applyBaseWal();
            if (isSealWaiting) {
                runRefreshJobWhileSealWaits(1);
            } else {
                onViewReaderOpened.set(() -> applyWalAsync().join());
                runRefreshJob(1);
            }
            assertPartitions("price_1h", """
                    name\treadOnly
                    2024-01-01\ttrue
                    2024-01-02\tfalse
                    2024-01-03\ttrue
                    2024-01-04\tfalse
                    """);
            assertViewTxns("price_1h", viewTxns, """
                    minTimestamp\tmaxTimestamp\trowCount
                    \t\tnull
                    2024-01-03T00:00:00.000000Z\t2024-01-04T00:00:00.000000Z\t2
                    """);
            drainWalQueue();

            final String dayFour = walTxn("2024-01-04T00:00:00", 1);
            assertRefresh("price_1h", insertDaysThreeAndFourSql(30), 1, dayFour);
            assertRefresh("price_1h", "INSERT INTO base VALUES ('d', 40.0, '2024-01-04T00:40:00.000000Z')", 0, dayFour);
            assertViewRows("price_1h", """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-04T00:00:00.000000Z\td\t40.0
                    """);
            assertViewValid("price_1h");
            assertViewCaughtUp("price_1h");
        });
    }

    // An engine that starts over the files of another one, as after a restart, knows nothing of what the other one's
    // refreshes found, so its first refresh opens the view's reader. A seal of 2024-01-02 applied before the restart:
    // that refresh and the next one leave the day out. Or the view's WAL still holds the seal: a refresh before its
    // apply finds no read-only partition and writes the day, which the apply skips, and the refreshes after it leave
    // the day out. After one more restart, the first refresh of 2024-01-04 opens the view's reader too, and finds where
    // the sealed day ends, so the next one needs no reader.
    private void assertSealedDayLeftOutAfterRestart(boolean isSealApplied) throws Exception {
        assertMemoryLeak(() -> {
            createBaseAndView();
            appendSeal("price_1h", "2024-01-02");
            if (isSealApplied) {
                drainWalQueue();
            }
            restart((restarted, context) -> {
                assertQuery("SELECT readOnly FROM table_partitions('price_1h') WHERE name = '2024-01-02'")
                        .withEngine(restarted)
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("readOnly\n" + isSealApplied + '\n');
                if (!isSealApplied) {
                    insertLateRows(restarted, context, 20);
                    applyBaseWal(restarted);
                    runRefreshJob(restarted, 1);
                    drainWalQueue(restarted);
                    assertViewRows(restarted, context, fourDays(2, 20));
                }
                assertRefreshLeavesSealedDayOut(restarted, context, 30);
                assertRefreshLeavesSealedDayOut(restarted, context, 40);
                assertViewRows(restarted, context, fourDays(2, 40));
            });
            restart((restarted, context) -> {
                assertOnlyFirstRefreshPastSealedZoneLooks(restarted, context);
                assertRefreshLeavesSealedDayOut(restarted, context, 50);
            });
        });
    }

    // Refreshes 2024-01-04, past the sealed days of price_1h, twice, and asserts that only the first refresh opens the
    // view's reader.
    private void assertOnlyFirstRefreshPastSealedZoneLooks(CairoEngine node, SqlExecutionContext context) throws Exception {
        final String dayFour = walTxn("2024-01-04T00:00:00", 1);
        assertRefresh(node, context, "price_1h", "INSERT INTO base VALUES ('d', 20.0, '2024-01-04T00:20:00.000000Z')", 1, dayFour);
        assertRefresh(node, context, "price_1h", "INSERT INTO base VALUES ('d', 30.0, '2024-01-04T00:30:00.000000Z')", 0, dayFour);
    }

    private void assertPartitions(String viewName, String expected) throws Exception {
        assertQuery("SELECT name, readOnly FROM table_partitions('" + viewName + "') ORDER BY name")
                .noLeakCheck()
                .expectSize()
                .returns(expected);
    }

    // Asserts whether the view's sym column is indexed, and its symbol capacity, as "indexed\tsymbolCapacity".
    private void assertSymbolColumn(String viewName, String expected) throws Exception {
        assertQuery("SELECT indexed, symbolCapacity FROM table_columns('" + viewName + "') WHERE column = 'sym'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("indexed\tsymbolCapacity\n" + expected + '\n');
    }

    // Asserts the view's rows of the given symbol, and whether the filter reads them through the index of sym.
    private void assertSymbolRows(String viewName, String symbol, boolean isIndexScan, String expected) throws Exception {
        final String sql = "SELECT ts, sym, price FROM " + viewName + " WHERE sym = '" + symbol + "' ORDER BY ts";
        if (isIndexScan) {
            assertQuery(sql).timestamp("ts").noLeakCheck().withPlanContaining("Index forward scan on: sym").returns(replaceTs(expected));
        } else {
            assertQuery(sql).timestamp("ts").noLeakCheck().withPlan("""
                    Async JIT Filter workers: 1
                      filter: sym='%s'
                        PageFrame
                            Row forward scan
                            Frame forward scan on: %s
                    """.formatted(symbol, viewName)).returns(replaceTs(expected));
        }
    }

    private void assertSplitPartitions(String expected) throws Exception {
        assertQuery("SELECT minTimestamp, numRows, readOnly FROM table_partitions('v') ORDER BY minTimestamp")
                .noLeakCheck()
                .timestamp("minTimestamp")
                .expectSize()
                .returns(replaceTs(expected));
    }

    private void assertSqlEquals(String actual, String expected) throws Exception {
        TestUtils.assertSqlCursors(engine, sqlExecutionContext, expected, actual, LOG);
    }

    // Builds the view with the time zone or offset SAMPLE BY clause over rows at 06:00 of the four days, so that each
    // of the view's day partitions from 2023-12-31 to 2024-01-03 holds one row, and seals 2024-01-01. Then late base
    // rows arrive in one commit, and the refresh writes the expected transactions.
    private void assertStraddlingBuckets(String sampleBy, String lateRows, String expectedRows, String expectedTxns) throws Exception {
        createBase();
        final String viewSql = "SELECT ts, sym, last(price) AS price FROM base " + sampleBy;
        execute("CREATE MATERIALIZED VIEW v AS (" + viewSql + ") PARTITION BY DAY");
        execute("""
                INSERT INTO base VALUES
                ('a', 1.0, '2024-01-01T06:00:00.000000Z'),
                ('a', 2.0, '2024-01-02T06:00:00.000000Z'),
                ('a', 3.0, '2024-01-03T06:00:00.000000Z'),
                ('a', 4.0, '2024-01-04T06:00:00.000000Z')
                """);
        drainWalAndMatViewQueues();
        assertPartitions("v", """
                name\treadOnly
                2023-12-31\tfalse
                2024-01-01\tfalse
                2024-01-02\tfalse
                2024-01-03\tfalse
                """);
        seal("v", "2024-01-01");
        final long viewTxns = walTxnCount("v");

        execute("INSERT INTO base VALUES " + lateRows);
        drainWalAndMatViewQueues();
        assertViewTxns("v", viewTxns, expectedTxns);
        assertViewRows("v", expectedRows);
        assertViewValid("v");
        assertViewCaughtUp("v");
    }

    private void assertViewCaughtUp(String viewName) throws Exception {
        assertQuery("SELECT refresh_base_table_txn = base_table_txn AS caught_up FROM materialized_views() WHERE view_name = '" + viewName + "'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("caught_up\ntrue\n");
    }

    private void assertViewRows(String viewName, String expected) throws Exception {
        assertQuery(viewName + " ORDER BY ts, sym").timestamp("ts").noLeakCheck().expectSize().returns(replaceTs(expected));
    }

    // Asserts the rows of price_1h on an engine other than the test's own.
    private void assertViewRows(CairoEngine node, SqlExecutionContext context, String expected) throws Exception {
        assertQuery("price_1h ORDER BY ts, sym")
                .withEngine(node)
                .withContext(context)
                .timestamp("ts")
                .noLeakCheck()
                .expectSize()
                .returns(replaceTs(expected));
    }

    // Asserts the timestamp range and the row count of the view's WAL transactions after the given seqTxn. An
    // incremental refresh first writes a view state event without rows, which persists the base table ranges it
    // refreshes, and one that finds nothing to recompute writes another with its refresh position.
    private void assertViewTxns(String viewName, long afterSeqTxn, String expected) throws Exception {
        assertQuery("SELECT minTimestamp, maxTimestamp, rowCount FROM wal_transactions('" + viewName + "') WHERE sequencerTxn > " + afterSeqTxn)
                .noLeakCheck()
                .noRandomAccess()
                .returns(expected);
    }

    // Writes a replace commit of [lo, hi) with a row at each of the given timestamps straight into the table's WAL.
    private void commitReplaceRange(String tableName, String lo, String hi, String... rowTimestamps) {
        try (WalWriter walWriter = engine.getWalWriter(engine.verifyTableName(tableName))) {
            final int symIndex = walWriter.getMetadata().getColumnIndex("sym");
            final int priceIndex = walWriter.getMetadata().getColumnIndex("price");
            for (int i = 0; i < rowTimestamps.length; i++) {
                final TableWriter.Row row = walWriter.newRow(ts(rowTimestamps[i]));
                row.putSym(symIndex, "x");
                row.putDouble(priceIndex, 100.0 + i);
                row.append();
            }
            walWriter.commitWithParams(ts(lo), ts(hi), WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE);
        }
    }

    // Runs the refresh job, and asserts how many times it opens a reader of a view.
    private static void runRefreshJob(int expectedViewReaderOpens) {
        runRefreshJob(engine, expectedViewReaderOpens);
    }

    private static void runRefreshJob(CairoEngine node, int expectedViewReaderOpens) {
        viewReaderOpens.set(0);
        drainMatViewQueue(node);
        Assert.assertEquals("opens of a view's reader", expectedViewReaderOpens, viewReaderOpens.get());
    }

    // Applies the view's WAL on another thread, which waits right before the commit of a seal there while the refresh
    // job runs, and asserts how many times the job opens a reader of a view.
    private static void runRefreshJobWhileSealWaits(int expectedViewReaderOpens) {
        final CountDownLatch isSealWaiting = new CountDownLatch(1);
        final CountDownLatch isRefreshDone = new CountDownLatch(1);
        beforePartitionEventCommit.set(() -> {
            isSealWaiting.countDown();
            await(isRefreshDone);
        });
        final CompletableFuture<Void> walApply = applyWalAsync();
        try {
            await(isSealWaiting);
            runRefreshJob(expectedViewReaderOpens);
        } finally {
            isRefreshDone.countDown();
        }
        walApply.join();
    }

    // Runs one row expiry cleanup sweep of the view, applies what it wrote, and asserts whether it wrote anything.
    private static void runRowExpiryCleanup(String viewName, boolean isWorkExpected) {
        final TableToken viewToken = engine.verifyTableName(viewName);
        final String predicate;
        try (TableMetadata metadata = engine.getTableMetadata(viewToken)) {
            predicate = metadata.getExpiryPredicate();
        }
        try (RowExpiryCleanupJob job = new RowExpiryCleanupJob(engine)) {
            Assert.assertEquals(isWorkExpected, job.cleanupTable(viewToken, predicate));
        }
        drainWalQueue();
    }

    // Runs the code, and asserts how many times it opens a reader of a view.
    private static void assertViewReaderOpens(int expectedOpens, TestUtils.LeakProneCode code) throws Exception {
        viewReaderOpens.set(0);
        code.run();
        Assert.assertEquals("opens of a view's reader", expectedOpens, viewReaderOpens.get());
    }

    // Asserts that the table's WAL is suspended at its last transaction, which has a row for the read-only partition of the
    // given day.
    private void assertSuspendedAtReadOnlyPartition(String tableName, String day) throws Exception {
        assertQuery("SELECT suspended, sequencerTxn - writerTxn AS waiting, errorMessage FROM wal_tables() WHERE name = '" + tableName + "'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("suspended\twaiting\terrorMessage\ntrue\t1\tcannot insert into read-only partition [table=" + tableName
                        + ", partitionTimestamp=" + tsLiteral(day + "T00:00:00") + ", rowCount=1]\n");
    }

    // Asserts that the table's WAL is not suspended and has no transaction left to apply.
    private void assertWalApplied(String tableName) throws Exception {
        assertQuery("SELECT suspended, writerTxn = sequencerTxn AS applied FROM wal_tables() WHERE name = '" + tableName + "'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("suspended\tapplied\nfalse\ttrue\n");
    }

    private void assertViewStatus(String status, String invalidationReason) throws Exception {
        assertQuery("SELECT view_status, invalidation_reason FROM materialized_views() WHERE view_name = 'price_1h'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("view_status\tinvalidation_reason\n" + status + '\t' + invalidationReason + '\n');
    }

    private void assertViewValid(String viewName) throws Exception {
        assertQuery("SELECT view_status, invalidation_reason FROM materialized_views() WHERE view_name = '" + viewName + "'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("view_status\tinvalidation_reason\nvalid\t\n");
    }

    private void assumeTimestampOfQuestDB833() {
        Assume.assumeTrue("QuestDB 8.3.3 has no TIMESTAMP_NS", ColumnType.isTimestampMicro(timestampType.getTimestampType()));
    }

    private static void await(CountDownLatch latch) {
        try {
            Assert.assertTrue("timed out waiting for the other thread", latch.await(60, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    // The base with a row on each of the days 2024-01-01 to 2024-01-07 and on 2024-01-20, and passthrough view v over
    // it, refreshed, with a REFRESH LIMIT that puts the days up to 2024-01-17 into the view's frozen zone.
    private void createBackfillablePassthroughView() throws Exception {
        currentMicros = parseFloorPartialTimestamp("2024-01-21T00:00:00.000000Z");
        createBase();
        execute("CREATE MATERIALIZED VIEW v AS (SELECT * FROM base) PARTITION BY DAY");
        execute("INSERT INTO base SELECT 'a', x, timestamp_sequence('2024-01-01T00:10', 86_400_000_000L) FROM long_sequence(7)");
        execute("INSERT INTO base VALUES ('a', 20.0, '2024-01-20T00:10:00.000000Z')");
        drainWalAndMatViewQueues();
        execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 2 DAYS");
        drainWalAndMatViewQueues();
    }

    // The base and the view of createBaseAndView(), with a base row on 2024-01-09, and a REFRESH LIMIT that puts the
    // four days into the view's frozen zone.
    private void createBackfillableView() throws Exception {
        currentMicros = parseFloorPartialTimestamp("2024-01-10T00:00:00.000000Z");
        createBaseAndView();
        execute("INSERT INTO base VALUES ('i', 9.0, '2024-01-09T00:10:00.000000Z')");
        drainWalAndMatViewQueues();
        execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 2 DAYS");
        drainWalAndMatViewQueues();
    }

    private void createBase() throws Exception {
        createBase("base");
    }

    private void createBase(String name) throws Exception {
        execute("CREATE TABLE " + name + " (sym SYMBOL, price DOUBLE, ts " + tsType() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
    }

    // The base with a row on each of the days 2024-01-01 to 2024-01-04, and the view price_1h over it, refreshed.
    private void createBaseAndView() throws Exception {
        createBase();
        execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY DAY");
        insertFourDays("base");
        drainWalAndMatViewQueues();
        assertViewRows("price_1h", FOUR_DAYS);
    }

    // The base and the parent view of createBaseAndView(), and the MANUAL child view price_1d over the parent, valid or
    // invalid, which holds the four days. A late base row then changes the parent's 2024-01-01, which the child does
    // not refresh.
    private void createParentWithLaggingChild(boolean isInvalid) throws Exception {
        createParentWithLaggingChild(isInvalid, "DAY");
    }

    private void createParentWithLaggingChild(boolean isInvalid, String parentPartitionBy) throws Exception {
        createBase();
        execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY " + parentPartitionBy);
        execute("CREATE MATERIALIZED VIEW price_1d REFRESH MANUAL AS (SELECT ts, sym, max(price) AS price FROM price_1h SAMPLE BY 1d) PARTITION BY DAY");
        insertFourDays("base");
        drainParentAndChild();
        execute("REFRESH MATERIALIZED VIEW price_1d INCREMENTAL");
        drainParentAndChild();
        assertViewRows("price_1d", FOUR_DAYS);
        if (isInvalid) {
            engine.getMatViewStateStore().enqueueInvalidate(engine.verifyTableName("price_1d"), "test invalidation");
            drainParentAndChild();
        }
        execute("INSERT INTO base VALUES ('a', 11.0, '2024-01-01T00:20:00.000000Z')");
        drainParentAndChild();
        assertViewRows("price_1d", FOUR_DAYS);
    }

    // The base and the view of createBaseAndView(), with or without upsert keys, whose WAL suspends at a seal of
    // 2024-01-02 that fails before its commit. Two refreshes run after it, each of late rows into 2024-01-02 and
    // 2024-01-03, the last at 00:30, and their commits wait in the view's WAL. Returns the seqTxn of the seal.
    private long createViewWithFailedSeal(boolean hasUpsertKeys) throws Exception {
        createBaseAndView();
        if (hasUpsertKeys) {
            addUpsertKeys("price_1h");
        }
        final TableToken viewToken = engine.verifyTableName("price_1h");
        appendSeal("price_1h", "2024-01-02");
        final long sealSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken);
        beforePartitionEventCommit.set(() -> {
            throw CairoException.nonCritical().put("simulated seal failure");
        });
        drainWalQueue();
        Assert.assertTrue(engine.getTableSequencerAPI().isSuspended(viewToken));
        assertRefreshWritesBothDays(20, 1);
        assertRefreshWritesBothDays(30, 1);
        assertViewRows("price_1h", FOUR_DAYS);
        return sealSeqTxn;
    }

    // The base and passthrough view v over it, partitioned by the given unit and refreshed, and then the view's ALTER,
    // if any. The view's partition that starts at lo holds a row and is sealed. The other two partitions lie years
    // away, so the unit alone tells where the sealed one ends.
    private void createViewWithSealedPartition(String unit, long lo, @Nullable String alter) throws Exception {
        createBase();
        execute("CREATE MATERIALIZED VIEW v AS (SELECT * FROM base) PARTITION BY " + unit);
        execute("INSERT INTO base VALUES ('a', 1.0, '2020-06-15'), ('b', 2.0, '" + tsLiteral(lo) + "'), ('c', 3.0, '2029-06-15')");
        drainWalAndMatViewQueues();
        if (alter != null) {
            execute("ALTER MATERIALIZED VIEW v " + alter);
            drainWalAndMatViewQueues();
        }
        appendPartitionEvent("v", SEAL_TXN_TYPE, lo);
        drainWalQueue();
    }

    // The base and passthrough view v over it, whose 2024-01-01 an out-of-order write splits into two parts. The next
    // two days hold a row each. Returns the timestamp of the second part.
    private long createViewWithSplitPartition() throws Exception {
        // Merge-append folds a backdated write into the partition instead of splitting it.
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 4 << 10);
        setProperty(PropertyKey.CAIRO_O3_LAST_PARTITION_MAX_SPLITS, 2);
        createBase();
        execute("CREATE MATERIALIZED VIEW v AS (SELECT * FROM base) PARTITION BY DAY");
        // 1_320 rows a minute apart from 00:00
        execute("INSERT INTO base SELECT 'a', x, timestamp_sequence('2024-01-01', 60_000_000L) FROM long_sequence(1_320)");
        drainWalAndMatViewQueues();
        // the out-of-order write splits 2024-01-01 at 20:01
        execute("INSERT INTO base SELECT 'b', -x, timestamp_sequence('2024-01-01T20:01', 1_000_000L) FROM long_sequence(200)");
        drainWalAndMatViewQueues();
        execute("""
                INSERT INTO base VALUES
                ('c', 1.0, '2024-01-02T01:00:00.000000Z'),
                ('d', 1.0, '2024-01-03T01:00:00.000000Z')
                """);
        drainWalAndMatViewQueues();
        try (TableReader reader = engine.getReader("v")) {
            Assert.assertEquals(4, reader.getPartitionCount());
            final long splitPartTimestamp = reader.getPartitionTimestampByIndex(1);
            // the second part starts right after the last row of the first one
            Assert.assertEquals(ts("2024-01-01T20:00:00") + 1, splitPartTimestamp);
            return splitPartTimestamp;
        }
    }

    // A child view refreshes after its parent's refresh commit applies, so each drain round reaches one level deeper.
    private static void drainParentAndChild() {
        drainWalAndMatViewQueues();
        drainWalAndMatViewQueues();
    }

    private static void dropParentAndChild() throws Exception {
        execute("DROP MATERIALIZED VIEW price_1d");
        execute("DROP MATERIALIZED VIEW price_1h");
        execute("DROP TABLE base");
        drainParentAndChild();
    }

    // The first or the last timestamp of the partition, or one a timestamp unit next to them, or any one from lo to hi.
    private static long drawBackfillTimestamp(Rnd rnd, ViewPartition partition, long lo, long hi) {
        return switch (rnd.nextInt(3)) {
            case 0 -> partition.lo - rnd.nextInt(2);
            case 1 -> partition.hi - rnd.nextInt(2);
            default -> lo + rnd.nextLong(hi - lo);
        };
    }

    // The first sealed partition that holds a timestamp from minTs to maxTs, or null.
    private static @Nullable ViewPartition findSealedPartition(ObjList<ViewPartition> partitions, long minTs, long maxTs) {
        for (int i = 0, n = partitions.size(); i < n; i++) {
            final ViewPartition partition = partitions.getQuick(i);
            if (partition.isSealed && !partition.isDropped && partition.lo <= maxTs && partition.hi > minTs) {
                return partition;
            }
        }
        return null;
    }

    // A partition that is neither sealed nor dropped, one in the interval if it has any, or null.
    private static @Nullable ViewPartition findWritablePartition(ObjList<ViewPartition> partitions, int startIndex, WritableInterval interval) {
        ViewPartition writablePartition = null;
        for (int i = 0, n = partitions.size(); i < n; i++) {
            final ViewPartition partition = partitions.getQuick((startIndex + i) % n);
            if (!partition.isSealed && !partition.isDropped) {
                if (interval.contains(partition.lo, partition.hi - 1)) {
                    return partition;
                }
                writablePartition = partition;
            }
        }
        return writablePartition;
    }

    private static LocalDateTime floorToUnit(LocalDateTime utc, String unit) {
        return switch (unit) {
            case "15 MINUTES" -> utc.truncatedTo(ChronoUnit.HOURS).plusMinutes(utc.getMinute() / 15 * 15);
            case "HOUR" -> utc.truncatedTo(ChronoUnit.HOURS);
            case "DAY" -> utc.truncatedTo(ChronoUnit.DAYS);
            case "WEEK" -> utc.truncatedTo(ChronoUnit.DAYS).with(TemporalAdjusters.previousOrSame(DayOfWeek.MONDAY));
            case "MONTH" -> utc.truncatedTo(ChronoUnit.DAYS).withDayOfMonth(1);
            default -> utc.truncatedTo(ChronoUnit.DAYS).withDayOfYear(1);
        };
    }

    // The rows of price_1h over the base of createBaseAndView(), with the given prices of 2024-01-02 and 2024-01-03.
    private static String fourDays(int dayTwoPrice, int dayThreePrice) {
        return """
                ts\tsym\tprice
                2024-01-01T00:00:00.000000Z\ta\t1.0
                2024-01-02T00:00:00.000000Z\tb\t%d.0
                2024-01-03T00:00:00.000000Z\tc\t%d.0
                2024-01-04T00:00:00.000000Z\td\t4.0
                """.formatted(dayTwoPrice, dayThreePrice);
    }

    private static MatViewState getViewState(TableToken viewToken) {
        final MatViewState state = engine.getMatViewStateStore().getViewState(viewToken);
        Assert.assertNotNull(state);
        return state;
    }

    // Whether a timestamp from minTs to maxTs lies in a partition that was sealed when it was dropped.
    private static boolean isDroppedSealedPartition(ObjList<ViewPartition> partitions, long minTs, long maxTs) {
        for (int i = 0, n = partitions.size(); i < n; i++) {
            final ViewPartition partition = partitions.getQuick(i);
            if (partition.isSealed && partition.isDropped && partition.lo <= maxTs && partition.hi > minTs) {
                return true;
            }
        }
        return false;
    }

    private static void insertFourDays(String baseName) throws Exception {
        execute("INSERT INTO " + baseName + """
                 VALUES
                ('a', 1.0, '2024-01-01T00:10:00.000000Z'),
                ('b', 2.0, '2024-01-02T00:10:00.000000Z'),
                ('c', 3.0, '2024-01-03T00:10:00.000000Z'),
                ('d', 4.0, '2024-01-04T00:10:00.000000Z')
                """);
    }

    // Makes the next engine.getReader() of a view fail once: retriable as a busy reader pool, or not.
    private static void failNextViewReader(boolean isRetriable) {
        viewReaderFailure.set(isRetriable
                ? () -> EntryUnavailableException.instance("simulated busy view reader")
                : () -> CairoException.nonCritical().put("simulated view reader failure"));
    }

    // Makes every engine.getReader() of a view fail as a busy reader pool, until viewReaderFailure is cleared.
    private static void failViewReaders() {
        viewReaderFailure.set(new Supplier<>() {
            @Override
            public CairoException get() {
                viewReaderFailure.set(this);
                return EntryUnavailableException.instance("simulated busy view reader");
            }
        });
    }

    // As insertLateRowsSql(), for 2024-01-03 and 2024-01-04.
    private static String insertDaysThreeAndFourSql(int minute) {
        return "INSERT INTO base VALUES ('c', %1$d.0, '2024-01-03T00:%1$d:00.000000Z'), ('d', %1$d.0, '2024-01-04T00:%1$d:00.000000Z')".formatted(minute);
    }

    // A row at the given minute of the first hour of 2024-01-02 and of 2024-01-03 each, with the minute as the price,
    // so that a refresh of them gives the view's rows of the two days that price.
    private static void insertLateRows(CairoEngine node, SqlExecutionContext context, int minute) throws Exception {
        node.execute(insertLateRowsSql(minute), context);
    }

    private static String insertLateRowsSql(int minute) {
        return "INSERT INTO base VALUES ('b', %1$d.0, '2024-01-02T00:%1$d:00.000000Z'), ('c', %1$d.0, '2024-01-03T00:%1$d:00.000000Z')".formatted(minute);
    }

    private static void insertLateRowsIntoDaysTwoAndThree() throws Exception {
        execute("INSERT INTO base VALUES ('b', 22.0, '2024-01-02T00:20:00.000000Z'), ('c', 33.0, '2024-01-03T00:20:00.000000Z')");
    }

    // An engine whose view state store can be swapped, as the enterprise role switch does.
    private static CairoEngine newRoleSwitchEngine() {
        return new SealedZoneEngine(configuration) {
            @Override
            protected MatViewStateStore createMatViewStateStore() {
                return new ForwardingMatViewStateStore(super.createMatViewStateStore());
            }
        };
    }

    // The seqTxn that the table's next transaction gets: RESUME WAL FROM TXN takes it to skip the last one.
    private static long nextSeqTxn(String tableName) {
        return engine.getTableSequencerAPI().lastTxn(engine.verifyTableName(tableName)) + 1;
    }

    private static LocalDateTime plusUnits(LocalDateTime utc, String unit, int count) {
        return switch (unit) {
            case "15 MINUTES" -> utc.plusMinutes(15L * count);
            case "HOUR" -> utc.plusHours(count);
            case "DAY" -> utc.plusDays(count);
            case "WEEK" -> utc.plusWeeks(count);
            case "MONTH" -> utc.plusMonths(count);
            default -> utc.plusYears(count);
        };
    }

    // Removes the local data.parquet of the view's partition of the given day, as a cold switch does.
    private void removeLocalParquet(String viewName, String day) {
        final TableToken viewToken = engine.verifyTableName(viewName);
        try (TableReader reader = engine.getReader(viewToken); Path path = new Path()) {
            final TxReader txReader = reader.getTxFile();
            path.of(configuration.getDbRoot()).concat(viewToken);
            TableUtils.setPathForParquetPartition(
                    path,
                    reader.getMetadata().getTimestampType(),
                    PartitionBy.DAY,
                    ts(day + "T00:00:00"),
                    txReader.getPartitionNameTxn(txReader.getPartitionIndex(ts(day + "T00:00:00")))
            );
            Assert.assertTrue(configuration.getFilesFacade().removeQuiet(path.$()));
        }
    }

    private String replaceTs(String expected) {
        return ColumnType.isTimestampMicro(timestampType.getTimestampType()) ? expected : expected.replace(".000000Z", ".000000000Z");
    }

    // Runs the code on an engine that starts over the files of the test's own, as after a restart.
    private static void restart(EngineCode code) throws Exception {
        engine.releaseInactive();
        engine.releaseAllWriters();
        try (
                CairoEngine restarted = new SealedZoneEngine(configuration);
                SqlExecutionContext context = TestUtils.createSqlExecutionCtx(restarted)
        ) {
            restarted.load();
            restarted.buildViewGraphs();
            code.run(restarted, context);
        }
    }

    // Runs the code on an engine that starts over the data directory of a QuestDB 8.3.3 server, see MatViewUpgradeTest.
    private void runOnDataOfQuestDB833(EngineCode code) throws Exception {
        final String root = temp.newFolder().getAbsolutePath();
        MatViewUpgradeTest.unzipFixture(MatViewUpgradeTest.FIXTURE_8_3_3, root);
        try (
                CairoEngine node = new SealedZoneEngine(new DefaultTestCairoConfiguration(root));
                SqlExecutionContext context = TestUtils.createSqlExecutionCtx(node)
        ) {
            node.load();
            node.hydrateMatViewStateStore();
            for (String viewName : new String[]{"dv", "v"}) {
                assertQuery("SELECT \"column\", upsertKey FROM table_columns('" + viewName + "')")
                        .withEngine(node)
                        .withContext(context)
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("column\tupsertKey\nts\ttrue\nsym\ttrue\nprice\tfalse\n");
            }
            code.run(node, context);
        }
    }

    // Builds passthrough view v with partitionCount partitions, and gaps between them, seals some, native and Parquet
    // ones, and backfills it with two rows at a time: at the edges of its partitions, a timestamp unit next to them and
    // anywhere around them, with a free reader of the view or while queries hold them all. Between the backfills, seals
    // of more partitions and drops of sealed and of writable ones apply, and the next backfill goes for the partition
    // that changed. The model takes the partitions' first and last timestamps from java.time: the view refuses rows
    // whose range meets a sealed partition, naming the first one it meets, and its WAL gets nothing, and takes any
    // other, so that the view ends with each accepted row once, unless its partition was dropped after it, and no
    // other. The model also knows which checks open a reader of the view: those of rows that reach out of the interval
    // between the sealed partitions around the rows of the last check that looked, and the first one after a seal.
    private void runSealedLayoutRound(Rnd rnd, String unit, int partitionCount, SealedLayoutCounts counts) throws Exception {
        currentMicros = parseFloorPartialTimestamp("2070-01-02T00:00:00.000000Z");
        createBase();
        execute("CREATE MATERIALIZED VIEW v REFRESH MANUAL AS (SELECT * FROM base) PARTITION BY " + unit);
        final LocalDateTime origin = floorToUnit(
                LocalDateTime.of(2019, 1 + rnd.nextInt(12), 1 + rnd.nextInt(28), rnd.nextInt(24), rnd.nextInt(60)),
                unit
        );
        final TreeSet<Integer> partitionUnits = new TreeSet<>();
        while (partitionUnits.size() < partitionCount) {
            partitionUnits.add(rnd.nextInt(2 * partitionCount));
        }
        // from the first one on, maybe all of them
        final int parquetCount = rnd.nextInt(partitionCount + 1);
        final ObjList<ViewPartition> partitions = new ObjList<>();
        final StringSink baseRows = new StringSink();
        for (int partitionUnit : partitionUnits) {
            final long lo = ts(plusUnits(origin, unit, partitionUnit));
            final long hi = ts(plusUnits(origin, unit, partitionUnit + 1));
            baseRows.put(partitions.size() > 0 ? ", " : "").put("('a', 0.0, '").put(tsLiteral(lo + rnd.nextLong(hi - lo))).put("')");
            partitions.add(new ViewPartition(lo, hi, partitions.size() < parquetCount, rnd.nextInt(3) == 0));
        }
        execute("INSERT INTO base VALUES " + baseRows);
        drainWalQueue();
        execute("REFRESH MATERIALIZED VIEW v FULL");
        drainWalAndMatViewQueues();
        // the MANUAL view does not take this row, which puts all its partitions into its frozen zone
        execute("INSERT INTO base VALUES ('a', 0.0, '2070-01-01')");
        execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 1 HOUR");
        if (parquetCount > 0) {
            execute("ALTER MATERIALIZED VIEW v CONVERT PARTITION TO PARQUET WHERE ts < '" + tsLiteral(partitions.getQuick(parquetCount - 1).hi) + "'");
        }
        final StringSink expectedPartitions = new StringSink();
        expectedPartitions.put("isParquet\treadOnly\n");
        for (int i = 0; i < partitionCount; i++) {
            final ViewPartition partition = partitions.getQuick(i);
            if (partition.isSealed) {
                appendPartitionEvent("v", SEAL_TXN_TYPE, partition.lo);
            }
            expectedPartitions.put(partition.isParquet).put('\t').put(partition.isSealed).put('\n');
        }
        drainWalAndMatViewQueues();
        assertQuery("SELECT isParquet, readOnly FROM (table_partitions('v') ORDER BY minTimestamp)")
                .noLeakCheck()
                .expectSize()
                .returns(expectedPartitions);

        final long lo = ts(plusUnits(origin, unit, -2));
        final long hi = ts(plusUnits(origin, unit, 2 * partitionCount + 2));
        final Backfills backfills = new Backfills();
        // The rows that need no look. The refresh found the whole view writable, which holds until the first seal.
        final WritableInterval interval = new WritableInterval();
        if (findSealedPartition(partitions, lo, hi) == null) {
            interval.of(partitions, lo, hi);
        }
        // the partition that the last seal or drop changed, if no backfill followed it
        ViewPartition changedPartition = null;
        boolean isSealedInInterval = false;
        for (int i = 0; i < BACKFILLS_PER_SEALED_LAYOUT; i++) {
            final long ts1 = drawBackfillTimestamp(rnd, changedPartition != null ? changedPartition : partitions.getQuick(rnd.nextInt(partitionCount)), lo, hi);
            final long ts2 = rnd.nextBoolean() ? ts1 : drawBackfillTimestamp(rnd, partitions.getQuick(rnd.nextInt(partitionCount)), lo, hi);
            final long minTs = Math.min(ts1, ts2);
            final long maxTs = Math.max(ts1, ts2);
            final ViewPartition sealedPartition = findSealedPartition(partitions, minTs, maxTs);
            final boolean isLook = !interval.contains(minTs, maxTs);
            final boolean isViewReaderBusy = rnd.nextBoolean();
            if (isViewReaderBusy) {
                failViewReaders();
            }
            assertViewReaderOpens(isLook ? 1 : 0, () -> {
                if (sealedPartition != null) {
                    backfills.assertRefused(sealedPartition.lo, minTs, maxTs);
                } else {
                    backfills.assertAccepted(minTs, maxTs);
                }
            });
            viewReaderFailure.set(null);
            if (isLook && sealedPartition == null) {
                interval.of(partitions, minTs, maxTs);
            }
            counts.count(sealedPartition, minTs, isViewReaderBusy, isLook);
            if (sealedPartition == null && isDroppedSealedPartition(partitions, minTs, maxTs)) {
                counts.acceptedInDroppedSealedPartition++;
            }
            if (isSealedInInterval && sealedPartition == changedPartition) {
                counts.refusedInPartitionSealedAfterLook++;
            }

            changedPartition = null;
            isSealedInInterval = false;
            final int partitionIndex = rnd.nextInt(partitionCount);
            switch (rnd.nextInt(8)) {
                case 0 -> drainWalQueue();
                case 1 -> {
                    final ViewPartition partition = findWritablePartition(partitions, partitionIndex, interval);
                    if (partition != null) {
                        appendPartitionEvent("v", SEAL_TXN_TYPE, partition.lo);
                        drainWalQueue();
                        partition.isSealed = true;
                        changedPartition = partition;
                        isSealedInInterval = interval.contains(partition.lo, partition.hi - 1);
                        interval.clear();
                    }
                }
                case 2 -> {
                    final ViewPartition partition = partitions.getQuick(partitionIndex);
                    if (!partition.isDropped) {
                        execute("ALTER MATERIALIZED VIEW v DROP PARTITION WHERE ts = '" + tsLiteral(partition.lo) + "'");
                        drainWalQueue();
                        partition.isDropped = true;
                        changedPartition = partition;
                        backfills.removeRows(partition.lo, partition.hi);
                    }
                }
            }
        }
        drainWalQueue();
        assertWalApplied("v");
        backfills.assertRows();
        execute("DROP MATERIALIZED VIEW v");
        execute("DROP TABLE base");
        drainWalQueue();
    }

    // Seals the view's partition of the given day through the view's WAL, and applies the seal.
    private void seal(String viewName, String day) throws Exception {
        seal(viewName, day, ts(day + "T00:00:00"));
    }

    // Seals the view's partition with the given name and timestamp through the view's WAL, and applies the seal.
    private void seal(String viewName, String partitionName, long partitionTimestamp) throws Exception {
        appendPartitionEvent(viewName, SEAL_TXN_TYPE, partitionTimestamp);
        drainWalQueue();
        assertQuery("SELECT readOnly FROM table_partitions('" + viewName + "') WHERE name = '" + partitionName + "'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("readOnly\ntrue\n");
    }

    // Seals one of the view's partitions, unless the drawn one is sealed already or the view has none.
    private static void sealRandomPartition(Rnd rnd, String viewName) {
        final long partitionTimestamp;
        try (TableReader reader = engine.getReader(viewName)) {
            if (reader.getPartitionCount() == 0) {
                return;
            }
            final int partitionIndex = rnd.nextInt(reader.getPartitionCount());
            if (reader.getTxFile().isPartitionReadOnly(partitionIndex)) {
                return;
            }
            partitionTimestamp = reader.getPartitionTimestampByIndex(partitionIndex);
        }
        appendPartitionEvent(viewName, SEAL_TXN_TYPE, partitionTimestamp);
    }

    // The refusal of rows from minRowTs to maxRowTs, which can fall into the view's read-only partition at partitionTs.
    private String sealedRefusal(String viewName, long minRowTs, long maxRowTs, long partitionTs) {
        return "backfill rows fall into a read-only partition of materialized view [view=" + viewName
                + ", minRowTs=" + tsLiteral(minRowTs) + ", maxRowTs=" + tsLiteral(maxRowTs)
                + ", partitionTs=" + tsLiteral(partitionTs) + ']';
    }

    // Writes a TRUNCATE straight into the table's WAL, as a full refresh writes one into a view's.
    private static void truncateSoft(String tableName) {
        try (WalWriter walWriter = engine.getWalWriter(engine.verifyTableName(tableName))) {
            walWriter.truncateSoft();
        }
    }

    private long ts(String isoSeconds) {
        final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType.getTimestampType());
        try {
            return driver.parseFloorLiteral(isoSeconds + ".000000Z");
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    private long ts(LocalDateTime utc) {
        return utc.toEpochSecond(ZoneOffset.UTC) * (ColumnType.isTimestampMicro(timestampType.getTimestampType()) ? 1_000_000L : 1_000_000_000L);
    }

    // Brings the view's cached refresh intervals up to its base table, as the refresh intervals update timer enqueues it.
    private static void updateRefreshIntervals(String viewName) {
        engine.getMatViewStateStore().enqueueUpdateRefreshIntervals(engine.verifyTableName(viewName));
        drainParentAndChild();
    }

    // The node demotes and promotes, as the enterprise role switch does: its WAL apply runs on the no-op state store of
    // a replica, and the promote loads the views into a new store before it installs that one. A seal of the view's
    // partition of the given day applies before the load, or between the load and the install.
    private void switchRole(CairoEngine node, String sealedDay, boolean isSealAppliedBeforeLoad) {
        final ForwardingMatViewStateStore stateStore = (ForwardingMatViewStateStore) node.getMatViewStateStore();
        Misc.free(stateStore.swapDelegate(NoOpMatViewStateStore.INSTANCE));
        appendPartitionEvent(node, "price_1h", SEAL_TXN_TYPE, ts(sealedDay + "T00:00:00"));
        if (isSealAppliedBeforeLoad) {
            drainWalQueue(node);
        }
        final MatViewStateStoreImpl promotedStore = new MatViewStateStoreImpl(node);
        node.hydrateMatViewStateStore(promotedStore);
        if (!isSealAppliedBeforeLoad) {
            drainWalQueue(node);
        }
        Misc.free(stateStore.swapDelegate(promotedStore));
    }

    private String tsLiteral(long timestamp) {
        final StringSink sink = new StringSink();
        ColumnType.getTimestampDriver(timestampType.getTimestampType()).append(sink, timestamp);
        return sink.toString();
    }

    // The timestamp literal of the view's timestamp type, as an error message prints it.
    private String tsLiteral(String isoSeconds) {
        return replaceTs(isoSeconds + ".000000Z");
    }

    private String tsType() {
        return ColumnType.isTimestampMicro(timestampType.getTimestampType()) ? "TIMESTAMP" : "TIMESTAMP_NS";
    }

    // A row of wal_transactions(), as assertRefresh() expects it: a transaction with rows at one timestamp, or from lo
    // to hi. wal_transactions() gives microseconds for TIMESTAMP_NS too.
    private static String walTxn(String isoSeconds, int rowCount) {
        return walTxn(isoSeconds, isoSeconds, rowCount);
    }

    private static String walTxn(String loIsoSeconds, String hiIsoSeconds, int rowCount) {
        return loIsoSeconds + ".000000Z\t" + hiIsoSeconds + ".000000Z\t" + rowCount + '\n';
    }

    private long walTxnCount(String viewName) throws Exception {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            try (
                    RecordCursorFactory factory = compiler.compile("SELECT count() FROM wal_transactions('" + viewName + "')", sqlExecutionContext).getRecordCursorFactory();
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertTrue(cursor.hasNext());
                return cursor.getRecord().getLong(0);
            }
        }
    }

    private interface EngineCode {
        void run(CairoEngine node, SqlExecutionContext context) throws Exception;
    }

    // Backfills passthrough view v of a node, and keeps the rows that the view must hold after them. Every row has
    // symbol x and a price of its own, so a row that lands twice, or lands though the view refused it, shows.
    private class Backfills {
        private final SqlExecutionContext context;
        // the price and the timestamp of each row that the view must hold, by price
        private final LongList expectedRows = new LongList();
        private final CairoEngine node;
        private int rowCount;

        private Backfills() {
            this(engine, sqlExecutionContext);
        }

        private Backfills(CairoEngine node, SqlExecutionContext context) {
            this.node = node;
            this.context = context;
        }

        // Adds a row at the timestamp to the WAL writer's transaction.
        private void append(WalWriter walWriter, long timestamp) {
            final TableWriter.Row row = walWriter.newRow(timestamp);
            row.putSym(walWriter.getMetadata().getColumnIndex("sym"), "x");
            row.putDouble(walWriter.getMetadata().getColumnIndex("price"), rowCount++);
            row.append();
        }

        // The view takes rows at the timestamps in one transaction, an INSERT.
        private void assertAccepted(long... timestamps) throws Exception {
            assertAccepted(null, timestamps);
        }

        // As assertAccepted(long...), through the WAL writer unless it is null.
        private void assertAccepted(@Nullable WalWriter walWriter, long... timestamps) throws Exception {
            final long viewTxn = lastViewTxn();
            for (int i = 0; i < timestamps.length; i++) {
                expectedRows.add(rowCount + i);
                expectedRows.add(timestamps[i]);
            }
            insert(walWriter, timestamps);
            Assert.assertEquals(viewTxn + 1, lastViewTxn());
        }

        // The view refuses rows at the timestamps, in ascending order, for its read-only partition at partitionTs, and
        // its WAL gets nothing.
        private void assertRefused(long partitionTs, long... timestamps) throws Exception {
            assertRefused(null, partitionTs, timestamps);
        }

        // As assertRefused(long, long...), through the WAL writer unless it is null.
        private void assertRefused(@Nullable WalWriter walWriter, long partitionTs, long... timestamps) throws Exception {
            final long viewTxn = lastViewTxn();
            try {
                insert(walWriter, timestamps);
                Assert.fail("expected the refusal of rows from " + tsLiteral(timestamps[0]) + " to " + tsLiteral(timestamps[timestamps.length - 1]));
            } catch (CairoException e) {
                assertRefusal(e, partitionTs, timestamps[0], timestamps[timestamps.length - 1]);
            }
            Assert.assertEquals(viewTxn, lastViewTxn());
        }

        // The refusal of rows from minRowTs to maxRowTs, for the view's read-only partition at partitionTs, with the
        // marker of a refusal that repeats at every write.
        private void assertRefusal(CairoException e, long partitionTs, long minRowTs, long maxRowTs) {
            TestUtils.assertEquals(sealedRefusal("v", minRowTs, maxRowTs, partitionTs), e.getFlyweightMessage());
            Assert.assertEquals(0, e.getPosition());
            Assert.assertTrue(e.isSchemaMismatch());
        }

        private void assertRows() throws Exception {
            final StringSink expected = new StringSink();
            expected.put("price\tts\n");
            for (int i = 0, n = expectedRows.size(); i < n; i += 2) {
                expected.put(expectedRows.getQuick(i)).put(".0\t").put(tsLiteral(expectedRows.getQuick(i + 1))).put('\n');
            }
            assertQuery("SELECT price, ts FROM v WHERE sym = 'x' ORDER BY price")
                    .withEngine(node)
                    .withContext(context)
                    .noLeakCheck()
                    .returns(expected);
        }

        private void insert(@Nullable WalWriter walWriter, long... timestamps) throws Exception {
            if (walWriter != null) {
                for (long timestamp : timestamps) {
                    append(walWriter, timestamp);
                }
                walWriter.commit();
                return;
            }
            final StringSink sql = new StringSink();
            sql.put("INSERT INTO v VALUES ");
            for (int i = 0; i < timestamps.length; i++) {
                sql.put(i > 0 ? ", " : "").put("('x', ").put(rowCount++).put(".0, '").put(tsLiteral(timestamps[i])).put("')");
            }
            node.execute(sql, context);
        }

        private long lastViewTxn() {
            return node.getTableSequencerAPI().lastTxn(node.verifyTableName("v"));
        }

        // The view loses the rows from lo to before hi that it took so far: the drop of their partition removes them,
        // or a seal that the view's WAL holds ahead of them applies first.
        private void removeRows(long lo, long hi) {
            int size = 0;
            for (int i = 0, n = expectedRows.size(); i < n; i += 2) {
                final long price = expectedRows.getQuick(i);
                final long timestamp = expectedRows.getQuick(i + 1);
                if (timestamp < lo || timestamp >= hi) {
                    expectedRows.setQuick(size++, price);
                    expectedRows.setQuick(size++, timestamp);
                }
            }
            expectedRows.setPos(size);
        }
    }

    // A reader outside of the pool that counts how many read-only flags of its partitions its caller reads, see
    // viewReaderFlagReads.
    private static class FlagCountingReader extends TableReader {
        private final TxReader countingTxFile;

        private FlagCountingReader(CairoEngine node, TableToken tableToken) {
            super(OFF_POOL_READER_ID.getAndIncrement(), node.getConfiguration(), tableToken, node.getTxnScoreboardPool());
            countingTxFile = new TxReader(node.getConfiguration().getFilesFacade()) {
                @Override
                public boolean isPartitionReadOnly(int i) {
                    viewReaderFlagReads.incrementAndGet();
                    return super.isPartitionReadOnly(i);
                }
            };
            countingTxFile.loadAllFrom(super.getTxFile());
        }

        @Override
        public TxReader getTxFile() {
            return countingTxFile;
        }
    }

    // How many backfills of runSealedLayoutRound() the view took and refused, and how many of their checks opened a
    // reader of the view.
    private static class SealedLayoutCounts {
        int acceptedInDroppedSealedPartition;
        int acceptedWithBusyReader;
        int acceptedWithFreeReader;
        int acceptedWithoutLook;
        int looksWithBusyReader;
        int looksWithFreeReader;
        int refusedAtParquetPartition;
        // the first check after the seal of a partition that the last look had found writable
        int refusedInPartitionSealedAfterLook;
        // the first row lies before the sealed partition
        int refusedPastFirstRow;
        int refusedWithBusyReader;
        int refusedWithFreeReader;

        @Override
        public String toString() {
            return "[acceptedWithFreeReader=" + acceptedWithFreeReader
                    + ", acceptedWithBusyReader=" + acceptedWithBusyReader
                    + ", refusedWithFreeReader=" + refusedWithFreeReader
                    + ", refusedWithBusyReader=" + refusedWithBusyReader
                    + ", refusedAtParquetPartition=" + refusedAtParquetPartition
                    + ", refusedPastFirstRow=" + refusedPastFirstRow
                    + ", acceptedWithoutLook=" + acceptedWithoutLook
                    + ", looksWithFreeReader=" + looksWithFreeReader
                    + ", looksWithBusyReader=" + looksWithBusyReader
                    + ", refusedInPartitionSealedAfterLook=" + refusedInPartitionSealedAfterLook
                    + ", acceptedInDroppedSealedPartition=" + acceptedInDroppedSealedPartition
                    + ']';
        }

        // Counts a backfill from minTs on that the view refused for the sealed partition, or took when it is null.
        private void count(@Nullable ViewPartition sealedPartition, long minTs, boolean isViewReaderBusy, boolean isLook) {
            if (isLook) {
                if (isViewReaderBusy) {
                    looksWithBusyReader++;
                } else {
                    looksWithFreeReader++;
                }
            }
            if (sealedPartition == null) {
                if (isViewReaderBusy) {
                    acceptedWithBusyReader++;
                } else {
                    acceptedWithFreeReader++;
                }
                if (!isLook) {
                    acceptedWithoutLook++;
                }
                return;
            }
            if (isViewReaderBusy) {
                refusedWithBusyReader++;
            } else {
                refusedWithFreeReader++;
            }
            if (sealedPartition.isParquet) {
                refusedAtParquetPartition++;
            }
            if (sealedPartition.lo > minTs) {
                refusedPastFirstRow++;
            }
        }
    }

    // The engine of the tests, and of those that start another one over the same files, as a restart does. It applies
    // the partition events of the tests and counts and fails the opens of a view's reader.
    private static class SealedZoneEngine extends CairoEngine {
        private SealedZoneEngine(CairoConfiguration configuration) {
            super(configuration);
        }

        @Override
        public long getMatViewDroppedPartitionCutoff(
                @NotNull TableToken viewToken,
                @NotNull TxReader viewTxReader,
                @NotNull TimestampDriver viewDriver
        ) {
            return viewToken.getTableName().equals(droppedPartitionCutoffView) ? droppedPartitionCutoff : Long.MIN_VALUE;
        }

        @Override
        public long getMatViewDroppedPartitionCutoffUpperBound(
                @NotNull TableToken viewToken,
                @NotNull TimestampDriver viewDriver
        ) {
            if (!viewToken.getTableName().equals(droppedPartitionCutoffView)) {
                return Long.MIN_VALUE;
            }
            return droppedPartitionCutoffUpperBound != Long.MIN_VALUE ? droppedPartitionCutoffUpperBound : droppedPartitionCutoff;
        }

        // The refresh job and the backfill check open the view's reader through this overload to read its read-only
        // partitions, and the reader of the view's base table. SQL queries take another one.
        @Override
        public TableReader getReader(TableToken tableToken) {
            if (!tableToken.isMatView()) {
                final Runnable beforeOpened = beforeTableReaderOpened.getAndSet(null);
                if (beforeOpened != null) {
                    beforeOpened.run();
                }
                return super.getReader(tableToken);
            }
            viewReaderOpens.incrementAndGet();
            final Supplier<CairoException> failure = viewReaderFailure.getAndSet(null);
            if (failure != null) {
                throw failure.get();
            }
            final TableReader reader = viewReaderFlagReads.get() < 0 ? super.getReader(tableToken) : new FlagCountingReader(this, tableToken);
            final Runnable onOpened = onViewReaderOpened.getAndSet(null);
            if (onOpened != null) {
                onOpened.run();
            }
            return reader;
        }

        @Override
        public WalTxnTypeHandler getWalTxnTypeHandler() {
            return MatViewSealedZoneTest::applyPartitionEvent;
        }
    }

    // Fails the next open of a view's _txn file once a test arms it.
    private static class UnreadableViewTxnFacade extends TestFilesFacadeImpl {
        private final AtomicBoolean isFailureArmed = new AtomicBoolean();
        private final StringSink viewTxnFile = new StringSink();

        @Override
        public long length(LPSZ name) {
            if (viewTxnFile.length() > 0 && Utf8s.endsWithAscii(name, viewTxnFile) && isFailureArmed.compareAndSet(true, false)) {
                return -1;
            }
            return super.length(name);
        }

        private void ofView(String viewName) {
            viewTxnFile.put(engine.verifyTableName(viewName).getDirName()).put(Files.SEPARATOR).put(TableUtils.TXN_FILE_NAME);
        }
    }

    // Counts the opens of a view's _meta and _txn files, and of its WALs' _event files for reading, once ofView() names the
    // view.
    private static class ViewFileOpensFacade extends TestFilesFacadeImpl {
        private final AtomicInteger eventOpens = new AtomicInteger();
        private final AtomicInteger metaOpens = new AtomicInteger();
        private final AtomicInteger txnOpens = new AtomicInteger();
        private String viewDir;

        @Override
        public long openRO(LPSZ name) {
            if (viewDir != null) {
                if (Utf8s.endsWithAscii(name, viewDir + TableUtils.META_FILE_NAME)) {
                    metaOpens.incrementAndGet();
                } else if (Utf8s.endsWithAscii(name, viewDir + TableUtils.TXN_FILE_NAME)) {
                    txnOpens.incrementAndGet();
                } else if (Utf8s.containsAscii(name, viewDir) && Utf8s.endsWithAscii(name, Files.SEPARATOR + WalUtils.EVENT_FILE_NAME)) {
                    eventOpens.incrementAndGet();
                }
            }
            return super.openRO(name);
        }

        // Asserts the opens since the last call.
        private void assertOpens(int expectedMetaOpens, int expectedTxnOpens) {
            Assert.assertEquals("opens of the view's _meta", expectedMetaOpens, metaOpens.getAndSet(0));
            Assert.assertEquals("opens of the view's _txn", expectedTxnOpens, txnOpens.getAndSet(0));
        }

        private void ofView(String viewName) {
            viewDir = engine.verifyTableName(viewName).getDirName() + Files.SEPARATOR;
        }
    }

    // A partition of the view in runSealedLayoutRound(): its first timestamp, and the first one after it. A dropped one
    // keeps isSealed as it was at the drop.
    private static class ViewPartition {
        private final long hi;
        private final boolean isParquet;
        private final long lo;
        private boolean isDropped;
        private boolean isSealed;

        private ViewPartition(long lo, long hi, boolean isParquet, boolean isSealed) {
            this.lo = lo;
            this.hi = hi;
            this.isParquet = isParquet;
            this.isSealed = isSealed;
        }
    }

    // The timestamps from the end of the last sealed partition before some rows to the start of the first one after
    // them. Empty at first.
    private static class WritableInterval {
        private long hi = Long.MIN_VALUE;
        private long lo = Long.MAX_VALUE;

        private void clear() {
            lo = Long.MAX_VALUE;
            hi = Long.MIN_VALUE;
        }

        private boolean contains(long minTs, long maxTs) {
            return minTs >= lo && maxTs <= hi;
        }

        // No sealed partition holds a timestamp from minTs to maxTs.
        private void of(ObjList<ViewPartition> partitions, long minTs, long maxTs) {
            lo = Long.MIN_VALUE;
            hi = Long.MAX_VALUE;
            for (int i = 0, n = partitions.size(); i < n; i++) {
                final ViewPartition partition = partitions.getQuick(i);
                if (partition.isSealed && !partition.isDropped) {
                    if (partition.hi <= minTs) {
                        lo = partition.hi;
                    } else {
                        hi = partition.lo - 1;
                        break;
                    }
                }
            }
        }
    }
}
