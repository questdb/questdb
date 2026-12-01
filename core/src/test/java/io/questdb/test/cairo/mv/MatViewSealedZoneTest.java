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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.TxWriter;
import io.questdb.cairo.mv.MatViewBackfillValidator;
import io.questdb.cairo.mv.MatViewRefreshJob;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.wal.WalEventCursor;
import io.questdb.cairo.wal.WalTxnType;
import io.questdb.cairo.wal.WalTxnTypeHandler;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.SqlCompiler;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.TestTimestampType;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * The sealed zone: the read-only partitions of a materialized view, which a storage policy seals in Enterprise, are
 * final. The refresh job does not recompute the buckets whose rows sit in them, a full refresh does not truncate a
 * view that has or can get one, and a backfill into one is refused.
 * <p>
 * The tests seal a view partition the way Enterprise does: with an event in the view's WAL, whose apply sets the
 * partition's read-only flag. The engine of this class applies the event, and says that the view named by
 * {@link #sealableViewName} can get read-only partitions, see {@link CairoEngine#isMatViewSealable(TableToken)}.
 * The sequencer keeps the timestamp range and the row count of each WAL transaction, so the tests can tell which
 * buckets a refresh wrote.
 */
@RunWith(Parameterized.class)
public class MatViewSealedZoneTest extends AbstractCairoTest {
    private static final String FOUR_DAYS = """
            ts\tsym\tprice
            2024-01-01T00:00:00.000000Z\ta\t1.0
            2024-01-02T00:00:00.000000Z\tb\t2.0
            2024-01-03T00:00:00.000000Z\tc\t3.0
            2024-01-04T00:00:00.000000Z\td\t4.0
            """;
    private static final Log LOG = LogFactory.getLog(MatViewSealedZoneTest.class);
    // A WAL event type of a downstream distribution, see WalTxnType. Its payload is the timestamp of the partition
    // that its apply makes read-only.
    private static final byte SEAL_TXN_TYPE = 64;
    private static final String VIEW_SQL = "SELECT ts, sym, last(price) AS price FROM base SAMPLE BY 1h";
    private static volatile String sealableViewName;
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
        AbstractCairoTest.engineFactory = configuration -> new CairoEngine(configuration) {
            @Override
            public WalTxnTypeHandler getWalTxnTypeHandler() {
                return MatViewSealedZoneTest::applySeal;
            }

            @Override
            public boolean isMatViewSealable(@NotNull TableToken matViewToken) {
                return matViewToken.getTableName().equals(sealableViewName) || super.isMatViewSealable(matViewToken);
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @Override
    @Before
    public void setUp() {
        sealableViewName = null;
        super.setUp();
        // wal_transactions() reports the timestamp range and the row count of a transaction only from the chunked
        // sequencer log
        setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 100);
    }

    @Test
    public void testBackfillIntoSealedPartitionIsRefused() throws Exception {
        // A view with REFRESH LIMIT takes user rows below its limit, the frozen zone. The WAL apply would skip the
        // rows of a read-only partition, so a commit whose rows can fall into one is refused, before it reaches the
        // view's WAL. A commit into a writable partition of the frozen zone, also one whose floor partition is
        // read-only but ends before the commit's first row, is accepted.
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

    @Test
    public void testBackfillRefusalCarriesSchemaMismatchMarker() throws Exception {
        // The refusal repeats when the client sends the same rows again, so it carries the marker that tells the
        // ingestion protocols not to retry. The read-only partition is the view's last one here: the MANUAL view has
        // not refreshed the base's row of 2024-01-09, which moves the limit past the view's last day.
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
            final MatViewBackfillValidator validator = new MatViewBackfillValidator(engine, engine.verifyTableName("price_1h"));
            try {
                validator.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, ts("2024-01-04T05:00:00"), ts("2024-01-04T06:00:00"));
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
            validator.validate(WalTxnType.MAT_VIEW_DATA, WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE, ts("2024-01-04T05:00:00"), ts("2024-01-04T06:00:00"));
            validator.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE, ts("2024-01-04T05:00:00"), ts("2024-01-04T06:00:00"));
            // as do rows in a writable partition of the frozen zone, and rows after the sealed last partition
            validator.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, ts("2024-01-03T05:00:00"), ts("2024-01-03T06:00:00"));
            validator.validate(WalTxnType.DATA, WalUtils.WAL_DEDUP_MODE_DEFAULT, ts("2024-01-05T05:00:00"), ts("2024-01-05T06:00:00"));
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
    public void testFullRefreshKeepsSealedPartition() throws Exception {
        // The base drops the days 2024-01-01 and 2024-01-02, and the view keeps their rows. The view's 2024-01-01 is
        // sealed. A full refresh does not truncate the view: it keeps the sealed day, recomputes the rest from the
        // base, and removes the rows of 2024-01-02, which the base no longer holds, as the truncate would.
        assertMemoryLeak(() -> assertFullRefreshKeepsSealedPartition(null));
    }

    @Test
    public void testFullRefreshKeepsSealedPartitionWithRefreshLimit() throws Exception {
        // REFRESH LIMIT keeps a full refresh from truncating the view, and the sealed partition stays as without it.
        assertMemoryLeak(() -> assertFullRefreshKeepsSealedPartition("30 DAYS"));
    }

    @Test
    public void testFullRefreshKeepsSealedPartitionWithWallClockRefreshLimit() throws Exception {
        // cairo.mat.view.refresh.limit.wall.clock.enabled makes a full refresh of a view with REFRESH LIMIT truncate
        // the view, but not one with a read-only partition.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_LIMIT_WALL_CLOCK_ENABLED, "true");
        assertMemoryLeak(() -> assertFullRefreshKeepsSealedPartition("30 DAYS"));
    }

    @Test
    public void testFullRefreshOfEmptySealableView() throws Exception {
        // A full refresh of a view that can get read-only partitions does not truncate it, and has no view rows to
        // recompute when the view is empty.
        assertMemoryLeak(() -> {
            sealableViewName = "price_1h";
            createBase();
            execute("CREATE MATERIALIZED VIEW price_1h AS (" + VIEW_SQL + ") PARTITION BY DAY");
            drainWalAndMatViewQueues();
            final long viewTxns = walTxnCount("price_1h");
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            // the view state events of the reset and of the refresh position, and no truncate
            assertViewTxns("price_1h", viewTxns, """
                    minTimestamp\tmaxTimestamp\trowCount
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
    public void testFullRefreshOfSealableViewKeepsUnappliedSeal() throws Exception {
        // The view's WAL holds a seal of 2024-01-01 that has not applied yet, so the view's _txn has no read-only
        // partition when a full refresh starts. The engine says the view can get one, so the refresh does not
        // truncate: the seal applies before the refresh's replace commits, which skip the sealed day. For a view
        // that the engine does not call sealable, the truncate applies after the seal and removes the sealed day.
        assertMemoryLeak(() -> {
            sealableViewName = "price_1h";
            for (String view : new String[]{"price_1h", "other_1h"}) {
                createBase(view + "_base");
                execute("CREATE MATERIALIZED VIEW " + view + " AS (" + VIEW_SQL.replace("base", view + "_base") + ") PARTITION BY DAY");
                insertFourDays(view + "_base");
                drainWalAndMatViewQueues();
                execute("ALTER TABLE " + view + "_base DROP PARTITION LIST '2024-01-01'");
                drainWalAndMatViewQueues();
                appendSeal(view, "2024-01-01");
                execute("REFRESH MATERIALIZED VIEW " + view + " FULL");
                drainMatViewQueue(engine);
                drainWalQueue();
            }
            assertViewRows("price_1h", FOUR_DAYS);
            assertPartitions("price_1h", """
                    name\treadOnly
                    2024-01-01\ttrue
                    2024-01-02\tfalse
                    2024-01-03\tfalse
                    2024-01-04\tfalse
                    """);
            assertViewValid("price_1h");
            assertViewRows("other_1h", """
                    ts\tsym\tprice
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """);
            assertPartitions("other_1h", """
                    name\treadOnly
                    2024-01-02\tfalse
                    2024-01-03\tfalse
                    2024-01-04\tfalse
                    """);
        });
    }

    @Test
    public void testFullRefreshOfViewWithoutSealedPartitionTruncates() throws Exception {
        // Neither a read-only partition nor the engine stop a full refresh from truncating the view: the view loses
        // the rows of the days its base dropped.
        assertMemoryLeak(() -> {
            createBaseAndView();
            execute("ALTER TABLE base DROP PARTITION LIST '2024-01-01'");
            drainWalAndMatViewQueues();
            assertViewRows("price_1h", FOUR_DAYS);
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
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
        // commits one view state event that moves the period, and the view keeps its rows.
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

    private static void appendSeal(String viewName, long partitionTimestamp) {
        try (WalWriter walWriter = engine.getWalWriter(engine.verifyTableName(viewName))) {
            walWriter.appendCustomEvent(SEAL_TXN_TYPE, mem -> mem.putLong(partitionTimestamp));
        }
    }

    // Sequences a seal of the view's partition of the given day in the view's WAL, without applying it.
    private void appendSeal(String viewName, String day) {
        appendSeal(viewName, ts(day + "T00:00:00"));
    }

    // The engine's WalTxnTypeHandler: applies a seal by setting the read-only flag of the partition at the event's
    // timestamp, and commits the flag with the event's seqTxn, as Enterprise's PARTITION_SEAL does.
    private static int applySeal(byte walTxnType, TableWriter writer, WalEventCursor cursor, long seqTxn) {
        Assert.assertEquals(SEAL_TXN_TYPE, walTxnType);
        final long partitionTimestamp = Unsafe.getLong(cursor.getUnknownInfo().getPayloadAddr());
        final TxWriter txWriter = writer.getTxWriter();
        txWriter.setPartitionReadOnlyByTimestamp(partitionTimestamp, true);
        txWriter.bumpPartitionTableVersion();
        writer.commitSeqTxn(seqTxn);
        return 0;
    }

    private void assertFullRefreshKeepsSealedPartition(String refreshLimit) throws Exception {
        currentMicros = parseFloorPartialTimestamp("2024-01-05T00:00:00.000000Z");
        createBaseAndView();
        if (refreshLimit != null) {
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT " + refreshLimit);
            drainWalAndMatViewQueues();
        }
        seal("price_1h", "2024-01-01");
        execute("ALTER TABLE base DROP PARTITION LIST '2024-01-01', '2024-01-02'");
        execute("INSERT INTO base VALUES ('c', 33.0, '2024-01-03T00:20:00.000000Z')");
        drainWalAndMatViewQueues();
        assertViewRows("price_1h", """
                ts\tsym\tprice
                2024-01-01T00:00:00.000000Z\ta\t1.0
                2024-01-02T00:00:00.000000Z\tb\t2.0
                2024-01-03T00:00:00.000000Z\tc\t33.0
                2024-01-04T00:00:00.000000Z\td\t4.0
                """);

        execute("REFRESH MATERIALIZED VIEW price_1h FULL");
        drainWalAndMatViewQueues();
        assertViewRows("price_1h", """
                ts\tsym\tprice
                2024-01-01T00:00:00.000000Z\ta\t1.0
                2024-01-03T00:00:00.000000Z\tc\t33.0
                2024-01-04T00:00:00.000000Z\td\t4.0
                """);
        assertPartitions("price_1h", """
                name\treadOnly
                2024-01-01\ttrue
                2024-01-03\tfalse
                2024-01-04\tfalse
                """);
        assertViewValid("price_1h");
        assertViewCaughtUp("price_1h");
    }

    private void assertPartitions(String viewName, String expected) throws Exception {
        assertQuery("SELECT name, readOnly FROM table_partitions('" + viewName + "') ORDER BY name")
                .noLeakCheck()
                .expectSize()
                .returns(expected);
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

    // Asserts the timestamp range and the row count of the view's WAL transactions after the given seqTxn. An
    // incremental refresh first writes a view state event without rows, which persists the base table ranges it
    // refreshes, and one that finds nothing to recompute writes another with its refresh position.
    private void assertViewTxns(String viewName, long afterSeqTxn, String expected) throws Exception {
        assertQuery("SELECT minTimestamp, maxTimestamp, rowCount FROM wal_transactions('" + viewName + "') WHERE sequencerTxn > " + afterSeqTxn)
                .noLeakCheck()
                .noRandomAccess()
                .returns(expected);
    }

    private void assertViewValid(String viewName) throws Exception {
        assertQuery("SELECT view_status, invalidation_reason FROM materialized_views() WHERE view_name = '" + viewName + "'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("view_status\tinvalidation_reason\nvalid\t\n");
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

    // A child view refreshes after its parent's refresh commit applies, so each drain round reaches one level deeper.
    private static void drainParentAndChild() {
        drainWalAndMatViewQueues();
        drainWalAndMatViewQueues();
    }

    private static MatViewState getViewState(TableToken viewToken) {
        final MatViewState state = engine.getMatViewStateStore().getViewState(viewToken);
        Assert.assertNotNull(state);
        return state;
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

    private static void insertLateRowsIntoDaysTwoAndThree() throws Exception {
        execute("INSERT INTO base VALUES ('b', 22.0, '2024-01-02T00:20:00.000000Z'), ('c', 33.0, '2024-01-03T00:20:00.000000Z')");
    }

    private String replaceTs(String expected) {
        return ColumnType.isTimestampMicro(timestampType.getTimestampType()) ? expected : expected.replace(".000000Z", ".000000000Z");
    }

    // Seals the view's partition of the given day through the view's WAL, and applies the seal.
    private void seal(String viewName, String day) throws Exception {
        seal(viewName, day, ts(day + "T00:00:00"));
    }

    // Seals the view's partition with the given name and timestamp through the view's WAL, and applies the seal.
    private void seal(String viewName, String partitionName, long partitionTimestamp) throws Exception {
        appendSeal(viewName, partitionTimestamp);
        drainWalQueue();
        assertQuery("SELECT readOnly FROM table_partitions('" + viewName + "') WHERE name = '" + partitionName + "'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("readOnly\ntrue\n");
    }

    private long ts(String isoSeconds) {
        final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType.getTimestampType());
        try {
            return driver.parseFloorLiteral(isoSeconds + ".000000Z");
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    // The timestamp literal of the view's timestamp type, as an error message prints it.
    private String tsLiteral(String isoSeconds) {
        return replaceTs(isoSeconds + ".000000Z");
    }

    private String tsType() {
        return ColumnType.isTimestampMicro(timestampType.getTimestampType()) ? "TIMESTAMP" : "TIMESTAMP_NS";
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
}
