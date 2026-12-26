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
import io.questdb.TelemetryJob;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.file.BlockFileReader;
import io.questdb.cairo.mv.MatViewRefreshJob;
import io.questdb.cairo.mv.MatViewRefreshSqlExecutionContext;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.mv.MatViewStateReader;
import io.questdb.cairo.mv.MatViewTimerJob;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.QueryRegistry;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.Rnd;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.TestTimestampType;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.time.DayOfWeek;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static io.questdb.cairo.wal.WalUtils.*;

/**
 * The partition clip: every non-FULL refresh except the view's first build recomputes only the
 * buckets that overlap an existing base partition, so its REPLACE_RANGE commits never delete view
 * rows in a range the base no longer holds.
 * <p>
 * The tests remove base partitions with TTL, which drops the oldest ones, with replace-range commits
 * written through the WalWriter API, which remove every partition they empty, and with base DROP
 * PARTITION, which leaves the views valid and can leave a gap between the base's partitions. TTL
 * counts from the base's newest timestamp capped at the clock, so the tests that set the clock keep
 * it at or after the base's newest row whenever TTL should drop a partition. The refresh step,
 * which cairo.mat.view.rows.per.query.estimate sizes, spans many partitions unless a test lowers it.
 * <p>
 * A refresh commits what it recomputed before each gap that holds view rows, and only its last commit moves its
 * refresh position. The tests that interrupt a refresh right after one of these gap commits check that the view keeps
 * its position and the complete buckets of the commits made, and that every recovery ends with the rows of a twin
 * view whose refresh nothing interrupted: a redone commit replaces whole buckets.
 */
@RunWith(Parameterized.class)
public class MatViewPartitionClipTest extends AbstractCairoTest {
    // A WAL event type of a downstream distribution, see WalTxnType.
    private static final byte DOWNSTREAM_TXN_TYPE = 64;
    private static final Log LOG = LogFactory.getLog(MatViewPartitionClipTest.class);
    // The rows of the base of createViewsOverDroppedGaps(): a row on each of 2024-01-01..05, priced as the day.
    private static final String DROPPED_GAPS_BASE_ROWS = """
            INSERT INTO base VALUES
            ('a', 1.0, '2024-01-01T00:10:00.000000Z'),
            ('a', 2.0, '2024-01-02T00:10:00.000000Z'),
            ('a', 3.0, '2024-01-03T00:10:00.000000Z'),
            ('a', 4.0, '2024-01-04T00:10:00.000000Z'),
            ('a', 5.0, '2024-01-05T00:10:00.000000Z')
            """;
    // The late commit of createViewsOverDroppedGaps(): ten times the price, in the same hour bucket, into the days the
    // base keeps, before its newest row.
    private static final String DROPPED_GAPS_LATE_ROWS = """
            INSERT INTO base VALUES
            ('a', 10.0, '2024-01-01T00:20:00.000000Z'),
            ('a', 30.0, '2024-01-03T00:20:00.000000Z'),
            ('a', 50.0, '2024-01-05T00:20:00.000000Z')
            """;
    // The rows of the views of createViewsOverDroppedGaps() before the late commit, which they keep for the days the
    // base dropped.
    private static final String DROPPED_GAPS_VIEW_ROWS = """
            ts\tsym\tprice
            2024-01-01T00:00:00.000000Z\ta\t1.0
            2024-01-02T00:00:00.000000Z\ta\t2.0
            2024-01-03T00:00:00.000000Z\ta\t3.0
            2024-01-04T00:00:00.000000Z\ta\t4.0
            2024-01-05T00:00:00.000000Z\ta\t5.0
            """;
    // The rows once the refresh of the late commit made its first gap commit, of 2024-01-01.
    private static final String DROPPED_GAPS_VIEW_ROWS_AFTER_FIRST_GAP_COMMIT = """
            ts\tsym\tprice
            2024-01-01T00:00:00.000000Z\ta\t10.0
            2024-01-02T00:00:00.000000Z\ta\t2.0
            2024-01-03T00:00:00.000000Z\ta\t3.0
            2024-01-04T00:00:00.000000Z\ta\t4.0
            2024-01-05T00:00:00.000000Z\ta\t5.0
            """;
    // The rows once the refresh of the late commit made its second gap commit, of 2024-01-03.
    private static final String DROPPED_GAPS_VIEW_ROWS_AFTER_SECOND_GAP_COMMIT = """
            ts\tsym\tprice
            2024-01-01T00:00:00.000000Z\ta\t10.0
            2024-01-02T00:00:00.000000Z\ta\t2.0
            2024-01-03T00:00:00.000000Z\ta\t30.0
            2024-01-04T00:00:00.000000Z\ta\t4.0
            2024-01-05T00:00:00.000000Z\ta\t5.0
            """;
    // The rows once the refresh of the late commit completed: the late prices on the days the base keeps, the old ones
    // on the days it dropped.
    private static final String DROPPED_GAPS_VIEW_ROWS_REFRESHED = """
            ts\tsym\tprice
            2024-01-01T00:00:00.000000Z\ta\t10.0
            2024-01-02T00:00:00.000000Z\ta\t2.0
            2024-01-03T00:00:00.000000Z\ta\t30.0
            2024-01-04T00:00:00.000000Z\ta\t4.0
            2024-01-05T00:00:00.000000Z\ta\t50.0
            """;
    // The rows of the view of createDstGapView() over the rows of insertDstGapRows() and a row x=100 at
    // 2023-03-26T13:00Z: the row before the transition counts in the bucket before the gap, the other two in the
    // bucket inside it.
    private static final String DST_GAP_VIEW_ROWS = """
            ts\tsym\tc\ts
            2023-03-25T01:30:00.000000Z\ta\t1\t1
            2023-03-26T01:00:00.000000Z\ta\t2\t102
            """;
    // Europe/Berlin moves its clocks forward at 2023-03-26T01:00:00Z, local 02:00 CET (+1h) to 03:00 CEST (+2h), so
    // under this SQL the bucket of 2023-03-26 starts at local 02:30, inside the gap. The bucket starts at the first
    // instant the wall clock reaches 02:30, the transition, so its rows and its key start at 01:00Z. The rows before
    // the transition, local 01:30-02:00 CET, belong to the bucket of 2023-03-25, keyed 2023-03-25T01:30Z.
    private static final String DST_GAP_VIEW_SQL = dstGapViewSql("base", "Europe/Berlin", "1d", "02:30");
    // The rows of a DAY base with the gaps 2024-01-02 and 2024-01-04.
    private static final String GAPPY_BASE_ROWS = """
            INSERT INTO base VALUES
            ('a', 1.0, '2024-01-01T00:10:00.000000Z'),
            ('c', 3.0, '2024-01-03T00:10:00.000000Z'),
            ('e', 5.0, '2024-01-05T00:10:00.000000Z')
            """;
    // The rows of the period view of createPeriodTimerView().
    private static final String PERIOD_VIEW_ROWS = """
            ts\tsym\tprice
            2024-01-01T00:00:00.000000Z\ta\t1.0
            2024-01-01T05:00:00.000000Z\tb\t2.0
            """;
    private static final String PERIOD_VIEW_SQL = "SELECT ts, sym, last(price) AS price FROM base SAMPLE BY 1h";
    // A user RANGE across all the days of the bases of GAPPY_BASE_ROWS and of createViewsOverDroppedGaps().
    private static final String RANGE_ACROSS_GAPS = "REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-01-01T00:00:00.000000Z' TO '2024-01-06T00:00:00.000000Z'";
    // The rows of the period view of createPeriodTimerView() once it recomputed the base UPDATE of
    // createPeriodTimerViewWithUpdatedDay(), which multiplies the prices of 2024-01-01 by 10.
    private static final String UPDATED_PERIOD_VIEW_ROWS = """
            ts\tsym\tprice
            2024-01-01T00:00:00.000000Z\ta\t10.0
            2024-01-01T05:00:00.000000Z\tb\t20.0
            """;
    private final TestTimestampType timestampType;

    public MatViewPartitionClipTest(TestTimestampType timestampType) {
        this.timestampType = timestampType;
    }

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> params() {
        return Arrays.asList(new Object[][]{
                {TestTimestampType.MICRO}, {TestTimestampType.NANO}
        });
    }

    @Test
    public void testBucketsStraddlingGapEndsCostNoGapCommits() throws Exception {
        // A DAY base holds rows at 06:00 on weekdays and never on weekends. The Monday bucket of a daily view in
        // Europe/Berlin starts on Sunday at 23:00Z, or 22:00Z in summer time, and that of a daily view WITH OFFSET
        // '09:00' on Sunday at 09:00, both inside the weekend gap, and both hold Monday's row. A split at the gap
        // recomputes the Monday bucket as well, so the gap keeps no commit of its own: a user RANGE over four weeks,
        // across the switch to summer time on 2024-03-31, writes one view WAL transaction, as a refresh without the
        // split does, where a split at each of the three weekends would write four.
        assertMemoryLeak(() -> {
            createBase("DAY", null);
            final String berlinSql = "SELECT ts, sym, last(price) AS price FROM base SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'";
            final String offsetSql = "SELECT ts, sym, last(price) AS price FROM base SAMPLE BY 1d ALIGN TO CALENDAR WITH OFFSET '09:00'";
            execute("CREATE MATERIALIZED VIEW berlin AS (" + berlinSql + ") PARTITION BY DAY");
            execute("CREATE MATERIALIZED VIEW offset_9h AS (" + offsetSql + ") PARTITION BY DAY");
            // Monday 2024-03-18 to Friday 2024-04-12
            final StringBuilder rows = new StringBuilder();
            LocalDate date = LocalDate.parse("2024-03-18");
            for (int day = 0; day < 26; day++, date = date.plusDays(1)) {
                if (date.getDayOfWeek() != DayOfWeek.SATURDAY && date.getDayOfWeek() != DayOfWeek.SUNDAY) {
                    appendRow(rows, day, date + "T06:00:00.000000Z");
                }
            }
            execute("INSERT INTO base VALUES " + rows);
            drainWalAndMatViewQueues();
            assertQuery("SELECT count() FROM table_partitions('base')")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n20\n");

            final String[] views = {"berlin", "offset_9h"};
            final String[] sqls = {berlinSql, offsetSql};
            for (int i = 0; i < views.length; i++) {
                final long viewTxns = walTxnCount(views[i]);
                execute("REFRESH MATERIALIZED VIEW " + views[i] + " RANGE FROM '2024-03-18T00:00:00.000000Z' TO '2024-04-13T00:00:00.000000Z'");
                drainWalAndMatViewQueues();
                assertWalTxnCount(views[i], viewTxns + 1);
                assertSqlEquals(views[i] + " ORDER BY ts, sym", "(" + sqls[i] + ") ORDER BY ts, sym");
            }
            assertQuery("SELECT ts, price FROM berlin WHERE ts BETWEEN '2024-03-28' AND '2024-04-02' ORDER BY ts")
                    .timestamp("ts")
                    .noLeakCheck()
                    .returns(replaceTs("""
                            ts\tprice
                            2024-03-28T23:00:00.000000Z\t11.0
                            2024-03-31T22:00:00.000000Z\t14.0
                            2024-04-01T22:00:00.000000Z\t15.0
                            """));
        });
    }

    @Test
    public void testClipAcrossPartitionByUnits() throws Exception {
        // For every PARTITION BY unit, TTL drops the oldest of three partitions. A late commit then
        // writes a row into the dropped partition, which TTL drops again, and rows at both ends of
        // the next partition. The clip reads each unit's partition ceiling from the timestamp driver:
        // the view keeps its bucket in the dropped partition and follows the base everywhere else,
        // the last bucket of the partition after the gap included.
        assertMemoryLeak(() -> {
            assertUnitClip(
                    "HOUR", "1m",
                    "2024-01-01T00:10:00", "2024-01-01T01:10:00", "2024-01-01T02:10:00",
                    "2024-01-01T00:10:30", "2024-01-01T01:05:00", "2024-01-01T01:59:30",
                    "2024-01-01T00:10:00", "2024-01-01T01:00:00"
            );
            assertUnitClip(
                    "DAY", "1h",
                    "2024-01-01T00:10:00", "2024-01-02T00:10:00", "2024-01-03T00:10:00",
                    "2024-01-01T00:20:00", "2024-01-02T05:00:00", "2024-01-02T23:30:00",
                    "2024-01-01T00:00:00", "2024-01-02T00:00:00"
            );
            // 2024-01-01 is a Monday, so the weekly partitions start on 01-01, 01-08 and 01-15.
            assertUnitClip(
                    "WEEK", "1d",
                    "2024-01-01T06:00:00", "2024-01-08T06:00:00", "2024-01-15T06:00:00",
                    "2024-01-01T12:00:00", "2024-01-09T06:00:00", "2024-01-14T20:00:00",
                    "2024-01-01T00:00:00", "2024-01-08T00:00:00"
            );
            // 2024 is a leap year, so the February partition ends after the 29th.
            assertUnitClip(
                    "MONTH", "1d",
                    "2024-01-10T06:00:00", "2024-02-10T06:00:00", "2024-03-10T06:00:00",
                    "2024-01-10T12:00:00", "2024-02-05T06:00:00", "2024-02-29T12:00:00",
                    "2024-01-10T00:00:00", "2024-02-01T00:00:00"
            );
            assertUnitClip(
                    "YEAR", "1M",
                    "2022-06-10T06:00:00", "2023-06-10T06:00:00", "2024-06-10T06:00:00",
                    "2022-06-20T06:00:00", "2023-02-10T06:00:00", "2023-12-31T12:00:00",
                    "2022-06-01T00:00:00", "2023-01-01T00:00:00"
            );
        });
    }

    @Test
    public void testConsecutiveEmptyPeriodsKeepQueuedUpdateRange() throws Exception {
        // The base holds no partition of 2024-01-02 and 2024-01-03, as over a weekend. The period timer's refresh of
        // each day commits only the period it reached, with one view state event, and keeps the range that a base
        // UPDATE queued before them, which the incremental refresh after them recomputes.
        assertMemoryLeak(() -> {
            createPeriodTimerViewWithUpdatedDay();
            for (String periodHi : new String[]{"2024-01-03T00:00:00", "2024-01-04T00:00:00"}) {
                final long viewTxns = walTxnCount("price_1h");
                runPeriodRefresh(periodHi);
                assertWalTxnCount("price_1h", viewTxns + 1);
                assertRefreshPosition(1, periodHi);
                assertCache(2, ts("2024-01-01T00:00:00"), ts("2024-01-02T00:00:00") - 1);
            }
            assertViewRows(PERIOD_VIEW_ROWS);

            runIncrementalRefresh("2024-01-04T00:30:00");
            assertViewRows(UPDATED_PERIOD_VIEW_ROWS);
            assertCache(-1);
            assertViewCaughtUp("price_1h");
            assertViewValid();
        });
    }

    @Test
    public void testEmptyBaseAdvancesPosition() throws Exception {
        // A replace-range commit empties the whole base, which leaves it without partitions. The
        // refresh has nothing left to recompute: the view keeps its rows and its refresh position
        // still moves to the base's last transaction.
        assertMemoryLeak(() -> {
            createBase("DAY", null);
            createView("1h", "DAY");
            execute("""
                    INSERT INTO base VALUES
                    ('a', 1.0, '2024-01-01T00:10:00.000000Z'),
                    ('b', 2.0, '2024-01-02T00:10:00.000000Z')
                    """);
            drainWalAndMatViewQueues();

            try (WalWriter walWriter = engine.getWalWriter(engine.verifyTableName("base"))) {
                walWriter.commitWithParams(ts("2024-01-01T00:00:00"), ts("2024-01-03T00:00:00"), WAL_DEDUP_MODE_REPLACE_RANGE);
            }
            drainWalAndMatViewQueues();

            assertQuery("SELECT count() FROM table_partitions('base')")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n0\n");
            assertViewRows("""
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    """);
            assertViewCaughtUp("price_1h");
            assertViewValid();
        });
    }

    @Test
    public void testFailureAfterFirstGapCommitInvalidatesViewUntilResume() throws Exception {
        // A failure right after the first gap commit, of 2024-01-01, invalidates the view. The view keeps the rows of
        // that commit and its refresh position before the refresh, base txn 2, which only the refresh's last commit
        // would move. RESUME refreshes the late commit from there, and its commits replace the buckets of the first one.
        assertMemoryLeak(() -> assertFailureAfterGapCommitInvalidatesViewUntilResume(1, DROPPED_GAPS_VIEW_ROWS_AFTER_FIRST_GAP_COMMIT));
    }

    @Test
    public void testFailureAfterSecondGapCommitInvalidatesViewUntilResume() throws Exception {
        // As testFailureAfterFirstGapCommitInvalidatesViewUntilResume(), right after the second gap commit, of
        // 2024-01-03.
        assertMemoryLeak(() -> assertFailureAfterGapCommitInvalidatesViewUntilResume(2, DROPPED_GAPS_VIEW_ROWS_AFTER_SECOND_GAP_COMMIT));
    }

    @Test
    public void testFirstBuildOverGapsWritesNoGapCommits() throws Exception {
        // The first build skips the clip and recomputes the whole [minTs, maxTs] in one range, so a
        // sparse base's gaps add no view WAL transaction over a dense base, and the view's rows match
        // the view's SQL run on the base.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE dense (sym SYMBOL, price DOUBLE, ts " + tsType() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO dense VALUES
                    ('a', 1.0, '2024-01-01T00:10:00.000000Z'),
                    ('a', 2.0, '2024-01-02T00:10:00.000000Z'),
                    ('a', 3.0, '2024-01-03T00:10:00.000000Z'),
                    ('a', 4.0, '2024-01-04T00:10:00.000000Z'),
                    ('a', 5.0, '2024-01-05T00:10:00.000000Z')
                    """);
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW dense_v AS (SELECT ts, sym, last(price) AS price FROM dense SAMPLE BY 1h) PARTITION BY DAY");
            drainWalAndMatViewQueues();
            final long denseBuildTxns = walTxnCount("dense_v");

            // Two gaps: days 02 and 04 hold no partition.
            execute("CREATE TABLE gappy (sym SYMBOL, price DOUBLE, ts " + tsType() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO gappy VALUES
                    ('a', 1.0, '2024-01-01T00:10:00.000000Z'),
                    ('a', 3.0, '2024-01-03T00:10:00.000000Z'),
                    ('a', 5.0, '2024-01-05T00:10:00.000000Z')
                    """);
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW gappy_v AS (SELECT ts, sym, last(price) AS price FROM gappy SAMPLE BY 1h) PARTITION BY DAY");
            drainWalAndMatViewQueues();

            assertWalTxnCount("gappy_v", denseBuildTxns);
            assertSqlEquals(
                    "gappy_v ORDER BY ts, sym",
                    "(SELECT ts, sym, last(price) AS price FROM gappy SAMPLE BY 1h) ORDER BY ts, sym"
            );
        });
    }

    @Test
    public void testGapCheckReadsCompositeViewPartition() throws Exception {
        // Merge-append leaves the view's month partition composite once refreshes replace ranges inside it: the
        // replaced rows of 2024-01-05 stay in the column files as dead rows, and the new ones, as well as the row of
        // 2024-01-07, which the base writes later, land after the rows of 2024-01-09. The base then drops
        // 2024-01-07. The gap check finds the view's row of 2024-01-07 through the partition's pieces, so a user RANGE
        // keeps a commit for that gap and the row, and joins the days around 2024-01-03, which never held rows.
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
        assertMemoryLeak(() -> {
            // A fixed clock past the base's newest row keeps the view's refresh timestamps, and so its status,
            // deterministic.
            currentMicros = parseFloorPartialTimestamp("2024-01-10T00:00:00.000000Z");
            createBase("DAY", null);
            createView("1h", "MONTH");
            final StringBuilder rows = new StringBuilder();
            for (int day = 1; day < 10; day++) {
                if (day != 3 && day != 7) {
                    appendRow(rows, day, "2024-01-0" + day + "T00:10:00.000000Z");
                }
            }
            execute("INSERT INTO base VALUES " + rows);
            drainWalAndMatViewQueues();
            execute("INSERT INTO base VALUES ('a', 50.0, '2024-01-05T00:20:00.000000Z')");
            drainWalAndMatViewQueues();
            execute("INSERT INTO base VALUES ('a', 7.0, '2024-01-07T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertQuery("SELECT name, numRows, pieceCount > 1 composite FROM table_partitions('price_1h')")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            name\tnumRows\tcomposite
                            2024-01\t8\ttrue
                            """);
            execute("ALTER TABLE base DROP PARTITION LIST '2024-01-07'");
            drainWalAndMatViewQueues();

            final long viewTxns = walTxnCount("price_1h");
            execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-01-01T00:00:00.000000Z' TO '2024-01-10T00:00:00.000000Z'");
            drainWalAndMatViewQueues();
            assertWalTxnCount("price_1h", viewTxns + 2);
            assertViewRows("""
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\ta\t2.0
                    2024-01-04T00:00:00.000000Z\ta\t4.0
                    2024-01-05T00:00:00.000000Z\ta\t50.0
                    2024-01-06T00:00:00.000000Z\ta\t6.0
                    2024-01-07T00:00:00.000000Z\ta\t7.0
                    2024-01-08T00:00:00.000000Z\ta\t8.0
                    2024-01-09T00:00:00.000000Z\ta\t9.0
                    """);
            assertViewValid();
        });
    }

    @Test
    public void testGapsWithoutViewRowsCostNoCommits() throws Exception {
        // Performance property: a refresh whose working interval crosses partition gaps in which the view holds no
        // row, here the gaps of a base that never held rows there, writes as many REPLACE_RANGE commits as the same
        // refresh over a base without gaps, for an incremental refresh, a user RANGE and the min..max recompute alike.
        // The view's partitions are native or in Parquet, and the gaps lie between them or inside of one.
        setProperty(PropertyKey.DEBUG_MAT_VIEW_REFRESH_MISSING_WAL_FILES_FATAL, "false");
        assertMemoryLeak(() -> {
            for (String partitionClause : new String[]{"DAY", "DAY FORMAT PARQUET", "MONTH FORMAT PARQUET"}) {
                assertGapsWithoutViewRowsCostNoCommits(1, partitionClause);
                assertGapsWithoutViewRowsCostNoCommits(3, partitionClause);
            }
        });
    }

    @Test
    public void testIncrementalRefreshAfterDstGapAcrossZones() throws Exception {
        // Zones whose gap holds the view's bucket floor: gaps at local midnight, 01:00, 02:00 and 03:00, a 30-minute
        // gap and a month bucket. Rows a minute before the transition and 11 hours after it, then a row 12 hours
        // after it: the incremental refresh of the last row keeps the view valid, and the view holds what its SQL
        // gives on the base.
        assertMemoryLeak(() -> {
            assertIncrementalRefreshAfterDstGap("cairo", "Africa/Cairo", "1d", "00:30", "2023-04-27T22:00:00");
            assertIncrementalRefreshAfterDstGap("new_york", "America/New_York", "1d", "02:30", "2023-03-12T07:00:00");
            assertIncrementalRefreshAfterDstGap("london", "Europe/London", "1d", "01:30", "2023-03-26T01:00:00");
            assertIncrementalRefreshAfterDstGap("helsinki", "Europe/Helsinki", "1d", "03:30", "2023-03-26T01:00:00");
            assertIncrementalRefreshAfterDstGap("lord_howe", "Australia/Lord_Howe", "1d", "02:15", "2023-09-30T15:30:00");
            assertIncrementalRefreshAfterDstGap("sydney", "Australia/Sydney", "1M", "02:30", "2023-09-30T16:00:00");
        });
    }

    @Test
    public void testIncrementalRefreshInBucketAfterDstGapKeepsViewValid() throws Exception {
        // An incremental refresh of a row in the bucket after the gap recomputes that bucket from the transition on,
        // and leaves the row before the transition in the bucket before the gap.
        assertMemoryLeak(() -> {
            createDstGapView("");
            insertDstGapRows();
            drainWalAndMatViewQueues();
            execute("INSERT INTO base VALUES ('a', 100, '2023-03-26T13:00:00.000000Z')");
            drainWalAndMatViewQueues();
            assertDstGapView("v", DST_GAP_VIEW_ROWS);
            assertViewCaughtUp("v");
        });
    }

    @Test
    public void testIncrementalRefreshNextToDstFoldAndGapEdgesKeepsViewValid() throws Exception {
        // A bucket floor inside the fold of 2023-10-29, where local 02:00-03:00 happens twice, and floors at the gap's
        // start and end, which exist: incremental refreshes next to them keep the views valid, and the views hold
        // what their SQL gives on the base.
        assertMemoryLeak(() -> {
            createDstGapBase("fold_base");
            final String foldSql = dstGapViewSql("fold_base", "Europe/Berlin", "1d", "02:30");
            execute("CREATE MATERIALIZED VIEW fold_v AS (" + foldSql + ") PARTITION BY DAY");
            execute("""
                    INSERT INTO fold_base VALUES
                    ('a', 1, '2023-10-28T12:00:00.000000Z'),
                    ('a', 2, '2023-10-29T00:45:00.000000Z'),
                    ('a', 4, '2023-10-29T01:15:00.000000Z'),
                    ('a', 8, '2023-10-29T01:45:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            assertDstGapViewMatchesSql("fold_v", foldSql);
            execute("INSERT INTO fold_base VALUES ('a', 16, '2023-10-29T05:00:00.000000Z')");
            drainWalAndMatViewQueues();
            assertDstGapViewMatchesSql("fold_v", foldSql);
            // local 02:40 CEST and 02:20 CET, both inside the fold
            execute("INSERT INTO fold_base VALUES ('a', 32, '2023-10-29T00:40:00.000000Z'), ('a', 64, '2023-10-29T01:20:00.000000Z')");
            drainWalAndMatViewQueues();
            assertDstGapViewMatchesSql("fold_v", foldSql);
            // A row of the repeated hour reads the latest wall clock the zone has shown, past 02:30 from 00:30Z on, so
            // every row from 00:30Z on falls into the bucket of 2023-10-29, which starts at the first 02:30.
            assertQuery("fold_v ORDER BY ts").timestamp("ts").noLeakCheck().expectSize().returns(replaceTs("""
                    ts\tsym\tc\ts
                    2023-10-28T00:30:00.000000Z\ta\t1\t1
                    2023-10-29T00:30:00.000000Z\ta\t6\t126
                    """));

            for (String offset : new String[]{"02:00", "03:00"}) {
                final String base = "edge_" + offset.charAt(1) + "_base";
                final String view = "edge_" + offset.charAt(1) + "_v";
                final String sql = dstGapViewSql(base, "Europe/Berlin", "1d", offset);
                createDstGapBase(base);
                execute("CREATE MATERIALIZED VIEW " + view + " AS (" + sql + ") PARTITION BY DAY");
                execute("INSERT INTO " + base + " VALUES ('a', 1, '2023-03-26T00:59:00.000000Z'), ('a', 2, '2023-03-26T12:00:00.000000Z')");
                drainWalAndMatViewQueues();
                execute("INSERT INTO " + base + " VALUES ('a', 100, '2023-03-26T13:00:00.000000Z')");
                drainWalAndMatViewQueues();
                assertDstGapViewMatchesSql(view, sql);
                // an out-of-order row a year back makes the refresh snap from its bucket to the one at the gap's edge
                execute("INSERT INTO " + base + " VALUES ('a', 50, '2022-02-19T01:00:00.000000Z')");
                execute("INSERT INTO " + base + " VALUES ('a', 200, '2023-03-26T14:00:00.000000Z')");
                drainWalAndMatViewQueues();
                assertDstGapViewMatchesSql(view, sql);
            }
        });
    }

    @Test
    public void testIncrementalRefreshOfIntervalsQueuedBeforeInteriorDropKeepsRows() throws Exception {
        // A step of one partition's buckets at most.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_ROWS_PER_QUERY_ESTIMATE, 1);
        assertMemoryLeak(this::assertIncrementalRefreshOfIntervalsQueuedBeforeInteriorDropKeepsRows);
    }

    @Test
    public void testIncrementalRefreshOfIntervalsQueuedBeforeInteriorDropKeepsRowsWithLargeStep() throws Exception {
        // A step that spans many partitions: a step-group that ran past its interval's end would span the gap.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_ROWS_PER_QUERY_ESTIMATE, 1_000_000);
        assertMemoryLeak(this::assertIncrementalRefreshOfIntervalsQueuedBeforeInteriorDropKeepsRows);
    }

    @Test
    public void testIncrementalRefreshOfIntervalsQueuedBeforeTtlDropKeepsRows() throws Exception {
        // A MANUAL view queues a late row into 2024-01-01; TTL drops that day before the view
        // refreshes. The incremental refresh of the queued interval keeps the view's row there.
        assertMemoryLeak(() -> {
            createBase("DAY", "2 DAYS");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL AS (SELECT ts, sym, last(price) AS price FROM base SAMPLE BY 1h) PARTITION BY DAY");
            execute("""
                    INSERT INTO base VALUES
                    ('a', 1.0, '2024-01-01T00:10:00.000000Z'),
                    ('b', 2.0, '2024-01-02T00:10:00.000000Z')
                    """);
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainWalAndMatViewQueues();

            // A late row, queued while the base still holds 2024-01-01.
            execute("INSERT INTO base VALUES ('a', 11.0, '2024-01-01T00:20:00.000000Z')");
            drainWalQueue();
            // New days move TTL past 2024-01-01, which drops it with both its rows.
            execute("""
                    INSERT INTO base VALUES
                    ('c', 3.0, '2024-01-03T00:10:00.000000Z'),
                    ('d', 4.0, '2024-01-04T00:10:00.000000Z')
                    """);
            drainWalQueue();
            assertBasePartitionsStart("2024-01-02");

            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainWalAndMatViewQueues();
            assertViewRows(allFourDays());
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testIncrementalRefreshesAtFirstTimestampsAfterDstGapKeepViewValid() throws Exception {
        // Rows at the first timestamps after the transition. One time unit after it, at local 03:00 plus one unit, the
        // row still lies in the DST shift, so the refresh merges its bucket with the bucket before the gap. Two units
        // after it, the row's bucket floor is the one inside the gap, and the refresh starts the bucket at the
        // transition.
        assertMemoryLeak(() -> {
            createDstGapView("");
            insertDstGapRows();
            drainWalAndMatViewQueues();
            execute("INSERT INTO base VALUES ('a', 10, '" + timestampAfterDstGapTransition(1) + "')");
            drainWalAndMatViewQueues();
            assertDstGapViewMatchesSql("v", DST_GAP_VIEW_SQL);
            execute("INSERT INTO base VALUES ('a', 20, '" + timestampAfterDstGapTransition(2) + "')");
            drainWalAndMatViewQueues();
            assertDstGapViewMatchesSql("v", DST_GAP_VIEW_SQL);
            assertQuery("v ORDER BY ts").timestamp("ts").noLeakCheck().expectSize().returns(replaceTs("""
                    ts\tsym\tc\ts
                    2023-03-25T01:30:00.000000Z\ta\t1\t1
                    2023-03-26T01:00:00.000000Z\ta\t3\t32
                    """));
        });
    }

    @Test
    public void testLateRowsRecreatingDroppedPartitionChangeOnlyTheirBuckets() throws Exception {
        // Known limitation: DROP PARTITION gets no cut. A MANUAL view queues a change to the 00:00 bucket of
        // 2024-01-02, the base drops that partition, and a late row recreates it in the 05:00 bucket. The refresh
        // recomputes the buckets of the queued change and of the late row from the rows the base holds now: the
        // 00:00 bucket goes, the 05:00 bucket gets the late row, and the 10:00 bucket keeps its row.
        assertMemoryLeak(() -> {
            createBase("DAY", null);
            createManualView();
            execute("""
                    INSERT INTO base VALUES
                    ('a', 1.0, '2024-01-01T00:10:00.000000Z'),
                    ('b', 2.0, '2024-01-02T00:10:00.000000Z'),
                    ('x', 7.0, '2024-01-02T10:10:00.000000Z'),
                    ('c', 3.0, '2024-01-03T00:10:00.000000Z')
                    """);
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainWalAndMatViewQueues();

            execute("INSERT INTO base VALUES ('b', 22.0, '2024-01-02T00:20:00.000000Z')");
            drainWalQueue();
            execute("ALTER TABLE base DROP PARTITION LIST '2024-01-02'");
            drainWalQueue();
            execute("INSERT INTO base VALUES ('y', 8.0, '2024-01-02T05:10:00.000000Z')");
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainWalAndMatViewQueues();

            assertViewRows("""
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T05:00:00.000000Z\ty\t8.0
                    2024-01-02T10:00:00.000000Z\tx\t7.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    """);
            assertViewCaughtUp("price_1h");
            assertViewValid();
        });
    }

    @Test
    public void testLateRowIntoTtlDroppedPeriodKeepsRows() throws Exception {
        // The base TTL drops its oldest day; a late row into that day is applied and dropped again
        // by the same commit, but its WAL interval still reaches the refresh. Without the clip the
        // refresh would recompute the dropped day's bucket as empty and delete the view's row there.
        assertMemoryLeak(() -> {
            createTtlBaseViewWithOldestDropped();

            // The late row also changes 2024-01-03, so the refresh has work to do next to the gap.
            execute("""
                    INSERT INTO base VALUES
                    ('e', 5.0, '2024-01-01T00:20:00.000000Z'),
                    ('c', 33.0, '2024-01-03T00:20:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            assertViewRows("""
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t33.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """);
            assertViewValid();
        });
    }

    @Test
    public void testMinMaxRecomputeAfterMissingWalFilesKeepsRows() throws Exception {
        // When the refresh cannot read the base's WAL transactions, it recomputes the base's whole
        // [minTs, maxTs]. TTL has dropped 2024-01-01 and a replace-range commit has emptied, and so
        // removed, 2024-01-03 in between. The recompute keeps the view's rows in both ranges and
        // follows the base in the others.
        setProperty(PropertyKey.DEBUG_MAT_VIEW_REFRESH_MISSING_WAL_FILES_FATAL, "false");
        assertMemoryLeak(() -> {
            createBase("DAY", "3 DAYS");
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL AS (SELECT ts, sym, last(price) AS price FROM base SAMPLE BY 1h) PARTITION BY DAY");
            execute("""
                    INSERT INTO base VALUES
                    ('a', 1.0, '2024-01-01T00:10:00.000000Z'),
                    ('b', 2.0, '2024-01-02T00:10:00.000000Z'),
                    ('c', 3.0, '2024-01-03T00:10:00.000000Z'),
                    ('d', 4.0, '2024-01-04T00:10:00.000000Z')
                    """);
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainWalAndMatViewQueues();

            final TableToken baseToken = engine.verifyTableName("base");
            try (WalWriter walWriter = engine.getWalWriter(baseToken)) {
                walWriter.commitWithParams(ts("2024-01-03T00:00:00"), ts("2024-01-04T00:00:00"), WAL_DEDUP_MODE_REPLACE_RANGE);
            }
            // The new day moves TTL past 2024-01-01 and changes 2024-01-02.
            execute("""
                    INSERT INTO base VALUES
                    ('b', 22.0, '2024-01-02T00:20:00.000000Z'),
                    ('e', 5.0, '2024-01-05T00:10:00.000000Z')
                    """);
            drainWalQueue();
            assertQuery("SELECT name FROM table_partitions('base') ORDER BY name")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            name
                            2024-01-02
                            2024-01-04
                            2024-01-05
                            """);

            removeWalEventFiles(baseToken);
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainWalAndMatViewQueues();
            assertViewRows("""
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t22.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    2024-01-05T00:00:00.000000Z\te\t5.0
                    """);
            assertViewCaughtUp("price_1h");
        });
    }

    @Test
    public void testMinMaxRecomputeAfterMissingWalFilesKeepsInteriorDroppedRows() throws Exception {
        setProperty(PropertyKey.DEBUG_MAT_VIEW_REFRESH_MISSING_WAL_FILES_FATAL, "false");
        setProperty(PropertyKey.CAIRO_MAT_VIEW_ROWS_PER_QUERY_ESTIMATE, 1);
        assertMemoryLeak(this::assertMinMaxRecomputeAfterMissingWalFilesKeepsInteriorDroppedRows);
    }

    @Test
    public void testMinMaxRecomputeAfterMissingWalFilesKeepsInteriorDroppedRowsWithLargeStep() throws Exception {
        setProperty(PropertyKey.DEBUG_MAT_VIEW_REFRESH_MISSING_WAL_FILES_FATAL, "false");
        setProperty(PropertyKey.CAIRO_MAT_VIEW_ROWS_PER_QUERY_ESTIMATE, 1_000_000);
        assertMemoryLeak(this::assertMinMaxRecomputeAfterMissingWalFilesKeepsInteriorDroppedRows);
    }

    @Test
    public void testOnlyGapsWithViewRowsKeepTheirCommits() throws Exception {
        // The mixed base never holds 2024-01-02, 2024-01-03 and 2024-01-08, and drops 2024-01-04 and 2024-01-06 after
        // the view's first build, which keeps its rows there. Its gaps are 2024-01-02..04, with view rows on the last
        // day only, 2024-01-06, with view rows, and 2024-01-08, without. An incremental refresh and a user RANGE
        // across all its days write two more view WAL transactions than the same refreshes of a view over a dense
        // base: one for each gap that holds view rows.
        assertMemoryLeak(() -> {
            for (String base : new String[]{"dense", "mixed"}) {
                execute("CREATE TABLE " + base + " (sym SYMBOL, price DOUBLE, ts " + tsType() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE MATERIALIZED VIEW " + base + "_v AS (SELECT ts, sym, last(price) AS price FROM " + base + " SAMPLE BY 1h) PARTITION BY DAY");
            }
            final StringBuilder denseRows = new StringBuilder();
            final StringBuilder mixedRows = new StringBuilder();
            for (int day = 1; day < 10; day++) {
                appendRow(denseRows, day, "2024-01-0" + day + "T00:10:00.000000Z");
                if (day == 1 || day >= 4 && day != 8) {
                    appendRow(mixedRows, day, "2024-01-0" + day + "T00:10:00.000000Z");
                }
            }
            execute("INSERT INTO dense VALUES " + denseRows);
            execute("INSERT INTO mixed VALUES " + mixedRows);
            drainWalAndMatViewQueues();
            execute("ALTER TABLE mixed DROP PARTITION LIST '2024-01-04', '2024-01-06'");
            drainWalAndMatViewQueues();
            assertQuery("SELECT name FROM table_partitions('mixed') ORDER BY name")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            name
                            2024-01-01
                            2024-01-05
                            2024-01-07
                            2024-01-09
                            """);

            // One out-of-order commit into the days both bases hold.
            final String o3Rows = """
                    ('a', 10.0, '2024-01-01T00:20:00.000000Z'),
                    ('a', 50.0, '2024-01-05T00:20:00.000000Z'),
                    ('a', 70.0, '2024-01-07T00:20:00.000000Z'),
                    ('a', 90.0, '2024-01-09T00:20:00.000000Z')
                    """;
            long denseTxns = walTxnCount("dense_v");
            long mixedTxns = walTxnCount("mixed_v");
            execute("INSERT INTO dense VALUES " + o3Rows);
            execute("INSERT INTO mixed VALUES " + o3Rows);
            drainWalAndMatViewQueues();
            assertWalTxnCount("incremental refresh", "mixed_v", mixedTxns + walTxnCount("dense_v") - denseTxns + 2);

            denseTxns = walTxnCount("dense_v");
            mixedTxns = walTxnCount("mixed_v");
            for (String base : new String[]{"dense", "mixed"}) {
                execute("REFRESH MATERIALIZED VIEW " + base + "_v RANGE FROM '2024-01-01T00:00:00.000000Z' TO '2024-01-10T00:00:00.000000Z'");
            }
            drainWalAndMatViewQueues();
            assertWalTxnCount("user RANGE", "mixed_v", mixedTxns + walTxnCount("dense_v") - denseTxns + 2);

            assertQuery("mixed_v ORDER BY ts").timestamp("ts").noLeakCheck().expectSize().returns(replaceTs("""
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t10.0
                    2024-01-04T00:00:00.000000Z\ta\t4.0
                    2024-01-05T00:00:00.000000Z\ta\t50.0
                    2024-01-06T00:00:00.000000Z\ta\t6.0
                    2024-01-07T00:00:00.000000Z\ta\t70.0
                    2024-01-09T00:00:00.000000Z\ta\t90.0
                    """));
            assertSqlEquals("dense_v ORDER BY ts, sym", "(SELECT ts, sym, last(price) AS price FROM dense SAMPLE BY 1h) ORDER BY ts, sym");
        });
    }

    @Test
    public void testOutOfMemoryAfterGapCommitRedoesRefreshInCall() throws Exception {
        // An out-of-memory error right after the first gap commit makes the refresh halve its step and walk its
        // intervals again in the call. The redo commits at both gaps again, its first commit replaces the buckets of the
        // failed walk's, and the refresh ends with the rows of an uninterrupted one.
        assertMemoryLeak(() -> {
            createViewsOverDroppedGaps(false);
            final long viewTxns = walTxnCount("price_1h");
            // the failed walk's gap commit, then the redo's two
            Assert.assertEquals(3, runRefreshInterruptedAfterGapCommit(1, Failure.OUT_OF_MEMORY));
            drainWalQueue();
            // the view state event of the cached intervals, the failed walk's gap commit, the redo's two gap commits and
            // its last commit
            assertWalTxnCount("price_1h", viewTxns + 5);
            assertDroppedGapsViewCaughtUpWithTwin();
        });
    }

    @Test
    public void testOutOfMemoryAfterGapCommitWithOneBucketStepLeavesViewRetrying() throws Exception {
        // A step of one bucket, which the refresh cannot halve.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_MAX_REFRESH_STEP, "1h");
        setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_BUSY_RETRY_TIMEOUT, 0);
        assertMemoryLeak(this::assertOutOfMemoryAfterGapCommitLeavesViewRetrying);
    }

    @Test
    public void testOutOfMemoryAfterGapCommitWithoutRetriesLeavesViewRetrying() throws Exception {
        // No retry left in the call.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_MAX_REFRESH_RETRIES, 0);
        setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_BUSY_RETRY_TIMEOUT, 0);
        assertMemoryLeak(this::assertOutOfMemoryAfterGapCommitLeavesViewRetrying);
    }

    @Test
    public void testOutOfOrderAndPostGapWritesInOneRefreshKeepViewValid() throws Exception {
        // One incremental refresh of two transactions, an out-of-order row a year back and a row in the bucket after
        // the gap: the snap from the old row's bucket to the bucket after the gap lands on the transition.
        assertMemoryLeak(() -> {
            createDstGapView("");
            insertDstGapRows();
            drainWalAndMatViewQueues();
            execute("INSERT INTO base VALUES ('a', 50, '2022-02-19T01:00:00.000000Z')");
            execute("INSERT INTO base VALUES ('a', 100, '2023-03-26T13:00:00.000000Z')");
            drainWalAndMatViewQueues();
            assertDstGapView("v", """
                    ts\tsym\tc\ts
                    2022-02-18T01:30:00.000000Z\ta\t1\t50
                    2023-03-25T01:30:00.000000Z\ta\t1\t1
                    2023-03-26T01:00:00.000000Z\ta\t2\t102
                    """);
            assertViewCaughtUp("v");
        });
    }

    @Test
    public void testParentViewEmptiedPartitionKeepsChildRows() throws Exception {
        // A DEDUP UPSERT overwrite makes the parent view's filter reject the only base row of
        // 2024-01-02. The parent's refresh empties, and so removes, its 2024-01-02 partition. The
        // child cannot tell that from a removed range, so it keeps its row there; a child DROP
        // PARTITION clears it.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, price DOUBLE, ts " + tsType() + ") TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, sym)");
            execute("CREATE MATERIALIZED VIEW parent AS (SELECT ts, sym, last(price) AS price FROM base WHERE price > 0 SAMPLE BY 1h) PARTITION BY DAY");
            execute("CREATE MATERIALIZED VIEW child AS (SELECT ts, sym, last(price) AS price FROM parent SAMPLE BY 1d) PARTITION BY DAY");
            execute("""
                    INSERT INTO base VALUES
                    ('a', 1.0, '2024-01-01T00:10:00.000000Z'),
                    ('a', 2.0, '2024-01-02T00:10:00.000000Z'),
                    ('a', 3.0, '2024-01-03T00:10:00.000000Z')
                    """);
            drainParentAndChild();
            assertQuery("child ORDER BY ts").timestamp("ts").noLeakCheck().expectSize().returns(replaceTs("""
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\ta\t2.0
                    2024-01-03T00:00:00.000000Z\ta\t3.0
                    """));

            execute("INSERT INTO base VALUES ('a', -2.0, '2024-01-02T00:10:00.000000Z')");
            drainParentAndChild();
            assertQuery("SELECT name FROM table_partitions('parent') ORDER BY name")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            name
                            2024-01-01
                            2024-01-03
                            """);
            assertQuery("child ORDER BY ts").timestamp("ts").noLeakCheck().expectSize().returns(replaceTs("""
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\ta\t2.0
                    2024-01-03T00:00:00.000000Z\ta\t3.0
                    """));
            assertViewCaughtUp("child");

            execute("ALTER MATERIALIZED VIEW child DROP PARTITION LIST '2024-01-02'");
            drainParentAndChild();
            assertQuery("child ORDER BY ts").timestamp("ts").noLeakCheck().expectSize().returns(replaceTs("""
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-03T00:00:00.000000Z\ta\t3.0
                    """));
            assertQuery("SELECT view_name, view_status FROM materialized_views() ORDER BY view_name")
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status
                            child\tvalid
                            parent\tvalid
                            """);
        });
    }

    @Test
    public void testParquetPartitionCountsAsExisting() throws Exception {
        // A base partition converted to Parquet stays in the reader's partition list, so the clip
        // treats it as existing: an incremental refresh whose interval crosses it recomputes it from
        // its Parquet rows, next to a TTL-dropped partition the clip skips.
        assertMemoryLeak(() -> {
            createTtlBaseViewWithOldestDropped();
            execute("ALTER TABLE base CONVERT PARTITION TO PARQUET LIST '2024-01-02'");
            drainWalAndMatViewQueues();
            assertQuery("SELECT name, isParquet FROM table_partitions('base') ORDER BY name")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            name\tisParquet
                            2024-01-02\ttrue
                            2024-01-03\tfalse
                            2024-01-04\tfalse
                            """);

            // One commit across all four days: the dropped 2024-01-01 stays as it was, the Parquet
            // 2024-01-02 bucket gains the late row's price.
            execute("""
                    INSERT INTO base VALUES
                    ('c', 30.0, '2024-01-03T00:20:00.000000Z'),
                    ('e', 5.0, '2024-01-01T00:20:00.000000Z'),
                    ('b', 20.0, '2024-01-02T00:20:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            assertViewRows("""
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t20.0
                    2024-01-03T00:00:00.000000Z\tc\t30.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """);
            assertViewValid();
        });
    }

    @Test
    public void testParquetViewPartitionKeepsGapCommit() throws Exception {
        // The view keeps its row of 2024-01-02, a day the base drops, in a partition that is in Parquet. The gap check
        // finds the row there, so a user RANGE keeps a commit for that gap, and joins the days around 2024-01-04, which
        // never held rows. Neither commit reaches the Parquet partition.
        assertMemoryLeak(() -> {
            currentMicros = parseFloorPartialTimestamp("2024-01-06T00:00:00.000000Z");
            createBase("DAY", null);
            createView("1h", "DAY");
            execute("""
                    INSERT INTO base VALUES
                    ('a', 1.0, '2024-01-01T00:10:00.000000Z'),
                    ('b', 2.0, '2024-01-02T00:10:00.000000Z'),
                    ('c', 3.0, '2024-01-03T00:10:00.000000Z'),
                    ('e', 5.0, '2024-01-05T00:10:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            execute("ALTER TABLE base DROP PARTITION LIST '2024-01-02'");
            drainWalAndMatViewQueues();
            try (TableWriter writer = getWriter("price_1h")) {
                Assert.assertTrue(writer.convertPartitionNativeToParquet(ts("2024-01-02T00:00:00"), null, 0.01));
            }
            assertQuery("SELECT name, isParquet FROM table_partitions('price_1h') ORDER BY name")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            name\tisParquet
                            2024-01-01\tfalse
                            2024-01-02\ttrue
                            2024-01-03\tfalse
                            2024-01-05\tfalse
                            """);

            final long viewTxns = walTxnCount("price_1h");
            execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-01-01T00:00:00.000000Z' TO '2024-01-06T00:00:00.000000Z'");
            drainWalAndMatViewQueues();
            assertWalTxnCount("price_1h", viewTxns + 2);
            assertViewRows("""
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-05T00:00:00.000000Z\te\t5.0
                    """);
            assertViewValid();
        });
    }

    @Test
    public void testParquetViewPartitionKeepsRowsInsideDroppedGap() throws Exception {
        // The month partition of a FORMAT PARQUET view holds the row of 2024-01-02, a day the base drops, between rows
        // that a user RANGE recomputes. The gap check reads the partition's timestamps: it finds the row, so the RANGE
        // keeps a commit for that gap and the view its row, and it finds none on 2024-01-04, which never held rows, so
        // the days around it share a commit.
        assertMemoryLeak(() -> {
            currentMicros = parseFloorPartialTimestamp("2024-01-06T00:00:00.000000Z");
            createBase("DAY", null);
            createView("1h", "MONTH FORMAT PARQUET");
            execute("""
                    INSERT INTO base VALUES
                    ('a', 1.0, '2024-01-01T00:10:00.000000Z'),
                    ('b', 2.0, '2024-01-02T00:10:00.000000Z'),
                    ('c', 3.0, '2024-01-03T00:10:00.000000Z'),
                    ('e', 5.0, '2024-01-05T00:10:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            execute("ALTER TABLE base DROP PARTITION LIST '2024-01-02'");
            drainWalAndMatViewQueues();
            assertQuery("SELECT name, isParquet, numRows FROM table_partitions('price_1h')")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            name\tisParquet\tnumRows
                            2024-01\ttrue\t4
                            """);

            final long viewTxns = walTxnCount("price_1h");
            execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-01-01T00:00:00.000000Z' TO '2024-01-06T00:00:00.000000Z'");
            drainWalAndMatViewQueues();
            assertWalTxnCount("price_1h", viewTxns + 2);
            assertViewRows("""
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-05T00:00:00.000000Z\te\t5.0
                    """);
            assertViewValid();
        });
    }

    @Test
    public void testPeriodRefreshFailingAfterGapCommitKeepsPeriodHiUntilRedrive() throws Exception {
        // Two period views, built at 2024-01-01T00:00 when no period is complete, hold their periods up to 2024-01-01
        // at base txn 1, and a user RANGE writes the rows of createViewsOverDroppedGaps() ahead of the periods. The base
        // drops 2024-01-02 and 2024-01-04, and a late commit writes into 01, 03 and 05. At 2024-01-06 the period
        // timer's refresh of the periods up to then commits at both gaps. A busy table right after the first gap commit
        // of price_1h's refresh leaves the view retrying with its periods up to 2024-01-01, which only the refresh's
        // last commit would move. With no retry backoff, the timer job re-drives the view, which then holds the rows of
        // twin, whose refresh nothing interrupted.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_BUSY_RETRY_TIMEOUT, 0);
        assertMemoryLeak(() -> {
            currentMicros = parseFloorPartialTimestamp("2024-01-01T00:00:00.000000Z");
            createBase("DAY", null);
            for (String view : new String[]{"price_1h", "twin"}) {
                execute("CREATE MATERIALIZED VIEW " + view + " REFRESH EVERY 1h PERIOD (LENGTH 1d) AS (" + PERIOD_VIEW_SQL + ") PARTITION BY DAY");
            }
            execute(DROPPED_GAPS_BASE_ROWS);
            drainWalQueue();
            for (String view : new String[]{"price_1h", "twin"}) {
                engine.getMatViewStateStore().enqueueIncrementalRefresh(engine.verifyTableName(view));
            }
            drainWalAndMatViewQueues();
            assertPeriodViewsState("""
                    price_1h\tvalid\t1\t2024-01-01T00:00:00.000000Z
                    twin\tvalid\t1\t2024-01-01T00:00:00.000000Z
                    """);
            for (String view : new String[]{"price_1h", "twin"}) {
                execute("REFRESH MATERIALIZED VIEW " + view + " RANGE FROM '2024-01-01T00:00:00.000000Z' TO '2024-01-06T00:00:00.000000Z'");
            }
            drainWalAndMatViewQueues();
            execute("ALTER TABLE base DROP PARTITION LIST '2024-01-02', '2024-01-04'");
            execute(DROPPED_GAPS_LATE_ROWS);
            drainWalAndMatViewQueues();
            // the views refresh on their timers only
            assertViewRows(DROPPED_GAPS_VIEW_ROWS);
            assertViewRows("twin", DROPPED_GAPS_VIEW_ROWS);

            // the period timer's refreshes at 2024-01-06
            currentMicros = parseFloorPartialTimestamp("2024-01-06T00:00:00.000000Z");
            final long periodHi = ts("2024-01-06T00:00:00");
            engine.getMatViewStateStore().enqueueRangeRefresh(engine.verifyTableName("twin"), Numbers.LONG_NULL, periodHi - 1);
            Assert.assertEquals(2, runRefreshCountingGapCommits());
            engine.getMatViewStateStore().enqueueRangeRefresh(engine.verifyTableName("price_1h"), Numbers.LONG_NULL, periodHi - 1);
            Assert.assertEquals(1, runRefreshInterruptedAfterGapCommit(1, Failure.RETRIABLE));
            drainWalQueue();
            assertViewRows(DROPPED_GAPS_VIEW_ROWS_AFTER_FIRST_GAP_COMMIT);
            assertViewRows("twin", DROPPED_GAPS_VIEW_ROWS_REFRESHED);
            assertPeriodViewsState("""
                    price_1h\tretrying\t1\t2024-01-01T00:00:00.000000Z
                    twin\tvalid\t1\t2024-01-06T00:00:00.000000Z
                    """);
            assertRefreshPosition(1, "2024-01-01T00:00:00");

            drainMatViewTimerQueue(new MatViewTimerJob(engine));
            drainWalAndMatViewQueues();
            assertViewRows(DROPPED_GAPS_VIEW_ROWS_REFRESHED);
            assertPeriodViewsState("""
                    price_1h\tvalid\t3\t2024-01-06T00:00:00.000000Z
                    twin\tvalid\t3\t2024-01-06T00:00:00.000000Z
                    """);
            assertRefreshPosition(3, "2024-01-06T00:00:00");
            assertSqlEquals("price_1h ORDER BY ts, sym", "twin ORDER BY ts, sym");
            // a later incremental refresh has nothing to do
            final long viewTxns = walTxnCount("price_1h");
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainWalAndMatViewQueues();
            assertWalTxnCount("price_1h", viewTxns);
            assertViewRows(DROPPED_GAPS_VIEW_ROWS_REFRESHED);
        });
    }

    @Test
    public void testPeriodRefreshOverEmptyPeriodKeepsCachedIntervalInsideIt() throws Exception {
        // A late row into 2024-01-02 is cached, and the base then drops 2024-01-02. The period timer's refresh of the
        // day keeps the cached interval inside it, next to the range of a base UPDATE of 2024-01-01. The incremental
        // refresh after it clips the interval of the dropped day away, recomputes the UPDATE's range and clears the
        // cache.
        assertMemoryLeak(() -> {
            createPeriodTimerView();
            currentMicros = parseFloorPartialTimestamp("2024-01-02T23:00:00.000000Z");
            execute("INSERT INTO base VALUES ('d', 4.0, '2024-01-02T10:10:00.000000Z')");
            drainWalQueue();
            engine.getMatViewStateStore().enqueueUpdateRefreshIntervals(engine.verifyTableName("price_1h"));
            drainWalAndMatViewQueues();
            assertCache(2, ts("2024-01-02T10:10:00"), ts("2024-01-02T10:10:00"));
            execute("ALTER TABLE base DROP PARTITION LIST '2024-01-02'");
            drainWalQueue();
            assertBasePartitions("2024-01-01\n");
            currentMicros = parseFloorPartialTimestamp("2024-01-02T23:45:00.000000Z");
            execute("UPDATE base SET price = price * 10 WHERE ts IN '2024-01-01'");
            drainWalAndMatViewQueues();
            // the range task brings the cache up to the UPDATE, base txn 4, then adds the UPDATE's range
            final long[] cached = {
                    ts("2024-01-01T00:00:00"), ts("2024-01-02T00:00:00") - 1,
                    ts("2024-01-02T10:10:00"), ts("2024-01-02T10:10:00")
            };
            assertCache(4, cached);

            runPeriodRefresh("2024-01-03T00:00:00");
            assertRefreshPosition(1, "2024-01-03T00:00:00");
            assertCache(4, cached);
            assertViewRows(PERIOD_VIEW_ROWS);

            runIncrementalRefresh("2024-01-03T00:30:00");
            assertViewRows(UPDATED_PERIOD_VIEW_ROWS);
            assertCache(-1);
            assertViewCaughtUp("price_1h");
            assertViewValid();
        });
    }

    @Test
    public void testPeriodRefreshOverEmptyPeriodKeepsFinishTimeForRefreshIntervalsUpdate() throws Exception {
        // The period timer's refresh of 2024-01-02, a day the base holds no partition of, finishes at 2024-01-03T00:00
        // in memory as in the view's state file. The refresh intervals update after a base INSERT at 00:10 writes a
        // view state event with the finish time it finds in memory, so materialized_views() goes on to report the
        // period refresh's finish time, and the view as valid rather than as refreshing since 2024-01-03T00:00.
        assertMemoryLeak(() -> {
            createPeriodTimerViewWithUpdatedDay();
            runPeriodRefresh("2024-01-03T00:00:00");
            assertRefreshPosition(1, "2024-01-03T00:00:00");

            currentMicros = parseFloorPartialTimestamp("2024-01-03T00:10:00.000000Z");
            execute("INSERT INTO base VALUES ('c', 3.0, '2024-01-03T00:10:00.000000Z')");
            drainWalQueue();
            engine.getMatViewStateStore().enqueueUpdateRefreshIntervals(engine.verifyTableName("price_1h"));
            drainWalAndMatViewQueues();
            // the update scanned the INSERT, base txn 3, and wrote its view state event
            assertCache(
                    3,
                    ts("2024-01-01T00:00:00"), ts("2024-01-02T00:00:00") - 1,
                    ts("2024-01-03T00:10:00"), ts("2024-01-03T00:10:00")
            );
            Assert.assertEquals(parseFloorPartialTimestamp("2024-01-03T00:00:00.000000Z"), getViewState().getLastRefreshFinishTimestampUs());
            assertQuery("SELECT last_refresh_start_timestamp, last_refresh_finish_timestamp, view_status FROM materialized_views() WHERE view_name = 'price_1h'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            last_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_status
                            2024-01-03T00:00:00.000000Z\t2024-01-03T00:00:00.000000Z\tvalid
                            """);
        });
    }

    @Test
    public void testPeriodRefreshOverEmptyPeriodKeepsQueuedUpdateRange() throws Exception {
        // A TIMER period view has refreshed its periods up to 2024-01-02, and a base UPDATE of 2024-01-01 after the
        // view's last EVERY firing queues the day's range in the view's cache. The period timer's refresh of
        // 2024-01-02, a day the base holds no partition of, recomputes nothing: it commits only the period it
        // reached, in memory and on disk, and leaves the cached range to the next incremental refresh, which
        // recomputes it.
        assertMemoryLeak(() -> {
            createPeriodTimerViewWithUpdatedDay();
            final long viewTxns = walTxnCount("price_1h");
            runPeriodRefresh("2024-01-03T00:00:00");
            assertWalTxnCount("price_1h", viewTxns + 1);
            assertRefreshPosition(1, "2024-01-03T00:00:00");
            assertCache(2, ts("2024-01-01T00:00:00"), ts("2024-01-02T00:00:00") - 1);
            assertViewRows(PERIOD_VIEW_ROWS);
            assertViewValid();

            runIncrementalRefresh("2024-01-03T00:30:00");
            assertViewRows(UPDATED_PERIOD_VIEW_ROWS);
            assertSqlEquals("price_1h ORDER BY ts, sym", "(" + PERIOD_VIEW_SQL + ") ORDER BY ts, sym");
            assertCache(-1);
            assertViewCaughtUp("price_1h");
            assertViewValid();
        });
    }

    @Test
    public void testPeriodRefreshOverEmptyPeriodRecordsRangeRefreshTelemetry() throws Exception {
        // The period timer's refresh of 2024-01-02, a day the base holds no partition of, enqueued at the end of the
        // period and run five seconds later, records a refresh success event with the base txn of a range refresh,
        // -1, and the five seconds from the timer's firing to the commit of the period as its latency.
        assertMemoryLeak(() -> {
            try (TelemetryJob telemetryJob = new TelemetryJob(engine)) {
                createPeriodTimerView();
                telemetryJob.runSerially();

                currentMicros = parseFloorPartialTimestamp("2024-01-03T00:00:00.000000Z");
                engine.getMatViewStateStore().enqueueRangeRefresh(engine.verifyTableName("price_1h"), Numbers.LONG_NULL, ts("2024-01-03T00:00:00") - 1);
                currentMicros = parseFloorPartialTimestamp("2024-01-03T00:00:05.000000Z");
                drainWalAndMatViewQueues();
                assertRefreshPosition(1, "2024-01-03T00:00:00");
                // the telemetry job stamps the events it writes with its clock
                telemetryJob.runSerially();

                // 204 is the refresh success event
                assertQuery("SELECT created, event, base_table_txn, invalidation_reason, latency FROM sys.telemetry_mat_view WHERE view_table_id = "
                        + engine.verifyTableName("price_1h").getTableId() + " AND created >= '2024-01-03'")
                        .noLeakCheck()
                        .timestamp("created")
                        .returns("""
                                created\tevent\tbase_table_txn\tinvalidation_reason\tlatency
                                2024-01-03T00:00:05.000000Z\t204\t-1\t\t5000.0
                                """);
            }
        });
    }

    @Test
    public void testPeriodRefreshOverEmptyPeriodWithEmptyCacheCommitsOnlyPeriod() throws Exception {
        // The period timer's refresh of 2024-01-02, a day the base holds no partition of, with nothing cached: one
        // view state event that moves the period, and keeps the refresh position, the empty cache and the rows.
        assertMemoryLeak(() -> {
            createPeriodTimerView();
            final long viewTxns = walTxnCount("price_1h");
            runPeriodRefresh("2024-01-03T00:00:00");
            assertWalTxnCount("price_1h", viewTxns + 1);
            assertRefreshPosition(1, "2024-01-03T00:00:00");
            assertCache(-1);
            assertViewRows(PERIOD_VIEW_ROWS);
            assertViewCaughtUp("price_1h");
            assertViewValid();
        });
    }

    @Test
    public void testPeriodRefreshTrimmingIncompletePeriodSkipsGapPastWorkingIntervals() throws Exception {
        // A period view has refreshed its periods up to 2024-01-04, over a base without a partition of 2024-01-02. A
        // late row into 2024-01-01 and a row of the incomplete period of 2024-01-04 queue two cached intervals, which the
        // cost model keeps apart. The incremental refresh trims the second one away with the incomplete period, and
        // clips up to the end of the last complete period, past the gap of 2024-01-02, which no working interval spans
        // any more. The gap check leaves that gap alone, and the refresh recomputes only the late row's bucket.
        assertMemoryLeak(() -> {
            createPeriodTimerView();
            currentMicros = parseFloorPartialTimestamp("2024-01-03T01:00:00.000000Z");
            execute("INSERT INTO base VALUES ('c', 3.0, '2024-01-03T00:10:00.000000Z')");
            drainWalQueue();
            runIncrementalRefresh("2024-01-04T12:00:00");
            assertRefreshPosition(2, "2024-01-04T00:00:00");
            assertBasePartitions("2024-01-01\n2024-01-03\n");

            currentMicros = parseFloorPartialTimestamp("2024-01-04T12:10:00.000000Z");
            execute("INSERT INTO base VALUES ('a', 11.0, '2024-01-01T00:20:00.000000Z')");
            execute("INSERT INTO base VALUES ('d', 4.0, '2024-01-04T10:10:00.000000Z')");
            drainWalQueue();
            disableIntervalClustering();
            runIncrementalRefresh("2024-01-04T12:30:00");
            assertViewRows("""
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t11.0
                    2024-01-01T05:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    """);
            assertRefreshPosition(4, "2024-01-04T00:00:00");
            assertViewCaughtUp("price_1h");
            assertViewValid();
        });
    }

    @Test
    public void testPeriodViewBehindBaseTtlKeepsRows() throws Exception {
        // A period view's last refreshed period falls behind the base's TTL: the view refreshed its
        // periods up to 2024-01-01, a user RANGE wrote 2024-01-01 and 2024-01-02 ahead of them, and
        // TTL then dropped 2024-01-01. The refresh that catches up the completed periods from
        // 2024-01-01 keeps the view's row there, and so do the period timer's refresh and an
        // incremental refresh of a late row into the dropped day.
        assertMemoryLeak(() -> {
            createBase("DAY", "2 DAYS");
            currentMicros = parseFloorPartialTimestamp("2024-01-01T00:00:00.000000Z");
            execute("INSERT INTO base VALUES ('z', 0.5, '2023-12-31T00:10:00.000000Z')");
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW price_1h REFRESH IMMEDIATE PERIOD (LENGTH 1d) AS (SELECT ts, sym, last(price) AS price FROM base SAMPLE BY 1h) PARTITION BY DAY");
            final MatViewTimerJob timerJob = new MatViewTimerJob(engine);
            drainMatViewTimerQueue(timerJob);
            drainWalAndMatViewQueues();
            assertViewRows("""
                    ts\tsym\tprice
                    2023-12-31T00:00:00.000000Z\tz\t0.5
                    """);

            execute("""
                    INSERT INTO base VALUES
                    ('a', 1.0, '2024-01-01T00:10:00.000000Z'),
                    ('b', 2.0, '2024-01-02T00:10:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-01-01T00:00:00.000000Z' TO '2024-01-03T00:00:00.000000Z'");
            drainWalAndMatViewQueues();
            assertViewRows("""
                    ts\tsym\tprice
                    2023-12-31T00:00:00.000000Z\tz\t0.5
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    """);

            // The periods up to 2024-01-03 complete. The new days move TTL past 2023-12-31 and 2024-01-01,
            // and the commit that drops them triggers the refresh that catches up from 2024-01-01.
            currentMicros = parseFloorPartialTimestamp("2024-01-04T00:10:00.000000Z");
            execute("""
                    INSERT INTO base VALUES
                    ('c', 3.0, '2024-01-03T00:10:00.000000Z'),
                    ('d', 4.0, '2024-01-04T00:10:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            assertBasePartitionsStart("2024-01-02");
            drainMatViewTimerQueue(timerJob);
            drainWalAndMatViewQueues();
            final String expected = """
                    ts\tsym\tprice
                    2023-12-31T00:00:00.000000Z\tz\t0.5
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    """;
            assertViewRows(expected);

            // A late row into the dropped day, which TTL drops again.
            execute("INSERT INTO base VALUES ('a', 11.0, '2024-01-01T00:20:00.000000Z')");
            drainWalAndMatViewQueues();
            assertViewRows(expected);
            assertViewCaughtUp("price_1h");
            assertViewValid();
        });
    }

    @Test
    public void testRandomFailureBetweenGapCommitsDrawsEveryShape() {
        // Generator-coverage pin of testRandomFailureBetweenGapCommitsRecoversUninterruptedRows(). Each round of a fixed
        // range of seeds starts a Rnd as TestUtils.generateRandom() does, so that -Dfuzz.s0 and -Dfuzz.s1 replay it as
        // the first round of that test. Every round has rows for each of its base transactions and throws at a gap of
        // the refresh under test, with a late day on each side, so that the rows after the interruption differ from the
        // rows before the refresh and after it. The rounds reach every shape that the round's model knows.
        final Rnd seeds = new Rnd(42, 42);
        final int refreshKindCount = RefreshKind.values().length;
        final int outcomeCount = Outcome.values().length;
        final boolean[][] isKindOutcomeReached = new boolean[refreshKindCount][outcomeCount];
        final boolean[][][] isRecoveryReached = new boolean[outcomeCount][Restart.values().length][RecoveryAction.values().length];
        // rounds by the number of gaps that the refresh under test commits at, and by the gap commit it throws after
        final int[] refreshGapCounts = new int[8];
        final int[] throwAtCounts = new int[8];
        int rangeRoundsWithGapOutsideLateDays = 0;
        int rangeRoundsThrowingAfterGapBeforeLateDays = 0;
        int roundsDroppingEveryPartition = 0;
        int roundsBringingBackDroppedDay = 0;
        int roundsJoiningGap = 0;
        final IntList joinedGapStarts = new IntList();
        final int[][] parallelSqlRoundsByFailure = new int[Failure.values().length][2];
        for (int i = 0; i < 2_000; i++) {
            final long s0 = seeds.nextLong();
            final long s1 = seeds.nextLong();
            final Rnd rnd = new Rnd(s0, s1);
            rnd.nextBoolean();
            rnd.nextBoolean();
            final GapInterruptionRound round = GapInterruptionRound.draw(rnd);
            final String message = "-Dfuzz.s0=" + s0 + " -Dfuzz.s1=" + s1 + " " + round;

            boolean hasWrittenDay = false;
            boolean hasDroppedDay = false;
            boolean hasLateDroppedDay = false;
            boolean isEveryWrittenDayDropped = true;
            boolean hasLateDayBeforeThrowGap = false;
            boolean hasLateDayAfterThrowGap = false;
            int firstLateDay = 0;
            int lastLateDay = 0;
            for (int d = 1; d <= round.dayCount; d++) {
                hasWrittenDay |= round.isWritten[d];
                hasDroppedDay |= round.isDropped[d];
                hasLateDroppedDay |= round.isDropped[d] && round.isLate[d];
                isEveryWrittenDayDropped &= !round.isWritten[d] || round.isDropped[d];
                if (round.isLate[d]) {
                    hasLateDayBeforeThrowGap |= d < round.throwGapStart;
                    hasLateDayAfterThrowGap |= d > round.throwGapStart;
                    firstLateDay = firstLateDay == 0 ? d : firstLateDay;
                    lastLateDay = d;
                }
            }
            Assert.assertTrue(message, hasWrittenDay);
            Assert.assertTrue(message, hasDroppedDay);
            Assert.assertTrue(message, hasLateDayBeforeThrowGap);
            Assert.assertTrue(message, hasLateDayAfterThrowGap);
            Assert.assertTrue(message, round.throwAt > 0);
            Assert.assertEquals(message, round.throwGapStart, round.refreshGapStarts.getQuick(round.throwAt - 1));
            final String partialRows = round.viewRows(round.throwGapStart);
            Assert.assertNotEquals(message, round.viewRows(0), partialRows);
            Assert.assertNotEquals(message, round.viewRows(Integer.MAX_VALUE), partialRows);

            isKindOutcomeReached[round.refreshKind.ordinal()][round.outcome.ordinal()] = true;
            isRecoveryReached[round.outcome.ordinal()][round.restart.ordinal()][round.recoveryAction.ordinal()] = true;
            refreshGapCounts[round.refreshGapStarts.size()]++;
            throwAtCounts[round.throwAt]++;
            if (round.isRange()) {
                for (int g = 0, n = round.refreshGapStarts.size(); g < n; g++) {
                    final int gapStart = round.refreshGapStarts.getQuick(g);
                    if (gapStart < firstLateDay || gapStart > lastLateDay) {
                        rangeRoundsWithGapOutsideLateDays++;
                        break;
                    }
                }
                // the RANGE committed at a gap before the late days, which the late commit's refresh does not span
                if (round.throwAt > round.incrementalGapStarts.indexOf(round.throwGapStart, 0, round.incrementalGapStarts.size()) + 1) {
                    rangeRoundsThrowingAfterGapBeforeLateDays++;
                }
            }
            if (isEveryWrittenDayDropped) {
                roundsDroppingEveryPartition++;
            }
            if (hasLateDroppedDay) {
                roundsBringingBackDroppedDay++;
            }
            round.collectGapStarts(round.isRange(), false, joinedGapStarts);
            if (joinedGapStarts.size() > 0) {
                roundsJoiningGap++;
            }
            parallelSqlRoundsByFailure[round.failure.ordinal()][round.isParallelSql ? 1 : 0]++;
        }

        for (RefreshKind refreshKind : RefreshKind.values()) {
            for (Outcome outcome : Outcome.values()) {
                // a user RANGE never invalidates the view, schedules a retry or defers, and only a user RANGE ends with
                // a RANGE error
                final boolean isReachable = refreshKind == RefreshKind.MANUAL_RANGE
                        ? outcome == Outcome.COMPLETED || outcome == Outcome.RANGE_ERROR || outcome == Outcome.SHUTDOWN
                        : outcome != Outcome.RANGE_ERROR;
                Assert.assertEquals(refreshKind + " " + outcome, isReachable, isKindOutcomeReached[refreshKind.ordinal()][outcome.ordinal()]);
            }
        }
        int recoveryCount = 0;
        for (boolean[][] byRestart : isRecoveryReached) {
            for (boolean[] byAction : byRestart) {
                for (boolean isReached : byAction) {
                    recoveryCount += isReached ? 1 : 0;
                }
            }
        }
        // the recoveries of COMPLETED 1, INVALID 3, RETRYING 4, RANGE_ERROR 4, DEFERRED 3 and SHUTDOWN 6, see
        // GapInterruptionRound.drawRecovery()
        Assert.assertEquals(21, recoveryCount);
        for (int gapCommit = 1; gapCommit <= 4; gapCommit++) {
            Assert.assertTrue("refreshes committing at " + gapCommit + " gaps", refreshGapCounts[gapCommit] > 0);
            Assert.assertTrue("throws after gap commit " + gapCommit, throwAtCounts[gapCommit] > 0);
        }
        Assert.assertTrue(rangeRoundsWithGapOutsideLateDays > 0);
        Assert.assertTrue(rangeRoundsThrowingAfterGapBeforeLateDays > 0);
        Assert.assertTrue(roundsDroppingEveryPartition > 0);
        Assert.assertTrue(roundsBringingBackDroppedDay > 0);
        // a gap without view rows, which the refresh joins to the days around it
        Assert.assertTrue(roundsJoiningGap > 0);
        // CANCEL and SHUTDOWN among them, which trip the refresh's circuit breaker on the serial and the parallel path
        for (Failure failure : Failure.values()) {
            Assert.assertTrue(failure + " with serial SQL", parallelSqlRoundsByFailure[failure.ordinal()][0] > 0);
            Assert.assertTrue(failure + " with parallel SQL", parallelSqlRoundsByFailure[failure.ordinal()][1] > 0);
        }
    }

    @Test
    public void testRandomFailureBetweenGapCommitsRecoversUninterruptedRows() throws Exception {
        // Seeded random rounds, questdb.fuzz.matview.rounds of them, of a refresh that a failure interrupts right after
        // one of its gap commits, see GapInterruptionRound: a random layout of written, dropped and late days, refresh
        // kind, gap commit, failure, refresh step, retry budget, parallel SQL and recovery. Each round asserts the rows
        // and states of the round's model after the interruption and after the recovery, and that the view then holds
        // the rows of twin, whose refresh nothing interrupts. -Dfuzz.s0 and -Dfuzz.s1 replay the logged seeds.
        final int rounds = Integer.getInteger("questdb.fuzz.matview.rounds", 1);
        final Rnd rnd = TestUtils.generateRandom(LOG);
        setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_BUSY_RETRY_TIMEOUT, 0);
        assertMemoryLeak(() -> {
            for (int i = 0; i < rounds; i++) {
                final GapInterruptionRound round = GapInterruptionRound.draw(rnd);
                LOG.info().$("gap interruption round [round=").$(i).$(", ").$(round.toString()).I$();
                try {
                    assertGapInterruptionRound(round);
                } catch (Throwable th) {
                    throw new AssertionError("round " + i + ": " + round, th);
                }
            }
        });
    }

    @Test
    public void testRefreshAcrossDroppedGapsCommitsEachGapBeforeLastCommit() throws Exception {
        // The refresh of the late commit of createViewsOverDroppedGaps() commits 2024-01-01 and 2024-01-03, each before
        // the gap after it, which holds view rows, and then 2024-01-05 with its last commit, the one that moves the
        // refresh position. The other tests over createViewsOverDroppedGaps() interrupt the refresh after a gap commit.
        assertMemoryLeak(() -> {
            createViewsOverDroppedGaps(false);
            final long viewTxns = walTxnCount("price_1h");
            Assert.assertEquals(2, runRefreshCountingGapCommits());
            drainWalQueue();
            // the view state event of the cached intervals, the two gap commits and the last commit
            assertWalTxnCount("price_1h", viewTxns + 4);
            assertDroppedGapsViewCaughtUpWithTwin();
        });
    }

    @Test
    public void testRefreshAfterDstGapKeepsPreGapBucketWhoseFirstPartitionIsDropped() throws Exception {
        // The bucket before the gap, [2023-03-25T01:30Z, 2023-03-26T01:00Z), straddles the base partitions of
        // 2023-03-25 and 2023-03-26. The base drops 2023-03-25. A refresh of the bucket after the gap starts at the
        // transition, so it leaves the bucket before the gap as it was, with both its rows.
        assertMemoryLeak(() -> {
            createDstGapView("");
            execute("""
                    INSERT INTO base VALUES
                    ('a', 1, '2023-03-25T12:00:00.000000Z'),
                    ('a', 2, '2023-03-26T00:30:00.000000Z'),
                    ('a', 4, '2023-03-26T12:00:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            execute("ALTER TABLE base DROP PARTITION LIST '2023-03-25'");
            drainWalAndMatViewQueues();
            execute("INSERT INTO base VALUES ('a', 8, '2023-03-26T13:00:00.000000Z')");
            drainWalAndMatViewQueues();
            assertDstGapView("v", """
                    ts\tsym\tc\ts
                    2023-03-25T01:30:00.000000Z\ta\t2\t3
                    2023-03-26T01:00:00.000000Z\ta\t2\t12
                    """);
            assertViewCaughtUp("v");
        });
    }

    @Test
    public void testRefreshIntoDroppedGapAdvancesPositionWithoutRows() throws Exception {
        // A refresh whose whole working interval falls in a TTL-dropped gap recomputes nothing: it
        // leaves the view's rows untouched but still advances the refresh position, so the next
        // refresh does not reprocess the dropped range.
        assertMemoryLeak(() -> {
            createTtlBaseViewWithOldestDropped();

            execute("INSERT INTO base VALUES ('e', 5.0, '2024-01-01T00:20:00.000000Z')");
            drainWalAndMatViewQueues();
            assertViewRows(allFourDays());
            assertViewCaughtUp("price_1h");
            assertViewValid();
        });
    }

    @Test
    public void testRefreshLimitBoundaryInBucketAfterDstGapKeepsFrozenBuckets() throws Exception {
        // REFRESH LIMIT 11 HOURS with the base's newest row and the clock at 2023-03-26T13:00Z puts the boundary at
        // 02:00Z, inside the bucket after the gap. The refresh starts that bucket at the transition: the bucket before
        // the gap stays frozen, without the late row at 00:50Z, and a row the user backfilled below the boundary
        // survives.
        assertMemoryLeak(() -> {
            createDstGapView("");
            execute("""
                    INSERT INTO base VALUES
                    ('a', 1, '2023-03-25T12:00:00.000000Z'),
                    ('a', 2, '2023-03-26T00:45:00.000000Z'),
                    ('a', 4, '2023-03-26T12:00:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            currentMicros = parseFloorPartialTimestamp("2023-03-26T13:00:00.000000Z");
            execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 11 HOURS");
            drainWalAndMatViewQueues();
            execute("INSERT INTO v VALUES ('2023-03-24T01:30:00.000000Z', 'a', 7, 70)");
            drainWalAndMatViewQueues();
            assertDstGapView("v", """
                    ts\tsym\tc\ts
                    2023-03-24T01:30:00.000000Z\ta\t7\t70
                    2023-03-25T01:30:00.000000Z\ta\t2\t3
                    2023-03-26T01:00:00.000000Z\ta\t1\t4
                    """);

            execute("""
                    INSERT INTO base VALUES
                    ('a', 8, '2023-03-26T00:50:00.000000Z'),
                    ('a', 16, '2023-03-26T13:00:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            assertDstGapView("v", """
                    ts\tsym\tc\ts
                    2023-03-24T01:30:00.000000Z\ta\t7\t70
                    2023-03-25T01:30:00.000000Z\ta\t2\t3
                    2023-03-26T01:00:00.000000Z\ta\t2\t20
                    """);
            assertViewCaughtUp("v");
        });
    }

    @Test
    public void testRefreshLimitMarginKeepsOldestStraddlingBucket() throws Exception {
        // SAMPLE BY 1d WITH OFFSET '18:00' over PARTITION BY DAY: each bucket straddles two day
        // partitions. TTL 3 DAYS drops 2024-01-01, which leaves the bucket [01-01T18:00, 01-02T18:00)
        // with only its 2024-01-02 rows in the base. A late row lands in that bucket.
        assertMemoryLeak(() -> {
            // A REFRESH LIMIT one bucket shorter than the TTL keeps incremental refreshes out of the
            // bucket, so it keeps the first price of its dropped 2024-01-01 row.
            assertStraddlingBucket("limit_2d", "2 DAYS", "118.0");
            // A REFRESH LIMIT shorter than the TTL by less than one bucket has its boundary inside the
            // bucket. The refresh recomputes the whole bucket from the rows the base still holds.
            assertStraddlingBucket("limit_60h", "60 HOURS", "200.0");
        });
    }

    @Test
    public void testRefreshLimitViewKeepsGapCommitsForBackfill() throws Exception {
        // A view with REFRESH LIMIT keeps a commit for every gap: a user backfill into its frozen zone can commit after
        // the refresh checked the gaps, where the check cannot see it. Here a backfill into 2024-01-02, a gap of the
        // base that never held rows, commits once a user RANGE across the gap has committed its first batch, a day's
        // bucket. The RANGE's later commits, which apply after the backfill, leave it alone. A RANGE that joined the
        // days around the gap would replace it, from the end of its first batch on, with the base's rows there: none.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_INSERT_AS_SELECT_BATCH_SIZE, 1);
        setProperty(PropertyKey.CAIRO_MAT_VIEW_ROWS_PER_QUERY_ESTIMATE, 1);
        assertMemoryLeak(() -> {
            currentMicros = parseFloorPartialTimestamp("2024-01-06T00:00:00.000000Z");
            createBase("DAY", null);
            createView("1h", "DAY");
            execute("""
                    INSERT INTO base VALUES
                    ('a', 1.0, '2024-01-01T00:10:00.000000Z'),
                    ('c', 3.0, '2024-01-03T00:10:00.000000Z'),
                    ('e', 5.0, '2024-01-05T00:10:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 2 DAYS");
            drainWalAndMatViewQueues();

            final long viewTxns = walTxnCount("price_1h");
            execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-01-01T00:00:00.000000Z' TO '2024-01-06T00:00:00.000000Z'");
            final AtomicBoolean isBackfilled = new AtomicBoolean();
            try (MatViewRefreshJob job = new MatViewRefreshJob(0, engine, 0)) {
                job.setOnBatchCommittedForTesting(() -> {
                    if (isBackfilled.compareAndSet(false, true)) {
                        try {
                            execute("INSERT INTO price_1h VALUES ('2024-01-02T05:00:00.000000Z', 'y', 7.0)");
                        } catch (SqlException e) {
                            throw new RuntimeException(e);
                        }
                    }
                });
                drainMatViewQueue(job);
            }
            Assert.assertTrue(isBackfilled.get());
            // the backfill and a commit for each of the base's three days
            assertWalTxnCount("price_1h", viewTxns + 4);
            drainWalAndMatViewQueues();
            assertViewRows("""
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T05:00:00.000000Z\ty\t7.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-05T00:00:00.000000Z\te\t5.0
                    """);
            assertViewValid();
        });
    }

    @Test
    public void testReplaceCommitInOldestPartitionIsFollowed() throws Exception {
        // Inside the base's partitions the view follows the base. A replace-range commit in the
        // oldest existing partition, next to the TTL-dropped 2024-01-01, replaces b with e there, and
        // the view drops b and shows e.
        assertMemoryLeak(() -> {
            createTtlBaseViewWithOldestDropped();

            try (WalWriter walWriter = engine.getWalWriter(engine.verifyTableName("base"))) {
                final TableWriter.Row row = walWriter.newRow(ts("2024-01-02T00:20:00"));
                row.putSym(0, "e");
                row.putDouble(1, 22.0);
                row.append();
                walWriter.commitWithParams(ts("2024-01-02T00:00:00"), ts("2024-01-02T01:00:00"), WAL_DEDUP_MODE_REPLACE_RANGE);
            }
            drainWalAndMatViewQueues();
            assertViewRows("""
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\te\t22.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """);
            assertViewValid();
        });
    }

    @Test
    public void testResumeCatchesUpInBucketAfterDstGap() throws Exception {
        // RESUME catches up on a row that landed in the bucket after the gap while the view was invalid.
        assertMemoryLeak(() -> {
            createDstGapView("");
            insertDstGapRows();
            drainWalAndMatViewQueues();
            engine.getMatViewStateStore().enqueueInvalidate(engine.verifyTableName("v"), "test invalidation");
            drainWalAndMatViewQueues();
            assertQuery("SELECT view_status, invalidation_reason FROM materialized_views() WHERE view_name = 'v'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("view_status\tinvalidation_reason\ninvalid\ttest invalidation\n");
            execute("INSERT INTO base VALUES ('a', 100, '2023-03-26T13:00:00.000000Z')");
            drainWalAndMatViewQueues();

            execute("REFRESH MATERIALIZED VIEW v RESUME");
            drainWalAndMatViewQueues();
            assertDstGapView("v", DST_GAP_VIEW_ROWS);
            assertViewCaughtUp("v");
        });
    }

    @Test
    public void testRetriableFailureAfterGapCommitOfManualRefreshRecoversOnRerun() throws Exception {
        // A busy table right after the first gap commit of a REFRESH ... INCREMENTAL of a MANUAL view leaves the view
        // retrying, with the rows of that commit and its refresh position before the refresh. With no retry backoff, the
        // statement run again refreshes the view.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_BUSY_RETRY_TIMEOUT, 0);
        assertMemoryLeak(() -> {
            createViewsOverDroppedGaps(true);
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            Assert.assertEquals(1, runRefreshInterruptedAfterGapCommit(1, Failure.RETRIABLE));
            drainWalQueue();
            assertViewRows(DROPPED_GAPS_VIEW_ROWS_AFTER_FIRST_GAP_COMMIT);
            assertViewState("retrying", "", "", 2, 3);
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainWalAndMatViewQueues();
            assertDroppedGapsViewCaughtUpWithTwin();
        });
    }

    @Test
    public void testRetriableFailureAfterGapCommitRecoversOnRestartWithViewWalApplied() throws Exception {
        // A busy table right after the first gap commit leaves the view retrying, with the rows of that commit and its
        // refresh position before the refresh. A restart reads the position and the cached intervals of the late commit
        // from the view's state, and refreshes the IMMEDIATE view from there.
        assertMemoryLeak(() -> assertRetriableFailureAfterGapCommitRecoversOnRestart(true));
    }

    @Test
    public void testRetriableFailureAfterGapCommitRecoversOnRestartWithoutViewWalApplied() throws Exception {
        // As testRetriableFailureAfterGapCommitRecoversOnRestartWithViewWalApplied(), with the restart before the view's
        // WAL applies the refresh's transactions, from which the restart reads the view's state.
        assertMemoryLeak(() -> assertRetriableFailureAfterGapCommitRecoversOnRestart(false));
    }

    @Test
    public void testRetriableFailureAfterGapCommitRecoversOnTimerRedrive() throws Exception {
        // A busy table right after the first gap commit leaves the view retrying, with the rows of that commit and its
        // refresh position before the refresh. With no retry backoff, the timer job re-drives the refresh at once.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_REFRESH_BUSY_RETRY_TIMEOUT, 0);
        assertMemoryLeak(() -> {
            createViewsOverDroppedGaps(false);
            Assert.assertEquals(1, runRefreshInterruptedAfterGapCommit(1, Failure.RETRIABLE));
            drainWalQueue();
            assertViewRows(DROPPED_GAPS_VIEW_ROWS_AFTER_FIRST_GAP_COMMIT);
            assertViewState("retrying", "", "", 2, 3);
            drainMatViewTimerQueue(new MatViewTimerJob(engine));
            drainWalAndMatViewQueues();
            assertDroppedGapsViewCaughtUpWithTwin();
        });
    }

    @Test
    public void testShutdownAfterGapCommitKeepsViewValidUntilRestart() throws Exception {
        setProperty(PropertyKey.CAIRO_MAT_VIEW_PARALLEL_SQL_ENABLED, "true");
        assertMemoryLeak(this::assertShutdownAfterGapCommitKeepsViewValidUntilRestart);
    }

    @Test
    public void testShutdownAfterGapCommitKeepsViewValidUntilRestartWithSerialSql() throws Exception {
        setProperty(PropertyKey.CAIRO_MAT_VIEW_PARALLEL_SQL_ENABLED, "false");
        assertMemoryLeak(this::assertShutdownAfterGapCommitKeepsViewValidUntilRestart);
    }

    @Test
    public void testSplitPartitionCountsAsOnePartition() throws Exception {
        // An out-of-order write into the middle of the newest partition splits it into two parts that
        // share one logical partition. The clip treats them as one partition range: refreshes into and
        // across the split follow the base, also across the never-populated 2024-01-02 next to it.
        // Merge-append folds a backdated write into the partition instead of splitting it, so the test
        // turns it off to get the split.
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 4 << 10);
        setProperty(PropertyKey.CAIRO_O3_LAST_PARTITION_MAX_SPLITS, 2);
        assertMemoryLeak(() -> {
            createBase("DAY", null);
            createView("1h", "DAY");
            execute("INSERT INTO base VALUES ('a', 1.0, '2024-01-01T00:10:00.000000Z')");
            execute("INSERT INTO base SELECT 'b', x, timestamp_sequence('2024-01-03', 60_000_000L) FROM long_sequence(1_320)");
            drainWalAndMatViewQueues();

            // The out-of-order write splits 2024-01-03 at 20:01.
            execute("INSERT INTO base SELECT 'c', x, timestamp_sequence('2024-01-03T20:01', 1_000_000L) FROM long_sequence(200)");
            drainWalAndMatViewQueues();
            assertQuery("SELECT count() FROM table_partitions('base') WHERE name LIKE '2024-01-03%'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n2\n");
            assertSqlEquals(
                    "price_1h ORDER BY ts, sym",
                    "(SELECT ts, sym, last(price) AS price FROM base SAMPLE BY 1h) ORDER BY ts, sym"
            );

            // One commit across the gap, into both parts of the split.
            execute("""
                    INSERT INTO base VALUES
                    ('a', 11.0, '2024-01-01T00:20:00.000000Z'),
                    ('b', 22.0, '2024-01-03T05:30:00.000000Z'),
                    ('c', 33.0, '2024-01-03T23:30:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            assertSqlEquals(
                    "price_1h ORDER BY ts, sym",
                    "(SELECT ts, sym, last(price) AS price FROM base SAMPLE BY 1h) ORDER BY ts, sym"
            );
            assertViewCaughtUp("price_1h");
            assertViewValid();
        });
    }

    @Test
    public void testStaleReferenceAfterGapCommitRedoesRefreshInCall() throws Exception {
        // A stale table reference right after the first gap commit makes the refresh compile its SQL again and walk its
        // intervals again in the call. The redo commits at both gaps again, its first commit replaces the buckets of the
        // failed walk's, and the refresh ends with the rows of an uninterrupted one.
        assertMemoryLeak(() -> {
            createViewsOverDroppedGaps(false);
            final long viewTxns = walTxnCount("price_1h");
            // the failed walk's gap commit, then the redo's two
            Assert.assertEquals(3, runRefreshInterruptedAfterGapCommit(1, Failure.STALE_REFERENCE));
            drainWalQueue();
            // the view state event of the cached intervals, the failed walk's gap commit, the redo's two gap commits and
            // its last commit
            assertWalTxnCount("price_1h", viewTxns + 5);
            assertDroppedGapsViewCaughtUpWithTwin();
        });
    }

    @Test
    public void testStaleReferenceAfterGapCommitWithoutRetriesDefersRefresh() throws Exception {
        // With no recompile retries, a stale table reference right after the first gap commit of an incremental refresh
        // queues the refresh again and ends the job's pass. The view stays valid, with the rows of that commit and its
        // refresh position before the refresh. The job's next pass runs the queued refresh, which commits at both gaps.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_MAX_REFRESH_RETRIES, 0);
        assertMemoryLeak(() -> {
            createViewsOverDroppedGaps(false);
            final long viewTxns = walTxnCount("price_1h");
            final AtomicInteger seamCalls = new AtomicInteger();
            try (MatViewRefreshJob job = new MatViewRefreshJob(0, engine, 0)) {
                job.setOnBatchCommittedForTesting(() -> {
                    if (seamCalls.incrementAndGet() == 1) {
                        throw TableReferenceOutOfDateException.of("base");
                    }
                });
                drainMatViewQueue(job);
                Assert.assertEquals(1, seamCalls.get());
                drainWalQueue();
                // the view state event of the cached intervals and the gap commit: the deferral writes no view state
                assertWalTxnCount("price_1h", viewTxns + 2);
                assertViewRows(DROPPED_GAPS_VIEW_ROWS_AFTER_FIRST_GAP_COMMIT);
                assertViewState("valid", "", "", 2, 3);
                drainMatViewQueue(job);
                Assert.assertEquals(3, seamCalls.get());
            }
            drainWalQueue();
            assertDroppedGapsViewCaughtUpWithTwin();
        });
    }

    @Test
    public void testStreamingRowsAcrossDstGapKeepViewValid() throws Exception {
        // One row per transaction every 10 minutes from 00:00Z to 02:00Z, across the transition at 01:00Z: every
        // incremental refresh keeps the view valid. The six rows before the transition count in the bucket before the
        // gap, the seven from it on in the bucket inside it.
        assertMemoryLeak(() -> {
            createDstGapView("");
            for (int i = 0; i < 13; i++) {
                execute(String.format("INSERT INTO base VALUES ('a', %d, '2023-03-26T%02d:%02d:00.000000Z')", i + 1, i / 6, 10 * (i % 6)));
                drainWalAndMatViewQueues();
                assertDstGapViewValid("v");
            }
            assertDstGapView("v", """
                    ts\tsym\tc\ts
                    2023-03-25T01:30:00.000000Z\ta\t6\t21
                    2023-03-26T01:00:00.000000Z\ta\t7\t70
                    """);
            assertViewCaughtUp("v");
        });
    }

    @Test
    public void testSuspendedViewWalWithoutRowsInGapsCostsNoGapCommits() throws Exception {
        // Performance property. An IMMEDIATE view whose WAL apply is suspended keeps refreshing into its WAL. A row
        // added to 2024-01-05 leaves a refresh commit there that the view has not applied, and an out-of-order commit
        // across all the base's days then refreshes incrementally in as many view WAL transactions as the same refresh
        // of the view while its WAL applied everything.
        assertMemoryLeak(() -> {
            currentMicros = parseFloorPartialTimestamp("2024-01-06T00:00:00.000000Z");
            createBase("DAY", null);
            createView("1h", "DAY");
            execute(GAPPY_BASE_ROWS);
            drainWalAndMatViewQueues();
            final String o3Rows = """
                    INSERT INTO base VALUES
                    ('a', 10.0, '2024-01-01T00:20:00.000000Z'),
                    ('c', 30.0, '2024-01-03T00:20:00.000000Z'),
                    ('e', 50.0, '2024-01-05T00:20:00.000000Z')
                    """;
            long viewTxns = walTxnCount("price_1h");
            execute(o3Rows);
            drainWalAndMatViewQueues();
            final long appliedViewRefreshTxns = walTxnCount("price_1h") - viewTxns;

            final long appliedSeqTxn = appliedViewSeqTxn();
            assertWalTxnCount("price_1h", appliedSeqTxn);
            execute("ALTER MATERIALIZED VIEW price_1h SUSPEND WAL");
            execute("INSERT INTO base VALUES ('e', 51.0, '2024-01-05T00:30:00.000000Z')");
            drainWalAndMatViewQueues();
            assertViewWalAppliedUpTo(appliedSeqTxn);

            viewTxns = walTxnCount("price_1h");
            execute(o3Rows.replace(":20:", ":40:").replace("0.0,", "1.0,"));
            drainWalAndMatViewQueues();
            assertWalTxnCount("price_1h", viewTxns + appliedViewRefreshTxns);
            assertViewWalAppliedUpTo(appliedSeqTxn);

            execute("ALTER MATERIALIZED VIEW price_1h RESUME WAL");
            drainWalAndMatViewQueues();
            assertViewRows("""
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t11.0
                    2024-01-03T00:00:00.000000Z\tc\t31.0
                    2024-01-05T00:00:00.000000Z\te\t51.0
                    """);
            assertViewValid();
        });
    }

    @Test
    public void testUnappliedViewRowAtEndOfGapKeepsItsCommit() throws Exception {
        // An unapplied view row at the last instant before the bucket that holds the first row after the gap
        // 2024-01-04, the last instant a replace range across the gap would reach further than the split, keeps the
        // commit of that gap: the row survives the RANGE. The gap 2024-01-02 joins the days around it.
        assertMemoryLeak(() -> {
            final long appliedSeqTxn = createBaseWithGapsAndRefreshedManualView();
            final long rowTs = ts("2024-01-05T00:00:00") - 1;
            try (WalWriter walWriter = engine.getWalWriter(engine.verifyTableName("price_1h"))) {
                final TableWriter.Row row = walWriter.newRow(rowTs);
                row.putSym(1, "y");
                row.putDouble(2, 9.0);
                row.append();
                walWriter.commitWithParams(rowTs, rowTs + 1, WAL_DEDUP_MODE_REPLACE_RANGE);
            }
            assertViewWalAppliedUpTo(appliedSeqTxn);
            final long viewTxns = walTxnCount("price_1h");
            execute(RANGE_ACROSS_GAPS);
            drainMatViewQueue(engine);
            assertWalTxnCount("price_1h", viewTxns + 2);
            drainWalQueue();
            assertQuery("SELECT ts = " + rowTs + "::" + tsType() + " AS at_end, sym, price FROM price_1h WHERE sym = 'y'")
                    .noLeakCheck()
                    .returns("""
                            at_end\tsym\tprice
                            true\ty\t9.0
                            """);
            assertViewValid();
        });
    }

    @Test
    public void testUnappliedViewRowsKeepOnlyTheirGapCommits() throws Exception {
        // A view transaction that the WAL apply has not reached writes a row into 2024-01-02, a gap of the base that
        // never held rows, as an earlier refresh's commit can while the apply lags behind: it replaces the row's
        // bucket, as a refresh commit does. A user RANGE that runs before the apply cannot see the row in the view's
        // applied data, but reads its timestamp from the transaction's WAL event, so it keeps the commit of that gap,
        // and the row survives the RANGE's commits, which apply after it. The gap 2024-01-04, where no transaction
        // writes rows, joins the days around it, as it does once the row is applied.
        assertMemoryLeak(() -> {
            final long appliedSeqTxn = createBaseWithGapsAndRefreshedManualView();
            try (WalWriter walWriter = engine.getWalWriter(engine.verifyTableName("price_1h"))) {
                final TableWriter.Row row = walWriter.newRow(ts("2024-01-02T00:00:00"));
                row.putSym(1, "z");
                row.putDouble(2, 9.0);
                row.append();
                walWriter.commitWithParams(ts("2024-01-02T00:00:00"), ts("2024-01-02T01:00:00"), WAL_DEDUP_MODE_REPLACE_RANGE);
            }
            assertViewWalAppliedUpTo(appliedSeqTxn);
            long viewTxns = walTxnCount("price_1h");
            execute(RANGE_ACROSS_GAPS);
            drainMatViewQueue(engine);
            // 2024-01-02 keeps its commit, 2024-01-04 joins the days around it
            assertWalTxnCount("price_1h", viewTxns + 2);
            drainWalQueue();
            final String expectedRows = """
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tz\t9.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-05T00:00:00.000000Z\te\t5.0
                    """;
            assertViewRows(expectedRows);

            viewTxns = walTxnCount("price_1h");
            execute(RANGE_ACROSS_GAPS);
            drainWalAndMatViewQueues();
            assertWalTxnCount("price_1h", viewTxns + 2);
            assertViewRows(expectedRows);
            assertViewValid();
        });
    }

    @Test
    public void testUnappliedViewTxnOfUnknownTypeKeepsGapCommits() throws Exception {
        // An unapplied view transaction of a type that a downstream distribution defines may write rows this code
        // cannot read, so a user RANGE keeps a commit for every gap.
        assertMemoryLeak(() -> {
            final long appliedSeqTxn = createBaseWithGapsAndRefreshedManualView();
            try (WalWriter walWriter = engine.getWalWriter(engine.verifyTableName("price_1h"))) {
                walWriter.appendCustomEvent(DOWNSTREAM_TXN_TYPE, mem -> mem.putLong(1));
            }
            assertViewWalAppliedUpTo(appliedSeqTxn);
            final long viewTxns = walTxnCount("price_1h");
            execute(RANGE_ACROSS_GAPS);
            drainMatViewQueue(engine);
            // a commit for each of the base's three days
            assertWalTxnCount("price_1h", viewTxns + 3);
        });
    }

    @Test
    public void testUnappliedViewTxnsWithoutRowsInGapsCostNoGapCommits() throws Exception {
        // Performance property. The view's WAL lags behind with transactions that write no row into the base's gaps
        // 2024-01-02 and 2024-01-04: the view state event that records the range of a base UPDATE of 2024-01-05, the
        // transactions of the refresh of that range, a replace range commit over 2024-01-02 without rows, and a SET
        // TTL. A user RANGE across all days writes one view WAL transaction, as it does once the WAL applies. A RANGE
        // that runs before the WAL applies that RANGE's commit, whose rows span both gaps, keeps a commit for each
        // day.
        assertMemoryLeak(() -> {
            final long appliedSeqTxn = createBaseWithGapsAndRefreshedManualView();
            execute("UPDATE base SET price = 50.0 WHERE sym = 'e'");
            // applies the base's UPDATE, and nothing of the view's
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainMatViewQueue(engine);
            try (WalWriter walWriter = engine.getWalWriter(engine.verifyTableName("price_1h"))) {
                walWriter.commitWithParams(ts("2024-01-02T00:00:00"), ts("2024-01-03T00:00:00"), WAL_DEDUP_MODE_REPLACE_RANGE);
            }
            execute("ALTER MATERIALIZED VIEW price_1h SET TTL 30 DAYS");
            assertViewWalAppliedUpTo(appliedSeqTxn);

            long viewTxns = walTxnCount("price_1h");
            execute(RANGE_ACROSS_GAPS);
            drainMatViewQueue(engine);
            assertWalTxnCount("price_1h", viewTxns + 1);

            viewTxns = walTxnCount("price_1h");
            execute(RANGE_ACROSS_GAPS);
            drainMatViewQueue(engine);
            assertWalTxnCount("price_1h", viewTxns + 3);

            drainWalQueue();
            assertWalTxnCount("price_1h", appliedViewSeqTxn());
            viewTxns = walTxnCount("price_1h");
            execute(RANGE_ACROSS_GAPS);
            drainWalAndMatViewQueues();
            assertWalTxnCount("price_1h", viewTxns + 1);
            assertViewRows("""
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-05T00:00:00.000000Z\te\t50.0
                    """);
            assertViewValid();
        });
    }

    @Test
    public void testGapCheckOpensOnlyTimestampColumnOnWideView() throws Exception {
        // Performance property (B5): mergeGapsWithoutViewRows() restricts the view reader's active columns to
        // the designated timestamp column, so checking empty gaps on a wide cold view opens only ts.d files
        // and never opens fixed- or variable-size value columns.
        final AtomicBoolean isCounting = new AtomicBoolean();
        final AtomicInteger viewTsOpens = new AtomicInteger();
        final AtomicInteger viewOtherColOpens = new AtomicInteger();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (isCounting.get() && Utf8s.containsAscii(name, "wide_v~") && !Utf8s.containsAscii(name, "wal")) {
                    if (Utf8s.endsWithAscii(name, "ts.d")) {
                        viewTsOpens.incrementAndGet();
                    } else if (Utf8s.endsWithAscii(name, ".d") || Utf8s.endsWithAscii(name, ".i")) {
                        viewOtherColOpens.incrementAndGet();
                    }
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE wide_base ("
                    + "sym SYMBOL, v0 DOUBLE, v1 DOUBLE, v2 DOUBLE, v3 DOUBLE, v4 DOUBLE, "
                    + "s0 VARCHAR, s1 VARCHAR, s2 VARCHAR, s3 VARCHAR, ts " + timestampType.getTypeName()
                    + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO wide_base VALUES "
                    + "('a', 1, 2, 3, 4, 5, 'x0', 'x1', 'x2', 'x3', '2024-01-01T00:10:00'), "
                    + "('b', 1, 2, 3, 4, 5, 'y0', 'y1', 'y2', 'y3', '2024-01-03T00:10:00'), "
                    + "('c', 1, 2, 3, 4, 5, 'z0', 'z1', 'z2', 'z3', '2024-01-05T00:10:00')");
            execute("CREATE MATERIALIZED VIEW wide_v REFRESH MANUAL AS ("
                    + "SELECT ts, sym, last(v0) v0, last(v1) v1, last(v2) v2, last(v3) v3, last(v4) v4, "
                    + "last(s0) s0, last(s1) s1, last(s2) s2, last(s3) s3 FROM wide_base SAMPLE BY 1h"
                    + ") PARTITION BY DAY");
            drainWalAndMatViewQueues();
            engine.releaseInactive();

            final long viewTxns = walTxnCount("wide_v");
            isCounting.set(true);
            try {
                execute("REFRESH MATERIALIZED VIEW wide_v RANGE FROM '2024-01-01T00:00:00' TO '2024-01-06T00:00:00'");
                drainMatViewQueue(engine);
            } finally {
                isCounting.set(false);
            }
            assertWalTxnCount("wide_v", viewTxns + 1);
            Assert.assertTrue("expected ts.d opens during gap check", viewTsOpens.get() > 0);
            Assert.assertEquals("expected zero non-ts column opens during gap check", 0, viewOtherColOpens.get());
            drainWalQueue();
            assertQuery("SELECT ts, sym, v0, s0 FROM wide_v ORDER BY ts").timestamp("ts").noLeakCheck().expectSize().returns(replaceTs("""
                    ts\tsym\tv0\ts0
                    2024-01-01T00:00:00.000000Z\ta\t1.0\tx0
                    2024-01-03T00:00:00.000000Z\tb\t1.0\ty0
                    2024-01-05T00:00:00.000000Z\tc\t1.0\tz0
                    """));
        });
    }

    @Test
    public void testNarrowGapEmptyCheckRangeShortCircuitsWithoutOpeningView() throws Exception {
        // Performance property (B6): when SAMPLE BY bucket (1d) is wider than base PARTITION BY (HOUR),
        // intra-day base gaps have checkHi < gapLo. mergeGapsWithoutViewRows() must merge them immediately
        // without opening the view reader, column files, or unapplied WAL _event files, and must merge them
        // even when the view partition is Parquet or has unapplied WAL so the refresh runs a single scan.
        final AtomicBoolean isCounting = new AtomicBoolean();
        final AtomicInteger viewColOpens = new AtomicInteger();
        final AtomicInteger viewWalEventOpens = new AtomicInteger();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (isCounting.get() && Utf8s.containsAscii(name, "coarse_v~")) {
                    if (Utf8s.endsWithAscii(name, EVENT_FILE_NAME)) {
                        viewWalEventOpens.incrementAndGet();
                    } else if (!Utf8s.containsAscii(name, "wal") && (Utf8s.endsWithAscii(name, ".d") || Utf8s.endsWithAscii(name, ".i"))) {
                        viewColOpens.incrementAndGet();
                    }
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE hourly_base (sym SYMBOL, price DOUBLE, ts " + timestampType.getTypeName() + ") TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("INSERT INTO hourly_base VALUES "
                    + "('a', 1.0, '2024-01-01T01:10:00'), "
                    + "('a', 3.0, '2024-01-01T03:10:00'), "
                    + "('a', 5.0, '2024-01-01T05:10:00')");
            execute("CREATE MATERIALIZED VIEW coarse_v REFRESH MANUAL AS ("
                    + "SELECT ts, sym, sum(price) price FROM hourly_base SAMPLE BY 1d"
                    + ") PARTITION BY MONTH");
            drainWalAndMatViewQueues();

            final String cursorExeRegex = "QueryProgress exe \\[.*SELECT ts, sym, sum\\(price\\) price FROM hourly_base SAMPLE BY 1d";
            final LogCapture logCapture = new LogCapture();
            logCapture.start();
            try {
                // 1. Cold native view partition: 0 column opens, 0 WAL event opens, 1 cursor scan, 1 WAL txn.
                engine.releaseInactive();
                long viewTxns = walTxnCount("coarse_v");
                logCapture.drain();
                final int before1 = logCapture.countLoggedRE(cursorExeRegex);
                isCounting.set(true);
                try {
                    execute("REFRESH MATERIALIZED VIEW coarse_v RANGE FROM '2024-01-01T00:00:00' TO '2024-01-02T00:00:00'");
                    drainMatViewQueue(engine);
                } finally {
                    isCounting.set(false);
                }
                logCapture.drain();
                assertWalTxnCount("coarse_v", viewTxns + 1);
                Assert.assertEquals(before1 + 1, logCapture.countLoggedRE(cursorExeRegex));
                Assert.assertEquals(0, viewColOpens.get());
                Assert.assertEquals(0, viewWalEventOpens.get());

                // 2. With unapplied view WAL still queued: still short-circuits before opening reader or _event.
                viewTxns = walTxnCount("coarse_v");
                final int before2 = logCapture.countLoggedRE(cursorExeRegex);
                isCounting.set(true);
                try {
                    execute("REFRESH MATERIALIZED VIEW coarse_v RANGE FROM '2024-01-01T00:00:00' TO '2024-01-02T00:00:00'");
                    drainMatViewQueue(engine);
                } finally {
                    isCounting.set(false);
                }
                logCapture.drain();
                assertWalTxnCount("coarse_v", viewTxns + 1);
                Assert.assertEquals(before2 + 1, logCapture.countLoggedRE(cursorExeRegex));
                Assert.assertEquals(0, viewColOpens.get());
                Assert.assertEquals(0, viewWalEventOpens.get());
                drainWalQueue();

                // 3. Parquet view partition: still merges empty check ranges so refresh runs 1 cursor scan & 1 WAL txn.
                try (TableWriter writer = getWriter("coarse_v")) {
                    Assert.assertTrue(writer.convertPartitionNativeToParquet(ts("2024-01-01T00:00:00"), null, 0.01));
                }
                engine.releaseInactive();
                viewTxns = walTxnCount("coarse_v");
                logCapture.drain();
                final int before3 = logCapture.countLoggedRE(cursorExeRegex);
                isCounting.set(true);
                try {
                    execute("REFRESH MATERIALIZED VIEW coarse_v RANGE FROM '2024-01-01T00:00:00' TO '2024-01-02T00:00:00'");
                    drainMatViewQueue(engine);
                } finally {
                    isCounting.set(false);
                }
                logCapture.drain();
                assertWalTxnCount("coarse_v", viewTxns + 1);
                Assert.assertEquals(before3 + 1, logCapture.countLoggedRE(cursorExeRegex));
                Assert.assertEquals(0, viewColOpens.get());
                Assert.assertEquals(0, viewWalEventOpens.get());
                drainWalQueue();
            } finally {
                logCapture.stop();
            }

            assertQuery("SELECT ts, sym, price FROM coarse_v ORDER BY ts").timestamp("ts").noLeakCheck().expectSize().returns(replaceTs("""
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t9.0
                    """));
        });
    }

    @Test
    public void testUnreadableUnappliedViewTxnKeepsGapCommits() throws Exception {
        // The WAL event of an unapplied view transaction cannot be read, so a user RANGE keeps a commit for every gap,
        // and the view holds what its SQL computes once its WAL applies.
        final AtomicBoolean isEventReadFailing = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (isEventReadFailing.get() && Utf8s.containsAscii(name, "price_1h") && Utf8s.endsWithAscii(name, EVENT_FILE_NAME)) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            final long appliedSeqTxn = createBaseWithGapsAndRefreshedManualView();
            execute("INSERT INTO base VALUES ('e', 50.0, '2024-01-05T00:20:00.000000Z')");
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainMatViewQueue(engine);
            assertViewWalAppliedUpTo(appliedSeqTxn);

            final long viewTxns = walTxnCount("price_1h");
            isEventReadFailing.set(true);
            try {
                execute(RANGE_ACROSS_GAPS);
                drainMatViewQueue(engine);
            } finally {
                isEventReadFailing.set(false);
            }
            assertWalTxnCount("price_1h", viewTxns + 3);
            drainWalQueue();
            assertViewRows("""
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    2024-01-05T00:00:00.000000Z\te\t50.0
                    """);
            assertViewValid();
        });
    }

    @Test
    public void testUserCancelAfterGapCommitInvalidatesViewUntilResume() throws Exception {
        setProperty(PropertyKey.CAIRO_MAT_VIEW_PARALLEL_SQL_ENABLED, "true");
        assertMemoryLeak(this::assertUserCancelAfterGapCommitInvalidatesViewUntilResume);
    }

    @Test
    public void testUserCancelAfterGapCommitInvalidatesViewUntilResumeWithSerialSql() throws Exception {
        setProperty(PropertyKey.CAIRO_MAT_VIEW_PARALLEL_SQL_ENABLED, "false");
        assertMemoryLeak(this::assertUserCancelAfterGapCommitInvalidatesViewUntilResume);
    }

    @Test
    public void testUserRangeAcrossDroppedInteriorPartitionKeepsRows() throws Exception {
        setProperty(PropertyKey.CAIRO_MAT_VIEW_ROWS_PER_QUERY_ESTIMATE, 1);
        assertMemoryLeak(this::assertUserRangeAcrossDroppedInteriorPartitionKeepsRows);
    }

    @Test
    public void testUserRangeAcrossDroppedInteriorPartitionKeepsRowsWithLargeStep() throws Exception {
        setProperty(PropertyKey.CAIRO_MAT_VIEW_ROWS_PER_QUERY_ESTIMATE, 1_000_000);
        assertMemoryLeak(this::assertUserRangeAcrossDroppedInteriorPartitionKeepsRows);
    }

    @Test
    public void testUserRangeAcrossTtlDroppedRangeKeepsRows() throws Exception {
        // A user RANGE recomputes only where the base still holds rows. TTL has dropped 2024-01-01,
        // and a replace-range commit has emptied, and so removed, 2024-01-03, which lies between the
        // base's minimum and maximum timestamps. The view's own 2024-01-04 partition is dropped first,
        // so that the RANGE has work to do: it restores 2024-01-04 and keeps 2024-01-01 and 2024-01-03.
        assertMemoryLeak(() -> {
            // A fixed clock past the base's newest row keeps the view's refresh timestamps, and so its
            // status, deterministic.
            currentMicros = parseFloorPartialTimestamp("2024-01-05T00:00:00.000000Z");
            createTtlBaseViewWithOldestDropped();
            try (WalWriter walWriter = engine.getWalWriter(engine.verifyTableName("base"))) {
                walWriter.commitWithParams(ts("2024-01-03T00:00:00"), ts("2024-01-04T00:00:00"), WAL_DEDUP_MODE_REPLACE_RANGE);
            }
            drainWalAndMatViewQueues();
            execute("ALTER MATERIALIZED VIEW price_1h DROP PARTITION LIST '2024-01-04'");
            drainWalAndMatViewQueues();
            assertViewRows("""
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-03T00:00:00.000000Z\tc\t3.0
                    """);

            execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2023-12-31T00:00:00.000000Z' TO '2024-01-05T00:00:00.000000Z'");
            drainWalAndMatViewQueues();
            assertViewRows(allFourDays());
            assertViewValid();

            // FULL skips the clip: it rebuilds the view from the rows the base holds and drops the
            // history the base no longer has.
            execute("REFRESH MATERIALIZED VIEW price_1h FULL");
            drainWalAndMatViewQueues();
            assertViewRows("""
                    ts\tsym\tprice
                    2024-01-02T00:00:00.000000Z\tb\t2.0
                    2024-01-04T00:00:00.000000Z\td\t4.0
                    """);
            assertViewValid();
        });
    }

    @Test
    public void testUserRangeFailingAfterGapCommitKeepsViewValidUntilRerun() throws Exception {
        // A non-retriable failure, which the refresh ends the RANGE with itself.
        assertMemoryLeak(() -> assertUserRangeFailingAfterGapCommitKeepsViewValidUntilRerun(Failure.NON_RETRIABLE));
    }

    @Test
    public void testUserRangeInBucketAfterDstGapRefreshesRows() throws Exception {
        // A user RANGE over the bucket after the gap, which the clip turns into a working interval, recomputes the
        // bucket from the transition on and records no refresh error.
        assertMemoryLeak(() -> {
            // A fixed clock keeps the view's refresh timestamps, and so its status, deterministic.
            currentMicros = parseFloorPartialTimestamp("2023-03-27T00:00:00.000000Z");
            createDstGapView("REFRESH MANUAL ");
            insertDstGapRows();
            drainWalQueue();
            execute("REFRESH MATERIALIZED VIEW v FULL");
            drainWalAndMatViewQueues();
            execute("INSERT INTO base VALUES ('a', 100, '2023-03-26T13:00:00.000000Z')");
            drainWalAndMatViewQueues();
            assertDstGapView("v", """
                    ts\tsym\tc\ts
                    2023-03-25T01:30:00.000000Z\ta\t1\t1
                    2023-03-26T01:00:00.000000Z\ta\t1\t2
                    """);

            execute("REFRESH MATERIALIZED VIEW v RANGE FROM '2023-03-26T12:00:00.000000Z' TO '2023-03-26T14:00:00.000000Z'");
            drainWalAndMatViewQueues();
            assertDstGapView("v", DST_GAP_VIEW_ROWS);
        });
    }

    @Test
    public void testUserRangeRetriableFailureAfterGapCommitKeepsViewValidUntilRerun() throws Exception {
        // A busy table, which the refresh passes on to the range refresh: a user RANGE schedules no retry, unlike a period
        // refresh, and ends with the error.
        assertMemoryLeak(() -> assertUserRangeFailingAfterGapCommitKeepsViewValidUntilRerun(Failure.RETRIABLE));
    }

    @Test
    public void testUserRangeStaleReferenceAfterGapCommitWithoutRetriesFails() throws Exception {
        // With no recompile retries, a stale table reference right after the first gap commit of a user RANGE ends the
        // RANGE with its error, as a user RANGE is not queued again. The view stays valid, with the rows of that commit,
        // until the RANGE runs again.
        setProperty(PropertyKey.CAIRO_MAT_VIEW_MAX_REFRESH_RETRIES, 0);
        assertMemoryLeak(() -> {
            createViewsOverDroppedGaps(true);
            execute(RANGE_ACROSS_GAPS);
            Assert.assertEquals(1, runRefreshInterruptedAfterGapCommit(1, Failure.STALE_REFERENCE));
            drainWalQueue();
            assertViewRows(DROPPED_GAPS_VIEW_ROWS_AFTER_FIRST_GAP_COMMIT);
            assertViewState("valid", "", failureMessage(Failure.STALE_REFERENCE, 1), 2, 3);
            execute(RANGE_ACROSS_GAPS);
            drainWalAndMatViewQueues();
            assertViewRows(DROPPED_GAPS_VIEW_ROWS_REFRESHED);
            assertViewState("valid", "", "", 2, 3);
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainWalAndMatViewQueues();
            assertDroppedGapsViewCaughtUpWithTwin();
        });
    }

    @Test
    public void testWeekBucketStraddlingTtlDroppedDayIsRecomputed() throws Exception {
        // SAMPLE BY 1w over PARTITION BY DAY: a weekly bucket straddles seven day partitions. When
        // TTL drops the oldest days of the week, the clip starts the interval at the first existing
        // day, but the iterator rounds down to the week floor, so the straddling bucket is recomputed
        // from the days the base still holds, matching the view's SQL run on the base.
        assertMemoryLeak(() -> {
            // 2024-01-01 is a Monday, so 01..07 is one ISO week.
            execute("CREATE TABLE base (sym SYMBOL, price DOUBLE, ts " + tsType() + ") TIMESTAMP(ts) PARTITION BY DAY TTL 1 WEEK WAL");
            execute("CREATE MATERIALIZED VIEW price_1w AS (SELECT ts, sym, first(price) AS price FROM base SAMPLE BY 1w) PARTITION BY WEEK");
            execute("""
                    INSERT INTO base VALUES
                    ('a', 1.0, '2024-01-01T06:00:00.000000Z'),
                    ('a', 2.0, '2024-01-02T06:00:00.000000Z'),
                    ('a', 3.0, '2024-01-03T06:00:00.000000Z'),
                    ('a', 4.0, '2024-01-04T06:00:00.000000Z'),
                    ('a', 5.0, '2024-01-05T06:00:00.000000Z'),
                    ('a', 6.0, '2024-01-06T06:00:00.000000Z'),
                    ('a', 7.0, '2024-01-07T06:00:00.000000Z')
                    """);
            drainWalAndMatViewQueues();
            // TTL 1 WEEK, counted from 2024-01-11, drops 2024-01-01..03 and keeps 04..07.
            execute("INSERT INTO base VALUES ('a', 9.0, '2024-01-11T06:00:00.000000Z')");
            drainWalAndMatViewQueues();
            assertBasePartitionsStart("2024-01-04");
            assertQuery("price_1w ORDER BY ts").timestamp("ts").noLeakCheck().expectSize().returns(replaceTs("""
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t1.0
                    2024-01-08T00:00:00.000000Z\ta\t9.0
                    """));

            // A late row into the straddling week recomputes the week from 04..07.
            execute("INSERT INTO base VALUES ('a', 77.0, '2024-01-07T12:00:00.000000Z')");
            drainWalAndMatViewQueues();
            assertQuery("price_1w ORDER BY ts").timestamp("ts").noLeakCheck().expectSize().returns(replaceTs("""
                    ts\tsym\tprice
                    2024-01-01T00:00:00.000000Z\ta\t4.0
                    2024-01-08T00:00:00.000000Z\ta\t9.0
                    """));
            assertSqlEquals(
                    "price_1w ORDER BY ts, sym",
                    "(SELECT ts, sym, first(price) AS price FROM base SAMPLE BY 1w) ORDER BY ts, sym"
            );
        });
    }

    private String allFourDays() {
        return """
                ts\tsym\tprice
                2024-01-01T00:00:00.000000Z\ta\t1.0
                2024-01-02T00:00:00.000000Z\tb\t2.0
                2024-01-03T00:00:00.000000Z\tc\t3.0
                2024-01-04T00:00:00.000000Z\td\t4.0
                """;
    }

    private void assertBasePartitions(String partitions) throws Exception {
        assertQuery("SELECT name FROM table_partitions('base') ORDER BY name")
                .noLeakCheck()
                .expectSize()
                .returns("name\n" + partitions);
    }

    private void assertBasePartitionsStart(String firstPartition) throws Exception {
        assertQuery("SELECT min(name) first FROM table_partitions('base')")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("first\n" + firstPartition + "\n");
    }

    // The state of the round's price_1h once RESUME or a restart queued its refresh: an IMMEDIATE view catches up, while
    // a MANUAL one keeps the rows and refresh position that the interruption left, as nothing refreshes it on its own.
    private void assertCaughtUpUnlessManual(GapInterruptionRound round, String partialRows, String refreshedRows) throws Exception {
        if (round.refreshKind == RefreshKind.IMMEDIATE) {
            assertViewRows(refreshedRows);
            assertViewState("valid", "", "", 3, 3);
        } else {
            assertViewRows(partialRows);
            assertViewState("valid", "", "", 2, 3);
        }
    }

    // price_1h of createViewsOverDroppedGaps() holds the rows of the refresh of the late commit, as twin does once its
    // refresh commits at both gaps.
    private void assertDroppedGapsViewCaughtUpWithTwin() throws Exception {
        assertViewCaughtUpWithTwin(DROPPED_GAPS_VIEW_ROWS_REFRESHED, "", 2);
    }

    // createViewsOverDroppedGaps(), then a failure right after the refresh's gap commit number gapCommit invalidates the
    // IMMEDIATE price_1h, which keeps the given rows and its refresh position before the refresh, base txn 2, until
    // RESUME refreshes it.
    private void assertFailureAfterGapCommitInvalidatesViewUntilResume(int gapCommit, String rowsAfterFailure) throws Exception {
        createViewsOverDroppedGaps(false);
        Assert.assertEquals(gapCommit, runRefreshInterruptedAfterGapCommit(gapCommit, Failure.NON_RETRIABLE));
        drainWalQueue();
        assertViewRows(rowsAfterFailure);
        assertViewState("invalid", failureMessage(Failure.NON_RETRIABLE, gapCommit), "", 2, 3);
        execute("REFRESH MATERIALIZED VIEW price_1h RESUME");
        drainWalAndMatViewQueues();
        assertDroppedGapsViewCaughtUpWithTwin();
    }

    // Runs a round of testRandomFailureBetweenGapCommitsRecoversUninterruptedRows() on new tables, which it drops at its
    // end. It asserts the rows and states of the round's model after the interruption, after the restart and after the
    // recovery's action, and that the view then holds the rows of twin, whose refresh nothing interrupts.
    private void assertGapInterruptionRound(GapInterruptionRound round) throws Exception {
        setProperty(PropertyKey.CAIRO_MAT_VIEW_MAX_REFRESH_STEP, round.isOneBucketStep ? "1h" : null);
        setProperty(PropertyKey.CAIRO_MAT_VIEW_MAX_REFRESH_RETRIES, round.isZeroRetryBudget ? "0" : null);
        setProperty(PropertyKey.CAIRO_MAT_VIEW_PARALLEL_SQL_ENABLED, round.isParallelSql ? "true" : "false");
        // A fixed clock keeps the refresh timestamps, and so the view's status, deterministic.
        currentMicros = parseFloorPartialTimestamp("2024-01-20T00:00:00.000000Z");
        final boolean isManual = round.refreshKind != RefreshKind.IMMEDIATE;
        createBase("DAY", null);
        if (isManual) {
            createManualView();
        } else {
            createView("1h", "DAY");
        }
        createTwinView();
        execute("INSERT INTO base VALUES " + round.writtenRows());
        drainWalQueue();
        refreshManualViews(isManual);
        execute("ALTER TABLE base DROP PARTITION LIST " + round.droppedPartitions());
        drainWalQueue();
        refreshManualViews(isManual);
        final String oldRows = round.viewRows(0);
        final String partialRows = round.viewRows(round.throwGapStart);
        final String refreshedRows = round.viewRows(Integer.MAX_VALUE);
        assertViewRows(oldRows);
        assertViewRows("twin", oldRows);
        assertViewState("valid", "", "", 2, 2);

        execute("INSERT INTO base VALUES " + round.lateRows());
        drainWalQueue();
        // the base's apply of the late commit queued the refresh of an IMMEDIATE view
        if (round.refreshKind == RefreshKind.MANUAL_INCREMENTAL) {
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
        } else if (round.refreshKind == RefreshKind.MANUAL_RANGE) {
            execute(round.rangeRefreshSql());
        }
        Assert.assertEquals(round.seamCalls(), runRefreshInterruptedAfterGapCommit(round.throwAt, round.failure));
        final String error = failureMessage(round.failure, round.throwAt);
        if (round.outcome == Outcome.COMPLETED) {
            drainWalQueue();
            assertViewRows(refreshedRows);
            assertViewState("valid", "", "", round.isRange() ? 2 : 3, 3);
        } else {
            if (round.restart == Restart.BEFORE_VIEW_WAL_APPLY) {
                // the view's WAL holds the transactions of the interrupted refresh unapplied
                assertViewRows(oldRows);
            } else {
                drainWalQueue();
                // the days before the throw gap hold their new rows, the others their old ones
                assertViewRows(partialRows);
                switch (round.outcome) {
                    case INVALID -> assertViewState("invalid", error, "", 2, 3);
                    case RETRYING -> assertViewState("retrying", "", "", 2, 3);
                    case RANGE_ERROR -> assertViewState("valid", "", error, 2, 3);
                    // a deferral and a shutdown leave the view valid at its refresh position
                    default -> assertViewState("valid", "", "", 2, 3);
                }
            }
            if (round.restart != Restart.NONE) {
                restartMatViews();
                drainWalAndMatViewQueues();
                if (round.outcome == Outcome.INVALID) {
                    assertViewRows(partialRows);
                    assertViewState("invalid", error, "", 2, 3);
                } else if (round.isRange()) {
                    // a restart forgets the error of a user RANGE, and does not run the RANGE again
                    assertViewRows(partialRows);
                    assertViewState("valid", "", "", 2, 3);
                } else {
                    assertCaughtUpUnlessManual(round, partialRows, refreshedRows);
                }
            }
            switch (round.recoveryAction) {
                case RESUME -> {
                    execute("REFRESH MATERIALIZED VIEW price_1h RESUME");
                    drainWalAndMatViewQueues();
                    assertCaughtUpUnlessManual(round, partialRows, refreshedRows);
                }
                case TIMER_REDRIVE -> {
                    drainMatViewTimerQueue(new MatViewTimerJob(engine));
                    drainWalAndMatViewQueues();
                    assertViewRows(refreshedRows);
                    assertViewState("valid", "", "", 3, 3);
                }
                case INCREMENTAL -> {
                    execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
                    drainWalAndMatViewQueues();
                    assertViewRows(refreshedRows);
                    assertViewState("valid", "", round.lastRefreshError(), 3, 3);
                }
                case RANGE_RERUN -> {
                    execute(round.rangeRefreshSql());
                    drainWalAndMatViewQueues();
                    assertViewRows(refreshedRows);
                    assertViewState("valid", "", "", 2, 3);
                }
                case NEXT_DRAIN -> {
                    // the refresh that the deferral queued
                    drainWalAndMatViewQueues();
                    assertViewRows(refreshedRows);
                    assertViewState("valid", "", "", 3, 3);
                }
                case NONE -> {
                }
            }
        }
        // a MANUAL view catches up as its user would
        if (isManual) {
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
            drainWalAndMatViewQueues();
        }
        assertViewCaughtUpWithTwin(refreshedRows, round.lastRefreshError(), round.incrementalGapStarts.size());
        execute("DROP MATERIALIZED VIEW price_1h");
        execute("DROP MATERIALIZED VIEW twin");
        execute("DROP TABLE base");
        drainWalAndMatViewQueues();
    }

    // Writes, into a dense base (days 1..2N+1) and into a base that lacks every second day (N gaps that
    // never held rows), the same out-of-order rows across all their days, and refreshes both views the
    // same three ways: incrementally, with a user RANGE and with the min..max recompute after missing
    // WAL files. The views hold no rows in the gaps, so each refresh of the view over the base with gaps
    // writes as many view WAL transactions as the same refresh over the dense base.
    private void assertGapsWithoutViewRowsCostNoCommits(int gapCount, String partitionClause) throws Exception {
        final int dayCount = 2 * gapCount + 1;
        final String dense = "dense" + gapCount;
        final String gappy = "gappy" + gapCount;
        for (String base : new String[]{dense, gappy}) {
            execute("CREATE TABLE " + base + " (sym SYMBOL, price DOUBLE, ts " + tsType() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW " + base + "_v AS (SELECT ts, sym, last(price) AS price FROM " + base + " SAMPLE BY 1h) PARTITION BY " + partitionClause);
        }
        final StringBuilder denseRows = new StringBuilder();
        final StringBuilder gappyRows = new StringBuilder();
        final StringBuilder denseO3Rows = new StringBuilder();
        final StringBuilder gappyO3Rows = new StringBuilder();
        for (int day = dayCount; day > 0; day--) {
            final String date = "2024-01-0" + day;
            appendRow(denseRows, day, date + "T00:10:00.000000Z");
            appendRow(denseO3Rows, 10 * day, date + "T00:20:00.000000Z");
            if (day % 2 == 1) {
                appendRow(gappyRows, day, date + "T00:10:00.000000Z");
                appendRow(gappyO3Rows, 10 * day, date + "T00:20:00.000000Z");
            }
        }
        execute("INSERT INTO " + dense + " VALUES " + denseRows);
        execute("INSERT INTO " + gappy + " VALUES " + gappyRows);
        drainWalAndMatViewQueues();

        long denseTxns = walTxnCount(dense + "_v");
        long gappyTxns = walTxnCount(gappy + "_v");
        // One out-of-order commit across every day of each base.
        execute("INSERT INTO " + dense + " VALUES " + denseO3Rows);
        execute("INSERT INTO " + gappy + " VALUES " + gappyO3Rows);
        drainWalAndMatViewQueues();
        assertWalTxnCount("incremental refresh across " + gapCount + " gaps", gappy + "_v", gappyTxns + walTxnCount(dense + "_v") - denseTxns);

        denseTxns = walTxnCount(dense + "_v");
        gappyTxns = walTxnCount(gappy + "_v");
        for (String base : new String[]{dense, gappy}) {
            execute("REFRESH MATERIALIZED VIEW " + base + "_v RANGE FROM '2024-01-01T00:00:00.000000Z' TO '2024-01-0" + (dayCount + 1) + "T00:00:00.000000Z'");
        }
        drainWalAndMatViewQueues();
        assertWalTxnCount("user RANGE across " + gapCount + " gaps", gappy + "_v", gappyTxns + walTxnCount(dense + "_v") - denseTxns);

        // Another out-of-order commit across every day of each base, whose WAL events the refreshes
        // cannot read.
        denseTxns = walTxnCount(dense + "_v");
        gappyTxns = walTxnCount(gappy + "_v");
        execute("INSERT INTO " + dense + " VALUES " + denseO3Rows.toString().replace(":20:", ":30:"));
        execute("INSERT INTO " + gappy + " VALUES " + gappyO3Rows.toString().replace(":20:", ":30:"));
        drainWalQueue();
        removeWalEventFiles(engine.verifyTableName(dense));
        removeWalEventFiles(engine.verifyTableName(gappy));
        drainWalAndMatViewQueues();
        assertWalTxnCount("min..max recompute across " + gapCount + " gaps", gappy + "_v", gappyTxns + walTxnCount(dense + "_v") - denseTxns);

        for (String base : new String[]{dense, gappy}) {
            assertSqlEquals(
                    base + "_v ORDER BY ts, sym",
                    "(SELECT ts, sym, last(price) AS price FROM " + base + " SAMPLE BY 1h) ORDER BY ts, sym"
            );
            assertQuery("SELECT DISTINCT isParquet FROM table_partitions('" + base + "_v')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("isParquet\n" + partitionClause.endsWith("PARQUET") + '\n');
            execute("DROP MATERIALIZED VIEW " + base + "_v");
            execute("DROP TABLE " + base);
        }
        drainWalAndMatViewQueues();
    }

    // A MANUAL view queues changes to 2024-01-02 and 2024-01-03, and the base then drops 2024-01-02, which lies
    // between partitions it keeps. The incremental refresh of the queued intervals keeps the view's row of
    // 2024-01-02, with its value from before the queued change, and follows the change to 2024-01-03.
    private void assertIncrementalRefreshOfIntervalsQueuedBeforeInteriorDropKeepsRows() throws Exception {
        createBase("DAY", null);
        createManualView();
        insertFourDays();
        drainWalQueue();
        execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
        drainWalAndMatViewQueues();

        execute("INSERT INTO base VALUES ('b', 22.0, '2024-01-02T00:20:00.000000Z'), ('c', 33.0, '2024-01-03T00:20:00.000000Z')");
        drainWalQueue();
        execute("ALTER TABLE base DROP PARTITION LIST '2024-01-02'");
        drainWalQueue();
        assertBasePartitions("2024-01-01\n2024-01-03\n2024-01-04\n");

        execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
        drainWalAndMatViewQueues();
        assertViewRows("""
                ts\tsym\tprice
                2024-01-01T00:00:00.000000Z\ta\t1.0
                2024-01-02T00:00:00.000000Z\tb\t2.0
                2024-01-03T00:00:00.000000Z\tc\t33.0
                2024-01-04T00:00:00.000000Z\td\t4.0
                """);
        assertViewCaughtUp("price_1h");
        assertViewValid();
    }

    // The base drops its interior partition 2024-01-02, then the refresh cannot read the base's WAL transactions
    // and recomputes the base's whole [minTs, maxTs]. The recompute keeps the view's row of 2024-01-02 and follows
    // the base in the other partitions.
    private void assertMinMaxRecomputeAfterMissingWalFilesKeepsInteriorDroppedRows() throws Exception {
        createBase("DAY", null);
        createManualView();
        insertFourDays();
        drainWalQueue();
        execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
        drainWalAndMatViewQueues();

        execute("ALTER TABLE base DROP PARTITION LIST '2024-01-02'");
        execute("INSERT INTO base VALUES ('c', 33.0, '2024-01-03T00:20:00.000000Z'), ('e', 5.0, '2024-01-05T00:10:00.000000Z')");
        drainWalQueue();
        assertBasePartitions("2024-01-01\n2024-01-03\n2024-01-04\n2024-01-05\n");

        removeWalEventFiles(engine.verifyTableName("base"));
        execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
        drainWalAndMatViewQueues();
        assertViewRows("""
                ts\tsym\tprice
                2024-01-01T00:00:00.000000Z\ta\t1.0
                2024-01-02T00:00:00.000000Z\tb\t2.0
                2024-01-03T00:00:00.000000Z\tc\t33.0
                2024-01-04T00:00:00.000000Z\td\t4.0
                2024-01-05T00:00:00.000000Z\te\t5.0
                """);
        assertViewCaughtUp("price_1h");
        assertViewValid();
    }

    private void assertDstGapView(String viewName, String expectedRows) throws Exception {
        assertQuery(viewName + " ORDER BY ts, sym").timestamp("ts").noLeakCheck().expectSize().returns(replaceTs(expectedRows));
        assertDstGapViewValid(viewName);
    }

    private void assertDstGapViewMatchesSql(String viewName, String viewSql) throws Exception {
        assertDstGapViewValid(viewName);
        assertSqlEquals(viewName + " ORDER BY ts, sym", "(" + viewSql + ") ORDER BY ts, sym");
    }

    private void assertDstGapViewValid(String viewName) throws Exception {
        assertQuery("SELECT view_status, invalidation_reason, last_refresh_error FROM materialized_views() WHERE view_name = '" + viewName + "'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("view_status\tinvalidation_reason\tlast_refresh_error\nvalid\t\t\n");
    }

    // A view over its own base in the given zone and bucket: rows a minute before the transition and 11 hours after it
    // build it, and the incremental refresh of a row 12 hours after it, in the bucket whose floor lies in the gap, keeps
    // it valid and equal to its SQL.
    private void assertIncrementalRefreshAfterDstGap(String name, String zone, String sampleBy, String offset, String transition) throws Exception {
        final String base = name + "_base";
        final String view = name + "_v";
        final String viewSql = dstGapViewSql(base, zone, sampleBy, offset);
        createDstGapBase(base);
        execute("CREATE MATERIALIZED VIEW " + view + " AS (" + viewSql + ") PARTITION BY DAY");
        final LocalDateTime transitionTs = LocalDateTime.parse(transition);
        execute("INSERT INTO " + base + " VALUES ('a', 1, '" + isoMicros(transitionTs.minusMinutes(1)) + "'), ('a', 2, '" + isoMicros(transitionTs.plusHours(11)) + "')");
        drainWalAndMatViewQueues();
        execute("INSERT INTO " + base + " VALUES ('a', 4, '" + isoMicros(transitionTs.plusHours(12)) + "')");
        drainWalAndMatViewQueues();
        assertDstGapViewMatchesSql(view, viewSql);
        assertQuery("SELECT sum(c) c, sum(s) s FROM " + view)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("c\ts\n3\t7\n");
    }

    // Asserts the cached refresh intervals of price_1h, in base table units, and their base txn, in memory and in the
    // view's state file.
    private void assertCache(long baseTxn, long... bounds) {
        final LongList expected = new LongList();
        for (long bound : bounds) {
            expected.add(bound);
        }
        final MatViewState state = getViewState();
        Assert.assertEquals(baseTxn, state.getRefreshIntervalsBaseTxn());
        TestUtils.assertEquals(expected, state.getRefreshIntervals());
        final MatViewStateReader persisted = readPersistedState();
        Assert.assertEquals(baseTxn, persisted.getRefreshIntervalsBaseTxn());
        TestUtils.assertEquals(expected, persisted.getRefreshIntervals());
    }

    // createViewsOverDroppedGaps(), then an out-of-memory error right after the refresh's first gap commit, which the
    // refresh cannot retry in the call, leaves the IMMEDIATE price_1h retrying, with the rows of that commit and its
    // refresh position before the refresh, base txn 2. With no retry backoff, the timer job re-drives the refresh at
    // once.
    private void assertOutOfMemoryAfterGapCommitLeavesViewRetrying() throws Exception {
        createViewsOverDroppedGaps(false);
        Assert.assertEquals(1, runRefreshInterruptedAfterGapCommit(1, Failure.OUT_OF_MEMORY));
        drainWalQueue();
        assertViewRows(DROPPED_GAPS_VIEW_ROWS_AFTER_FIRST_GAP_COMMIT);
        assertViewState("retrying", "", "", 2, 3);
        drainMatViewTimerQueue(new MatViewTimerJob(engine));
        drainWalAndMatViewQueues();
        assertDroppedGapsViewCaughtUpWithTwin();
    }

    // Asserts the status, the refresh position and the end of the last refreshed period of the views price_1h and twin.
    private void assertPeriodViewsState(String expected) throws Exception {
        assertQuery("SELECT view_name, view_status, refresh_base_table_txn, refresh_period_hi FROM materialized_views() ORDER BY view_name")
                .noLeakCheck()
                .returns("view_name\tview_status\trefresh_base_table_txn\trefresh_period_hi\n" + expected);
    }

    // Asserts the refresh position of price_1h and the end of its last refreshed period, in memory and in the view's
    // state file.
    private void assertRefreshPosition(long baseTxn, String periodHi) throws Exception {
        final MatViewState state = getViewState();
        Assert.assertEquals(baseTxn, state.getLastRefreshBaseTxn());
        Assert.assertEquals(ts(periodHi), state.getLastPeriodHi());
        final MatViewStateReader persisted = readPersistedState();
        Assert.assertEquals(baseTxn, persisted.getLastRefreshBaseTxn());
        Assert.assertEquals(ts(periodHi), persisted.getLastPeriodHi());
    }

    // createViewsOverDroppedGaps(), then a busy table right after the refresh's first gap commit leaves the IMMEDIATE
    // price_1h retrying, with the rows of that commit and its refresh position before the refresh, base txn 2. A restart,
    // after or before the view's WAL applies the refresh's transactions, refreshes the view from there.
    private void assertRetriableFailureAfterGapCommitRecoversOnRestart(boolean isViewWalApplied) throws Exception {
        createViewsOverDroppedGaps(false);
        Assert.assertEquals(1, runRefreshInterruptedAfterGapCommit(1, Failure.RETRIABLE));
        if (isViewWalApplied) {
            drainWalQueue();
            assertViewRows(DROPPED_GAPS_VIEW_ROWS_AFTER_FIRST_GAP_COMMIT);
            assertViewState("retrying", "", "", 2, 3);
        } else {
            // the view's WAL holds the refresh's transactions unapplied
            assertViewRows(DROPPED_GAPS_VIEW_ROWS);
        }
        restartMatViews();
        drainWalAndMatViewQueues();
        assertDroppedGapsViewCaughtUpWithTwin();
    }

    // createViewsOverDroppedGaps(), then the engine starts closing right after the refresh's first gap commit. The
    // refresh's circuit breaker trips as the query of the next piece opens its cursor, and the refresh stops without a
    // failure: the view stays valid, with the rows of that commit and its refresh position before the refresh, base
    // txn 2, from which the restart refreshes it.
    private void assertShutdownAfterGapCommitKeepsViewValidUntilRestart() throws Exception {
        createViewsOverDroppedGaps(false);
        Assert.assertEquals(1, runRefreshInterruptedAfterGapCommit(1, Failure.SHUTDOWN));
        drainWalQueue();
        assertViewRows(DROPPED_GAPS_VIEW_ROWS_AFTER_FIRST_GAP_COMMIT);
        assertViewState("valid", "", "", 2, 3);
        restartMatViews();
        drainWalAndMatViewQueues();
        assertDroppedGapsViewCaughtUpWithTwin();
    }

    private void assertSqlEquals(String actual, String expected) throws Exception {
        TestUtils.assertSqlCursors(engine, sqlExecutionContext, expected, actual, LOG);
    }

    // Builds a view whose daily buckets start at 18:00 over a DAY base with TTL 3 DAYS, sets the given
    // REFRESH LIMIT, moves TTL past 2024-01-01 and writes a late row at 2024-01-02T16:00, inside the
    // bucket [2024-01-01T18:00, 2024-01-02T18:00) that straddles the dropped day. The view's other
    // buckets follow the base either way.
    private void assertStraddlingBucket(String name, String refreshLimit, String expectedFirstPrice) throws Exception {
        final String base = name + "_base";
        execute("CREATE TABLE " + base + " (price DOUBLE, ts " + tsType() + ") TIMESTAMP(ts) PARTITION BY DAY TTL 3 DAYS WAL");
        execute("CREATE MATERIALIZED VIEW " + name + " AS (SELECT ts, first(price) AS first, count() AS c FROM " + base +
                " SAMPLE BY 1d ALIGN TO CALENDAR WITH OFFSET '18:00') PARTITION BY DAY");
        // The price encodes the row's day and hour, so the first price of a bucket shows its first row.
        execute("INSERT INTO " + base + " VALUES " + sixHourlyRows(1, 3));
        drainWalAndMatViewQueues();
        execute("ALTER MATERIALIZED VIEW " + name + " SET REFRESH LIMIT " + refreshLimit);
        drainWalAndMatViewQueues();

        // The newest row, 2024-01-05T03:00, moves TTL past 2024-01-01 and anchors the REFRESH LIMIT.
        currentMicros = parseFloorPartialTimestamp("2024-01-05T03:00:00.000000Z");
        execute("INSERT INTO " + base + " VALUES " + sixHourlyRows(4, 4) + ", (500.0, '2024-01-05T00:00:00.000000Z'), (503.0, '2024-01-05T03:00:00.000000Z')");
        drainWalAndMatViewQueues();
        assertQuery("SELECT min(name) first FROM table_partitions('" + base + "')")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("first\n2024-01-02\n");

        execute("INSERT INTO " + base + " VALUES (216.0, '2024-01-02T16:00:00.000000Z')");
        drainWalAndMatViewQueues();
        assertQuery(name + " ORDER BY ts").timestamp("ts").noLeakCheck().expectSize().returns(replaceTs(
                "ts\tfirst\tc\n" +
                        "2023-12-31T18:00:00.000000Z\t100.0\t3\n" +
                        "2024-01-01T18:00:00.000000Z\t" + expectedFirstPrice + "\t4\n" +
                        "2024-01-02T18:00:00.000000Z\t218.0\t4\n" +
                        "2024-01-03T18:00:00.000000Z\t318.0\t4\n" +
                        "2024-01-04T18:00:00.000000Z\t418.0\t3\n"
        ));
    }

    // Builds a base partitioned by the given unit with TTL 1 of that unit and a view sampled below the
    // unit, writes a row into each of the partitions p0, p1 and p2, so that TTL drops p0, then writes
    // one commit with a late row into p0's bucket and rows at the start and at the end of p1. The view
    // keeps its p0 bucket at p0Bucket and matches the view's SQL from p1's start on.
    private void assertUnitClip(
            String unit,
            String sampleBy,
            String p0Ts,
            String p1Ts,
            String p2Ts,
            String lateP0Ts,
            String p1StartTs,
            String p1EndTs,
            String p0Bucket,
            String p1Start
    ) throws Exception {
        final String base = "b_" + unit;
        final String view = "v_" + unit;
        final String viewSql = "SELECT ts, sym, last(price) AS price FROM " + base + " SAMPLE BY " + sampleBy;
        execute("CREATE TABLE " + base + " (sym SYMBOL, price DOUBLE, ts " + tsType() + ") TIMESTAMP(ts) PARTITION BY " + unit + " TTL 1 " + unit + " WAL");
        execute("CREATE MATERIALIZED VIEW " + view + " AS (" + viewSql + ") PARTITION BY " + unit);
        execute("INSERT INTO " + base + " VALUES ('a', 1.0, '" + p0Ts + "'), ('a', 2.0, '" + p1Ts + "')");
        drainWalAndMatViewQueues();
        execute("INSERT INTO " + base + " VALUES ('a', 3.0, '" + p2Ts + "')");
        drainWalAndMatViewQueues();
        assertQuery("SELECT count() FROM table_partitions('" + base + "')")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("count\n2\n");

        execute("INSERT INTO " + base + " VALUES ('a', 10.0, '" + lateP0Ts + "'), ('a', 20.0, '" + p1StartTs + "'), ('a', 30.0, '" + p1EndTs + "')");
        drainWalAndMatViewQueues();
        assertQuery("SELECT ts, sym, price FROM " + view + " WHERE ts < '" + p1Start + "'")
                .timestamp("ts")
                .noLeakCheck()
                .returns(replaceTs("ts\tsym\tprice\n" + p0Bucket + ".000000Z\ta\t1.0\n"));
        assertSqlEquals(
                "SELECT * FROM " + view + " WHERE ts >= '" + p1Start + "' ORDER BY ts, sym",
                "(" + viewSql + ") ORDER BY ts, sym"
        );
        assertQuery("SELECT view_status FROM materialized_views() WHERE view_name = '" + view + "'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("view_status\nvalid\n");
    }

    // createViewsOverDroppedGaps(), then a user cancels the query of the piece after the refresh's first gap commit, as
    // cancel_query() does. The cancel trips the refresh's circuit breaker as the query opens its cursor and fails the
    // refresh, as the engine is not closing: the IMMEDIATE price_1h turns invalid, with the rows of that commit and its
    // refresh position before the refresh, base txn 2, until RESUME refreshes it.
    private void assertUserCancelAfterGapCommitInvalidatesViewUntilResume() throws Exception {
        createViewsOverDroppedGaps(false);
        Assert.assertEquals(1, runRefreshInterruptedAfterGapCommit(1, Failure.CANCEL));
        drainWalQueue();
        assertViewRows(DROPPED_GAPS_VIEW_ROWS_AFTER_FIRST_GAP_COMMIT);
        assertViewState("invalid", failureMessage(Failure.CANCEL, 1), "", 2, 3);
        execute("REFRESH MATERIALIZED VIEW price_1h RESUME");
        drainWalAndMatViewQueues();
        assertDroppedGapsViewCaughtUpWithTwin();
    }

    // The base drops its interior partition 2024-01-02, and the view keeps its row there. The view's own
    // 2024-01-04 partition is dropped, so that a user RANGE across the gap has work to do: it restores 2024-01-04
    // and keeps 2024-01-02.
    private void assertUserRangeAcrossDroppedInteriorPartitionKeepsRows() throws Exception {
        // A fixed clock past the base's newest row keeps the view's refresh timestamps, and so its status,
        // deterministic.
        currentMicros = parseFloorPartialTimestamp("2024-01-05T00:00:00.000000Z");
        createBase("DAY", null);
        createView("1h", "DAY");
        insertFourDays();
        drainWalAndMatViewQueues();
        execute("ALTER TABLE base DROP PARTITION LIST '2024-01-02'");
        drainWalAndMatViewQueues();
        assertBasePartitions("2024-01-01\n2024-01-03\n2024-01-04\n");
        assertViewRows(allFourDays());
        assertViewValid();

        execute("ALTER MATERIALIZED VIEW price_1h DROP PARTITION LIST '2024-01-04'");
        drainWalAndMatViewQueues();
        execute("REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2023-12-31T00:00:00.000000Z' TO '2024-01-05T00:00:00.000000Z'");
        drainWalAndMatViewQueues();
        assertViewRows(allFourDays());
        assertViewCaughtUp("price_1h");
        assertViewValid();
    }

    // createViewsOverDroppedGaps() with a MANUAL price_1h, then the given failure right after the first gap commit of a
    // user RANGE across all the days ends the RANGE with its error. The view stays valid, with the rows of that commit and
    // its refresh position, which a RANGE never moves. The RANGE run again recomputes all its days and clears the error,
    // and the incremental refresh after it moves the position.
    private void assertUserRangeFailingAfterGapCommitKeepsViewValidUntilRerun(Failure failure) throws Exception {
        createViewsOverDroppedGaps(true);
        execute(RANGE_ACROSS_GAPS);
        Assert.assertEquals(1, runRefreshInterruptedAfterGapCommit(1, failure));
        drainWalQueue();
        assertViewRows(DROPPED_GAPS_VIEW_ROWS_AFTER_FIRST_GAP_COMMIT);
        assertViewState("valid", "", failureMessage(failure, 1), 2, 3);
        execute(RANGE_ACROSS_GAPS);
        drainWalAndMatViewQueues();
        assertViewRows(DROPPED_GAPS_VIEW_ROWS_REFRESHED);
        assertViewState("valid", "", "", 2, 3);
        execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
        drainWalAndMatViewQueues();
        assertDroppedGapsViewCaughtUpWithTwin();
    }

    private void assertViewCaughtUp(String viewName) throws Exception {
        assertQuery("SELECT refresh_base_table_txn = base_table_txn AS caught_up FROM materialized_views() WHERE view_name = '" + viewName + "'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("caught_up\ntrue\n");
    }

    // Asserts that price_1h holds the given rows and is valid at base txn 3, the base's last, with the given error of a
    // user RANGE. The incremental refresh of twin, which nothing interrupts, commits at the given number of gaps and
    // ends with the same rows, and a later incremental refresh of price_1h has nothing to do.
    private void assertViewCaughtUpWithTwin(String rows, String lastRefreshError, int twinGapCommits) throws Exception {
        assertViewRows(rows);
        assertViewState("valid", "", lastRefreshError, 3, 3);
        execute("REFRESH MATERIALIZED VIEW twin INCREMENTAL");
        Assert.assertEquals(twinGapCommits, runRefreshCountingGapCommits());
        drainWalQueue();
        assertViewRows("twin", rows);
        assertSqlEquals("price_1h ORDER BY ts, sym", "twin ORDER BY ts, sym");
        final long viewTxns = walTxnCount("price_1h");
        execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
        drainWalAndMatViewQueues();
        assertWalTxnCount("price_1h", viewTxns);
        assertViewRows(rows);
        assertViewState("valid", "", lastRefreshError, 3, 3);
    }

    private void assertViewRows(String expected) throws Exception {
        assertViewRows("price_1h", expected);
    }

    private void assertViewRows(String viewName, String expected) throws Exception {
        assertQuery(viewName + " ORDER BY ts, sym").timestamp("ts").noLeakCheck().expectSize().returns(replaceTs(expected));
    }

    // Asserts what materialized_views() reports for price_1h: its status, its invalidation reason, the error of its last
    // failed user RANGE, its refresh position and the base's applied txn.
    private void assertViewState(String status, String invalidationReason, String lastRefreshError, long refreshBaseTxn, long baseTxn) throws Exception {
        assertQuery("SELECT view_status, invalidation_reason, last_refresh_error, refresh_base_table_txn, base_table_txn FROM materialized_views() WHERE view_name = 'price_1h'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("view_status\tinvalidation_reason\tlast_refresh_error\trefresh_base_table_txn\tbase_table_txn\n"
                        + status + '\t' + invalidationReason + '\t' + lastRefreshError + '\t' + refreshBaseTxn + '\t' + baseTxn + '\n');
    }

    private void assertViewValid() throws Exception {
        assertQuery("SELECT view_status, invalidation_reason FROM materialized_views() WHERE view_name = 'price_1h'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("view_status\tinvalidation_reason\nvalid\t\n");
    }

    // Asserts that the view's table has applied its WAL up to the given seqTxn and no further, while the view's WAL
    // holds later transactions.
    private void assertViewWalAppliedUpTo(long seqTxn) throws Exception {
        Assert.assertEquals(seqTxn, appliedViewSeqTxn());
        assertQuery("SELECT count() > " + seqTxn + " AS has_later FROM wal_transactions('price_1h')")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("has_later\ntrue\n");
    }

    // Asserts the number of the view's WAL transactions, as wal_transactions() lists them.
    private void assertWalTxnCount(String viewName, long expected) throws Exception {
        assertWalTxnCount(viewName, viewName, expected);
    }

    private void assertWalTxnCount(String message, String viewName, long expected) throws Exception {
        try {
            assertQuery("SELECT count() FROM wal_transactions('" + viewName + "')")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n" + expected + '\n');
        } catch (AssertionError e) {
            throw new AssertionError(message, e);
        }
    }

    private static void appendRow(StringBuilder rows, int price, String ts) {
        if (!rows.isEmpty()) {
            rows.append(", ");
        }
        rows.append("('a', ").append(price).append(".0, '").append(ts).append("')");
    }

    // The view's seqTxn that its table has applied.
    private static long appliedViewSeqTxn() {
        try (TableReader viewReader = engine.getReader(engine.verifyTableName("price_1h"))) {
            return viewReader.getSeqTxn();
        }
    }

    private void createBase(String partitionBy, String ttlClause) throws Exception {
        final String ttl = ttlClause != null ? " TTL " + ttlClause : "";
        execute("CREATE TABLE base (sym SYMBOL, price DOUBLE, ts " + tsType() + ") TIMESTAMP(ts) PARTITION BY " + partitionBy + ttl + " WAL");
    }

    private static String dstGapViewSql(String base, String zone, String sampleBy, String offset) {
        return "SELECT ts, sym, count() AS c, sum(x) AS s FROM " + base + " SAMPLE BY " + sampleBy
                + " ALIGN TO CALENDAR TIME ZONE '" + zone + "' WITH OFFSET '" + offset + "'";
    }

    // A child view refreshes after its parent's refresh commit applies, so each drain round reaches one
    // level deeper.
    private static void drainParentAndChild() {
        drainWalAndMatViewQueues();
        drainWalAndMatViewQueues();
    }

    // The error that a refresh reports once the given failure interrupted it right after its gap commit number gapCommit,
    // see runRefreshInterruptedAfterGapCommit(): as the reason of the invalid view, or as the error of a failed user RANGE.
    private static String failureMessage(Failure failure, int gapCommit) {
        return switch (failure) {
            case NON_RETRIABLE -> "[-1]: injected failure after gap commit " + gapCommit;
            case CANCEL -> "[-1]: cancelled by user";
            case RETRIABLE -> "[-1]: table busy [reason=injected busy after gap commit " + gapCommit + ']';
            case OUT_OF_MEMORY -> "[-1]: injected out-of-memory after gap commit " + gapCommit;
            // the error of a user RANGE that ran out of recompiles, which an incremental refresh defers instead
            case STALE_REFERENCE -> "base table is under heavy DDL changes during range refresh";
            case SHUTDOWN -> "";
        };
    }

    // A DAY base that holds 2024-01-01, 2024-01-03 and 2024-01-05 and never held rows in the gaps 2024-01-02 and
    // 2024-01-04, and the MANUAL view price_1h over it, refreshed and applied, at a fixed clock past the base's newest
    // row, which keeps the view's refresh timestamps, and so its status, deterministic.
    // Returns the view's seqTxn, which its table has applied.
    private long createBaseWithGapsAndRefreshedManualView() throws Exception {
        currentMicros = parseFloorPartialTimestamp("2024-01-06T00:00:00.000000Z");
        createBase("DAY", null);
        createManualView();
        execute(GAPPY_BASE_ROWS);
        drainWalQueue();
        execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
        drainWalAndMatViewQueues();
        final long viewSeqTxn = appliedViewSeqTxn();
        assertWalTxnCount("price_1h", viewSeqTxn);
        return viewSeqTxn;
    }

    private void createDstGapBase(String base) throws Exception {
        execute("CREATE TABLE " + base + " (sym SYMBOL, x LONG, ts " + tsType() + ") TIMESTAMP(ts) PARTITION BY DAY WAL");
    }

    // The view v of DST_GAP_VIEW_SQL over a new base table, with the given refresh clause.
    private void createDstGapView(String refreshClause) throws Exception {
        createDstGapBase("base");
        execute("CREATE MATERIALIZED VIEW v " + refreshClause + "AS (" + DST_GAP_VIEW_SQL + ") PARTITION BY DAY");
    }

    // Builds price_1h over a DAY base with TTL 2 DAYS so the view holds four days (2024-01-01..04)
    // while the base has dropped its oldest day (2024-01-01). The two-phase insert builds the view
    // while 2024-01-01 is still present, then advances the base so TTL drops it.
    private void createManualView() throws Exception {
        execute("CREATE MATERIALIZED VIEW price_1h REFRESH MANUAL AS (SELECT ts, sym, last(price) AS price FROM base SAMPLE BY 1h) PARTITION BY DAY");
    }

    private void createTtlBaseViewWithOldestDropped() throws Exception {
        createBase("DAY", "2 DAYS");
        createView("1h", "DAY");
        execute("""
                INSERT INTO base VALUES
                ('a', 1.0, '2024-01-01T00:10:00.000000Z'),
                ('b', 2.0, '2024-01-02T00:10:00.000000Z')
                """);
        drainWalAndMatViewQueues();
        execute("""
                INSERT INTO base VALUES
                ('c', 3.0, '2024-01-03T00:10:00.000000Z'),
                ('d', 4.0, '2024-01-04T00:10:00.000000Z')
                """);
        drainWalAndMatViewQueues();
        assertBasePartitionsStart("2024-01-02");
        assertViewRows(allFourDays());
    }

    // A TIMER period view over the base's rows of 2024-01-01, built at 2024-01-02T12:00 as an EVERY firing would: it
    // holds the periods up to 2024-01-02, at base txn 1. The base holds no partition of 2024-01-02.
    private void createPeriodTimerView() throws Exception {
        currentMicros = parseFloorPartialTimestamp("2024-01-01T00:00:00.000000Z");
        createBase("DAY", null);
        execute("CREATE MATERIALIZED VIEW price_1h REFRESH EVERY 1h PERIOD (LENGTH 1d) AS (" + PERIOD_VIEW_SQL + ") PARTITION BY DAY");
        execute("INSERT INTO base VALUES ('a', 1.0, '2024-01-01T00:10:00.000000Z'), ('b', 2.0, '2024-01-01T05:10:00.000000Z')");
        drainWalQueue();
        runIncrementalRefresh("2024-01-02T12:00:00");
        assertViewRows(PERIOD_VIEW_ROWS);
        assertRefreshPosition(1, "2024-01-02T00:00:00");
        assertCache(-1);
    }

    // createPeriodTimerView(), then a base UPDATE of 2024-01-01 after the view's last EVERY firing of 2024-01-02. The
    // range task queues the day's range in the view's cache, at the UPDATE's base txn 2.
    private void createPeriodTimerViewWithUpdatedDay() throws Exception {
        createPeriodTimerView();
        currentMicros = parseFloorPartialTimestamp("2024-01-02T23:45:00.000000Z");
        execute("UPDATE base SET price = price * 10 WHERE ts IN '2024-01-01'");
        drainWalAndMatViewQueues();
        assertCache(2, ts("2024-01-01T00:00:00"), ts("2024-01-02T00:00:00") - 1);
        assertViewRows(PERIOD_VIEW_ROWS);
    }

    // The MANUAL view twin, with the SQL of price_1h: the oracle of the tests that interrupt a refresh of price_1h, which
    // refresh twin without an interruption.
    private void createTwinView() throws Exception {
        execute("CREATE MATERIALIZED VIEW twin REFRESH MANUAL AS (SELECT ts, sym, last(price) AS price FROM base SAMPLE BY 1h) PARTITION BY DAY");
    }

    private void createView(String sampleBy, String viewPartitionBy) throws Exception {
        execute("CREATE MATERIALIZED VIEW price_1h AS (SELECT ts, sym, last(price) AS price FROM base SAMPLE BY " + sampleBy + ") PARTITION BY " + viewPartitionBy);
    }

    // A DAY base with a row on each of 2024-01-01..05, priced as the day, and over it the view price_1h, IMMEDIATE or
    // MANUAL, and twin, both built at base txn 1. The base then drops 2024-01-02 and 2024-01-04, base txn 2, which the
    // views refresh to and keep their rows of, and applies a late commit, base txn 3, of ten times the price into 01, 03
    // and 05, which queues the refresh of an IMMEDIATE price_1h. The refresh of the late commit recomputes 01..05, which
    // the gaps split: it commits 01 and 03, each before the gap after it, and then 05 with its last commit. The clock
    // stays at 2024-01-06, which keeps the refresh timestamps, and so the views' statuses, deterministic.
    private void createViewsOverDroppedGaps(boolean isManual) throws Exception {
        currentMicros = parseFloorPartialTimestamp("2024-01-06T00:00:00.000000Z");
        createBase("DAY", null);
        if (isManual) {
            createManualView();
        } else {
            createView("1h", "DAY");
        }
        createTwinView();
        execute(DROPPED_GAPS_BASE_ROWS);
        drainWalQueue();
        refreshManualViews(isManual);
        execute("ALTER TABLE base DROP PARTITION LIST '2024-01-02', '2024-01-04'");
        drainWalQueue();
        refreshManualViews(isManual);
        assertViewRows(DROPPED_GAPS_VIEW_ROWS);
        assertViewRows("twin", DROPPED_GAPS_VIEW_ROWS);
        assertViewState("valid", "", "", 2, 2);
        execute(DROPPED_GAPS_LATE_ROWS);
        drainWalQueue();
    }

    // Removes the event files of the base's WAL segments, so that the next refresh cannot read the
    // transactions it has not refreshed yet and recomputes the base's whole [minTs, maxTs] instead.
    private void removeWalEventFiles(TableToken baseToken) {
        engine.releaseInactive();
        final FilesFacade ff = engine.getConfiguration().getFilesFacade();
        try (Path path = new Path()) {
            for (int walId = 1; walId < 4; walId++) {
                for (int segmentId = 0; segmentId < 4; segmentId++) {
                    path.of(engine.getConfiguration().getDbRoot()).concat(baseToken)
                            .concat(WAL_NAME_BASE).put(walId).slash().put(segmentId).concat(EVENT_FILE_NAME);
                    ff.removeQuiet(path.$());
                }
            }
        }
    }

    // The rows of the view of createDstGapView() before the transition and in the bucket inside the gap: x=1 at
    // 00:59Z, local 01:59 CET, and x=2 at 12:00Z.
    private void insertDstGapRows() throws Exception {
        execute("INSERT INTO base VALUES ('a', 1, '2023-03-26T00:59:00.000000Z'), ('a', 2, '2023-03-26T12:00:00.000000Z')");
    }

    private void insertFourDays() throws Exception {
        execute("""
                INSERT INTO base VALUES
                ('a', 1.0, '2024-01-01T00:10:00.000000Z'),
                ('b', 2.0, '2024-01-02T00:10:00.000000Z'),
                ('c', 3.0, '2024-01-03T00:10:00.000000Z'),
                ('d', 4.0, '2024-01-04T00:10:00.000000Z')
                """);
    }

    private static String isoMicros(LocalDateTime utc) {
        return utc.format(DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss")) + ".000000Z";
    }

    // Drives the commit-gap cost model of price_1h to a zero threshold, so that its next incremental refresh keeps
    // each cached interval as a cluster of its own.
    private static void disableIntervalClustering() {
        final MatViewState state = getViewState();
        Assert.assertTrue(state.tryLock());
        try {
            for (int i = 0; i < 128; i++) {
                state.recordCommitNanos(1);
                state.recordScanMetrics(Long.MAX_VALUE / 8, 1);
            }
            Assert.assertEquals(0, state.getCommitGapThresholdTsUnits());
        } finally {
            state.unlock();
        }
    }

    private static MatViewState getViewState() {
        final MatViewState state = engine.getMatViewStateStore().getViewState(engine.verifyTableName("price_1h"));
        Assert.assertNotNull(state);
        return state;
    }

    private static MatViewStateReader readPersistedState() {
        final TableToken viewToken = engine.verifyTableName("price_1h");
        try (Path path = new Path(); BlockFileReader reader = new BlockFileReader(configuration)) {
            path.of(configuration.getDbRoot()).concat(viewToken).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME);
            reader.of(path.$());
            return new MatViewStateReader().of(reader, viewToken);
        }
    }

    // Refreshes the views over the base that its commits do not refresh: twin, and price_1h when it is MANUAL.
    private static void refreshManualViews(boolean isManual) throws SqlException {
        if (isManual) {
            execute("REFRESH MATERIALIZED VIEW price_1h INCREMENTAL");
        }
        execute("REFRESH MATERIALIZED VIEW twin INCREMENTAL");
        drainWalAndMatViewQueues();
    }

    private String replaceTs(String expected) {
        return ColumnType.isTimestampMicro(timestampType.getTimestampType()) ? expected : expected.replace(".000000Z", ".000000000Z");
    }

    // Restarts the materialized views as a server restart does: the views' state store forgets their in-memory state
    // and queued tasks, then reads their state from their state files and the events of their unapplied WAL
    // transactions, and queues the refresh of the IMMEDIATE views.
    private static void restartMatViews() {
        engine.getMatViewStateStore().clear();
        engine.hydrateMatViewStateStore();
    }

    // Enqueues the incremental refresh of price_1h that its EVERY timer enqueues, at the given time, and runs it.
    private static void runIncrementalRefresh(String clock) {
        currentMicros = parseFloorPartialTimestamp(clock + ".000000Z");
        engine.getMatViewStateStore().enqueueIncrementalRefresh(engine.verifyTableName("price_1h"));
        drainWalAndMatViewQueues();
    }

    // Enqueues the range refresh of price_1h that the firing of MatViewTimerJob's period timer at the end of the
    // period enqueues, at that time, and runs it.
    private void runPeriodRefresh(String periodHi) throws Exception {
        currentMicros = parseFloorPartialTimestamp(periodHi + ".000000Z");
        engine.getMatViewStateStore().enqueueRangeRefresh(engine.verifyTableName("price_1h"), Numbers.LONG_NULL, ts(periodHi) - 1);
        drainWalAndMatViewQueues();
    }

    // Runs the queued refresh tasks and returns the number of the refreshes' commits before their last ones. With the
    // default batch size, which the tests' few rows never reach, these are the commits before the gaps.
    private static int runRefreshCountingGapCommits() {
        final AtomicInteger seamCalls = new AtomicInteger();
        try (MatViewRefreshJob job = new MatViewRefreshJob(0, engine, 0)) {
            job.setOnBatchCommittedForTesting(seamCalls::incrementAndGet);
            drainMatViewQueue(job);
        }
        return seamCalls.get();
    }

    // Runs the queued refresh tasks on a job that interrupts a refresh with the given failure right after its commit
    // before a gap number gapCommit, before the refresh writes its next row, and returns the number of commits before
    // a gap that the refreshes made, as runRefreshCountingGapCommits() does.
    private static int runRefreshInterruptedAfterGapCommit(int gapCommit, Failure failure) {
        final QueryRegistry queryRegistry = engine.getQueryRegistry();
        final AtomicBoolean isCancelArmed = new AtomicBoolean();
        final AtomicInteger cancels = new AtomicInteger();
        if (failure == Failure.CANCEL) {
            // cancels the query of the refresh's next piece as it registers, as cancel_query() does
            queryRegistry.setListener((query, queryId, executionContext) -> {
                if (executionContext instanceof MatViewRefreshSqlExecutionContext && isCancelArmed.getAndSet(false)) {
                    cancels.incrementAndGet();
                    queryRegistry.getEntry(queryId).cancel();
                }
            });
        }
        final AtomicInteger seamCalls = new AtomicInteger();
        try (MatViewRefreshJob job = new MatViewRefreshJob(0, engine, 0)) {
            job.setOnBatchCommittedForTesting(() -> {
                if (seamCalls.incrementAndGet() == gapCommit) {
                    switch (failure) {
                        case NON_RETRIABLE ->
                                throw CairoException.nonCritical().put("injected failure after gap commit ").put(gapCommit);
                        case CANCEL -> isCancelArmed.set(true);
                        case RETRIABLE ->
                                throw EntryUnavailableException.instance("injected busy after gap commit " + gapCommit);
                        case OUT_OF_MEMORY -> throw CairoException.nonCritical()
                                .put("injected out-of-memory after gap commit ").put(gapCommit)
                                .setOutOfMemory(true);
                        case STALE_REFERENCE -> throw TableReferenceOutOfDateException.of("base");
                        // the refresh's circuit breaker trips as the query of the next piece opens its cursor
                        case SHUTDOWN -> engine.setClosing(true);
                    }
                }
            });
            drainMatViewQueue(job);
        } finally {
            engine.setClosing(false);
            queryRegistry.setListener(null);
        }
        if (failure == Failure.CANCEL) {
            Assert.assertEquals(1, cancels.get());
        }
        return seamCalls.get();
    }

    // Rows every six hours, at 00:00, 06:00, 12:00 and 18:00 of each day from 2024-01-0<firstDay> to
    // 2024-01-0<lastDay>, priced day * 100 + hour.
    private static String sixHourlyRows(int firstDay, int lastDay) {
        final StringBuilder rows = new StringBuilder();
        for (int day = firstDay; day <= lastDay; day++) {
            for (int hour = 0; hour < 24; hour += 6) {
                if (!rows.isEmpty()) {
                    rows.append(", ");
                }
                rows.append('(').append(day * 100 + hour).append(".0, '2024-01-0").append(day).append('T')
                        .append(hour < 10 ? "0" : "").append(hour).append(":00:00.000000Z')");
            }
        }
        return rows.toString();
    }

    // The timestamp the given number of time units after the transition of DST_GAP_VIEW_SQL, 2023-03-26T01:00Z.
    private String timestampAfterDstGapTransition(int units) {
        return ColumnType.isTimestampMicro(timestampType.getTimestampType())
                ? "2023-03-26T01:00:00.00000" + units + "Z"
                : "2023-03-26T01:00:00.00000000" + units + "Z";
    }

    private long ts(String isoSeconds) throws Exception {
        final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType.getTimestampType());
        return driver.parseFloorLiteral(isoSeconds + ".000000Z");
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

    // The failures that runRefreshInterruptedAfterGapCommit() interrupts a refresh with.
    private enum Failure {
        // an error that no retry gets past
        NON_RETRIABLE,
        // a user's cancel of the query of the refresh's next piece
        CANCEL,
        // a busy table
        RETRIABLE,
        // an out-of-memory error, which the refresh retries in the call with a halved step, while it has retries left
        // and the step spans more than one bucket
        OUT_OF_MEMORY,
        // a stale table reference, which the refresh retries in the call with its SQL compiled again, while it has
        // retries left
        STALE_REFERENCE,
        // the engine starting to close
        SHUTDOWN
    }

    // How the interrupted refresh of a GapInterruptionRound ends.
    private enum Outcome {
        // the refresh retried in the call, walked its intervals again and completed
        COMPLETED,
        // the refresh invalidated the view
        INVALID,
        // the refresh scheduled a retry of the view
        RETRYING,
        // the user RANGE ended with its error and left the view valid
        RANGE_ERROR,
        // the refresh, out of retries, queued itself again and ended the job's pass
        DEFERRED,
        // the refresh stopped as the engine closed and left the view valid
        SHUTDOWN
    }

    // What the recovery of a GapInterruptionRound does after its restart, if any.
    private enum RecoveryAction {
        NONE,
        // REFRESH ... RESUME
        RESUME,
        // the timer job's re-drive of the view's retry
        TIMER_REDRIVE,
        // REFRESH ... INCREMENTAL
        INCREMENTAL,
        // the user RANGE once again
        RANGE_RERUN,
        // the next pass of a refresh job, which runs the refresh that the deferral queued
        NEXT_DRAIN
    }

    // The refresh of the late commit that a GapInterruptionRound interrupts.
    private enum RefreshKind {
        // the refresh of an IMMEDIATE view that the base's apply of the late commit queues
        IMMEDIATE,
        // REFRESH ... INCREMENTAL of a MANUAL view
        MANUAL_INCREMENTAL,
        // REFRESH ... RANGE of a MANUAL view over all the days
        MANUAL_RANGE
    }

    // Whether the recovery of a GapInterruptionRound starts with a restart, and when.
    private enum Restart {
        NONE,
        // once the view's WAL applied the transactions of the interrupted refresh
        AFTER_VIEW_WAL_APPLY,
        // before the view's WAL applies them
        BEFORE_VIEW_WAL_APPLY
    }

    // A round of testRandomFailureBetweenGapCommitsRecoversUninterruptedRows(), and the model of its rows and states. A
    // DAY base of 4 to 14 days from 2024-01-01: base txn 1 writes a row into some of the days, priced as the day; base
    // txn 2 drops some of these, whose rows the views keep; base txn 3, a late commit, writes ten times the price into
    // some of the days, which brings back the partitions of dropped ones. A refresh of the late commit, of the drawn kind,
    // fails right after one of its gap commits, and the drawn recovery follows.
    // A refresh commits what it recomputed before a gap, a run of days without a base partition strictly inside the days
    // it spans, when the view holds rows in the gap, that is when the gap holds a dropped day. The incremental refresh of
    // the late commit spans its first to its last late day, a user RANGE over all the days the base's first to last
    // partition. The round throws right after the commit before a gap of the late commit's incremental refresh, which
    // lies between two late days: every refresh kind commits before it, and the rows after the interruption differ from
    // the rows before the refresh and after it.
    private static class GapInterruptionRound {
        // the first days of the gaps that the incremental refresh of the late commit commits before
        private final IntList incrementalGapStarts = new IntList();
        // the first days of the gaps that the refresh under test commits before
        private final IntList refreshGapStarts = new IntList();
        private int dayCount;
        private Failure failure;
        // by day, from 1: whether base txn 2 dropped the day's partition
        private boolean[] isDropped;
        // by day, from 1: whether the late commit wrote into the day
        private boolean[] isLate;
        private boolean isOneBucketStep;
        private boolean isParallelSql;
        // by day, from 1: whether base txn 1 wrote into the day
        private boolean[] isWritten;
        private boolean isZeroRetryBudget;
        private int layoutDraws;
        private Outcome outcome;
        private RecoveryAction recoveryAction;
        private RefreshKind refreshKind;
        private Restart restart;
        // the number, from 1, of the throw gap among the gaps that the refresh under test commits before
        private int throwAt;
        // the first day of the gap after whose commit the failure interrupts the refresh
        private int throwGapStart;

        // Draws a round: the refresh step, the retry budget, parallel SQL, the refresh kind, the layout of the days, the
        // throw gap, the failure and the recovery, in this order.
        private static GapInterruptionRound draw(Rnd rnd) {
            final GapInterruptionRound round = new GapInterruptionRound();
            round.isOneBucketStep = rnd.nextBoolean();
            round.isZeroRetryBudget = rnd.nextBoolean();
            round.isParallelSql = rnd.nextBoolean();
            round.refreshKind = RefreshKind.values()[rnd.nextInt(RefreshKind.values().length)];
            do {
                round.layoutDraws++;
                round.dayCount = 4 + rnd.nextInt(11);
                round.isWritten = new boolean[round.dayCount + 1];
                round.isDropped = new boolean[round.dayCount + 1];
                round.isLate = new boolean[round.dayCount + 1];
                for (int d = 1; d <= round.dayCount; d++) {
                    round.isWritten[d] = rnd.nextDouble() < 0.85;
                    round.isDropped[d] = round.isWritten[d] && rnd.nextDouble() < 0.6;
                    round.isLate[d] = rnd.nextDouble() < 0.3;
                }
                round.collectGapStarts(false, true, round.incrementalGapStarts);
            } while (round.incrementalGapStarts.size() == 0);
            round.collectGapStarts(round.isRange(), true, round.refreshGapStarts);
            round.throwGapStart = round.incrementalGapStarts.getQuick(rnd.nextInt(round.incrementalGapStarts.size()));
            round.throwAt = round.refreshGapStarts.indexOf(round.throwGapStart, 0, round.refreshGapStarts.size()) + 1;
            round.failure = Failure.values()[rnd.nextInt(Failure.values().length)];
            round.outcome = round.computeOutcome();
            round.drawRecovery(rnd);
            return round;
        }

        private static String day(int day) {
            return "2024-01-" + (day < 10 ? "0" : "") + day;
        }

        @Override
        public String toString() {
            // W written, D written and dropped, - not written, + late
            final StringBuilder sink = new StringBuilder("days=[");
            for (int d = 1; d <= dayCount; d++) {
                sink.append(d > 1 ? " " : "").append(d).append(':').append(isWritten[d] ? (isDropped[d] ? 'D' : 'W') : '-');
                if (isLate[d]) {
                    sink.append('+');
                }
            }
            return sink.append("], layoutDraws=").append(layoutDraws)
                    .append(", refresh=").append(refreshKind)
                    .append(", refreshGapStarts=").append(refreshGapStarts)
                    .append(", incrementalGapStarts=").append(incrementalGapStarts)
                    .append(", throwAt=").append(throwAt)
                    .append(", failure=").append(failure)
                    .append(", oneBucketStep=").append(isOneBucketStep)
                    .append(", zeroRetryBudget=").append(isZeroRetryBudget)
                    .append(", parallelSql=").append(isParallelSql)
                    .append(", outcome=").append(outcome)
                    .append(", restart=").append(restart)
                    .append(", recovery=").append(recoveryAction)
                    .toString();
        }

        // Collects the first day of each gap, with view rows or without, inside the days that a refresh spans: a run of
        // days without a base partition strictly between the first and the last of them. A gap holds view rows when it
        // holds a dropped day: the refresh commits before such a gap, and joins the others to the days around them. The
        // incremental refresh of the late commit spans its first to its last late day, a user RANGE over all the days
        // the base's first to last partition. Day 0 stands for no day.
        private void collectGapStarts(boolean isRange, boolean hasViewRows, IntList gapStarts) {
            gapStarts.clear();
            int firstDay = 0;
            int lastDay = 0;
            for (int d = 1; d <= dayCount; d++) {
                if (isRange ? hasPartition(d) : isLate[d]) {
                    firstDay = firstDay == 0 ? d : firstDay;
                    lastDay = d;
                }
            }
            int gapStart = 0;
            boolean isGapWithViewRows = false;
            for (int d = firstDay + 1; d <= lastDay; d++) {
                if (!hasPartition(d)) {
                    if (gapStart == 0) {
                        gapStart = d;
                        isGapWithViewRows = false;
                    }
                    isGapWithViewRows |= isDropped[d];
                } else if (gapStart > 0) {
                    if (isGapWithViewRows == hasViewRows) {
                        gapStarts.add(gapStart);
                    }
                    gapStart = 0;
                }
            }
        }

        // How the interrupted refresh ends, as MatViewRefreshJob.insertAsSelect() and its callers handle the failure.
        private Outcome computeOutcome() {
            // the refresh retries in the call: with a halved step, while the step spans more than one bucket, or with its
            // SQL compiled again, either while it has retries left
            if (failure == Failure.OUT_OF_MEMORY && !isOneBucketStep && !isZeroRetryBudget
                    || failure == Failure.STALE_REFERENCE && !isZeroRetryBudget) {
                return Outcome.COMPLETED;
            }
            if (isRange()) {
                return failure == Failure.SHUTDOWN ? Outcome.SHUTDOWN : Outcome.RANGE_ERROR;
            }
            return switch (failure) {
                case NON_RETRIABLE, CANCEL -> Outcome.INVALID;
                case RETRIABLE, OUT_OF_MEMORY -> Outcome.RETRYING;
                case STALE_REFERENCE -> Outcome.DEFERRED;
                case SHUTDOWN -> Outcome.SHUTDOWN;
            };
        }

        // Draws one of the recoveries of the outcome: a restart or none, and an action after it.
        private void drawRecovery(Rnd rnd) {
            restart = Restart.NONE;
            recoveryAction = RecoveryAction.NONE;
            switch (outcome) {
                case COMPLETED -> {
                }
                case INVALID -> {
                    restart = Restart.values()[rnd.nextInt(Restart.values().length)];
                    recoveryAction = RecoveryAction.RESUME;
                }
                case RETRYING -> {
                    switch (rnd.nextInt(4)) {
                        case 0 -> recoveryAction = RecoveryAction.TIMER_REDRIVE;
                        case 1 -> restart = Restart.AFTER_VIEW_WAL_APPLY;
                        case 2 -> restart = Restart.BEFORE_VIEW_WAL_APPLY;
                        default -> recoveryAction = RecoveryAction.INCREMENTAL;
                    }
                }
                case RANGE_ERROR -> {
                    final int index = rnd.nextInt(Restart.values().length + 1);
                    if (index < Restart.values().length) {
                        restart = Restart.values()[index];
                        recoveryAction = RecoveryAction.RANGE_RERUN;
                    } else {
                        recoveryAction = RecoveryAction.INCREMENTAL;
                    }
                }
                case DEFERRED -> {
                    switch (rnd.nextInt(3)) {
                        case 0 -> recoveryAction = RecoveryAction.NEXT_DRAIN;
                        case 1 -> restart = Restart.AFTER_VIEW_WAL_APPLY;
                        default -> restart = Restart.BEFORE_VIEW_WAL_APPLY;
                    }
                }
                // Only a restart refreshes the view again, an IMMEDIATE one. A user then runs a RANGE again, or the
                // incremental refresh.
                case SHUTDOWN -> {
                    restart = rnd.nextBoolean() ? Restart.AFTER_VIEW_WAL_APPLY : Restart.BEFORE_VIEW_WAL_APPLY;
                    if (isRange()) {
                        recoveryAction = rnd.nextBoolean() ? RecoveryAction.RANGE_RERUN : RecoveryAction.INCREMENTAL;
                    }
                }
            }
        }

        // The partitions that base txn 2 drops, for DROP PARTITION LIST.
        private String droppedPartitions() {
            final StringBuilder partitions = new StringBuilder();
            for (int d = 1; d <= dayCount; d++) {
                if (isDropped[d]) {
                    partitions.append(partitions.isEmpty() ? "'" : ", '").append(day(d)).append('\'');
                }
            }
            return partitions.toString();
        }

        private boolean hasPartition(int day) {
            return isWritten[day] && !isDropped[day] || isLate[day];
        }

        private boolean isRange() {
            return refreshKind == RefreshKind.MANUAL_RANGE;
        }

        // The error of a failed user RANGE that the view reports once it caught up: the incremental refresh after the
        // failed RANGE keeps it, while a RANGE that succeeds and a restart clear it.
        private String lastRefreshError() {
            return outcome == Outcome.RANGE_ERROR && recoveryAction == RecoveryAction.INCREMENTAL ? failureMessage(failure, throwAt) : "";
        }

        // The rows of the late commit, base txn 3: ten times the price, at 00:20, from the last day back.
        private String lateRows() {
            final StringBuilder rows = new StringBuilder();
            for (int d = dayCount; d > 0; d--) {
                if (isLate[d]) {
                    appendRow(rows, 10 * d, day(d) + "T00:20:00.000000Z");
                }
            }
            return rows.toString();
        }

        // A user RANGE over all the days.
        private String rangeRefreshSql() {
            return "REFRESH MATERIALIZED VIEW price_1h RANGE FROM '2024-01-01T00:00:00.000000Z' TO '" + day(dayCount + 1) + "T00:00:00.000000Z'";
        }

        // The commits before a gap that the interrupted run makes: those up to the throw gap's, and then all of them
        // again when the refresh retries in the call.
        private int seamCalls() {
            return outcome == Outcome.COMPLETED ? throwAt + refreshGapStarts.size() : throwAt;
        }

        // The view's rows, in the buckets at 00:00: ten times the price on the late days before the given day, and the
        // price on the other days that base txn 1 wrote, dropped or not.
        private String viewRows(int lateBeforeDay) {
            final StringBuilder rows = new StringBuilder("ts\tsym\tprice\n");
            for (int d = 1; d <= dayCount; d++) {
                final int price = isLate[d] && d < lateBeforeDay ? 10 * d : isWritten[d] ? d : 0;
                if (price > 0) {
                    rows.append(day(d)).append("T00:00:00.000000Z\ta\t").append(price).append(".0\n");
                }
            }
            return rows.toString();
        }

        // The rows of base txn 1: the price of a day is the day, at 00:10.
        private String writtenRows() {
            final StringBuilder rows = new StringBuilder();
            for (int d = 1; d <= dayCount; d++) {
                if (isWritten[d]) {
                    appendRow(rows, d, day(d) + "T00:10:00.000000Z");
                }
            }
            return rows.toString();
        }
    }
}
