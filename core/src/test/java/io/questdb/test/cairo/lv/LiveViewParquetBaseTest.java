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

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.lv.LiveViewCheckpointLayout;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.lv.LiveViewRefreshStats;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.engine.EmptyTableRecordCursor;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.table.PageFrameRecordCursorFactory;
import io.questdb.griffin.engine.table.PageFrameRecordCursorImpl;
import io.questdb.mp.WorkerPoolConfiguration;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.std.LongList;
import io.questdb.std.str.Path;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * A SEED live view reads base partitions through a page-frame cursor. When
 * those partitions are parquet and the view carries a WHERE clause, the filter is
 * pushed down to the parquet row-group level, so a fully non-matching row group is
 * pruned before the scan yields any of its rows. Each turn of the seed sweep re-opens
 * the scan at the last row the sweep fed and skips the rows there it fed; that skip
 * must land on the same row the pruned scan next yields, or the sweep re-reads
 * already-consumed rows (double-counted output), and it must read only the rows at
 * that timestamp, not the whole swept prefix again. This suite pins both.
 */
public class LiveViewParquetBaseTest extends AbstractLiveViewTest {
    // x is the row's number on every third row and minus it on the others.
    private static final String ONE_IN_THREE_POSITIVE = "CASE WHEN {n} % 3 = 0 THEN {n} ELSE -{n} END";
    // The base rows of the seed turn cases, in timestamp order: day of January 2026, second of the
    // day, symbol and value. Day one holds only rows the WHERE i > 0 rejects, a row group its
    // pushdown prunes whole. Three rows tie at 2026-01-02T00:00:03, all passing, and three at
    // 2026-01-03T00:00:01, with a rejected one between the two passing ones. Days one to three are
    // the ones the parquet cases convert.
    private static final SeedTurnRow[] SEED_TURN_ROWS = {
            new SeedTurnRow(1, 0, "a", -1),
            new SeedTurnRow(1, 1, "b", -2),
            new SeedTurnRow(1, 2, "a", -3),
            new SeedTurnRow(2, 0, "a", 10),
            new SeedTurnRow(2, 1, "b", -1),
            new SeedTurnRow(2, 2, "a", 11),
            new SeedTurnRow(2, 3, "a", 12),
            new SeedTurnRow(2, 3, "b", 13),
            new SeedTurnRow(2, 3, "c", 14),
            new SeedTurnRow(2, 4, "c", -5),
            new SeedTurnRow(2, 5, "b", 15),
            new SeedTurnRow(3, 0, "a", -7),
            new SeedTurnRow(3, 1, "b", 16),
            new SeedTurnRow(3, 1, "a", -8),
            new SeedTurnRow(3, 1, "c", 17),
            new SeedTurnRow(4, 0, "a", 18),
            new SeedTurnRow(4, 1, "b", -9),
            new SeedTurnRow(4, 2, "c", 19)
    };
    private static final String SEED_TURN_SELECT = "SELECT ts, sym, i, sum(i) OVER (PARTITION BY sym ORDER BY ts "
            + "ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS v FROM base";

    @Before
    public void pinClockBelowTestData() {
        setCurrentMicros(0L);
    }

    @Test
    public void testDropStopsActiveRebuildDrivers() throws Exception {
        assertRebuildStops(false);
    }

    @Test
    public void testEngineShutdownStopsActiveRebuildDrivers() throws Exception {
        assertRebuildStops(true);
    }

    @Test
    public void testParallelSeedAndRebuildAcrossStorageFormats() throws Exception {
        assertSeedAndRebuildDrivers(4, false);
    }

    @Test
    public void testMemoryLimitedSeedAndRebuildAcrossStorageFormats() throws Exception {
        assertSeedAndRebuildDrivers(4, true);
    }

    @Test
    public void testSingleSlotSeedAndRebuildAcrossStorageFormats() throws Exception {
        assertSeedAndRebuildDrivers(1, false);
    }

    @Test
    public void testActiveDedupNativeToParquetModeFlipDoesNotReplayHistory() throws Exception {
        assertActiveDedupFormatModeFlips(false);
    }

    @Test
    public void testActiveDedupParquetToNativeModeFlipDoesNotReplayHistory() throws Exception {
        assertActiveDedupFormatModeFlips(true);
    }

    @Test
    public void testSeedOverMixedParquetNativeBaseMatchesRecompute() throws Exception {
        // A base with a leading run of parquet partitions (some fully pruned by the
        // WHERE) followed by native partitions. Exercises the skip walk crossing the
        // parquet/native boundary mid-sweep.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            // Days 1-3 all i <= 0 (each a fully non-matching row group), days 4-6 mixed.
            final StringBuilder sb = new StringBuilder("INSERT INTO base (ts, sym, i) VALUES ");
            int total = 0;
            for (int day = 1; day <= 6; day++) {
                int rows = 2 + (day % 3);
                for (int r = 0; r < rows; r++) {
                    if (total > 0) {
                        sb.append(", ");
                    }
                    long iv = day <= 3 ? -(r + 1) : ((r % 2 == 0) ? (day * 10 + r) : -(r + 1));
                    sb.append("('2026-01-0").append(day).append("T00:00:0").append(r).append(".000000Z', '")
                            .append(r % 2 == 0 ? "a" : "b").append("', ").append(iv).append(")");
                    total++;
                }
            }
            execute(sb.toString());
            drainWalQueue();
            // Convert days 1-4 to parquet (days 1-3 fully pruned, day 4 partially).
            execute("ALTER TABLE base CONVERT PARTITION TO PARQUET WHERE ts < '2026-01-05'");
            drainWalQueue();

            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " +
                    "SELECT ts, sym, i, sum(i) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS v " +
                    "FROM base WHERE i > 0");

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
            }
            drainWalQueue();

            TestUtils.assertSqlCursors(
                    engine,
                    sqlExecutionContext,
                    "(SELECT ts, sym, i, sum(i) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS v FROM base WHERE i > 0) ORDER BY 1, 2",
                    "(lv) ORDER BY 1, 2",
                    LOG,
                    true
            );
            assertNoRefreshFaults("lv");
            execute("DROP LIVE VIEW lv");
            execute("DROP TABLE base");
        });
    }

    @Test
    public void testSeedOverParquetBaseMatchesRecompute() throws Exception {
        // A small per-turn budget forces the seed to resume with skipRows()
        // many times over a base whose leading partitions are fully pruned by the
        // WHERE. Before the fix the pruned rows were counted by the skip, landing it
        // short and duplicating rows in the view.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            // Days 1-4: all i <= 0 (each a fully non-matching row group). Days 5-9: all i > 0.
            final StringBuilder sb = new StringBuilder("INSERT INTO base (ts, sym, i) VALUES ");
            int total = 0;
            for (int day = 1; day <= 9; day++) {
                int rows = 2 + (day % 3);
                for (int r = 0; r < rows; r++) {
                    if (total > 0) {
                        sb.append(", ");
                    }
                    long iv = day <= 4 ? -(r + 1) : (day * 10 + r + 1);
                    sb.append("('2026-01-0").append(day).append("T00:00:0").append(r).append(".000000Z', '")
                            .append(r % 2 == 0 ? "a" : "b").append("', ").append(iv).append(")");
                    total++;
                }
            }
            execute(sb.toString());
            drainWalQueue();
            // Convert all settled partitions (days 1-8) to parquet before CREATE.
            execute("ALTER TABLE base CONVERT PARTITION TO PARQUET WHERE ts < '2026-01-09'");
            drainWalQueue();

            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " +
                    "SELECT ts, sym, i, sum(i) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 5 PRECEDING AND CURRENT ROW) AS v " +
                    "FROM base WHERE i > 0");

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
            }
            drainWalQueue();

            TestUtils.assertSqlCursors(
                    engine,
                    sqlExecutionContext,
                    "(SELECT ts, sym, i, sum(i) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 5 PRECEDING AND CURRENT ROW) AS v FROM base WHERE i > 0) ORDER BY 1, 2",
                    "(lv) ORDER BY 1, 2",
                    LOG,
                    true
            );
            assertNoRefreshFaults("lv");
            execute("DROP LIVE VIEW lv");
            execute("DROP TABLE base");
        });
    }

    @Test
    public void testFilteredSeedOverNativeSkipsOnlyTheRowsAtTheLastFedTimestamp() throws Exception {
        assertSeedTurnsSkipOnlyTheRowsAtTheLastFedTimestamp(false, true);
    }

    @Test
    public void testFilteredSeedOverParquetSkipsOnlyTheRowsAtTheLastFedTimestamp() throws Exception {
        // The case that read the whole swept prefix again on every turn: the pushdown of the WHERE
        // prunes day one's row group, and a skip of the rows the sweep consumed walked the pruned
        // scan row by row from the view's lower bound.
        assertSeedTurnsSkipOnlyTheRowsAtTheLastFedTimestamp(true, true);
    }

    @Test
    public void testUnfilteredSeedOverNativeSkipsOnlyTheRowsAtTheLastFedTimestamp() throws Exception {
        assertSeedTurnsSkipOnlyTheRowsAtTheLastFedTimestamp(false, false);
    }

    @Test
    public void testUnfilteredSeedOverParquetSkipsOnlyTheRowsAtTheLastFedTimestamp() throws Exception {
        assertSeedTurnsSkipOnlyTheRowsAtTheLastFedTimestamp(true, false);
    }

    @Test
    public void testFilteredSeedRestartInsideTieGroupStartingMidPrunedParquetRowGroup() throws Exception {
        // 50 rows at 06:00 share the pruned first row group with tie rows 1 to 50, so the tie group starts inside
        // it. The first turn reads tie rows 51 to 150, all of row group 1, and 251 to 267 of row group 3: it feeds
        // their 34 and 6 rows WHERE x > 0 passes and seals the root there. Its first fed row is the first row the
        // scan yields, so the sweep counts the rows it reads from there and runs the filter again over none. The
        // resume counts the root's rows as the pruned scan yields them: none below the timestamp, where the base holds
        // 50, and 117 at it, where 267 sit through the root's last one, 217 of them from the first one the scan
        // yields, and 67 once the two pruned row groups they reach are taken out whole.
        assertFilteredSeedRestartInsideTieGroupWithPrunedParquetRowGroups(50, 117, 0, 177);
    }

    @Test
    public void testFilteredSeedRestartInsideTieGroupWithPrunedParquetRowGroups() throws Exception {
        // The tie group starts the partition and its pruned first row group. The first turn reads rows 101 to 200 and
        // 301 to 321, the ones the pruned scan yields there: it feeds the 33 rows of row group 1 that WHERE x > 0
        // passes and the first 7 of row group 3, and seals the root there. Its first fed row follows a rejected one,
        // so the second turn runs the filter again over those 121 rows to count them. The resume counts the root's
        // rows as the pruned scan yields them: 121, where the rows at the timestamp through the root's last one
        // number 321 from the first one and 221 from the first one the scan yields.
        assertFilteredSeedRestartInsideTieGroupWithPrunedParquetRowGroups(0, 121, 121, 176);
    }

    @Test
    public void testFilteredSeedTieGroupInMultiFrameNativePartitionNextToParquet() throws Exception {
        // The case below with page frames of 16 to 64 rows: the 500 rows at one timestamp span eight native frames,
        // and the turns' skips pass whole ones under the pushdown.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 16);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 64);
        assertFilteredSeedTieGroupInNativePartitionNextToParquet();
    }

    @Test
    public void testFilteredSeedTieGroupInNativePartitionNextToParquet() throws Exception {
        // 2026-01-01 is a parquet partition of 20 rows WHERE x > 0 rejects, one row group its pushdown prunes, and
        // 2026-01-02 a native one holding 500 rows at one timestamp. The pushdown stays on over the native
        // partition, where the turns' skips pass the frames they skip by their row counts, without the filter.
        assertFilteredSeedTieGroupInNativePartitionNextToParquet();
    }

    @Test
    public void testFilteredSeedTieGroupInNativeWithoutPushdown() throws Exception {
        assertFilteredSeedTieGroupWithoutPushdown(false);
    }

    @Test
    public void testFilteredSeedTieGroupInParquetUnderPushdown() throws Exception {
        // 1_000 rows at one timestamp in a parquet partition under WHERE x > 0, which the scan pushes down to the
        // partition's row groups and prunes none of: the turns' skips pass the frames they skip by their row
        // counts, without the filter.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 10);
        assertMemoryLeak(() -> {
            createTieBaseOverTwoDays(ONE_IN_THREE_POSITIVE, true);
            assertTieSeedMatchesModel(" WHERE x > 0", x -> true, x -> x > 0, " WHERE x > 0", 10);
        });
    }

    @Test
    public void testFilteredSeedTieGroupInParquetWithoutPushdown() throws Exception {
        assertFilteredSeedTieGroupWithoutPushdown(true);
    }

    @Test
    public void testFilteredSeedTieGroupSpansParquetRowGroups() throws Exception {
        // Row groups of 100 rows: the turns' skips over 1_000 rows at one timestamp pass whole row groups by their
        // metadata and land inside one.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 10);
        assertMemoryLeak(() -> {
            createTieBaseOverTwoDays("{n}", true);
            assertTieSeedMatchesModel(" WHERE test_latched_counter()", x -> true, x -> x % 3 == 0, " WHERE x % 3 = 0", 10);
        });
    }

    @Test
    public void testFilteredSeedTieGroupStartingInsideKeptParquetRowGroup() throws Exception {
        // 50 rows at 06:00 share the first row group, which the pushdown keeps, with tie rows 1 to 50. A turn re-opens
        // the scan at the tie's timestamp, so its first frame starts at the row group's 51st row, and its skip passes
        // that frame and the row groups the pushdown keeps after it by their row counts.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 10);
        assertMemoryLeak(() -> {
            createTieBaseWithPrunedRowGroups(50, false);
            // The scan yields every row whose x is above 1_000 by its absolute value: those at 06:00 and on 2026-01-02.
            // Tie row n, whose x is n by its absolute value, sits at row n + 49 of 2026-01-01, in row group
            // (n + 49) / 100, which the pushdown keeps when it is even.
            assertTieSeedMatchesModel(
                    " WHERE x > 0",
                    x -> Math.abs(x) > 1_000 || (Math.abs(x) + 49) / 100 % 2 == 0,
                    x -> x > 0,
                    " WHERE x > 0",
                    10
            );
        });
    }

    @Test
    public void testFilteredSeedTieGroupWithPrunedParquetRowGroups() throws Exception {
        // Ten row groups of 100 rows at one timestamp, every other one holding only rows WHERE x > 0 rejects, which
        // the pushdown prunes: the turns' skips count only the rows the scan yields.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 10);
        assertMemoryLeak(() -> {
            createTieBaseWithPrunedRowGroups(0, false);
            assertTieSeedMatchesModel(" WHERE x > 0", LiveViewParquetBaseTest::isInUnprunedRowGroup, x -> x > 0, " WHERE x > 0", 10);
        });
    }

    @Test
    public void testLimitWhereSkipOverParquetIsStable() throws Exception {
        // A plain LIMIT lo,hi with a pushdown-filterable WHERE over a parquet base
        // routes skipRows() through the filtered cursor's row-by-row path, so it was
        // already correct; this locks that no regression sneaks into that path.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, i LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base (ts, i) VALUES " +
                    "('2026-01-01T00:00:00.000000Z', -5), ('2026-01-01T00:00:01.000000Z', -3), " +
                    "('2026-01-02T00:00:00.000000Z', 10), ('2026-01-02T00:00:01.000000Z', 20), " +
                    "('2026-01-02T00:00:02.000000Z', 30), ('2026-01-03T00:00:00.000000Z', -1), " +
                    "('2026-01-03T00:00:01.000000Z', 40), ('2026-01-03T00:00:02.000000Z', 50)");
            drainWalQueue();
            execute("ALTER TABLE base CONVERT PARTITION TO PARQUET WHERE ts < '2026-01-03'");
            drainWalQueue();

            // 5 matching rows: 10, 20, 30, 40, 50. Skip 2 -> 30, 40, 50.
            assertQuery("SELECT i FROM base WHERE i > 0 LIMIT 2,5")
                    .noLeakCheck()
                    .returns("i\n30\n40\n50\n");
            execute("DROP TABLE base");
        });
    }

    @Test
    public void testSeedSkipCostFailsASkipOnAnotherCursor() {
        // A skip by count on a cursor other than the base scan's page-frame cursor, such as a wrapper whose skipRows()
        // walks the rows, costs what the recorder cannot read, so the recorder fails it.
        final LiveViewSeedSkipCost seedSkipCost = new LiveViewSeedSkipCost();
        seedSkipCost.accept(EmptyTableRecordCursor.INSTANCE);
        final AssertionError error = Assert.assertThrows(AssertionError.class, seedSkipCost::assertSkipsReadNoRow);
        Assert.assertEquals(
                "seed skip by count 1 of 1 ran on " + EmptyTableRecordCursor.class.getName()
                        + ", not on the base scan's page-frame cursor",
                error.getMessage()
        );
    }

    @Test
    public void testSeedSkipCostPassesASkipByCountAndFailsAWalkInNative() throws Exception {
        // A native partition decodes no frame, so only the rows the walk yields through hasNext() tell it from the skip.
        assertSeedSkipCostPassesASkipByCountAndFailsAWalk(false, 100);
    }

    @Test
    public void testSeedSkipCostPassesASkipByCountAndFailsAWalkInOneParquetRowGroup() throws Exception {
        // Row groups of the server's default size: the 1_000 rows at TIE_TS fit in one, which a walk decodes as the
        // skip by count does, so only the rows the walk yields through hasNext() tell it from the skip.
        assertSeedSkipCostPassesASkipByCountAndFailsAWalk(true, 100_000);
    }

    @Test
    public void testSeedSkipCostPassesASkipByCountAndFailsAWalkInParquetRowGroups() throws Exception {
        assertSeedSkipCostPassesASkipByCountAndFailsAWalk(true, 100);
    }

    @Test
    public void testUnfilteredSeedTieGroupInNative() throws Exception {
        // 1_000 rows at one timestamp in a native partition and ten on 2026-01-02, ten rows a turn, without a filter:
        // every turn after the first skips the rows the turns before it fed there by their count, without reading
        // one.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 10);
        assertMemoryLeak(() -> {
            createTieBaseOverTwoDays("{n}", false);
            assertTieSeedMatchesModel("", x -> true, x -> true, "", 10);
        });
    }

    @Test
    public void testUnfilteredSeedTieGroupSpansParquetRowGroups() throws Exception {
        // The case above with 2026-01-01 a parquet partition of row groups of 100 rows: the turns' skips pass whole
        // row groups by their row counts, one at the 11th turn and all ten at the 101st, and decode only the frame
        // they land in.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 10);
        assertMemoryLeak(() -> {
            createTieBaseOverTwoDays("{n}", true);
            assertTieSeedMatchesModel("", x -> true, x -> true, "", 10);
        });
    }

    // Whether x, which is plus or minus its row's number, comes from a row group the pushdown of WHERE x > 0 keeps
    // over the layout createTieBaseWithPrunedRowGroups(0, false) writes: the even ones of 100 rows each.
    private static boolean isInUnprunedRowGroup(long x) {
        return (Math.abs(x) - 1) / 100 % 2 == 0;
    }

    private static long expectedSeedTurnFedRows(boolean isFiltered) {
        long fed = 0;
        for (SeedTurnRow row : SEED_TURN_ROWS) {
            if (!isFiltered || row.i > 0) {
                fed++;
            }
        }
        return fed;
    }

    /**
     * The base rows the seed's turns read to skip back to where the turn before them stopped, by a
     * model of the sweep's resume: each turn feeds one row and the next turn re-opens the snapshot at
     * that row's timestamp, where it reads the rows up to and including that row. A rejected row
     * there is read too when it sits ahead of it. Each fed row therefore costs its position among the
     * base rows at its timestamp, which the rows' insertion order fixes: one in-order commit keeps it.
     */
    private static long expectedSeedTurnSkippedRows(boolean isFiltered) {
        long skipped = 0;
        long groupTs = Long.MIN_VALUE;
        long groupPosition = 0;
        for (SeedTurnRow row : SEED_TURN_ROWS) {
            final long ts = row.day * 86_400L + row.second;
            groupPosition = ts == groupTs ? groupPosition + 1 : 1;
            groupTs = ts;
            if (!isFiltered || row.i > 0) {
                skipped += groupPosition;
            }
        }
        return skipped;
    }

    // The parquet frames a walk over the rows whose x is 1 to 550 left decoded, over createTieBaseOverTwoDays("{n}",
    // isParquet) with row groups of rowGroupSize rows: none on a native partition, the one row group that holds them
    // all, or the row groups the walk passed and the one it stopped in, as many of them as the pool keeps.
    private static void assertWalkDecodedFrames(boolean isParquet, int rowGroupSize, int decodedFrames) {
        if (isParquet && rowGroupSize < 550) {
            Assert.assertTrue("decoded parquet frames: " + decodedFrames, decodedFrames > 1);
        } else {
            Assert.assertEquals(isParquet ? 1 : 0, decodedFrames);
        }
    }

    // Seeds a view WHERE x > 0 over createTieBaseWithPrunedRowGroups(leadingRowCount, true), forty rows a turn, and
    // restarts it after the third turn. Only the first turn's root seals at TIE_TS, so the restart resumes from its
    // 40 rows there. rootOffset is the base rows the pruned scan yields through the root's last row, all at TIE_TS:
    // the root's offset, and the rows the first turn after the restart skips by count. refilteredRows is the rows the
    // second turn runs the filter again over, which no turn after the restart adds to, and viewRows the rows the seed
    // feeds. Every skip by count, the restart's past the pruned row groups included, reads no row of the scan and
    // decodes only the frame it lands in.
    private void assertFilteredSeedRestartInsideTieGroupWithPrunedParquetRowGroups(
            int leadingRowCount,
            long rootOffset,
            long refilteredRows,
            long viewRows
    ) throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 40);
        assertMemoryLeak(() -> {
            createTieBaseWithPrunedRowGroups(leadingRowCount, true);
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + TIE_SELECT + " WHERE x > 0");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                final LiveViewSeedSkipCost seedSkipCost = LiveViewSeedSkipCost.install(job);
                final LongList fedRowsPerTurn = new LongList();
                for (int turn = 0; turn < 3; turn++) {
                    runSeedTurn(job, "lv", fedRowsPerTurn);
                }
                final LiveViewRefreshStats stats = job.getStatsForTest();
                Assert.assertEquals(rootOffset, engine.getLiveViewRegistry().getViewInstance("lv").getSeedCheckpointDataOffset());
                Assert.assertEquals(refilteredRows, stats.get(LiveViewRefreshStats.SEED_TURN_REFILTERED_ROWS));
                engine.getLiveViewRegistry().clear();
                engine.buildViewGraphs();
                final long skippedBefore = stats.get(LiveViewRefreshStats.SEED_TURN_SKIPPED_ROWS);
                final long countedSkipsBefore = seedSkipCost.getSkipCount();
                runSeedTurn(job, "lv", fedRowsPerTurn);
                Assert.assertEquals(rootOffset, stats.get(LiveViewRefreshStats.SEED_TURN_SKIPPED_ROWS) - skippedBefore);
                Assert.assertEquals("the turn skipped the root's rows by count", 1, seedSkipCost.getSkipCount() - countedSkipsBefore);
                // The resume found the root's offset: the rows below TIE_TS it counts, none, and those at it.
                Assert.assertEquals(0, stats.get(LiveViewRefreshStats.SEED_RESUME_SHIFTED_COUNT));
                driveSeedTurns(job, "lv", fedRowsPerTurn);
                Assert.assertEquals(refilteredRows, stats.get(LiveViewRefreshStats.SEED_TURN_REFILTERED_ROWS));
                Assert.assertEquals(0, stats.get(LiveViewRefreshStats.SEED_RESUME_FALLBACK_COUNT));
                Assert.assertEquals(viewRows, engine.getLiveViewRegistry().getViewInstance("lv").getLvRowsTotal());
                seedSkipCost.assertSkipsReadNoRow();
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
            }
            assertTieViewEquals(TIE_SELECT + " WHERE x > 0");
        });
    }

    // 2026-01-01 is a parquet partition of 20 rows WHERE x > 0 rejects, one row group its pushdown prunes, 2026-01-02 a
    // native one holding 500 rows at one timestamp, and 2026-01-03 one of ten rows at another.
    private void assertFilteredSeedTieGroupInNativePartitionNextToParquet() throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 10);
        assertMemoryLeak(() -> {
            createTieBase("TIMESTAMP", "SYMBOL");
            insertTieRows("base", "2026-01-01T06:00:00.000000Z", 1, 20, "-{n}");
            insertTieRows("base", "2026-01-02T12:00:00.000000Z", 21, 500, ONE_IN_THREE_POSITIVE);
            insertTieRows("base", "2026-01-03T12:00:00.000000Z", 521, 10, "{n}");
            drainWalQueue();
            execute("ALTER TABLE base CONVERT PARTITION TO PARQUET LIST '2026-01-01'");
            drainWalQueue();
            assertTieSeedMatchesModel(" WHERE x > 0", x -> Math.abs(x) > 20, x -> x > 0, " WHERE x > 0", 10);
        });
    }

    // 1_000 rows at one timestamp on 2026-01-01 and ten on 2026-01-02, with a filter WHERE x % 3 = 0 would push down
    // to no row group, on 2026-01-01 as a native partition or as a parquet one.
    private void assertFilteredSeedTieGroupWithoutPushdown(boolean isParquet) throws Exception {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 10);
        assertMemoryLeak(() -> {
            createTieBaseOverTwoDays("{n}", isParquet);
            assertTieSeedMatchesModel(" WHERE test_latched_counter()", x -> true, x -> x % 3 == 0, " WHERE x % 3 = 0", 10);
        });
    }

    private void assertRebuildStops(boolean shutdown) throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base (ts timestamp,i long,g symbol) timestamp(ts) partition by day wal");
            execute("insert into base select (x*30000000L)::timestamp,x,'g' from long_sequence(100000)");
            drainWalQueue();
            execute("create live view lv flush every 100ms start from beginning as select ts, i, sum(i) over "
                    + "(partition by g order by ts rows 3 preceding) s from base where i%17=1 and test_latched_counter()");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                driveRefreshToQuiescence(job);
            }
            engine.getLiveViewRegistry().clear();
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            engine.releaseInactive();
            engine.closeNameRegistry();
            final boolean parallel = configuration.getSqlQueryEngine() == QueryEngine.BATCH;
            final CountDownLatch entered = new CountDownLatch(parallel ? 2 : 1);
            final CountDownLatch release = new CountDownLatch(1);
            final AtomicBoolean armed = new AtomicBoolean();
            final Set<Thread> observed = ConcurrentHashMap.newKeySet();
            final ConcurrentHashMap<Thread, AtomicInteger> rowsAfterStop = new ConcurrentHashMap<>();
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    // Arm the cancellation barrier in every driver, including those running ahead.
                    return true;
                }

                @Override
                public boolean onGet(Record rec, int count) {
                    if (armed.get()) {
                        // Let the owner run the gather startup until another driver has received work.
                        observed.add(Thread.currentThread());
                        if (parallel && observed.size() < 2) {
                            return true;
                        }
                        final AtomicInteger counter = rowsAfterStop.computeIfAbsent(Thread.currentThread(), t -> {
                            entered.countDown();
                            return new AtomicInteger();
                        });
                        TestUtils.await(release);
                        counter.incrementAndGet();
                    }
                    return true;
                }
            });
            try (CairoEngine reopened = new CairoEngine(configuration)) {
                reopened.load();
                reopened.buildViewGraphs();
                final TestWorkerPool pool = new TestWorkerPool("rebuild-stop", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
                WorkerPoolUtils.setupQueryJobs(pool, reopened, true);
                pool.start(LOG);
                final AtomicReference<Throwable> error = new AtomicReference<>();
                final LiveViewInstance view = reopened.getLiveViewRegistry().getViewInstance("lv");
                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, reopened, 4)) {
                    drainJob(job);
                    final int readers = reopened.getBusyReaderCount();
                    final long failures = view.getRefreshFaultCount();
                    removeCheckpointsDir(reopened, view);
                    view.setWindowStateDirty(true);
                    armed.set(true);
                    final Thread refresh = new Thread(() -> {
                        try {
                            job.refreshInstanceForTest(view, view.getLastProcessedSeqTxn());
                        } catch (Throwable e) {
                            error.set(e);
                        } finally {
                            Path.clearThreadLocals();
                        }
                    });
                    final Thread drop = new Thread(() -> {
                        try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(reopened, 1).with(AllowAllSecurityContext.INSTANCE)) {
                            reopened.execute("drop live view lv", ctx);
                        } catch (Throwable e) {
                            error.set(e);
                        } finally {
                            Path.clearThreadLocals();
                        }
                    });
                    refresh.start();
                    try {
                        final boolean scanning = entered.await(15, TimeUnit.SECONDS);
                        Assert.assertTrue("observed drivers " + observed + ", parked " + rowsAfterStop.keySet(), scanning);
                        if (shutdown) {
                            reopened.signalClose();
                        } else {
                            drop.start();
                            TestUtils.assertEventually(() -> Assert.assertTrue(view.getRefreshCancelledFlag().get()), 10);
                        }
                    } finally {
                        release.countDown();
                        refresh.join(30_000);
                        drop.join(30_000);
                    }
                    Assert.assertFalse(refresh.isAlive());
                    Assert.assertFalse(drop.isAlive());
                    if (error.get() != null) {
                        throw new AssertionError(error.get());
                    }
                    Assert.assertEquals(failures + 1, view.getRefreshFaultCount());
                    Assert.assertEquals(0, view.getFlushRetryCount());
                    Assert.assertFalse(view.isInvalid());
                    for (var entry : rowsAfterStop.entrySet()) {
                        Assert.assertTrue("driver " + entry.getKey() + " read " + entry.getValue() + " rows after cancellation",
                                entry.getValue().get() <= BatchRuntime.BATCH_ROW_COUNT);
                    }
                    TestUtils.assertEventually(() -> Assert.assertEquals(pool.getFiberRuntime().getRetainedFiberCount(),
                            pool.getFiberRuntime().getLiveFiberCount()));
                    Assert.assertTrue(reopened.getBusyReaderCount() <= readers);
                } finally {
                    release.countDown();
                    pool.halt();
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
                engine.reloadTableNames();
            }
        });
    }

    private void assertSeedAndRebuildDrivers(int workers, boolean memoryLimited) throws Exception {
        setCurrentMicros(0);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1_000_000);
        if (memoryLimited) {
            setProperty(PropertyKey.CAIRO_LIVE_VIEW_REFRESH_MEMORY_LIMIT_BYTES, 128L * 1024 * 1024);
        }
        assertMemoryLeak(() -> {
            execute("create table base (ts timestamp, i long, g symbol) timestamp(ts) partition by day wal");
            execute("insert into base select (x * 30000000L)::timestamp, x, ('k'||(x%3))::symbol from long_sequence(30000)");
            drainWalQueue();
            execute("alter table base convert partition to parquet where ts < '1970-01-06'");
            drainWalQueue();
            try (TableReader reader = engine.getReader(engine.verifyTableName("base"))) {
                Assert.assertEquals(11, reader.getPartitionCount());
                for (int p = 0; p < reader.getPartitionCount(); p++) {
                    Assert.assertEquals(p < 5 ? PartitionFormat.PARQUET : PartitionFormat.NATIVE, reader.getPartitionFormatFromMetadata(p));
                }
            }
            final Thread owner = Thread.currentThread();
            final Set<Thread> threads = ConcurrentHashMap.newKeySet();
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    // This probe records the set of drivers, independent of evaluation order or count.
                    return true;
                }

                @Override
                public boolean onGet(Record rec, int count) {
                    threads.add(Thread.currentThread());
                    return true;
                }
            });
            final TestWorkerPool pool = new TestWorkerPool(new WorkerPoolConfiguration() {
                @Override
                public int getFiberMaxLiveCount() {
                    return workers == 1 ? 1 : 32;
                }

                @Override
                public int getWorkerCount() {
                    return workers;
                }
            }, WorkerPoolMode.FIBER_HOST);
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start(LOG);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, workers)) {
                final String reference = "select ts, i, sum(i) over (partition by g order by ts rows 7 preceding) s "
                        + "from base where i%17=1";
                execute("create live view lv flush every 100ms start from beginning as " + reference + " and test_latched_counter()");
                final LiveViewInstance view = engine.getLiveViewRegistry().getViewInstance("lv");
                final boolean parallel = workers > 1 && !memoryLimited && configuration.getSqlQueryEngine() == QueryEngine.BATCH;
                for (int pass = 0; pass < 2; pass++) {
                    final long launches = pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED);
                    threads.clear();
                    if (pass == 0) {
                        driveSeedToCompletion(job, "lv");
                    } else {
                        // Drive the normal recovery of a view whose live window needs a full rebuild.
                        removeCheckpointsDir(engine, view);
                        view.setWindowStateDirty(true);
                        job.refreshInstanceForTest(view, view.getLastProcessedSeqTxn());
                        Assert.assertFalse(view.isWindowStateDirty());
                        Assert.assertTrue("rebuild must scan the entire mixed-format base", view.getO3ReplayScanRows() >= 30_000);
                    }
                    if (parallel) {
                        Assert.assertTrue("filter executed by " + threads, threads.size() > 1);
                        Assert.assertTrue(pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED) > launches);
                    } else {
                        Assert.assertEquals(Set.of(owner), threads);
                        Assert.assertEquals(launches, pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED));
                    }
                    assertSqlCursors(reference, "select * from lv");
                    assertNoRefreshFaults("lv");
                }
            } finally {
                pool.halt();
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    // 1_000 rows at TIE_TS, whose x is their row number, and ten on 2026-01-02 under a view without a filter, with
    // 2026-01-01 a parquet partition of row groups of rowGroupSize rows when isParquet. Each case runs on the view's
    // own base scan, opened at TIE_TS and rewound as a seed turn opens it, and lands on the row whose x is 551. A skip
    // by count of 550 rows yields no row through hasNext(), walks none inside skipRows() and decodes only the parquet
    // frame it lands in, which the recorder passes. A skip of 549 rows from the row whose x is 1, on a scan whose
    // frames an ordinary walk left cached, makes skipRows() walk them, the walk a skip that regressed would take: the
    // rows yielded through hasNext() read 0 once it lands, and over native frames or one row group it decodes no more
    // than the skip by count, so the recorder fails it by the rows skipRows() reports it walked. A skip by count from
    // the top of that scan walks none again, which the recorder passes. On a fresh scan, 550 calls of hasNext(), the
    // walk a seed turn that regressed would take around the skip, yield those rows, which the recorder fails too.
    private void assertSeedSkipCostPassesASkipByCountAndFailsAWalk(boolean isParquet, int rowGroupSize) throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, rowGroupSize);
        assertMemoryLeak(() -> {
            createTieBaseOverTwoDays("{n}", isParquet);
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + TIE_SELECT);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                // The seed compiles the view's plan, whose base scan the seed turns open.
                driveSeedTurns(job, "lv", new LongList());
                final PageFrameRecordCursorFactory scanFactory = engine.getLiveViewRegistry().getViewInstance("lv")
                        .getCompiledPlan()
                        .getPageFrameFactory();
                final int xIndex = scanFactory.getMetadata().getColumnIndex("x");
                final long tieTs = MicrosTimestampDriver.floor(TIE_TS);
                final LiveViewSeedSkipCost seedSkipCost = new LiveViewSeedSkipCost();
                final RecordCursor.Counter rowCount = new RecordCursor.Counter();
                try (RecordCursor cursor = scanFactory.getCursorFromTimestamp(sqlExecutionContext, tieTs)) {
                    final PageFrameRecordCursorImpl scan = (PageFrameRecordCursorImpl) cursor;
                    scan.toTop();
                    rowCount.set(550);
                    scan.skipRows(rowCount, RecordCursor.UNBOUNDED_ROW_COUNT);
                    Assert.assertEquals(0, rowCount.get());
                    Assert.assertEquals(0, scan.getRowsProducedSinceSkip());
                    Assert.assertEquals(0, scan.getRowsSkippedRowByRow());
                    Assert.assertEquals(isParquet ? 1 : 0, scan.getFrameMemoryPool().getCachedFrameCount());
                    seedSkipCost.accept(scan);
                    seedSkipCost.assertSkipsReadNoRow(1);
                    Assert.assertTrue(scan.hasNext());
                    Assert.assertEquals(551, scan.getRecord().getLong(xIndex));
                    Assert.assertEquals(1, scan.getRowsProducedSinceSkip());
                }
                try (RecordCursor cursor = scanFactory.getCursorFromTimestamp(sqlExecutionContext, tieTs)) {
                    final PageFrameRecordCursorImpl scan = (PageFrameRecordCursorImpl) cursor;
                    scan.toTop();
                    long walkedRows = 0;
                    while (scan.hasNext()) {
                        walkedRows++;
                    }
                    Assert.assertEquals(1_010, walkedRows);
                    // The ordinary walk's frames stay cached, and the cursor is past its first frame, so skipRows()
                    // walks the rows it skips.
                    scan.toTop();
                    Assert.assertTrue(scan.hasNext());
                    Assert.assertEquals(1, scan.getRecord().getLong(xIndex));
                    rowCount.set(549);
                    scan.skipRows(rowCount, RecordCursor.UNBOUNDED_ROW_COUNT);
                    Assert.assertEquals(0, rowCount.get());
                    Assert.assertEquals(0, scan.getRowsProducedSinceSkip());
                    Assert.assertEquals(549, scan.getRowsSkippedRowByRow());
                    final int walkDecodedFrames = scan.getFrameMemoryPool().getCachedFrameCount();
                    assertWalkDecodedFrames(isParquet, rowGroupSize, walkDecodedFrames);
                    final LiveViewSeedSkipCost walkSkipCost = new LiveViewSeedSkipCost();
                    walkSkipCost.accept(scan);
                    final AssertionError walkError = Assert.assertThrows(AssertionError.class, walkSkipCost::assertSkipsReadNoRow);
                    Assert.assertEquals(
                            "seed skip by count 1 of 1 read the base scan [rowsThroughHasNext=0, rowsSkippedRowByRow=549, "
                                    + "decodedParquetFrames=" + walkDecodedFrames + ']',
                            walkError.getMessage()
                    );
                    Assert.assertTrue(scan.hasNext());
                    Assert.assertEquals(551, scan.getRecord().getLong(xIndex));

                    // From the top, the skip drops the walk's frames and passes them by their row counts again.
                    scan.toTop();
                    rowCount.set(550);
                    scan.skipRows(rowCount, RecordCursor.UNBOUNDED_ROW_COUNT);
                    Assert.assertEquals(0, rowCount.get());
                    Assert.assertEquals(0, scan.getRowsProducedSinceSkip());
                    Assert.assertEquals(0, scan.getRowsSkippedRowByRow());
                    Assert.assertEquals(isParquet ? 1 : 0, scan.getFrameMemoryPool().getCachedFrameCount());
                    final LiveViewSeedSkipCost skipAfterWalkCost = new LiveViewSeedSkipCost();
                    skipAfterWalkCost.accept(scan);
                    skipAfterWalkCost.assertSkipsReadNoRow(1);
                    Assert.assertTrue(scan.hasNext());
                    Assert.assertEquals(551, scan.getRecord().getLong(xIndex));
                }
                try (RecordCursor cursor = scanFactory.getCursorFromTimestamp(sqlExecutionContext, tieTs)) {
                    final PageFrameRecordCursorImpl scan = (PageFrameRecordCursorImpl) cursor;
                    scan.toTop();
                    for (int row = 0; row < 550; row++) {
                        Assert.assertTrue(scan.hasNext());
                    }
                    Assert.assertEquals(550, scan.getRowsProducedSinceSkip());
                    Assert.assertEquals(0, scan.getRowsSkippedRowByRow());
                    final int decodedFrames = scan.getFrameMemoryPool().getCachedFrameCount();
                    assertWalkDecodedFrames(isParquet, rowGroupSize, decodedFrames);
                    seedSkipCost.accept(scan);
                    final AssertionError error = Assert.assertThrows(AssertionError.class, seedSkipCost::assertSkipsReadNoRow);
                    Assert.assertEquals(
                            "seed skip by count 2 of 2 read the base scan [rowsThroughHasNext=550, rowsSkippedRowByRow=0, "
                                    + "decodedParquetFrames=" + decodedFrames + ']',
                            error.getMessage()
                    );
                    Assert.assertTrue(scan.hasNext());
                    Assert.assertEquals(551, scan.getRecord().getLong(xIndex));
                }
            }
        });
    }

    private void assertSeedTurnsSkipOnlyTheRowsAtTheLastFedTimestamp(boolean isParquet, boolean isFiltered) throws Exception {
        // One row a turn: a turn that skipped every row the sweep had consumed read the swept prefix
        // again on every turn, so the seed's reads grew with the square of its rows.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final StringBuilder sb = new StringBuilder("INSERT INTO base (ts, sym, i) VALUES ");
            for (int r = 0; r < SEED_TURN_ROWS.length; r++) {
                final SeedTurnRow row = SEED_TURN_ROWS[r];
                if (r > 0) {
                    sb.append(", ");
                }
                sb.append("('2026-01-0").append(row.day).append("T00:00:0").append(row.second).append(".000000Z', '")
                        .append(row.sym).append("', ").append(row.i).append(')');
            }
            execute(sb.toString());
            drainWalQueue();
            if (isParquet) {
                execute("ALTER TABLE base CONVERT PARTITION TO PARQUET WHERE ts < '2026-01-04'");
                drainWalQueue();
            }
            final String where = isFiltered ? " WHERE i > 0" : "";
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + SEED_TURN_SELECT + where);

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                // Every turn after the first re-opens the snapshot at the row the turn before it fed.
                Assert.assertEquals(
                        expectedSeedTurnFedRows(isFiltered),
                        job.getStatsForTest().get(LiveViewRefreshStats.SEED_TURN_RESUME_COUNT)
                );
                Assert.assertEquals(
                        expectedSeedTurnSkippedRows(isFiltered),
                        job.getStatsForTest().get(LiveViewRefreshStats.SEED_TURN_SKIPPED_ROWS)
                );
            }
            drainWalQueue();

            TestUtils.assertSqlCursors(
                    engine,
                    sqlExecutionContext,
                    "(" + SEED_TURN_SELECT + where + ") ORDER BY 1, 2",
                    "(lv) ORDER BY 1, 2",
                    LOG,
                    true
            );
            assertNoRefreshFaults("lv");
            execute("DROP LIVE VIEW lv");
            execute("DROP TABLE base");
        });
    }

    private void assertActiveDedupFormatModeFlips(boolean isInitiallyParquet) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, i LONG) "
                    + "TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, sym)");
            execute("""
                    INSERT INTO base (ts, sym, i) VALUES
                    ('2026-01-01T00:00:00.000000Z', 'a', 1),
                    ('2026-01-01T00:01:00.000000Z', 'a', 2),
                    ('2026-01-02T00:00:00.000000Z', 'a', 3),
                    ('2026-01-02T00:01:00.000000Z', 'a', 4)
                    """);
            drainWalQueue();
            if (isInitiallyParquet) {
                execute("ALTER TABLE base CONVERT PARTITION TO PARQUET LIST '2026-01-01'");
                drainWalQueue();
            }

            execute("""
                    CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS
                    SELECT ts, sym, i,
                           sum(i) OVER (
                               PARTITION BY sym
                               ORDER BY ts
                               ROWS BETWEEN 3 PRECEDING AND CURRENT ROW
                           ) AS v
                    FROM base
                    WHERE i > 0
                    """);

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv");
                drainWalQueue();
                driveRefreshToQuiescence(job);

                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertNotNull(instance);
                boolean isParquet = isInitiallyParquet;
                for (int i = 0; i < 3; i++) {
                    final long faultCount = instance.getRefreshFaultCount();
                    final long replayScanRows = instance.getO3ReplayScanRows();
                    final long processedSeqTxn = instance.getLastProcessedSeqTxn();
                    isParquet = !isParquet;

                    execute("ALTER TABLE base CONVERT PARTITION TO "
                            + (isParquet ? "PARQUET" : "NATIVE")
                            + " LIST '2026-01-01'");
                    drainWalQueue();
                    driveRefreshToQuiescence(job);

                    assertQuery("SELECT ts, sym, i, v FROM lv ORDER BY ts")
                            .noLeakCheck()
                            .timestamp("ts")
                            .expectSize()
                            .returns("""
                                    ts\tsym\ti\tv
                                    2026-01-01T00:00:00.000000Z\ta\t1\t1.0
                                    2026-01-01T00:01:00.000000Z\ta\t2\t3.0
                                    2026-01-02T00:00:00.000000Z\ta\t3\t6.0
                                    2026-01-02T00:01:00.000000Z\ta\t4\t10.0
                                    """);
                    Assert.assertFalse("format conversion must not invalidate the live view", instance.isInvalid());
                    Assert.assertEquals(
                            "format conversion must not count as a refresh fault",
                            faultCount,
                            instance.getRefreshFaultCount()
                    );
                    Assert.assertEquals(
                            "format conversion must not replay retained history",
                            replayScanRows,
                            instance.getO3ReplayScanRows()
                    );
                    Assert.assertEquals(
                            "the structural transaction must be processed exactly once",
                            processedSeqTxn + 1,
                            instance.getLastProcessedSeqTxn()
                    );
                }
            }

            execute("DROP LIVE VIEW lv");
            execute("DROP TABLE base");
        });
    }

    // 1_000 rows at TIE_TS, whose x is tieXOfN, and ten on 2026-01-02, whose x is their number, with 2026-01-01 a
    // parquet partition when isParquet.
    private void createTieBaseOverTwoDays(String tieXOfN, boolean isParquet) throws Exception {
        createTieBase("TIMESTAMP", "SYMBOL");
        insertTieRows("base", TIE_TS, 1, 1_000, tieXOfN);
        insertTieRows("base", "2026-01-02T12:00:00.000000Z", 1_001, 10, "{n}");
        drainWalQueue();
        if (isParquet) {
            execute("ALTER TABLE base CONVERT PARTITION TO PARQUET LIST '2026-01-01'");
            drainWalQueue();
        }
    }

    // 1_000 rows at TIE_TS behind leadingRowCount rows at 06:00 in a parquet partition of row groups of 100 rows, and
    // ten rows on 2026-01-02 in a native one. Every other row group holds only negative x, which the pushdown of
    // WHERE x > 0 prunes, the first one too when isFirstRowGroupPruned, and the others a positive x on every third
    // row at TIE_TS.
    private void createTieBaseWithPrunedRowGroups(int leadingRowCount, boolean isFirstRowGroupPruned) throws Exception {
        createTieBase("TIMESTAMP", "SYMBOL");
        if (leadingRowCount > 0) {
            // Numbered past the other rows, so x stays unique in the table.
            insertTieRows("base", "2026-01-01T06:00:00.000000Z", 1_011, leadingRowCount, "-{n}");
        }
        insertTieRows("base", TIE_TS, 1, 1_000, "CASE WHEN ({n} + " + leadingRowCount + " - 1) / 100 % 2 = "
                + (isFirstRowGroupPruned ? 1 : 0) + " AND {n} % 3 = 0 THEN {n} ELSE -{n} END");
        insertTieRows("base", "2026-01-02T12:00:00.000000Z", 1_001, 10, "{n}");
        drainWalQueue();
        execute("ALTER TABLE base CONVERT PARTITION TO PARQUET LIST '2026-01-01'");
        drainWalQueue();
    }

    private static void removeCheckpointsDir(CairoEngine targetEngine, LiveViewInstance view) {
        try (Path dir = new Path().of(targetEngine.getConfiguration().getDbRoot())
                .concat(view.getLiveViewToken())
                .concat(LiveViewCheckpointLayout.CHECKPOINT_DIR_NAME).slash()) {
            Assert.assertTrue(targetEngine.getConfiguration().getFilesFacade().rmdir(dir));
        }
    }

    private record SeedTurnRow(int day, int second, String sym, long i) {
    }
}
