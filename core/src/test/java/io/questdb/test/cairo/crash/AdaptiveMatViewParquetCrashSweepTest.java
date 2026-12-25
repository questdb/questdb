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

package io.questdb.test.cairo.crash;

import io.questdb.PropertyKey;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.RecoveryCoordinator;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.griffin.SqlException;
import io.questdb.test.cairo.fuzz.O3ParquetPathCounts;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;

/**
 * Does a materialized view keep the days that its WAL apply creates in Parquet after a power loss at every durability
 * op, or a kill at every kill point, of that apply?
 *
 * <h3>The workload</h3>
 * A MANUAL view {@code mv} with {@code FORMAT PARQUET}, row groups of 4 rows and an index on {@code sym}, BITMAP in the
 * backfill sweep and POSTING in the others. The setup applies some statements to it, each with a save point of its own,
 * and leaves the next ones in the view's WAL. The commit phase only applies those. They are durable before the first
 * crash point, so the view must hold the same rows after every crash. The base table never changes: the refreshes bring
 * its rows into the view piece by piece.
 * <ul>
 *   <li><b>Refreshed days, power loss.</b> Applied: a refresh that creates 2024-01-02 in Parquet, then SET FORMAT
 *       NATIVE. In the WAL: a refresh that creates 2024-01-01 and updates 2024-01-02 in place, SET FORMAT PARQUET, and
 *       a refresh that creates 2024-01-03. The phase ends with a save point, which makes the days durable: on Linux
 *       with one {@code syncfs}, elsewhere file by file. Until then a crash takes the view back to the save point of
 *       SET FORMAT NATIVE, so the replay must create 2024-01-01 native, although the {@code _meta} that the crash left
 *       may say Parquet.</li>
 *   <li><b>A new day, kill.</b> The phase takes no save point, so {@code _txn} goes back to the one before it, while
 *       the files of the day stay as the kill left them. The restarted writer keeps the directory of the first commit
 *       past the save point, which only the pin of the save point before that one covers, so the replay creates the
 *       day, index included, over the files that it finds. Each sweep checks that the last replay finds them. In one
 *       sweep a refresh creates the day and the next one adds late rows in place, so those files can be longer than
 *       what the replay writes at first. In the other one an INSERT creates the first day of the empty view, and a
 *       second INSERT arrives before the restarted server applies the first one. The apply takes both as one block, so
 *       the replay writes other content.</li>
 *   <li><b>An incremental refresh, kill.</b> The phase takes no save point either. The refresh brings a late row into
 *       2024-01-03 and creates 2024-01-04. 2024-01-03 has one row group, so the apply rewrites it into a new directory,
 *       and must keep the old one, which the save point names. The commit also carries the refresh state, which the
 *       apply writes to {@code _mv.s} after {@code _txn}, so a kill can leave that file ahead of the save point. A state
 *       event of the refresh comes before that commit, which makes it the second one past the save point: the restarted
 *       writer removes the directories that it created, and the replay does not find them. The refresh has a sweep of
 *       its own because the apply skips every commit that a later refresh replaces.</li>
 * </ul>
 *
 * <h3>The oracle</h3>
 * At every crash point, after a restart that loads the view from disk: the view is valid and not suspended, a scan and
 * a lookup through the index return the rows worked out from the statements, and each day has the format that the
 * statements gave it. One more commit then updates a Parquet day that the replay wrote.
 */
public class AdaptiveMatViewParquetCrashSweepTest extends AbstractAdaptiveCrashSweepTest {
    // what the refreshes bring from the base table into each day of the view
    private static final String DAY1_ROWS = """
            2024-01-01T12:00:00.000000Z\tc\t1.0
            2024-01-01T14:00:00.000000Z\ta\t2.0
            """;
    private static final String DAY2_ROWS = """
            2024-01-02T00:00:00.000000Z\tb\t3.0
            2024-01-02T02:00:00.000000Z\ta\t4.0
            2024-01-02T04:00:00.000000Z\tc\t5.0
            2024-01-02T06:00:00.000000Z\tb\t6.0
            2024-01-02T08:00:00.000000Z\ta\t7.0
            2024-01-02T10:00:00.000000Z\tc\t8.0
            2024-01-02T12:00:00.000000Z\tb\t9.0
            2024-01-02T14:00:00.000000Z\ta\t10.0
            """;
    private static final String DAY3_ROWS = """
            2024-01-03T00:00:00.000000Z\tb\t11.0
            2024-01-03T02:00:00.000000Z\ta\t12.0
            """;
    // the last two rows of the base table: a late one of 2024-01-03, and the only one of 2024-01-04
    private static final String LATEST_ROWS = """
            2024-01-03T12:00:00.000000Z\tb\t13.0
            2024-01-04T00:00:00.000000Z\ta\t14.0
            """;
    // whether the writer opened after the last restart, before the WAL apply, kept data.parquet of leftoverDay
    private boolean hasLeftoverDay;
    // the day that the replay must create over the files that the kill left, null for none
    private String leftoverDay;
    // the view's applied transaction that the last restart found in _txn, before the WAL apply
    private long recoveredSeqTxn;
    // a statement that every restart runs before the WAL apply, null for none
    private String restartSql;

    @Test
    public void testBackfilledDaySurvivesKill() throws Exception {
        final ApplyWorkload workload = new ApplyWorkload();
        workload.indexType = "BITMAP";
        workload.appliedSqls = new String[]{"ALTER MATERIALIZED VIEW mv SET REFRESH LIMIT 1 DAY"};
        workload.pendingSqls = new String[]{
                "INSERT INTO mv VALUES ('2024-01-01T12:00:00.000000Z', 'c', 101.0), ('2024-01-01T14:00:00.000000Z', 'a', 102.0)"
        };
        restartSql = "INSERT INTO mv VALUES ('2024-01-01T13:00:00.000000Z', 'a', 103.0)";
        workload.rows = """
                2024-01-01T12:00:00.000000Z\tc\t101.0
                2024-01-01T13:00:00.000000Z\ta\t103.0
                2024-01-01T14:00:00.000000Z\ta\t102.0
                """;
        workload.days = "2024-01-01\ttrue\n";
        workload.followUpSql = "INSERT INTO mv VALUES ('2024-01-01T16:00:00.000000Z', 'a', 104.0)";
        workload.followUpRows = workload.rows + "2024-01-01T16:00:00.000000Z\ta\t104.0\n";
        workload.followUpDays = workload.days;
        leftoverDay = "2024-01-01";
        assertSurvivesKill(workload);
        Assert.assertTrue("the last replay must find data.parquet of the lost 2024-01-01", hasLeftoverDay);
    }

    @Test
    public void testIncrementallyRefreshedDaysSurviveKill() throws Exception {
        final ApplyWorkload workload = new ApplyWorkload();
        workload.appliedSqls = new String[]{
                "REFRESH MATERIALIZED VIEW mv RANGE FROM '2024-01-01T00:00:00.000000Z' TO '2024-01-03T11:59:59.999999Z'",
                // the incremental refresh starts 13 hours before the newest base row, at 2024-01-03T11:00
                "ALTER MATERIALIZED VIEW mv SET REFRESH LIMIT 13 HOURS"
        };
        workload.pendingSqls = new String[]{"REFRESH MATERIALIZED VIEW mv INCREMENTAL"};
        workload.rows = DAY1_ROWS + DAY2_ROWS + DAY3_ROWS + LATEST_ROWS;
        workload.days = "2024-01-01\ttrue\n2024-01-02\ttrue\n2024-01-03\ttrue\n2024-01-04\ttrue\n";
        workload.followUpSql = "INSERT INTO mv VALUES ('2024-01-03T04:00:00.000000Z', 'a', 101.0)";
        workload.followUpRows = DAY1_ROWS + DAY2_ROWS + DAY3_ROWS + "2024-01-03T04:00:00.000000Z\ta\t101.0\n" + LATEST_ROWS;
        workload.followUpDays = workload.days;
        assertSurvivesKill(workload);
        Assert.assertEquals("the late row must rewrite 2024-01-03", 1, workload.rewriteCount);
    }

    @Test
    public void testRefreshedDaySurvivesKill() throws Exception {
        final ApplyWorkload workload = new ApplyWorkload();
        workload.appliedSqls = new String[]{
                "REFRESH MATERIALIZED VIEW mv RANGE FROM '2024-01-01T00:00:00.000000Z' TO '2024-01-01T23:59:59.999999Z'"
        };
        workload.pendingSqls = new String[]{
                "REFRESH MATERIALIZED VIEW mv RANGE FROM '2024-01-02T04:00:00.000000Z' TO '2024-01-02T23:59:59.999999Z'",
                "REFRESH MATERIALIZED VIEW mv RANGE FROM '2024-01-02T00:00:00.000000Z' TO '2024-01-02T05:59:59.999999Z'"
        };
        workload.rows = DAY1_ROWS + DAY2_ROWS;
        workload.days = "2024-01-01\ttrue\n2024-01-02\ttrue\n";
        workload.followUpSql = "REFRESH MATERIALIZED VIEW mv RANGE FROM '2024-01-02T14:00:00.000000Z' TO '2024-01-03T11:59:59.999999Z'";
        workload.followUpRows = workload.rows + DAY3_ROWS;
        workload.followUpDays = workload.days + "2024-01-03\ttrue\n";
        leftoverDay = "2024-01-02";
        assertSurvivesKill(workload);
        Assert.assertEquals("the late rows must update 2024-01-02 in place", 1, workload.inPlaceUpdateCount);
        Assert.assertTrue("the last replay must find data.parquet of the lost 2024-01-02", hasLeftoverDay);
    }

    @Test
    public void testRefreshedDaysSurvivePowerLoss() throws Exception {
        assertRefreshedDaysSurvivePowerLoss(true);
    }

    @Test
    public void testRefreshedDaysSurvivePowerLossWithoutFsWideSyncfs() throws Exception {
        assertRefreshedDaysSurvivePowerLoss(false);
    }

    /**
     * Drops the view's definition and state and loads them from disk after recovery and before the WAL apply, as a
     * booting server does, see {@link AdaptiveMatViewBaseChangeCrashSweepTest}.
     */
    @Override
    protected void recoverAfterCrash(TableToken[] tokens) {
        simulateRestart(tokens);
        new RecoveryCoordinator(engine).recover();
        final TableToken viewToken = engine.verifyTableName("mv");
        engine.getDependentViewGraph().removeView(viewToken);
        engine.getMatViewStateStore().removeViewState(viewToken);
        engine.buildViewGraphs();
        recoveredSeqTxn = readOnDiskTxnSeqTxn(viewToken, PartitionBy.DAY);
        if (leftoverDay != null) {
            // The open removes the partition directories that nothing needs. The WAL apply reuses this writer.
            getWriter(viewToken).close();
            final File[] dirs = new File(root, viewToken.getDirName()).listFiles(dir ->
                    dir.getName().startsWith(leftoverDay) && new File(dir, TableUtils.PARQUET_PARTITION_NAME).exists());
            Assert.assertNotNull(dirs);
            hasLeftoverDay = dirs.length > 0;
        }
        if (restartSql != null) {
            try {
                execute(restartSql);
            } catch (SqlException e) {
                throw new AssertionError(e);
            }
        }
        for (TableToken token : tokens) {
            engine.notifyWalTxnRepublisher(token);
        }
        drainWalQueue();
    }

    private void assertRefreshedDaysSurvivePowerLoss(boolean isSyncfsFileSystemWide) throws Exception {
        final ApplyWorkload workload = new ApplyWorkload();
        workload.appliedSqls = new String[]{
                "REFRESH MATERIALIZED VIEW mv RANGE FROM '2024-01-02T04:00:00.000000Z' TO '2024-01-02T23:59:59.999999Z'",
                "ALTER MATERIALIZED VIEW mv SET FORMAT NATIVE"
        };
        workload.pendingSqls = new String[]{
                "REFRESH MATERIALIZED VIEW mv RANGE FROM '2024-01-01T00:00:00.000000Z' TO '2024-01-02T05:59:59.999999Z'",
                "ALTER MATERIALIZED VIEW mv SET FORMAT PARQUET",
                "REFRESH MATERIALIZED VIEW mv RANGE FROM '2024-01-03T00:00:00.000000Z' TO '2024-01-03T11:59:59.999999Z'"
        };
        workload.rows = DAY1_ROWS + DAY2_ROWS + DAY3_ROWS;
        workload.days = "2024-01-01\tfalse\n2024-01-02\ttrue\n2024-01-03\ttrue\n";
        workload.followUpSql = "REFRESH MATERIALIZED VIEW mv RANGE FROM '2024-01-03T12:00:00.000000Z' TO '2024-01-04T23:59:59.999999Z'";
        workload.followUpRows = workload.rows + LATEST_ROWS;
        workload.followUpDays = workload.days + "2024-01-04\ttrue\n";
        runSweep(isSyncfsFileSystemWide, () -> {
            final SweepResult r = forEachAdaptiveCrashPoint(workload);
            Assert.assertFalse("the cap must not truncate the sweep", r.truncated);
            Assert.assertEquals("the first crash must leave the days to the replay",
                    workload.savePointSeqTxn, r.recoveredByK()[r.firstSweptK]);
            Assert.assertEquals("the last crash must find the days in the save point",
                    workload.lastSeqTxn, r.recoveredByK()[r.lastSweptK]);
            Assert.assertEquals("the late rows must update 2024-01-02 in place", 1, workload.inPlaceUpdateCount);
        });
    }

    private void assertSurvivesKill(ApplyWorkload workload) throws Exception {
        workload.isKillSweep = true;
        runSweep(true, () -> {
            final SweepResult r = forEachKillPoint(workload);
            for (int k = r.firstSweptK; k <= r.lastSweptK; k++) {
                Assert.assertEquals("the restart must leave the day to the replay, k=" + k,
                        workload.savePointSeqTxn, r.recoveredByK()[k]);
            }
        });
    }

    private void runSweep(boolean isSyncfsFileSystemWide, TestUtils.LeakProneCode sweep) throws Exception {
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
        setProperty(PropertyKey.CAIRO_ADAPTIVE_COMMIT_GROUP_WINDOW, 0);
        // row groups of 4 rows, and thresholds that never turn an in-place update into a rewrite
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_RATIO, "1.0");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_MAX_BYTES, Long.MAX_VALUE);
        // The facade copies every file under the root over and over. A purge interval of 0 lets drainPurgeJob() delete
        // the files of a dropped view right away, or each crash point would cost more than the one before it, and small
        // pages keep the preallocated files small.
        setProperty(PropertyKey.CAIRO_WAL_PURGE_INTERVAL, 0);
        setProperty(PropertyKey.CAIRO_WAL_WRITER_DATA_APPEND_PAGE_SIZE, 64 * 1024);
        setProperty(PropertyKey.CAIRO_WRITER_DATA_INDEX_VALUE_APPEND_PAGE_SIZE, 64 * 1024);
        runWithCrashFacade(() -> {
            crashFf.modelSharedJournal = false;
            if (!isSyncfsFileSystemWide) {
                crashFf.setSyncfsFileSystemWide(false);
            }
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-01T12:10:00.000000Z', 'c', 1.0),
                    ('2024-01-01T14:10:00.000000Z', 'a', 2.0),
                    ('2024-01-02T00:10:00.000000Z', 'b', 3.0),
                    ('2024-01-02T02:10:00.000000Z', 'a', 4.0),
                    ('2024-01-02T04:10:00.000000Z', 'c', 5.0),
                    ('2024-01-02T06:10:00.000000Z', 'b', 6.0),
                    ('2024-01-02T08:10:00.000000Z', 'a', 7.0),
                    ('2024-01-02T10:10:00.000000Z', 'c', 8.0),
                    ('2024-01-02T12:10:00.000000Z', 'b', 9.0),
                    ('2024-01-02T14:10:00.000000Z', 'a', 10.0),
                    ('2024-01-03T00:10:00.000000Z', 'b', 11.0),
                    ('2024-01-03T02:10:00.000000Z', 'a', 12.0),
                    ('2024-01-03T12:10:00.000000Z', 'b', 13.0),
                    ('2024-01-04T00:10:00.000000Z', 'a', 14.0)""");
            drainWalQueue();
            sweep.run();
        });
    }

    private final class ApplyWorkload implements AdaptiveCrashWorkload {
        private String[] appliedSqls;
        // the rows of table_partitions('mv') after the apply: name, isParquet
        private String days;
        private String followUpDays;
        private String followUpRows;
        // the commit that the oracle adds
        private String followUpSql;
        private long inPlaceUpdateCount;
        private String indexType = "POSTING";
        private boolean isKillSweep;
        private long lastSeqTxn;
        private String[] pendingSqls;
        private long rewriteCount;
        // the rows of the view after the apply
        private String rows;
        private long savePointSeqTxn;
        private TableToken viewToken;

        @Override
        public void commit() {
            final O3ParquetPathCounts paths = new O3ParquetPathCounts();
            drainWalQueue();
            inPlaceUpdateCount = paths.getInPlace();
            rewriteCount = paths.getRewrite();
        }

        @Override
        public int oracle(int k, int n) throws Exception {
            try {
                assertView(rows, days);
                execute(followUpSql);
                drainWalAndMatViewQueues();
                assertView(followUpRows, followUpDays);
            } catch (Throwable th) {
                throw new AssertionError((isKillSweep ? "kill point k=" + k : "k=" + k + " (op " + phaseDurabilityOp(k) + ')')
                        + " of " + n + ": " + th.getMessage(), th);
            }
            return (int) recoveredSeqTxn;
        }

        @Override
        public TableToken[] setup(int iteration) throws Exception {
            // a save point after every apply
            setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_INTERVAL, 0);
            execute("""
                    CREATE MATERIALIZED VIEW mv REFRESH MANUAL DEFERRED AS (
                    SELECT ts, sym, max(price) AS price FROM base SAMPLE BY 1h
                    ), INDEX (sym TYPE %s) PARTITION BY DAY FORMAT PARQUET""".formatted(indexType));
            for (String sql : appliedSqls) {
                execute(sql);
                drainWalAndMatViewQueues();
            }
            viewToken = engine.verifyTableName("mv");
            savePointSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken);
            for (String sql : pendingSqls) {
                execute(sql);
                drainMatViewQueue(engine);
            }
            lastSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken);
            if (isKillSweep) {
                setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_INTERVAL, -1);
            }
            return new TableToken[]{engine.verifyTableName("base"), viewToken};
        }

        @Override
        public void teardown() throws Exception {
            execute("DROP MATERIALIZED VIEW mv");
            drainWalQueue();
            drainPurgeJob();
        }

        private void assertView(String rows, String days) throws Exception {
            Assert.assertNull("suspended", firstSuspendReason(viewToken));
            final MatViewState state = engine.getMatViewStateStore().getViewState(viewToken);
            Assert.assertFalse("the view is invalid: " + state.getInvalidationReasonForReport(), state.isInvalid());
            final String header = "ts\tsym\tprice\n";
            assertQuery("mv").noLeakCheck().timestamp("ts").expectSize().returns(header + rows);
            final StringBuilder lookupRows = new StringBuilder(header);
            rows.lines().filter(row -> row.contains("\ta\t")).forEach(row -> lookupRows.append(row).append('\n'));
            assertQuery("mv WHERE sym = 'a'").noLeakCheck().timestamp("ts")
                    .withPlanContaining("Index forward scan on: sym").returns(lookupRows);
            assertQuery("SELECT name, isParquet FROM table_partitions('mv')").noLeakCheck().noRandomAccess().expectSize()
                    .returns("name\tisParquet\n" + days);
        }
    }
}
