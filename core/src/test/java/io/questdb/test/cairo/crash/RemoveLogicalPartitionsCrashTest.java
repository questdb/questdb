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

package io.questdb.test.cairo.crash;

import io.questdb.PropertyKey;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.std.Files;
import io.questdb.std.LongList;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;

/**
 * Process-kill and power-loss crash sweeps across {@link TableWriter#removeLogicalPartitions(LongList)}.
 * Every crash point must leave the table atomically either in its pre-drop state or its post-drop state
 * (never half-dropped or corrupted), reopen cleanly, and accept subsequent appends.
 */
public class RemoveLogicalPartitionsCrashTest extends AbstractCrashConsistencyTest {
    private static final String ALL_PRE_DROP_ROWS =
            "ts\ts\tv\n"
                    + "2024-01-10T01:00:00.000000Z\ta\t1\n"
                    + "2024-01-11T02:00:00.000000Z\tb\t2\n"
                    + "2024-01-12T03:00:00.000000Z\tc\t3\n";
    private static final String SUBSET_POST_DROP_ROWS =
            "ts\ts\tv\n"
                    + "2024-01-02T02:00:00.000000Z\tb\t2\n";
    private static final String SUBSET_PRE_DROP_ROWS =
            "ts\ts\tv\n"
                    + "2024-01-01T01:00:00.000000Z\ta\t1\n"
                    + "2024-01-02T02:00:00.000000Z\tb\t2\n"
                    + "2024-01-03T03:00:00.000000Z\tc\t3\n"
                    + "2024-01-04T04:00:00.000000Z\td\t4\n";

    @Test
    public void testRemoveLogicalPartitionsAllSurvivesEveryKillPoint() throws Exception {
        setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, Files.PAGE_SIZE);
        runWithCrashFacade(() -> {
            final LongList toDropAll = new LongList();
            toDropAll.add(MicrosFormatUtils.parseTimestamp("2024-01-10T00:00:00.000000Z"));
            toDropAll.add(MicrosFormatUtils.parseTimestamp("2024-01-11T00:00:00.000000Z"));
            toDropAll.add(MicrosFormatUtils.parseTimestamp("2024-01-12T00:00:00.000000Z"));

            final String countTable = "count_drop_all";
            createAllDropTable(countTable);
            engine.releaseAllReaders();
            final int basePoints = crashFf.killPointCount();
            try (TableWriter writer = getWriter(countTable)) {
                Assert.assertTrue(writer.removeLogicalPartitions(toDropAll));
            }
            final int totalPoints = crashFf.killPointCount() - basePoints;
            Assert.assertTrue("removeLogicalPartitions(all) must execute at least one kill point", totalPoints > 0);
            execute("DROP TABLE " + countTable);

            for (int k = 1; k <= totalPoints + 1; k++) {
                final String table = "da_" + k;
                createAllDropTable(table);
                engine.releaseAllReaders();
                if (k <= totalPoints) {
                    crashFf.armKillAt(crashFf.killPointCount() + k, tableDir(table));
                }
                try (TableWriter writer = getWriter(table)) {
                    Assert.assertTrue(writer.removeLogicalPartitions(toDropAll));
                }
                if (k > totalPoints) {
                    crashFf.takeKillImage(tableDir(table));
                }
                Assert.assertTrue("kill point " + k + " was not reached", crashFf.isKillImageTaken());
                restoreKillImage(table);

                final long rowCount = countRows(table);
                final boolean isPreDrop = rowCount == 3L;
                if (isPreDrop) {
                    assertQuery("SELECT * FROM " + table).noLeakCheck().timestamp("ts").expectSize().returns(ALL_PRE_DROP_ROWS);
                    try (TableWriter writer = getWriter(table)) {
                        Assert.assertTrue(writer.removeLogicalPartitions(toDropAll));
                        Assert.assertEquals(0, writer.getPartitionCount());
                        Assert.assertEquals(3, writer.getSymbolMapWriter(1).getSymbolCount());
                    }
                } else {
                    Assert.assertEquals("kill point " + k + ": must be atomically pre-drop (3) or empty (0)", 0L, rowCount);
                    try (TableWriter writer = getWriter(table)) {
                        Assert.assertEquals(0, writer.getPartitionCount());
                        Assert.assertEquals(3, writer.getSymbolMapWriter(1).getSymbolCount());
                    }
                }

                // Append at an earlier timestamp than the dropped partitions to verify horizon reset.
                execute("INSERT INTO " + table + " VALUES ('2024-01-05T05:00:00.000000Z', 'a', 99)");
                assertQuery("SELECT * FROM " + table)
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns("ts\ts\tv\n2024-01-05T05:00:00.000000Z\ta\t99\n");
                execute("DROP TABLE " + table);
            }
        });
    }

    @Test
    public void testRemoveLogicalPartitionsSubsetSurvivesEveryKillPoint() throws Exception {
        setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, Files.PAGE_SIZE);
        runWithCrashFacade(() -> {
            final LongList toDropSubset = new LongList();
            toDropSubset.add(MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z"));
            toDropSubset.add(MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z"));
            toDropSubset.add(MicrosFormatUtils.parseTimestamp("2024-01-04T00:00:00.000000Z"));

            final String countTable = "count_drop_subset";
            createSubsetDropTable(countTable);
            engine.releaseAllReaders();
            final int basePoints = crashFf.killPointCount();
            try (TableWriter writer = getWriter(countTable)) {
                Assert.assertTrue(writer.removeLogicalPartitions(toDropSubset));
            }
            final int totalPoints = crashFf.killPointCount() - basePoints;
            Assert.assertTrue("removeLogicalPartitions(subset) must execute at least one kill point", totalPoints > 0);
            execute("DROP TABLE " + countTable);

            for (int k = 1; k <= totalPoints + 1; k++) {
                final String table = "ds_" + k;
                createSubsetDropTable(table);
                engine.releaseAllReaders();
                if (k <= totalPoints) {
                    crashFf.armKillAt(crashFf.killPointCount() + k, tableDir(table));
                }
                try (TableWriter writer = getWriter(table)) {
                    Assert.assertTrue(writer.removeLogicalPartitions(toDropSubset));
                }
                if (k > totalPoints) {
                    crashFf.takeKillImage(tableDir(table));
                }
                Assert.assertTrue("kill point " + k + " was not reached", crashFf.isKillImageTaken());
                restoreKillImage(table);

                final long rowCount = countRows(table);
                final boolean isPreDrop = rowCount == 4L;
                if (isPreDrop) {
                    assertQuery("SELECT * FROM " + table).noLeakCheck().timestamp("ts").expectSize().returns(SUBSET_PRE_DROP_ROWS);
                    try (TableWriter writer = getWriter(table)) {
                        Assert.assertTrue(writer.removeLogicalPartitions(toDropSubset));
                    }
                } else {
                    Assert.assertEquals("kill point " + k + ": must be atomically pre-drop (4) or post-drop (1)", 1L, rowCount);
                    assertQuery("SELECT * FROM " + table).noLeakCheck().timestamp("ts").expectSize().returns(SUBSET_POST_DROP_ROWS);
                }

                // Append into the surviving tail (day 2) and a new day 5 after recovery.
                execute("INSERT INTO " + table + " VALUES "
                        + "('2024-01-02T12:00:00.000000Z', 'b2', 22),"
                        + "('2024-01-05T05:00:00.000000Z', 'e', 5)");
                assertQuery("SELECT * FROM " + table)
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns(
                                SUBSET_POST_DROP_ROWS
                                        + "2024-01-02T12:00:00.000000Z\tb2\t22\n"
                                        + "2024-01-05T05:00:00.000000Z\te\t5\n"
                        );
                execute("DROP TABLE " + table);
            }
        });
    }

    @Test
    public void testRemoveLogicalPartitionsSubsetSurvivesPowerLossUnderSyncMode() throws Exception {
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, Files.PAGE_SIZE);
        try {
            runWithCrashFacade(() -> {
                final LongList toDropSubset = new LongList();
                toDropSubset.add(MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z"));
                toDropSubset.add(MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z"));
                toDropSubset.add(MicrosFormatUtils.parseTimestamp("2024-01-04T00:00:00.000000Z"));

                final String countTable = "count_sync_drop";
                createSubsetDropTable(countTable);
                engine.releaseAllReaders();
                engine.releaseAllWriters();
                final int opBefore = crashFf.durabilityOpCount();
                try (TableWriter writer = getWriter(countTable)) {
                    Assert.assertTrue(writer.removeLogicalPartitions(toDropSubset));
                }
                final int totalOps = crashFf.durabilityOpCount() - opBefore;
                Assert.assertTrue("SYNC removeLogicalPartitions must perform at least one durability op", totalOps > 0);
                execute("DROP TABLE " + countTable);

                for (int k = 1; k <= totalOps; k++) {
                    final String table = "pl_" + k;
                    createSubsetDropTable(table);
                    engine.releaseAllReaders();
                    engine.releaseAllWriters();
                    markDurableBaseline();
                    crashFf.armCrashAt(crashFf.durabilityOpCount() + k);
                    boolean crashed = false;
                    try (TableWriter writer = getWriter(table)) {
                        writer.removeLogicalPartitions(toDropSubset);
                    } catch (CrashSimulationError expected) {
                        // simulated power loss at durability op k
                        crashed = true;
                    } catch (Throwable t) {
                        if (isSimulatedCrash(t)) {
                            crashed = true;
                        } else {
                            throw t;
                        }
                    } finally {
                        crashFf.armCrashAt(-1);
                    }
                    Assert.assertTrue("power loss op " + k + " did not fire", crashed);
                    crashFf.powerLoss();
                    engine.releaseCrashOrphanedWriters();
                    crashAndReopen();
                    final TableToken token = engine.verifyTableName(table);
                    engine.getTxnScoreboardPool().remove(token);

                    final long rowCount = countRows(table);
                    if (rowCount == 4L) {
                        assertQuery("SELECT * FROM " + table).noLeakCheck().timestamp("ts").expectSize().returns(SUBSET_PRE_DROP_ROWS);
                        try (TableWriter writer = getWriter(table)) {
                            Assert.assertTrue(writer.removeLogicalPartitions(toDropSubset));
                        }
                    } else {
                        Assert.assertEquals("power loss op " + k + ": must be atomically pre-drop (4) or post-drop (1)", 1L, rowCount);
                        assertQuery("SELECT * FROM " + table).noLeakCheck().timestamp("ts").expectSize().returns(SUBSET_POST_DROP_ROWS);
                    }
                    execute("INSERT INTO " + table + " VALUES ('2024-01-05T05:00:00.000000Z', 'e', 5)");
                    assertQuery("SELECT * FROM " + table)
                            .noLeakCheck()
                            .timestamp("ts")
                            .expectSize()
                            .returns(SUBSET_POST_DROP_ROWS + "2024-01-05T05:00:00.000000Z\te\t5\n");
                    execute("DROP TABLE " + table);
                }
            });
        } finally {
            setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        }
    }

    private static boolean isSimulatedCrash(Throwable t) {
        for (Throwable cur = t; cur != null; cur = cur.getCause()) {
            if (cur instanceof CrashSimulationError) {
                return true;
            }
            final String msg = cur.getMessage();
            if (msg != null && msg.contains("simulated crash at durability op")) {
                return true;
            }
        }
        return false;
    }

    private long countRows(String table) throws SqlException {
        try (
                RecordCursorFactory factory = select("SELECT count() FROM " + table);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            Assert.assertTrue(cursor.hasNext());
            return cursor.getRecord().getLong(0);
        }
    }

    private void createAllDropTable(String tableName) throws Exception {
        execute("CREATE TABLE " + tableName + " (ts TIMESTAMP, s SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("INSERT INTO " + tableName + " VALUES "
                + "('2024-01-10T01:00:00.000000Z', 'a', 1),"
                + "('2024-01-11T02:00:00.000000Z', 'b', 2),"
                + "('2024-01-12T03:00:00.000000Z', 'c', 3)");
    }

    private void createSubsetDropTable(String tableName) throws Exception {
        execute("CREATE TABLE " + tableName + " (ts TIMESTAMP, s SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("INSERT INTO " + tableName + " VALUES "
                + "('2024-01-01T01:00:00.000000Z', 'a', 1),"
                + "('2024-01-02T02:00:00.000000Z', 'b', 2),"
                + "('2024-01-03T03:00:00.000000Z', 'c', 3),"
                + "('2024-01-04T04:00:00.000000Z', 'd', 4)");
    }

    private void restoreKillImage(String table) {
        engine.releaseAllReaders();
        engine.releaseAllWriters();
        crashFf.crash(tableDir(table));
        engine.getTxnScoreboardPool().remove(engine.verifyTableName(table));
    }

    private String tableDir(String table) {
        return new File(root, engine.verifyTableName(table).getDirName()).getAbsolutePath();
    }
}
