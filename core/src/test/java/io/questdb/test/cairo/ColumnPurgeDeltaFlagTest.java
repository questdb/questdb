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

package io.questdb.test.cairo;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.ColumnPurgeJob;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.PartitionDeltaWriter;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.vm.api.MemoryCR;
import io.questdb.mp.Sequence;
import io.questdb.std.IntList;
import io.questdb.std.ReadOnlyObjList;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.Path;
import io.questdb.tasks.ColumnPurgeTask;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.nio.file.Files;

/**
 * Verifies OSS column purge gating against Delta partition flags:
 * catalog-less Delta partitions ({@code isPartitionDeltaActive && !getPartitionHasDelta}) purge
 * normally, while catalog-present partitions without a {@code PartitionFrameStateFactory} purge
 * only when the table has never had dedup keys ({@code dedupVersion == 0 && !hasDedupKeys}).
 */
public class ColumnPurgeDeltaFlagTest extends AbstractCairoTest {
    private static final long DAY_0 = 1_704_067_200_000_000L; // 2024-01-01
    private static final long DAY_1 = DAY_0 + Micros.DAY_MICROS; // 2024-01-02
    private static final long DAY_2 = DAY_1 + Micros.DAY_MICROS; // 2024-01-03
    private static volatile PartitionDeltaWriter deltaWriterOverride;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        configurationFactory = (root, telemetry, overrides) -> new CairoTestConfiguration(root, telemetry, overrides) {
            @Override
            public PartitionDeltaWriter newPartitionDeltaWriter() {
                final PartitionDeltaWriter override = deltaWriterOverride;
                return override != null ? override : super.newPartitionDeltaWriter();
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @Before
    public void resetDeltaWriterOverride() {
        deltaWriterOverride = null;
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        setProperty(PropertyKey.CAIRO_SQL_COLUMN_PURGE_RETRY_DELAY, 1);
        setCurrentMicros(1_000_000L);
    }

    @Test
    public void testCatalogLessDeltaPartitionPurgesOnDropQueueAndVacuum() throws Exception {
        for (String history : new String[]{"NEVER", "CREATED", "DISABLED"}) {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, c SYMBOL INDEX, payload VARCHAR, extra LONG, price LONG) TIMESTAMP(ts) PARTITION BY DAY WAL"
                        + (history.equals("CREATED") ? " DEDUP UPSERT KEYS(ts, sym)" : ""));
                execute("""
                        INSERT INTO trades VALUES
                        ('2024-01-01T10:00', 'S', 'x', 'aaaa', 100, 10),
                        ('2024-01-02T10:00', 'T', 'y', 'bbbb', 200, 20)
                        """);
                drainWalQueue();
                if (history.equals("DISABLED")) {
                    execute("ALTER TABLE trades DEDUP ENABLE UPSERT KEYS(ts, sym)");
                    drainWalQueue();
                    execute("ALTER TABLE trades DEDUP DISABLE");
                    drainWalQueue();
                }

                final TableToken token = engine.verifyTableName("trades");
                // Mark partition 0 as delta-active WITHOUT a catalog (hasDelta = false).
                try (TableWriter writer = getWriter(token)) {
                    writer.getTxWriter().setPartitionDeltaActiveByTimestamp(DAY_0);
                    writer.bumpPartitionTableVersion();
                }
                engine.releaseAllWriters();

                final java.nio.file.Path day0Dir;
                final java.nio.file.Path day1Dir;
                final String payloadSuffix0;
                final String payloadSuffix1;
                final String cSuffix0;
                final String cSuffix1;
                final String extraSuffix0;
                final String extraSuffix1;
                try (TableReader reader = engine.getReader(token)) {
                    Assert.assertTrue(reader.getTxFile().isPartitionDeltaActive(0));
                    Assert.assertFalse(reader.getTxFile().getPartitionHasDelta(0));
                    Assert.assertFalse(reader.getTxFile().isPartitionDeltaActive(1));
                    day0Dir = partitionDir(token, "2024-01-01", reader.getTxFile().getPartitionNameTxn(0));
                    day1Dir = partitionDir(token, "2024-01-02", reader.getTxFile().getPartitionNameTxn(1));
                    cSuffix0 = versionSuffix(reader.getColumnVersionReader().getColumnNameTxn(DAY_0, 2));
                    cSuffix1 = versionSuffix(reader.getColumnVersionReader().getColumnNameTxn(DAY_1, 2));
                    payloadSuffix0 = versionSuffix(reader.getColumnVersionReader().getColumnNameTxn(DAY_0, 3));
                    payloadSuffix1 = versionSuffix(reader.getColumnVersionReader().getColumnNameTxn(DAY_1, 3));
                    extraSuffix0 = versionSuffix(reader.getColumnVersionReader().getColumnNameTxn(DAY_0, 4));
                    extraSuffix1 = versionSuffix(reader.getColumnVersionReader().getColumnNameTxn(DAY_1, 4));
                }
                engine.releaseAllReaders();

                // 1. Synchronous DROP COLUMN purges immediately on the catalog-less Delta partition.
                Assert.assertTrue(Files.exists(day0Dir.resolve("payload.d" + payloadSuffix0)));
                Assert.assertTrue(Files.exists(day0Dir.resolve("payload.i" + payloadSuffix0)));
                execute("ALTER TABLE trades DROP COLUMN payload");
                drainWalQueue();
                Assert.assertFalse(history + " sync DROP must purge catalog-less payload.d", Files.exists(day0Dir.resolve("payload.d" + payloadSuffix0)));
                Assert.assertFalse(history + " sync DROP must purge catalog-less payload.i", Files.exists(day0Dir.resolve("payload.i" + payloadSuffix0)));
                Assert.assertFalse(history + " sync DROP must purge hot payload.d", Files.exists(day1Dir.resolve("payload.d" + payloadSuffix1)));
                Assert.assertFalse(history + " sync DROP must purge hot payload.i", Files.exists(day1Dir.resolve("payload.i" + payloadSuffix1)));

                // 2. Queued ColumnPurgeJob purges indexed SYMBOL files once the reader closes.
                try (TableReader held = engine.getReader(token)) {
                    execute("ALTER TABLE trades DROP COLUMN c");
                    drainWalQueue();
                    Assert.assertTrue(history + " reader must retain c.d", Files.exists(day0Dir.resolve("c.d" + cSuffix0)));
                    Assert.assertTrue(history + " reader must retain c.k", Files.exists(day0Dir.resolve("c.k" + cSuffix0)));
                    Assert.assertTrue(history + " reader must retain c.v", Files.exists(day0Dir.resolve("c.v" + cSuffix0)));
                }
                engine.releaseAllReaders();
                try (ColumnPurgeJob purge = new ColumnPurgeJob(engine)) {
                    purge.run();
                    currentMicros += Micros.MINUTE_MICROS;
                    purge.run();
                    Assert.assertEquals(0, purge.getOutstandingPurgeTasks());
                }
                Assert.assertFalse(history + " ColumnPurgeJob must purge catalog-less c.d", Files.exists(day0Dir.resolve("c.d" + cSuffix0)));
                Assert.assertFalse(history + " ColumnPurgeJob must purge catalog-less c.k", Files.exists(day0Dir.resolve("c.k" + cSuffix0)));
                Assert.assertFalse(history + " ColumnPurgeJob must purge catalog-less c.v", Files.exists(day0Dir.resolve("c.v" + cSuffix0)));
                Assert.assertFalse(history + " ColumnPurgeJob must purge hot c.d", Files.exists(day1Dir.resolve("c.d" + cSuffix1)));

                // 3. VACUUM TABLE discovers and purges dropped files on the catalog-less Delta partition.
                try (TableReader held = engine.getReader(token)) {
                    execute("ALTER TABLE trades DROP COLUMN extra");
                    drainWalQueue();
                    Assert.assertTrue(history + " reader must retain extra.d", Files.exists(day0Dir.resolve("extra.d" + extraSuffix0)));
                }
                engine.releaseAllReaders();
                // Discard the queued task so only VACUUM TABLE drives reclamation.
                drainPurgeQueue();
                execute("VACUUM TABLE trades");
                try (ColumnPurgeJob purge = new ColumnPurgeJob(engine)) {
                    purge.run();
                    currentMicros += Micros.MINUTE_MICROS;
                    purge.run();
                    Assert.assertEquals(0, purge.getOutstandingPurgeTasks());
                }
                Assert.assertFalse(history + " VACUUM must purge catalog-less extra.d", Files.exists(day0Dir.resolve("extra.d" + extraSuffix0)));
                Assert.assertFalse(history + " VACUUM must purge hot extra.d", Files.exists(day1Dir.resolve("extra.d" + extraSuffix1)));

                assertQuery("SELECT price FROM trades ORDER BY price")
                        .noLeakCheck()
                        .expectSize()
                        .returns("price\n10\n20\n");
                execute("DROP TABLE trades");
            });
        }
    }

    @Test
    public void testCatalogPresentDeltaPartitionWithoutFactoryRespectsDedupHistory() throws Exception {
        for (String history : new String[]{"NEVER", "CREATED", "DISABLED"}) {
            final boolean isRetained = !history.equals("NEVER");
            assertMemoryLeak(() -> {
                execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, payload VARCHAR, extra LONG, price LONG) TIMESTAMP(ts) PARTITION BY DAY WAL"
                        + (history.equals("CREATED") ? " DEDUP UPSERT KEYS(ts, sym)" : ""));
                execute("""
                        INSERT INTO trades VALUES
                        ('2024-01-01T10:00', 'S', 'aaaa', 100, 10),
                        ('2024-01-02T10:00', 'T', 'bbbb', 200, 20)
                        """);
                drainWalQueue();
                if (history.equals("DISABLED")) {
                    execute("ALTER TABLE trades DEDUP ENABLE UPSERT KEYS(ts, sym)");
                    drainWalQueue();
                    execute("ALTER TABLE trades DEDUP DISABLE");
                    drainWalQueue();
                }

                final TableToken token = engine.verifyTableName("trades");
                // Mark partition 0 as having a Delta catalog (hasDelta = true) in an OSS build without a factory.
                try (TableWriter writer = getWriter(token)) {
                    writer.getTxWriter().setPartitionDeltaActiveByTimestamp(DAY_0);
                    writer.getTxWriter().setPartitionHasDelta(0, true);
                    writer.bumpPartitionTableVersion();
                }
                engine.releaseAllWriters();

                final java.nio.file.Path day0Dir;
                final java.nio.file.Path day1Dir;
                final long day0NameTxn;
                final long day1NameTxn;
                final long payloadTxn0;
                final long payloadTxn1;
                final long extraTxn0;
                final long extraTxn1;
                try (TableReader reader = engine.getReader(token)) {
                    Assert.assertTrue(reader.getTxFile().getPartitionHasDelta(0));
                    day0NameTxn = reader.getTxFile().getPartitionNameTxn(0);
                    day1NameTxn = reader.getTxFile().getPartitionNameTxn(1);
                    day0Dir = partitionDir(token, "2024-01-01", day0NameTxn);
                    day1Dir = partitionDir(token, "2024-01-02", day1NameTxn);
                    payloadTxn0 = reader.getColumnVersionReader().getColumnNameTxn(DAY_0, 2);
                    payloadTxn1 = reader.getColumnVersionReader().getColumnNameTxn(DAY_1, 2);
                    extraTxn0 = reader.getColumnVersionReader().getColumnNameTxn(DAY_0, 3);
                    extraTxn1 = reader.getColumnVersionReader().getColumnNameTxn(DAY_1, 3);
                }
                engine.releaseAllReaders();

                // Drop both columns. TableWriter skips partition 0 because deltaWriter == null and hasDelta == true.
                execute("ALTER TABLE trades DROP COLUMN payload");
                execute("ALTER TABLE trades DROP COLUMN extra");
                drainWalQueue();
                Assert.assertTrue(history + " TableWriter without deltaWriter retains payload.d", Files.exists(day0Dir.resolve("payload.d" + versionSuffix(payloadTxn0))));
                Assert.assertTrue(history + " TableWriter without deltaWriter retains extra.d", Files.exists(day0Dir.resolve("extra.d" + versionSuffix(extraTxn0))));
                Assert.assertFalse(history + " hot payload.d purged", Files.exists(day1Dir.resolve("payload.d" + versionSuffix(payloadTxn1))));
                Assert.assertFalse(history + " hot extra.d purged", Files.exists(day1Dir.resolve("extra.d" + versionSuffix(extraTxn1))));

                // 1. Queued ColumnPurgeTask through ColumnPurgeJob exercises ColumnPurgeOperator.isHistoricalKeyFile.
                final ColumnPurgeTask task = new ColumnPurgeTask();
                try (TableReader reader = engine.getReader(token)) {
                    task.of(
                            token,
                            "payload",
                            token.getTableId(),
                            reader.getTxFile().getTruncateVersion(),
                            ColumnType.VARCHAR,
                            IndexType.NONE,
                            ColumnType.TIMESTAMP,
                            reader.getPartitionedBy(),
                            reader.getTxn()
                    );
                    task.appendColumnInfo(payloadTxn0, DAY_0, day0NameTxn);
                }
                engine.releaseAllReaders();
                final Sequence pubSeq = engine.getMessageBus().getColumnPurgePubSeq();
                final long cursor = pubSeq.next();
                Assert.assertTrue(cursor >= 0);
                engine.getMessageBus().getColumnPurgeQueue().get(cursor).copyFrom(task);
                pubSeq.done(cursor);
                try (ColumnPurgeJob purge = new ColumnPurgeJob(engine)) {
                    purge.run();
                    currentMicros += Micros.MINUTE_MICROS;
                    purge.run();
                    Assert.assertEquals(0, purge.getOutstandingPurgeTasks());
                }
                Assert.assertEquals(
                        history + " queued ColumnPurgeJob on catalog-present partition without factory",
                        isRetained,
                        Files.exists(day0Dir.resolve("payload.d" + versionSuffix(payloadTxn0)))
                );
                Assert.assertEquals(
                        history + " queued ColumnPurgeJob offsets",
                        isRetained,
                        Files.exists(day0Dir.resolve("payload.i" + versionSuffix(payloadTxn0)))
                );

                // 2. VACUUM TABLE exercises VacuumColumnVersions.visitTableFiles -> isHistoricalKeyFile.
                execute("VACUUM TABLE trades");
                try (ColumnPurgeJob purge = new ColumnPurgeJob(engine)) {
                    purge.run();
                    currentMicros += Micros.MINUTE_MICROS;
                    purge.run();
                    Assert.assertEquals(0, purge.getOutstandingPurgeTasks());
                }
                Assert.assertEquals(
                        history + " VACUUM TABLE on catalog-present partition without factory",
                        isRetained,
                        Files.exists(day0Dir.resolve("extra.d" + versionSuffix(extraTxn0)))
                );

                assertQuery("SELECT price FROM trades ORDER BY price")
                        .noLeakCheck()
                        .expectSize()
                        .returns("price\n10\n20\n");
                execute("DROP TABLE trades");
            });
        }
    }

    @Test
    public void testTableWriterCallsDeltaWriterOnlyWhenPartitionHasDelta() throws Exception {
        final IntList checkedPartitions = new IntList();
        deltaWriterOverride = new PartitionDeltaWriter() {
            @Override
            public void initialize(TableWriter writer, int partitionIndex) {
            }

            @Override
            public boolean isColumnPurgeSafe(TableWriter writer, int partitionIndex, int stableColumnId) {
                checkedPartitions.add(partitionIndex);
                // Partition 1 is safe to purge, partition 2 is not.
                return partitionIndex == 1;
            }

            @Override
            public boolean purge(CairoEngine engine, TableToken tableToken, Path partitionDir) {
                return true;
            }

            @Override
            public void readTimestampBounds(TableWriter writer, int partitionIndex, long boundsAddr) {
            }

            @Override
            public boolean rollback(TableWriter writer, int partitionIndex, long seqTxn) {
                return false;
            }

            @Override
            public long writeCommit(
                    TableWriter writer,
                    long partitionTimestamp,
                    long partitionNameTxn,
                    ReadOnlyObjList<? extends MemoryCR> o3Columns,
                    long sortedTimestampsAddr,
                    long srcOooLo,
                    long srcOooHi,
                    long seqTxn,
                    long firstSeqTxn,
                    long rowTxnOffsetsAddr,
                    long commitTimestamp
            ) {
                return -1;
            }
        };
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE trades (ts TIMESTAMP, payload VARCHAR, price LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO trades VALUES
                        ('2024-01-01T10:00', 'p0', 10),
                        ('2024-01-02T10:00', 'p1', 20),
                        ('2024-01-03T10:00', 'p2', 30)
                        """);
                drainWalQueue();
                final TableToken token = engine.verifyTableName("trades");
                try (TableWriter writer = getWriter(token)) {
                    // Partition 0: delta-active WITHOUT catalog (hasDelta = false).
                    writer.getTxWriter().setPartitionDeltaActiveByTimestamp(DAY_0);
                    // Partition 1: delta-active WITH catalog (hasDelta = true), stub returns safe = true.
                    writer.getTxWriter().setPartitionDeltaActiveByTimestamp(DAY_1);
                    writer.getTxWriter().setPartitionHasDelta(1, true);
                    // Partition 2: delta-active WITH catalog (hasDelta = true), stub returns safe = false.
                    writer.getTxWriter().setPartitionDeltaActiveByTimestamp(DAY_2);
                    writer.getTxWriter().setPartitionHasDelta(2, true);
                    writer.bumpPartitionTableVersion();
                }
                engine.releaseAllWriters();

                final java.nio.file.Path p0;
                final java.nio.file.Path p1;
                final java.nio.file.Path p2;
                try (TableReader reader = engine.getReader(token)) {
                    p0 = partitionDir(token, "2024-01-01", reader.getTxFile().getPartitionNameTxn(0))
                            .resolve("payload.d" + versionSuffix(reader.getColumnVersionReader().getColumnNameTxn(DAY_0, 1)));
                    p1 = partitionDir(token, "2024-01-02", reader.getTxFile().getPartitionNameTxn(1))
                            .resolve("payload.d" + versionSuffix(reader.getColumnVersionReader().getColumnNameTxn(DAY_1, 1)));
                    p2 = partitionDir(token, "2024-01-03", reader.getTxFile().getPartitionNameTxn(2))
                            .resolve("payload.d" + versionSuffix(reader.getColumnVersionReader().getColumnNameTxn(DAY_2, 1)));
                }
                engine.releaseAllReaders();

                execute("ALTER TABLE trades DROP COLUMN payload");
                drainWalQueue();

                // TableWriter iterates partitions high-to-low and consults deltaWriter only for hasDelta == true.
                Assert.assertEquals(2, checkedPartitions.size());
                Assert.assertEquals(2, checkedPartitions.getQuick(0));
                Assert.assertEquals(1, checkedPartitions.getQuick(1));
                Assert.assertFalse("catalog-less partition 0 must be purged without calling deltaWriter", Files.exists(p0));
                Assert.assertFalse("catalog-present partition 1 marked safe must be purged", Files.exists(p1));
                Assert.assertTrue("catalog-present partition 2 marked unsafe must be retained", Files.exists(p2));
            });
        } finally {
            deltaWriterOverride = null;
        }
    }

    private static void drainPurgeQueue() {
        final Sequence purgeSubSeq = engine.getMessageBus().getColumnPurgeSubSeq();
        for (long queued = purgeSubSeq.next(); queued != -1; queued = purgeSubSeq.next()) {
            if (queued > -1) {
                purgeSubSeq.done(queued);
            }
        }
    }

    private static java.nio.file.Path partitionDir(TableToken token, String dayName, long nameTxn) {
        return java.nio.file.Path.of(
                configuration.getDbRoot().toString(),
                token.getDirName(),
                dayName + (nameTxn < 0 ? "" : "." + nameTxn)
        );
    }

    private static String versionSuffix(long columnTxn) {
        return columnTxn < 0 ? "" : "." + columnTxn;
    }
}
