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
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoError;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CairoTable;
import io.questdb.cairo.ColumnPurgeJob;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnVersionReader;
import io.questdb.cairo.ColumnVersionWriter;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.MetadataCacheReader;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryARW;
import io.questdb.cairo.vm.api.MemoryCMARW;
import io.questdb.cairo.vm.api.MemoryMA;
import io.questdb.cairo.vm.api.MemoryMARW;
import io.questdb.cairo.wal.MetadataService;
import io.questdb.cairo.wal.TableWriterPressureControl;
import io.questdb.cairo.wal.WalTxnDetails;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.seq.TableTransactionLogFile;
import io.questdb.cairo.wal.seq.TableTransactionLogV1;
import io.questdb.cairo.wal.seq.TransactionLogCursor;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.ops.AlterOperation;
import io.questdb.griffin.engine.ops.AlterOperationBuilder;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Chars;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.Rows;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.DateFormat;
import io.questdb.std.datetime.DateLocale;
import io.questdb.std.datetime.DateLocaleFactory;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Sinkable;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.CreateTableTestUtils;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicInteger;

import static io.questdb.cairo.TableUtils.openSmallFile;
import static io.questdb.cairo.wal.WalUtils.SEQ_DIR;
import static io.questdb.cairo.wal.WalUtils.TXNLOG_FILE_NAME;

public class TableWriterTest extends AbstractCairoTest {
    private static final FilesFacade FF = TestFilesFacadeImpl.INSTANCE;
    private static final Log LOG = LogFactory.getLog(TableWriterTest.class);
    private static final String PRODUCT = "product";
    private static final Rnd rnd = TestUtils.generateRandom(null);
    public static String PRODUCT_FS;
    private TimestampDriver timestampDriver;
    private int timestampType;

    @Before
    public void setUp() {
        setProperty(PropertyKey.CAIRO_DEFAULT_SYMBOL_INDEX_TYPE, TestUtils.randomSymbolIndexTypeName(rnd));
        super.setUp();
        PRODUCT_FS = PRODUCT;
        if (configuration.mangleTableDirNames()) {
            PRODUCT_FS += TableUtils.SYSTEM_TABLE_NAME_SUFFIX;
        }
        timestampType = rnd.nextBoolean() ? ColumnType.TIMESTAMP_MICRO : ColumnType.TIMESTAMP_NANO;
        this.timestampDriver = ColumnType.getTimestampDriver(timestampType);
        super.setUp();
    }

    @Test
    public void testActivityStampCountsLiveRowsParkedInO3Lag() throws Exception {
        // A commit with an O3 max lag keeps the newest out-of-order rows in the writer's memory, and a later commit makes
        // them visible, as ILP over TCP does on a non-WAL table. Live-partition rows parked that way are activity of the
        // commit that makes them visible, as rows parked in WAL LAG are, also when that commit adds no rows of its own.
        assertMemoryLeak(() -> {
            final long liveDay = MicrosTimestampDriver.floor("2024-01-02");
            final long firstCommitMicros = liveDay + 12 * Micros.HOUR_MICROS;
            setCurrentMicros(firstCommitMicros);
            try {
                execute("CREATE TABLE t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO t VALUES (1, '2024-01-01T01:00:00.000000Z'), (2, '2024-01-02T01:00:00.000000Z')");
                final TableToken token = engine.verifyTableName("t");
                assertActivityStamp(token, firstCommitMicros);

                final long icMicros = liveDay + 13 * Micros.HOUR_MICROS;
                final long commitMicros = liveDay + 14 * Micros.HOUR_MICROS;
                try (TableWriter writer = getWriter(token)) {
                    setCurrentMicros(icMicros);
                    // Older than the max timestamp, so the writer goes O3. The commit keeps the rows within the lag of
                    // the newest one, the 06:00 row, in memory.
                    appendRow(writer, "2024-01-02T00:30:00.000000Z", 3);
                    appendRow(writer, "2024-01-02T05:00:00.000000Z", 4);
                    appendRow(writer, "2024-01-02T06:00:00.000000Z", 5);
                    writer.ic(Micros.HOUR_MICROS);
                    assertActivityStamp(token, icMicros);
                    assertQuery("t")
                            .noLeakCheck()
                            .timestamp("ts")
                            .expectSize()
                            .returns("""
                                    x\tts
                                    1\t2024-01-01T01:00:00.000000Z
                                    3\t2024-01-02T00:30:00.000000Z
                                    2\t2024-01-02T01:00:00.000000Z
                                    4\t2024-01-02T05:00:00.000000Z
                                    """);

                    setCurrentMicros(commitMicros);
                    writer.commit();
                }
                assertActivityStamp(token, commitMicros);
                assertQuery("t")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns("""
                                x\tts
                                1\t2024-01-01T01:00:00.000000Z
                                3\t2024-01-02T00:30:00.000000Z
                                2\t2024-01-02T01:00:00.000000Z
                                4\t2024-01-02T05:00:00.000000Z
                                5\t2024-01-02T06:00:00.000000Z
                                """);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testActivityStampCountsLiveRowsParkedInWalLag() throws Exception {
        // The WAL apply parks a transaction's rows in LAG when a later transaction lands below them, and commits them
        // with that later transaction. Live-partition rows parked that way are activity of the commit that makes them
        // visible, also when that commit's own rows only backfill an older partition. The test turns merge-append off,
        // which the server enables by default, as a merge-append table parks no LAG. Each apply block takes one
        // transaction: a block holding both would stamp the live write through the block's own rows, without the LAG.
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        setProperty(PropertyKey.DEBUG_WAL_APPLY_MAX_TXN_BLOCK_SIZE, 1);
        assertMemoryLeak(() -> {
            final long liveDay = MicrosTimestampDriver.floor("2024-01-02");
            final long firstCommitMicros = liveDay + 12 * Micros.HOUR_MICROS;
            setCurrentMicros(firstCommitMicros);
            try {
                execute("CREATE TABLE t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO t VALUES (1, '2024-01-01T01:00:00.000000Z'), (2, '2024-01-02T01:00:00.000000Z')");
                drainWalQueue();
                final TableToken token = engine.verifyTableName("t");
                assertActivityStamp(token, firstCommitMicros);

                final long applyMicros = liveDay + 13 * Micros.HOUR_MICROS;
                setCurrentMicros(applyMicros);
                // A row of the live partition: the next transaction lands below it, so its apply leaves it in LAG.
                execute("INSERT INTO t VALUES (3, '2024-01-02T05:00:00.000000Z')");
                // A backfill of the older partition: its apply commits the LAG with it, in the same drain.
                execute("INSERT INTO t VALUES (4, '2024-01-01T05:00:00.000000Z')");
                // A writer whose last WAL commit is older than the commit latency commits at once instead of parking
                // LAG. A reopened writer counts from its open, as one applying a steady stream does.
                engine.releaseAllWriters();
                drainWalQueue();
                assertActivityStamp(token, applyMicros);
                assertQuery("t")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns("""
                                x\tts
                                1\t2024-01-01T01:00:00.000000Z
                                4\t2024-01-01T05:00:00.000000Z
                                2\t2024-01-02T01:00:00.000000Z
                                3\t2024-01-02T05:00:00.000000Z
                                """);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testActivityStampCountsRowAfterAbandonedRow() throws Exception {
        // A row left pending, neither appended nor cancelled, is cancelled by the next newRow(). ILP over UDP leaves
        // one when a value fails to convert. The row after it must still count as activity in the live partition.
        assertMemoryLeak(() -> {
            final long liveDay = MicrosTimestampDriver.floor("2024-01-02");
            setCurrentMicros(liveDay + 12 * Micros.HOUR_MICROS);
            try {
                execute("CREATE TABLE t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO t VALUES (1, '2024-01-01T01:00:00.000000Z'), (2, '2024-01-02T01:00:00.000000Z')");
                final TableToken token = engine.verifyTableName("t");

                final long commitMicros = liveDay + 13 * Micros.HOUR_MICROS;
                setCurrentMicros(commitMicros);
                try (TableWriter writer = getWriter(token)) {
                    // Older than the max timestamp, so the writer goes O3 for this commit.
                    appendRow(writer, "2024-01-01T02:00:00.000000Z", 3);
                    writer.newRow(MicrosTimestampDriver.floor("2024-01-01T03:00:00.000000Z")).putLong(0, 4);
                    // The commit's only row in the live partition.
                    appendRow(writer, "2024-01-02T02:00:00.000000Z", 5);
                    writer.commit();
                }
                try (TableReader reader = engine.getReader(token)) {
                    Assert.assertEquals(commitMicros, reader.getTxFile().getActivePartitionLastCommitMicros());
                }
                assertQuery("t")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns("""
                                x\tts
                                1\t2024-01-01T01:00:00.000000Z
                                3\t2024-01-01T02:00:00.000000Z
                                2\t2024-01-02T01:00:00.000000Z
                                5\t2024-01-02T02:00:00.000000Z
                                """);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testActivityStampIgnoresBackfillParkedInO3Lag() throws Exception {
        // Rows of an older partition that a commit keeps in the O3 lag, and that a later commit makes visible, are a
        // backfill, not activity of the live range: neither commit moves the stamp.
        assertMemoryLeak(() -> {
            final long liveDay = MicrosTimestampDriver.floor("2024-01-02");
            final long firstCommitMicros = liveDay + 12 * Micros.HOUR_MICROS;
            setCurrentMicros(firstCommitMicros);
            try {
                execute("CREATE TABLE t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO t VALUES (1, '2024-01-01T01:00:00.000000Z'), (2, '2024-01-02T01:00:00.000000Z')");
                final TableToken token = engine.verifyTableName("t");
                assertActivityStamp(token, firstCommitMicros);

                try (TableWriter writer = getWriter(token)) {
                    setCurrentMicros(liveDay + 13 * Micros.HOUR_MICROS);
                    appendRow(writer, "2024-01-01T00:30:00.000000Z", 3);
                    appendRow(writer, "2024-01-01T05:00:00.000000Z", 4);
                    appendRow(writer, "2024-01-01T06:00:00.000000Z", 5);
                    writer.ic(Micros.HOUR_MICROS);
                    assertActivityStamp(token, firstCommitMicros);
                    assertQuery("t")
                            .noLeakCheck()
                            .timestamp("ts")
                            .expectSize()
                            .returns("""
                                    x\tts
                                    3\t2024-01-01T00:30:00.000000Z
                                    1\t2024-01-01T01:00:00.000000Z
                                    4\t2024-01-01T05:00:00.000000Z
                                    2\t2024-01-02T01:00:00.000000Z
                                    """);

                    setCurrentMicros(liveDay + 14 * Micros.HOUR_MICROS);
                    writer.commit();
                }
                assertActivityStamp(token, firstCommitMicros);
                assertQuery("t")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns("""
                                x\tts
                                3\t2024-01-01T00:30:00.000000Z
                                1\t2024-01-01T01:00:00.000000Z
                                4\t2024-01-01T05:00:00.000000Z
                                5\t2024-01-01T06:00:00.000000Z
                                2\t2024-01-02T01:00:00.000000Z
                                """);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testFastLagCommitSeqTxnUpdatesActivePartitionLastCommitMicros() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, false);
        node1.setProperty(PropertyKey.CAIRO_WAL_APPLY_BLOCK_SIZE, 1);
        assertMemoryLeak(() -> {
            final long t0 = MicrosTimestampDriver.floor("2024-01-01T01:00:00.000000Z");
            final long t1 = t0 + 2 * Micros.HOUR_MICROS;
            setCurrentMicros(t0);
            try {
                execute("CREATE TABLE t_fast_lag_stamp (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO t_fast_lag_stamp VALUES (1, '2024-01-01T00:01:00.000000Z')");
                drainWalQueue();
                final TableToken token = engine.verifyTableName("t_fast_lag_stamp");
                assertActivityStamp(token, t0);

                // Advance clock past IDLE and enqueue two small in-order WAL transactions into the active partition.
                setCurrentMicros(t1);
                execute("INSERT INTO t_fast_lag_stamp VALUES (2, '2024-01-01T00:02:00.000000Z'), (3, '2024-01-01T00:03:00.000000Z'), (4, '2024-01-01T00:04:00.000000Z')");
                execute("INSERT INTO t_fast_lag_stamp VALUES (5, '2024-01-01T00:05:00.000000Z')");

                // Force ApplyWal2TableJob to exit right after applying seqTxn=2 via fast-lag,
                // committing seqTxn=2 through writer.commitSeqTxn().
                final AtomicInteger terminationChecks = new AtomicInteger();
                try (io.questdb.cairo.wal.ApplyWal2TableJob applyJob = createWalApplyJob()) {
                    applyJob.run(new io.questdb.mp.Job.WorkerContext() {
                        @Override
                        public int carrierId() {
                            return -1;
                        }

                        @Override
                        public boolean isTerminating() {
                            return terminationChecks.incrementAndGet() >= 2;
                        }
                    });
                }

                try (TableReader reader = engine.getReader(token)) {
                    Assert.assertEquals("time quota must stop after applying seqTxn=2", 2, reader.getSeqTxn());
                    Assert.assertEquals(4, reader.size());
                    Assert.assertEquals("commitSeqTxn() after fast-lag must stamp activePartitionLastCommitMicros",
                            t1, reader.getTxFile().getActivePartitionLastCommitMicros());
                }

                // Skipping seqTxn=3 via SUSPEND + RESUME WAL FROM TRANSACTION 4 must preserve the fresh stamp.
                engine.getTableSequencerAPI().suspendTable(token, io.questdb.cairo.ErrorTag.NONE, "test skip");
                execute("ALTER TABLE t_fast_lag_stamp RESUME WAL FROM TRANSACTION 4");
                drainWalQueue();
                try (TableReader reader = engine.getReader(token)) {
                    Assert.assertEquals(3, reader.getSeqTxn());
                    Assert.assertEquals(t1, reader.getTxFile().getActivePartitionLastCommitMicros());
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testRemovePartitionsBatchesIntoSingleCommit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_batch_drop (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO t_batch_drop VALUES
                    (1, '2024-01-01T01:00:00.000000Z'),
                    (2, '2024-01-02T01:00:00.000000Z'),
                    (3, '2024-01-03T01:00:00.000000Z'),
                    (4, '2024-01-04T01:00:00.000000Z'),
                    (5, '2024-01-05T01:00:00.000000Z')
                    """);
            execute("ALTER TABLE t_batch_drop CONVERT PARTITION TO PARQUET LIST '2024-01-02'");

            final TableToken token = engine.verifyTableName("t_batch_drop");
            final LongList toDrop = new LongList();
            toDrop.add(MicrosTimestampDriver.floor("2024-01-01"));
            toDrop.add(MicrosTimestampDriver.floor("2024-01-02"));
            toDrop.add(MicrosTimestampDriver.floor("2024-01-03"));
            toDrop.add(MicrosTimestampDriver.floor("2024-01-04"));

            final long txnBefore;
            try (TableWriter writer = getWriter(token)) {
                txnBefore = writer.getTxn();
                Assert.assertEquals(4, writer.removePartitions(toDrop));
                Assert.assertEquals("all 4 partitions must drop in one _txn commit", txnBefore + 1, writer.getTxn());
                Assert.assertEquals(1, writer.getPartitionCount());
                Assert.assertEquals(MicrosTimestampDriver.floor("2024-01-05T01:00:00.000000Z"), writer.getMinTimestamp());
                Assert.assertEquals(MicrosTimestampDriver.floor("2024-01-05T01:00:00.000000Z"), writer.getMaxTimestamp());
            }

            engine.getMetadataCache().hydrateTableOnDemand(token);
            try (MetadataCacheReader ro = engine.getMetadataCache().readLock()) {
                final CairoTable table = ro.getTable(token);
                Assert.assertNotNull(table);
                Assert.assertFalse("MetadataCache must reflect that no parquet partitions remain", table.hasParquetPartitions());
            }

            // Dropping the last remaining (active) partition empties the table in one commit and leaves it writable.
            toDrop.clear();
            toDrop.add(MicrosTimestampDriver.floor("2024-01-05"));
            try (TableWriter writer = getWriter(token)) {
                Assert.assertEquals(1, writer.removePartitions(toDrop));
                Assert.assertEquals(txnBefore + 2, writer.getTxn());
                Assert.assertEquals(0, writer.getPartitionCount());
                Assert.assertEquals(0, writer.size());
            }

            execute("INSERT INTO t_batch_drop VALUES (6, '2024-01-06T01:00:00.000000Z')");
            assertQuery("t_batch_drop")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tts
                            6\t2024-01-06T01:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testRemovePartitionsActiveDropPreservesSurvivingNativeCompositeAndParquet() throws Exception {
        // Covers TableWriter.removePartitions(LongList) when activePartitionDropped && partitionCount > 0
        // across native (with columnTop > 0, uncommitted row, duplicates, absent timestamps),
        // multi-piece composite, and local Parquet surviving partitions.
        assertMemoryLeak(() -> {
            // 1. Native surviving partition with columnTop > 0, uncommitted row, unsorted/duplicate input.
            execute("CREATE TABLE t_active_native (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO t_active_native VALUES
                    (1, '2024-01-01T01:00:00.000000Z'),
                    (2, '2024-01-02T01:00:00.000000Z'),
                    (3, '2024-01-02T02:00:00.000000Z'),
                    (4, '2024-01-03T01:00:00.000000Z'),
                    (5, '2024-01-04T01:00:00.000000Z')
                    """);
            execute("ALTER TABLE t_active_native ADD COLUMN y LONG");
            execute("ALTER TABLE t_active_native ADD COLUMN s VARCHAR");
            execute("INSERT INTO t_active_native (x, ts, y, s) VALUES (6, '2024-01-04T02:00:00.000000Z', 60, 'p4')");

            final TableToken nativeToken = engine.verifyTableName("t_active_native");
            final LongList toDrop = new LongList();
            // Unsorted + duplicate + earlier absent + trailing absent + first + active.
            toDrop.add(MicrosTimestampDriver.floor("2024-01-04"));
            toDrop.add(MicrosTimestampDriver.floor("2023-12-31"));
            toDrop.add(MicrosTimestampDriver.floor("2024-01-01"));
            toDrop.add(MicrosTimestampDriver.floor("2024-01-03"));
            toDrop.add(MicrosTimestampDriver.floor("2024-01-04"));
            toDrop.add(MicrosTimestampDriver.floor("2024-01-09"));

            try (TableWriter writer = getWriter(nativeToken)) {
                // Append an uncommitted row into the active partition before dropping it.
                TableWriter.Row row = writer.newRow(MicrosTimestampDriver.floor("2024-01-04T03:00:00.000000Z"));
                row.putLong(0, 7);
                row.putLong(2, 70);
                row.putVarchar(3, new Utf8String("uncommitted"));
                row.append();

                final long txnBefore = writer.getTxn();
                Assert.assertEquals(3, writer.removePartitions(toDrop));
                // 1 commit for uncommitted row + 1 commit for batched drop.
                Assert.assertEquals(txnBefore + 2, writer.getTxn());
                Assert.assertEquals(1, writer.getPartitionCount());
                Assert.assertEquals(2L, writer.size());
                Assert.assertEquals(MicrosTimestampDriver.floor("2024-01-02T01:00:00.000000Z"), writer.getMinTimestamp());
                Assert.assertEquals(MicrosTimestampDriver.floor("2024-01-02T02:00:00.000000Z"), writer.getMaxTimestamp());

                // Reuse the same writer immediately: append to surviving P2, add column, open P5.
                TableWriter.Row r2 = writer.newRow(MicrosTimestampDriver.floor("2024-01-02T03:00:00.000000Z"));
                r2.putLong(0, 8);
                r2.putLong(2, 80);
                r2.putVarchar(3, new Utf8String("p2_new"));
                r2.append();
                writer.commit();
                writer.addColumn("z", ColumnType.INT, AllowAllSecurityContext.INSTANCE);
                TableWriter.Row r5 = writer.newRow(MicrosTimestampDriver.floor("2024-01-05T01:00:00.000000Z"));
                r5.putLong(0, 9);
                r5.putLong(2, 90);
                r5.putVarchar(3, new Utf8String("p5"));
                r5.putInt(4, 900);
                r5.append();
                writer.commit();
            }

            assertQuery("t_active_native")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tts\ty\ts\tz
                            2\t2024-01-02T01:00:00.000000Z\tnull\t\tnull
                            3\t2024-01-02T02:00:00.000000Z\tnull\t\tnull
                            8\t2024-01-02T03:00:00.000000Z\t80\tp2_new\tnull
                            9\t2024-01-05T01:00:00.000000Z\t90\tp5\t900
                            """);

            // 2. Local Parquet surviving partition with columnTop > 0: dropping active partition lowers
            // partitionTimestampHi and keeps the Parquet partition readable and writable via O3.
            execute("CREATE TABLE t_active_pq (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO t_active_pq VALUES
                    (1, '2024-01-01T01:00:00.000000Z'),
                    (2, '2024-01-01T02:00:00.000000Z'),
                    (3, '2024-01-02T01:00:00.000000Z')
                    """);
            execute("ALTER TABLE t_active_pq CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            execute("ALTER TABLE t_active_pq ADD COLUMN y LONG");
            execute("INSERT INTO t_active_pq VALUES (4, '2024-01-02T02:00:00.000000Z', 40)");

            final TableToken pqToken = engine.verifyTableName("t_active_pq");
            toDrop.clear();
            toDrop.add(MicrosTimestampDriver.floor("2024-01-02"));
            try (TableWriter writer = getWriter(pqToken)) {
                Assert.assertEquals(1, writer.removePartitions(toDrop));
                Assert.assertEquals(1, writer.getPartitionCount());
                Assert.assertTrue(writer.getTxWriter().isPartitionParquet(0));
                Assert.assertEquals(MicrosTimestampDriver.floor("2024-01-01T02:00:00.000000Z"), writer.getMaxTimestamp());

                // Append into a new later day on the same writer (validates partitionTimestampHi was lowered).
                writer.addColumn("z", ColumnType.INT, AllowAllSecurityContext.INSTANCE);
                TableWriter.Row r3 = writer.newRow(MicrosTimestampDriver.floor("2024-01-03T01:00:00.000000Z"));
                r3.putLong(0, 5);
                r3.putLong(2, 50);
                r3.putInt(3, 500);
                r3.append();
                writer.commit();
            }

            assertQuery("t_active_pq")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tts\ty\tz
                            1\t2024-01-01T01:00:00.000000Z\tnull\tnull
                            2\t2024-01-01T02:00:00.000000Z\tnull\tnull
                            5\t2024-01-03T01:00:00.000000Z\t50\t500
                            """);

            // 3. Multi-piece composite surviving partition with columnTop > 0.
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, true);
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 1024);
            execute("CREATE TABLE t_active_comp (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t_active_comp SELECT x, timestamp_sequence('2024-01-01T00:00:00', 10_000_000L) FROM long_sequence(1000)");
            drainWalQueue();
            execute("INSERT INTO t_active_comp VALUES (9001, '2024-01-01T00:00:05.000000Z'), (9002, '2024-01-02T01:00:00.000000Z')");
            drainWalQueue();
            execute("ALTER TABLE t_active_comp ADD COLUMN y LONG");
            execute("INSERT INTO t_active_comp VALUES (9003, '2024-01-02T02:00:00.000000Z', 30)");
            drainWalQueue();

            final TableToken compToken = engine.verifyTableName("t_active_comp");
            toDrop.clear();
            toDrop.add(MicrosTimestampDriver.floor("2024-01-02"));
            try (TableWriter writer = getWriter(compToken)) {
                Assert.assertTrue("fixture: day 1 must be composite", writer.getTxWriter().isPartitionComposite(0));
                Assert.assertEquals(1, writer.removePartitions(toDrop));
                Assert.assertEquals(1, writer.getPartitionCount());
                Assert.assertEquals(1001L, writer.size());
                Assert.assertEquals(MicrosTimestampDriver.floor("2024-01-01T00:00:00.000000Z") + 999L * 10_000_000L, writer.getMaxTimestamp());
            }

            // Subsequent WAL insert into surviving composite day 1 and new day 3 must succeed cleanly.
            execute("INSERT INTO t_active_comp VALUES (9004, '2024-01-01T23:00:00.000000Z', 40), (9005, '2024-01-03T01:00:00.000000Z', 50)");
            drainWalQueue();
            assertQuery("SELECT count(), max(y) FROM t_active_comp")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count\tmax
                            1003\t50
                            """);

            // Drop the surviving composite partition and active partition together (multi-partition
            // path) to verify compositePartitionCount decrement and subsequent writes.
            toDrop.clear();
            toDrop.add(MicrosTimestampDriver.floor("2024-01-01"));
            toDrop.add(MicrosTimestampDriver.floor("2024-01-03"));
            try (TableWriter writer = getWriter(compToken)) {
                Assert.assertTrue("fixture: day 1 must remain composite", writer.getTxWriter().isPartitionComposite(0));
                Assert.assertEquals(2, writer.removePartitions(toDrop));
                Assert.assertEquals(0, writer.getPartitionCount());
                Assert.assertEquals(0L, writer.size());
            }

            execute("INSERT INTO t_active_comp VALUES (9006, '2024-01-04T01:00:00.000000Z', 60)");
            drainWalQueue();
            assertQuery("SELECT count(), max(y) FROM t_active_comp")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count\tmax
                            1\t60
                            """);
        });
    }

    @Test
    public void testRemovePartitionsSinglePassCompactionPrefixAndSparseSubset() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_compact (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            final long baseTs = MicrosTimestampDriver.floor("2024-01-01");
            // Create 40 hourly partitions, then add column y and insert an O3 row in every partition so
            // _cv holds per-partition columnTop entries alongside COL_TOP_DEFAULT_PARTITION.
            try (TableWriter writer = getWriter("t_compact")) {
                for (int h = 0; h < 40; h++) {
                    TableWriter.Row r = writer.newRow(baseTs + h * Micros.HOUR_MICROS + 1_000_000L);
                    r.putLong(0, h);
                    r.append();
                }
                writer.commit();
                writer.addColumn("y", ColumnType.LONG, AllowAllSecurityContext.INSTANCE);
                for (int h = 0; h < 40; h++) {
                    TableWriter.Row r = writer.newRow(baseTs + h * Micros.HOUR_MICROS + 2_000_000L);
                    r.putLong(0, 1000 + h);
                    r.putLong(2, 100 + h);
                    r.append();
                }
                writer.commit();
            }

            final TableToken token = engine.verifyTableName("t_compact");
            final LongList toDrop = new LongList();
            // Drop first 20 partitions (prefix) plus every odd partition from 21..37 (sparse), leaving
            // even partitions 20, 22, ..., 38 plus 39 (11 partitions = 22 rows).
            for (int h = 0; h < 20; h++) {
                toDrop.add(baseTs + h * Micros.HOUR_MICROS);
            }
            for (int h = 21; h < 39; h += 2) {
                toDrop.add(baseTs + h * Micros.HOUR_MICROS);
            }

            try (TableWriter writer = getWriter(token)) {
                final long txnBefore = writer.getTxn();
                Assert.assertEquals(29, writer.removePartitions(toDrop));
                Assert.assertEquals(txnBefore + 1, writer.getTxn());
                Assert.assertEquals(11, writer.getPartitionCount());
                Assert.assertEquals(22L, writer.size());
                Assert.assertEquals(baseTs + 20L * Micros.HOUR_MICROS + 1_000_000L, writer.getMinTimestamp());
                Assert.assertEquals(baseTs + 39L * Micros.HOUR_MICROS + 2_000_000L, writer.getMaxTimestamp());
            }

            assertQuery("SELECT count(), count(y), min(y), max(y) FROM t_compact")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count\tcount1\tmin\tmax
                            22\t11\t120\t139
                            """);
        });
    }

    @Test
    public void testActivityStampIgnoresReadOnlyLiveDayAboveWritableDay() throws Exception {
        // Rows aimed at a read-only live day restart nothing, whether it is the newest day or a day ahead of it holds
        // rows. The floor range check walks down from the live day, which is the newest partition or one that a binary
        // search finds, and stops at the writable day below the live floor.
        assertMemoryLeak(() -> {
            final long liveDay = MicrosTimestampDriver.floor("2024-01-02");
            final long firstCommitMicros = liveDay + 12 * Micros.HOUR_MICROS;
            setCurrentMicros(firstCommitMicros);
            try {
                execute("CREATE TABLE t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("""
                        INSERT INTO t VALUES
                            (1, '2024-01-01T01:00:00.000000Z'),
                            (2, '2024-01-02T01:00:00.000000Z'),
                            (3, '2024-01-02T10:00:00.000000Z')
                        """);
                final TableToken token = engine.verifyTableName("t");
                assertActivityStamp(token, firstCommitMicros);

                setCurrentMicros(liveDay + 13 * Micros.HOUR_MICROS);
                try (TableWriter writer = getWriter(token)) {
                    writer.getTxWriter().setPartitionReadOnly(1, true);
                    writer.bumpPartitionTableVersion();
                    // Older than the max timestamp: the O3 read-only skip drops the row.
                    appendRow(writer, "2024-01-02T02:00:00.000000Z", 4);
                    writer.commit();
                }
                assertActivityStamp(token, firstCommitMicros);

                // A row dated the next day opens a writable partition in the live range.
                final long nextDayCommitMicros = liveDay + 14 * Micros.HOUR_MICROS;
                setCurrentMicros(nextDayCommitMicros);
                try (TableWriter writer = getWriter(token)) {
                    appendRow(writer, "2024-01-03T00:00:00.000000Z", 5);
                    writer.commit();
                }
                assertActivityStamp(token, nextDayCommitMicros);

                // The next day's partition starts exactly at the live day's ceiling.
                setCurrentMicros(liveDay + 15 * Micros.HOUR_MICROS);
                try (TableWriter writer = getWriter(token)) {
                    appendRow(writer, "2024-01-02T03:00:00.000000Z", 6);
                    writer.commit();
                }
                assertActivityStamp(token, nextDayCommitMicros);
                assertQuery("t")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns("""
                                x\tts
                                1\t2024-01-01T01:00:00.000000Z
                                2\t2024-01-02T01:00:00.000000Z
                                3\t2024-01-02T10:00:00.000000Z
                                5\t2024-01-03T00:00:00.000000Z
                                """);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testActivityStampIgnoresReadOnlyLiveFloorBelowFutureDays() throws Exception {
        // Future-dated days lie past the live day. A commit finds the days of its floor range by binary search, not by a
        // walk from the newest day: rows aimed at a read-only live day restart nothing, rows for a writable day between
        // it and the future days do.
        assertMemoryLeak(() -> {
            final long liveDay = MicrosTimestampDriver.floor("2024-01-02");
            final long firstCommitMicros = liveDay + 12 * Micros.HOUR_MICROS;
            setCurrentMicros(firstCommitMicros);
            try {
                execute("CREATE TABLE t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("""
                        INSERT INTO t VALUES
                            (1, '2024-01-02T01:00:00.000000Z'),
                            (2, '2024-01-05T00:00:00.000000Z'),
                            (3, '2024-01-06T00:00:00.000000Z'),
                            (4, '2024-01-07T00:00:00.000000Z')
                        """);
                final TableToken token = engine.verifyTableName("t");
                assertActivityStamp(token, firstCommitMicros);

                setCurrentMicros(liveDay + 13 * Micros.HOUR_MICROS);
                try (TableWriter writer = getWriter(token)) {
                    writer.getTxWriter().setPartitionReadOnly(0, true);
                    writer.bumpPartitionTableVersion();
                    // The O3 read-only skip drops the row.
                    appendRow(writer, "2024-01-02T02:00:00.000000Z", 5);
                    writer.commit();
                }
                assertActivityStamp(token, firstCommitMicros);

                final long betweenCommitMicros = liveDay + 14 * Micros.HOUR_MICROS;
                setCurrentMicros(betweenCommitMicros);
                try (TableWriter writer = getWriter(token)) {
                    appendRow(writer, "2024-01-03T00:00:00.000000Z", 6);
                    writer.commit();
                }
                assertActivityStamp(token, betweenCommitMicros);
                assertQuery("t")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns("""
                                x\tts
                                1\t2024-01-02T01:00:00.000000Z
                                6\t2024-01-03T00:00:00.000000Z
                                2\t2024-01-05T00:00:00.000000Z
                                3\t2024-01-06T00:00:00.000000Z
                                4\t2024-01-07T00:00:00.000000Z
                                """);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testActivityStampRestartsOnAttachIntoLiveRange() throws Exception {
        assertAttachIntoLiveRangeRestartsActivityStamp(false);
    }

    @Test
    public void testActivityStampRestartsOnPartitionRepair() throws Exception {
        // A writer that opens a table whose _txn lists a partition directory that is gone rewrites _txn without its
        // rows. That changes the live range, so the activity stamp restarts at the repair: a storage policy reads an
        // unset stamp as a table no commit of this release has touched, idle since the policy job started.
        assertMemoryLeak(() -> {
            final long liveHour = MicrosTimestampDriver.floor("2024-01-01T10:00:00.000000Z");
            setCurrentMicros(liveHour);
            try {
                execute("CREATE TABLE t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
                execute("INSERT INTO t VALUES (1, '2024-01-01T09:30:00.000000Z'), (2, '2024-01-01T10:00:00.000000Z')");
                final TableToken token = engine.verifyTableName("t");
                assertActivityStamp(token, liveHour);

                final long lostHour = MicrosTimestampDriver.floor("2024-01-01T09:00:00.000000Z");
                final long nameTxn;
                try (TableReader reader = engine.getReader(token)) {
                    nameTxn = reader.getTxFile().getPartitionNameTxn(reader.getTxFile().getPartitionIndex(lostHour));
                }
                engine.releaseAllReaders();
                engine.releaseAllWriters();
                try (Path path = new Path().of(configuration.getDbRoot()).concat(token)) {
                    TableUtils.setPathForNativePartition(path, ColumnType.TIMESTAMP, PartitionBy.HOUR, lostHour, nameTxn);
                    Assert.assertTrue(configuration.getFilesFacade().rmdir(path));
                }

                final long repairMicros = liveHour + 5 * Micros.MINUTE_MICROS;
                setCurrentMicros(repairMicros);
                try (TableWriter writer = getWriter(token)) {
                    Assert.assertEquals(repairMicros, writer.getTxWriter().getActivePartitionLastCommitMicros());
                }
                assertActivityStamp(token, repairMicros);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testActivityStampRestartsOnRowAtLiveFloor() throws Exception {
        assertRowAtLiveFloorRestartsActivityStamp(false);
    }

    @Test
    public void testActivityStampRestartsOnUpdate() throws Exception {
        assertUpdateRestartsActivityStamp(false);
    }

    @Test
    public void testActivityStampRestartsOnWalAttachIntoLiveRange() throws Exception {
        assertAttachIntoLiveRangeRestartsActivityStamp(true);
    }

    @Test
    public void testActivityStampRestartsOnWalRowAtLiveFloor() throws Exception {
        assertRowAtLiveFloorRestartsActivityStamp(true);
    }

    @Test
    public void testActivityStampRestartsOnWalUpdate() throws Exception {
        assertUpdateRestartsActivityStamp(true);
    }

    @Test
    public void testActivityStampSearchesPartitionsOnlyBelowNewestDay() throws Exception {
        // A commit into the newest logical partition finds the end of its floor range at the end of the partition list.
        // Only a commit below a newer partition, here into the live day below a future-dated day, searches the list.
        assertMemoryLeak(() -> {
            final long liveDay = MicrosTimestampDriver.floor("2024-01-02");
            final long firstCommitMicros = liveDay + 12 * Micros.HOUR_MICROS;
            setCurrentMicros(firstCommitMicros);
            try {
                execute("CREATE TABLE t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                final TableToken token = engine.verifyTableName("t");
                try (TableWriter writer = getWriter(token)) {
                    final long floorRangeSearches = writer.getFloorRangeSearchCount();
                    appendRow(writer, "2024-01-02T01:00:00.000000Z", 1);
                    appendRow(writer, "2024-01-07T00:00:00.000000Z", 2);
                    writer.commit();
                    assertActivityStamp(token, firstCommitMicros);
                    Assert.assertEquals(floorRangeSearches, writer.getFloorRangeSearchCount());

                    final long newestDayCommitMicros = firstCommitMicros + Micros.SECOND_MICROS;
                    setCurrentMicros(newestDayCommitMicros);
                    appendRow(writer, "2024-01-07T01:00:00.000000Z", 3);
                    writer.commit();
                    assertActivityStamp(token, newestDayCommitMicros);
                    Assert.assertEquals(floorRangeSearches, writer.getFloorRangeSearchCount());

                    final long liveDayCommitMicros = newestDayCommitMicros + Micros.SECOND_MICROS;
                    setCurrentMicros(liveDayCommitMicros);
                    appendRow(writer, "2024-01-02T02:00:00.000000Z", 4);
                    writer.commit();
                    assertActivityStamp(token, liveDayCommitMicros);
                    Assert.assertEquals(floorRangeSearches + 1, writer.getFloorRangeSearchCount());
                }
                assertQuery("t")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns("""
                                x\tts
                                1\t2024-01-02T01:00:00.000000Z
                                4\t2024-01-02T02:00:00.000000Z
                                2\t2024-01-07T00:00:00.000000Z
                                3\t2024-01-07T01:00:00.000000Z
                                """);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testActivityStampStaysInsideTheStampedSecond() throws Exception {
        // The stamp holds whole seconds, rounded up. A live commit later in the stamped second, or exactly at its end,
        // leaves it as it is and skips working out the live range; the first commit past it works it out and moves
        // the stamp to the next second.
        assertMemoryLeak(() -> {
            final long liveDay = MicrosTimestampDriver.floor("2024-01-02");
            final long firstCommit = liveDay + 12 * Micros.HOUR_MICROS + 200 * Micros.MILLI_MICROS;
            setCurrentMicros(firstCommit);
            try {
                execute("CREATE TABLE t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO t VALUES (1, '2024-01-01T01:00:00.000000Z'), (2, '2024-01-02T01:00:00.000000Z')");
                final TableToken token = engine.verifyTableName("t");
                final long stampedSecond = liveDay + 12 * Micros.HOUR_MICROS + Micros.SECOND_MICROS;
                assertActivityStamp(token, stampedSecond);

                try (TableWriter writer = getWriter(token)) {
                    final long liveRangeChecks = writer.getLiveRangeCheckCount();
                    setCurrentMicros(firstCommit + 300 * Micros.MILLI_MICROS);
                    appendRow(writer, "2024-01-02T02:00:00.000000Z", 3);
                    writer.commit();
                    assertActivityStamp(token, stampedSecond);
                    Assert.assertEquals(liveRangeChecks, writer.getLiveRangeCheckCount());

                    setCurrentMicros(stampedSecond);
                    appendRow(writer, "2024-01-02T03:00:00.000000Z", 4);
                    writer.commit();
                    assertActivityStamp(token, stampedSecond);
                    Assert.assertEquals(liveRangeChecks, writer.getLiveRangeCheckCount());

                    setCurrentMicros(stampedSecond + 1);
                    appendRow(writer, "2024-01-02T04:00:00.000000Z", 5);
                    writer.commit();
                    assertActivityStamp(token, stampedSecond + Micros.SECOND_MICROS);
                    Assert.assertEquals(liveRangeChecks + 1, writer.getLiveRangeCheckCount());
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testActivityStampWalApplyFoldsOnlyPastTheStampedSecond() throws Exception {
        // An apply commit folds the max timestamps of the transactions it applies into the activity tracker only when
        // it falls past the stamped second: the stamp holds whole seconds, so no other commit in that second reads the
        // tracker.
        assertMemoryLeak(() -> {
            final long liveDay = MicrosTimestampDriver.floor("2024-01-02");
            final long firstCommit = liveDay + 12 * Micros.HOUR_MICROS + 200 * Micros.MILLI_MICROS;
            setCurrentMicros(firstCommit);
            try {
                execute("CREATE TABLE t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("INSERT INTO t VALUES (1, '2024-01-02T01:00:00.000000Z')");
                drainWalQueue();
                final TableToken token = engine.verifyTableName("t");
                final long stampedSecond = liveDay + 12 * Micros.HOUR_MICROS + Micros.SECOND_MICROS;
                assertActivityStamp(token, stampedSecond);
                final long folds = getWalTxnActivityFoldCount(token);

                // Later in the stamped second, and exactly at its end: the apply commits fold nothing.
                setCurrentMicros(firstCommit + 300 * Micros.MILLI_MICROS);
                execute("INSERT INTO t VALUES (2, '2024-01-02T02:00:00.000000Z')");
                execute("INSERT INTO t VALUES (3, '2024-01-02T03:00:00.000000Z')");
                drainWalQueue();
                setCurrentMicros(stampedSecond);
                execute("INSERT INTO t VALUES (4, '2024-01-02T04:00:00.000000Z')");
                drainWalQueue();
                assertActivityStamp(token, stampedSecond);
                Assert.assertEquals(folds, getWalTxnActivityFoldCount(token));

                // The first apply commit past it folds its transaction and moves the stamp.
                setCurrentMicros(stampedSecond + 1);
                execute("INSERT INTO t VALUES (5, '2024-01-02T05:00:00.000000Z')");
                drainWalQueue();
                assertActivityStamp(token, stampedSecond + Micros.SECOND_MICROS);
                Assert.assertEquals(folds + 1, getWalTxnActivityFoldCount(token));
                assertQuery("t")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns("""
                                x\tts
                                1\t2024-01-02T01:00:00.000000Z
                                2\t2024-01-02T02:00:00.000000Z
                                3\t2024-01-02T03:00:00.000000Z
                                4\t2024-01-02T04:00:00.000000Z
                                5\t2024-01-02T05:00:00.000000Z
                                """);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testAddColumnAndOpenWriterByDay() throws Exception {
        testAddColumnAndOpenWriter(PartitionBy.DAY, 1000);
    }

    @Test
    public void testAddColumnAndOpenWriterByMonth() throws Exception {
        testAddColumnAndOpenWriter(PartitionBy.MONTH, 1000);
    }

    @Test
    public void testAddColumnAndOpenWriterByWeek() throws Exception {
        testAddColumnAndOpenWriter(PartitionBy.WEEK, 1000);
    }

    @Test
    public void testAddColumnAndOpenWriterByYear() throws Exception {
        testAddColumnAndOpenWriter(PartitionBy.YEAR, 1000);
    }

    @Test
    public void testAddColumnAndOpenWriterNonPartitioned() throws Exception {
        testAddColumnAndOpenWriter(PartitionBy.NONE, 100000);
    }

    @Test
    public void testAddColumnCannotRemoveMeta() throws Exception {
        final String abcColumnNamePattern = Files.SEPARATOR + "abc.d";
        testUnrecoverableAddColumn(new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.containsAscii(name, abcColumnNamePattern)) {
                    return -1;
                }
                return super.openRW(name, opts);
            }

            @Override
            public boolean removeQuiet(LPSZ name) {
                return !Utf8s.endsWithAscii(name, TableUtils.META_FILE_NAME) && super.removeQuiet(name);
            }

            @Override
            public int rename(LPSZ name1, LPSZ name2) {
                if (Utf8s.endsWithAscii(name1, TableUtils.META_FILE_NAME)
                        && !Utf8s.containsAscii(name2, ".prev")) {
                    return -1;
                }
                return super.rename(name1, name2);
            }
        });
    }

    @Test
    public void testAddColumnCannotRenameMeta() throws Exception {
        testAddColumnUnrecoverableFault(new MetaRenameDenyingFacade());
    }

    @Test
    public void testAddColumnCannotRenameMetaSwap() throws Exception {
        testAddColumnUnrecoverableFault(new SwapMetaRenameDenyingFacade());
    }

    @Test
    public void testAddColumnCannotRenameMetaSwapAndUseIndexedPrevMeta() throws Exception {
        TestFilesFacade ff = new SwapMetaRenameDenyingFacade() {
            int count = 5;

            @Override
            public int rename(LPSZ from, LPSZ to) {
                return (!Utf8s.containsAscii(to, TableUtils.META_PREV_FILE_NAME) || --count <= 0)
                        && super.rename(from, to) == Files.FILES_RENAME_OK ? Files.FILES_RENAME_OK
                        : Files.FILES_RENAME_ERR_OTHER;
            }
        };
        testAddColumnUnrecoverableFault(ff);
    }

    @Test
    public void testAddColumnCannotTouchSymbolMapFile() throws Exception {
        String abcColumnNamePattern = Files.SEPARATOR + "abc.d";
        FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean touch(LPSZ path) {
                return !Utf8s.containsAscii(path, abcColumnNamePattern) && super.touch(path);
            }
        };
        testAddColumnRecoverableNoFault(ff);
    }

    @Test
    public void testAddColumnCommitPartitioned() {
        int count = 10000;
        create(FF, PartitionBy.DAY, count);
        Rnd rnd = new Rnd();
        long interval = 60000L * 1000L;
        long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");
        try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
            ts = populateProducts(writer, rnd, ts, count, interval);
            Assert.assertEquals(count, writer.size());
            writer.addColumn("abc", ColumnType.STRING, AllowAllSecurityContext.INSTANCE);
            // add more data including updating new column
            ts = populateTable2(writer, rnd, count, ts, interval);
            Assert.assertEquals(2 * count, writer.size());
            writer.rollback();
        }

        // append more
        try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
            populateTable2(writer, rnd, count, ts, interval);
            writer.commit();
            Assert.assertEquals(2 * count, writer.size());
        }
    }

    @Test
    public void testAddColumnConcurrentWithDataUpdates() throws Throwable {
        ConcurrentLinkedQueue<Throwable> exceptions = new ConcurrentLinkedQueue<>();
        assertMemoryLeak(() -> {
            CyclicBarrier barrier = new CyclicBarrier(2);
            AtomicInteger columnsAdded = new AtomicInteger();
            AtomicInteger insertCount = new AtomicInteger();
            int totalColAddCount = 1000;
            setProperty(PropertyKey.CAIRO_WRITER_COMMAND_QUEUE_CAPACITY, Numbers.ceilPow2(2 * totalColAddCount));
            int tableId = 11;
            // Reduce disk space by for the test run.
            setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, 1 << 20); // 1MB

            TableModel model = new TableModel(configuration, "testAddColumnConcurrentWithDataUpdates", PartitionBy.NONE);
            model.timestamp(timestampType);
            TableToken token;
            try (
                    Path path = new Path();
                    MemoryMARW mem = Vm.getCMARWInstance()
            ) {
                token = TestUtils.createTable(engine, mem, path, model, tableId, model.getTableName());
            }

            // Write data in a loop getting writer in and out of pool
            Thread writeDataThread = new Thread(() -> {
                TestUtils.await(barrier);
                int i = 0;
                while (columnsAdded.get() < totalColAddCount && exceptions.isEmpty()) {
                    try (TableWriter writer = getWriter(token)) {
                        TableWriter.Row row = writer.newRow(timestampDriver.fromHours(i++));
                        row.append();
                        writer.commit();
                        insertCount.incrementAndGet();
                    } catch (EntryUnavailableException ex) {
                        // continue
                    } catch (Throwable e) {
                        exceptions.add(e);
                        LOG.error().$(e).$();
                        throw e;
                    } finally {
                        Path.clearThreadLocals();
                    }

                }
            });

            Thread addColumnsThread = new Thread(() -> {
                try {
                    TestUtils.await(barrier);
                    AlterOperationBuilder alterOperationBuilder = new AlterOperationBuilder();
                    for (int i = 0; i < totalColAddCount; i++) {
                        alterOperationBuilder.clear();
                        String columnName = "col" + i;
                        alterOperationBuilder
                                .ofAddColumn(0, token, tableId)
                                .ofAddColumn(columnName, 5, ColumnType.INT, 0, false, IndexType.NONE, 0);
                        AlterOperation alterOp = alterOperationBuilder.build();
                        alterOp.withSecurityContext(AllowAllSecurityContext.INSTANCE);
                        try (TableWriter writer = engine.getWriterOrPublishCommand(token, alterOp)) {
                            if (writer != null) {
                                writer.publishAsyncWriterCommand(alterOp);
                            }
                        }
                        columnsAdded.incrementAndGet();
                    }
                } catch (Throwable e) {
                    exceptions.add(e);
                    LOG.error().$(e).$();
                    throw e;
                } finally {
                    Path.clearThreadLocals();
                }
            });
            writeDataThread.start();
            addColumnsThread.start();

            writeDataThread.join();
            addColumnsThread.join();

            if (!exceptions.isEmpty()) {
                for (Throwable ex : exceptions) {
                    ex.printStackTrace(System.out);
                }
                Assert.fail();
            }
            Assert.assertTrue(insertCount.get() > 0);

            try (TableReader rdr = getReader(token)) {
                Assert.assertEquals(totalColAddCount + 1, rdr.getColumnCount());
            }

            LOG.infoW().$("total reload count ").$(insertCount.get()).$();
        });
    }

    @Test
    public void testAddColumnDuplicate() {
        long ts = populateTable(FF, PartitionBy.MONTH);
        try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
            try {
                writer.addColumn("supplier", ColumnType.BOOLEAN, AllowAllSecurityContext.INSTANCE);
                Assert.fail();
            } catch (CairoException ignore) {
            }
            populateProducts(writer, new Rnd(), ts, 10000, 6000 * 1000L);
            writer.commit();
            Assert.assertEquals(20000, writer.size());
        }
    }

    @Test
    public void testAddColumnFailToRemoveSymbolMapFiles() throws Exception {
        String abcColumnNamePatternK = Files.SEPARATOR + "abc.k";
        testAddColumnRecoverableNoFault(new TestFilesFacadeImpl() {

            @Override
            public boolean exists(LPSZ path) {
                return Utf8s.containsAscii(path, abcColumnNamePatternK) || super.exists(path);
            }

            @Override
            public boolean removeQuiet(LPSZ name) {
                return !Utf8s.containsAscii(name, abcColumnNamePatternK) && super.removeQuiet(name);
            }
        });
    }

    @Test
    public void testAddColumnFileOpenFail() throws Exception {
        String abcColumnNamePattern = Files.SEPARATOR + "abc.d";
        testAddColumnUnrecoverableFault(new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.containsAscii(name, abcColumnNamePattern)) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        });
    }

    @Test
    public void testAddColumnFileOpenFail2() throws Exception {
        String abcColumnNamePattern = Files.SEPARATOR + "abc.k";
        testAddColumnUnrecoverableFault(new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.containsAscii(name, abcColumnNamePattern)) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        });
    }

    @Test
    public void testAddColumnFileOpenFail3() throws Exception {
        String abcColumnNamePattern = Files.SEPARATOR + "abc.d";
        testUnrecoverableAddColumn(new TestFilesFacadeImpl() {
            int count = 1;

            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.containsAscii(name, abcColumnNamePattern)) {
                    return -1;
                }
                return super.openRW(name, opts);
            }

            @Override
            public int rename(LPSZ from, LPSZ to) {
                return !(Utf8s.endsWithAscii(from, TableUtils.META_PREV_FILE_NAME) && --count == 0)
                        && super.rename(from, to) == Files.FILES_RENAME_OK ? Files.FILES_RENAME_OK : Files.FILES_RENAME_ERR_OTHER;
            }
        });
    }

    @Test
    public void testAddColumnFileOpenFail4() throws Exception {
        String abcColumnNamePattern = Files.SEPARATOR + "abc.d";
        testAddColumnUnrecoverableFault(new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.containsAscii(name, abcColumnNamePattern)) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        });
    }

    @Test
    public void testAddColumnFileOpenFailAndIndexedPrev() throws Exception {
        String abcColumnNamePattern = Files.SEPARATOR + "abc.d";
        testUnrecoverableAddColumn(new TestFilesFacadeImpl() {
            int count = 2;
            int toCount = 5;

            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.containsAscii(name, abcColumnNamePattern)) {
                    return -1;
                }
                return super.openRW(name, opts);
            }

            @Override
            public int rename(LPSZ from, LPSZ to) {
                return (!Utf8s.containsAscii(from, TableUtils.META_PREV_FILE_NAME) || --count <= 0)
                        && (!Utf8s.containsAscii(to, TableUtils.META_PREV_FILE_NAME) || --toCount <= 0)
                        && super.rename(from, to) == Files.FILES_RENAME_OK ? Files.FILES_RENAME_OK : Files.FILES_RENAME_ERR_OTHER;
            }
        });
    }

    @Test
    public void testAddColumnHavingTroubleCreatingMetaSwap() {
        int N = 10000;
        create(FF, PartitionBy.DAY, N);
        FilesFacade ff = new TestFilesFacadeImpl() {
            int count = 5;

            @Override
            public boolean exists(LPSZ path) {
                return Utf8s.containsAscii(path, TableUtils.META_SWAP_FILE_NAME) || super.exists(path);
            }

            @Override
            public boolean removeQuiet(LPSZ name) {
                if (Utf8s.containsAscii(name, TableUtils.META_SWAP_FILE_NAME)) {
                    return --count < 0;
                }
                return super.removeQuiet(name);
            }
        };

        try (TableWriter writer = newOffPoolWriter(new DefaultTestCairoConfiguration(root) {
            @Override
            public @NotNull FilesFacade getFilesFacade() {
                return ff;
            }
        }, PRODUCT)) {
            writer.addColumn("xyz", ColumnType.STRING, AllowAllSecurityContext.INSTANCE);
            long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");

            Rnd rnd = new Rnd();
            populateProducts(writer, rnd, ts, N, 6 * 60000 * 1000L);
            writer.commit();
            Assert.assertEquals(N, writer.size());
        }
    }

    @Test
    public void testAddColumnMetaOpenFail() throws Exception {
        testUnrecoverableAddColumn(new TestFilesFacadeImpl() {
            int counter = 2;

            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.containsAscii(name, TableUtils.META_SWAP_FILE_NAME)) {
                    counter = 1;
                    return -1;
                }
                if (Utf8s.endsWithAscii(name, TableUtils.META_FILE_NAME) && --counter == 0) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        });
    }

    @Test
    public void testAddColumnActualDirectoryFsyncFailurePoisonsEngine() throws Exception {
        // TableWriter takes no table-directory fsync on Windows (there are no directory handles to
        // fsync), so the fault this facade arms is never reached there and addColumn succeeds.
        // The test is POSIX-only by the shape of the product code.
        org.junit.Assume.assumeFalse("table directory fsync seam is POSIX-only", Os.isWindows());
        // The engine decides the stop from the instance's mode, so pin it too, not only the writer's.
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
        try {
            assertMemoryLeak(() -> {
                populateTable();
                final class TableDirSyncFailureFacade extends TestFilesFacadeImpl {
                    private boolean isArmed;
                    private boolean isCounting;
                    private int syncFailureCount;
                    private long tableDirFd = -1;

                    @Override
                    public void fsyncAndClose(long fd) {
                        if (isCounting && fd == tableDirFd) {
                            syncFailureCount++;
                            if (isArmed) {
                                isArmed = false;
                                super.close(fd);
                                throw CairoException.dataSyncFailure(this, 5, "fsyncAndClose", "injected metadata directory fsync failure");
                            }
                        }
                        super.fsyncAndClose(fd);
                    }

                    @Override
                    public long openRONoCache(LPSZ name) {
                        final long fd = super.openRONoCache(name);
                        if (isCounting && Utf8s.endsWithAscii(name, PRODUCT_FS)) {
                            tableDirFd = fd;
                        }
                        return fd;
                    }
                }
                final TableDirSyncFailureFacade ff = new TableDirSyncFailureFacade();
                final CairoConfiguration testConfiguration = new DefaultTestCairoConfiguration(root) {
                    @Override
                    public int getCommitMode() {
                        // The swap-time table-dir fsyncs this facade targets are skipped under NOSYNC. Pin a
                        // mode that takes them, so the test still runs under a nosync sweep.
                        return CommitMode.ADAPTIVE;
                    }

                    @Override
                    public @NotNull FilesFacade getFilesFacade() {
                        return ff;
                    }
                };

                try (TableWriter writer = newOffPoolWriter(testConfiguration, PRODUCT)) {
                    ff.isCounting = true;
                    ff.isArmed = true;
                    try {
                        writer.addColumn("fatal_col", ColumnType.BINARY, AllowAllSecurityContext.INSTANCE);
                        Assert.fail("actual directory fsync failure must be fatal");
                    } catch (CairoError expected) {
                        Assert.assertTrue(CairoException.isDataSyncFailure(expected));
                    }
                    Assert.assertEquals(1, ff.syncFailureCount);
                    Assert.assertTrue(engine.isDurabilityFailed());
                }
            });
        } finally {
            engine.resetDurabilityFailure();
        }
    }

    @Test
    public void testAddColumnPostSwapTableDirFsyncFailureCanBeRetried() throws Exception {
        testAddColumnTableDirFsyncFailureCanBeRetried(2);
    }

    @Test
    public void testAddColumnPreSwapTableDirFsyncFailureCanBeRetried() throws Exception {
        testAddColumnTableDirFsyncFailureCanBeRetried(1);
    }

    private void testAddColumnTableDirFsyncFailureCanBeRetried(int failAtDirOpen) throws Exception {
        // Same seam as testAddColumnActualDirectoryFsyncFailurePoisonsEngine: no directory fsync on Windows.
        org.junit.Assume.assumeFalse("table directory fsync seam is POSIX-only", Os.isWindows());
        assertMemoryLeak(() -> {
            populateTable();
            final class TableDirOpenFailureFacade extends TestFilesFacadeImpl {
                private int tableDirOpensUntilFailure;

                void arm(int failAt) {
                    tableDirOpensUntilFailure = failAt;
                }

                @Override
                public long openRONoCache(LPSZ name) {
                    if (tableDirOpensUntilFailure > 0
                            && Utf8s.endsWithAscii(name, PRODUCT_FS)
                            && --tableDirOpensUntilFailure == 0) {
                        return -1;
                    }
                    return super.openRONoCache(name);
                }
            }
            final TableDirOpenFailureFacade ff = new TableDirOpenFailureFacade();
            final CairoConfiguration testConfiguration = new DefaultTestCairoConfiguration(root) {
                @Override
                public int getCommitMode() {
                    // The swap-time table-dir fsyncs this facade targets are skipped under NOSYNC. Pin a mode
                    // that takes them, so the test still runs under a nosync sweep.
                    return CommitMode.ADAPTIVE;
                }

                @Override
                public @NotNull FilesFacade getFilesFacade() {
                    return ff;
                }
            };

            try (TableWriter writer = newOffPoolWriter(testConfiguration, PRODUCT)) {
                Assert.assertEquals(20, writer.getColumnCount());
                ff.arm(failAtDirOpen);
                try {
                    writer.addColumn("retry_col", ColumnType.BINARY, AllowAllSecurityContext.INSTANCE);
                    Assert.fail("directory fsync failure expected");
                } catch (CairoException expected) {
                    // The failed DDL must restore the live writer before reporting the failure.
                }
                Assert.assertEquals(20, writer.getColumnCount());
            }

            try (TableWriter writer = newOffPoolWriter(testConfiguration, PRODUCT)) {
                Assert.assertEquals("failed DDL must stay rolled back after reopen", 20, writer.getColumnCount());
                writer.addColumn("retry_col", ColumnType.BINARY, AllowAllSecurityContext.INSTANCE);
                Assert.assertEquals(22, writer.getColumnCount());
            }

            try (TableWriter writer = newOffPoolWriter(testConfiguration, PRODUCT)) {
                Assert.assertEquals("retried DDL must survive reopen", 22, writer.getColumnCount());
            }
        });
    }

    @Test
    public void testAddColumnNonPartitioned() {
        int N = 100000;
        create(FF, PartitionBy.NONE, N);
        try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
            writer.addColumn("xyz", ColumnType.STRING, AllowAllSecurityContext.INSTANCE);
            long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");

            Rnd rnd = new Rnd();
            populateProducts(writer, rnd, ts, N, 60L * 60000L * 1000L);
            writer.commit();
            Assert.assertEquals(N, writer.size());
        }
    }

    @Test
    public void testAddColumnPartitioned() {
        int N = 10000;
        create(FF, PartitionBy.DAY, N);
        try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
            writer.addColumn("xyz", ColumnType.STRING, AllowAllSecurityContext.INSTANCE);
            long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");

            Rnd rnd = new Rnd();
            populateProducts(writer, rnd, ts, N, 60000 * 1000L);
            writer.commit();
            Assert.assertEquals(N, writer.size());
        }
    }

    @Test
    public void testAddColumnRepairFail() throws Exception {
        testAddColumnErrorFollowedByRepairFail(new FilesFacadeImpl() {
            int counter = 2;

            @Override
            public long openRW(LPSZ name, int opts) {
                // Cannot write to _meta.swp
                if (Utf8s.containsAscii(name, TableUtils.META_SWAP_FILE_NAME)) {
                    counter = 1;
                    return -1;
                }
                // And cannot open _meta file to re-read unmodified metadata once.
                if (Utf8s.endsWithAscii(name, TableUtils.META_FILE_NAME) && --counter == 0) {
                    return -1;
                }
                return super.openRW(name, opts);
            }

            @Override
            public boolean removeQuiet(LPSZ name) {
                return !Utf8s.endsWithAscii(name, TableUtils.META_FILE_NAME) && super.removeQuiet(name);
            }
        });
    }

    @Test
    public void testAddColumnRepairFail2() throws Exception {
        testAddColumnErrorFollowedByRepairFail(new FilesFacadeImpl() {
            int counter = 1;

            @Override
            public int rename(LPSZ from, LPSZ to) {
                // DDL fails because we can't rename _meta.swp to _meta
                if (Utf8s.containsAscii(from, TableUtils.META_SWAP_FILE_NAME)) {
                    return -1;
                }
                // Also we can't rename _meta.prev to _meta once so that writer become distressed
                if (Utf8s.containsAscii(from, TableUtils.META_PREV_FILE_NAME) && --counter == 0) {
                    return -1;
                }
                // But rollback from meta.prev to _meta is ok
                return super.rename(from, to);
            }
        });
    }

    @Test
    public void testAddColumnSwpFileDelete() throws Exception {
        assertMemoryLeak(() -> {
            populateTable();
            // simulate existence of _meta.swp

            final TestFilesFacade ff = new TestFilesFacade() {
                boolean deleteAttempted = false;

                @Override
                public boolean exists(LPSZ path) {
                    return Utf8s.endsWithAscii(path, TableUtils.META_SWAP_FILE_NAME) || super.exists(path);
                }

                @Override
                public boolean removeQuiet(LPSZ name) {
                    if (Utf8s.endsWithAscii(name, TableUtils.META_SWAP_FILE_NAME)) {
                        return deleteAttempted = true;
                    }
                    return super.removeQuiet(name);
                }

                @Override
                public boolean wasCalled() {
                    return deleteAttempted;
                }
            };

            try (TableWriter writer = newOffPoolWriter(new DefaultTestCairoConfiguration(root) {
                @Override
                public @NotNull FilesFacade getFilesFacade() {
                    return ff;
                }
            }, PRODUCT)) {
                Assert.assertEquals(20, writer.getColumnCount());
                writer.addColumn("abc", ColumnType.STRING, AllowAllSecurityContext.INSTANCE);
                Assert.assertEquals(22, writer.getColumnCount());
                Assert.assertTrue(ff.wasCalled());
            }
        });
    }

    @Test
    public void testAddColumnSwpFileDeleteFail() throws Exception {
        // simulate existence of _meta.swp
        testAddColumnUnrecoverableFault(new FailMetadataSwapFilesFacade());
    }

    @Test
    public void testAddColumnToNonEmptyNonPartitioned() {
        int n = 10000;
        create(FF, PartitionBy.NONE, n);
        populateAndColumnPopulate(n);
    }

    @Test
    public void testAddColumnToNonEmptyPartitioned() {
        int n = 10000;
        create(FF, PartitionBy.DAY, n);
        populateAndColumnPopulate(n);
    }

    @Test
    public void testAddIndexAndFailOnceByDay() throws Exception {

        final FilesFacade ff = new TestFilesFacadeImpl() {
            int count = 5;

            @Override
            public long openRO(LPSZ name) {
                if (Utf8s.endsWithAscii(name, "supplier.d") && count-- == 0) {
                    return -1;
                }
                return super.openRO(name);
            }
        };

        final CairoConfiguration configuration = new DefaultTestCairoConfiguration(AbstractCairoTest.configuration.getDbRoot()) {
            @Override
            public @NotNull FilesFacade getFilesFacade() {
                return ff;
            }
        };

        testAddIndexAndFailToIndexHalfWay(configuration, PartitionBy.DAY, 1000);
    }

    @Test
    public void testAddIndexAndFailOnceByNone() throws Exception {

        final FilesFacade ff = new TestFilesFacadeImpl() {
            int count = 1;

            @Override
            public boolean touch(LPSZ path) {
                if (Utf8s.endsWithAscii(path, "supplier.v") && --count == 0) {
                    return false;
                }
                return super.touch(path);
            }
        };

        final CairoConfiguration configuration = new DefaultTestCairoConfiguration(AbstractCairoTest.configuration.getDbRoot()) {
            @Override
            public @NotNull FilesFacade getFilesFacade() {
                return ff;
            }
        };

        testAddIndexAndFailToIndexHalfWay(configuration, PartitionBy.NONE, 500);
    }

    @Test
    public void testAddUnsupportedIndex() throws Exception {
        assertMemoryLeak(() -> {
            TableModel model = new TableModel(configuration, "x", PartitionBy.NONE)
                    .col("a", ColumnType.SYMBOL).cached(true)
                    .col("b", ColumnType.STRING)
                    .timestamp(timestampType);
            AbstractCairoTest.create(model);

            final int N = 1000;
            try (TableWriter writer = newOffPoolWriter(configuration, "x")) {
                final Rnd rnd = new Rnd();
                for (int i = 0; i < N; i++) {
                    TableWriter.Row r = writer.newRow();
                    r.putSym(0, rnd.nextChars(3));
                    r.putStr(1, rnd.nextChars(10));
                    r.append();
                }
                writer.commit();

                try {
                    writer.addColumn("c", ColumnType.STRING, 0, false, IndexType.BITMAP, 1024, false, AllowAllSecurityContext.INSTANCE);
                    Assert.fail();
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "only supported");
                }

                for (int i = 0; i < N; i++) {
                    TableWriter.Row r = writer.newRow();
                    r.putSym(0, rnd.nextChars(3));
                    r.putStr(1, rnd.nextChars(10));
                    r.append();
                }
                writer.commit();

                // re-add column  with index flag switched off
                writer.addColumn("c", ColumnType.STRING, 0, false, IndexType.NONE, 0, false, AllowAllSecurityContext.INSTANCE);
            }
        });
    }

    @Test
    public void testAddUnsupportedIndexCapacity() throws Exception {
        assertMemoryLeak(() -> {
            TableModel model = new TableModel(configuration, "x", PartitionBy.NONE)
                    .col("a", ColumnType.SYMBOL).cached(true)
                    .col("b", ColumnType.STRING)
                    .timestamp(timestampType);
            AbstractCairoTest.create(model);

            final int N = 1000;
            try (TableWriter writer = newOffPoolWriter(configuration, "x")) {
                final Rnd rnd = new Rnd();
                for (int i = 0; i < N; i++) {
                    TableWriter.Row r = writer.newRow();
                    r.putSym(0, rnd.nextChars(3));
                    r.putStr(1, rnd.nextChars(10));
                    r.append();
                }
                writer.commit();

                try {
                    writer.addColumn("c", ColumnType.SYMBOL, 0, false, IndexType.BITMAP, 0, false, AllowAllSecurityContext.INSTANCE);
                    Assert.fail();
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "invalid index value block capacity");
                }

                for (int i = 0; i < N; i++) {
                    TableWriter.Row r = writer.newRow();
                    r.putSym(0, rnd.nextChars(3));
                    r.putStr(1, rnd.nextChars(10));
                    r.append();
                }
                writer.commit();

                // re-add column  with index flag switched off
                writer.addColumn("c", ColumnType.STRING, 0, false, IndexType.NONE, 0, false, AllowAllSecurityContext.INSTANCE);
            }
        });
    }

    @Test
    public void testAppendInRangeOfParquetLastPartition() throws Exception {
        // Dropping the newest partition leaves a parquet last partition, which has no native append
        // columns. In-order rows inside its range must go through O3, the row after an O3 commit included,
        // and so must a row at the last microsecond of the range: the range's upper bound is inclusive.
        assertMemoryLeak(() -> {
            final TableToken token = createParquetLastPartitionTable();
            try (TableWriter writer = getWriter(token)) {
                appendRow(writer, "2024-01-01T05:00:00.000000Z", 3);
                writer.commit();
                appendRow(writer, "2024-01-01T23:59:59.999999Z", 4);
                writer.commit();
            }
            assertParquetLastPartitionRows("""
                    x\tts
                    1\t2024-01-01T01:00:00.000000Z
                    3\t2024-01-01T05:00:00.000000Z
                    4\t2024-01-01T23:59:59.999999Z
                    """);
        });
    }

    @Test
    public void testAppendInRangeOfParquetLastPartitionAfterDroppingReadOnlyPartition() throws Exception {
        // The writer opened a read-only newest partition, then dropped it. The parquet partition left last is writable
        // and was never opened, so an in-order row aimed at it must merge into it, not be skipped as read-only.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t VALUES (1, '2024-01-01T01:00:00.000000Z'), (2, '2024-01-02T01:00:00.000000Z')");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            final TableToken token = engine.verifyTableName("t");
            final long newestDay = MicrosTimestampDriver.floor("2024-01-02");
            try (TableWriter writer = getWriter(token)) {
                writer.getTxWriter().setPartitionReadOnlyByTimestamp(newestDay, true);
                writer.bumpPartitionTableVersion();
                writer.commit();
            }
            engine.releaseAllWriters();
            try (TableWriter writer = getWriter(token)) {
                Assert.assertTrue(writer.removePartition(newestDay));
                appendRow(writer, "2024-01-01T05:00:00.000000Z", 3);
                writer.commit();
            }
            assertParquetLastPartitionRows("""
                    x\tts
                    1\t2024-01-01T01:00:00.000000Z
                    3\t2024-01-01T05:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testAppendInRangeOfReadOnlyParquetLastPartitionIsNoOp() throws Exception {
        // A read-only parquet last partition takes no rows: an in-order row aimed at it is a no-op.
        assertMemoryLeak(() -> {
            final TableToken token = createParquetLastPartitionTable();
            try (TableWriter writer = getWriter(token)) {
                writer.getTxWriter().setPartitionReadOnlyByTimestamp(MicrosTimestampDriver.floor("2024-01-01"), true);
                writer.bumpPartitionTableVersion();
                writer.commit();
                final long rowCount = writer.getRowCount();
                appendRow(writer, "2024-01-01T05:00:00.000000Z", 3);
                writer.commit();
                Assert.assertEquals(rowCount, writer.getRowCount());
            }
            assertParquetLastPartitionRows("""
                    x\tts
                    1\t2024-01-01T01:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testAppendO3() throws Exception {
        int N = 10000;
        create(FF, PartitionBy.NONE, N);
        testO3RecordsFail(N);
    }

    @Test
    public void testAppendO3PartitionedNewerFirst() throws Exception {
        int N = 10000;
        create(FF, PartitionBy.DAY, N);
        testO3RecordsNewerThanOlder(N, configuration);
    }

    @Test
    public void testApplyRollsBackSeqTxnOnNonCairoThrowable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_apply_rollback (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t_apply_rollback VALUES (1, '2024-01-01T00:00:00.000000Z')");
            drainWalQueue();
            final TableToken token = engine.verifyTableName("t_apply_rollback");
            try (TableWriter writer = getWriter(token)) {
                final long committedSeqTxn = writer.getSeqTxn();
                Assert.assertEquals(1L, committedSeqTxn);
                final AlterOperation failingOp = new AlterOperation() {
                    @Override
                    public long apply(MetadataService svc, boolean contextAllowsAnyStructureChanges) {
                        throw TableReferenceOutOfDateException.ofPartitionFormatChange(token);
                    }
                };
                try {
                    writer.apply(failingOp, committedSeqTxn + 1);
                    Assert.fail("expected TableReferenceOutOfDateException");
                } catch (TableReferenceOutOfDateException expected) {
                    // expected
                }
                Assert.assertEquals(
                        "in-memory seqTxn must match on-disk committedSeqTxn after non-CairoException throw",
                        committedSeqTxn,
                        writer.getSeqTxn()
                );
            }
        });
    }

    @Test
    public void testAutoCancelFirstRowAfterParquetLastPartition() throws Exception {
        // The first row of the next partition is left pending, so the following newRow() cancels it and
        // restores the parquet last partition. Its native columns must stay closed.
        assertMemoryLeak(() -> {
            final TableToken token = createParquetLastPartitionTable();
            try (TableWriter writer = getWriter(token)) {
                writer.newRow(MicrosTimestampDriver.floor("2024-01-02T03:00:00.000000Z")).putLong(0, 9);
                final TableWriter.Row row = writer.newRow(MicrosTimestampDriver.floor("2024-01-01T05:00:00.000000Z"));
                assertNoNativeColumnFile(writer, token);
                row.putLong(0, 3);
                row.append();
                writer.commit();
            }
            assertParquetLastPartitionRows("""
                    x\tts
                    1\t2024-01-01T01:00:00.000000Z
                    3\t2024-01-01T05:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testAutoCancelFirstRowNonPartitioned() throws Exception {
        int N = 10000;
        assertMemoryLeak(() -> {
            create(FF, PartitionBy.NONE, N);
            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {

                long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");
                TableWriter.Row r = writer.newRow(ts);
                r.putInt(0, 1234);
                populateProducts(writer, new Rnd(), ts, N, 60 * 60000 * 1000L);
                Assert.assertEquals(N, writer.size());
            }
        });
    }

    @Test
    public void testCachedSymbol() {
        testSymbolCacheFlag(true);
    }

    @Test
    public void testCancelFailureFollowedByTableClose() throws Exception {
        assertMemoryLeak(() -> {
            final int N = 47;
            create(FF, PartitionBy.DAY, N);
            Rnd rnd = new Rnd();

            final FilesFacadeImpl ff = new FilesFacadeImpl() {
                @Override
                public boolean rmdir(Path name, boolean lazy) {
                    return false;
                }
            };

            try (TableWriter writer = newOffPoolWriter(new DefaultTestCairoConfiguration(root) {
                @Override
                public @NotNull FilesFacade getFilesFacade() {
                    return ff;
                }
            }, PRODUCT)) {
                long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");
                ts = populateProducts(writer, rnd, ts, N, 60 * 60000 * 1000L);
                writer.commit();
                Assert.assertEquals(N, writer.size());

                TableWriter.Row r = writer.newRow(ts + timestampDriver.fromMicros(60 * 60000 * 1000L));
                r.putInt(0, rnd.nextInt());
                try {
                    r.cancel();
                    Assert.fail();
                } catch (CairoException ignore) {
                }
            }

            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                Assert.assertEquals(N, writer.size());
            }
        });
    }

    @Test
    public void testCancelFirstRowAfterParquetLastPartition() throws Exception {
        // Cancelling the first row of the next partition restores the parquet last partition. Reopening
        // its native columns there would put native files next to data.parquet and append to them.
        assertMemoryLeak(() -> {
            final TableToken token = createParquetLastPartitionTable();
            try (TableWriter writer = getWriter(token)) {
                final TableWriter.Row row = writer.newRow(MicrosTimestampDriver.floor("2024-01-02T03:00:00.000000Z"));
                row.putLong(0, 9);
                row.cancel();
                assertNoNativeColumnFile(writer, token);
                appendRow(writer, "2024-01-01T05:00:00.000000Z", 3);
                writer.commit();
            }
            assertParquetLastPartitionRows("""
                    x\tts
                    1\t2024-01-01T01:00:00.000000Z
                    3\t2024-01-01T05:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testCancelFirstRowFailurePartitioned() throws Exception {
        assertMemoryLeak(() -> {
            final LazyTestFilesFacade ff = new LazyTestFilesFacade() {
                @Override
                public long openRW(LPSZ name, int opts) {
                    return active ? -1 : super.openRW(name, opts);
                }
            };
            Rnd rnd = new Rnd();
            int N = 94;
            create(ff, PartitionBy.DAY, N);
            long increment = 60 * 60000 * 1000L;
            try (TableWriter writer = newOffPoolWriter(new DefaultTestCairoConfiguration(root) {
                @Override
                public @NotNull FilesFacade getFilesFacade() {
                    return ff;
                }
            }, PRODUCT)) {
                long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");
                // add 48 hours
                ts = populateProducts(writer, rnd, ts, N / 2, increment);
                TableWriter.Row r = writer.newRow(ts + timestampDriver.fromMicros(increment));
                r.putInt(0, rnd.nextPositiveInt());
                r.putStr(1, rnd.nextString(7));
                r.putSym(2, rnd.nextString(4));
                r.putSym(3, rnd.nextString(11));
                r.putDouble(4, rnd.nextDouble());

                ff.activate();
                try {
                    r.cancel();
                    Assert.fail();
                } catch (CairoException | CairoError ignore) {
                }
                // writer must be closed, we must not interact with writer anymore

                // test that we cannot commit
                try {
                    writer.commit();
                    Assert.fail();
                } catch (CairoError e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "distressed");
                }

                // test that we cannot roll back
                try {
                    writer.rollback();
                    Assert.fail();
                } catch (CairoError e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "distressed");
                }
            }
        });
    }

    @Test
    public void testCancelFirstRowNonPartitioned() throws Exception {
        assertMemoryLeak(() -> {
            int N = 10000;
            create(FF, PartitionBy.NONE, N);
            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");

                TableWriter.Row r = writer.newRow(ts);
                r.putInt(0, 1234);
                r.cancel();

                populateProducts(writer, new Rnd(), ts, N, 60 * 60000 * 1000L);
                Assert.assertEquals(N, writer.size());
            }
        });
    }

    @Test
    public void testCancelFirstRowPartitioned() throws Exception {
        ff = new TestFilesFacadeImpl() {

            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.containsAscii(name, "2013-03-04") && Utf8s.endsWithAscii(name, "category.k")) {
                    return this.fd = super.openRW(name, opts);
                }
                return super.openRW(name, opts);
            }

            @Override
            public boolean rmdir(Path name, boolean lazy) {
                if (this.fd != -1) {
                    // Access denied, file is open
                    return false;
                }
                return super.rmdir(name, lazy);
            }
        };

        assertMemoryLeak(() -> {
            create(FF, PartitionBy.DAY, 4);
            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");
                TableWriter.Row r = writer.newRow(ts);
                r.cancel();
                writer.commit();
                Assert.assertEquals(0, writer.size());
                Assert.assertEquals(2, getDirCount());
            }
        });
    }

    @Test
    public void testCancelFirstRowPartitioned2() throws Exception {
        assertMemoryLeak(() -> {
            final long increment = 60 * 60000 * 1000L;
            Rnd rnd = new Rnd();
            int N = 94;
            create(FF, PartitionBy.DAY, N);
            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");
                // add 48 hours
                ts = populateProducts(writer, rnd, ts, N / 2, increment);

                TableWriter.Row r = writer.newRow(ts += increment);
                r.putInt(0, rnd.nextPositiveInt());
                r.putStr(1, rnd.nextString(7));
                r.putSym(2, rnd.nextString(4));
                r.putSym(3, rnd.nextString(11));
                r.putDouble(4, rnd.nextDouble());

                for (int i = 0; i < 1000; i++) {
                    r.cancel();
                }

                populateProducts(writer, rnd, ts, N / 2, increment);

                writer.commit();
                Assert.assertEquals(N, writer.size());
                Assert.assertEquals(6, getDirCount());
            }
        });
    }

    @Test
    public void testCancelFirstRowSecondPartition() throws Exception {
        assertMemoryLeak(() -> {
            create(FF, PartitionBy.DAY, 4);
            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                writer.newRow(timestampDriver.parseFloorLiteral("2013-03-01T00:00:00.000Z")).append();
                writer.newRow(timestampDriver.parseFloorLiteral("2013-03-01T00:00:00.000Z")).append();

                TableWriter.Row r = writer.newRow(timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z"));
                r.cancel();
                writer.commit();
                Assert.assertEquals(2, writer.size());


                writer.newRow(timestampDriver.parseFloorLiteral("2013-03-01T00:00:00.000Z")).append();
                writer.newRow(timestampDriver.parseFloorLiteral("2013-03-01T00:00:00.000Z")).append();
                r = writer.newRow(timestampDriver.parseFloorLiteral("2013-03-05T00:00:00.000Z"));
                r.cancel();
                r.cancel();
                Assert.assertEquals(4, writer.size());
            }

            // Last 2 rows are not committed, expect size to revert to 2
            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                Assert.assertEquals(2, writer.size());
            }
        });
    }

    @Test
    public void testCancelMidPartition() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = new Rnd();
            final int N = 10000;
            create(FF, PartitionBy.DAY, N);

            // this contraption will verify that all timestamps that are
            // supposed to be stored have matching partitions
            try (MemoryARW vmem = Vm.getCARWInstance(FF.getPageSize(), Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)) {
                try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                    long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");
                    int i = 0;

                    int cancelCount = 0;
                    while (i < N) {
                        TableWriter.Row r = writer.newRow(ts += 60000 * 1000L);
                        r.putInt(0, rnd.nextPositiveInt());
                        r.putStr(1, rnd.nextString(7));
                        r.putSym(2, rnd.nextString(4));
                        r.putSym(3, rnd.nextString(11));
                        r.putDouble(4, rnd.nextDouble());
                        if (rnd.nextPositiveInt() % 30 == 0) {
                            r.cancel();
                            cancelCount++;
                        } else {
                            r.append();
                            // second append() is expected to be a NOOP
                            r.append();
                            vmem.putLong(ts);
                            i++;
                        }
                    }
                    writer.commit();
                    Assert.assertEquals(N, writer.size());
                    Assert.assertTrue(cancelCount > 0);
                    verifyTimestampPartitions(vmem);
                }
            }
        });
    }

    @Test
    public void testCancelMidRowNonPartitioned() throws Exception {
        assertMemoryLeak(() -> {
            final int N = 10000;
            create(FF, PartitionBy.NONE, N);
            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");

                int cancelCount = 0;
                Rnd rnd = new Rnd();
                int i = 0;
                TableWriter.Row r;
                while (i < N) {
                    r = writer.newRow(ts += 60000 * 1000L);
                    r.putInt(0, rnd.nextPositiveInt());
                    r.putStr(1, rnd.nextString(7));
                    r.putSym(2, rnd.nextString(4));
                    r.putSym(3, rnd.nextString(11));
                    r.putDouble(4, rnd.nextDouble());
                    if (rnd.nextBoolean()) {
                        r.append();
                        i++;
                    } else {
                        cancelCount++;
                    }
                }
                r = writer.newRow(ts);
                r.putSym(2, "XYZ");

                writer.commit();
                Assert.assertTrue(cancelCount > 0);
                Assert.assertEquals(N, writer.size());
            }
        });
    }

    @Test
    public void testCancelRowAfterAddColumn() {
        int N = 10000;
        create(FF, PartitionBy.DAY, N);
        Rnd rnd = new Rnd();
        long interval = 60000 * 1000L;
        long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");
        try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
            ts = populateProducts(writer, rnd, ts, N, interval);

            Assert.assertEquals(N, writer.size());

            writer.addColumn("abc", ColumnType.STRING, AllowAllSecurityContext.INSTANCE);

            TableWriter.Row r = writer.newRow(ts);
            r.putInt(0, rnd.nextInt());
            r.cancel();

            Assert.assertEquals(Long.BYTES, writer.getStorageColumn(21).getAppendOffset());

            // add more data including updating new column
            ts = populateTable2(writer, rnd, N, ts, interval);
            Assert.assertEquals(2 * N, writer.size());

            writer.rollback();
        }

        // append more
        try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
            populateTable2(writer, rnd, N, ts, interval);
            writer.commit();
            Assert.assertEquals(2 * N, writer.size());
        }
    }

    @Test
    public void testCancelRowOutOfOrder() throws Exception {
        assertMemoryLeak(() -> {
            final int N = 47;
            create(FF, PartitionBy.DAY, N);
            Rnd rnd = new Rnd();

            DefaultCairoConfiguration configuration = new DefaultTestCairoConfiguration(root);
            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");
                populateProducts(writer, rnd, ts, 1, 0);
                writer.commit();

                TableWriter.Row r = writer.newRow(timestampDriver.parseFloorLiteral("2013-03-02T09:00:00.000Z"));
                // One set of columns
                r.putInt(0, rnd.nextPositiveInt());  // productId
                r.putStr(1, "CANCELLED"); // productName
                r.putSym(2, "CANCELLED2"); // supplier
                r.putSym(3, "CANCELLED3"); // category
                r.cancel();

                // Another set of columns
                r = writer.newRow(ts);
                r.putSym(2, "GOOD"); // supplier
                r.putSym(3, "GOOD2"); // category
                r.putDouble(4, 123); // price
                r.putByte(5, (byte) 45); // locationByte
                r.putShort(6, (short) 678);
                r.append();

                writer.commit();

                Assert.assertEquals(2, writer.size());
            }

            try (TableWriter writer = newOffPoolWriter(AbstractCairoTest.configuration, PRODUCT)) {
                Assert.assertEquals(2, writer.size());
            }

            try (
                    TableReader reader = newOffPoolReader(configuration, PRODUCT);
                    TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor().of(reader)
            ) {
                String expected = replaceTimestampSuffix("""
                        productId\tproductName\tsupplier\tcategory\tprice\tlocationByte\tlocationShort\tlocationInt\tlocationLong\ttimestamp
                        1148479920\tTJWCPSW\tHYRX\tPEHNRXGZSXU\t0.4621835429127854\tq\ttp0\tttmt7w\tcs4bdw4y4dpw\t2013-03-04T00:00:00.000000Z
                        null\t\tGOOD\tGOOD2\t123.0\te\t0p6\t\t\t2013-03-04T00:00:00.000000Z
                        """, ColumnType.nameOf(timestampType));
                assertCursor(expected, cursor, reader.getMetadata(), true);
            }
        });
    }

    @Test
    public void testCancelRowRecoveryFromAppendPosErrors() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = new Rnd();

            final LazyTestFilesFacade ff = new LazyTestFilesFacade() {
                @Override
                public boolean rmdir(Path name, boolean lazy) {
                    if (active) {
                        return false;
                    }
                    return super.rmdir(name, lazy);
                }
            };

            final int N = 10000;
            create(ff, PartitionBy.DAY, N);

            // this contraption will verify that all timestamps that are
            // supposed to be stored have matching partitions
            try (MemoryARW vmem = Vm.getCARWInstance(ff.getPageSize(), Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)) {
                try (TableWriter writer = newOffPoolWriter(new DefaultTestCairoConfiguration(root) {
                    @Override
                    public @NotNull FilesFacade getFilesFacade() {
                        return ff;
                    }
                }, PRODUCT)) {
                    long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");
                    int i = 0;

                    int cancelCount = 0;
                    int failCount = 0;
                    while (i < N) {
                        TableWriter.Row r = writer.newRow(ts += 60000 * 1000L);
                        r.putInt(0, rnd.nextPositiveInt());
                        r.putStr(1, rnd.nextString(7));
                        r.putSym(2, rnd.nextString(4));
                        r.putSym(3, rnd.nextString(11));
                        r.putDouble(4, rnd.nextDouble());
                        if (rnd.nextPositiveInt() % 50 == 0) {
                            ff.activate();
                            try {
                                r.cancel();
                            } catch (CairoException ignored) {
                                failCount++;
                                ff.deactivate();
                                r.cancel();
                            } finally {
                                ff.deactivate();
                            }
                            cancelCount++;
                        } else {
                            r.append();
                            // second append() is expected to be a NOOP
                            r.append();
                            vmem.putLong(ts);
                            i++;
                        }
                    }
                    writer.commit();
                    Assert.assertEquals(N, writer.size());
                    Assert.assertTrue(cancelCount > 0);
                    Assert.assertTrue(failCount > 0);
                    verifyTimestampPartitions(vmem);
                }
            }
        });
    }

    @Test
    public void testCancelSecondRowNonPartitioned() throws Exception {
        assertMemoryLeak(() -> {
            int N = 10000;
            create(FF, PartitionBy.NONE, N);
            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {

                long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");

                TableWriter.Row r = writer.newRow(ts);
                r.putInt(0, 1234);
                r.append();

                r = writer.newRow(ts);
                r.putInt(0, 1234);
                r.cancel();

                Assert.assertEquals(1, writer.size());

                populateProducts(writer, new Rnd(), ts, N, 60 * 60000 * 1000L);
                Assert.assertEquals(N + 1, writer.size());
                writer.commit();
            }

            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                Assert.assertEquals(N + 1, writer.size());
            }
        });

    }

    @Test
    public void testCannotCreatePartitionDir() throws Exception {
        testConstructor(new TestFilesFacadeImpl() {
            @Override
            public int mkdirs(Path path, int mode) {
                if (Utf8s.endsWithAscii(path, "default" + Files.SEPARATOR)) {
                    return -1;
                }
                return super.mkdirs(path, mode);
            }
        });
    }

    @Test
    public void testCannotLock() throws Exception {
        create(FF, PartitionBy.NONE, 4);
        assertMemoryLeak(() -> {
            TestFilesFacade ff = new TestFilesFacade() {
                boolean ran = false;

                @Override
                public long openRWNoCache(LPSZ name, int opts) {
                    if (Utf8s.endsWithAscii(name, PRODUCT_FS + ".lock")) {
                        ran = true;
                        return -1;
                    }
                    return super.openRWNoCache(name, opts);
                }

                @Override
                public boolean wasCalled() {
                    return ran;
                }
            };

            try {
                newOffPoolWriter(new DefaultTestCairoConfiguration(root) {
                    @Override
                    public @NotNull FilesFacade getFilesFacade() {
                        return ff;
                    }
                }, PRODUCT).close();
                Assert.fail();
            } catch (CairoException ignore) {
            }
            Assert.assertTrue(ff.wasCalled());
        });
    }

    @Test
    public void testCannotMapTxFile() throws Exception {
        testConstructor(new TestFilesFacadeImpl() {
            int count = 1;

            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (fd == this.fd) {
                    this.fd = -1;
                    return -1;
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.endsWithAscii(name, TableUtils.TXN_FILE_NAME) && --count == 0) {
                    return fd = super.openRW(name, opts);
                }
                return super.openRW(name, opts);
            }
        });
    }

    @Test
    public void testCannotOpenColumnFile() throws Exception {
        testConstructor(new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.endsWithAscii(name, "productName.i")) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        });
    }

    @Test
    public void testCannotOpenSymbolMap() throws Exception {
        final int N = 100;
        create(FF, PartitionBy.NONE, N);
        populateTable0(FF, N);
        testConstructor(new TestFilesFacadeImpl() {
            @Override
            public boolean exists(LPSZ path) {
                return !Utf8s.containsAscii(path, "category.o.2") && super.exists(path);
            }
        }, false);
    }

    @Test
    public void testCannotOpenTodo() throws Exception {
        // trick constructor into thinking "_todo" file exists
        testConstructor(new TestFilesFacadeImpl() {
            int counter = 1;

            @Override
            public long openRW(LPSZ path, int opts) {
                if (Utf8s.endsWithAscii(path, TableUtils.TODO_FILE_NAME) && --counter == 0) {
                    return -1;
                }
                return super.openRW(path, opts);
            }
        });
    }

    @Test
    public void testCannotOpenTxFile() throws Exception {
        testConstructor(new TestFilesFacadeImpl() {
            int count = 1;

            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.endsWithAscii(name, TableUtils.TXN_FILE_NAME) && --count == 0) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        });
    }

    @Test
    public void testCannotSetAppendPosition() throws Exception {
        final int N = 10000;
        create(FF, PartitionBy.NONE, N);
        populateTable0(FF, N);
        testConstructor(new TestFilesFacadeImpl() {

            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (fd == this.fd) {
                    return -1;
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.endsWithAscii(name, "supplier.d")) {
                    return fd = super.openRW(name, opts);
                }
                return super.openRW(name, opts);
            }
        }, false);
    }

    @Test
    public void testCannotSetAppendPositionOnDataFile() throws Exception {
        final int N = 10000;
        create(FF, PartitionBy.NONE, N);
        populateTable0(FF, N);
        testConstructor(new TestFilesFacadeImpl() {
            @Override
            public boolean allocate(long fd, long size) {
                if (this.fd == fd) {
                    return false;
                }
                return super.allocate(fd, size);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.endsWithAscii(name, "productName.i")) {
                    return fd = super.openRW(name, opts);
                }
                return super.openRW(name, opts);
            }
        }, false);
    }

    @Test
    public void testCannotSetAppendPositionOnIndexFile() throws Exception {
        final int N = 10000;
        create(FF, PartitionBy.NONE, N);
        populateTable0(FF, N);
        testConstructor(new TestFilesFacadeImpl() {

            @Override
            public boolean allocate(long fd, long size) {
                if (this.fd == fd) {
                    return false;
                }
                return super.allocate(fd, size);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.endsWithAscii(name, "productName.i")) {
                    return fd = super.openRW(name, opts);
                }
                return super.openRW(name, opts);
            }
        }, false);
    }

    @Test
    // tests scenario where truncate is supported (linux) but fails on close()
    public void testCannotTruncateColumnOnClose() throws Exception {
        int N = 100000;
        create(FF, PartitionBy.NONE, N);
        testTruncateOnClose(new TestFilesFacade() {
            long fd = -1;
            boolean ran = false;

            @Override
            public boolean isRestrictedFileSystem() {
                return false;
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.endsWithAscii(name, "price.d")) {
                    return fd = super.openRW(name, opts);
                }
                return super.openRW(name, opts);
            }

            @Override
            public boolean truncate(long fd, long size) {
                if (this.fd == fd) {
                    ran = true;
                    return false;
                }
                return super.truncate(fd, size);
            }

            @Override
            public boolean wasCalled() {
                return fd != -1 && ran;
            }
        }, N);
    }

    @Test
    // tests scenario where truncate is not supported (Windows) but fails on close
    // truncate on close fails once and then succeeds
    // close is expected not to fail
    public void testCannotTruncateColumnOnCloseAndNotSupported() throws Exception {
        int N = 100000;
        create(FF, PartitionBy.NONE, N);
        testTruncateOnClose(new TestFilesFacade() {
            long fd = -1;
            boolean ran = false;

            @Override
            public boolean isRestrictedFileSystem() {
                return true;
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.endsWithAscii(name, "price.d")) {
                    return fd = super.openRW(name, opts);
                }
                return super.openRW(name, opts);
            }

            @Override
            public boolean truncate(long fd, long size) {
                if (this.fd == fd) {
                    ran = true;
                    return false;
                }
                return super.truncate(fd, size);
            }

            @Override
            public boolean wasCalled() {
                return fd != -1 && ran;
            }
        }, N);
    }

    @Test
    // tests scenario where truncate is not supported (Windows) but fails on close
    // truncate on close fails all the time
    public void testCannotTruncateColumnOnCloseAndNotSupported2() throws Exception {
        int N = 100000;
        create(FF, PartitionBy.NONE, N);
        testTruncateOnClose(new TestFilesFacade() {
            long fd = -1;
            boolean ran = false;

            @Override
            public boolean isRestrictedFileSystem() {
                return true;
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.endsWithAscii(name, "price.d")) {
                    return fd = super.openRW(name, opts);
                }
                return super.openRW(name, opts);
            }

            @Override
            public boolean truncate(long fd, long size) {
                if (this.fd == fd) {
                    ran = true;
                    return false;
                }
                return super.truncate(fd, size);
            }

            @Override
            public boolean wasCalled() {
                return fd != -1 && ran;
            }
        }, N);
    }

    @Test
    public void testCloseActivePartitionAndRollback() {
        int N = 10000;
        create(FF, PartitionBy.DAY, N);
        try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
            long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");
            Rnd rnd = new Rnd();
            populateProducts(writer, rnd, ts, N, 6 * 60000 * 1000L);
            writer.closeActivePartition(true);
            writer.rollback();
            Assert.assertEquals(0, writer.size());
        }
    }

    @Test
    public void testConstructorTruncatedTodo() throws Exception {
        FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long length(LPSZ name) {
                if (Utf8s.endsWithAscii(name, TableUtils.TODO_FILE_NAME)) {
                    return 12;
                }
                return super.length(name);
            }
        };

        assertMemoryLeak(() -> {
                    create(ff, PartitionBy.DAY, 10000);
                    try {
                        populateTable0(ff, 10000);
                        Assert.fail();
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "corrupt");
                    }
                }
        );
    }

    @Test
    public void testDayPartition() throws Exception {
        assertMemoryLeak(() -> {
            int N = 10000;
            create(FF, PartitionBy.DAY, N);

            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                populateProducts(writer, new Rnd(), timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z"), N, 60000 * 1000L);
                writer.commit();
                Assert.assertEquals(N, writer.size());
            }

            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                Assert.assertEquals(N, writer.size());
            }
        });
    }

    @Test
    public void testDayPartitionTruncate() throws Exception {
        assertMemoryLeak(() -> {
            int N = 10000;
            create(FF, PartitionBy.DAY, N);
            Rnd rnd = new Rnd();
            long increment = 60000L * 1000;
            CairoConfiguration configuration = new DefaultTestCairoConfiguration(root) {
                @Override
                public long getDataAppendPageSize() {
                    return 1024 * 1024; // 1MB
                }
            };
            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");

                for (int k = 0; k < 3; k++) {
                    ts = populateProducts(writer, rnd, ts, N, increment);
                    writer.commit();
                    Assert.assertEquals(N, writer.size());
                    writer.truncateSoft();
                }
            }

            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                long ts = timestampDriver.parseFloorLiteral("2014-03-04T00:00:00.000Z");
                Assert.assertEquals(0, writer.size());
                populateProducts(writer, rnd, ts, N, increment);
                writer.commit();
                Assert.assertEquals(N, writer.size());
            }
        });
    }

    @Test
    public void testDayPartitionTruncatePurgeSymbolTables() throws Exception {
        assertMemoryLeak(() -> {
            int N = 10000;
            create(FF, PartitionBy.DAY, N);
            Rnd rnd = new Rnd();
            long increment = 60000L * 1000;
            CairoConfiguration configuration = new DefaultTestCairoConfiguration(root) {
                @Override
                public long getDataAppendPageSize() {
                    return 1024 * 1024; // 1MB
                }
            };
            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");

                for (int k = 0; k < 3; k++) {
                    ts = populateProducts(writer, rnd, ts, N, increment);
                    writer.commit();
                    Assert.assertEquals(N, writer.size());
                    writer.truncate();
                }
            }

            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                long ts = timestampDriver.parseFloorLiteral("2014-03-04T00:00:00.000Z");
                Assert.assertEquals(0, writer.size());
                populateProducts(writer, rnd, ts, N, increment);
                writer.commit();
                Assert.assertEquals(N, writer.size());
            }
        });
    }

    @Test
    public void testDecimalAsStringDecimal16() throws Exception {
        assertMemoryLeak(() -> assertDecimalStr("99.99m", 4, 2, 9999L));
    }

    @Test
    public void testDecimalAsStringDecimal32() throws Exception {
        assertMemoryLeak(() -> assertDecimalStr("12345.678m", 8, 3, 12345678L));
    }

    @Test
    public void testDecimalAsStringDecimal64() throws Exception {
        assertMemoryLeak(() -> assertDecimalStr("123456789.1234m", 13, 4, 1234567891234L));
    }

    @Test
    public void testDecimalAsStringDecimal8() throws Exception {
        assertMemoryLeak(() -> assertDecimalStr("9.5m", 2, 1, 95L));
    }

    @Test
    public void testDecimalAsStringInvalid() throws Exception {
        assertMemoryLeak(() -> {
            try {
                assertDecimalStr("invalid", 10, 2, 0L);
                Assert.fail();
            } catch (ImplicitCastException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value: `invalid` [");
                TestUtils.assertContains(e.getFlyweightMessage(), " -> DECIMAL(10,2)]");
            }
        });
    }

    @Test
    public void testDecimalAsStringMissingSuffix() throws Exception {
        assertMemoryLeak(() -> assertDecimalStr("123.45", 10, 2, 12345L));
    }

    @Test
    public void testDecimalAsStringNegative() throws Exception {
        assertMemoryLeak(() -> assertDecimalStr("-99.99m", 6, 2, -9999L));
    }

    @Test
    public void testDecimalAsStringNull() throws Exception {
        assertMemoryLeak(() -> assertDecimalStr(null, 10, 2, Long.MIN_VALUE));
    }

    @Test
    public void testDecimalAsStringPrecisionOverflow() throws Exception {
        assertMemoryLeak(() -> {
            try {
                assertDecimalStr("12345678901m", 10, 2, 0L); // Too many digits for precision 10
                Assert.fail();
            } catch (ImplicitCastException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value: `12345678901m` [");
                TestUtils.assertContains(e.getFlyweightMessage(), " -> DECIMAL(10,2)]");
            }
        });
    }

    @Test
    public void testDecimalAsStringScaleOne() throws Exception {
        assertMemoryLeak(() -> assertDecimalStr("100.0m", 5, 1, 1000L));
    }

    @Test
    public void testDecimalAsStringScaleTwo() throws Exception {
        assertMemoryLeak(() -> assertDecimalStr("100.25m", 6, 2, 10025L));
    }

    @Test
    public void testDecimalAsStringScaleZero() throws Exception {
        assertMemoryLeak(() -> assertDecimalStr("100m", 5, 0, 100L));
    }

    @Test
    public void testDecimalAsStringValid() throws Exception {
        assertMemoryLeak(() -> assertDecimalStr("123.45m", 10, 2, 12345L));
    }

    @Test
    public void testDecimalAsStringZero() throws Exception {
        assertMemoryLeak(() -> assertDecimalStr("0.00m", 4, 2, 0L));
    }

    @Test
    public void testDefaultPartition() {
        populateTable();
    }

    @Test
    public void testFrequentCommit() throws Exception {
        assertMemoryLeak(() -> {
            int N = 100000;
            // SYNC flushes about 20 files on each commit, some 30 ms on a local disk: 100,000 commits would run
            // for most of an hour, past the test timeout
            final int commits = configuration.getCommitMode() == CommitMode.SYNC ? 1_000 : N;
            create(FF, PartitionBy.NONE, N);
            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {

                long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");

                Rnd rnd = new Rnd();
                for (int i = 0; i < commits; i++) {
                    ts = populateRow(writer, rnd, ts, 60L * 60000L * 1000L);
                    writer.commit();
                }
            }
        });
    }

    @Test
    public void testGeoHashAsStringInvalid() throws Exception {
        assertMemoryLeak(() -> {
            try {
                assertGeoStr("ooo", 15, GeoHashes.NULL);
                Assert.fail();
            } catch (ImplicitCastException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value: `ooo` [");
                TestUtils.assertContains(e.getFlyweightMessage(), " -> GEOHASH(3c)]");
            }
        });
    }

    @Test
    public void testGeoHashAsStringLongerThanType() throws Exception {
        assertMemoryLeak(() -> assertGeoStr("g912j", 15, 15649));
    }

    @Test
    public void testGeoHashAsStringLongerThanTypeUneven() throws Exception {
        assertMemoryLeak(() -> assertGeoStr("g912j", 11, 978));
    }

    @Test
    public void testGeoHashAsStringNull() throws Exception {
        assertMemoryLeak(() -> assertGeoStr(null, 15, GeoHashes.NULL));
    }

    @Test
    public void testGeoHashAsStringShorterThanType() throws Exception {
        assertMemoryLeak(() -> {
            try {
                assertGeoStr("g912j", 44, GeoHashes.NULL);
                Assert.fail();
            } catch (ImplicitCastException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value: `g912j` [");
                TestUtils.assertContains(e.getFlyweightMessage(), " -> GEOHASH(44b)]");
            }
        });
    }

    @Test
    public void testGeoHashAsStringVanilla() throws Exception {
        assertMemoryLeak(() -> assertGeoStr("g9", 10, 489));
    }

    @Test
    public void testGeoHashAsVarcharInvalid() throws Exception {
        assertMemoryLeak(() -> {
            try {
                assertGeoVarchar("ooo", 15, GeoHashes.NULL);
                Assert.fail();
            } catch (ImplicitCastException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value: `ooo` [");
                TestUtils.assertContains(e.getFlyweightMessage(), " -> GEOHASH(3c)]");
            }
        });
    }

    @Test
    public void testGeoHashAsVarcharLongerThanType() throws Exception {
        assertMemoryLeak(() -> assertGeoVarchar("g912j", 15, 15649));
    }

    @Test
    public void testGeoHashAsVarcharLongerThanTypeUneven() throws Exception {
        assertMemoryLeak(() -> assertGeoVarchar("g912j", 11, 978));
    }

    @Test
    public void testGeoHashAsVarcharNull() throws Exception {
        assertMemoryLeak(() -> assertGeoVarchar(null, 15, GeoHashes.NULL));
    }

    @Test
    public void testGeoHashAsVarcharShorterThanType() throws Exception {
        assertMemoryLeak(() -> {
            try {
                assertGeoVarchar("g912j", 44, GeoHashes.NULL);
                Assert.fail();
            } catch (ImplicitCastException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value: `g912j` [");
                TestUtils.assertContains(e.getFlyweightMessage(), " -> GEOHASH(44b)]");
            }
        });
    }

    @Test
    public void testGeoHashAsVarcharVanilla() throws Exception {
        assertMemoryLeak(() -> assertGeoVarchar("g9", 10, 489));
    }

    @Test
    public void testGetColumnIndex() {
        CreateTableTestUtils.createAllTable(engine, PartitionBy.NONE, ColumnType.TIMESTAMP_MICRO);
        try (TableWriter writer = newOffPoolWriter(configuration, "all")) {
            Assert.assertEquals(1, writer.getColumnIndex("short"));
            try {
                writer.getColumnIndex("bad");
                Assert.fail();
            } catch (CairoException ignore) {
            }
        }
    }

    @Test
    public void testGetPartitionRowCountAfterWriterReopen() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE partition_rows (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final TableToken tableToken = engine.verifyTableName("partition_rows");
            try (TableWriter writer = getWriter(tableToken)) {
                writer.newRow(0).append();
                writer.newRow(Micros.DAY_MICROS).append();
                writer.commit();
            }
            engine.releaseAllWriters();

            try (TableWriter writer = getWriter(tableToken)) {
                Assert.assertEquals(1, writer.getPartitionRowCountByPartitionTimestamp(0));
                Assert.assertEquals(1, writer.getPartitionRowCountByPartitionTimestamp(Micros.DAY_MICROS));
                Assert.assertEquals(-1, writer.getPartitionRowCountByPartitionTimestamp(2 * Micros.DAY_MICROS));
            }
        });
    }

    @Test
    public void testNonWalCommitDoesNotDrainAsyncCommandQueue() throws Exception {
        // commit() must NOT drain the async command queue. A non-WAL writer is drained by its
        // ingestion tick() and on pool return (with structure changes allowed); draining at commit
        // time would prematurely reject an async structural ALTER published to a busy writer instead
        // of applying it when the writer becomes idle. This test asserts the command stays queued
        // across a commit and is only applied by an explicit tick().
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tbl (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY");
            TableToken token = engine.verifyTableName("tbl");
            // A non-WAL table may legitimately carry a structural ALTER on its async queue.
            Assert.assertFalse(token.isWal());

            try (TableWriter writer = getWriter(token)) {
                // Publish an ADD COLUMN command to the writer's own queue without ticking it.
                AlterOperationBuilder builder = new AlterOperationBuilder();
                builder.ofAddColumn(0, token, token.getTableId())
                        .ofAddColumn("y", 0, ColumnType.INT, 0, false, IndexType.NONE, 0);
                AlterOperation alterOp = builder.build();
                alterOp.withSecurityContext(AllowAllSecurityContext.INSTANCE);
                writer.publishAsyncWriterCommand(alterOp);

                // The command is queued, not yet applied.
                Assert.assertEquals(2, writer.getMetadata().getColumnCount());

                // Commit some data. commit() must NOT drain the queue: the queued ADD COLUMN
                // stays unapplied.
                TableWriter.Row row = writer.newRow(0L);
                row.putInt(1, 42);
                row.append();
                writer.commit();
                Assert.assertEquals(2, writer.getMetadata().getColumnCount());

                // An explicit tick() (as performed by ingestion and on pool return) drains the
                // queue and applies the ADD COLUMN.
                writer.tick();
                Assert.assertEquals(3, writer.getMetadata().getColumnCount());
                Assert.assertTrue(writer.getColumnIndex("y") >= 0);
            }
        });
    }

    @Test
    public void testTickStopsAtDeadlineAndLeavesRemainingCommandsQueued() throws Exception {
        // tick(deadline) must bound the drain so a backlog of commands cannot monopolize the apply
        // worker: it processes at least one command (forward progress), then stops once the deadline
        // has passed, leaving the rest queued for the next tick. Two ADD COLUMN commands are queued
        // and a deadline already in the past is supplied, so the first tick applies exactly one and
        // the second tick drains the other.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tbl (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY");
            TableToken token = engine.verifyTableName("tbl");
            Assert.assertFalse(token.isWal());

            try (TableWriter writer = getWriter(token)) {
                for (String col : new String[]{"y", "z"}) {
                    AlterOperationBuilder builder = new AlterOperationBuilder();
                    builder.ofAddColumn(0, token, token.getTableId())
                            .ofAddColumn(col, 0, ColumnType.INT, 0, false, IndexType.NONE, 0);
                    AlterOperation alterOp = builder.build();
                    alterOp.withSecurityContext(AllowAllSecurityContext.INSTANCE);
                    writer.publishAsyncWriterCommand(alterOp);
                }
                Assert.assertEquals(2, writer.getMetadata().getColumnCount());

                // Deadline already in the past: the drain stops after the first command.
                final long pastDeadline = configuration.getMicrosecondClock().getTicks() - 1;
                writer.tick(false, pastDeadline);
                Assert.assertEquals(3, writer.getMetadata().getColumnCount());

                // The next unbounded tick drains the command left queued.
                writer.tick();
                Assert.assertEquals(4, writer.getMetadata().getColumnCount());
                Assert.assertTrue(writer.getColumnIndex("y") >= 0);
                Assert.assertTrue(writer.getColumnIndex("z") >= 0);
            }
        });
    }

    @Test
    public void testWalApplyTickDrainsAsyncCommandQueue() throws Exception {
        // Regression test for the async command-queue drain on the WAL apply path. The WAL apply
        // loop holds the writer across a batch of transactions and never ticks the command queue
        // itself; ApplyWal2TableJob ticks it once after the batch. A command published while the
        // writer is busy (e.g. a storage policy command published to a writer held by a hot apply
        // loop) must be applied by that tick, rather than sitting unprocessed until the writer is
        // returned to the pool. This test holds the writer and replicates the apply job's
        // commit-then-tick sequence, so the pool-return tick cannot mask the bug. A WAL table's
        // structural ALTERs route through the sequencer and never reach its async queue
        // (publishAsyncWriterCommand rejects them), so a non-structural SET PARAM command stands
        // in for the storage policy commands that genuinely land there.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tbl (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO tbl VALUES ('2022-02-24T00:00:00.000000Z', 1)");
            drainWalQueue();

            // Queue a second WAL transaction but do not apply it through the pool yet.
            execute("INSERT INTO tbl VALUES ('2022-02-25T00:00:00.000000Z', 2)");

            TableToken token = engine.verifyTableName("tbl");
            Assert.assertTrue(token.isWal());
            try (TableWriter writer = getWriter(token)) {
                final int newMaxUncommittedRows = writer.getMetadata().getMaxUncommittedRows() + 12_345;
                // Publish a non-structural SET PARAM command to the held writer's queue without
                // ticking it, mimicking a command published while the apply loop owns the writer.
                AlterOperationBuilder builder = new AlterOperationBuilder();
                builder.ofSetParamUncommittedRows(0, token, token.getTableId(), newMaxUncommittedRows);
                AlterOperation alterOp = builder.build();
                alterOp.withSecurityContext(AllowAllSecurityContext.INSTANCE);
                writer.publishAsyncWriterCommand(alterOp);
                Assert.assertNotEquals(newMaxUncommittedRows, writer.getMetadata().getMaxUncommittedRows());

                // Apply the pending WAL transaction on the held writer, then tick -- the same
                // sequence ApplyWal2TableJob performs after its transaction-cursor loop.
                final long seqTxn = writer.getAppliedSeqTxn() + 1;
                try (TransactionLogCursor cursor = engine.getTableSequencerAPI().getCursor(token, writer.getAppliedSeqTxn())) {
                    writer.readWalTxnDetails(cursor);
                }
                final WalTxnDetails details = writer.getWalTnxDetails();
                final int walId = details.getWalId(seqTxn);
                final int segmentId = details.getSegmentId(seqTxn);
                try (Path walPath = new Path()) {
                    walPath.of(configuration.getDbRoot()).concat(token).slash()
                            .putAscii(WalUtils.WAL_NAME_BASE).put(walId).slash().put(segmentId);
                    writer.commitWalInsertTransactions(walPath, seqTxn, TableWriterPressureControl.EMPTY, 0);
                }
                writer.tick();

                // The tick drained the queued SET PARAM command.
                Assert.assertEquals(newMaxUncommittedRows, writer.getMetadata().getMaxUncommittedRows());
                // The WAL transaction itself was applied.
                Assert.assertEquals(seqTxn, writer.getAppliedSeqTxn());
            }
        });
    }

    @Test
    public void testWalApplyTickIsolatesFailingAsyncCommand() throws Exception {
        // A drained async command that fails during apply must not abort the WAL commit or distress
        // the writer: processAsyncWriterCommand catches the failure per-command and reports it on the
        // command's correlation channel, then calls sequence.done() in finally. This guards against a
        // regression that lets such a failure escape tick() into ApplyWal2TableJob, which would
        // suspend the table. The command is a non-structural DROP PARTITION for a partition that does
        // not exist, so applyDropPartition throws a CairoException.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tbl (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO tbl VALUES ('2022-02-24T00:00:00.000000Z', 1)");
            drainWalQueue();

            // Queue a second WAL transaction but do not apply it through the pool yet.
            execute("INSERT INTO tbl VALUES ('2022-02-25T00:00:00.000000Z', 2)");

            TableToken token = engine.verifyTableName("tbl");
            Assert.assertTrue(token.isWal());
            try (TableWriter writer = getWriter(token)) {
                final int partitionCountBefore = writer.getPartitionCount();
                // A partition timestamp far past every existing partition: removePartition cannot
                // find it, so the DROP PARTITION command fails when drained.
                final long missingPartitionTs = writer.getTxWriter().getPartitionTimestampByIndex(0) + 100_000L * Micros.DAY_MICROS;
                AlterOperationBuilder builder = new AlterOperationBuilder();
                builder.ofDropPartition(0, token, token.getTableId());
                builder.addPartitionToList(missingPartitionTs, 0);
                AlterOperation alterOp = builder.build();
                alterOp.withSecurityContext(AllowAllSecurityContext.INSTANCE);
                writer.publishAsyncWriterCommand(alterOp);

                // Apply the pending WAL transaction on the held writer, then tick -- the same
                // sequence ApplyWal2TableJob performs after its transaction-cursor loop. The tick
                // drains the failing command, whose error must stay contained.
                final long seqTxn = writer.getAppliedSeqTxn() + 1;
                try (TransactionLogCursor cursor = engine.getTableSequencerAPI().getCursor(token, writer.getAppliedSeqTxn())) {
                    writer.readWalTxnDetails(cursor);
                }
                final WalTxnDetails details = writer.getWalTnxDetails();
                final int walId = details.getWalId(seqTxn);
                final int segmentId = details.getSegmentId(seqTxn);
                try (Path walPath = new Path()) {
                    walPath.of(configuration.getDbRoot()).concat(token).slash()
                            .putAscii(WalUtils.WAL_NAME_BASE).put(walId).slash().put(segmentId);
                    writer.commitWalInsertTransactions(walPath, seqTxn, TableWriterPressureControl.EMPTY, 0);
                }
                writer.tick();

                // The WAL transaction was applied despite the failing command...
                Assert.assertEquals(seqTxn, writer.getAppliedSeqTxn());
                // ...the writer is not distressed...
                Assert.assertFalse(writer.isDistressed());
                // ...and no partition was removed (the failed DROP left the table unchanged).
                Assert.assertEquals(partitionCountBefore + 1, writer.getPartitionCount());
            }
        });
    }

    @Test
    public void testWalStructuralAsyncCommandRejectedAtPublish() throws Exception {
        // A WAL table's structural ALTERs route through the sequencer and must never reach its
        // async command queue: the WAL apply job drains that queue via tick() after each batch,
        // so a structural command slipping in would mutate the writer's metadata out of band with
        // the sequencer and corrupt subsequent WAL transactions. publishAsyncWriterCommand()
        // rejects such a command up front, before it lands on the queue, so the guard holds in
        // production builds where the consumer-side assertion is disabled.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tbl (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            TableToken token = engine.verifyTableName("tbl");
            Assert.assertTrue(token.isWal());

            try (TableWriter writer = getWriter(token)) {
                AlterOperationBuilder builder = new AlterOperationBuilder();
                builder.ofAddColumn(0, token, token.getTableId())
                        .ofAddColumn("y", 0, ColumnType.INT, 0, false, IndexType.NONE, 0);
                AlterOperation alterOp = builder.build();
                alterOp.withSecurityContext(AllowAllSecurityContext.INSTANCE);
                Assert.assertTrue(alterOp.isStructural());

                try {
                    writer.publishAsyncWriterCommand(alterOp);
                    Assert.fail("expected structural command to be rejected");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(),
                            "structural command must not reach a WAL table's async command queue [table=tbl");
                }

                // The command never landed on the queue, so a tick() applies nothing.
                writer.tick();
                Assert.assertEquals(2, writer.getMetadata().getColumnCount());
            }
        });
    }

    @Test
    public void testIncorrectTodoCode() throws Exception {
        assertMemoryLeak(() -> {
            CreateTableTestUtils.createAllTable(engine, PartitionBy.NONE, ColumnType.TIMESTAMP_MICRO);
            String all = "all";
            TableToken tableToken = engine.verifyTableName(all);
            try (
                    MemoryCMARW mem = Vm.getCMARWInstance();
                    Path path = new Path().of(root).concat(tableToken).concat(TableUtils.TODO_FILE_NAME)
            ) {
                mem.smallFile(TestFilesFacadeImpl.INSTANCE, path.$(), MemoryTag.MMAP_DEFAULT);
                mem.putLong(32, 1);
                mem.putLong(40, 9990001L);
                mem.jumpTo(48);
            }
            try (TableWriter writer = newOffPoolWriter(configuration, all)) {
                Assert.assertNotNull(writer);
                Assert.assertTrue(writer.isOpen());
            }

            try (TableWriter writer = newOffPoolWriter(configuration, all)) {
                Assert.assertNotNull(writer);
                Assert.assertTrue(writer.isOpen());
            }
        });
    }

    @Test
    public void testIndexIsAddedToTable() {
        int partitionBy = PartitionBy.DAY;
        int N = 1000;
        TableToken tableToken;
        TableModel model = new TableModel(configuration, "test", partitionBy);
        model.col("sym1", ColumnType.SYMBOL);
        model.col("sym2", ColumnType.SYMBOL);
        model.col("sym3", ColumnType.SYMBOL);
        model.timestamp(timestampType);

        tableToken = AbstractCairoTest.create(model);

        // insert data
        final Rnd rnd = new Rnd();
        long t = timestampDriver.parseFloorLiteral("2019-03-22T00:00:00.000000Z");
        long increment = 2_000_000;
        try (TableWriter w = getWriter(tableToken)) {
            testIndexIsAddedToTableAppendData(N, rnd, t, increment, w);
            w.commit();

            // truncate writer
            w.truncate();

            // add a couple of indexes
            w.addIndex("sym1", 1024, IndexType.BITMAP);
            w.addIndex("sym2", 1024, IndexType.BITMAP);

            Assert.assertTrue(w.getMetadata().isColumnIndexed(0));
            Assert.assertTrue(w.getMetadata().isColumnIndexed(1));
            Assert.assertFalse(w.getMetadata().isColumnIndexed(2));

            // here we reset random to ensure we re-insert the same values
            rnd.reset();
            testIndexIsAddedToTableAppendData(N, rnd, t, increment, w);
            w.commit();

            Assert.assertEquals(1, w.getPartitionCount());

            // ensure indexes can be read
            try (
                    TableReader reader = getReader(tableToken);
                    TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor().of(reader)
            ) {
                final TestTableReaderRecord record = (TestTableReaderRecord) cursor.getRecord();
                assertIndex(reader, record, 0);
                assertIndex(reader, record, 1);

                // check if we can still truncate the writer
                w.truncate();
                Assert.assertEquals(0, w.size());
                Assert.assertTrue(reader.reload());
                Assert.assertEquals(0, reader.size());
            }
        }
    }

    @Test
    public void testMalformedDirectUtf8IsRejected() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (s STRING)");

            final long ptr = Unsafe.malloc(2, MemoryTag.NATIVE_DEFAULT);
            try {
                Unsafe.putByte(ptr, (byte) '1');
                Unsafe.putByte(ptr + 1, (byte) 0xC3);

                try (TableWriter writer = getWriter("x")) {
                    TableWriter.Row row = writer.newRow();
                    try {
                        row.putStrUtf8(0, new DirectUtf8String().of(ptr, ptr + 2));
                        Assert.fail("expected the malformed value to be rejected");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "invalid UTF8 in value for");
                    }
                    row.cancel();

                    // the writer stays usable, and the rejected value left no trace
                    row = writer.newRow();
                    row.putStr(0, "ok");
                    row.append();
                    writer.commit();
                }
            } finally {
                Unsafe.free(ptr, 2, MemoryTag.NATIVE_DEFAULT);
            }

            assertQuery("SELECT s FROM x")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s
                            ok
                            """);
        });
    }

    @Test
    public void testMalformedUtf8IsRejected() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (s STRING)");

            try (TableWriter writer = getWriter("x")) {
                TableWriter.Row row = writer.newRow();
                try {
                    row.putStrUtf8(0, new Utf8String(new byte[]{'1', (byte) 0xC3}, false));
                    Assert.fail("expected the malformed value to be rejected");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "invalid UTF8 in value for");
                }
                row.cancel();

                row = writer.newRow();
                row.putStr(0, "ok");
                row.append();
                writer.commit();
            }

            assertQuery("SELECT s FROM x")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s
                            ok
                            """);
        });
    }

    @Test
    public void testMetaFileDoesNotExist() throws Exception {
        testConstructor(new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.endsWithAscii(name, TableUtils.META_FILE_NAME)) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        });
    }

    @Test
    public void testNonStandardPageSize() {
        populateTable(new TestFilesFacadeImpl() {
            @Override
            public long getPageSize() {
                return super.getPageSize() * 500;
            }
        }, PartitionBy.MONTH);
    }

    @Test
    public void testNonStandardPageSize2() {
        populateTable(new TestFilesFacadeImpl() {
            @Override
            public long getPageSize() {
                return 32 * 1024 * 1024;
            }
        }, PartitionBy.YEAR);
    }

    @Test
    public void testNulls() throws Exception {
        assertMemoryLeak(() -> {
            CreateTableTestUtils.createAllTable(engine, PartitionBy.NONE, timestampType);
            Rnd rnd = new Rnd();
            long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");
            ts = testAppendNulls(rnd, ts);
            testAppendNulls(rnd, ts);
        });
    }

    @Test
    public void testO3AfterReopen() throws Exception {
        assertMemoryLeak(() -> {
            CreateTableTestUtils.createAllTable(engine, PartitionBy.NONE, timestampType);
            Rnd rnd = new Rnd();
            long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");
            testAppendNulls(rnd, ts);
            try {
                testAppendNulls(rnd, ts);
                Assert.fail();
            } catch (CairoException ignore) {
            }
        });
    }

    @Test
    public void testO3AfterRowCancel() throws Exception {
        assertMemoryLeak(() -> {
            TableModel model = new TableModel(configuration, "weather", PartitionBy.DAY)
                    .col("windspeed", ColumnType.DOUBLE)
                    .timestamp(timestampType);
            AbstractCairoTest.create(model);

            try (TableWriter writer = newOffPoolWriter(configuration, "weather")) {
                TableWriter.Row r;
                r = writer.newRow(MicrosTimestampDriver.floor("2021-01-31"));
                r.putDouble(0, 1.0);
                r.append();

                // Out of order
                r = writer.newRow(MicrosTimestampDriver.floor("2021-01-30"));
                r.putDouble(0, 1.0);
                r.cancel();

                // Back in order
                r = writer.newRow(MicrosTimestampDriver.floor("2021-02-01"));
                r.putDouble(0, 1.0);
                r.append();

                Assert.assertEquals(2, writer.size());
                writer.commit();
            }

            long[] expectedTs = new long[]{
                    MicrosTimestampDriver.floor("2021-01-31"),
                    MicrosTimestampDriver.floor("2021-02-01")
            };
            try (
                    TableReader reader = newOffPoolReader(configuration, "weather");
                    TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor().of(reader)
            ) {
                int col = reader.getMetadata().getColumnIndex("timestamp");
                final Record r = cursor.getRecord();
                int i = 0;
                while (cursor.hasNext()) {
                    Assert.assertEquals("Row " + i, expectedTs[i++], r.getTimestamp(col));
                }
                Assert.assertEquals(expectedTs.length, i);
            }
        });
    }

    @Test
    public void testO3PartitionTruncate() {
        final CairoConfiguration configuration = new DefaultTestCairoConfiguration(root);
        final String tableName = "testO3PartitionTruncate";

        TableModel model = new TableModel(configuration, tableName, PartitionBy.HOUR)
                .col("productId", ColumnType.LONG256)
                .timestamp(timestampType);
        AbstractCairoTest.create(model);

        try (TableWriter writer = newOffPoolWriter(configuration, model.getName())) {
            // Add 46 rows in partition 2020-07-13T00
            long ts = MicrosTimestampDriver.floor("2020-07-13");
            long increment = timestampDriver.fromSeconds(1);
            int rows = 46;
            for (int i = 0; i < rows; i++) {
                TableWriter.Row row = writer.newRow(ts);
                row.putLong256(0, i, i, i, i);
                row.append();
                ts += increment;
            }
            writer.commit();

            // Add 1 row in order in partition 2020-07-13T00
            TableWriter.Row row = writer.newRow(ts + 2 * increment);
            row.putLong256(0, 1, 1, 1, 1);
            row.append();

            // Add 1 row ooo in partition 2020-07-13T00
            row = writer.newRow(ts + 1);
            row.putLong256(0, 1, 1, 1, 1);
            row.append();

            // Add 1 row out of order in partition 2020-07-13T01
            row = writer.newRow(ts + timestampDriver.fromHours(1));
            row.putLong256(0, 2, 2, 2, 2);
            row.append();

            // Write rows to go beyond page in partition 2020-07-13T00
            int rowCount = (int) (Files.PAGE_SIZE / 32);
            for (int i = 0; i < rowCount; i++) {
                TableWriter.Row row2 = writer.newRow(ts);
                row2.putLong256(0, i, i, i, i);
                row2.append();
                ts += increment;
            }

            writer.commit();
        }

        try (
                TableReader reader = newOffPoolReader(configuration, tableName);
                TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor().of(reader)
        ) {
            RecordMetadata metadata = reader.getMetadata();
            println(metadata, cursor);
        }
    }

    @Test
    public void testO3WithCancelRow() throws Exception {
        assertMemoryLeak(() -> {
            TableModel model = new TableModel(configuration, "weather", PartitionBy.DAY)
                    .col("windspeed", ColumnType.DOUBLE)
                    .timestamp(timestampType);
            AbstractCairoTest.create(model);

            long[] tss = new long[]{
                    631150000000000L,
                    631152000000000L,
                    631160000000000L
            };
            try (TableWriter writer = newOffPoolWriter(configuration, "weather")) {
                TableWriter.Row r = writer.newRow(tss[1]);
                r.putDouble(0, 1.0);
                r.append();

                // Out of order
                r = writer.newRow(tss[0]);
                r.putDouble(0, 2.0);
                r.append();

                r = writer.newRow(tss[2]);
                r.putDouble(0, 3.0);
                r.cancel();

                // Implicit commit
                writer.addColumn("timetocycle", ColumnType.DOUBLE, AllowAllSecurityContext.INSTANCE);

                writer.newRow(tss[2]);
                r.putDouble(0, 3.0);
                r.putDouble(2, -1.0);
                r.append();

                writer.commit();
            }

            try (
                    TableReader reader = newOffPoolReader(configuration, "weather");
                    TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor().of(reader)
            ) {
                int col = reader.getMetadata().getColumnIndex("timestamp");
                final Record r = cursor.getRecord();
                int i = 0;
                while (cursor.hasNext()) {
                    Assert.assertEquals("Row " + i, tss[i++], r.getTimestamp(col));
                }
                Assert.assertEquals(tss.length, i);
            }
        });
    }

    @Test
    public void testOpenUnsupportedIndex() throws Exception {
        assertMemoryLeak(() -> {
            TableModel model = new TableModel(configuration, "x", PartitionBy.NONE)
                    .col("a", ColumnType.SYMBOL).cached(true)
                    .col("b", ColumnType.STRING)
                    .col("c", ColumnType.STRING).indexed(true, 1024)
                    .timestamp(timestampType);

            try {
                AbstractCairoTest.create(model);
                newOffPoolWriter(configuration, "x").close();
                Assert.fail();
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "only supported");
            }
        });
    }

    @Test
    public void testOpenWriterMissingTxFile() throws Exception {
        assertMemoryLeak(() -> {
            CreateTableTestUtils.createAllTable(engine, PartitionBy.NONE, ColumnType.TIMESTAMP_MICRO);
            try (Path path = new Path()) {
                String all = "all";
                TableToken tableToken = engine.verifyTableName(all);
                Assert.assertTrue(FF.removeQuiet(path.of(root).concat(tableToken).concat(TableUtils.TXN_FILE_NAME).$()));
                try {
                    newOffPoolWriter(configuration, all).close();
                    Assert.fail();
                } catch (CairoException ignore) {
                }
            }
        });
    }

    @Test
    public void testRemoveColumnAfterTimestamp() throws Exception {
        TableModel model = new TableModel(configuration, "ABC", PartitionBy.DAY)
                .col("productId", ColumnType.INT)
                .col("productName", ColumnType.STRING)
                .timestamp(timestampType)
                .col("supplier", ColumnType.SYMBOL)
                .col("category", ColumnType.SYMBOL)
                .col("price", ColumnType.DOUBLE);
        testRemoveColumn(model);
    }

    @Test
    public void testRemoveColumnBeforeTimestamp() throws Exception {
        TableModel model = new TableModel(configuration, "ABC", PartitionBy.DAY)
                .col("productId", ColumnType.INT)
                .col("productName", ColumnType.STRING)
                .col("supplier", ColumnType.SYMBOL)
                .col("category", ColumnType.SYMBOL)
                .col("price", ColumnType.DOUBLE)
                .timestamp(timestampType);
        testRemoveColumn(model);
    }

    @Test
    public void testRemoveColumnBeforeTimestamp3Symbols() throws Exception {
        TableModel model = new TableModel(configuration, "ABC", PartitionBy.DAY)
                .col("productId", ColumnType.INT)
                .col("supplier", ColumnType.SYMBOL)
                .col("category", ColumnType.SYMBOL)
                .col("productName", ColumnType.SYMBOL)
                .col("price", ColumnType.DOUBLE)
                .timestamp(timestampType);
        testRemoveColumn(model);
    }

    @Test
    public void testRemoveColumnCannotRemoveFiles() throws Exception {
        removeColumn(new TestFilesFacade() {
            int count = 0;

            @Override
            public boolean removeQuiet(LPSZ name) {
                if (Utf8s.endsWithAscii(name, "supplier.d")) {
                    count++;
                    return false;
                }
                return super.removeQuiet(name);
            }

            @Override
            public boolean wasCalled() {
                return count > 0;
            }
        });
    }

    @Test
    public void testRemoveColumnCannotRemoveFiles2() throws Exception {
        removeColumn(new TestFilesFacade() {
            int count = 0;

            @Override
            public boolean removeQuiet(LPSZ name) {
                if (Utf8s.endsWithAscii(name, "supplier.d")) {
                    count++;
                    return false;
                }
                return super.removeQuiet(name);
            }

            @Override
            public boolean wasCalled() {
                return count > 0;
            }
        });
    }

    @Test
    public void testRemoveColumnCannotRemoveSomeMetadataPrev() throws Exception {
        removeColumn(new TestFilesFacade() {
            int count = 5;

            @Override
            public boolean removeQuiet(LPSZ name) {
                if (Utf8s.containsAscii(name, TableUtils.META_PREV_FILE_NAME) && --count > 0) {
                    return false;
                }
                return super.removeQuiet(name);
            }

            @Override
            public boolean wasCalled() {
                return count <= 0;
            }
        });
    }

    @Test
    public void testRemoveColumnUnrecoverableRenameFailure() throws Exception {
        testUnrecoverableRemoveColumn(new FilesFacadeImpl() {
            int count = 2;

            @Override
            public int rename(LPSZ from, LPSZ to) {
                if (Utf8s.endsWithAscii(to, TableUtils.META_FILE_NAME) && count-- > 0) {
                    return Files.FILES_RENAME_ERR_OTHER;
                }
                return super.rename(from, to);
            }
        });
    }

    @Test
    public void testRemoveTimestamp() {
        TableModel model = new TableModel(configuration, "ABC", PartitionBy.NONE)
                .col("productId", ColumnType.INT)
                .col("productName", ColumnType.STRING)
                .col("category", ColumnType.SYMBOL)
                .col("price", ColumnType.DOUBLE)
                .timestamp(timestampType)
                .col("supplier", ColumnType.SYMBOL);
        AbstractCairoTest.create(model);
        long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");

        Rnd rnd = new Rnd();
        try (TableWriter writer = newOffPoolWriter(configuration, model.getName())) {

            append10KProducts(ts, rnd, writer);

            writer.removeColumn("timestamp");

            append10KNoTimestamp(rnd, writer);

            writer.commit();

            Assert.assertEquals(20000, writer.size());
        }

        try (TableWriter writer = newOffPoolWriter(configuration, model.getName())) {
            append10KNoTimestamp(rnd, writer);
            writer.commit();
            Assert.assertEquals(30000, writer.size());
        }
    }

    @Test
    public void testRemoveTimestampFromPartitionedTable() {
        TableModel model = new TableModel(configuration, "ABC", PartitionBy.DAY)
                .col("productId", ColumnType.INT)
                .col("productName", ColumnType.STRING)
                .col("category", ColumnType.SYMBOL)
                .col("price", ColumnType.DOUBLE)
                .timestamp(timestampType)
                .col("supplier", ColumnType.SYMBOL);
        AbstractCairoTest.create(model);

        try (TableWriter writer = newOffPoolWriter(configuration, "ABC")) {
            try {
                writer.removeColumn("timestamp");
                Assert.fail();
            } catch (CairoException ignore) {
            }
        }
    }

    @Test
    public void testRenameColumnAfterTimestamp() throws Exception {
        TableModel model = new TableModel(configuration, "ABC", PartitionBy.DAY)
                .col("productId", ColumnType.INT)
                .col("productName", ColumnType.STRING)
                .timestamp(timestampType)
                .col("supplier", ColumnType.SYMBOL)
                .col("category", ColumnType.SYMBOL)
                .col("price", ColumnType.DOUBLE);
        testRenameColumn(model);
    }

    @Test
    public void testRenameColumnBeforeTimestamp() throws Exception {
        TableModel model = new TableModel(configuration, "ABC", PartitionBy.DAY)
                .col("productId", ColumnType.INT)
                .col("productName", ColumnType.STRING)
                .col("supplier", ColumnType.SYMBOL)
                .col("category", ColumnType.SYMBOL)
                .col("price", ColumnType.DOUBLE)
                .timestamp(timestampType);
        testRenameColumn(model);
    }

    @Test
    public void testRenameColumnCannotRemoveCFile() throws Exception {
        renameColumn(new TestFilesFacade() {
            int count = 0;

            @Override
            public boolean removeQuiet(LPSZ name) {
                if (Utf8s.endsWithAscii(name, "supplier.c")) {
                    count++;
                    return false;
                }
                return super.removeQuiet(name);
            }

            @Override
            public boolean wasCalled() {
                return count > 0;
            }
        });
    }

    @Test
    public void testRenameColumnCannotRemoveDFile() throws Exception {
        renameColumn(new TestFilesFacade() {
            int count = 0;

            @Override
            public boolean removeQuiet(LPSZ name) {
                if (Utf8s.endsWithAscii(name, "supplier.d")) {
                    count++;
                    return false;
                }
                return super.removeQuiet(name);
            }

            @Override
            public boolean wasCalled() {
                return count > 0;
            }
        });
    }

    @Test
    public void testRenameColumnCannotRemoveSomeMetadataPrev() throws Exception {
        renameColumn(new TestFilesFacade() {
            int count = 5;

            @Override
            public boolean removeQuiet(LPSZ name) {
                if (Utf8s.containsAscii(name, TableUtils.META_PREV_FILE_NAME) && --count > 0) {
                    return false;
                }
                return super.removeQuiet(name);
            }

            @Override
            public boolean wasCalled() {
                return count <= 0;
            }
        });
    }

    @Test
    public void testRenameColumnUnrecoverableRenameFailure() throws Exception {
        testUnrecoverableRenameColumn(new FilesFacadeImpl() {
            int count = 2;

            @Override
            public int rename(LPSZ from, LPSZ to) {
                if (Utf8s.endsWithAscii(to, TableUtils.META_FILE_NAME) && count-- > 0) {
                    return Files.FILES_RENAME_ERR_OTHER;
                }
                return super.rename(from, to);
            }
        });
    }

    @Test
    public void testRenameTimestamp() {
        TableModel model = new TableModel(configuration, "ABC", PartitionBy.NONE)
                .col("productId", ColumnType.INT)
                .col("productName", ColumnType.STRING)
                .col("category", ColumnType.SYMBOL)
                .col("price", ColumnType.DOUBLE)
                .timestamp(timestampType)
                .col("supplier", ColumnType.SYMBOL);
        AbstractCairoTest.create(model);
        long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");

        Rnd rnd = new Rnd();
        try (TableWriter writer = newOffPoolWriter(configuration, model.getName())) {

            append10KProducts(ts, rnd, writer);

            writer.renameColumn("timestamp", "ts");

            append10KProducts(writer.getMaxTimestamp(), rnd, writer);

            writer.commit();

            Assert.assertEquals(20000, writer.size());
        }

        try (TableWriter writer = newOffPoolWriter(configuration, model.getName())) {
            append10KProducts(writer.getMaxTimestamp(), rnd, writer);
            writer.commit();
            Assert.assertEquals(30000, writer.size());
        }
    }

    @Test
    public void testRenameTimestampFromPartitionedTable() {
        TableModel model = new TableModel(configuration, "ABC", PartitionBy.DAY)
                .col("productId", ColumnType.INT)
                .col("productName", ColumnType.STRING)
                .col("category", ColumnType.SYMBOL)
                .col("price", ColumnType.DOUBLE)
                .timestamp(timestampType)
                .col("supplier", ColumnType.SYMBOL);
        AbstractCairoTest.create(model);
        long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");

        Rnd rnd = new Rnd();
        try (TableWriter writer = newOffPoolWriter(configuration, model.getName())) {

            append10KProducts(ts, rnd, writer);

            writer.renameColumn("timestamp", "ts");

            append10KProducts(writer.getMaxTimestamp(), rnd, writer);

            writer.commit();

            Assert.assertEquals(20000, writer.size());
        }

        try (TableWriter writer = newOffPoolWriter(configuration, model.getName())) {
            append10KProducts(writer.getMaxTimestamp(), rnd, writer);
            writer.commit();
            Assert.assertEquals(30000, writer.size());
        }
    }

    @Test
    public void testRollbackKeepsNoPartitionMoves() throws Exception {
        // Every rollback rescans the table directory, which finds the .attachable below each time; only the scan
        // at writer open acts on what it finds, so the rescan must not keep it.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t VALUES ('2024-01-02T00:00:00.000000Z', 1)");
            final TableToken token = engine.verifyTableName("t");
            java.nio.file.Files.createDirectories(
                    java.nio.file.Path.of(configuration.getDbRoot(), token.getDirName(), "2024-01-01" + configuration.getAttachPartitionSuffix())
            );
            final long ts = MicrosTimestampDriver.floor("2024-01-02T01:00:00.000000Z");
            try (TableWriter writer = getWriter(token)) {
                for (int i = 0; i < 10; i++) {
                    TableWriter.Row row = writer.newRow(ts);
                    row.putLong(1, i);
                    row.append();
                    writer.rollback();
                }
                Assert.assertEquals(0, writer.getPartitionMovesFoundCount());
            }
        });
    }

    @Test
    public void testRollbackNonPartitioned() {
        final int N = 20000;
        create(FF, PartitionBy.NONE, N);
        testRollback(N);
    }

    @Test
    public void testRollbackPartitioned() {
        int N = 20000;
        create(FF, PartitionBy.DAY, N);
        testRollback(N);
    }

    @Test
    public void testRollbackRestoreNullSetters() throws Exception {
        assertMemoryLeak(() -> {
            create(FF, PartitionBy.DAY, 1);
            long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");
            Rnd rnd = new Rnd();
            final long increment = 60000L * 1000L;
            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                ts = populateProducts(writer, rnd, ts, 5, increment);
                writer.commit();

                long maxTs = ts;
                ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");
                populateProducts(writer, rnd, ts, 5, increment);

                writer.rollback();

                ts = maxTs;
                int nullRows = 10;
                for (int i = 0; i < nullRows; i++) {
                    TableWriter.Row row = writer.newRow(ts);
                    row.append();
                }

                writer.commit();
            }

            assertTable(
                    replaceTimestampSuffix("""
                            productId\tproductName\tsupplier\tcategory\tprice\tlocationByte\tlocationShort\tlocationInt\tlocationLong\ttimestamp
                            1148479920\tTJWCPSW\tHYRX\tPEHNRXGZSXU\t0.4621835429127854\tq\ttp0\tttmt7w\tcs4bdw4y4dpw\t2013-03-04T00:01:00.000000Z
                            761275053\tHBHFOWL\tPDXY\tSBEOUOJSHRU\t0.6761934857077543\tf\t6js\tu0x8u6\twc8jw257kp8b\t2013-03-04T00:02:00.000000Z
                            2034804966\tYRFBVTM\tHGOO\tZZVDZJMYICC\t0.2282233596526786\tp\tp16\t5ehgu7\tn5f7bnz2wzkr\t2013-03-04T00:03:00.000000Z
                            1775935667\tEDYYCTG\tQOLY\tXWCKYLSUWDS\t0.2820020716674768\tr\t2q2\tcsded1\tvqnqb4qjen3k\t2013-03-04T00:04:00.000000Z
                            68027832\tKJSMSSU\tQSRL\tTKVVSJOJIPH\t0.13006100084163252\t2\t06j\tuxnz7u\tpp3dqy3z5fzc\t2013-03-04T00:05:00.000000Z
                            null\t\t\t\tnull\t\t\t\t\t2013-03-04T00:05:00.000000Z
                            null\t\t\t\tnull\t\t\t\t\t2013-03-04T00:05:00.000000Z
                            null\t\t\t\tnull\t\t\t\t\t2013-03-04T00:05:00.000000Z
                            null\t\t\t\tnull\t\t\t\t\t2013-03-04T00:05:00.000000Z
                            null\t\t\t\tnull\t\t\t\t\t2013-03-04T00:05:00.000000Z
                            null\t\t\t\tnull\t\t\t\t\t2013-03-04T00:05:00.000000Z
                            null\t\t\t\tnull\t\t\t\t\t2013-03-04T00:05:00.000000Z
                            null\t\t\t\tnull\t\t\t\t\t2013-03-04T00:05:00.000000Z
                            null\t\t\t\tnull\t\t\t\t\t2013-03-04T00:05:00.000000Z
                            null\t\t\t\tnull\t\t\t\t\t2013-03-04T00:05:00.000000Z
                            """, ColumnType.nameOf(timestampType)),
                    PRODUCT
            );
        });
    }

    @Test
    public void testRollbackRestoresColumnVersionWhenTxnCommitFails() throws Exception {
        // An O3 commit into a partition that predates column c changes _cv. When the _cv commit lands
        // and the _txn commit fails, rollback() must restore the _cv the committed _txn references:
        // otherwise a new reader waits for a _cv version that never comes.
        final TxnExtendFailingFacade ff = new TxnExtendFailingFacade("nt");
        // one O3 row into 2024-01-01 and one row into each of 300 new partitions: the partition table
        // outgrows the first 4 KB of the _txn file, so the _txn commit extends the file, see
        // TxnExtendFailingFacade
        final String o3Insert = """
                INSERT INTO nt
                SELECT * FROM (SELECT 5 v, '2024-01-01T00:30:00.000000Z'::TIMESTAMP ts, 50 c)
                UNION ALL
                SELECT (1000 + x)::INT, '2024-01-02T00:00:00.000000Z'::TIMESTAMP + x * 86_400_000_000L, 1 FROM long_sequence(300)""";
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE nt (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO nt VALUES (1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-01T01:00:00.000000Z'), (3, '2024-01-02T00:00:00.000000Z')");
            execute("ALTER TABLE nt ADD COLUMN c INT");
            execute("INSERT INTO nt VALUES (4, '2024-01-02T01:00:00.000000Z', 40)");
            final long columnVersionBefore;
            final long txnBefore;
            try (TableReader reader = getReader("nt")) {
                columnVersionBefore = reader.getTxFile().getColumnVersion();
                txnBefore = reader.getTxn();
            }
            final String rowsBefore = """
                    v\tts\tc
                    1\t2024-01-01T00:00:00.000000Z\tnull
                    2\t2024-01-01T01:00:00.000000Z\tnull
                    3\t2024-01-02T00:00:00.000000Z\tnull
                    4\t2024-01-02T01:00:00.000000Z\t40
                    """;

            ff.isArmed.set(true);
            assertExceptionNoLeakCheck(o3Insert, -1, "No space left");
            Assert.assertFalse(ff.isArmed.get());
            // checked before a reader opens: a reader waits for _cv to match _txn
            Assert.assertEquals(columnVersionBefore, readColumnVersionFileVersion("nt"));

            engine.releaseInactive();
            try (TableReader reader = getReader("nt")) {
                Assert.assertEquals(txnBefore, reader.getTxn());
                Assert.assertEquals(columnVersionBefore, reader.getTxFile().getColumnVersion());
                Assert.assertEquals(columnVersionBefore, reader.getColumnVersionReader().getVersion());
            }
            assertQuery("SELECT v, ts, c FROM nt")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns(rowsBefore);

            execute(o3Insert);
            try (TableReader reader = getReader("nt")) {
                Assert.assertEquals(txnBefore + 1, reader.getTxn());
                // the commit that failed before changes _cv
                Assert.assertTrue(reader.getTxFile().getColumnVersion() > columnVersionBefore);
            }
            assertQuery("SELECT v, ts, c FROM nt WHERE ts < '2024-01-03'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            v\tts\tc
                            1\t2024-01-01T00:00:00.000000Z\tnull
                            5\t2024-01-01T00:30:00.000000Z\t50
                            2\t2024-01-01T01:00:00.000000Z\tnull
                            3\t2024-01-02T00:00:00.000000Z\tnull
                            4\t2024-01-02T01:00:00.000000Z\t40
                            """);
            assertQuery("SELECT count(), min(v), max(v), sum(c) FROM nt WHERE ts >= '2024-01-03'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            count\tmin\tmax\tsum
                            300\t1001\t1300\t300
                            """);
        });
    }

    @Test
    public void testSetAppendPositionFailureBin2() throws Exception {
        testSetAppendPositionFailure();
    }

    @Test
    public void testShouldThrowExceptionWhenTxnLogIsCorrupted() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table product (ts TIMESTAMP, i INT) timestamp(ts) partition by day wal;");
            drainWalQueue();
            TableToken token = engine.getTableTokenIfExists("product");
            engine.releaseAllWriters();
            engine.getTableSequencerAPI().releaseAll();
            // Two whole structural records, which the open keeps, for changes the sequencer never saved.
            try (Path path = new Path(); MemoryCMARW mem = Vm.getCMARWInstance()) {
                path.of(configuration.getDbRoot()).concat(token.getDirName()).concat(SEQ_DIR);
                openSmallFile(FF, path, path.size(), mem, TXNLOG_FILE_NAME, MemoryTag.MMAP_TX_LOG);
                mem.putLong(TableTransactionLogFile.MAX_TXN_OFFSET_64, 2);
                mem.jumpTo(TableTransactionLogFile.HEADER_SIZE);
                for (int structureVersion = 1; structureVersion <= 2; structureVersion++) {
                    mem.putLong(structureVersion);
                    mem.putInt(TableTransactionLogFile.STRUCTURAL_CHANGE_WAL_ID);
                    mem.putInt(-1);
                    mem.putInt(-1);
                    mem.putLong(1_759_000_000_000_000L + structureVersion);
                }
                mem.sync(false);
            }
            assertException("alter table " + PRODUCT + " add column abc INT;", 12, "expected to read table structure changes but there is none saved in the sequencer");
        });
    }

    @Test
    public void testSinglePartitionTruncate() throws Exception {
        assertMemoryLeak(() -> {
            create(FF, PartitionBy.YEAR, 4);

            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                writer.truncate();
                Assert.assertEquals(0, writer.size());
            }

            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                Assert.assertEquals(0, writer.size());
            }
        });
    }

    @Test
    public void testSkipDeltaDir() throws Exception {
        assertMemoryLeak(() -> {
            final String partitionName = "2013-03-04";
            create(FF, PartitionBy.DAY, 10);
            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                writer.newRow(timestampDriver.parseFloorLiteral(partitionName)).append();
                writer.commit();
            }

            try (Path path = new Path()) {
                path.of(configuration.getDbRoot()).concat(PRODUCT_FS).concat(partitionName).concat(TableUtils.DELTA_DIR_NAME).slash$();
                Assert.assertEquals(0, FF.mkdirs(path, configuration.getMkDirMode()));
                Assert.assertTrue(FF.touch(path.concat(TableUtils.DELTA_CATALOG_FILE_NAME).$()));

                // Diagnose invalid table-root directories and purge unattached partitions while preserving partition Delta state.
                path.of(configuration.getDbRoot()).concat(PRODUCT_FS).concat("_delta.tmp").slash$();
                Assert.assertEquals(0, FF.mkdirs(path, configuration.getMkDirMode()));
                path.of(configuration.getDbRoot()).concat(PRODUCT_FS).concat("1991-01-01.123").slash$();
                Assert.assertEquals(0, FF.mkdirs(path, configuration.getMkDirMode()));

                final LogCapture capture = new LogCapture();
                capture.start();
                try {
                    try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                        Assert.assertEquals(1, writer.size());
                    }

                    path.of(configuration.getDbRoot()).concat(PRODUCT_FS).concat(partitionName).concat(TableUtils.DELTA_DIR_NAME).concat(TableUtils.DELTA_CATALOG_FILE_NAME).$();
                    Assert.assertTrue(FF.exists(path.$()));
                    path.of(configuration.getDbRoot()).concat(PRODUCT_FS).concat("1991-01-01.123").$();
                    Assert.assertFalse(FF.exists(path.$()));

                    LOG.advisory().$("delta directory purge complete").$();
                    capture.waitFor("delta directory purge complete");
                    path.of(configuration.getDbRoot()).concat(PRODUCT_FS).concat("_delta.tmp").$();
                    capture.assertLogged("invalid partition directory inside table folder: " + path);
                    capture.assertOnlyOnce("invalid partition directory inside table folder:");
                } finally {
                    capture.stop();
                }
            }
        });
    }

    @Test
    public void testSkipOverSpuriousDir() throws Exception {
        assertMemoryLeak(() -> {
            create(FF, PartitionBy.DAY, 10);

            try (Path path = new Path()) {
                // create random directories
                FilesFacade ff = configuration.getFilesFacade();

                path.of(configuration.getDbRoot()).concat(PRODUCT_FS).concat("somethingortheother").slash$();
                Assert.assertEquals(0, ff.mkdirs(path, configuration.getMkDirMode()));

                path.of(configuration.getDbRoot()).concat(PRODUCT_FS).concat("default").slash$();
                Assert.assertEquals(0, ff.mkdirs(path, configuration.getMkDirMode()));

                path.of(configuration.getDbRoot()).concat(PRODUCT_FS).concat("1991-01-01.123").slash$();
                Assert.assertEquals(0, ff.mkdirs(path, configuration.getMkDirMode()));

                path.of(configuration.getDbRoot()).concat(PRODUCT).concat(SEQ_DIR).slash$();
                Assert.assertEquals(0, ff.mkdirs(path, configuration.getMkDirMode()));

                path.of(configuration.getDbRoot()).concat(PRODUCT).concat(WalUtils.SEQ_DIR_DEPRECATED).slash$();
                Assert.assertEquals(0, ff.mkdirs(path, configuration.getMkDirMode()));

                newOffPoolWriter(configuration, PRODUCT).close();

                path.of(configuration.getDbRoot()).concat(PRODUCT_FS).concat("default").slash$();
                Assert.assertTrue(ff.exists(path.$()));

                path.of(configuration.getDbRoot()).concat(PRODUCT_FS).concat("somethingortheother").slash$();
                Assert.assertTrue(ff.exists(path.$()));

                path.of(configuration.getDbRoot()).concat(PRODUCT_FS).concat("0001-01-01.123").slash$();
                Assert.assertFalse(ff.exists(path.$()));

                path.of(configuration.getDbRoot()).concat(PRODUCT).concat(SEQ_DIR).slash$();
                Assert.assertTrue(ff.exists(path.$()));

                path.of(configuration.getDbRoot()).concat(PRODUCT).concat(WalUtils.SEQ_DIR_DEPRECATED).slash$();
                Assert.assertTrue(ff.exists(path.$()));
            }
        });
    }

    @Test
    public void testSkipOverSpuriousDirNonPartitioned() throws Exception {
        assertMemoryLeak(() -> {
            create(FF, PartitionBy.NONE, 10);

            try (Path path = new Path()) {
                // create random directories
                FilesFacade ff = configuration.getFilesFacade();

                path.of(configuration.getDbRoot()).concat(PRODUCT).concat("somethingortheother").slash$();
                Assert.assertEquals(0, ff.mkdirs(path, configuration.getMkDirMode()));

                path.of(configuration.getDbRoot()).concat(PRODUCT).concat("default").slash$();
                Assert.assertEquals(0, ff.mkdirs(path, configuration.getMkDirMode()));

                path.of(configuration.getDbRoot()).concat(PRODUCT).concat("0001-01-01.123").slash$();
                Assert.assertEquals(0, ff.mkdirs(path, configuration.getMkDirMode()));

                path.of(configuration.getDbRoot()).concat(PRODUCT).concat(SEQ_DIR).slash$();
                Assert.assertEquals(0, ff.mkdirs(path, configuration.getMkDirMode()));

                path.of(configuration.getDbRoot()).concat(PRODUCT).concat(WalUtils.SEQ_DIR_DEPRECATED).slash$();
                Assert.assertEquals(0, ff.mkdirs(path, configuration.getMkDirMode()));

                newOffPoolWriter(configuration, PRODUCT).close();

                path.of(configuration.getDbRoot()).concat(PRODUCT).concat("default").slash$();
                Assert.assertTrue(ff.exists(path.$()));

                path.of(configuration.getDbRoot()).concat(PRODUCT).concat("somethingortheother").slash$();
                Assert.assertTrue(ff.exists(path.$()));

                path.of(configuration.getDbRoot()).concat(PRODUCT).concat("0001-01-01.123").slash$();
                Assert.assertTrue(ff.exists(path.$()));

                path.of(configuration.getDbRoot()).concat(PRODUCT).concat(SEQ_DIR).slash$();
                Assert.assertTrue(ff.exists(path.$()));

                path.of(configuration.getDbRoot()).concat(PRODUCT).concat(WalUtils.SEQ_DIR_DEPRECATED).slash$();
                Assert.assertTrue(ff.exists(path.$()));
            }
        });
    }

    @Test
    public void testTableDoesNotExist() throws Exception {
        assertMemoryLeak(() -> {
            try {
                newOffPoolWriter(configuration, PRODUCT).close();
                Assert.fail();
            } catch (CairoException e) {
                LOG.info().$((Sinkable) e).$();
            }
        });
    }

    @Test
    public void testTableExtensionCallback() throws Exception {
        assertMemoryLeak(
                () -> {
                    TableToken tableToken;
                    TableModel model = new TableModel(configuration, "xyz", PartitionBy.HOUR).col("x", ColumnType.LONG).timestamp(timestampType);
                    tableToken = createTable(model);

                    final Rnd rnd = new Rnd();
                    final ObjList<String> timestampsReported = new ObjList<>();
                    try (TableWriter w = getWriter(tableToken)) {
                        w.setExtensionListener(
                                timestamp -> timestampsReported.add(timestampDriver.toMSecString(timestamp))
                        );

                        TableWriter.Row r = w.newRow(timestampDriver.parseFloorLiteral("2022-03-10T10:11:00.000000Z"));
                        r.putLong(0, rnd.nextLong());
                        r.append();
                        w.commit();

                        r = w.newRow(timestampDriver.parseFloorLiteral("2022-03-10T12:22:00.000000Z"));
                        r.putLong(0, rnd.nextLong());
                        r.append();
                        w.commit();

                        // O3
                        r = w.newRow(timestampDriver.parseFloorLiteral("2022-03-10T11:34:00.000000Z"));
                        r.putLong(0, rnd.nextLong());
                        r.append();
                        w.commit();

                        // O3, one old one new
                        r = w.newRow(timestampDriver.parseFloorLiteral("2022-03-10T11:44:00.000000Z"));
                        r.putLong(0, rnd.nextLong());
                        r.append();

                        r = w.newRow(timestampDriver.parseFloorLiteral("2022-03-10T13:22:00.000000Z"));
                        r.putLong(0, rnd.nextLong());
                        r.append();
                        w.commit();

                        // O3 - very old
                        r = w.newRow(timestampDriver.parseFloorLiteral("2022-03-10T08:11:00.000000Z"));
                        r.putLong(0, rnd.nextLong());
                        r.append();
                        w.commit();
                    }
                    engine.releaseAllWriters();

                    TestUtils.assertEquals(
                            "[2022-03-10T10:00:00.000Z,2022-03-10T12:00:00.000Z,2022-03-10T13:00:00.000Z]",
                            timestampsReported
                    );
                }
        );
    }

    @Test
    public void testTableLock() {
        CreateTableTestUtils.createAllTable(engine, PartitionBy.NONE, ColumnType.TIMESTAMP_MICRO);

        try (TableWriter ignored = newOffPoolWriter(configuration, "all")) {
            try {
                newOffPoolWriter(configuration, "all").close();
                Assert.fail();
            } catch (CairoException ignored2) {
            }
        }
    }

    @Test
    public void testTableWriterCustomPageSize() throws Exception {
        assertMemoryLeak(() -> {
            create(FF, PartitionBy.DAY, 10000);
            CairoConfiguration configuration = new DefaultTestCairoConfiguration(root) {
                @Override
                public long getDataAppendPageSize() {
                    return getFilesFacade().getPageSize();
                }
            };
            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");

                Rnd rnd = new Rnd();
                for (int i = 0; i < 100; i++) {
                    ts = populateRow(writer, rnd, ts, 60L * 60000L * 1000L);
                }
                writer.commit();

                for (int i = 0, n = writer.getColumnCount(); i < n; i++) {
                    MemoryMA m = writer.getStorageColumn(i);
                    if (m != null) {
                        Assert.assertEquals(configuration.getDataAppendPageSize(), m.getExtendSegmentSize());
                    }
                }
            }
        });
    }

    @Test
    public void testToString() throws Exception {
        assertMemoryLeak(() -> {
            create(FF, PartitionBy.NONE, 4);
            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                Assert.assertEquals("TableWriter{name=product}", writer.toString());
            }
        });
    }

    @Test
    public void testTornTxnLogTailIsDroppedOnOpen() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table product (ts TIMESTAMP, i INT) timestamp(ts) partition by day wal;");
            drainWalQueue();
            TableToken token = engine.getTableTokenIfExists("product");
            engine.releaseAllWriters();
            engine.getTableSequencerAPI().releaseAll();
            // The header publishes two txns whose records never reached the disk: record 1 is zeros, record 2
            // holds only its structure version and the file ends inside it.
            try (Path path = new Path(); MemoryCMARW mem = Vm.getCMARWInstance()) {
                path.of(configuration.getDbRoot()).concat(token.getDirName()).concat(SEQ_DIR);
                openSmallFile(FF, path, path.size(), mem, TXNLOG_FILE_NAME, MemoryTag.MMAP_TX_LOG);
                mem.putLong(TableTransactionLogFile.MAX_TXN_OFFSET_64, 2);
                mem.jumpTo(TableTransactionLogFile.HEADER_SIZE);
                mem.putLong(TableTransactionLogFile.HEADER_SIZE + TableTransactionLogV1.RECORD_SIZE + TableTransactionLogFile.TX_LOG_STRUCTURE_VERSION_OFFSET, 2);
                mem.sync(false);
                mem.setTruncateSize(TableTransactionLogFile.HEADER_SIZE + TableTransactionLogV1.RECORD_SIZE + TableTransactionLogFile.TX_LOG_STRUCTURE_VERSION_OFFSET + Long.BYTES);
            }
            // The open drops the torn tail, so the ALTER and the insert take txns 1 and 2.
            execute("alter table product add column abc INT");
            execute("insert into product values ('2024-01-01T00:00:00.000000Z', 1, 2)");
            drainWalQueue();
            Assert.assertEquals(2, engine.getTableSequencerAPI().lastTxn(token));
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));
            assertQuery("SELECT * FROM product")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\ti\tabc
                            2024-01-01T00:00:00.000000Z\t1\t2
                            """);
        });
    }

    @Test
    public void testTruncateMidO3Transaction() {
        testTruncate(TableWriterTest::danglingO3TransactionModifier);
    }

    @Test
    public void testTruncateMidRowAppend() {
        testTruncate(TableWriterTest::danglingRowModifier);
    }

    @Test
    public void testTruncateMidTransaction() {
        testTruncate(TableWriterTest::danglingTransactionModifier);
    }

    @Test
    public void testTwoByteUtf8() {
        String name = "соотечественник";
        TableModel model = new TableModel(configuration, name, PartitionBy.NONE)
                .col("секьюрити", ColumnType.STRING)
                .timestamp(timestampType);
        AbstractCairoTest.create(model);

        Rnd rnd = new Rnd();
        try (TableWriter writer = newOffPoolWriter(configuration, name)) {
            for (int i = 0; i < 1000000; i++) {
                TableWriter.Row r = writer.newRow();
                r.putStr(0, rnd.nextChars(5));
                r.append();
            }
            writer.commit();
            writer.addColumn("митинг", ColumnType.INT, AllowAllSecurityContext.INSTANCE);
            Assert.assertEquals(0, writer.getColumnIndex("секьюрити"));
            Assert.assertEquals(2, writer.getColumnIndex("митинг"));
        }

        rnd.reset();
        try (
                TableReader reader = newOffPoolReader(configuration, name);
                TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor().of(reader)
        ) {
            int col = reader.getMetadata().getColumnIndex("секьюрити");
            final Record r = cursor.getRecord();
            while (cursor.hasNext()) {
                TestUtils.assertEquals(rnd.nextChars(5), r.getStrA(col));
            }
        }
    }

    @Test
    public void testTxCannotMap() throws Exception {
        assertMemoryLeak(() -> {
            final CountingFilesFacade ff = new CountingFilesFacade() {
                @Override
                public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                    if (--count > 0) {
                        return super.mmap(fd, len, offset, flags, memoryTag);
                    }
                    return -1;
                }
            };
            create(ff, PartitionBy.NONE, 4);
            try {
                ff.count = 0;
                newOffPoolWriter(new DefaultTestCairoConfiguration(root) {
                    @Override
                    public @NotNull FilesFacade getFilesFacade() {
                        return ff;
                    }
                }, PRODUCT).close();
                Assert.fail();
            } catch (CairoException ignore) {
            }
        });
    }

    @Test
    public void testTxFileDoesNotExist() throws Exception {
        testConstructor(new TestFilesFacadeImpl() {
            @Override
            public boolean exists(LPSZ path) {
                return !Utf8s.endsWithAscii(path, TableUtils.TXN_FILE_NAME) && super.exists(path);
            }
        });
    }

    @Test
    public void testUnCachedSymbol() {
        testSymbolCacheFlag(false);
    }

    @Test
    public void testUncommittedEnforceTtl() throws Exception {
        String tango = "tango";
        TableModel model = new TableModel(configuration, tango, PartitionBy.HOUR)
                .timestamp("ts", timestampType)
                .ttlHoursOrMonths(1);
        AbstractCairoTest.create(model);
        try (TableWriter writer = newOffPoolWriter(configuration, tango)) {
            writer.newRow(1).append();
            writer.newRow(timestampDriver.fromHours(1) + 1).append();
            writer.commit();
        }
        assertQuery("tango")
                .noLeakCheck()
                .expectSize()
                .timestamp("ts")
                .returns(replaceTimestampSuffix("""
                        ts
                        1970-01-01T00:00:00.000001Z
                        1970-01-01T01:00:00.000001Z
                        """, ColumnType.nameOf(timestampType)));
        try (TableWriter writer = newOffPoolWriter(configuration, tango)) {
            writer.newRow(timestampDriver.fromHours(2) + 1).append();
            writer.enforceTtl();
            writer.commit();
        }
        assertQuery("tango")
                .noLeakCheck()
                .expectSize()
                .timestamp("ts")
                .returns(replaceTimestampSuffix("""
                        ts
                        1970-01-01T01:00:00.000001Z
                        1970-01-01T02:00:00.000001Z
                        """, ColumnType.nameOf(timestampType)));
    }

    @Test
    public void testUtf8() {
        String name = "utf8";
        TableModel model = new TableModel(configuration, name, PartitionBy.NONE)
                .col("str", ColumnType.STRING)
                .col("sym", ColumnType.SYMBOL)
                .timestamp(timestampType);
        AbstractCairoTest.create(model);
        String something = "Щось";
        String boring = "Таке-Сяке";
        try (TableWriter writer = newOffPoolWriter(configuration, name)) {
            TableWriter.Row r = writer.newRow();
            TestUtils.putUtf8(r, something, 0, false);
            try {
                // putSymUtf8 is not implemented for TableWriter
                TestUtils.putUtf8(r, boring, 1, true);
                Assert.fail("UnsupportedOperationException");
            } catch (UnsupportedOperationException ignore) {
            }
            r.putSym(1, boring);
            r.append();
            writer.commit();
        }

        try (
                TableReader reader = newOffPoolReader(configuration, name);
                TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor().of(reader)
        ) {
            final Record r = cursor.getRecord();
            while (cursor.hasNext()) {
                TestUtils.assertEquals(something, r.getStrA(0));
                TestUtils.assertEquals(boring, r.getSymA(1));
            }
        }
    }

    @Test
    public void testWriterOpenRejectsColumnVersionTwoAheadOfTxn() throws Exception {
        // _cv one version ahead of _txn is an aborted column version change the writer rolls back;
        // two versions ahead cannot come from one failed transaction: neither area of _cv holds the
        // version _txn names, and the previous _txn record of a new table is not verified
        assertMemoryLeak(() -> {
            execute("CREATE TABLE nt (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO nt VALUES (1, '2024-01-01T00:00:00.000000Z')");
            final long txnColumnVersion;
            final long partitionTimestamp;
            try (TableReader reader = getReader("nt")) {
                txnColumnVersion = reader.getTxFile().getColumnVersion();
                partitionTimestamp = reader.getPartitionTimestampByIndex(0);
            }
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            try (Path path = new Path()) {
                path.of(configuration.getDbRoot()).concat(engine.verifyTableName("nt")).concat(TableUtils.COLUMN_VERSION_FILE_NAME);
                try (ColumnVersionWriter columnVersionWriter = new ColumnVersionWriter(configuration, path.$(), true)) {
                    columnVersionWriter.upsertColumnTop(partitionTimestamp, 0, 1);
                    columnVersionWriter.commit();
                    columnVersionWriter.upsertColumnTop(partitionTimestamp, 0, 2);
                    columnVersionWriter.commit();
                }
            }
            try (TableWriter ignore = getWriter("nt")) {
                Assert.fail("the writer must not open");
            } catch (CairoException e) {
                TestUtils.assertContains(
                        e.getFlyweightMessage(),
                        "_cv cannot serve the column version _txn names; refusing to write from the previous transaction: "
                                + "the previous _txn record is not verified"
                );
                TestUtils.assertContains(
                        e.getFlyweightMessage(),
                        ", columnVersion=" + txnColumnVersion + ", cvVersion=" + (txnColumnVersion + 2) + ']'
                );
            }
        });
    }

    private static void appendRow(TableWriter writer, String timestamp, long x) throws NumericException {
        final TableWriter.Row row = writer.newRow(MicrosTimestampDriver.floor(timestamp));
        row.putLong(0, x);
        row.append();
    }

    private static void assertActivityStamp(TableToken token, long expectedMicros) {
        try (TableReader reader = engine.getReader(token)) {
            Assert.assertEquals(expectedMicros, reader.getTxFile().getActivePartitionLastCommitMicros());
        }
    }

    // The parquet last partition keeps its native append columns closed: no column file appears next to data.parquet.
    private static void assertNoNativeColumnFile(TableWriter writer, TableToken token) throws NumericException {
        try (Path path = new Path()) {
            path.of(configuration.getDbRoot()).concat(token);
            TableUtils.setPathForNativePartition(
                    path,
                    ColumnType.TIMESTAMP,
                    PartitionBy.DAY,
                    MicrosTimestampDriver.floor("2024-01-01"),
                    writer.getPartitionNameTxn(0)
            );
            path.concat("x.d");
            Assert.assertFalse("a native column file next to data.parquet: " + path, FF.exists(path.$()));
        }
    }

    /**
     * A non-WAL table whose last partition, 2024-01-01, is parquet: converted, then left last by dropping
     * the newest partition. The pooled writer that ran the drop is the one the caller gets next.
     */
    private static TableToken createParquetLastPartitionTable() throws SqlException {
        execute("CREATE TABLE t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("INSERT INTO t VALUES (1, '2024-01-01T01:00:00.000000Z'), (2, '2024-01-02T01:00:00.000000Z')");
        execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
        execute("ALTER TABLE t DROP PARTITION LIST '2024-01-02'");
        final TableToken token = engine.verifyTableName("t");
        try (TableReader reader = engine.getReader(token)) {
            Assert.assertEquals(1, reader.getPartitionCount());
            Assert.assertTrue("fixture: the last partition must be parquet", reader.getTxFile().isPartitionParquet(0));
        }
        return token;
    }

    private static void danglingO3TransactionModifier(TableWriter w, Rnd rnd, long timestamp, long increment) {
        TableWriter.Row r = w.newRow(timestamp - increment * 4);
        r.putSym(0, rnd.nextString(5));
        r.putSym(1, rnd.nextString(5));
        r.append();

        r = w.newRow(timestamp - increment * 8);
        r.putSym(0, rnd.nextString(5));
        r.putSym(1, rnd.nextString(5));
        r.append();
    }

    private static void danglingRowModifier(TableWriter w, Rnd rnd, long timestamp, long increment) {
        TableWriter.Row r = w.newRow(timestamp);
        r.putSym(0, rnd.nextString(5));
        r.putSym(1, rnd.nextString(5));
    }

    private static void danglingTransactionModifier(TableWriter w, Rnd rnd, long timestamp, long increment) {
        TableWriter.Row r = w.newRow(timestamp);
        r.putSym(0, rnd.nextString(5));
        r.putSym(1, rnd.nextString(5));
        r.append();
    }

    private static long getWalTxnActivityFoldCount(TableToken token) {
        try (TableWriter writer = getWriter(token)) {
            return writer.getWalTxnActivityFoldCount();
        }
    }

    private static long populateRow(TableWriter writer, Rnd rnd, long ts, long increment) {
        TableWriter.Row r = writer.newRow(ts += increment);
        r.putInt(0, rnd.nextPositiveInt());  // productId
        r.putStr(1, rnd.nextString(7)); // productName
        r.putSym(2, rnd.nextString(4)); // supplier
        r.putSym(3, rnd.nextString(11)); // category
        r.putDouble(4, rnd.nextDouble()); // price
        r.putByte(5, rnd.nextGeoHashByte(5)); // locationByte
        r.putShort(6, rnd.nextGeoHashShort(15)); // locationShort
        r.putInt(7, rnd.nextGeoHashInt(30)); // locationInt
        r.putLong(8, rnd.nextGeoHashLong(60)); // locationLong
        r.append();
        return ts;
    }

    private static long readActivityStamp(TableToken token) {
        try (TableReader reader = engine.getReader(token)) {
            return reader.getTxFile().getActivePartitionLastCommitMicros();
        }
    }

    private static long readColumnVersionFileVersion(String tableName) {
        try (ColumnVersionReader columnVersionReader = new ColumnVersionReader(); Path path = new Path()) {
            path.of(configuration.getDbRoot()).concat(engine.verifyTableName(tableName)).concat(TableUtils.COLUMN_VERSION_FILE_NAME);
            columnVersionReader.ofRO(configuration.getFilesFacade(), path.$());
            return columnVersionReader.readUnsafe();
        }
    }

    private static void renameDetachedToAttachable(TableToken token, String partitionName) {
        try (Path src = new Path(); Path dst = new Path()) {
            src.of(configuration.getDbRoot()).concat(token).concat(partitionName).put(TableUtils.DETACHED_DIR_MARKER).$();
            dst.of(configuration.getDbRoot()).concat(token).concat(partitionName).put(configuration.getAttachPartitionSuffix()).$();
            Assert.assertEquals(Files.FILES_RENAME_OK, configuration.getFilesFacade().rename(src.$(), dst.$()));
        }
    }

    private long append10KNoSupplier(long ts, Rnd rnd, TableWriter writer) {
        int productId = writer.getColumnIndex("productId");
        int productName = writer.getColumnIndex("productName");
        int category = writer.getColumnIndex("category");
        int price = writer.getColumnIndex("price");
        boolean isSym = ColumnType.isSymbol(writer.getMetadata().getColumnType(productName));

        for (int i = 0; i < 10000; i++) {
            TableWriter.Row r = writer.newRow(ts += 60000L * 1000L);
            r.putInt(productId, rnd.nextPositiveInt());
            if (!isSym) {
                r.putStr(productName, rnd.nextString(4));
            } else {
                r.putSym(productName, rnd.nextString(4));
            }
            r.putSym(category, rnd.nextString(11));
            r.putDouble(price, rnd.nextDouble());
            r.append();
        }
        return ts;
    }

    private void append10KNoTimestamp(Rnd rnd, TableWriter writer) {
        int productId = writer.getColumnIndex("productId");
        int productName = writer.getColumnIndex("productName");
        int supplier = writer.getColumnIndex("supplier");
        int category = writer.getColumnIndex("category");
        int price = writer.getColumnIndex("price");

        for (int i = 0; i < 10000; i++) {
            TableWriter.Row r = writer.newRow();
            r.putInt(productId, rnd.nextPositiveInt());
            r.putStr(productName, rnd.nextString(10));
            r.putSym(supplier, rnd.nextString(4));
            r.putSym(category, rnd.nextString(11));
            r.putDouble(price, rnd.nextDouble());
            r.append();
        }
    }

    private long append10KProducts(long ts, Rnd rnd, TableWriter writer) {
        int productId = writer.getColumnIndex("productId");
        int productName = writer.getColumnIndex("productName");
        int supplier = writer.getColumnIndex("supplier");
        int category = writer.getColumnIndex("category");
        int price = writer.getColumnIndex("price");
        boolean isSym = ColumnType.isSymbol(writer.getMetadata().getColumnType(productName));

        for (int i = 0; i < 10000; i++) {
            TableWriter.Row r = writer.newRow(ts += 60000L * 1000L);
            r.putInt(productId, rnd.nextPositiveInt());
            if (!isSym) {
                r.putStr(productName, rnd.nextString(4));
            } else {
                r.putSym(productName, rnd.nextString(4));
            }
            r.putSym(supplier, rnd.nextString(4));
            r.putSym(category, rnd.nextString(11));
            r.putDouble(price, rnd.nextDouble());
            r.append();
        }

        return ts;
    }

    private long append10KWithNewName(long ts, Rnd rnd, TableWriter writer) {
        int productId = writer.getColumnIndex("productId");
        int productName = writer.getColumnIndex("productName");
        int supplier = writer.getColumnIndex("sup");
        int category = writer.getColumnIndex("category");
        int price = writer.getColumnIndex("price");
        boolean isSym = ColumnType.isSymbol(writer.getMetadata().getColumnType(productName));

        for (int i = 0; i < 10000; i++) {
            TableWriter.Row r = writer.newRow(ts += 60000L * 1000L);
            r.putInt(productId, rnd.nextPositiveInt());
            if (!isSym) {
                r.putStr(productName, rnd.nextString(4));
            } else {
                r.putSym(productName, rnd.nextString(4));
            }
            r.putSym(supplier, rnd.nextString(4));
            r.putSym(category, rnd.nextString(11));
            r.putDouble(price, rnd.nextDouble());
            r.append();
        }
        return ts;
    }

    private void appendAndAssert10K(long ts, Rnd rnd) {
        try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
            Assert.assertEquals(20, writer.getColumnCount());
            populateProducts(writer, rnd, ts, 10000, 60000L * 1000L);
            writer.commit();
            Assert.assertEquals(30000, writer.size());
        }
    }

    // An ATTACH puts rows into the table, so one into the live range restarts its IDLE window, as a commit of rows does,
    // and one below the live floor does not. A future-dated day makes the live day, the one holding the wall clock, a
    // partition below the newest one, which DETACH takes and ATTACH brings back without moving the newest floor.
    private void assertAttachIntoLiveRangeRestartsActivityStamp(boolean isWal) throws Exception {
        assertMemoryLeak(() -> {
            final long liveDay = MicrosTimestampDriver.floor("2024-01-02");
            final long firstCommitMicros = liveDay + 12 * Micros.HOUR_MICROS;
            setCurrentMicros(firstCommitMicros);
            try {
                execute("CREATE TABLE t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY" + (isWal ? " WAL" : " BYPASS WAL"));
                execute("""
                        INSERT INTO t VALUES
                            (1, '2024-01-01T01:00:00.000000Z'),
                            (2, '2024-01-02T01:00:00.000000Z'),
                            (3, '2024-01-05T00:00:00.000000Z')
                        """);
                drainWalQueue();
                final TableToken token = engine.verifyTableName("t");
                assertActivityStamp(token, firstCommitMicros);

                setCurrentMicros(liveDay + 13 * Micros.HOUR_MICROS);
                execute("ALTER TABLE t DETACH PARTITION LIST '2024-01-01', '2024-01-02'");
                drainWalQueue();
                renameDetachedToAttachable(token, "2024-01-01");
                renameDetachedToAttachable(token, "2024-01-02");

                // Below the live floor: the stamp stays as the DETACH left it.
                final long stampBeforeAttach = readActivityStamp(token);
                setCurrentMicros(liveDay + 14 * Micros.HOUR_MICROS);
                execute("ALTER TABLE t ATTACH PARTITION LIST '2024-01-01'");
                drainWalQueue();
                assertActivityStamp(token, stampBeforeAttach);

                final long attachMicros = liveDay + 15 * Micros.HOUR_MICROS;
                setCurrentMicros(attachMicros);
                execute("ALTER TABLE t ATTACH PARTITION LIST '2024-01-02'");
                drainWalQueue();
                assertActivityStamp(token, attachMicros);
                assertQuery("t")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns("""
                                x\tts
                                1\t2024-01-01T01:00:00.000000Z
                                2\t2024-01-02T01:00:00.000000Z
                                3\t2024-01-05T00:00:00.000000Z
                                """);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    private void assertDecimalStr(String value, int precision, int scale, long expected) {
        final String tableName = "decimal1";
        TableModel model = new TableModel(configuration, tableName, PartitionBy.NONE);
        model.col("d", ColumnType.getDecimalType(precision, scale));
        AbstractCairoTest.create(model);

        try (TableWriter writer = newOffPoolWriter(configuration, tableName)) {
            TableWriter.Row r = writer.newRow();
            r.putDecimalStr(0, value);
            r.append();
            writer.commit();
        }

        try (
                TableReader reader = newOffPoolReader(configuration, tableName);
                TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor().of(reader)
        ) {
            final Record record = cursor.getRecord();
            final int type = reader.getMetadata().getColumnType(0);
            Assert.assertTrue(cursor.hasNext());
            final long actual = switch (ColumnType.tagOf(type)) {
                case ColumnType.DECIMAL8 -> record.getByte(0);
                case ColumnType.DECIMAL16 -> record.getShort(0);
                case ColumnType.DECIMAL32 -> record.getInt(0);
                case ColumnType.DECIMAL64 -> record.getLong(0);
                case ColumnType.DECIMAL128 -> record.getLong128Lo(0);
                default -> // DECIMAL256
                        record.getLong256A(0).getLong0();
            };

            Assert.assertEquals(expected, actual);
        }
    }

    private void assertGeoStr(String hash, int tableBits, long expected) {
        assertGeoStringy(hash, tableBits, expected, true);
    }

    private void assertGeoStringy(String hash, int tableBits, long expected, boolean isStr) {
        final String tableName = "geo1";
        TableModel model = new TableModel(configuration, tableName, PartitionBy.NONE);
        model.col("g", ColumnType.getGeoHashTypeWithBits(tableBits));
        AbstractCairoTest.create(model);

        try (TableWriter writer = newOffPoolWriter(configuration, tableName)) {
            TableWriter.Row r = writer.newRow();
            if (isStr) {
                r.putGeoStr(0, hash);
            } else {
                r.putGeoVarchar(0, hash != null ? new Utf8String(hash) : null);
            }
            r.append();
            writer.commit();
        }

        try (
                TableReader reader = newOffPoolReader(configuration, tableName);
                TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor().of(reader)
        ) {
            final Record record = cursor.getRecord();
            final int type = reader.getMetadata().getColumnType(0);
            Assert.assertTrue(cursor.hasNext());
            final long actual = switch (ColumnType.tagOf(type)) {
                case ColumnType.GEOBYTE -> record.getGeoByte(0);
                case ColumnType.GEOSHORT -> record.getGeoShort(0);
                case ColumnType.GEOINT -> record.getGeoInt(0);
                default -> record.getGeoLong(0);
            };

            Assert.assertEquals(expected, actual);
        }
    }

    private void assertGeoVarchar(String hash, int tableBits, long expected) {
        assertGeoStringy(hash, tableBits, expected, false);
    }

    private void assertIndex(TableReader reader, TestTableReaderRecord record, int columnIndex) {
        final int partitionIndex = 0;
        reader.openPartition(partitionIndex);
        final IndexReader indexReader = reader.getIndexReader(partitionIndex, columnIndex, IndexReader.DIR_FORWARD);
        final SymbolMapReader r = reader.getSymbolMapReader(columnIndex);
        final int symbolCount = r.getSymbolCount();

        long calculatedRowCount = 0;
        for (int i = 0; i < symbolCount; i++) {
            final RowCursor rowCursor = indexReader.getCursor(i + 1, 0, Long.MAX_VALUE);
            while (rowCursor.hasNext()) {
                record.setRecordIndex(Rows.toRowID(partitionIndex, rowCursor.next()));
                Assert.assertEquals(i, record.getInt(columnIndex));
                calculatedRowCount++;
            }
            Misc.free(rowCursor);
        }
        Assert.assertEquals(reader.size(), calculatedRowCount);
    }

    // Reads the table back through a fresh writer and reader, so the rows come from the files on disk.
    private void assertParquetLastPartitionRows(String expected) throws Exception {
        engine.releaseAllWriters();
        engine.releaseAllReaders();
        assertQuery("t")
                .noLeakCheck()
                .timestamp("ts")
                .expectSize()
                .returns(expected);
        try (TableReader reader = engine.getReader("t")) {
            Assert.assertTrue("the partition must stay parquet", reader.getTxFile().isPartitionParquet(0));
        }
    }

    // The live floor is the start of the partition holding the TTL reference timestamp. A commit whose newest row lies
    // exactly on it writes the live range, so it restarts the stamp, though the newest partition stays where it was: a
    // late row at the start of the newest day, and the first live-day row while a future-dated day is the newest.
    private void assertRowAtLiveFloorRestartsActivityStamp(boolean isWal) throws Exception {
        assertMemoryLeak(() -> {
            final long liveDay = MicrosTimestampDriver.floor("2024-01-02");
            final long firstCommitMicros = liveDay + 12 * Micros.HOUR_MICROS;
            setCurrentMicros(firstCommitMicros);
            try {
                final String walClause = isWal ? " WAL" : " BYPASS WAL";
                execute("CREATE TABLE t_late (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY" + walClause);
                execute("CREATE TABLE t_future (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY" + walClause);
                execute("""
                        INSERT INTO t_late VALUES
                            (1, '2024-01-01T01:00:00.000000Z'),
                            (2, '2024-01-02T05:00:00.000000Z')
                        """);
                execute("""
                        INSERT INTO t_future VALUES
                            (1, '2024-01-01T01:00:00.000000Z'),
                            (2, '2024-01-05T00:00:00.000000Z')
                        """);
                drainWalQueue();
                final TableToken lateToken = engine.verifyTableName("t_late");
                final TableToken futureToken = engine.verifyTableName("t_future");
                assertActivityStamp(lateToken, firstCommitMicros);
                assertActivityStamp(futureToken, firstCommitMicros);

                final long floorCommitMicros = liveDay + 13 * Micros.HOUR_MICROS;
                setCurrentMicros(floorCommitMicros);
                execute("INSERT INTO t_late VALUES (3, '2024-01-02T00:00:00.000000Z')");
                execute("INSERT INTO t_future VALUES (3, '2024-01-02T00:00:00.000000Z')");
                drainWalQueue();
                assertActivityStamp(lateToken, floorCommitMicros);
                assertActivityStamp(futureToken, floorCommitMicros);
                assertQuery("t_late")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns("""
                                x\tts
                                1\t2024-01-01T01:00:00.000000Z
                                3\t2024-01-02T00:00:00.000000Z
                                2\t2024-01-02T05:00:00.000000Z
                                """);
                assertQuery("t_future")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns("""
                                x\tts
                                1\t2024-01-01T01:00:00.000000Z
                                3\t2024-01-02T00:00:00.000000Z
                                2\t2024-01-05T00:00:00.000000Z
                                """);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    // An UPDATE rewrites rows in place, so one that rewrites rows of the live range restarts its IDLE window, as a commit
    // of new rows does. One that rewrites only rows below the live floor, or matches no row, leaves the stamp alone.
    private void assertUpdateRestartsActivityStamp(boolean isWal) throws Exception {
        assertMemoryLeak(() -> {
            final long liveDay = MicrosTimestampDriver.floor("2024-01-02");
            final long firstCommitMicros = liveDay + 12 * Micros.HOUR_MICROS;
            setCurrentMicros(firstCommitMicros);
            try {
                execute("CREATE TABLE t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY" + (isWal ? " WAL" : " BYPASS WAL"));
                execute("""
                        INSERT INTO t VALUES
                            (1, '2024-01-01T01:00:00.000000Z'),
                            (2, '2024-01-02T01:00:00.000000Z')
                        """);
                drainWalQueue();
                final TableToken token = engine.verifyTableName("t");
                assertActivityStamp(token, firstCommitMicros);

                // Below the live floor: the stamp stays.
                setCurrentMicros(liveDay + 13 * Micros.HOUR_MICROS);
                execute("UPDATE t SET x = 10 WHERE ts = '2024-01-01T01:00:00.000000Z'");
                drainWalQueue();
                assertActivityStamp(token, firstCommitMicros);

                final long updateMicros = liveDay + 14 * Micros.HOUR_MICROS;
                setCurrentMicros(updateMicros);
                execute("UPDATE t SET x = 20 WHERE ts = '2024-01-02T01:00:00.000000Z'");
                drainWalQueue();
                assertActivityStamp(token, updateMicros);

                // No row of the live day matches, so nothing is rewritten.
                setCurrentMicros(liveDay + 15 * Micros.HOUR_MICROS);
                execute("UPDATE t SET x = 30 WHERE ts = '2024-01-02T02:00:00.000000Z'");
                drainWalQueue();
                assertActivityStamp(token, updateMicros);
                assertQuery("t")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns("""
                                x\tts
                                10\t2024-01-01T01:00:00.000000Z
                                20\t2024-01-02T01:00:00.000000Z
                                """);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    private void create(FilesFacade ff, int partitionBy, int N) {
        TableModel model = new TableModel(new DefaultTestCairoConfiguration(root) {
            @Override
            public @NotNull FilesFacade getFilesFacade() {
                return ff;
            }
        }, PRODUCT, partitionBy)
                .col("productId", ColumnType.INT)
                .col("productName", ColumnType.STRING)
                .col("supplier", ColumnType.SYMBOL).symbolCapacity(N)
                .col("category", ColumnType.SYMBOL).symbolCapacity(N).indexed(true, 256)
                .col("price", ColumnType.DOUBLE)
                .col("locationByte", ColumnType.getGeoHashTypeWithBits(5))
                .col("locationShort", ColumnType.getGeoHashTypeWithBits(15))
                .col("locationInt", ColumnType.getGeoHashTypeWithBits(30))
                .col("locationLong", ColumnType.getGeoHashTypeWithBits(60))
                .timestamp(timestampType);
        AbstractCairoTest.create(model);
    }

    private int getDirCount() {
        AtomicInteger count = new AtomicInteger();
        try (Path path = new Path()) {
            FF.iterateDir(path.of(root).concat(PRODUCT_FS).$(), (_, type) -> {
                if (type == Files.DT_DIR) {
                    count.incrementAndGet();
                }
            });
        }
        return count.get();
    }

    private void populateAndColumnPopulate(int n) throws NumericException {
        Rnd rnd = new Rnd();
        long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");
        long interval = 60000L * 1000L;
        try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
            ts = populateProducts(writer, rnd, ts, n, interval);
            writer.commit();

            Assert.assertEquals(n, writer.size());

            writer.addColumn("abc", ColumnType.STRING, AllowAllSecurityContext.INSTANCE);

            // add more data including updating new column
            ts = populateTable2(writer, rnd, n, ts, interval);

            writer.commit();

            Assert.assertEquals(2 * n, writer.size());
        }

        // append more
        try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
            populateTable2(writer, rnd, n, ts, interval);
            Assert.assertEquals(3 * n, writer.size());
            writer.commit();
            Assert.assertEquals(3 * n, writer.size());
        }
    }

    private long populateProducts(TableWriter writer, Rnd rnd, long ts, int count, long increment) {
        increment = timestampDriver.fromMicros(increment);
        for (int i = 0; i < count; i++) {
            ts = populateRow(writer, rnd, ts, increment);
        }
        return ts;
    }

    private long populateTable0(FilesFacade ff, int N) throws NumericException {
        try (TableWriter writer = newOffPoolWriter(new DefaultTestCairoConfiguration(root) {
            @Override
            public @NotNull FilesFacade getFilesFacade() {
                return ff;
            }
        }, PRODUCT)) {
            long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");
            ts = populateProducts(writer, new Rnd(), ts, N, 60000L * 1000L);
            writer.commit();
            Assert.assertEquals(N, writer.size());
            return ts;
        }
    }

    private long populateTable2(TableWriter writer, Rnd rnd, int n, long ts, long interval) {
        for (int i = 0; i < n; i++) {
            ts = populateRow(writer, rnd, ts, interval);
        }
        return ts;
    }

    private void removeColumn(TestFilesFacade ff) throws Exception {
        assertMemoryLeak(() -> {
            String name = "ABC";
            TableModel model = new TableModel(configuration, name, PartitionBy.NONE)
                    .col("productId", ColumnType.INT)
                    .col("productName", ColumnType.STRING)
                    .col("supplier", ColumnType.SYMBOL)
                    .col("category", ColumnType.SYMBOL)
                    .col("price", ColumnType.DOUBLE)
                    .timestamp(timestampType);
            AbstractCairoTest.create(model);

            long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");

            Rnd rnd = new Rnd();

            try (TableWriter writer = newOffPoolWriter(new DefaultTestCairoConfiguration(root) {
                @Override
                public @NotNull FilesFacade getFilesFacade() {
                    return ff;
                }
            }, name)) {

                ts = append10KProducts(ts, rnd, writer);

                writer.removeColumn("supplier");

                // assert attempt to remove files
                Assert.assertTrue(ff.wasCalled());

                ts = append10KNoSupplier(ts, rnd, writer);

                writer.commit();

                Assert.assertEquals(20000, writer.size());
            }

            try (TableWriter writer = newOffPoolWriter(configuration, name)) {
                append10KNoSupplier(ts, rnd, writer);
                writer.commit();
                Assert.assertEquals(30000, writer.size());
            }
        });
    }

    private void renameColumn(TestFilesFacade ff) throws Exception {
        assertMemoryLeak(() -> {
            String name = "ABC";
            TableModel model = new TableModel(configuration, name, PartitionBy.NONE)
                    .col("productId", ColumnType.INT)
                    .col("productName", ColumnType.STRING)
                    .col("supplier", ColumnType.SYMBOL)
                    .col("category", ColumnType.SYMBOL)
                    .col("price", ColumnType.DOUBLE)
                    .timestamp(timestampType);
            AbstractCairoTest.create(model);

            long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");

            Rnd rnd = new Rnd();

            try (TableWriter writer = newOffPoolWriter(new DefaultTestCairoConfiguration(root) {
                @Override
                public @NotNull FilesFacade getFilesFacade() {
                    return ff;
                }
            }, name)) {

                ts = append10KProducts(ts, rnd, writer);

                writer.renameColumn("supplier", "sup");

                // assert attempt to remove files
                Assert.assertTrue(ff.wasCalled());

                ts = append10KWithNewName(ts, rnd, writer);

                writer.commit();

                Assert.assertEquals(20000, writer.size());
            }

            try (TableWriter writer = newOffPoolWriter(configuration, name)) {
                append10KWithNewName(ts, rnd, writer);
                writer.commit();
                Assert.assertEquals(30000, writer.size());
            }
        });
    }

    private void testAddColumnAndOpenWriter(int partitionBy, int N) throws Exception {
        assertMemoryLeak(() -> {
            long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");
            Rnd rnd = new Rnd();

            create(FF, partitionBy, N);
            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                ts = populateProducts(writer, rnd, ts, N, 60L * 60000L * 1000L);
                writer.commit();
                Assert.assertEquals(N, writer.size());
            }

            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                writer.addColumn("xyz", ColumnType.STRING, AllowAllSecurityContext.INSTANCE);
            }

            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                for (int i = 0; i < N; i++) {
                    ts = populateRow(writer, rnd, ts, 60L * 60000 * 1000L);
                }
                writer.commit();
                Assert.assertEquals(N * 2, writer.size());
            }
        });
    }

    private void testAddColumnErrorFollowedByRepairFail(FilesFacade ff) throws Exception {
        assertMemoryLeak(() -> {
            CairoConfiguration configuration = new DefaultTestCairoConfiguration(root) {
                @Override
                public @NotNull FilesFacade getFilesFacade() {
                    return ff;
                }
            };
            long ts = populateTable();
            Rnd rnd = new Rnd();
            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                ts = populateProducts(writer, rnd, ts, 10000, 60000L * 1000L);
                writer.commit();
                Assert.assertEquals(20000, writer.size());

                Assert.assertEquals(20, writer.getColumnCount());

                try {
                    writer.addColumn("abc", ColumnType.STRING, AllowAllSecurityContext.INSTANCE);
                    Assert.fail();
                } catch (CairoError ignore) {
                }
            }

            newOffPoolWriter(configuration, PRODUCT).close();

            appendAndAssert10K(ts, rnd);
        });
    }

    private void testAddColumnRecoverableNoFault(FilesFacade ff) throws Exception {
        assertMemoryLeak(() -> {
            long ts = populateTable();
            Rnd rnd = new Rnd();
            CairoConfiguration configuration = new DefaultTestCairoConfiguration(root) {
                @Override
                public @NotNull FilesFacade getFilesFacade() {
                    return ff;
                }
            };
            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                Assert.assertEquals(20, writer.getColumnCount());
                ts = populateProducts(writer, rnd, ts, 10000, 60000L * 1000L);
                writer.commit();
                writer.addColumn("abc", ColumnType.SYMBOL, AllowAllSecurityContext.INSTANCE);

                // ignore error and add more rows
                ts = populateProducts(writer, rnd, ts, 10000, 60000L * 1000L);
                writer.commit();
                Assert.assertEquals(30000, writer.size());
            }

            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                populateProducts(writer, rnd, ts, 10000, 60000L * 1000L);
                writer.commit();
                Assert.assertEquals(40000, writer.size());
            }
        });
    }

    private void testAddColumnUnrecoverableFault(FilesFacade ff) throws Exception {
        assertMemoryLeak(() -> {
            long ts = populateTable();
            Rnd rnd = new Rnd();
            CairoConfiguration configuration = new DefaultTestCairoConfiguration(root) {
                @Override
                public @NotNull FilesFacade getFilesFacade() {
                    return ff;
                }
            };
            TableWriter writer = newOffPoolWriter(configuration, PRODUCT);
            try {
                Assert.assertEquals(20, writer.getColumnCount());
                ts = populateProducts(writer, rnd, ts, 10000, 60000L * 1000L);
                writer.commit();

                if (ff instanceof LazyTestFilesFacade) {
                    ((LazyTestFilesFacade) ff).activate();
                }
                try {
                    writer.addColumn("abc", ColumnType.SYMBOL, AllowAllSecurityContext.INSTANCE);
                    Assert.fail();
                } catch (CairoException ignore) {
                }

                if (writer.isDistressed()) {
                    // Column add exception maybe recoverable but not always
                    Misc.free(writer);
                    writer = newOffPoolWriter(configuration, PRODUCT);
                }

                // ignore error and add more rows
                ts = populateProducts(writer, rnd, ts, 10000, 60000L * 1000L);
                writer.commit();
                Assert.assertEquals(30000, writer.size());
            } finally {
                writer.close();
            }

            try (TableWriter writer2 = newOffPoolWriter(configuration, PRODUCT)) {
                populateProducts(writer2, rnd, ts, 10000, 60000L * 1000L);
                writer2.commit();
                Assert.assertEquals(40000, writer2.size());
            }
        });
    }

    private void testAddIndexAndFailToIndexHalfWay(CairoConfiguration configuration, int partitionBy, int N) throws Exception {
        assertMemoryLeak(() -> {
            long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");
            Rnd rnd = new Rnd();

            create(FF, partitionBy, N);
            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                ts = populateProducts(writer, rnd, ts, N, 60L * 60000L * 1000L);
                writer.commit();
                Assert.assertEquals(N, writer.size());
            }

            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                writer.addIndex("supplier", configuration.getIndexValueBlockSize(), IndexType.BITMAP);
                Assert.fail();
            } catch (CairoException ignored) {
            }

            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                for (int i = 0; i < N; i++) {
                    TableWriter.Row r = writer.newRow(ts += 60L * 60000 * 1000L);
                    r.putInt(0, rnd.nextPositiveInt());
                    r.putStr(1, rnd.nextString(7));
                    r.putSym(2, rnd.nextString(4));
                    r.putSym(3, rnd.nextString(11));
                    r.putDouble(4, rnd.nextDouble());
                    r.append();
                }
                writer.commit();
                Assert.assertEquals(N * 2, writer.size());
            }

            // another attempt to create index
            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                writer.addIndex("supplier", configuration.getIndexValueBlockSize(), IndexType.BITMAP);
            }
        });
    }

    private long testAppendNulls(Rnd rnd, long ts) {
        final int blobLen = 64 * 1024;
        long blob = Unsafe.malloc(blobLen, MemoryTag.NATIVE_DEFAULT);
        try (TableWriter writer = newOffPoolWriter(new DefaultTestCairoConfiguration(root) {
            @Override
            public @NotNull FilesFacade getFilesFacade() {
                return TableWriterTest.FF;
            }
        }, "all")) {
            long size = writer.size();
            for (int i = 0; i < 10000; i++) {
                TableWriter.Row r = writer.newRow(ts += 60L * 60000L * 1000L);
                if (rnd.nextBoolean()) {
                    r.putByte(2, rnd.nextByte());
                }

                if (rnd.nextBoolean()) {
                    r.putBool(8, rnd.nextBoolean());
                }

                if (rnd.nextBoolean()) {
                    r.putShort(1, rnd.nextShort());
                }

                if (rnd.nextBoolean()) {
                    r.putInt(0, rnd.nextInt());
                }

                if (rnd.nextBoolean()) {
                    r.putDouble(3, rnd.nextDouble());
                }

                if (rnd.nextBoolean()) {
                    r.putFloat(4, rnd.nextFloat());
                }

                if (rnd.nextBoolean()) {
                    r.putLong(5, rnd.nextLong());
                }

                if (rnd.nextBoolean()) {
                    r.putDate(10, ts);
                }

                if (rnd.nextBoolean()) {
                    rnd.nextChars(blob, blobLen / 2);
                    r.putBin(9, blob, blobLen);
                }

                r.append();
            }
            writer.commit();

            Assert.assertFalse(writer.inTransaction());
            Assert.assertEquals(size + 10000, writer.size());
        } finally {
            Unsafe.free(blob, blobLen, MemoryTag.NATIVE_DEFAULT);
        }
        return ts;
    }

    private void testConstructor(FilesFacade ff) throws Exception {
        testConstructor(ff, true);
    }

    private void testConstructor(FilesFacade ff, boolean create) throws Exception {
        assertMemoryLeak(() -> {
            if (create) {
                create(ff, PartitionBy.NONE, 4);
            }
            try {
                newOffPoolWriter(new DefaultTestCairoConfiguration(root) {
                    @Override
                    public @NotNull FilesFacade getFilesFacade() {
                        return ff;
                    }
                }, PRODUCT).close();
                Assert.fail();
            } catch (CairoException e) {
                LOG.info().$((Sinkable) e).$();
            } catch (CairoError e) {
                LOG.info().$(e.getFlyweightMessage()).$();
            }
        });
    }

    private void testIndexIsAddedToTableAppendData(int N, Rnd rnd, long t, long increment, TableWriter w) {
        for (int i = 0; i < N; i++) {
            TableWriter.Row r = w.newRow(t);
            r.putSym(0, rnd.nextString(5));
            r.putSym(1, rnd.nextString(5));
            r.putSym(2, rnd.nextString(5));
            t += increment;
            r.append();
        }
    }

    private void testO3RecordsFail(int N) throws Exception {
        assertMemoryLeak(() -> {
            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {

                long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");

                long size = 0;
                Rnd rnd = new Rnd();
                int i = 0;
                long failureCount = 0;
                while (i < N) {
                    TableWriter.Row r;
                    boolean fail = rnd.nextBoolean();
                    if (fail) {
                        try {
                            writer.newRow();
                            Assert.fail();
                        } catch (CairoException ignore) {
                            failureCount++;
                        }
                        continue;
                    } else {
                        ts += 60 * 6000L * 1000L;
                        r = writer.newRow(ts);
                    }
                    r.putInt(0, rnd.nextPositiveInt());
                    r.putStr(1, rnd.nextString(7));
                    r.putSym(2, rnd.nextString(4));
                    r.putSym(3, rnd.nextString(11));
                    r.putDouble(4, rnd.nextDouble());
                    r.append();
                    Assert.assertEquals(size + 1, writer.size());
                    size = writer.size();
                    i++;
                }
                writer.commit();
                Assert.assertEquals(N, writer.size());
                Assert.assertTrue(failureCount > 0);
            }

            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                Assert.assertEquals(N, writer.size());
            }
        });
    }

    private void testO3RecordsNewerThanOlder(int N, CairoConfiguration configuration) throws Exception {
        assertMemoryLeak(() -> {
            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {

                long ts;
                long ts1 = timestampDriver.parseFloorLiteral("2013-03-04T04:00:00.000Z");
                long ts2 = timestampDriver.parseFloorLiteral("2013-03-04T02:00:00.000Z");

                Rnd rnd = new Rnd();
                int i = 0;
                while (i < N) {
                    TableWriter.Row r;
                    if (i > N / 2) {
                        ts2 += 60 * 1000L;
                        ts = ts2;
                    } else {
                        ts1 += 60 * 1000L;
                        ts = ts1;
                    }
                    r = writer.newRow(ts);
                    r.putInt(0, rnd.nextPositiveInt());
                    r.putStr(1, rnd.nextString(7));
                    r.putSym(2, rnd.nextString(4));
                    r.putSym(3, rnd.nextString(11));
                    r.putDouble(4, rnd.nextDouble());
                    r.append();
                    i++;
                }
                writer.commit();
                Assert.assertEquals(N, writer.size());
            }

            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                Assert.assertEquals(N, writer.size());
            }
        });
    }

    private void testRemoveColumn(TableModel model) throws Exception {
        assertMemoryLeak(() -> {
            AbstractCairoTest.create(model);
            long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");

            Rnd rnd = new Rnd();
            try (TableWriter writer = newOffPoolWriter(configuration, model.getName())) {

                // optional
                writer.warmUp();

                ts = append10KProducts(ts, rnd, writer);

                writer.removeColumn("supplier");

                try (Path path = new Path()) {
                    path.of(root).concat(model.getName());
                    final int plen = path.size();
                    FF.iterateDir(path.$(), (pUtf8NameZ, type) -> {
                        if (FF.isDirOrSoftLinkDirNoDots(path, plen, pUtf8NameZ, type)) {
                            int nlen = path.size();
                            Assert.assertFalse(FF.exists(path.trimTo(nlen).concat("supplier.i").$()));
                            Assert.assertFalse(FF.exists(path.trimTo(nlen).concat("supplier.d").$()));
                            Assert.assertFalse(FF.exists(path.trimTo(nlen).concat("supplier.top").$()));
                        }
                    });
                }

                ts = append10KNoSupplier(ts, rnd, writer);

                writer.commit();

                Assert.assertEquals(20000, writer.size());
            }

            try (TableWriter writer = newOffPoolWriter(configuration, model.getName())) {
                append10KNoSupplier(ts, rnd, writer);
                writer.commit();
                Assert.assertEquals(30000, writer.size());
            }
        });
    }

    private void testRenameColumn(TableModel model) throws Exception {
        assertMemoryLeak(() -> {
            AbstractCairoTest.create(model);
            long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");

            Rnd rnd = new Rnd();
            int columnTypeTag;
            TableToken tableToken;
            try (TableWriter writer = getWriter(model.getName())) {

                // optional
                writer.warmUp();

                ts = append10KProducts(ts, rnd, writer);
                columnTypeTag = ColumnType.tagOf(writer.getMetadata().getColumnType("supplier"));
                writer.renameColumn("supplier", "sup");

                try (Path path = new Path()) {
                    tableToken = writer.getTableToken();
                    path.of(root).concat(tableToken);
                    final int plen = path.size();
                    long colVersion = writer.getTxn() - 1;

                    if (columnTypeTag == ColumnType.SYMBOL) {
                        Assert.assertTrue(FF.exists(path.trimTo(plen).concat("sup.v." + colVersion).$()));
                        Assert.assertTrue(FF.exists(path.trimTo(plen).concat("sup.o." + colVersion).$()));
                        Assert.assertTrue(FF.exists(path.trimTo(plen).concat("sup.c." + colVersion).$()));
                        Assert.assertTrue(FF.exists(path.trimTo(plen).concat("sup.k." + colVersion).$()));
                    }
                    path.trimTo(plen);
                    FF.iterateDir(path.$(), (pUtf8NameZ, type) -> {
                        if (FF.isDirOrSoftLinkDirNoDots(path, plen, pUtf8NameZ, type)) {
                            int nlen = path.size();
                            Assert.assertTrue(FF.exists(path.trimTo(nlen).concat("sup.d." + colVersion).$()));
                            if (columnTypeTag == ColumnType.BINARY || columnTypeTag == ColumnType.STRING) {
                                Assert.assertTrue(FF.exists(path.trimTo(nlen).concat("sup.i." + colVersion).$()));
                            }
                        }
                    });
                }

                ts = append10KWithNewName(ts, rnd, writer);

                writer.commit();
                Assert.assertEquals(20000, writer.size());
            }

            engine.releaseInactive();
            try (ColumnPurgeJob purgeJob = new ColumnPurgeJob(engine)) {
                purgeJob.run();
            }

            try (Path path = new Path()) {
                path.of(root).concat(tableToken);
                final int plen = path.size();
                Assert.assertFalse(FF.exists(path.trimTo(plen).concat("supplier.v").$()));
                Assert.assertFalse(FF.exists(path.trimTo(plen).concat("supplier.o").$()));
                Assert.assertFalse(FF.exists(path.trimTo(plen).concat("supplier.c").$()));
                Assert.assertFalse(FF.exists(path.trimTo(plen).concat("supplier.k").$()));
                FF.iterateDir(path.$(), (pUtf8NameZ, type) -> {
                    if (FF.isDirOrSoftLinkDirNoDots(path, plen, pUtf8NameZ, type)) {
                        int nlen = path.size();
                        Assert.assertFalse(FF.exists(path.trimTo(nlen).concat("supplier.d").$()));
                        if (columnTypeTag == ColumnType.BINARY || columnTypeTag == ColumnType.STRING) {
                            Assert.assertFalse(FF.exists(path.trimTo(nlen).concat("supplier.i").$()));
                        }
                    }
                });
            }

            try (TableWriter writer = getWriter(model.getName())) {
                append10KWithNewName(ts, rnd, writer);
                writer.commit();
                Assert.assertEquals(30000, writer.size());
            }
        });
    }

    private void testRollback(int N) throws NumericException {
        long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");
        Rnd rnd = new Rnd();
        final long increment = 60000L * 1000L;
        try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
            ts = populateProducts(writer, rnd, ts, N / 2, increment);
            writer.commit();

            populateProducts(writer, rnd, ts, N / 2, increment);

            Assert.assertEquals(N, writer.size());
            writer.rollback();
            Assert.assertEquals(N / 2, writer.size());
            writer.rollback();
            Assert.assertEquals(N / 2, writer.size());

            // make sure row rollback works after rollback
            writer.newRow(ts).cancel();

            // we should be able to repeat timestamps
            populateProducts(writer, rnd, ts, N / 2, increment);
            writer.commit();

            Assert.assertEquals(N, writer.size());
        }
    }

    private void testSetAppendPositionFailure() throws Exception {
        assertMemoryLeak(() -> {
            CreateTableTestUtils.createAllTable(engine, PartitionBy.NONE, timestampType);

            final FilesFacadeImpl ff = new FilesFacadeImpl() {
                long fd = -1;

                @Override
                public boolean allocate(long fd, long allocatedSize, long size) {
                    // route ranged growth through the allocate(fd, size) hook below
                    return allocate(fd, size);
                }

                @Override
                public boolean allocate(long fd, long size) {
                    if (fd == this.fd) {
                        return false;
                    }
                    return super.allocate(fd, size);
                }

                @Override
                public long openRW(LPSZ name, int opts) {
                    if (Utf8s.endsWithAscii(name, "bin.i")) {
                        return fd = super.openRW(name, opts);
                    }
                    return super.openRW(name, opts);
                }
            };
            testAppendNulls(new Rnd(), timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z"));
            try {
                newOffPoolWriter(new DefaultTestCairoConfiguration(root) {
                    @Override
                    public @NotNull FilesFacade getFilesFacade() {
                        return ff;
                    }
                }, "all").close();
                Assert.fail();
            } catch (CairoException | CairoError ignore) {
            }
        });
    }

    private void testSymbolCacheFlag(boolean cacheFlag) {
        TableModel model = new TableModel(configuration, "x", PartitionBy.NONE)
                .col("a", ColumnType.SYMBOL).cached(cacheFlag)
                .col("b", ColumnType.STRING)
                .col("c", ColumnType.SYMBOL).cached(!cacheFlag)
                .timestamp(timestampType);
        AbstractCairoTest.create(model);

        int N = 1000;
        Rnd rnd = new Rnd();
        try (TableWriter writer = newOffPoolWriter(configuration, "x")) {
            Assert.assertEquals(cacheFlag, writer.isSymbolMapWriterCached(0));
            Assert.assertNotEquals(cacheFlag, writer.isSymbolMapWriterCached(2));
            for (int i = 0; i < N; i++) {
                TableWriter.Row r = writer.newRow();
                r.putSym(0, rnd.nextChars(5));
                r.putStr(1, rnd.nextChars(10));
                r.append();
            }
            writer.commit();
        }

        try (
                TableReader reader = newOffPoolReader(configuration, "x");
                TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor().of(reader)
        ) {
            rnd.reset();
            int count = 0;
            Assert.assertEquals(cacheFlag, reader.isColumnCached(0));
            Assert.assertNotEquals(cacheFlag, reader.isColumnCached(2));
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                TestUtils.assertEquals(rnd.nextChars(5), record.getSymA(0));
                TestUtils.assertEquals(rnd.nextChars(10), record.getStrA(1));
                count++;
            }

            Assert.assertEquals(N, count);
        }
    }

    private void testTruncate(TruncateModifier modifier) throws NumericException {
        int partitionBy = PartitionBy.DAY;
        int N = 1000;
        TableModel model = new TableModel(configuration, "test", partitionBy);
        model.col("sym1", ColumnType.SYMBOL);
        model.col("sym2", ColumnType.SYMBOL);
        model.col("sym3", ColumnType.SYMBOL);
        model.timestamp(timestampType);

        TableToken tableToken = AbstractCairoTest.create(model);

        // insert data
        final Rnd rnd = new Rnd();
        long t = timestampDriver.parseFloorLiteral("2019-03-22T00:00:00.000000Z");
        long increment = 2_000_000;
        TableWriter w = null;
        try {
            w = getWriter(tableToken);
            testIndexIsAddedToTableAppendData(N, rnd, t, increment, w);
            w.commit();

            long t1 = t;
            for (int i = 0; i < N / 2; i++) {
                TableWriter.Row r = w.newRow(t1);
                r.putSym(0, rnd.nextString(5));
                r.putSym(1, rnd.nextString(5));
                r.putSym(2, rnd.nextString(5));
                t1 += increment;
                r.append();
            }

            // modifier enters TableWriter in different states from which
            // truncate() call must be able to recover
            modifier.modify(w, rnd, t1, increment);

            try {
                w.rollback();
            } catch (CairoError ignore) {
            }
            w.close();
            w = getWriter(tableToken);

            // truncate writer mid-row-append
            w.truncate();

            // add a couple of indexes
            w.addIndex("sym1", 1024, IndexType.BITMAP);
            w.addIndex("sym2", 1024, IndexType.BITMAP);

            Assert.assertTrue(w.getMetadata().isColumnIndexed(0));
            Assert.assertTrue(w.getMetadata().isColumnIndexed(1));
            Assert.assertFalse(w.getMetadata().isColumnIndexed(2));

            // here we reset random to ensure we re-insert the same values
            rnd.reset();

            testIndexIsAddedToTableAppendData(N, rnd, t, increment, w);
            w.commit();

            Assert.assertEquals(1, w.getPartitionCount());

            // ensure indexes can be read
            try (
                    TableReader reader = getReader(tableToken);
                    TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor().of(reader)
            ) {
                final TestTableReaderRecord record = (TestTableReaderRecord) cursor.getRecord();
                assertIndex(reader, record, 0);
                assertIndex(reader, record, 1);

                // check if we can still truncate the writer
                w.truncate();
                Assert.assertEquals(0, w.size());
                Assert.assertTrue(reader.reload());
                Assert.assertEquals(0, reader.size());
            }

            // truncate again with indexers present
            w.truncate();

            // add the same data again and check indexes
            rnd.reset();

            testIndexIsAddedToTableAppendData(N, rnd, t, increment, w);
            w.commit();

            Assert.assertEquals(1, w.getPartitionCount());

            // ensure indexes can be read
            try (
                    TableReader reader = getReader(tableToken);
                    TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor().of(reader)
            ) {
                final TestTableReaderRecord record = (TestTableReaderRecord) cursor.getRecord();
                assertIndex(reader, record, 0);
                assertIndex(reader, record, 1);

                // check if we can still truncate the writer
                w.truncate();
                Assert.assertEquals(0, w.size());
                Assert.assertTrue(reader.reload());
                Assert.assertEquals(0, reader.size());
            }
        } finally {
            if (w != null) {
                w.close();
            }
        }
    }

    private void testTruncateOnClose(TestFilesFacade ff, int N) throws Exception {
        assertMemoryLeak(() -> {
            try (TableWriter writer = newOffPoolWriter(new DefaultTestCairoConfiguration(root) {
                @Override
                public @NotNull FilesFacade getFilesFacade() {
                    return ff;
                }
            }, PRODUCT)) {
                long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");
                Rnd rnd = new Rnd();
                populateProducts(writer, rnd, ts, N, 60 * 60000L * 1000L);
                writer.commit();
                Assert.assertEquals(N, writer.size());
            }
            Assert.assertTrue(ff.wasCalled());
        });
    }

    private void testUnrecoverableAddColumn(FilesFacade ff) throws Exception {
        assertMemoryLeak(() -> {
            long ts = populateTable();
            Rnd rnd = new Rnd();
            try (TableWriter writer = newOffPoolWriter(new DefaultTestCairoConfiguration(root) {
                @Override
                public @NotNull FilesFacade getFilesFacade() {
                    return ff;
                }
            }, PRODUCT)) {
                ts = populateProducts(writer, rnd, ts, 10000, 60000 * 1000L);
                writer.commit();

                Assert.assertEquals(20, writer.getColumnCount());

                try {
                    writer.addColumn("abc", ColumnType.STRING, AllowAllSecurityContext.INSTANCE);
                    Assert.fail();
                } catch (CairoError ignore) {
                }
            }
            appendAndAssert10K(ts, rnd);
        });
    }

    private void testUnrecoverableRemoveColumn(FilesFacade ff) throws Exception {
        assertMemoryLeak(() -> {
            CairoConfiguration configuration = new DefaultTestCairoConfiguration(root) {
                @Override
                public @NotNull FilesFacade getFilesFacade() {
                    return ff;
                }
            };
            final int N = 20000;
            create(FF, PartitionBy.DAY, N);
            long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");
            Rnd rnd = new Rnd();
            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                ts = append10KProducts(ts, rnd, writer);
                writer.commit();

                try {
                    writer.removeColumn("supplier");
                    Assert.fail();
                } catch (CairoError ignore) {
                }
            }

            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                append10KProducts(ts, rnd, writer);
                writer.commit();
                Assert.assertEquals(N, writer.size());
            }
        });
    }

    private void testUnrecoverableRenameColumn(FilesFacade ff) throws Exception {
        assertMemoryLeak(() -> {
            CairoConfiguration configuration = new DefaultTestCairoConfiguration(root) {
                @Override
                public @NotNull FilesFacade getFilesFacade() {
                    return ff;
                }
            };
            final int N = 20000;
            create(FF, PartitionBy.DAY, N);
            long ts = timestampDriver.parseFloorLiteral("2013-03-04T00:00:00.000Z");
            Rnd rnd = new Rnd();
            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                ts = append10KProducts(ts, rnd, writer);
                writer.commit();

                try {
                    writer.renameColumn("supplier", "sup");
                    Assert.fail();
                } catch (CairoError ignore) {
                }
            }

            try (TableWriter writer = newOffPoolWriter(configuration, PRODUCT)) {
                append10KProducts(ts, rnd, writer);
                writer.commit();
                Assert.assertEquals(N, writer.size());
            }
        });
    }

    protected void assertTable(CharSequence expected, CharSequence tableName) {
        try (
                TableReader reader = newOffPoolReader(configuration, Chars.toString(tableName));
                TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor().of(reader)
        ) {
            assertCursorTwoPass(expected, cursor, reader.getMetadata());
        }
    }

    long populateTable() throws NumericException {
        return populateTable(TableWriterTest.FF, PartitionBy.DAY);
    }

    long populateTable(FilesFacade ff, int partitionBy) throws NumericException {
        int N = 10000;
        Path.clearThreadLocals();
        long used = Unsafe.getMemUsed();
        long fileCount = ff.getOpenFileCount();
        create(ff, partitionBy, N);
        long ts = populateTable0(ff, N);
        Path.clearThreadLocals();
        engine.getTxnScoreboardPool().clear();
        Assert.assertEquals(used, Unsafe.getMemUsed());
        Assert.assertEquals(fileCount, ff.getOpenFileCount());
        return ts;
    }

    void verifyTimestampPartitions(MemoryARW vmem) {
        int i;
        DateFormat fmt = timestampDriver.getTimestampDateFormatFactory().get("yyyy-MM-dd");
        DateLocale enGb = DateLocaleFactory.INSTANCE.getLocale("en-gb");

        try (Path vp = new Path()) {
            for (i = 0; i < 10000; i++) {
                vp.of(root).concat(PRODUCT_FS).slash();
                fmt.format(vmem.getLong(i * 8L), enGb, "UTC", vp);
                if (!FF.exists(vp.$())) {
                    Assert.fail();
                }
            }
        }
    }

    @FunctionalInterface
    private interface TruncateModifier {
        void modify(TableWriter w, Rnd rnd, long timestamp, long increment);
    }

    static class CountingFilesFacade extends FilesFacadeImpl {
        long count = Long.MAX_VALUE;
    }

    private static class FailMetadataSwapFilesFacade extends LazyTestFilesFacade {
        int count = configuration.getMaxSwapFileCount() + 1;

        @Override
        public boolean exists(LPSZ path) {
            return Utf8s.containsAscii(path, TableUtils.META_SWAP_FILE_NAME) || super.exists(path);
        }

        @Override
        public boolean removeQuiet(LPSZ name) {
            if (active && Utf8s.containsAscii(name, TableUtils.META_SWAP_FILE_NAME) && --count > 0) {
                return false;
            }
            return super.removeQuiet(name);
        }

        @Override
        public boolean wasCalled() {
            return count != configuration.getMaxSwapFileCount();
        }
    }

    private static abstract class LazyTestFilesFacade extends TestFilesFacade {
        protected boolean active;

        public void activate() {
            active = true;
        }

        public void deactivate() {
            active = false;
        }

        @Override
        public boolean wasCalled() {
            return active;
        }
    }

    private static class MetaRenameDenyingFacade extends LazyTestFilesFacade {
        int counter = configuration.getFileOperationRetryCount() + 1;

        @Override
        public int rename(LPSZ from, LPSZ to) {
            if (active && Utf8s.containsAscii(to, TableUtils.META_PREV_FILE_NAME) && --counter > 0) {
                return Files.FILES_RENAME_ERR_OTHER;
            }
            return super.rename(from, to);
        }

        @Override
        public boolean wasCalled() {
            return counter < configuration.getFileOperationRetryCount() + 1;
        }
    }

    private static class SwapMetaRenameDenyingFacade extends LazyTestFilesFacade {
        boolean hit = false;

        @Override
        public int rename(LPSZ from, LPSZ to) {
            if (active && Utf8s.endsWithAscii(from, TableUtils.META_SWAP_FILE_NAME) && !hit) {
                hit = true;
                return Files.FILES_RENAME_ERR_OTHER;
            }
            return super.rename(from, to);
        }

        @Override
        public boolean wasCalled() {
            return hit;
        }
    }
}
