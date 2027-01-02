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

package io.questdb.test.cairo.wal;

import io.questdb.PropertyKey;
import io.questdb.cairo.DurableEpochManifest;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnVersionReader;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.EmptySymbolMapReader;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.wal.LocalDurabilityPolicy;
import io.questdb.cairo.RecoveryCoordinator;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TableWriterMetadata;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.DirectArray;
import io.questdb.cairo.file.BlockFileReader;
import io.questdb.cairo.file.BlockFileWriter;
import io.questdb.cairo.idx.PostingIndexUtils;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.mv.MatViewStateReader;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCMARW;
import io.questdb.cairo.vm.api.MemoryCMR;
import io.questdb.cairo.vm.api.MemoryMARW;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.cairo.wal.CheckWalTransactionsJob;
import io.questdb.cairo.wal.ColumnarRowAppender;
import io.questdb.cairo.wal.DefaultWalDirectoryPolicy;
import io.questdb.cairo.wal.SymbolMapDiff;
import io.questdb.cairo.wal.SymbolMapDiffEntry;
import io.questdb.cairo.wal.TableWriterPressureControl;
import io.questdb.cairo.wal.WalDataRecord;
import io.questdb.cairo.wal.WalDirectoryPolicy;
import io.questdb.cairo.wal.WalEventCursor;
import io.questdb.cairo.wal.WalEventReader;
import io.questdb.cairo.wal.WalPurgeJob;
import io.questdb.cairo.wal.WalReader;
import io.questdb.cairo.wal.WalTxnDetails;
import io.questdb.cairo.wal.WalTxnType;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.cairo.wal.seq.TableTransactionLogFile;
import io.questdb.cairo.wal.seq.TableTransactionLogV1;
import io.questdb.cairo.wal.seq.TableTransactionLogV2;
import io.questdb.cairo.wal.seq.TransactionLogCursor;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.ops.AlterOperation;
import io.questdb.griffin.engine.ops.AlterOperationBuilder;
import io.questdb.mp.SOCountDownLatch;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.std.BinarySequence;
import io.questdb.std.Chars;
import io.questdb.std.str.DirectString;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.DirectBinarySequence;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.Long256Impl;
import io.questdb.std.LongHashSet;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Sinkable;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.TableModel;
import io.questdb.test.cairo.TestTableReaderRecordCursor;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Ignore;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static io.questdb.cairo.sql.SymbolTable.VALUE_NOT_FOUND;
import static io.questdb.cairo.wal.WalUtils.*;
import static org.junit.Assert.*;

public class WalWriterTest extends AbstractCairoTest {
    private static final long BITMAP_INDEX_MAX_VALUE_OFFSET = 37L;

    @Test
    public void apply1RowCommits1Writer() throws Exception {
        // 1,000,000 single-row commits. On macOS a commit's device barrier is fcntl(F_FULLFSYNC), and a
        // million of them do not fit the 20-minute test timeout. The behaviour under test, 1-row commit
        // application, is platform-independent and stays covered on Linux.
        Assume.assumeFalse("1M single-row commits cannot complete under F_FULLFSYNC (see comment)", Os.isOSX());
        testApply1RowCommitManyWriters(Micros.SECOND_MICROS, 1_000_000, 1);
    }

    @Test
    public void apply1RowCommitsManyWriters() throws Exception {
        // Skipped on macOS for the same reason as apply1RowCommits1Writer.
        Assume.assumeFalse("1M single-row commits cannot complete under F_FULLFSYNC (see comment)", Os.isOSX());
        testApply1RowCommitManyWriters(Micros.SECOND_MICROS, 1_000_000, 16);
    }

    /**
     * Adaptive coverage for the 1-row-commit apply path, at a row count that fits the 20-minute test
     * timeout with margin. The 1M arms run under nosync because under adaptive they time out on real
     * storage.
     */
    @Test
    public void apply1RowCommitsAdaptive() throws Exception {
        testApply1RowCommitManyWriters(Micros.SECOND_MICROS, 20_000, 1, "adaptive");
    }

    /**
     * Benchmark, not a behavioural test: measures the adaptive apply time of a fixed row count at several
     * rows-per-commit values, since the durability cost is per commit. Runs only with
     * {@code -Dquestdb.bench.batchSweep=true}; the result is in the BATCH SWEEP log lines. Run it on a
     * real filesystem: on tmpfs fdatasync is a no-op and the numbers mean nothing.
     */
    @Test
    public void adaptiveBatchSizeSweep() throws Exception {
        // A property gate rather than @Ignore, because @Ignore also skips a test selected explicitly.
        Assume.assumeTrue(
                "set -Dquestdb.bench.batchSweep=true to run the batch-size sweep",
                Boolean.getBoolean("questdb.bench.batchSweep")
        );
        batchSizeSweep("adaptive");
    }

    /**
     * The {@code nosync} baseline for {@link #adaptiveBatchSizeSweep()}. It is a separate test method
     * because the commit mode is fixed when the per-test configuration is built, so one method cannot run
     * two modes.
     */
    @Test
    public void nosyncBatchSizeSweep() throws Exception {
        Assume.assumeTrue(
                "set -Dquestdb.bench.batchSweep=true to run the batch-size sweep",
                Boolean.getBoolean("questdb.bench.batchSweep")
        );
        batchSizeSweep("nosync");
    }

    private void batchSizeSweep(String commitMode) throws Exception {
        final int totalRows = 100_000;
        for (int rowsPerCommit : new int[]{1, 10, 100, 1_000}) {
            final long start = System.nanoTime();
            testApplyRowCommits(Micros.SECOND_MICROS, totalRows, 1, commitMode, rowsPerCommit);
            final long elapsedMs = (System.nanoTime() - start) / 1_000_000;
            LOG.info().$("BATCH SWEEP mode=").$(commitMode)
                    .$(" rowsPerCommit=").$(rowsPerCommit)
                    .$(" totalRows=").$(totalRows)
                    .$(" elapsedMs=").$(elapsedMs).$();
        }
    }

    @Test
    public void apply1RowCommitsManyWritersExceedsBlockSortRanges() throws Exception {
        testApply1RowCommitManyWriters(Micros.YEAR_10000 / 300, 265, 16);
    }

    @Test
    public void test1RowCommitEqualSize() throws Exception {
        // Force 1 by 1 commit application: a 1-byte adaptive block holds a single row
        setProperty(PropertyKey.CAIRO_MAX_UNCOMMITTED_ROWS, 1);
        setProperty(PropertyKey.CAIRO_WAL_SQUASH_UNCOMMITTED_ROWS_MULTIPLIER, 1);
        setProperty(PropertyKey.CAIRO_WAL_APPLY_BLOCK_SIZE, 1);

        assertMemoryLeak(() -> {
            execute("create table sm (id int, ts timestamp, y long, s string, v varchar, m symbol) timestamp(ts) partition by DAY WAL dedup upsert keys (ts, id)");
            TableToken tableToken = engine.verifyTableName("sm");

            execute("insert into " + tableToken.getTableName() + "(id, ts) values (1, '2022-02-24')");
            execute("insert into " + tableToken.getTableName() + "(id, ts) values (2, '2022-02-24')");
            drainWalQueue();

            assertSqlCursors("sm", "select * from sm order by id");
            assertQuery("select count(*), min(ts), max(ts) from sm")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            count\tmin\tmax
                            2\t2022-02-24T00:00:00.000000Z\t2022-02-24T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testAddColumnRollsUncommittedRowsToNewSegment() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableToken = createTable(testName.getMethodName());

            final String walName1, walName2;
            try (WalWriter walWriter1 = engine.getWalWriter(tableToken)) {
                try (WalWriter walWriter2 = engine.getWalWriter(tableToken)) {
                    walName1 = walWriter1.getWalName();
                    walName2 = walWriter2.getWalName();

                    TableWriter.Row row = walWriter1.newRow(0);
                    row.putByte(0, (byte) 1);
                    row.append();
                    walWriter1.commit();

                    row = walWriter2.newRow(0);
                    row.putByte(0, (byte) 10);
                    row.append();
                    walWriter2.commit();

                    row = walWriter2.newRow(0);
                    row.putByte(0, (byte) 100);
                    row.append();

                    addColumn(walWriter1, "c", ColumnType.INT);

                    walWriter2.commit();

                    row = walWriter1.newRow(0);
                    row.putByte(0, (byte) 110);
                    row.append();
                    walWriter1.commit();
                }
            }

            TableModel model = defaultModel(tableToken.getTableName());
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName1, 0, 1)) {
                assertEquals(3, reader.getColumnCount());
                assertEquals(walName1, reader.getWalName());
                assertEquals(tableToken.getTableName(), reader.getTableName());
                assertEquals(1, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                assertTrue(cursor.hasNext());
                assertEquals(1, record.getByte(0));
                assertNull(record.getStrA(1));
                assertEquals(0, record.getRowId());
                assertFalse(cursor.hasNext());

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                final WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(1, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertFalse(eventCursor.hasNext());
            }
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName2, 0, 1)) {
                assertEquals(3, reader.getColumnCount());
                assertEquals(walName2, reader.getWalName());
                assertEquals(tableToken.getTableName(), reader.getTableName());
                assertEquals(1, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                assertTrue(cursor.hasNext());
                assertEquals(10, record.getByte(0));
                assertNull(record.getStrA(1));
                assertEquals(0, record.getRowId());
                assertFalse(cursor.hasNext());

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                final WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(1, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertFalse(eventCursor.hasNext());
            }
            model.col("c", ColumnType.INT);
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName1, 1, 1)) {
                assertEquals(4, reader.getColumnCount());
                assertEquals(walName1, reader.getWalName());
                assertEquals(tableToken.getTableName(), reader.getTableName());
                assertEquals(1, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                assertTrue(cursor.hasNext());
                assertEquals(110, record.getByte(0));
                assertNull(record.getStrA(1));
                assertEquals(0, record.getRowId());
                assertFalse(cursor.hasNext());

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                final WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(1, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertFalse(eventCursor.hasNext());
            }
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName2, 1, 1)) {
                assertEquals(4, reader.getColumnCount());
                assertEquals(walName2, reader.getWalName());
                assertEquals(tableToken.getTableName(), reader.getTableName());
                assertEquals(1, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                assertTrue(cursor.hasNext());
                assertEquals(100, record.getByte(0));
                assertNull(record.getStrA(1));
                assertEquals(0, record.getRowId());
                assertFalse(cursor.hasNext());

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                final WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(1, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertFalse(eventCursor.hasNext());
            }
        });
    }

    @Test
    public void testAddColumnsRollLargeSegment() throws Exception {
        // The bug this guards is a Java int overflow (platform-independent); writing >2GB is
        // very slow on the hosted Mac and Windows runners, so run on Linux only.
        Assume.assumeTrue(Os.isLinux());
        assertMemoryLeak(() -> {
            // This test reproduces a bug where rolling a large segment file sized over 2GB
            // resulted in int overflow and commit exception.

            // The test is a bit slow writing a column over 2Gb to WAL
            node1.setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 3000_000);
            node1.setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_SIZE, 3 * Numbers.SIZE_1GB);

            TableToken tableToken = createTable(new TableModel(configuration, testName.getMethodName(), PartitionBy.HOUR)
                    .col("desk", ColumnType.VARCHAR)
                    .timestamp("instanceName")
                    .wal()
            );

            long initialTimestamp = MicrosTimestampDriver.floor("2022-02-24T00:40:00.000Z");
            long tsIncrement = 1000_0000L;

            int varcharSize = 20 * Numbers.SIZE_1MB;
            long buffer = Unsafe.malloc(varcharSize, MemoryTag.NATIVE_DEFAULT);
            Vect.memset(buffer, varcharSize, (byte) 'a');
            DirectUtf8String longVarchar = new DirectUtf8String();
            longVarchar.of(buffer, buffer + varcharSize);

            try (WalWriter writer = engine.getWalWriter(tableToken)) {
                // Add rows so that total size of varchar column is > 2Gb
                int rowCount = (int) ((Numbers.SIZE_1GB * 2 + Numbers.SIZE_1MB * 20) / varcharSize);
                for (int i = 0; i < rowCount; i++) {
                    TableWriter.Row row = writer.newRow(initialTimestamp);
                    initialTimestamp += tsIncrement;
                    row.putVarchar(0, longVarchar);
                    row.append();
                }
                writer.commit();

                // Add few more rows and then add a column
                for (int i = 0; i < 1; i++) {
                    TableWriter.Row row = writer.newRow(initialTimestamp);
                    initialTimestamp += tsIncrement;
                    row.putVarchar(0, longVarchar);
                    row.append();
                }
                writer.addColumn("newColumn", ColumnType.DOUBLE, AllowAllSecurityContext.INSTANCE);
                writer.commit();
            } finally {
                Path.clearThreadLocals();
                Unsafe.free(buffer, varcharSize, MemoryTag.NATIVE_DEFAULT);
            }
        });

    }

    @Test
    public void testAddManyColumnsExistingSegments() throws Exception {
        assertMemoryLeak(() -> {
            Rnd rnd = TestUtils.generateRandom(LOG);
            int threadCount = 2 + rnd.nextInt(1);
            int columnAddLimit = 10 + rnd.nextInt(5);

            node1.setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 30);

            TableToken tableToken = createTable(new TableModel(configuration, testName.getMethodName(), PartitionBy.HOUR)
                    .col("cluster", ColumnType.SYMBOL)
                    .col("hostName", ColumnType.SYMBOL)
                    .col("desk", ColumnType.SYMBOL)
                    .timestamp("instanceName")
                    .wal()
            );

            ObjList<Thread> writerThreads = new ObjList<>();

            AtomicInteger error = new AtomicInteger();

            long initialTimestamp = MicrosTimestampDriver.floor("2022-02-24T00:40:00.000Z");
            long tsIncrement = rnd.nextLong(1000_0000L);
            for (int th = 0; th < threadCount; th++) {
                Rnd threadRnd = new Rnd(rnd.nextLong(), rnd.nextLong());

                writerThreads.add(new Thread(() -> {
                    try (WalWriter writer = engine.getWalWriter(tableToken)) {
                        int columnNum = 1;
                        long timestamp = initialTimestamp;

                        while (columnNum < columnAddLimit) {
                            int rowCount = 10 + threadRnd.nextInt(10);
                            boolean addColumn = threadRnd.nextInt(20) == 0;
                            if (addColumn) {
                                rowCount = 30 + threadRnd.nextInt(10);
                            }
                            int initialRows = addColumn ? rnd.nextInt(rowCount) : Integer.MAX_VALUE;

                            for (int r = 0; r < rowCount; r++) {
                                generateRow(writer, threadRnd, timestamp);
                                timestamp += tsIncrement;
                                if (r == initialRows) {
                                    while (true) {
                                        String columnName = rnd.nextBoolean() ? "d" : "D" + (columnNum++);
                                        try {
                                            int typeRnd = rnd.nextInt(3);
                                            int columnType = switch (typeRnd) {
                                                case 0, 1 -> ColumnType.DOUBLE;
                                                default -> ColumnType.STRING;
                                            };
                                            addColumn(writer, columnName, columnType);
                                            break;
                                        } catch (CairoException e) {
                                            int columnWriterIndex = writer.getMetadata().getColumnIndexQuiet(columnName);
                                            if (columnWriterIndex < 0) {
                                                // the column is still not there, something must be wrong
                                                throw e;
                                            }
                                            // all good, someone added the column concurrently
                                            columnNum++;
                                        }
                                    }
                                }
                            }
                            writer.commit();

                            if (rnd.nextInt(20) == 0) {
                                String columnName = rnd.nextBoolean() ? "d" : "D" + (1 + rnd.nextInt(columnNum));
                                try {
                                    AlterOperationBuilder removeColumnBuilder = new AlterOperationBuilder().ofDropColumn(0, writer.getTableToken(), 0);
                                    removeColumnBuilder.ofDropColumn(columnName);
                                    AlterOperation alterOp = removeColumnBuilder.build();
                                    alterOp.withSecurityContext(AllowAllSecurityContext.INSTANCE);
                                    writer.apply(alterOp, true);
                                } catch (CairoException ex) {
                                    if (ex.getMessage().contains("column does not exist")) {
                                        // all good, someone removed the column concurrently
                                        continue;
                                    }
                                    throw ex;
                                }
                            }
                        }
                    } catch (Throwable e) {
                        error.incrementAndGet();
                        throw e;
                    } finally {
                        Path.clearThreadLocals();
                    }
                }));
                writerThreads.getLast().start();
            }

            for (int i = 0; i < writerThreads.size(); i++) {
                writerThreads.getQuick(i).join();
            }

            Assert.assertEquals(0, error.get());
        });

    }

    @Test
    public void testAddingColumnClosesSegment() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableToken = createTable(testName.getMethodName());

            final String walName;
            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                walName = walWriter.getWalName();
                TableWriter.Row row = walWriter.newRow(0);
                row.putByte(0, (byte) 1);
                row.append();
                walWriter.commit();

                addColumn(walWriter, "c", ColumnType.INT);
                row = walWriter.newRow(0);
                row.putByte(0, (byte) 10);
                row.append();
                walWriter.commit();

                addColumn(walWriter, "d", ColumnType.SHORT);
                row = walWriter.newRow(0);
                row.putByte(0, (byte) 100);
                row.putShort(4, (short) 1000);
                row.append();
                walWriter.commit();
            }

            TableModel model = defaultModel(tableToken.getTableName());
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName, 0, 1)) {
                assertEquals(3, reader.getColumnCount());
                assertEquals(walName, reader.getWalName());
                assertEquals(tableToken.getTableName(), reader.getTableName());
                assertEquals(1, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                assertTrue(cursor.hasNext());
                assertEquals(1, record.getByte(0));
                assertNull(record.getStrA(1));
                assertEquals(0, record.getRowId());
                assertFalse(cursor.hasNext());

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                final WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(1, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertFalse(eventCursor.hasNext());
            }
            model.col("c", ColumnType.INT);
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName, 1, 1)) {
                assertEquals(4, reader.getColumnCount());
                assertEquals(walName, reader.getWalName());
                assertEquals(tableToken.getTableName(), reader.getTableName());
                assertEquals(1, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                assertTrue(cursor.hasNext());
                assertEquals(10, record.getByte(0));
                assertNull(record.getStrA(1));
                assertEquals(Integer.MIN_VALUE, record.getInt(3));
                assertEquals(0, record.getRowId());
                assertFalse(cursor.hasNext());

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                final WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(1, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertFalse(eventCursor.hasNext());
            }
            model.col("d", ColumnType.SHORT);
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName, 2, 1)) {
                assertEquals(5, reader.getColumnCount());
                assertEquals(walName, reader.getWalName());
                assertEquals(tableToken.getTableName(), reader.getTableName());
                assertEquals(1, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                assertTrue(cursor.hasNext());
                assertEquals(100, record.getByte(0));
                assertEquals(1000, record.getShort(4));
                assertNull(record.getStrA(1));
                assertEquals(Integer.MIN_VALUE, record.getInt(3));
                assertEquals(0, record.getRowId());
                assertFalse(cursor.hasNext());

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                final WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(1, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertFalse(eventCursor.hasNext());
            }
        });
    }

    @Test
    public void testWalReaderRebindSameSegmentGrowsMapping() throws Exception {
        // WalReader.of() reuses the column mmaps when rebinding to the SAME
        // (table, wal, segment) with only a larger rowCount - the live view drain
        // re-opens a segment once per base commit, so many opens share a segment.
        // Rebind one reader instance to segment 0 at rowCount 1, 2, 3: the reuse
        // path must remap each retained fixed- and var-size column in place at the
        // new size, so every row - including the ones newly in range - reads back
        // correctly, and nothing leaks (assertMemoryLeak).
        assertMemoryLeak(() -> {
            TableToken tableToken = createTable(testName.getMethodName());

            final String walName;
            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                walName = walWriter.getWalName();
                for (int i = 0; i < 3; i++) {
                    TableWriter.Row row = walWriter.newRow(i * 1000L);
                    row.putByte(0, (byte) ((i + 1) * 10));
                    row.putStr(1, "v" + i);
                    row.append();
                }
                walWriter.commit(); // one segment (segment 0), three rows
            }

            try (WalReader reader = new WalReader(engine.getConfiguration())) {
                for (int rowCount = 1; rowCount <= 3; rowCount++) {
                    // The 2nd and 3rd of() rebind to the same segment; only rowCount grows.
                    reader.of(tableToken, walName, 0, rowCount);
                    assertEquals(3, reader.getColumnCount());
                    assertEquals(rowCount, reader.size());

                    final RecordCursor cursor = reader.getDataCursor();
                    final Record record = cursor.getRecord();
                    for (int i = 0; i < rowCount; i++) {
                        assertTrue("row " + i + " missing at rowCount " + rowCount, cursor.hasNext());
                        assertEquals((i + 1) * 10, record.getByte(0));
                        TestUtils.assertEquals("v" + i, record.getStrA(1));
                        assertEquals(i * 1000L, record.getTimestamp(2));
                    }
                    assertFalse("unexpected extra row at rowCount " + rowCount, cursor.hasNext());
                }
            }
        });
    }

    @Test
    public void testAddingColumnOverlapping() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableToken = createTable(testName.getMethodName());

            final String walName1, walName2;
            try (WalWriter walWriter1 = engine.getWalWriter(tableToken)) {
                try (WalWriter walWriter2 = engine.getWalWriter(tableToken)) {
                    walName1 = walWriter1.getWalName();
                    walName2 = walWriter2.getWalName();
                    addColumn(walWriter1, "c", ColumnType.INT);
                    addColumn(walWriter2, "d", ColumnType.INT);
                }
            }

            TableModel model = defaultModel(tableToken.getTableName());
            model.col("c", ColumnType.INT);
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName1, 0, 0)) {
                assertEquals(4, reader.getColumnCount());
                assertEquals(walName1, reader.getWalName());
                assertEquals(tableToken.getTableName(), reader.getTableName());
                assertEquals(0, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                assertFalse(cursor.hasNext());

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertFalse(eventCursor.hasNext());
            }

            model.col("d", ColumnType.INT);
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName2, 0, 0)) {
                assertEquals(5, reader.getColumnCount());
                assertEquals(walName2, reader.getWalName());
                assertEquals(tableToken.getTableName(), reader.getTableName());
                assertEquals(0, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                assertFalse(cursor.hasNext());

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertFalse(eventCursor.hasNext());
            }
        });
    }

    @Test
    public void testAddingColumnOverlappingAndAddRow() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = testName.getMethodName();
            TableToken tableToken = createTable(testName.getMethodName());

            final String walName1, walName2;
            try (WalWriter walWriter1 = engine.getWalWriter(tableToken)) {
                try (WalWriter walWriter2 = engine.getWalWriter(tableToken)) {
                    walName1 = walWriter1.getWalName();
                    walName2 = walWriter2.getWalName();
                    addColumn(walWriter1, "c", ColumnType.INT);
                    addColumn(walWriter2, "d", ColumnType.INT);

                    TableWriter.Row row = walWriter1.newRow();
                    row.putByte(0, (byte) 1);
                    row.append();
                    walWriter1.commit();
                }
            }

            TableModel model = defaultModel(tableName);
            model.col("c", ColumnType.INT);
            model.col("d", ColumnType.INT);
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName1, 0, 1)) {
                assertEquals(5, reader.getColumnCount());
                assertEquals(walName1, reader.getWalName());
                assertEquals(tableName, reader.getTableName());
                assertEquals(1, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                assertTrue(cursor.hasNext());
                assertEquals(1, record.getByte(0));
                assertNull(record.getStrA(1));
                assertEquals(0, record.getRowId());
                assertFalse(cursor.hasNext());

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                final WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(1, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertFalse(eventCursor.hasNext());
            }
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName2, 0, 0)) {
                assertEquals(5, reader.getColumnCount());
                assertEquals(walName2, reader.getWalName());
                assertEquals(tableName, reader.getTableName());
                assertEquals(0, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                assertFalse(cursor.hasNext());

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertFalse(eventCursor.hasNext());
            }
        });
    }

    @Test
    public void testAddingDuplicateColumn() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = testName.getMethodName();
            TableToken tableToken = createTable(testName.getMethodName());

            final String walName;
            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                walName = walWriter.getWalName();
                TableWriter.Row row = walWriter.newRow(0);
                row.putByte(0, (byte) 1);
                row.append();
                walWriter.commit();

                addColumn(walWriter, "c", ColumnType.INT);
                row = walWriter.newRow(0);
                row.putByte(0, (byte) 10);
                row.append();
                walWriter.commit();

                try {
                    addColumn(walWriter, "c", ColumnType.SHORT);
                    assertExceptionNoLeakCheck("Should not be able to add duplicate column");
                } catch (CairoException e) {
                    assertEquals("[-100] duplicate column [name=c]", e.getMessage());
                }

                row = walWriter.newRow(0);
                row.putByte(0, (byte) 100);
                row.append();
                walWriter.commit();
            }

            TableModel model = defaultModel(tableName);
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName, 0, 1)) {
                assertEquals(3, reader.getColumnCount());
                assertEquals(walName, reader.getWalName());
                assertEquals(tableName, reader.getTableName());
                assertEquals(1, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                assertTrue(cursor.hasNext());
                assertEquals(1, record.getByte(0));
                assertNull(record.getStrA(1));
                assertEquals(0, record.getRowId());
                assertFalse(cursor.hasNext());

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                final WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(1, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertFalse(eventCursor.hasNext());
            }
            model.col("c", ColumnType.INT);
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName, 1, 2)) {
                assertEquals(4, reader.getColumnCount());
                assertEquals(walName, reader.getWalName());
                assertEquals(tableName, reader.getTableName());
                assertEquals(2, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                assertTrue(cursor.hasNext());
                assertEquals(10, record.getByte(0));
                assertNull(record.getStrA(1));
                assertEquals(Integer.MIN_VALUE, record.getInt(3));
                assertEquals(0, record.getRowId());
                assertTrue(cursor.hasNext());
                assertEquals(100, record.getByte(0));
                assertNull(record.getStrA(1));
                assertEquals(Integer.MIN_VALUE, record.getInt(3));
                assertEquals(1, record.getRowId());
                assertFalse(cursor.hasNext());

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(1, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertTrue(eventCursor.hasNext());
                assertEquals(1, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                dataInfo = eventCursor.getDataInfo();
                assertEquals(1, dataInfo.getStartRowID());
                assertEquals(2, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertFalse(eventCursor.hasNext());
            }

            try {
                engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName, 2, 1);
                assertExceptionNoLeakCheck("Segment 2 should not exist");
            } catch (CairoException e) {
                assertTrue(e.getMessage().endsWith("could not open, file does not exist: " + engine.getConfiguration().getDbRoot() +
                        File.separatorChar + tableName + TableUtils.SYSTEM_TABLE_NAME_SUFFIX + "1" +
                        File.separatorChar + walName +
                        File.separatorChar + "2" +
                        File.separatorChar + TableUtils.META_FILE_NAME + "]"));
            }
        });
    }

    @Test
    public void testAddingSymbolColumn() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = "testTableAddSymbolCol";
            TableToken tableToken = createTable(tableName);

            final String walName;
            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                walName = walWriter.getWalName();
                TableWriter.Row row = walWriter.newRow(0);
                row.putByte(0, (byte) 125);
                row.append();
                walWriter.commit();
                addColumn(walWriter, "c", ColumnType.SYMBOL);
            }

            TableModel model = defaultModel(tableName);
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName, 0, 1)) {
                assertEquals(3, reader.getColumnCount());
                assertEquals(walName, reader.getWalName());
                assertEquals(tableName, reader.getTableName());
                assertEquals(1, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                assertTrue(cursor.hasNext());
                assertEquals(125, record.getByte(0));
                assertNull(record.getStrA(1));
                assertEquals(0, record.getRowId());
                assertFalse(cursor.hasNext());

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                final WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(1, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertFalse(eventCursor.hasNext());
            }
        });
    }

    @Test
    public void testWalWriterWritesSymbolsInFullWhenColumnVersionIsBehindTxn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE cv_behind (ts TIMESTAMP, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO cv_behind VALUES (0, 'a')");
            execute("ALTER TABLE cv_behind ADD COLUMN y LONG");
            drainWalQueue();
            final TableToken token = engine.verifyTableName("cv_behind");
            engine.releaseInactive();
            try (Path path = new Path(); MemoryCMARW mem = Vm.getCMARWInstance()) {
                path.of(configuration.getDbRoot()).concat(token).concat(TableUtils.COLUMN_VERSION_FILE_NAME).$();
                mem.smallFile(configuration.getFilesFacade(), path.$(), MemoryTag.MMAP_DEFAULT);
                final long version = mem.getLong(ColumnVersionReader.OFFSET_VERSION_64);
                Assert.assertTrue(version > 0);
                // _txn still names `version`; a stable _cv one behind it is a state no writer can repair. The
                // symbol-map bootstrap must neither loop on it nor fail every later INSERT.
                mem.putLong(ColumnVersionReader.OFFSET_VERSION_64, version - 1);
                mem.close();
                try {
                    // Freeze the clock: the diagnosis must not depend on a deadline arriving. The tick guard
                    // turns a regression into a bounded failure instead of a hung test.
                    final AtomicInteger ticks = new AtomicInteger();
                    testMicrosClock = () -> {
                        if (ticks.incrementAndGet() > 100_000) {
                            throw new AssertionError("WalWriter spun on a _cv that is behind _txn");
                        }
                        return 1_000_000L;
                    };
                    try (WalWriter walWriter = engine.getWalWriter(token)) {
                        // The table's symbol keys are out of reach, so the writer does not reuse them: it writes
                        // every symbol value into the segment, and WAL apply maps them.
                        Assert.assertEquals(0, walWriter.getSymbolCountWatermark(1));
                        final TableWriter.Row row = walWriter.newRow(1);
                        row.putSym(1, "a");
                        row.append();
                        walWriter.commit();
                    }
                } finally {
                    testMicrosClock = defaultMicrosecondClock;
                    mem.smallFile(configuration.getFilesFacade(), path.$(), MemoryTag.MMAP_DEFAULT);
                    mem.putLong(ColumnVersionReader.OFFSET_VERSION_64, version);
                }
            }
            drainWalQueue();
            assertQuery("select s, count() from cv_behind").expectSize().returns("s\tcount\na\t2\n");
        });
    }

    @Test
    public void testAlterAddChangeLag() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableToken = createTable(testName.getMethodName());
            execute("alter table " + tableToken.getTableName() + " SET PARAM o3MaxLag = 20s");
            execute("alter table " + tableToken.getTableName() + " add i2 int");
            execute("insert into " + tableToken.getTableName() + "(ts, i2) values ('2022-02-24', 2)");

            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
            assertQuery(tableToken.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            a\tb\tts\ti2
                            0\t\t2022-02-24T00:00:00.000000Z\t2
                            """);
        });
    }

    @Test
    public void testAlterAddChangeMaxUncommitted() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableToken = createTable(testName.getMethodName());
            execute("alter table " + tableToken.getTableName() + " set PARAM maxUncommittedRows = 20000");
            execute("alter table " + tableToken.getTableName() + " add i2 int");
            execute("insert into " + tableToken.getTableName() + "(ts, i2) values ('2022-02-24', 2)");

            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
            assertQuery(tableToken.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            a\tb\tts\ti2
                            0\t\t2022-02-24T00:00:00.000000Z\t2
                            """);
        });
    }

    @Test
    public void testAlterAddDropIndex() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableToken = createTable(testName.getMethodName());
            execute("alter table " + tableToken.getTableName() + " add sym2 symbol");
            execute("alter table " + tableToken.getTableName() + " alter column sym2 add index");
            execute("alter table " + tableToken.getTableName() + " alter column sym2 drop index");
            execute("alter table " + tableToken.getTableName() + " add i2 int");

            drainWalQueue();

            execute("insert into " + tableToken.getTableName() + "(ts, i2) values ('2022-02-24', 2)");

            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
            assertQuery(tableToken.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            a\tb\tts\tsym2\ti2
                            0\t\t2022-02-24T00:00:00.000000Z\t\t2
                            """);
        });
    }

    @Test
    public void testAlterTableAllowedWhenDataTransactionPending() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableToken = createTable(testName.getMethodName());

            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                TableWriter.Row row = walWriter.newRow(0);
                row.putByte(0, (byte) 1);
                row.append();
                // no commit intentional
                addColumn(walWriter, "c", ColumnType.INT);
                walWriter.commit();
            }

            drainWalQueue();


            assertQuery(tableToken.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            a\tb\tts\tc
                            1\t\t1970-01-01T00:00:00.000000Z\tnull
                            """);
        });
    }

    @Test
    public void testAlterWithParallelTableRename() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table alter_rename0 (i int, s symbol, ts timestamp) timestamp(ts) partition by DAY WAL");
            execute("create table alter_rename1 (i int, s symbol, ts timestamp) timestamp(ts) partition by DAY WAL");
            TableToken token0 = engine.verifyTableName("alter_rename0");
            TableToken token1 = engine.verifyTableName("alter_rename1");

            AtomicBoolean stop = new AtomicBoolean(false);
            CountDownLatch countDownLatch = new CountDownLatch(2);
            AtomicInteger errors = new AtomicInteger();

            Thread alterThread = new Thread(() -> {
                try {
                    countDownLatch.countDown();
                    for (int i = 0; i < 100; i++) {
                        try {
                            execute("alter table alter_rename0 alter column s symbol capacity 1024");
                        } catch (SqlException e) {
                            if (!e.isTableDoesNotExist() || stop.get()) {
                                throw e;
                            }
                            i--;
                        } catch (CairoException e) {
                            if (!e.isTableDoesNotExist() || stop.get()) {
                                throw e;
                            }
                            i--;
                        }
                        drainWalQueue();
                    }
                } catch (Throwable e) {
                    errors.incrementAndGet();
                    throw new RuntimeException(e);
                } finally {
                    Path.clearThreadLocals();
                    stop.set(true);
                }
            });
            alterThread.start();

            Thread renameThread = new Thread(() -> {
                try (SqlExecutionContextImpl sqlExecutionContext = new SqlExecutionContextImpl(engine, 1)
                        .with(AllowAllSecurityContext.INSTANCE);
                     SqlCompiler compiler = engine.getSqlCompiler()) {
                    countDownLatch.countDown();
                    while (!stop.get()) {
                        execute(compiler, "rename table alter_rename0 to alter_rename_tmp", sqlExecutionContext);
                        execute(compiler, "rename table alter_rename1 to alter_rename0", sqlExecutionContext);
                        execute(compiler, "rename table alter_rename_tmp to alter_rename1", sqlExecutionContext);
                    }
                } catch (Throwable th) {
                    errors.incrementAndGet();
                    throw new RuntimeException(th);
                } finally {
                    Path.clearThreadLocals();
                    stop.set(true);
                }
            });
            renameThread.start();


            alterThread.join();
            renameThread.join();

            Assert.assertEquals(0, errors.get());
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token0));
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token1));

        });
    }

    @Test
    public void testApplyMakesProgressWithZeroTimeQuota() throws Exception {
        // With the apply time quota set to zero, every WAL apply pass enters with a
        // deadline at "now": the lookahead's do-while exits after a single small batch,
        // and the apply loop's main while-condition fails after the firstRun txn. Despite
        // both budgets being immediately exhausted, the firstRun guard plus repeated
        // job invocations must still drain the entire backlog correctly.
        node1.setProperty(PropertyKey.CAIRO_WAL_APPLY_TABLE_TIME_QUOTA, 0);
        node1.setProperty(PropertyKey.CAIRO_WAL_APPLY_LOOK_AHEAD_TXN_COUNT, 1);
        // The adaptive block sizes the lookahead to its rows; 1 byte keeps it at one row
        node1.setProperty(PropertyKey.CAIRO_WAL_APPLY_BLOCK_SIZE, 1);

        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("CREATE TABLE " + tableName + " (val INT, ts TIMESTAMP)" +
                    " TIMESTAMP(ts) PARTITION BY DAY WAL");
            for (int i = 0; i < 20; i++) {
                execute("INSERT INTO " + tableName + " VALUES (" + i +
                        ", '2024-01-01T00:00:" + String.format("%02d", i) + ".000000Z')");
            }
            drainWalQueue();
            assertQuery("SELECT count(*) FROM " + tableName)
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n20\n");
        });
    }

    @Test
    public void testApplyManySmallCommits2Writers() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table sm (id int, ts timestamp, y long, s string, v varchar, m symbol) timestamp(ts) partition by DAY WAL");
            TableToken tableToken = engine.verifyTableName("sm");
            long startTs = MicrosTimestampDriver.floor("2022-02-24");
            long tsIncrement = Micros.MINUTE_MICROS;

            long ts = startTs;
            int totalRows = 2000;
            int iterations = 20;
            int symbolCount = 75;

            Utf8StringSink sink = new Utf8StringSink();
            StringSink stringSink = new StringSink();
            for (int c = 0; c < iterations; c++) {
                try (WalWriter walWriter1 = engine.getWalWriter(tableToken)) {
                    try (WalWriter walWriter2 = engine.getWalWriter(tableToken)) {

                        int n = totalRows * (c + 1);
                        for (int i = c * totalRows; i < n; i += 2) {
                            TableWriter.Row row = walWriter1.newRow(ts);
                            row.putInt(0, i);
                            row.putLong(2, i + 1);
                            stringSink.clear();
                            stringSink.put(i);
                            row.putStr(3, stringSink);
                            sink.clear();
                            sink.put(i);
                            row.putVarchar(4, sink);
                            stringSink.clear();
                            stringSink.put(i % symbolCount);
                            row.putSym(5, stringSink);
                            row.append();
                            walWriter1.commit();

                            TableWriter.Row row2 = walWriter2.newRow(ts);
                            row2.putInt(0, i + 1);
                            row2.putLong(2, i + 2);
                            stringSink.clear();
                            stringSink.put(i + 1);
                            row2.putStr(3, stringSink);
                            sink.clear();
                            sink.put(i + 1);
                            row2.putVarchar(4, sink);
                            stringSink.clear();
                            stringSink.put((i + 1) % symbolCount);
                            row2.putSym(5, stringSink);
                            row2.append();
                            walWriter2.commit();

                            ts += tsIncrement;
                        }
                    }

                    drainWalQueue();
                    Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
                    assertQuery("select count(*), min(ts), max(ts) from sm")
                            .noLeakCheck()
                            .expectSize()
                            .noRandomAccess()
                            .returns("count\tmin\tmax\n" +
                                    (c + 1) * totalRows + "\t2022-02-24T00:00:00.000000Z\t" + Micros.toUSecString(ts - tsIncrement) + "\n");
                    assertSqlCursors("sm", "select * from sm order by id");
                    assertQuery("select * from sm WHERE id <> cast(s as int)")
                            .noLeakCheck()
                            .timestamp("ts")
                            .returns("id\tts\ty\ts\tv\tm\n");
                    assertQuery("select * from sm WHERE id <> cast(v as int)")
                            .noLeakCheck()
                            .timestamp("ts")
                            .returns("id\tts\ty\ts\tv\tm\n");
                    assertQuery("select * from sm WHERE id % " + symbolCount + " <> cast(m as int)")
                            .noLeakCheck()
                            .timestamp("ts")
                            .returns("id\tts\ty\ts\tv\tm\n");
                }
            }
        });
    }

    @Test
    public void testBitmapIndexExtendOnNonLastPartitionWal() throws Exception {
        // End-to-end WAL test: inserts batches of rows with unique symbols into
        // a non-last partition, verifying the bitmap index .k file extends in
        // page-sized chunks rather than per-putLong.
        // Scaled down from the customer scenario (19 × 1M) to run in seconds.
        int batchSize = 10_000;
        int batches = 5;

        AtomicInteger allocateCount = new AtomicInteger();
        LongList allocateSizes = new LongList();
        ConcurrentHashMap<Long, Boolean> indexKeyFds = new ConcurrentHashMap<>();
        AtomicBoolean tracking = new AtomicBoolean();

        FilesFacade testFf = new TestFilesFacadeImpl() {
            @Override
            public boolean allocate(long fd, long size) {
                if (tracking.get() && indexKeyFds.containsKey(fd)) {
                    allocateCount.incrementAndGet();
                    synchronized (allocateSizes) {
                        allocateSizes.add(size);
                    }
                }
                return super.allocate(fd, size);
            }

            @Override
            public boolean close(long fd) {
                indexKeyFds.remove(fd);
                return super.close(fd);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                long fd = super.openRW(name, opts);
                if (fd > 0 && Utf8s.containsAscii(name, "2022-01-01") && Utf8s.endsWithAscii(name, ".k")) {
                    indexKeyFds.put(fd, Boolean.TRUE);
                }
                return fd;
            }
        };

        assertMemoryLeak(testFf, () -> {
            String tableName = testName.getMethodName();
            execute("CREATE TABLE " + tableName + " (" +
                    "sym SYMBOL NOCACHE INDEX CAPACITY 4," +
                    "val INT," +
                    "ts TIMESTAMP" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL");

            // Seed: insert initial batch into day1 + 1 row for day2
            execute("INSERT INTO " + tableName +
                    " SELECT 'sym_' || x, x::INT, '2022-01-01T00:00:00.000000Z'" +
                    " FROM long_sequence(" + batchSize + ")");
            execute("INSERT INTO " + tableName +
                    " VALUES ('sym_day2', 0, '2022-01-02T00:00:00.000000Z')");
            drainWalQueue();

            // Insert batches into the non-last partition (day1).
            // Each batch goes through O3 OPEN_MID_PARTITION_FOR_APPEND.
            int totalAllocates = 0;
            for (int batch = 1; batch < batches; batch++) {
                long offset = (long) batch * batchSize;

                allocateCount.set(0);
                synchronized (allocateSizes) {
                    allocateSizes.clear();
                }
                tracking.set(true);

                execute("INSERT INTO " + tableName +
                        " SELECT 'sym_' || (x + " + offset + "), (x + " + offset + ")::INT," +
                        " '2022-01-01T00:00:00.000000Z'" +
                        " FROM long_sequence(" + batchSize + ")");
                drainWalQueue();

                tracking.set(false);

                int count = allocateCount.get();
                totalAllocates += count;
                long firstSize = 0;
                long lastSize = 0;
                synchronized (allocateSizes) {
                    if (allocateSizes.size() > 0) {
                        firstSize = allocateSizes.get(0);
                        lastSize = allocateSizes.get(allocateSizes.size() - 1);
                    }
                }
                LOG.info()
                        .$("batch ").$(batch)
                        .$(": allocate() calls=").$(count)
                        .$(", firstSize=").$(firstSize)
                        .$(", lastSize=").$(lastSize)
                        .I$();
            }

            // Verify total row count
            long expectedRows = (long) batches * batchSize + 1;
            assertQuery("SELECT count() FROM " + tableName)
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n" + expectedRows + "\n");

            // With the fix, each batch should need very few allocate calls
            // (page-sized extends). Without the fix, each batch would produce
            // ~40K allocate calls (one per putLong on new key entries).
            LOG.info()
                    .$("total allocate() calls across all batches: ").$(totalAllocates)
                    .I$();
            assertTrue(
                    "expected fewer than 100 total allocate() calls but got " + totalAllocates,
                    totalAllocates < 100
            );
        });
    }

    @Test
    public void testBitmapIndexMaxRowIsInclusiveAfterWalO3AppendToNonLastPartition() throws Exception {
        // Classic (non-composite) O3 rewrite: physical row space equals logical row space, so the
        // index's max row is the live row count minus one.
        testBitmapIndexMaxRowIsInclusiveAfterWalO3AppendToNonLastPartition0(false, 19);
    }

    @Test
    public void testBitmapIndexMaxRowIsInclusiveAfterWalO3AppendToNonLastPartitionMergeAppend() throws Exception {
        // Merge-append relocates the merged piece to the files' physical tail (10 old + 20 merged
        // rows land at physical offset 10), so the index's max row is the physical tail, not the
        // live row count. The backdated batch ties the existing piece's tsHi exactly, and that tie
        // needs to actually be claimed by a MERGE rather than spared into a plain in-place APPEND
        // (O3CompositeMergeStrategy.computeActions spares a tail-piece tie whenever the commit
        // cannot need a dedup comparison) - DEDUP UPSERT KEYS forces the comparison so the tie is
        // claimed, without changing which rows are live since (ts, val) is unique per row.
        testBitmapIndexMaxRowIsInclusiveAfterWalO3AppendToNonLastPartition0(true, 29);
    }

    private void testBitmapIndexMaxRowIsInclusiveAfterWalO3AppendToNonLastPartition0(
            boolean mergeAppendEnabled, long expectedMaxRow
    ) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, mergeAppendEnabled);
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("CREATE TABLE " + tableName + " (" +
                    "sym SYMBOL NOCACHE INDEX CAPACITY 4," +
                    "val INT," +
                    "ts TIMESTAMP" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, val)");

            execute("INSERT INTO " + tableName +
                    " SELECT 'sym_' || x, x::INT, '2022-01-01T00:00:00.000000Z'" +
                    " FROM long_sequence(10)");
            execute("INSERT INTO " + tableName +
                    " VALUES ('sym_day2', 0, '2022-01-02T00:00:00.000000Z')");
            drainWalQueue();

            execute("INSERT INTO " + tableName +
                    " SELECT 'sym_' || (x + 10), (x + 10)::INT, '2022-01-01T00:00:00.000000Z'" +
                    " FROM long_sequence(10)");
            drainWalQueue();

            assertQuery("SELECT count() FROM " + tableName)
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n21\n");
            assertBitmapIndexMaxValue(tableName, expectedMaxRow);
        });
    }

    /**
     * A cancel that cannot rewind its columns distresses the writer; the table takes rows through a fresh one.
     */
    @Test
    public void testCancelColumnarWriteFailureDistressesWriter() throws Exception {
        final long pageSize = 16_384;
        setProperty(PropertyKey.CAIRO_WAL_WRITER_DATA_APPEND_PAGE_SIZE, pageSize);
        final AtomicBoolean isMmapFailing = new AtomicBoolean();
        final AtomicInteger failedMmaps = new AtomicInteger();
        ff = new TestFilesFacadeImpl() {
            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (isMmapFailing.compareAndSet(true, false)) {
                    failedMmaps.incrementAndGet();
                    return FilesFacade.MAP_FAILED;
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }
        };
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("t");
            final WalWriter w = engine.getWalWriter(token);
            try {
                final ColumnarRowAppender appender = w.getColumnarRowAppender();
                final int rowCount = rowsCrossingAppendPages(pageSize);
                appender.beginColumnarWrite(rowCount);
                // The designated timestamp column crosses onto later pages: the cancel
                // maps its first page again.
                w.putServerAssignedTimestampColumnar(rowCount, 1_000_000L);
                isMmapFailing.set(true);
                try {
                    appender.cancelColumnarWrite();
                    Assert.fail("the cancel must fail");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "could not mmap");
                }
                Assert.assertEquals("test setup: the cancel must map a page", 1, failedMmaps.get());
                Assert.assertTrue(w.isDistressed());
                Assert.assertTrue(w.isInColumnarWrite());
            } finally {
                w.close();
            }
            Assert.assertFalse("the pool must expel the distressed writer", w.isOpen());
            try (WalWriter w2 = engine.getWalWriter(token)) {
                Assert.assertNotSame(w, w2);
                TableWriter.Row row = w2.newRow(2_000_000L);
                row.putInt(1, 7);
                row.append();
                w2.commit();
            }
            drainWalQueue();
            assertQuery("SELECT ts, val FROM t").expectSize().timestamp("ts").returns("""
                    ts\tval
                    1970-01-01T00:00:02.000000Z\t7
                    """);
        });
    }

    @Test
    public void testCancelRowDoesNotStartsNewSegment() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = testName.getMethodName();
            TableToken tableToken = createTable(testName.getMethodName());

            final String walName;
            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                walName = walWriter.getWalName();
                assertEquals(0, walWriter.getSegmentRowCount());
                TableWriter.Row row = walWriter.newRow(0);
                row.putByte(0, (byte) 1);
                row.append();
                assertEquals(1, walWriter.getSegmentRowCount());
                row = walWriter.newRow(0);
                row.putByte(0, (byte) 11);
                row.append();
                assertEquals(2, walWriter.getSegmentRowCount());
                row = walWriter.newRow(0);

                row.putByte(0, (byte) 111);
                assertEquals(2, walWriter.getSegmentRowCount());
                row.cancel();

                assertEquals(2, walWriter.getSegmentRowCount());
                row = walWriter.newRow(0);
                row.putByte(0, (byte) 112);
                row.append();
                assertEquals(3, walWriter.getSegmentRowCount());
                walWriter.commit();
            }

            TableModel model = defaultModel(tableName);
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName, 0, 3)) {
                assertEquals(3, reader.getColumnCount());
                assertEquals(walName, reader.getWalName());
                assertEquals(tableName, reader.getTableName());
                assertEquals(3, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                assertTrue(cursor.hasNext());
                assertEquals(1, record.getByte(0));
                assertNull(record.getStrA(1));
                assertEquals(0, record.getRowId());

                assertTrue(cursor.hasNext());
                assertEquals(11, record.getByte(0));
                assertNull(record.getStrA(1));
                assertEquals(1, record.getRowId());

                assertTrue(cursor.hasNext());
                assertEquals(112, record.getByte(0));
                assertNull(record.getStrA(1));
                assertEquals(2, record.getRowId());

                assertFalse(cursor.hasNext());
                assertColumnMetadata(model, reader);
            }

            try (Path path = new Path().of(configuration.getDbRoot())) {
                assertWalFileExist(path, tableToken, walName, 0, "_meta");
                assertWalFileExist(path, tableToken, walName, 0, "_event");
                assertWalFileExist(path, tableToken, walName, 0, "a.d");
                assertWalFileExist(path, tableToken, walName, 0, "b.d");
                assertWalFileExist(path, tableToken, walName, 0, "b.i");
            }
        });
    }

    @Test
    public void testCommit() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = testName.getMethodName();
            TableToken tableToken = createTable(testName.getMethodName());

            final String walName;
            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                walName = walWriter.getWalName();
                for (int i = 0; i < 18; i++) {
                    TableWriter.Row row = walWriter.newRow(0);
                    row.putByte(0, (byte) i);
                    row.append();
                }
                walWriter.commit();
                for (int i = 0; i < 6; i++) {
                    TableWriter.Row row = walWriter.newRow(0);
                    row.putByte(0, (byte) i);
                    row.append();
                }
                walWriter.commit();
                walWriter.commit(); //should not create new txn, this is noop
                walWriter.commit(); //should not create new txn, this is noop
                for (int i = 0; i < 20; i++) {
                    TableWriter.Row row = walWriter.newRow(0);
                    row.putByte(0, (byte) i);
                    row.append();
                }
                walWriter.commit();
                walWriter.rollSegment();
                for (int i = 0; i < 7; i++) {
                    TableWriter.Row row = walWriter.newRow(0);
                    row.putByte(0, (byte) i);
                    row.append();
                }

                walWriter.commit();
            }

            TableModel model = defaultModel(tableName);
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName, 0, 44)) {
                assertEquals(3, reader.getColumnCount());
                assertEquals(walName, reader.getWalName());
                assertEquals(tableName, reader.getTableName());
                assertEquals(44, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                int i = 0;
                while (cursor.hasNext()) {
                    assertEquals(i > 23 ? i - 24 : (i > 17 ? i - 18 : i), record.getByte(0));
                    assertNull(record.getStrA(1));
                    assertEquals(i, record.getRowId());
                    i++;
                }
                assertEquals(44, i);

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(18, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertTrue(eventCursor.hasNext());
                assertEquals(1, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                dataInfo = eventCursor.getDataInfo();
                assertEquals(18, dataInfo.getStartRowID());
                assertEquals(24, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertTrue(eventCursor.hasNext());
                assertEquals(2, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                dataInfo = eventCursor.getDataInfo();
                assertEquals(24, dataInfo.getStartRowID());
                assertEquals(44, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertFalse(eventCursor.hasNext());
            }
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName, 1, 7)) {
                assertEquals(3, reader.getColumnCount());
                assertEquals(walName, reader.getWalName());
                assertEquals(tableName, reader.getTableName());
                assertEquals(7, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                int i = 0;
                while (cursor.hasNext()) {
                    assertEquals(i, record.getByte(0));
                    assertNull(record.getStrA(1));
                    assertEquals(i, record.getRowId());
                    i++;
                }
                assertEquals(7, i);

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                final WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(7, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertFalse(eventCursor.hasNext());
            }
        });
    }

    @Test
    public void testConcurrentAddRemoveColumnDifferentColNamePerThread() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = testName.getMethodName();
            TableToken tableToken = createTable(testName.getMethodName());

            final int numOfRows = 11;
            final int numOfThreads = 10;
            final CountDownLatch alterFinished = new CountDownLatch(numOfThreads);
            final SOCountDownLatch writeFinished = new SOCountDownLatch(numOfThreads);
            final AtomicInteger columnNumber = new AtomicInteger();

            // map<walId, Error|Exception>
            final ConcurrentMap<Integer, Throwable> errors = new ConcurrentHashMap<>(numOfThreads);
            // map<walId, numOfThreadsUsedThisWalWriter>
            final ConcurrentMap<Integer, AtomicInteger> counters = new ConcurrentHashMap<>(numOfThreads);
            for (int i = 0; i < numOfThreads; i++) {
                new Thread(() -> {
                    final String colName = "col" + columnNumber.incrementAndGet();
                    TableWriter.Row row;
                    int walId = -1;
                    boolean countedDown = false;
                    try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                        walId = walWriter.getWalId();
                        final AtomicInteger counter = counters.computeIfAbsent(walId, _ -> new AtomicInteger());
                        counter.incrementAndGet();

                        addColumn(walWriter, colName, ColumnType.LONG);
                        removeColumn(walWriter, colName);
                        addColumn(walWriter, colName, ColumnType.STRING);
                        removeColumn(walWriter, colName);
                        addColumn(walWriter, colName, ColumnType.BYTE);
                        removeColumn(walWriter, colName);

                        alterFinished.countDown();
                        countedDown = true;

                        alterFinished.await();
                        for (int n = 0; n < numOfRows; n++) {
                            row = walWriter.newRow(0);
                            row.putByte(0, (byte) 1);
                            row.putStr(1, "test" + n);
                            row.append();
                        }
                        walWriter.commit();
                        walWriter.rollSegment();
                    } catch (Throwable th) {
                        errors.put(walId, th);
                    } finally {
                        Path.clearThreadLocals();
                        if (!countedDown) {
                            alterFinished.countDown();
                        }
                        writeFinished.countDown();
                    }
                }).start();
            }
            writeFinished.await();

            if (!errors.isEmpty()) {
                for (Throwable th : errors.values()) {
                    th.printStackTrace(System.out);
                }
                Assert.fail("Write failed");
            }

            final LongHashSet txnSet = new LongHashSet(numOfThreads);
            final IntList symbolCounts = new IntList();
            symbolCounts.add(numOfRows);
            TableModel model = defaultModel(tableName);
            for (Map.Entry<Integer, AtomicInteger> counterEntry : counters.entrySet()) {
                final int walId = counterEntry.getKey();
                final int count = counterEntry.getValue().get();
                final String walName = WAL_NAME_BASE + walId;

                for (int i = 0; i < count; i++) {
                    try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName, 2 * i, numOfRows)) {
                        assertEquals(3, reader.getRealColumnCount());
                        assertEquals(walName, reader.getWalName());
                        assertEquals(tableName, reader.getTableName());
                        assertEquals(numOfRows, reader.size());

                        final RecordCursor cursor = reader.getDataCursor();
                        final Record record = cursor.getRecord();
                        int n = 0;
                        while (cursor.hasNext()) {
                            assertEquals(1, record.getByte(0));
                            TestUtils.assertEquals("test" + n, record.getStrA(1));
                            assertEquals(n, record.getRowId());
                            n++;
                        }
                        assertEquals(numOfRows, n);

                        assertColumnMetadata(model, reader);

                        final WalEventCursor eventCursor = reader.getWalEventCursor();
                        assertTrue(eventCursor.hasNext());
                        assertEquals(WalTxnType.DATA, eventCursor.getType());
                        txnSet.add(Numbers.encodeLowHighInts(walId * 10 + i, (int) eventCursor.getTxn()));

                        final WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                        assertEquals(0, dataInfo.getStartRowID());
                        assertEquals(numOfRows, dataInfo.getEndRowID());
                        assertEquals(0, dataInfo.getMinTimestamp());
                        assertEquals(0, dataInfo.getMaxTimestamp());
                        assertFalse(dataInfo.isOutOfOrder());

                        assertNull(dataInfo.nextSymbolMapDiff());

                        assertFalse(eventCursor.hasNext());
                    }

                    try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName, 2 * i + 1, 0)) {
                        assertEquals(3, reader.getRealColumnCount());
                        assertEquals(walName, reader.getWalName());
                        assertEquals(tableName, reader.getTableName());
                        assertEquals(0, reader.size());

                        final RecordCursor cursor = reader.getDataCursor();
                        assertFalse(cursor.hasNext());

                        assertColumnMetadata(model, reader);

                        final WalEventCursor eventCursor = reader.getWalEventCursor();
                        assertFalse(eventCursor.hasNext());
                    }

                    try (Path path = new Path().of(configuration.getDbRoot())) {
                        assertWalFileExist(path, tableToken, walName, 0, "_meta");
                        assertWalFileExist(path, tableToken, walName, 0, "_event");
                        assertWalFileExist(path, tableToken, walName, 0, "a.d");
                        assertWalFileExist(path, tableToken, walName, 0, "b.d");
                        assertWalFileExist(path, tableToken, walName, 1, "_meta");
                        assertWalFileExist(path, tableToken, walName, 1, "_event");
                        assertWalFileExist(path, tableToken, walName, 1, "a.d");
                        assertWalFileExist(path, tableToken, walName, 1, "b.d");
                    }
                }
            }

            assertEquals(numOfThreads, txnSet.size());
        });
    }

    @Test
    public void testConcurrentInsert() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = "testTable";
            TableToken tableToken;
            TableModel model = new TableModel(configuration, tableName, PartitionBy.HOUR)
                    .col("a", ColumnType.INT)
                    .col("b", ColumnType.SYMBOL)
                    .timestamp("ts")
                    .wal();
            tableToken = createTable(model);

            final int numOfRows = 4000;
            final int maxRowCount = 500;
            node1.setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, maxRowCount);
            assertEquals(maxRowCount, configuration.getWalSegmentRolloverRowCount());
            final int numOfSegments = numOfRows / maxRowCount;
            final int numOfThreads = 10;
            final int numOfTxn = numOfThreads * numOfSegments;
            final SOCountDownLatch writeFinished = new SOCountDownLatch(numOfThreads);

            // map<walId, Error|Exception>
            final ConcurrentMap<Integer, Throwable> errors = new ConcurrentHashMap<>(numOfThreads);
            // map<walId, numOfThreadsUsedThisWalWriter>
            final ConcurrentMap<Integer, AtomicInteger> counters = new ConcurrentHashMap<>(numOfThreads);
            for (int i = 0; i < numOfThreads; i++) {
                new Thread(() -> {
                    TableWriter.Row row;
                    int walId = -1;
                    try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                        walId = walWriter.getWalId();
                        final AtomicInteger counter = counters.computeIfAbsent(walId, _ -> new AtomicInteger());
                        assertEquals(counter.get() > 0 ? maxRowCount : 0, walWriter.getSegmentRowCount());
                        counter.incrementAndGet();
                        for (int n = 0; n < numOfRows; n++) {
                            row = walWriter.newRow(0);
                            row.putInt(0, n);
                            row.putSym(1, "test" + n);
                            row.append();
                            if ((n + 1) % maxRowCount == 0) {
                                walWriter.commit();
                            }
                        }
                        walWriter.commit();
                        assertWalExistence(true, tableName, walId);
                        for (int n = 0; n < counter.get() * numOfSegments; n++) {
                            assertSegmentExistence(true, tableName, walId, n);
                        }
                        assertSegmentExistence(false, tableName, walId, counter.get() * numOfSegments);
                    } catch (Throwable th) {
                        errors.put(walId, th);
                    } finally {
                        Path.clearThreadLocals();
                        writeFinished.countDown();
                    }
                }).start();
            }
            writeFinished.await();

            if (!errors.isEmpty()) {
                for (Throwable th : errors.values()) {
                    th.printStackTrace(System.out);
                }
                Assert.fail("Write failed");
            }

            final LongHashSet txnSet = new LongHashSet(numOfTxn);
            final IntList symbolCounts = new IntList();
            symbolCounts.add(numOfRows);
            model = new TableModel(configuration, tableName, PartitionBy.HOUR)
                    .col("a", ColumnType.INT)
                    .col("b", ColumnType.SYMBOL)
                    .timestamp("ts")
                    .wal();
            for (Map.Entry<Integer, AtomicInteger> counterEntry : counters.entrySet()) {
                final int walId = counterEntry.getKey();
                final int count = counterEntry.getValue().get();
                final String walName = WAL_NAME_BASE + walId;

                for (int segmentId = 0; segmentId < count * numOfSegments; segmentId++) {
                    try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName, segmentId, maxRowCount)) {
                        assertEquals(3, reader.getColumnCount());
                        assertEquals(walName, reader.getWalName());
                        assertEquals(tableName, reader.getTableName());
                        assertEquals(maxRowCount, reader.size());

                        final RecordCursor cursor = reader.getDataCursor();
                        final Record record = cursor.getRecord();
                        int n = 0;
                        while (cursor.hasNext()) {
                            assertEquals((segmentId % numOfSegments) * maxRowCount + n, record.getInt(0));
                            assertEquals(n, record.getInt(1)); // New symbol value every row
                            TestUtils.assertEquals("test" + ((segmentId % numOfSegments) * maxRowCount + n), record.getSymA(1));
                            assertEquals(n, record.getRowId());
                            n++;
                        }
                        assertEquals(maxRowCount, n);

                        assertColumnMetadata(model, reader);

                        final WalEventCursor eventCursor = reader.getWalEventCursor();
                        assertTrue(eventCursor.hasNext());
                        assertEquals(WalTxnType.DATA, eventCursor.getType());
                        txnSet.add(Numbers.encodeLowHighInts(walId, segmentId * 1000 + (int) eventCursor.getTxn()));

                        final WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                        assertEquals(0, dataInfo.getStartRowID());
                        assertEquals(maxRowCount, dataInfo.getEndRowID());
                        assertEquals(0, dataInfo.getMinTimestamp());
                        assertEquals(0, dataInfo.getMaxTimestamp());
                        assertFalse(dataInfo.isOutOfOrder());

                        final SymbolMapDiff symbolMapDiff = dataInfo.nextSymbolMapDiff();
                        assertEquals(1, symbolMapDiff.getColumnIndex());
                        int expectedKey = 0;
                        SymbolMapDiffEntry entry;
                        while ((entry = symbolMapDiff.nextEntry()) != null) {
                            assertEquals("test" + ((segmentId % numOfSegments) * maxRowCount + expectedKey), entry.getSymbol().toString());
                            expectedKey++;
                        }
                        assertEquals(maxRowCount, expectedKey);
                        assertNull(dataInfo.nextSymbolMapDiff());

                        assertFalse(eventCursor.hasNext());
                    }

                    try (Path path = new Path().of(configuration.getDbRoot())) {
                        assertWalFileExist(path, tableToken, walName, segmentId, "_meta");
                        assertWalFileExist(path, tableToken, walName, segmentId, "_event");
                        assertWalFileExist(path, tableToken, walName, segmentId, "a.d");
                        assertWalFileExist(path, tableToken, walName, segmentId, "b.d");
                        assertWalFileExist(path, tableToken, walName, segmentId, "ts.d");
                    }
                }
            }

            assertEquals(numOfTxn, txnSet.size());
            for (Map.Entry<Integer, AtomicInteger> counterEntry : counters.entrySet()) {
                final int walId = counterEntry.getKey();
                final int count = counterEntry.getValue().get();
                for (int segmentId = 0; segmentId < count * numOfSegments; segmentId++) {
                    txnSet.remove(Numbers.encodeLowHighInts(walId, segmentId * 1000));
                }
            }
            assertEquals(0, txnSet.size());
        });
    }

    @Test
    public void testDesignatedTimestampIncludesSegmentRowNumber_NotOOO() throws Exception {
        testDesignatedTimestampIncludesSegmentRowNumber(new int[]{1000, 1200}, false);
    }

    @Test
    public void testDesignatedTimestampIncludesSegmentRowNumber_OOO() throws Exception {
        testDesignatedTimestampIncludesSegmentRowNumber(new int[]{1500, 1200}, true);
    }

    @Test
    public void testDirectUtf8UsesPointerDecoder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (s STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken tableToken = engine.verifyTableName("x");
            final long ptr = Unsafe.malloc(2, MemoryTag.NATIVE_DEFAULT);
            try {
                Unsafe.putByte(ptr, (byte) 0xC3);
                Unsafe.putByte(ptr + 1, (byte) 0xA9);

                final AtomicInteger indexedReadCount = new AtomicInteger();
                final DirectUtf8String value = new DirectUtf8String() {
                    @Override
                    public byte byteAt(int index) {
                        indexedReadCount.incrementAndGet();
                        return Unsafe.getByte(ptr() + index);
                    }
                };
                value.of(ptr, ptr + 2);

                try (WalWriter writer = engine.getWalWriter(tableToken)) {
                    final TableWriter.Row row = writer.newRow(1);
                    row.putStrUtf8(0, value);
                    row.append();
                    writer.commit();
                }
                Assert.assertEquals(0, indexedReadCount.get());
            } finally {
                Unsafe.free(ptr, 2, MemoryTag.NATIVE_DEFAULT);
            }

            drainWalQueue();
            assertQuery("SELECT s FROM x")
                    .expectSize()
                    .returns("""
                            s
                            é
                            """);
        });
    }

    @Test
    public void testDropIndex() throws Exception {
        assertMemoryLeak(() -> {
            Rnd rnd = TestUtils.generateRandom(LOG);
            node1.setProperty(PropertyKey.CAIRO_DEFAULT_SYMBOL_INDEX_TYPE, TestUtils.randomSymbolIndexTypeName(rnd));
            final String tableName = testName.getMethodName();
            TableToken tableToken = createTable(testName.getMethodName());
            execute("ALTER TABLE " + tableName + " ADD COLUMN sym SYMBOL INDEX");
            execute("ALTER TABLE " + tableName + " ALTER COLUMN sym DROP INDEX");
            execute("ALTER TABLE " + tableName + " ALTER COLUMN SYM DROP INDEX");
            execute("ALTER TABLE " + tableName + " ALTER COLUMN SYM Add INDEX");
            execute("ALTER TABLE " + tableName + " ALTER COLUMN sym DROP INDEX");
            execute("ALTER TABLE " + tableName + " ALTER COLUMN SYm DROP INDEX");

            drainWalQueue();

            Assert.assertFalse("table is suspended", engine.getTableSequencerAPI().isSuspended(tableToken));
        });
    }

    @Test
    public void testExceptionThrownIfSequencerCannotBeOpened() throws Exception {
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long getPageSize() {
                RuntimeException e = new RuntimeException("Test failure");
                e.fillInStackTrace();
                for (StackTraceElement frame : e.getStackTrace()) {
                    if ("io.questdb.cairo.wal.seq.SequencerMetadata".equals(frame.getClassName())
                            && "openTableSequencerMetadata".equals(frame.getMethodName())) {
                        throw e;
                    }
                }
                return Files.PAGE_SIZE;
            }
        };

        assertMemoryLeak(
                ff, () -> {
                    try {
                        createTable(testName.getMethodName());
                        assertExceptionNoLeakCheck("Exception expected");
                    } catch (Exception e) {
                        // this exception will be handled in ILP/PG/HTTP
                        assertEquals("Test failure", e.getMessage());
                    }
                }
        );
    }

    @Test
    public void testExceptionThrownIfSequencerCannotCreateDir() throws Exception {
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public int errno() {
                return 999;
            }

            @Override
            public int mkdirs(Path path, int mode) {
                try {
                    throw new RuntimeException("Test failure");
                } catch (Exception e) {
                    final StackTraceElement[] stackTrace = e.getStackTrace();
                    if (stackTrace[1].getClassName().endsWith("TableSequencerImpl") && stackTrace[1].getMethodName().equals("createSequencerFiles")) {
                        return 1;
                    }
                }
                return Files.mkdirs(path, mode);
            }
        };

        assertMemoryLeak(
                ff, () -> {
                    try {
                        createTable(testName.getMethodName());
                        assertExceptionNoLeakCheck("Exception expected");
                    } catch (Exception e) {
                        // this exception will be handled in ILP/PG/HTTP
                        assertTrue(e.getMessage().startsWith("[999] Cannot create sequencer directory:"));
                    }
                }
        );
    }

    @Test
    public void testExtractNewWalEvents() throws Exception {
        assertMemoryLeak(() -> {
            String expected = """
                    a\tb
                    0\tsym0
                    1\tsym1
                    2\tsym2
                    3\tsym3
                    4\tsym4
                    5\tsym5
                    6\tsym6
                    7\tsym7
                    8\tsym8
                    9\tsym9
                    """;
            // old format only
            final String tableName = "testExtractNoNewWalEvents";
            final long refreshTxn = 42;
            TableToken tableToken = createPopulateTable(tableName, refreshTxn, false);

            checkWalEvents(tableToken, refreshTxn, false);

            drainWalQueue();

            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
            assertQuery("select a,b from " + tableName)
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);

            // mix with new format
            final String tableName1 = "testExtractNewWalEvents";
            TableToken tableToken1 = createPopulateTable(tableName1, refreshTxn, true);

            checkWalEvents(tableToken1, refreshTxn, true);

            drainWalQueue();

            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken1));
            assertQuery("select a,b from " + tableName1)
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testFileOpenExceptionThrownIfSequencerCannotBeOpened() throws Exception {
        assertMemoryLeak(() -> {

            createTable(testName.getMethodName());
            TableToken tableToken = engine.verifyTableName(testName.getMethodName());

            engine.execute("alter table " + tableToken.getTableName() + " set type bypass wal");
            engine.load();

            try {
                engine.getTableSequencerAPI().lastTxn(tableToken);
                assertExceptionNoLeakCheck("Exception expected");
            } catch (CairoException e) {
                // The table is not dropped in the table registry, the exception should not be table dropped exception
                Assert.assertFalse(e.isTableDropped());
                TestUtils.assertContains(e.getFlyweightMessage(), "could not open read-write");
            }
        });
    }

    @Test
    public void testFormatParquetBornParquetPartitionKeepsColumnTopValues() throws Exception {
        // On a FORMAT PARQUET table, an earlier partition created by a single batched
        // WAL apply is born parquet in one commit. Columns added after table creation
        // must keep their values; the bug read them back as NULL once decoded to
        // native. The split-apply variant below is the control.
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("CREATE TABLE " + tableName + " (x LONG, s SYMBOL, ts TIMESTAMP) " +
                    "TIMESTAMP(ts) PARTITION BY DAY WAL");

            execute("INSERT INTO " + tableName + " (x, s, ts) SELECT x, rnd_symbol('a','b'), " +
                    "timestamp_sequence('2022-02-25T05:00:00.000000Z', 1_000_000L) FROM long_sequence(1000)");
            drainWalQueue();

            // new_i/new_s get a columnTop on the existing 2022-02-25 partition.
            execute("ALTER TABLE " + tableName + " ADD COLUMN new_i INT");
            execute("ALTER TABLE " + tableName + " ADD COLUMN new_s SYMBOL");

            execute("ALTER TABLE " + tableName + " SET FORMAT PARQUET");
            execute("ALTER TABLE " + tableName + " CONVERT PARTITION TO PARQUET WHERE ts >= '2022-02-25T00:00:00.000000Z'");
            drainWalQueue();

            // No drain between the inserts so they apply as one block: the earlier
            // 2022-02-24 partition is born parquet in a single commit.
            execute("INSERT INTO " + tableName + " (x, s, new_i, new_s, ts) SELECT 100+x, 'b', x::int, 'z2', " +
                    "timestamp_sequence('2022-02-24T17:54:46.000000Z', 1_000_000L) FROM long_sequence(523)");
            execute("INSERT INTO " + tableName + " (x, s, new_i, new_s, ts) VALUES " +
                    "(1, 'a', -607368144, 'z1', '2022-02-24T16:58:10.458430Z')");
            execute("INSERT INTO " + tableName + " (x, s, new_i, new_s, ts) SELECT 1000+x, 'a', x::int, 'z3', " +
                    "timestamp_sequence('2022-02-24T18:30:00.000000Z', 1_000_000L) FROM long_sequence(500)");
            drainWalQueue();

            execute("ALTER TABLE " + tableName + " CONVERT PARTITION TO NATIVE WHERE ts < '2022-02-25T00:00:00.000000Z'");
            drainWalQueue();

            assertQuery("SELECT * FROM " + tableName + " WHERE ts = '2022-02-24T16:58:10.458430Z'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("x\ts\tts\tnew_i\tnew_s\n" +
                            "1\ta\t2022-02-24T16:58:10.458430Z\t-607368144\tz1\n");
        });
    }

    @Test
    public void testFormatParquetSplitApplyKeepsColumnTopValues() throws Exception {
        // Same as testFormatParquetBornParquetPartitionKeepsColumnTopValues, but the
        // inserts are drained one at a time, so 2022-02-24 is created then O3-merged
        // rather than born parquet in one block. This path was always correct;
        // it isolates the trigger to the batched apply.
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("CREATE TABLE " + tableName + " (x LONG, s SYMBOL, ts TIMESTAMP) " +
                    "TIMESTAMP(ts) PARTITION BY DAY WAL");

            execute("INSERT INTO " + tableName + " (x, s, ts) SELECT x, rnd_symbol('a','b'), " +
                    "timestamp_sequence('2022-02-25T05:00:00.000000Z', 1_000_000L) FROM long_sequence(1000)");
            drainWalQueue();

            execute("ALTER TABLE " + tableName + " ADD COLUMN new_i INT");
            execute("ALTER TABLE " + tableName + " ADD COLUMN new_s SYMBOL");

            execute("ALTER TABLE " + tableName + " SET FORMAT PARQUET");
            execute("ALTER TABLE " + tableName + " CONVERT PARTITION TO PARQUET WHERE ts >= '2022-02-25T00:00:00.000000Z'");
            drainWalQueue();

            execute("INSERT INTO " + tableName + " (x, s, new_i, new_s, ts) SELECT 100+x, 'b', x::int, 'z2', " +
                    "timestamp_sequence('2022-02-24T17:54:46.000000Z', 1_000_000L) FROM long_sequence(523)");
            drainWalQueue();
            execute("INSERT INTO " + tableName + " (x, s, new_i, new_s, ts) VALUES " +
                    "(1, 'a', -607368144, 'z1', '2022-02-24T16:58:10.458430Z')");
            drainWalQueue();
            execute("INSERT INTO " + tableName + " (x, s, new_i, new_s, ts) SELECT 1000+x, 'a', x::int, 'z3', " +
                    "timestamp_sequence('2022-02-24T18:30:00.000000Z', 1_000_000L) FROM long_sequence(500)");
            drainWalQueue();

            execute("ALTER TABLE " + tableName + " CONVERT PARTITION TO NATIVE WHERE ts < '2022-02-25T00:00:00.000000Z'");
            drainWalQueue();

            assertQuery("SELECT * FROM " + tableName + " WHERE ts = '2022-02-24T16:58:10.458430Z'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("x\ts\tts\tnew_i\tnew_s\n" +
                            "1\ta\t2022-02-24T16:58:10.458430Z\t-607368144\tz1\n");
        });
    }

    @Test
    public void testIgnoreNewWalEvents() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = "new_wal_events";
            final String tableCopyName = tableName + "_copy";
            TableModel model = new TableModel(configuration, tableName, PartitionBy.YEAR)
                    .col("a", ColumnType.INT)
                    .col("b", ColumnType.SYMBOL)
                    .timestamp("ts").wal();
            TableModel copyModel = new TableModel(configuration, tableCopyName, PartitionBy.YEAR)
                    .col("a", ColumnType.INT)
                    .col("b", ColumnType.SYMBOL)
                    .timestamp("ts").noWal();
            TableToken tableToken = createTable(model);
            createTable(copyModel);

            final int rowsToInsertTotal = 100;
            Rnd rnd = new Rnd();
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    WalWriter walWriter = engine.getWalWriter(tableToken);
                    TableWriter copyWriter = getWriter(tableCopyName)
            ) {
                for (int i = 0; i < rowsToInsertTotal; i++) {
                    if (rnd.nextBoolean()) {
                        walWriter.resetMatViewState(i, i, true, "Invalidating " + i, i, null, -1);
                    }
                    String symbol = rnd.nextInt(10) == 5 ? null : rnd.nextString(rnd.nextInt(9) + 1);
                    int v = rnd.nextInt(rowsToInsertTotal);

                    TableWriter.Row row = walWriter.newRow(0);
                    row.putInt(0, v);
                    row.putSym(1, symbol);
                    row.append();

                    TableWriter.Row rowc = copyWriter.newRow(0);
                    rowc.putInt(0, v);
                    rowc.putSym(1, symbol);
                    rowc.append();
                }

                copyWriter.commit();
                if (rnd.nextBoolean()) {
                    walWriter.commit();
                } else {
                    walWriter.commitMatView(0, 0, 0, 0, 0);
                }

                drainWalQueue();
                TestUtils.assertSqlCursors(compiler, sqlExecutionContext, tableCopyName, tableName, LOG);
            }
        });
    }

    @Test
    public void testHeaderOfV1LogIsCutShort() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path()) {
                path.of(root).concat("v1_short");
                final int pathLen = path.size();
                Assert.assertEquals(0, configuration.getFilesFacade().mkdir(path.$(), configuration.getMkDirMode()));
                try (TableTransactionLogV1 v1 = new TableTransactionLogV1(configuration, LocalDurabilityPolicy.ALWAYS_ON, () -> new long[]{0, -1})) {
                    v1.create(path, 65_897);
                }

                final java.nio.file.Path log = Paths.get(root, "v1_short", TXNLOG_FILE_NAME);
                final byte[] header = Arrays.copyOf(java.nio.file.Files.readAllBytes(log), (int) TableTransactionLogFile.HEADER_SIZE);
                for (int size : new int[]{0, 10, header.length - 1}) {
                    java.nio.file.Files.write(log, Arrays.copyOf(header, size));
                    // Neither the open nor the close may touch the bytes that are not there.
                    try (TableTransactionLogV1 v1 = new TableTransactionLogV1(configuration, LocalDurabilityPolicy.ALWAYS_ON, () -> new long[]{0, -1})) {
                        v1.open(path.trimTo(pathLen));
                        Assert.fail("size " + size);
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "transaction log is shorter than its header");
                        TestUtils.assertContains(e.getFlyweightMessage(), ", size=" + size + ", headerSize=" + header.length + ']');
                    }
                }

                java.nio.file.Files.write(log, header);
                try (TableTransactionLogV1 v1 = new TableTransactionLogV1(configuration, LocalDurabilityPolicy.ALWAYS_ON, () -> new long[]{0, -1})) {
                    v1.open(path.trimTo(pathLen));
                    Assert.assertEquals(0, v1.lastTxn());
                }
            }
        });
    }

    @Test
    public void testIsDroppedV1() throws Exception {
        FilesFacade ff = new TestFilesFacadeImpl();

        assertMemoryLeak(() -> {
            try (Path path = new Path()) {
                path.of(root).concat("v1_drop");
                ff.mkdir(path.$(), configuration.getMkDirMode());

                TableTransactionLogV1 v1 = new TableTransactionLogV1(configuration, LocalDurabilityPolicy.ALWAYS_ON, () -> new long[]{0, -1});
                v1.create(path.of(root).concat("v1_drop"), 65_897);
                v1.open(path);

                assertIsDropped(v1, path, "v1_drop");

                v1.close();
            }
        });
    }

    @Test
    public void testIsDroppedV2() throws Exception {
        FilesFacade ff = new TestFilesFacadeImpl();

        assertMemoryLeak(() -> {
            try (Path path = new Path()) {
                path.of(root).concat("v2_drop");
                ff.mkdir(path.$(), configuration.getMkDirMode());

                TableTransactionLogV2 v2 = new TableTransactionLogV2(configuration, 128, DefaultWalDirectoryPolicy.INSTANCE);
                v2.create(path.of(root).concat("v2_drop"), 65_897);
                v2.open(path);

                assertIsDropped(v2, path, "v2_drop");

                v2.close();
            }
        });
    }

    @Test
    public void testLargeSegmentRollover() throws Exception {
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            TableToken tableToken;
            // Schema with 8 columns, 8 bytes each = 64 bytes per row
            TableModel model = new TableModel(configuration, tableName, PartitionBy.DAY)
                    .timestamp("ts")
                    .col("a", ColumnType.LONG)
                    .wal();
            tableToken = createTable(model);

            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                final RowInserter ins = new RowInserter() {
                    private long count;
                    private long ts = 1_000_000_000L;

                    @Override
                    public long getCount() {
                        return count;
                    }

                    @Override
                    public void insertRow() {
                        TableWriter.Row row = walWriter.newRow(ts);
                        row.putLong(1, count);
                        row.append();
                        ts += 1000;
                        ++count;
                    }
                };

                ins.insertRow();
                walWriter.commit();
                assertEquals(1, ins.getCount());

                // Just one segment.
                assertWalExistence(true, tableName, 1);
                assertWalExistence(false, tableName, 2);
                assertSegmentExistence(true, tableName, 1, 0);
                assertSegmentExistence(false, tableName, 1, 1);

                while (ins.getCount() < configuration.getWalSegmentRolloverRowCount()) {
                    ins.insertRow();
                    if (ins.getCount() % 1000 == 0) {  // Committing occasionally to avoid too many log messages.
                        walWriter.commit();
                    }
                }
                walWriter.commit();

                // Still just one segment.
                assertWalExistence(true, tableName, 1);
                assertSegmentExistence(true, tableName, 1, 0);
                assertSegmentExistence(false, tableName, 1, 1);

                ins.insertRow();
                walWriter.commit();

                // Rolled over to second segment.
                assertWalExistence(true, tableName, 1);
                assertSegmentExistence(true, tableName, 1, 0);
                assertSegmentExistence(true, tableName, 1, 1);
                assertSegmentExistence(false, tableName, 1, 2);
                // Current segment (1) is locked
                assertSegmentLocked(tableName, 1, 1);

                drainWalQueue();
                if (configuration.getCommitMode() == CommitMode.ADAPTIVE) {
                    // The WAL purge keeps the WAL above the older of the two save points, which recovery falls back
                    // to; one more save point at the applied cut moves the older one past segment 0.
                    try (TableWriter writer = getWriter(tableToken)) {
                        writer.advanceDurableEpoch(configuration.getMicrosecondClock().getTicks() / 1000L);
                    }
                }
                drainPurgeJob();

                // Segment 0 was purged since writer moved to segment 1
                assertSegmentExistence(false, tableName, 1, 0);
            }
        });
    }

    @Test
    public void testLegacyMatViewMessages() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableToken = createTable(testName.getMethodName());

            final String walName;
            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                walName = walWriter.getWalName();
                walWriter.setLegacyMatViewFormat(true);

                TableWriter.Row row = walWriter.newRow(4);
                row.putByte(0, (byte) 1);
                row.putStr(1, "foobar");
                row.append();
                walWriter.commitMatView(1, 2, 3, 4, 5);

                walWriter.resetMatViewState(6, 7, true, "test", 8, null, -1);
            }

            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName, 0, 1)) {
                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.MAT_VIEW_DATA, eventCursor.getType());

                final WalEventCursor.MatViewDataInfo mvDataInfo = eventCursor.getMatViewDataInfo();
                assertEquals(1, mvDataInfo.getLastRefreshBaseTableTxn());
                assertEquals(2, mvDataInfo.getLastRefreshTimestampUs());
                // last period value should be written along with replace range lo/hi timestamps
                assertEquals(3, mvDataInfo.getLastPeriodHi());
                assertEquals(4, mvDataInfo.getReplaceRangeTsLow());
                assertEquals(5, mvDataInfo.getReplaceRangeTsHi());

                assertTrue(eventCursor.hasNext());
                assertEquals(WalTxnType.MAT_VIEW_INVALIDATE, eventCursor.getType());

                final WalEventCursor.MatViewInvalidationInfo mvInfo = eventCursor.getMatViewInvalidationInfo();
                assertEquals(6, mvInfo.getLastRefreshBaseTableTxn());
                assertEquals(7, mvInfo.getLastRefreshTimestampUs());
                assertTrue(mvInfo.isInvalid());
                TestUtils.assertEquals("test", mvInfo.getInvalidationReason());
                // last period and cached txn intervals values should be ignored
                assertEquals(Numbers.LONG_NULL, mvInfo.getLastPeriodHi());
                assertNotNull(mvInfo.getRefreshIntervals());
                assertEquals(0, mvInfo.getRefreshIntervals().size());
                assertEquals(-1, mvInfo.getRefreshIntervalsBaseTxn());

                assertFalse(eventCursor.hasNext());
            }
        });
    }

    @Test
    public void testMalformedDirectUtf8IsRejected() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (s STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken tableToken = engine.verifyTableName("x");
            final long ptr = Unsafe.malloc(2, MemoryTag.NATIVE_DEFAULT);
            try {
                Unsafe.putByte(ptr, (byte) '1');
                Unsafe.putByte(ptr + 1, (byte) 0xC3);

                try (WalWriter writer = engine.getWalWriter(tableToken)) {
                    TableWriter.Row row = writer.newRow(1);
                    try {
                        row.putStrUtf8(0, new DirectUtf8String().of(ptr, ptr + 2));
                        Assert.fail("expected the malformed value to be rejected");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isMalformedUtf8());
                        TestUtils.assertEquals("invalid UTF8 in value for 1\\xC3", e.getFlyweightMessage());
                    }
                    row.cancel();

                    // the segment stays usable, and the rejected value left no trace
                    row = writer.newRow(2);
                    row.putStr(0, "ok");
                    row.append();
                    writer.commit();
                }
            } finally {
                Unsafe.free(ptr, 2, MemoryTag.NATIVE_DEFAULT);
            }

            drainWalQueue();
            assertQuery("SELECT s FROM x ORDER BY ts")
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
            execute("CREATE TABLE x (s STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken tableToken = engine.verifyTableName("x");

            try (WalWriter writer = engine.getWalWriter(tableToken)) {
                TableWriter.Row row = writer.newRow(1);
                try {
                    row.putStrUtf8(0, new Utf8String(new byte[]{'1', (byte) 0xC3}, false));
                    Assert.fail("expected the malformed value to be rejected");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isMalformedUtf8());
                    TestUtils.assertEquals("invalid UTF8 in value for 1\\xC3", e.getFlyweightMessage());
                }
                row.cancel();

                row = writer.newRow(2);
                row.putStr(0, "ok");
                row.append();
                writer.commit();
            }

            drainWalQueue();
            assertQuery("SELECT s FROM x ORDER BY ts")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s
                            ok
                            """);
        });
    }

    @Test
    public void testMaxLagTxnCount() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_WAL_APPLY_TABLE_TIME_QUOTA, 0);
        configOverrideWalMaxLagTxnCount();
        // Merge-append refuses WAL lag for the whole table, which defeats this test's premise of
        // rows sitting invisible in the writer's lag buffer.
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        assertMemoryLeak(() -> {
            TableToken tableToken = createTable(testName.getMethodName());

            execute("insert into " + tableToken.getTableName() + "(ts) values ('2023-08-04T23:00:00.000000Z')");
            tickWalQueue(1);

            assertQuery(tableToken.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            a\tb\tts
                            0\t\t2023-08-04T23:00:00.000000Z
                            """);

            execute("insert into " + tableToken.getTableName() + "(ts) values ('2023-08-04T22:00:00.000000Z')");
            execute("insert into " + tableToken.getTableName() + "(ts) values ('2023-08-04T21:00:00.000000Z')");
            execute("insert into " + tableToken.getTableName() + "(ts) values ('2023-08-04T20:00:00.000000Z')");

            // Run WAL apply job two times:
            // Tick 1. Put row 2023-08-04T22 into the lag.
            // Tick 2. Instead of putting row 2023-08-04T21 into the lag, we force full commit.
            // Add memory pressure to switch to 1 by 1 txn commit
            var pressureControl = engine.getTableSequencerAPI().getTxnTracker(tableToken).getMemPressureControl();
            pressureControl.setMaxBlockRowCount(1);

            tickWalQueue(2);

            // We expect all, but the last row to be visible.
            assertQuery(tableToken.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            a\tb\tts
                            0\t\t2023-08-04T21:00:00.000000Z
                            0\t\t2023-08-04T22:00:00.000000Z
                            0\t\t2023-08-04T23:00:00.000000Z
                            """);

            drainWalQueue();

            assertQuery(tableToken.getTableName())
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            a\tb\tts
                            0\t\t2023-08-04T20:00:00.000000Z
                            0\t\t2023-08-04T21:00:00.000000Z
                            0\t\t2023-08-04T22:00:00.000000Z
                            0\t\t2023-08-04T23:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testMultipleSymbolColumnsOnRollover() throws Exception {
        // Test that multiple symbol columns with different states are handled correctly:
        // - Column 1: Has symbols, needs count update
        // - Column 2: Empty initially, but symbols added externally, needs upgrade from EmptySymbolMapReader
        // - Column 3: Empty and stays empty
        assertMemoryLeak(() -> {
            final String tableName = "testMultiSym";
            TableModel model = new TableModel(configuration, tableName, PartitionBy.YEAR)
                    .col("s1", ColumnType.SYMBOL)
                    .col("s2", ColumnType.SYMBOL)
                    .col("s3", ColumnType.SYMBOL)
                    .timestamp("ts")
                    .wal();
            TableToken tableToken = createTable(model);

            // Add symbols only to s1 via first WAL writer
            try (WalWriter walWriter = getWalWriter(tableName)) {
                for (int i = 0; i < 3; i++) {
                    TableWriter.Row row = walWriter.newRow(0);
                    row.putSym(0, "s1_" + i);  // s1 gets values
                    // s2 and s3 get nulls
                    row.append();
                }
                walWriter.commit();
            }

            drainWalQueue();

            // Verify initial state - s1 has symbols, s2 and s3 are empty
            try (TableReader reader = engine.getReader(tableToken)) {
                Assert.assertEquals(3, reader.getSymbolMapReader(0).getSymbolCount());
                Assert.assertEquals(0, reader.getSymbolMapReader(1).getSymbolCount());
                Assert.assertEquals(0, reader.getSymbolMapReader(2).getSymbolCount());
            }

            // Add more symbols to s1 and add symbols to s2 via another WAL writer
            try (WalWriter walWriter = getWalWriter(tableName)) {
                for (int i = 0; i < 2; i++) {
                    TableWriter.Row row = walWriter.newRow(0);
                    row.putSym(0, "s1_extra_" + i);  // More s1 values
                    row.putSym(1, "s2_" + i);        // s2 gets values now
                    // s3 still gets nulls
                    row.append();
                }
                walWriter.commit();
            }

            drainWalQueue();

            // Now open a new WAL writer - it will have stale state for all columns
            try (WalWriter walWriter = getWalWriter(tableName)) {
                // Check initial state (stale)
                Assert.assertEquals(0, walWriter.getSymbolCountWatermark(0));  // Stale for s1
                Assert.assertEquals(0, walWriter.getSymbolCountWatermark(1));  // Stale for s2
                Assert.assertEquals(0, walWriter.getSymbolCountWatermark(2));  // Correct for s3 (still 0)

                // s1 has EmptySymbolMapReader (opens empty, needs upgrade)
                Assert.assertTrue("s1 should start empty", walWriter.getSymbolMapReader(0) instanceof EmptySymbolMapReader);
                // s2 has EmptySymbolMapReader (opens empty, needs upgrade)
                Assert.assertTrue("s2 should start empty", walWriter.getSymbolMapReader(1) instanceof EmptySymbolMapReader);
                // s3 has EmptySymbolMapReader (stays empty)
                Assert.assertTrue("s3 should start empty", walWriter.getSymbolMapReader(2) instanceof EmptySymbolMapReader);

                // Trigger rollover - should refresh all symbol watermarks
                walWriter.rollSegment();

                // After rollover:
                // - s1 should be upgraded to real reader with 5 symbols (3 + 2 extra)
                Assert.assertEquals(5, walWriter.getSymbolCountWatermark(0));
                Assert.assertFalse("s1 should be upgraded", walWriter.getSymbolMapReader(0) instanceof EmptySymbolMapReader);
                Assert.assertNotEquals(VALUE_NOT_FOUND, walWriter.getSymbolMapReader(0).keyOf("s1_0"));
                Assert.assertNotEquals(VALUE_NOT_FOUND, walWriter.getSymbolMapReader(0).keyOf("s1_extra_0"));

                // - s2 should be upgraded to real reader with 2 symbols
                Assert.assertEquals(2, walWriter.getSymbolCountWatermark(1));
                Assert.assertFalse("s2 should be upgraded", walWriter.getSymbolMapReader(1) instanceof EmptySymbolMapReader);
                Assert.assertNotEquals(VALUE_NOT_FOUND, walWriter.getSymbolMapReader(1).keyOf("s2_0"));

                // - s3 should stay empty
                Assert.assertEquals(0, walWriter.getSymbolCountWatermark(2));
                Assert.assertTrue("s3 should stay empty", walWriter.getSymbolMapReader(2) instanceof EmptySymbolMapReader);
            }
        });
    }

    @Test
    public void testOverlappingStructureChangeCannotCreateFile() throws Exception {
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.endsWithAscii(name, "0" + Files.SEPARATOR + "c.d")) {
                    return -1;
                }
                return TestFilesFacadeImpl.INSTANCE.openRW(name, opts);
            }
        };

        assertMemoryLeak(
                ff, () -> {
                    TableToken tableToken = createTable(testName.getMethodName());

                    try (WalWriter walWriter1 = engine.getWalWriter(tableToken)) {
                        try (WalWriter walWriter2 = engine.getWalWriter(tableToken)) {
                            addColumn(walWriter1, "c", ColumnType.INT);
                            addColumn(walWriter2, "d", ColumnType.INT);
                            assertExceptionNoLeakCheck("Exception expected");
                        } catch (CairoException e) {
                            // this exception will be handled in ILP/PG/HTTP
                            TestUtils.assertContains(e.getFlyweightMessage(), "could not open read-write");
                        }
                    }
                }
        );
    }

    @Test
    public void testOverlappingStructureChangeFails() throws Exception {
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (Chars.endsWith(name.asAsciiCharSequence(), "_txnlog.meta.d")) {
                    return -1;
                }
                return TestFilesFacadeImpl.INSTANCE.openRO(name);
            }
        };

        assertMemoryLeak(
                ff, () -> {
                    final TableToken tableToken = createTable(testName.getMethodName());

                    try (WalWriter walWriter1 = engine.getWalWriter(tableToken)) {
                        try (WalWriter walWriter2 = engine.getWalWriter(tableToken)) {
                            addColumn(walWriter1, "c", ColumnType.INT);
                            addColumn(walWriter2, "d", ColumnType.INT);
                            Assert.fail("Exception expected");
                        } catch (Exception e) {
                            // this exception will be handled in ILP/PG/HTTP
                            assertTrue(e.getMessage().contains("could not open"));
                        }
                    }
                }
        );
    }

    @Test
    public void testOverlappingStructureChangeMissing() throws Exception {
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long readNonNegativeLong(long fd, long offset) {
                try {
                    throw new RuntimeException("Test failure");
                } catch (Exception e) {
                    final StackTraceElement[] stackTrace = e.getStackTrace();
                    if (stackTrace[1].getClassName().endsWith("TableTransactionLog$TableMetadataChangeLogImpl") && stackTrace[1].getMethodName().equals("of")) {
                        return -1;
                    }
                }
                return Files.readNonNegativeLong(fd, offset);
            }
        };

        assertMemoryLeak(
                ff, () -> {
                    TableToken tableToken = createTable(testName.getMethodName());

                    try (WalWriter walWriter1 = engine.getWalWriter(tableToken)) {
                        try (WalWriter walWriter2 = engine.getWalWriter(tableToken)) {
                            addColumn(walWriter1, "c", ColumnType.INT);
                            addColumn(walWriter2, "d", ColumnType.INT);
                            assertExceptionNoLeakCheck("Exception expected");
                        } catch (Exception e) {
                            // this exception will be handled in ILP/PG/HTTP
                            assertEquals("[0] expected to read table structure changes but there is none saved in the sequencer [structureVersionLo=0]", e.getMessage());
                        }
                    }
                }
        );
    }

    @Test
    public void testPostingIndexResealAfterSplitSquashReadsShortKeyFile() throws Exception {
        // Reproduces the WalWriterFuzzTest.testConvertPartitionToParquet crash: a freshly-added
        // non-covering POSTING symbol column whose post-squash reseal opens its .pk
        // (PostingIndexWriter.of(isInit=false)) while the reported key-file length lags the writer
        // that extended it. The old code sized the mapping from ff.length(keyFile), so the head
        // entry fell outside a short mapping and openExisting read past it, distressing the writer
        // and suspending the table. The FilesFacade below makes ff.length report only
        // KEY_FILE_RESERVED (8192) for new_col.pk on the squash-target partition, while the header
        // still points at a head entry in the entry region. The fix sizes the mapping from the
        // header's regionLimit instead, so a lagging length no longer matters.
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_HOT_COMMITS, 0);
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 1);
        node1.setProperty(PropertyKey.CAIRO_O3_MID_PARTITION_MAX_SPLITS, 1);
        node1.setProperty(PropertyKey.CAIRO_O3_LAST_PARTITION_MAX_SPLITS, 1);

        final AtomicBoolean sabotageKeyFileLength = new AtomicBoolean(false);
        // Counts how many times the sabotage actually clamped a real (>8192) length down to
        // the reserved window. The predicate below is naming-dependent (partition-dir and .pk
        // conventions); if either ever changes, the clamp silently stops firing and the test
        // would pass on both buggy and fixed code. Asserting this counter is > 0 after the
        // drain keeps the regression guard honest instead of going vacuous.
        final AtomicInteger sabotageClampCount = new AtomicInteger(0);
        ff = new TestFilesFacadeImpl() {
            @Override
            public long length(LPSZ name) {
                // Shorten new_col.pk only on the main 2022-02-24 partition (not the
                // "2022-02-24T..." split tail nor the 2022-02-25 spill partition).
                if (sabotageKeyFileLength.get()
                        && Utf8s.containsAscii(name, "new_col.pk")
                        && Utf8s.containsAscii(name, "2022-02-24")
                        && !Utf8s.containsAscii(name, "2022-02-24T")) {
                    final long real = super.length(name);
                    if (real > PostingIndexUtils.KEY_FILE_RESERVED) {
                        sabotageClampCount.incrementAndGet();
                        return PostingIndexUtils.KEY_FILE_RESERVED;
                    }
                    return real;
                }
                return super.length(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            execute("CREATE TABLE pidx (" +
                    "  c1 LONG," +
                    "  ts TIMESTAMP," +
                    "  v LONG" +
                    ") TIMESTAMP(ts) PARTITION BY DAY WAL");

            // In-order fill across the whole 2022-02-24 day (max ts ~23:55).
            execute("INSERT INTO pidx SELECT x, " +
                    "  ('2022-02-24'::timestamp + x*123_000_000L)::timestamp, x " +
                    "FROM long_sequence(700)");
            drainWalQueue();

            final TableToken token = engine.verifyTableName("pidx");
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));

            // Non-covering POSTING symbol column with columnTop == partition size (row-less).
            execute("ALTER TABLE pidx ADD COLUMN new_col SYMBOL INDEX TYPE POSTING");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(token));

            sabotageKeyFileLength.set(true);

            // O3 batch inside 2022-02-24's tail (23:49:38) spilling into 2022-02-25: splits
            // 2022-02-24 (row-less head; new_col rows in the split tail), then squashes the tail
            // back into the head, whose reseal opens the short new_col.pk on the main partition.
            execute("INSERT INTO pidx (c1, ts, v, new_col) SELECT " +
                    "  1000 + x, " +
                    "  ('2022-02-24T23:49:38.712565Z'::timestamp + x*12_000_000L)::timestamp, " +
                    "  1000 + x, " +
                    "  rnd_symbol('K1','K2','K3') " +
                    "FROM long_sequence(68)");
            drainWalQueue();

            Assert.assertTrue(
                    "sabotage never clamped a real key-file length -- partition/.pk naming changed, the test is vacuous",
                    sabotageClampCount.get() > 0
            );
            Assert.assertFalse(
                    "posting-index reseal after split/squash must not suspend the table",
                    engine.getTableSequencerAPI().isSuspended(token)
            );
            assertQuery("SELECT count() FROM pidx")
                    .noLeakCheck().noRandomAccess().expectSize().returns("count\n768\n");
            // The reseal rebuilt new_col's posting index from the column data. The plan check
            // pins the count to the index execution path -- an "Index forward scan on: new_col"
            // per IN value -- so the query is guaranteed to exercise the rebuilt index and not a
            // full/async-filter scan (a routing or optimizer change that silently stopped using
            // the index would fail here). count() == 68 then proves the index returns exactly the
            // O3 rows carrying a new_col value; a rebuild that produced wrong rowids fails the count.
            assertQuery("SELECT count() FROM pidx WHERE new_col IN ('K1','K2','K3')")
                    .noLeakCheck().noRandomAccess().expectSize()
                    .withPlanContaining("Index forward scan on: new_col")
                    .returns("count\n68\n");
        });
    }

    @Test
    public void testReadAndWriteAllTypes() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = "testTableAllTypes";
            TableToken tableToken;
            TableModel model = new TableModel(configuration, tableName, PartitionBy.HOUR)
                    .col("int", ColumnType.INT)
                    .col("byte", ColumnType.BYTE)
                    .col("long", ColumnType.LONG)
                    .col("long256", ColumnType.LONG256)
                    .col("double", ColumnType.DOUBLE)
                    .col("float", ColumnType.FLOAT)
                    .col("short", ColumnType.SHORT)
                    .col("timestamp", ColumnType.TIMESTAMP)
                    .col("char", ColumnType.CHAR)
                    .col("boolean", ColumnType.BOOLEAN)
                    .col("date", ColumnType.DATE)
                    .col("string", ColumnType.STRING)
                    .col("geoByte", ColumnType.GEOBYTE)
                    .col("geoInt", ColumnType.GEOINT)
                    .col("geoShort", ColumnType.GEOSHORT)
                    .col("geoLong", ColumnType.GEOLONG)
                    .col("bin", ColumnType.BINARY)
                    .col("bin2", ColumnType.BINARY)
                    .col("long256b", ColumnType.LONG256) // putLong256(int columnIndex, Long256 value)
                    .col("long256c", ColumnType.LONG256) // putLong256(int columnIndex, CharSequence hexString)
                    .col("long256d", ColumnType.LONG256) // putLong256(int columnIndex, @NotNull CharSequence hexString, int start, int end)
                    .col("timestampb", ColumnType.TIMESTAMP) // putTimestamp(int columnIndex, CharSequence value)
                    .col("stringb", ColumnType.STRING) // putStr(int columnIndex, char value)
                    .col("stringc", ColumnType.STRING) // putStr(int columnIndex, CharSequence value, int pos, int len)
                    .col("symbol", ColumnType.SYMBOL) // putSym(int columnIndex, CharSequence value)
                    .col("symbolb", ColumnType.SYMBOL) // putSym(int columnIndex, char value)
                    .col("symbol8", ColumnType.SYMBOL) // putSymUtf8(int columnIndex, DirectUtf8Sequence value)
                    .col("string8", ColumnType.STRING) // putStrUtf8(int columnIndex, DirectUtf8Sequence value)
                    .col("uuida", ColumnType.UUID) // putUUID(int columnIndex, long lo, long hi)
                    .col("uuidb", ColumnType.UUID) // putUUID(int columnIndex, CharSequence value)
                    .col("IPv4", ColumnType.IPv4)
                    .col("varchara", ColumnType.VARCHAR)
                    .col("varcharb", ColumnType.VARCHAR)
                    .col("array", ColumnType.encodeArrayType(ColumnType.DOUBLE, 1))
                    .col("decimal8", ColumnType.getDecimalType(2, 0))
                    .col("decimal16", ColumnType.getDecimalType(4, 0))
                    .col("decimal32", ColumnType.getDecimalType(6, 0))
                    .col("decimal64", ColumnType.getDecimalType(12, 0))
                    .col("decimal128", ColumnType.getDecimalType(25, 0))
                    .col("decimal256", ColumnType.getDecimalType(50, 0))
                    .timestamp("ts")
                    .wal();
            tableToken = createTable(model);

            final int rowsToInsertTotal = 100;
            final long pointer = Unsafe.malloc(rowsToInsertTotal, MemoryTag.NATIVE_DEFAULT);
            final TimestampDriver timestampDriver = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP);
            try {
                final long ts = Os.currentTimeMicros();
                final Long256Impl long256 = new Long256Impl();
                final StringSink stringSink = new StringSink();
                final DirectBinarySequence binSeq = new DirectBinarySequence();
                final Decimal128 decimal128 = new Decimal128();
                final Decimal256 decimal256 = new Decimal256();

                final String walName;
                final IntList walSymbolCounts = new IntList();
                try (WalWriter walWriter = engine.getWalWriter(tableToken);
                     DirectArray array = new DirectArray()) {

                    assertEquals(tableName, walWriter.getTableToken().getTableName());
                    walName = walWriter.getWalName();
                    for (int i = 0; i < rowsToInsertTotal; i++) {
                        stringSink.clear();
                        TableWriter.Row row = walWriter.newRow(ts);
                        row.putInt(0, i);
                        row.putByte(1, (byte) i);
                        row.putLong(2, i);
                        row.putLong256(3, i, i + 1, i + 2, i + 3);
                        row.putDouble(4, i + .5);
                        row.putFloat(5, i + .5f);
                        row.putShort(6, (short) i);
                        row.putTimestamp(7, i);
                        row.putChar(8, (char) i);
                        row.putBool(9, i % 2 == 0);
                        row.putDate(10, i);
                        row.putStr(11, String.valueOf(i));
                        row.putGeoHash(12, i); // geo byte
                        row.putGeoHash(13, i); // geo int
                        row.putGeoHash(14, i); // geo short
                        row.putGeoHash(15, i); // geo long

                        prepareBinPayload(pointer, i);
                        row.putBin(16, binSeq.of(pointer, i));
                        // putBin(address, length) treats length 0 the same as null.
                        // so let's start from 1 to avoid that edge-case
                        prepareBinPayload(pointer, i + 1);
                        row.putBin(17, pointer, i + 1);

                        long256.setAll(i, i + 1, i + 2, i + 3);
                        row.putLong256(18, long256);
                        long256.toSink(stringSink);
                        row.putLong256(19, stringSink);
                        int strLen = stringSink.length();
                        stringSink.put("some rubbish to be ignored");
                        row.putLong256(20, stringSink, 2, strLen);

                        row.putTimestamp(21, timestampDriver.implicitCast("2022-06-10T09:13:46." + (i + 1)));

                        row.putStr(22, (char) (65 + i % 26));
                        row.putStr(23, "abcdefghijklmnopqrstuvwxyz", 0, i % 26 + 1);

                        row.putSym(24, String.valueOf(i));
                        row.putSym(25, (char) (65 + i % 26));

                        TestUtils.putUtf8(row, (i % 2) == 0 ? "Щось" : "Таке-Сяке", 26, true);
                        TestUtils.putUtf8(row, (i % 2) == 0 ? "Щось" : "Таке-Сяке", 27, false);

                        row.putLong128(28, i, i + 1); // UUID
                        stringSink.clear();
                        Numbers.appendUuid(i, i + 1, stringSink);
                        row.putUuid(29, stringSink);
                        row.putInt(30, i);

                        row.putVarchar(31, new Utf8String(String.valueOf(i)));
                        row.putVarchar(32, null);

                        array.setType(ColumnType.encodeArrayType(ColumnType.DOUBLE, 1));
                        int arrLen = i % 10;
                        array.setDimLen(0, arrLen);
                        array.applyShape();
                        for (int j = 0; j < arrLen; j++) {
                            array.putDouble(j, i + j);
                        }
                        row.putArray(33, array);

                        decimal256.ofLong(i, 0);
                        row.putDecimal(34, decimal256);
                        row.putDecimal(35, decimal256);
                        row.putDecimal(36, decimal256);
                        row.putDecimal(37, decimal256);
                        row.putDecimal(38, decimal256);
                        row.putDecimal(39, decimal256);

                        row.append();
                    }

                    walSymbolCounts.add(walWriter.getSymbolMapReader(24).getSymbolCount());
                    walSymbolCounts.add(walWriter.getSymbolMapReader(25).getSymbolCount());
                    walSymbolCounts.add(walWriter.getSymbolMapReader(26).getSymbolCount());

                    assertEquals(rowsToInsertTotal, walWriter.getSegmentRowCount());
                    assertEquals("WalWriter{name=" + walName + ", table=" + tableName + "}", walWriter.toString());
                    walWriter.commit();
                }

                try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName, 0, rowsToInsertTotal)) {
                    assertEquals(41, reader.getColumnCount());
                    assertEquals(walName, reader.getWalName());
                    assertEquals(tableName, reader.getTableName());
                    assertEquals(rowsToInsertTotal, reader.size());

                    final RecordCursor cursor = reader.getDataCursor();
                    final Record record = cursor.getRecord();
                    final StringSink testSink = new StringSink();
                    int i = 0;
                    while (cursor.hasNext()) {
                        assertEquals(i, record.getInt(0));
                        assertEquals(i, record.getByte(1));
                        assertEquals(i, record.getLong(2));
                        long256.setAll(i, i + 1, i + 2, i + 3);
                        assertEquals(long256, record.getLong256A(3));
                        assertEquals(long256, record.getLong256B(3));
                        assertEquals(i + 0.5, record.getDouble(4), 0.1);
                        assertEquals(i + 0.5, record.getFloat(5), 0.1);
                        assertEquals(i, record.getShort(6));
                        assertEquals(i, record.getTimestamp(7));
                        assertEquals(i, record.getChar(8));
                        assertEquals(i % 2 == 0, record.getBool(9));
                        assertEquals(i, record.getDate(10));
                        TestUtils.assertEquals(String.valueOf(i), record.getStrA(11));
                        TestUtils.assertEquals(record.getStrA(11), record.getStrB(11));
                        assertEquals(String.valueOf(i).length(), record.getStrLen(11));
                        assertEquals(i, record.getGeoByte(12));
                        assertEquals(i, record.getGeoInt(13));
                        assertEquals(i, record.getGeoShort(14));
                        assertEquals(i, record.getGeoLong(15));

                        prepareBinPayload(pointer, i);
                        assertBinSeqEquals(binSeq.of(pointer, i), record.getBin(16));
                        prepareBinPayload(pointer, i + 1);
                        assertBinSeqEquals(binSeq.of(pointer, i + 1), record.getBin(17));
                        assertEquals(i + 1, record.getBinLen(17));

                        testSink.clear();
                        long256.toSink(testSink);
                        stringSink.clear();
                        record.getLong256(18, stringSink);
                        assertEquals(testSink.toString(), stringSink.toString());
                        stringSink.clear();
                        record.getLong256(19, stringSink);
                        assertEquals(testSink.toString(), stringSink.toString());
                        stringSink.clear();
                        record.getLong256(20, stringSink);
                        assertEquals(testSink.toString(), stringSink.toString());

                        assertEquals(1_654_852_426_000_000L + (i + 1) * (long) (Math.pow(10, 5 - (int) Math.log10(i + 1))), record.getTimestamp(21));

                        TestUtils.assertEquals(String.valueOf((char) (65 + i % 26)), record.getStrA(22));
                        TestUtils.assertEquals("abcdefghijklmnopqrstuvwxyz".substring(0, i % 26 + 1), record.getStrA(23));

                        TestUtils.assertEquals(String.valueOf(i), record.getSymA(24));
                        TestUtils.assertEquals(String.valueOf((char) (65 + i % 26)), record.getSymA(25));

                        TestUtils.assertEquals((i % 2) == 0 ? "Щось" : "Таке-Сяке", record.getSymA(26));
                        TestUtils.assertEquals((i % 2) == 0 ? "Щось" : "Таке-Сяке", record.getStrA(27));

                        assertEquals(i, record.getLong128Lo(28));
                        assertEquals(i + 1, record.getLong128Hi(28));

                        assertEquals(i, record.getLong128Lo(29));
                        assertEquals(i + 1, record.getLong128Hi(29));
                        assertEquals(i, record.getIPv4(30));

                        TestUtils.assertEquals(String.valueOf(i), record.getVarcharA(31));
                        TestUtils.assertEquals(record.getVarcharA(31), record.getVarcharB(31));
                        // the string is ascii, so length is same as size
                        assertEquals(String.valueOf(i).length(), record.getVarcharSize(31));

                        assertNull(record.getVarcharA(32));
                        assertNull(record.getVarcharB(32));
                        // the string is ascii, so length is same as size
                        assertEquals(-1, record.getVarcharSize(32));
                        ArrayView array = record.getArray(33, ColumnType.encodeArrayType(ColumnType.DOUBLE, 1));
                        assertEquals(1, array.getDimCount());
                        assertEquals(i % 10, array.getCardinality());
                        assertEquals(i % 10, array.getDimLen(0));
                        for (int j = 0; j < array.getCardinality(); j++) {
                            assertEquals(i + j, array.getDouble(j), 0.0001);
                        }

                        assertEquals(i, record.getDecimal8(34));
                        assertEquals(i, record.getDecimal16(35));
                        assertEquals(i, record.getDecimal32(36));
                        assertEquals(i, record.getDecimal64(37));
                        record.getDecimal128(38, decimal128);
                        assertEquals(0, decimal128.getHigh());
                        assertEquals(i, decimal128.getLow());
                        record.getDecimal256(39, decimal256);
                        assertEquals(0, decimal256.getHh());
                        assertEquals(0, decimal256.getHl());
                        assertEquals(0, decimal256.getLh());
                        assertEquals(i, decimal256.getLl());

                        assertEquals(ts, record.getTimestamp(40));
                        assertEquals(i, record.getRowId());
                        testSink.clear();
                        ((Sinkable) record).toSink(testSink);
                        assertEquals("WalReaderRecord [recordIndex=" + i + "]", testSink.toString());
                        try {
                            cursor.getRecordB();
                            assertExceptionNoLeakCheck("UnsupportedOperationException expected");
                        } catch (UnsupportedOperationException e) {
                            // ignore, this is expected
                        }
                        try {
                            record.getUpdateRowId();
                            assertExceptionNoLeakCheck("UnsupportedOperationException expected");
                        } catch (UnsupportedOperationException e) {
                            // ignore, this is expected
                        }
                        i++;
                    }
                    assertEquals(i, cursor.size());
                    assertEquals(i, reader.size());
                }
            } finally {
                Unsafe.free(pointer, rowsToInsertTotal, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testReadMatViewStateDefersUnappliedTxnsWithoutStateV1() throws Exception {
        assertMemoryLeak(() -> testReadMatViewStateDefersUnappliedTxnsWithoutState(0));
    }

    @Test
    public void testReadMatViewStateDefersUnappliedTxnsWithoutStateV2() throws Exception {
        assertMemoryLeak(() -> testReadMatViewStateDefersUnappliedTxnsWithoutState(2));
    }

    @Test
    public void testReadMatViewStateInvalidFileFormat() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = "testReadMatViewStateInvalidFileFormat";
            TableToken tableToken;
            TableModel model = new TableModel(configuration, tableName, PartitionBy.YEAR)
                    .col("a", ColumnType.BYTE)
                    .col("b", ColumnType.SYMBOL)
                    .timestamp("ts")
                    .wal();
            tableToken = createTable(model);

            FilesFacade ff = configuration.getFilesFacade();
            try (Path path = new Path();
                 MemoryCMR txnMem = Vm.getCMRInstance();
                 BlockFileReader reader = new BlockFileReader(configuration);
                 WalEventReader walEventReader = new WalEventReader(configuration)
            ) {
                MatViewStateReader matViewStateReader = new MatViewStateReader();
                path.of(configuration.getDbRoot()).concat(tableToken.getDirName());
                int tableLen = path.size();

                final long fd = TableUtils.openFileRWOrFail(ff, path.concat(SEQ_DIR).concat(TXNLOG_FILE_NAME).$(), configuration.getWriterFileOpenOpts());
                try {
                    engine.clear(); // release WalWriters and txnlog file, so we can truncate it
                    Assert.assertTrue(ff.truncate(fd, TableTransactionLogFile.HEADER_SIZE / 2));
                } finally {
                    ff.close(fd);
                }

                try {
                    WalUtils.readMatViewState(path.trimTo(tableLen), tableToken, configuration, txnMem, walEventReader, reader, matViewStateReader);
                    Assert.fail();
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getMessage(), "invalid transaction log file");
                }
            }
        });
    }

    @Test
    public void testReadMatViewStateStopsAtPurgedTxnLogParts() throws Exception {
        // One transaction per txn-log part: 1 without view state, 2 the refresh commit of base txn 42 and 3 a column
        // added, and _mv.s holds base txn 7. The WAL purge job deletes the parts below the one of the applied seqTxn, so
        // the load must not open them: it passes the column change and takes the state file at the first deleted part.
        assertMemoryLeak(() -> {
            final int chunkSizeOld = node1.getConfiguration().getDefaultSeqPartTxnCount();
            node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 1);
            try (
                    Path path = new Path();
                    MemoryCMR txnMem = Vm.getCMRInstance();
                    BlockFileReader reader = new BlockFileReader(configuration);
                    WalEventReader walEventReader = new WalEventReader(configuration);
                    BlockFileWriter stateWriter = new BlockFileWriter(configuration.getFilesFacade(), configuration.getCommitMode())
            ) {
                final TableToken tableToken = createTable(
                        new TableModel(configuration, "testReadMatViewStatePurgedParts", PartitionBy.YEAR)
                                .col("a", ColumnType.BYTE)
                                .timestamp("ts")
                                .wal()
                );
                final MatViewStateReader matViewStateReader = new MatViewStateReader();
                path.of(configuration.getDbRoot()).concat(tableToken.getDirName());
                final int tableLen = path.size();
                stateWriter.of(path.concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$());
                MatViewState.append(
                        Numbers.LONG_NULL,
                        7,
                        false,
                        null,
                        Numbers.LONG_NULL,
                        null,
                        -1,
                        Long.MIN_VALUE,
                        Numbers.LONG_NULL,
                        0,
                        stateWriter
                );
                try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                    TableWriter.Row row = walWriter.newRow(0);
                    row.putByte(0, (byte) 1);
                    row.append();
                    walWriter.commit();
                    row = walWriter.newRow(0);
                    row.putByte(0, (byte) 2);
                    row.append();
                    walWriter.commitMatView(42, 42, 42, 0, 1);
                    addColumn(walWriter, "c", ColumnType.INT);
                }

                // the part of the first transaction gone: the refresh commit gives the state, and the scan for an
                // unapplied view state event with the base table id ends at the deleted part
                removeTxnLogPart(path, tableLen, 0);
                assertTrue(WalUtils.readMatViewState(path.trimTo(tableLen), tableToken, configuration, txnMem, walEventReader, reader, matViewStateReader, -1));
                assertEquals(42, matViewStateReader.getLastRefreshBaseTxn());

                // the part of the refresh commit gone too, as the purge leaves it once the column change applied
                removeTxnLogPart(path, tableLen, 1);
                assertTrue(WalUtils.readMatViewState(path.trimTo(tableLen), tableToken, configuration, txnMem, walEventReader, reader, matViewStateReader, 3));
                assertEquals(7, matViewStateReader.getLastRefreshBaseTxn());
                assertTrue(WalUtils.readMatViewState(path.trimTo(tableLen), tableToken, configuration, txnMem, walEventReader, reader, matViewStateReader, -1));
                assertEquals(7, matViewStateReader.getLastRefreshBaseTxn());

                // without the state file there is no state to load
                path.trimTo(tableLen).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME);
                assertTrue(configuration.getFilesFacade().removeQuiet(path.$()));
                assertFalse(WalUtils.readMatViewState(path.trimTo(tableLen), tableToken, configuration, txnMem, walEventReader, reader, matViewStateReader, 3));
                assertFalse(WalUtils.readMatViewState(path.trimTo(tableLen), tableToken, configuration, txnMem, walEventReader, reader, matViewStateReader, -1));
            } finally {
                node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, chunkSizeOld);
            }
        });
    }

    @Test
    public void testReadMatViewStateTakesStateFileAtUnreadableTxnLogPart() throws Exception {
        // One transaction per txn-log part: 1 without view state, 2 the refresh commit of base txn 42 and 3 a column
        // added, and _mv.s holds base txn 7. A part that exists but cannot be opened, as one that the WAL purge job
        // deletes during the load, gives the state file's state, as a deleted part does.
        final AtomicBoolean isPartOpenFailArmed = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (isPartOpenFailArmed.get()
                        && Utf8s.containsAscii(name, "testReadMatViewStateUnreadablePart")
                        && Utf8s.endsWithAscii(name, TXNLOG_PARTS_DIR + Files.SEPARATOR + "1")) {
                    return -1;
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            final int chunkSizeOld = node1.getConfiguration().getDefaultSeqPartTxnCount();
            node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 1);
            try (
                    Path path = new Path();
                    MemoryCMR txnMem = Vm.getCMRInstance();
                    BlockFileReader reader = new BlockFileReader(configuration);
                    WalEventReader walEventReader = new WalEventReader(configuration);
                    BlockFileWriter stateWriter = new BlockFileWriter(configuration.getFilesFacade(), configuration.getCommitMode())
            ) {
                final TableToken tableToken = createTable(
                        new TableModel(configuration, "testReadMatViewStateUnreadablePart", PartitionBy.YEAR)
                                .col("a", ColumnType.BYTE)
                                .timestamp("ts")
                                .wal()
                );
                final MatViewStateReader matViewStateReader = new MatViewStateReader();
                path.of(configuration.getDbRoot()).concat(tableToken.getDirName());
                final int tableLen = path.size();
                stateWriter.of(path.concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$());
                MatViewState.append(
                        Numbers.LONG_NULL,
                        7,
                        false,
                        null,
                        Numbers.LONG_NULL,
                        null,
                        -1,
                        Long.MIN_VALUE,
                        Numbers.LONG_NULL,
                        0,
                        stateWriter
                );
                try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                    TableWriter.Row row = walWriter.newRow(0);
                    row.putByte(0, (byte) 1);
                    row.append();
                    walWriter.commit();
                    row = walWriter.newRow(0);
                    row.putByte(0, (byte) 2);
                    row.append();
                    walWriter.commitMatView(42, 42, 42, 0, 1);
                    addColumn(walWriter, "c", ColumnType.INT);
                }

                // the part of the refresh commit readable: the load passes the column change to the commit
                assertTrue(WalUtils.readMatViewState(path.trimTo(tableLen), tableToken, configuration, txnMem, walEventReader, reader, matViewStateReader, 3));
                assertEquals(42, matViewStateReader.getLastRefreshBaseTxn());

                isPartOpenFailArmed.set(true);
                assertTrue(WalUtils.readMatViewState(path.trimTo(tableLen), tableToken, configuration, txnMem, walEventReader, reader, matViewStateReader, 3));
                assertEquals(7, matViewStateReader.getLastRefreshBaseTxn());
                assertTrue(WalUtils.readMatViewState(path.trimTo(tableLen), tableToken, configuration, txnMem, walEventReader, reader, matViewStateReader, -1));
                assertEquals(7, matViewStateReader.getLastRefreshBaseTxn());
            } finally {
                node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, chunkSizeOld);
            }
        });
    }

    @Test
    public void testReadMatViewStateTakesAppliedEventBelowStructuralTxnsV1() throws Exception {
        assertMemoryLeak(() -> testReadMatViewStateTakesAppliedEventBelowStructuralTxns(0));
    }

    @Test
    public void testReadMatViewStateTakesAppliedEventBelowStructuralTxnsV2() throws Exception {
        assertMemoryLeak(() -> testReadMatViewStateTakesAppliedEventBelowStructuralTxns(2));
    }

    @Test
    public void testReadMatViewStateUnknownFormat() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = "testReadMatViewStateUnknownFormat";
            TableToken tableToken;
            TableModel model = new TableModel(configuration, tableName, PartitionBy.YEAR)
                    .col("a", ColumnType.BYTE)
                    .col("b", ColumnType.SYMBOL)
                    .timestamp("ts")
                    .wal();
            tableToken = createTable(model);

            try (Path path = new Path();
                 MemoryCMR txnMem = Vm.getCMRInstance();
                 MemoryCMARW txnLogMem = Vm.getCMARWInstance();
                 BlockFileReader reader = new BlockFileReader(configuration);
                 WalEventReader walEventReader = new WalEventReader(configuration)
            ) {
                MatViewStateReader matViewStateReader = new MatViewStateReader();
                path.of(configuration.getDbRoot()).concat(tableToken.getDirName());
                int tableLen = path.size();

                txnLogMem.smallFile(configuration.getFilesFacade(), path.concat(SEQ_DIR).concat(TXNLOG_FILE_NAME).$(), MemoryTag.MMAP_TX_LOG);
                txnLogMem.putInt(0, 3333);

                try {
                    WalUtils.readMatViewState(path.trimTo(tableLen), tableToken, configuration, txnMem, walEventReader, reader, matViewStateReader);
                    Assert.fail();
                } catch (UnsupportedOperationException e) {
                    TestUtils.assertContains(e.getMessage(), "Unsupported transaction log version: 3333");
                }
            }
        });
    }

    @Test
    public void testReadMatViewStateV1() throws Exception {
        assertMemoryLeak(() -> testReadMatViewState(0));
    }

    @Test
    public void testReadMatViewStateV2() throws Exception {
        assertMemoryLeak(() -> testReadMatViewState(2));
    }

    @Test
    public void testReadWalTxnDetailsBoundedByDeadline() throws Exception {
        // The lookahead pre-read in WalTxnDetails.readObservableTxnMeta normally tries
        // to fill the row budget by re-iterating loadTransactionDetails until it reaches
        // maxLookaheadRows or runs out of sequencer transactions. For tables with very
        // small commits this can spin for a long time on a large backlog, holding up
        // the apply worker before any commit happens. The deadline parameter caps how
        // much wall-clock time the lookahead loop is allowed to spend.
        final int batchSize = 3;
        final int totalTxns = 20;
        node1.setProperty(PropertyKey.CAIRO_WAL_APPLY_LOOK_AHEAD_TXN_COUNT, batchSize);
        // An adaptive block would make the look-ahead load a whole block past the deadline
        node1.setProperty(PropertyKey.CAIRO_WAL_APPLY_BLOCK_SIZE, 0);

        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("CREATE TABLE " + tableName + " (val INT, ts TIMESTAMP)" +
                    " TIMESTAMP(ts) PARTITION BY DAY WAL");
            TableToken tableToken = engine.verifyTableName(tableName);

            for (int i = 0; i < totalTxns; i++) {
                execute("INSERT INTO " + tableName + " VALUES (" + i +
                        ", '2024-01-01T00:00:" + String.format("%02d", i) + ".000000Z')");
            }

            // Freeze the test clock so the deadline check is fully deterministic.
            setCurrentMicros(1_000_000L);
            try (TableWriter writer = getWriter(tableToken)) {
                long applied = writer.getAppliedSeqTxn();

                // Deadline already at "now" so the do-while runs exactly one iteration of
                // size CAIRO_WAL_APPLY_LOOK_AHEAD_TXN_COUNT and then bails out.
                try (TransactionLogCursor cursor = engine.getTableSequencerAPI().getCursor(
                        tableToken, applied)) {
                    writer.readWalTxnDetails(cursor, currentMicros);
                }
                Assert.assertEquals(applied + batchSize, writer.getWalTnxDetails().getLastSeqTxn());

                // No deadline. The remaining txns load on top of the already-loaded prefix.
                try (TransactionLogCursor cursor = engine.getTableSequencerAPI().getCursor(
                        tableToken, applied)) {
                    writer.readWalTxnDetails(cursor, Long.MAX_VALUE);
                }
                Assert.assertEquals(applied + totalTxns, writer.getWalTnxDetails().getLastSeqTxn());
            }
        });
    }

    @Test
    public void testRemoveColumnRollsUncommittedRowsToNewSegment() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = testName.getMethodName();
            TableToken tableToken = createTable(testName.getMethodName());

            final String walName1, walName2;
            try (WalWriter walWriter1 = engine.getWalWriter(tableToken)) {
                try (WalWriter walWriter2 = engine.getWalWriter(tableToken)) {
                    walName1 = walWriter1.getWalName();
                    walName2 = walWriter2.getWalName();

                    TableWriter.Row row = walWriter1.newRow(0);
                    row.putByte(0, (byte) 1);
                    row.append();
                    walWriter1.commit();

                    row = walWriter2.newRow(0);
                    row.putByte(0, (byte) 10);
                    row.append();
                    walWriter2.commit();

                    row = walWriter2.newRow(0);
                    row.putByte(0, (byte) 100);
                    row.append();

                    removeColumn(walWriter1, "b");

                    walWriter2.commit();

                    row = walWriter1.newRow(0);
                    row.putByte(0, (byte) 110);
                    row.append();
                    walWriter1.commit();
                }
            }

            TableModel model = defaultModel(tableName);
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName1, 0, 1)) {
                assertEquals(3, reader.getColumnCount());
                assertEquals(walName1, reader.getWalName());
                assertEquals(tableName, reader.getTableName());
                assertEquals(1, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                assertTrue(cursor.hasNext());
                assertEquals(1, record.getByte(0));
                assertNull(record.getStrA(1));
                assertEquals(0, record.getRowId());
                assertFalse(cursor.hasNext());

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                final WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(1, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertFalse(eventCursor.hasNext());
            }
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName2, 0, 1)) {
                assertEquals(3, reader.getColumnCount());
                assertEquals(walName2, reader.getWalName());
                assertEquals(tableName, reader.getTableName());
                assertEquals(1, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                assertTrue(cursor.hasNext());
                assertEquals(10, record.getByte(0));
                assertNull(record.getStrA(1));
                assertEquals(0, record.getRowId());
                assertFalse(cursor.hasNext());

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                final WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(1, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertFalse(eventCursor.hasNext());
            }
            model = new TableModel(configuration, tableName, PartitionBy.NONE)
                    .col("a", ColumnType.BYTE)
                    .timestamp("ts")
                    .wal();
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName1, 1, 1)) {
                assertEquals(3, reader.getColumnCount());
                assertEquals(2, reader.getRealColumnCount());
                assertEquals(walName1, reader.getWalName());
                assertEquals(tableName, reader.getTableName());
                assertEquals(1, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                assertTrue(cursor.hasNext());
                assertEquals(110, record.getByte(0));
                assertEquals(0, record.getRowId());
                assertFalse(cursor.hasNext());

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                final WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(1, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertFalse(eventCursor.hasNext());
            }
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName2, 1, 1)) {
                assertEquals(3, reader.getColumnCount());
                assertEquals(2, reader.getRealColumnCount());
                assertEquals(walName2, reader.getWalName());
                assertEquals(tableName, reader.getTableName());
                assertEquals(1, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                assertTrue(cursor.hasNext());
                assertEquals(100, record.getByte(0));
                assertEquals(0, record.getRowId());
                assertFalse(cursor.hasNext());

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                final WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(1, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertFalse(eventCursor.hasNext());
            }
        });
    }

    @Test
    public void testRemovingColumnClosesSegment() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = testName.getMethodName();
            TableToken tableToken = createTable(testName.getMethodName());

            final String walName;
            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                walName = walWriter.getWalName();
                TableWriter.Row row = walWriter.newRow(0);
                row.putByte(0, (byte) 1);
                row.append();
                walWriter.commit();
                removeColumn(walWriter, "a");
            }

            TableModel model = defaultModel(tableName);
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName, 0, 1)) {
                assertEquals(3, reader.getColumnCount());
                assertEquals(walName, reader.getWalName());
                assertEquals(tableName, reader.getTableName());
                assertEquals(1, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                assertTrue(cursor.hasNext());
                assertEquals(1, record.getByte(0));
                assertNull(record.getStrA(1));
                assertEquals(0, record.getRowId());
                assertFalse(cursor.hasNext());

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                final WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(1, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertFalse(eventCursor.hasNext());
            }

            try {
                engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName, 1, 0);
                assertExceptionNoLeakCheck("Segment 1 should not exist");
            } catch (CairoException e) {
                TestUtils.assertContains(
                        e.getFlyweightMessage(), "could not open, file does not exist: " + engine.getConfiguration().getDbRoot() +
                                File.separatorChar + tableName + TableUtils.SYSTEM_TABLE_NAME_SUFFIX + "1" +
                                File.separatorChar + walName +
                                File.separatorChar + "1" +
                                File.separatorChar + TableUtils.META_FILE_NAME + "]"
                );
            }
        });
    }

    @Test
    public void testRemovingNonExistentColumn() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = testName.getMethodName();
            TableToken tableToken = createTable(testName.getMethodName());

            final String walName;
            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                walName = walWriter.getWalName();
                TableWriter.Row row = walWriter.newRow(0);
                row.putByte(0, (byte) 1);
                row.append();
                walWriter.commit();

                try {
                    removeColumn(walWriter, "noColLikeThis");
                    assertExceptionNoLeakCheck("Should not be able to remove non existent column");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getMessage(), "cannot remove, column does not exist [table=testRemovingNonExistentColumn, column=noColLikeThis]");
                }
                row = walWriter.newRow(0);
                row.putByte(0, (byte) 10);
                row.append();

                walWriter.commit();
            }

            TableModel model = defaultModel(tableName);
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName, 0, 2)) {
                assertEquals(3, reader.getColumnCount());
                assertEquals(walName, reader.getWalName());
                assertEquals(tableName, reader.getTableName());
                assertEquals(2, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                assertTrue(cursor.hasNext());
                assertEquals(1, record.getByte(0));
                assertNull(record.getStrA(1));
                assertEquals(0, record.getRowId());
                assertTrue(cursor.hasNext());
                assertEquals(10, record.getByte(0));
                assertNull(record.getStrA(1));
                assertEquals(1, record.getRowId());
                assertFalse(cursor.hasNext());

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(1, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertTrue(eventCursor.hasNext());
                assertEquals(1, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                dataInfo = eventCursor.getDataInfo();
                assertEquals(1, dataInfo.getStartRowID());
                assertEquals(2, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertFalse(eventCursor.hasNext());
            }
        });
    }

    @Test
    public void testWalReaderSymbolKeyMissUsesNotFoundSentinel() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = testName.getMethodName();
            final TableToken tableToken = createTable(
                    new TableModel(configuration, tableName, PartitionBy.YEAR)
                            .col("s", ColumnType.SYMBOL)
                            .timestamp("ts")
                            .wal()
            );

            final String walName;
            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                walName = walWriter.getWalName();

                TableWriter.Row row = walWriter.newRow(0);
                row.putSym(0, "present");
                row.append();

                row = walWriter.newRow(1);
                row.putSym(0, null);
                row.append();
                walWriter.commit();
            }

            try (WalReader reader = engine.getWalReader(
                    sqlExecutionContext.getSecurityContext(),
                    tableToken,
                    walName,
                    0,
                    2
            )) {
                final int symbolCount = reader.getSymbolCount(0);
                Assert.assertEquals(1, symbolCount);
                Assert.assertEquals(0, reader.getSymbolKey(0, "present", symbolCount));
                Assert.assertEquals(VALUE_NOT_FOUND, reader.getSymbolKey(0, "missing", symbolCount));
            }
        });
    }

    @Test
    public void testWalReaderIncrementalSymbolMapsMatchFullRebuild() throws Exception {
        // A same-segment rebind (the live-view drain re-opens one segment per base
        // commit) must fold ONLY newly-appended events into the symbol maps instead of
        // clearing and rescanning the whole event history each time. This asserts two
        // things: (1) the incrementally-maintained maps resolve every symbol key
        // identically to a from-scratch full rebuild (correctness), and (2) the
        // incremental reader folds each DATA record exactly once across N rebinds while
        // the naive per-bind full rebuild re-folds 1+2+...+N records (the quadratic the
        // fix removes).
        assertMemoryLeak(() -> {
            final String tableName = testName.getMethodName();
            final TableToken tableToken = createTable(
                    new TableModel(configuration, tableName, PartitionBy.YEAR)
                            .col("s1", ColumnType.SYMBOL)
                            .col("s2", ColumnType.SYMBOL)
                            .timestamp("ts")
                            .wal()
            );

            final int commits = 8;
            try (
                    WalWriter walWriter = engine.getWalWriter(tableToken);
                    WalReader incReader = new WalReader(engine.getConfiguration())
            ) {
                final String walName = walWriter.getWalName();
                long fullFoldTotal = 0;
                long rowCount = 0;
                for (int c = 0; c < commits; c++) {
                    // Each commit reuses a shared symbol, adds a fresh symbol, and leaves
                    // s2 null until commit 3 (a first-seen-mid-segment symbol column).
                    TableWriter.Row row = walWriter.newRow(c);
                    row.putSym(0, "shared");
                    row.putSym(1, c >= 3 ? "vshared" : null);
                    row.append();
                    row = walWriter.newRow(c);
                    row.putSym(0, "s1_" + c);
                    row.putSym(1, c >= 3 ? ("v" + c) : null);
                    row.append();
                    walWriter.commit();
                    rowCount += 2;

                    // Incremental rebind on the same reader instance (same segment 0,
                    // growing rowCount) - after the first bind this folds only new events.
                    incReader.of(tableToken, walName, 0, rowCount);
                    // Full-rebuild oracle: a fresh reader always clears + full-walks.
                    try (WalReader fullReader = new WalReader(engine.getConfiguration())) {
                        fullReader.of(tableToken, walName, 0, rowCount);
                        fullFoldTotal += fullReader.getSymbolMapFoldedRecords();
                        assertSameSymbolResolution(incReader, fullReader, 0);
                        assertSameSymbolResolution(incReader, fullReader, 1);
                    }
                }
                // Incremental: each of the `commits` DATA records folded exactly once.
                Assert.assertEquals(commits, incReader.getSymbolMapFoldedRecords());
                // Naive per-bind full rebuild: re-folds every present record each time.
                Assert.assertEquals((long) commits * (commits + 1) / 2, fullFoldTotal);
            }
        });
    }

    @Test
    public void testRemovingSymbolColumn() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = testName.getMethodName();
            TableToken tableToken;
            TableModel model = new TableModel(configuration, tableName, PartitionBy.YEAR)
                    .col("a", ColumnType.INT)
                    .col("b", ColumnType.SYMBOL)
                    .col("c", ColumnType.SYMBOL)
                    .timestamp("ts")
                    .wal();
            tableToken = createTable(model);

            final String walName;
            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                walName = walWriter.getWalName();
                TableWriter.Row row = walWriter.newRow(0);
                row.putInt(0, 12);
                row.putSym(1, "symb");
                row.putSym(2, "symc");
                row.append();
                walWriter.commit();

                removeColumn(walWriter, "b");

                row = walWriter.newRow(0);
                row.putInt(0, 133);
                try {
                    row.putSym(1, "anything");
                    assertExceptionNoLeakCheck("UnsupportedOperationException expected");
                } catch (UnsupportedOperationException ignore) {
                }
                try {
                    TestUtils.putUtf8(row, "Щось", 1, true);
                    assertExceptionNoLeakCheck("UnsupportedOperationException expected");
                } catch (UnsupportedOperationException ignore) {
                }

                TestUtils.putUtf8(row, "Таке-Сяке", 2, true);
                row.append();
                walWriter.commit();
            }

            model = new TableModel(configuration, tableName, PartitionBy.NONE)
                    .col("a", ColumnType.INT)
                    .col("b", ColumnType.SYMBOL)
                    .col("c", ColumnType.SYMBOL)
                    .timestamp("ts");
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName, 0, 1)) {
                assertEquals(4, reader.getColumnCount());
                assertEquals(walName, reader.getWalName());
                assertEquals(tableName, reader.getTableName());
                assertEquals(1, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                assertTrue(cursor.hasNext());
                assertEquals(12, record.getInt(0));
                TestUtils.assertEquals("symb", record.getSymA(1));
                TestUtils.assertEquals("symc", record.getSymA(2));
                assertEquals(0, record.getRowId());
                assertFalse(cursor.hasNext());

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                final WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(1, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());

                SymbolMapDiff symbolMapDiff = dataInfo.nextSymbolMapDiff();
                assertEquals(1, symbolMapDiff.getColumnIndex());
                int expectedKey = 0;
                SymbolMapDiffEntry entry;
                while ((entry = symbolMapDiff.nextEntry()) != null) {
                    assertEquals(expectedKey, entry.getKey());
                    assertEquals("symb", entry.getSymbol().toString());
                    expectedKey++;
                }
                assertEquals(1, expectedKey);
                symbolMapDiff = dataInfo.nextSymbolMapDiff();
                assertEquals(2, symbolMapDiff.getColumnIndex());
                expectedKey = 0;
                while ((entry = symbolMapDiff.nextEntry()) != null) {
                    assertEquals(expectedKey, entry.getKey());
                    assertEquals("symc", entry.getSymbol().toString());
                    expectedKey++;
                }
                assertEquals(1, expectedKey);
                assertNull(dataInfo.nextSymbolMapDiff());

                assertFalse(eventCursor.hasNext());
            }
            model = new TableModel(configuration, tableName, PartitionBy.NONE)
                    .col("a", ColumnType.INT)
                    .col("c", ColumnType.SYMBOL)
                    .timestamp("ts");
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName, 1, 1)) {
                assertEquals(4, reader.getColumnCount());
                assertEquals(walName, reader.getWalName());
                assertEquals(tableName, reader.getTableName());
                assertEquals(1, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                assertTrue(cursor.hasNext());
                assertEquals(133, record.getInt(0));
                TestUtils.assertEquals("Таке-Сяке", record.getSymA(2));
                assertEquals(0, record.getRowId());
                assertFalse(cursor.hasNext());

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                final WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(1, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                SymbolMapDiff symbolMapDiff = dataInfo.nextSymbolMapDiff();
                assertEquals(1, symbolMapDiff.getRecordCount());
                assertEquals(2, symbolMapDiff.getColumnIndex());
                assertEquals(0, symbolMapDiff.getCleanSymbolCount());

                assertFalse(eventCursor.hasNext());
            }
        });
    }

    @Test
    public void testRenameColumnRollsUncommittedRowsToNewSegment() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = testName.getMethodName();
            TableToken tableToken = createTable(testName.getMethodName());

            final String walName1, walName2;
            try (WalWriter walWriter1 = engine.getWalWriter(tableToken)) {
                try (WalWriter walWriter2 = engine.getWalWriter(tableToken)) {
                    walName1 = walWriter1.getWalName();
                    walName2 = walWriter2.getWalName();

                    TableWriter.Row row = walWriter1.newRow();
                    row.putByte(0, (byte) 1);
                    row.append();
                    walWriter1.commit();

                    row = walWriter2.newRow();
                    row.putByte(0, (byte) 10);
                    row.append();
                    walWriter2.commit();

                    row = walWriter2.newRow();
                    row.putByte(0, (byte) 100);
                    row.append();

                    renameColumn(walWriter1);

                    walWriter2.commit();

                    row = walWriter1.newRow();
                    row.putByte(0, (byte) 110);
                    row.append();
                    walWriter1.commit();
                }
            }

            TableModel model = defaultModel(tableName);
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName1, 0, 1)) {
                assertEquals(3, reader.getColumnCount());
                assertEquals(walName1, reader.getWalName());
                assertEquals(tableName, reader.getTableName());
                assertEquals(1, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                assertTrue(cursor.hasNext());
                assertEquals(1, record.getByte(0));
                assertNull(record.getStrA(1));
                assertEquals(0, record.getRowId());
                assertFalse(cursor.hasNext());

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                final WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(1, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertFalse(eventCursor.hasNext());
            }
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName2, 0, 1)) {
                assertEquals(3, reader.getColumnCount());
                assertEquals(walName2, reader.getWalName());
                assertEquals(tableName, reader.getTableName());
                assertEquals(1, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                assertTrue(cursor.hasNext());
                assertEquals(10, record.getByte(0));
                assertNull(record.getStrA(1));
                assertEquals(0, record.getRowId());
                assertFalse(cursor.hasNext());

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                final WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(1, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertFalse(eventCursor.hasNext());
            }
            model = new TableModel(configuration, tableName, PartitionBy.NONE)
                    .col("a", ColumnType.BYTE)
                    .col("c", ColumnType.STRING)
                    .timestamp("ts")
                    .wal();
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName1, 1, 1)) {
                assertEquals(3, reader.getColumnCount());
                assertEquals(walName1, reader.getWalName());
                assertEquals(tableName, reader.getTableName());
                assertEquals(1, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                assertTrue(cursor.hasNext());
                assertEquals(110, record.getByte(0));
                assertNull(record.getStrA(1));
                assertEquals(0, record.getRowId());
                assertFalse(cursor.hasNext());

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                final WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(1, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertFalse(eventCursor.hasNext());
            }
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName2, 1, 1)) {
                assertEquals(3, reader.getColumnCount());
                assertEquals(walName2, reader.getWalName());
                assertEquals(tableName, reader.getTableName());
                assertEquals(1, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                assertTrue(cursor.hasNext());
                assertEquals(100, record.getByte(0));
                assertNull(record.getStrA(1));
                assertEquals(0, record.getRowId());
                assertFalse(cursor.hasNext());

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                final WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(1, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertFalse(eventCursor.hasNext());
            }
        });
    }

    @Test
    public void testRollToNextSegment() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = testName.getMethodName();
            TableToken tableToken = createTable(testName.getMethodName());

            final String walName;
            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                walName = walWriter.getWalName();
                assertEquals(0, walWriter.getSegmentRowCount());
                TableWriter.Row row = walWriter.newRow(0);
                row.putByte(0, (byte) 1);
                row.append();
                assertEquals(1, walWriter.getSegmentRowCount());
                row = walWriter.newRow(0);
                row.putByte(0, (byte) 11);
                row.append();
                assertEquals(2, walWriter.getSegmentRowCount());

                walWriter.commit();
                walWriter.rollSegment();
                assertEquals(0, walWriter.getSegmentRowCount());
                row = walWriter.newRow(0);
                row.putByte(0, (byte) 112);
                row.append();
                walWriter.commit();
                assertEquals(1, walWriter.getSegmentRowCount());
            }

            TableModel model = defaultModel(tableName);
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName, 0, 2)) {
                assertEquals(3, reader.getColumnCount());
                assertEquals(walName, reader.getWalName());
                assertEquals(tableName, reader.getTableName());
                assertEquals(2, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                assertTrue(cursor.hasNext());
                assertEquals(1, record.getByte(0));
                assertNull(record.getStrA(1));
                assertEquals(0, record.getRowId());
                assertTrue(cursor.hasNext());
                assertEquals(11, record.getByte(0));
                assertNull(record.getStrA(1));
                assertEquals(1, record.getRowId());
                assertFalse(cursor.hasNext());

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                final WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(2, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());

                assertFalse(eventCursor.hasNext());
            }
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName, 1, 1)) {
                assertEquals(3, reader.getColumnCount());
                assertEquals(walName, reader.getWalName());
                assertEquals(tableName, reader.getTableName());
                assertEquals(1, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                assertTrue(cursor.hasNext());
                assertEquals(112, record.getByte(0));
                assertNull(record.getStrA(1));
                assertEquals(0, record.getRowId());
                assertFalse(cursor.hasNext());

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                final WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(1, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());

                assertFalse(eventCursor.hasNext());
            }

            try (Path path = new Path().of(configuration.getDbRoot())) {
                assertWalFileExist(path, tableToken, walName, 0, "_meta");
                assertWalFileExist(path, tableToken, walName, 0, "_event");
                assertWalFileExist(path, tableToken, walName, 0, "a.d");
                assertWalFileExist(path, tableToken, walName, 0, "b.d");
                assertWalFileExist(path, tableToken, walName, 0, "b.i");
                assertWalFileExist(path, tableToken, walName, 1, "_meta");
                assertWalFileExist(path, tableToken, walName, 1, "_event");
                assertWalFileExist(path, tableToken, walName, 1, "a.d");
                assertWalFileExist(path, tableToken, walName, 1, "b.d");
                assertWalFileExist(path, tableToken, walName, 1, "b.i");
            }
        });
    }

    public void testRolloverSegmentSize(int colType, boolean colNeedsIndex, long bytesPerRow, long additionalBytesPerTxn, Consumer<TableWriter.Row> valueInserter) throws Exception {
        try {
            assertMemoryLeak(() -> {
                final String tableName = testName.getMethodName();
                final TableToken tableToken;
                TableModel model = new TableModel(configuration, tableName, PartitionBy.DAY)
                        .col("a", colType)
                        .timestamp("ts")
                        .wal();
                tableToken = createTable(model);

                final long rolloverSize = 1024;
                // 1 KiB
                node1.setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_SIZE, rolloverSize);

                final long eventsBytesPerTxn = 50 + additionalBytesPerTxn;
                final long eventsHeader = 12;  // number of bytes in the events file header.
                final long txnCount = 3;  // number of `.commit()` calls in this test.

                // The maximum number of rows we can insert before we trigger the size-based rollover.
                // If the col needs an index, we need to remove this from the size count.
                final long nonBreachRowCount = (
                        rolloverSize
                                - (colNeedsIndex ? 8 : 0)
                                - eventsHeader
                                - (eventsBytesPerTxn * txnCount)
                ) / bytesPerRow;

                long timestamp = 1_694_590_000_000_000L;

                try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                    // Insert the one less than the maximum number of rows to cause a roll-over at the next row.
                    for (long rowIndex = 0; rowIndex < (nonBreachRowCount - 1); ++rowIndex, timestamp += 1000) {
                        final TableWriter.Row row = walWriter.newRow(timestamp);
                        valueInserter.accept(row);
                        row.append();
                    }
                    walWriter.commit();

                    assertWalExistence(true, tableName, 1);
                    assertSegmentExistence(true, tableName, 1, 0);
                    assertSegmentExistence(false, tableName, 1, 1);

                    // Inserting the next row is still within limit: Will not roll over.
                    {
                        final TableWriter.Row row = walWriter.newRow(timestamp);
                        valueInserter.accept(row);
                        row.append();
                        timestamp += 1000;
                    }
                    walWriter.commit();

                    assertSegmentExistence(false, tableName, 1, 1);

                    // We're now over the limit, but the logic is to roll over the row _after_ this one.
                    {
                        final TableWriter.Row row = walWriter.newRow(timestamp);
                        valueInserter.accept(row);
                        row.append();
                        timestamp += 1000;
                    }
                    walWriter.commit();

                    assertSegmentExistence(false, tableName, 1, 1);

                    // finally, a row rolled over.
                    {
                        final TableWriter.Row row = walWriter.newRow(timestamp);
                        valueInserter.accept(row);
                        row.append();
                    }
                    walWriter.commit();

                    assertSegmentExistence(true, tableName, 1, 1);
                }
            });
        } finally {
            node1.setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_SIZE, 0);
        }
    }

    @Test
    public void testRolloverSegmentSizeInt() throws Exception {
        // Size of all columns per row: 4 bytes for INT, 16 bytes for timestamp (8 bytes index + 8 bytes timestamp).
        final long bytesPerRow = 4 + 16;
        final AtomicInteger value = new AtomicInteger();
        testRolloverSegmentSize(ColumnType.INT, false, bytesPerRow, 0, (row) -> row.putInt(0, value.getAndIncrement()));
    }

    @Test
    public void testRolloverSegmentSizeStr() throws Exception {
        // NB. All our test strings are unique 3 chars. This gives us fixed sizes per row.
        //
        // Size of all columns per row:
        //   * 8 bytes for the string index column (secondary column).
        //   * 10 bytes data column (primary column):
        //       * 6 bytes payload (because utf-16).
        //       * 4 bytes len prefix.
        //   * 16 bytes for timestamp (8 bytes index + 8 bytes timestamp).
        final long bytesPerRow = 8 + 10 + 16;
        final AtomicInteger value = new AtomicInteger();
        testRolloverSegmentSize(
                ColumnType.STRING, true, bytesPerRow, 0, (row) -> {
                    final String formatted = String.format("%03d", value.getAndIncrement());
                    row.putStr(0, formatted);
                }
        );
    }

    @Test
    public void testRolloverSegmentSizeSymbol() throws Exception {
        // NB. All our test strings are unique 3 chars. This gives us fixed sizes per row.
        //
        // Size of all columns per row:
        //   * 4 bytes for the symbol index column (primary column):
        //   * 14 bytes in the events file:
        //       * 4 bytes for symbol index value.
        //       * 4 bytes len prefix.
        //       * 6 bytes payload (because utf-16).
        final long bytesPerRow = 4 + 14 + 16;

        // Overhead to track symbols per txn (per symbol column, in actual fact - but we only have one).
        final long additionalBytesPerTxn = 17;
        final AtomicInteger value = new AtomicInteger();
        testRolloverSegmentSize(
                ColumnType.SYMBOL, false, bytesPerRow, additionalBytesPerTxn, (row) -> {
                    final String formatted = String.format("%03d", value.getAndIncrement());
                    row.putSym(0, formatted);
                }
        );
    }

    @Test
    public void testSameWalAfterEngineCleared() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = testName.getMethodName();
            TableToken tableToken = createTable(testName.getMethodName());

            String wal1Name;
            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                wal1Name = walWriter.getWalName();
                for (int i = 0; i < 18; i++) {
                    TableWriter.Row row = walWriter.newRow(0);
                    row.putByte(0, (byte) i);
                    row.append();
                }
                walWriter.commit();
                for (int i = 0; i < 6; i++) {
                    TableWriter.Row row = walWriter.newRow(0);
                    row.putByte(0, (byte) i);
                    row.append();
                }
                walWriter.commit();
                walWriter.commit(); //should not create new txn, this is noop
                walWriter.commit(); //should not create new txn, this is noop
                for (int i = 0; i < 20; i++) {
                    TableWriter.Row row = walWriter.newRow(0);
                    row.putByte(0, (byte) i);
                    row.append();
                }
                walWriter.commit();
                walWriter.rollSegment();
                for (int i = 0; i < 7; i++) {
                    TableWriter.Row row = walWriter.newRow(0);
                    row.putByte(0, (byte) i);
                    row.append();
                }
                walWriter.commit();
            }

            engine.clear();

            String wal2Name;
            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                wal2Name = walWriter.getWalName();
                for (int i = 0; i < 18; i++) {
                    TableWriter.Row row = walWriter.newRow(0);
                    row.putByte(0, (byte) i);
                    row.append();
                }
                walWriter.commit();
                for (int i = 0; i < 6; i++) {
                    TableWriter.Row row = walWriter.newRow(0);
                    row.putByte(0, (byte) i);
                    row.append();
                }
                walWriter.commit();
                walWriter.commit(); //should not create new txn, this is noop
                walWriter.commit(); //should not create new txn, this is noop
                for (int i = 0; i < 10; i++) {
                    TableWriter.Row row = walWriter.newRow(0);
                    row.putByte(0, (byte) i);
                    row.append();
                }
                walWriter.commit();
                walWriter.rollSegment();
                for (int i = 0; i < 7; i++) {
                    TableWriter.Row row = walWriter.newRow(0);
                    row.putByte(0, (byte) i);
                    row.append();
                }
                walWriter.commit();
            }

            TableModel model = defaultModel(tableName);
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, wal1Name, 0, 44)) {
                assertEquals(3, reader.getColumnCount());
                assertEquals(wal1Name, reader.getWalName());
                assertEquals(tableName, reader.getTableName());
                assertEquals(44, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                int i = 0;
                while (cursor.hasNext()) {
                    assertEquals(i > 23 ? i - 24 : (i > 17 ? i - 18 : i), record.getByte(0));
                    assertNull(record.getStrA(1));
                    assertEquals(i, record.getRowId());
                    i++;
                }
                assertEquals(44, i);

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(18, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertTrue(eventCursor.hasNext());
                assertEquals(1, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                dataInfo = eventCursor.getDataInfo();
                assertEquals(18, dataInfo.getStartRowID());
                assertEquals(24, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertTrue(eventCursor.hasNext());
                assertEquals(2, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                dataInfo = eventCursor.getDataInfo();
                assertEquals(24, dataInfo.getStartRowID());
                assertEquals(44, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertFalse(eventCursor.hasNext());
            }
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, wal1Name, 1, 7)) {
                assertEquals(3, reader.getColumnCount());
                assertEquals(wal1Name, reader.getWalName());
                assertEquals(tableName, reader.getTableName());
                assertEquals(7, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                int i = 0;
                while (cursor.hasNext()) {
                    assertEquals(i, record.getByte(0));
                    assertNull(record.getStrA(1));
                    assertEquals(i, record.getRowId());
                    i++;
                }
                assertEquals(7, i);

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                final WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(7, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertFalse(eventCursor.hasNext());
            }
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, wal2Name, 0, 34)) {
                assertEquals(3, reader.getColumnCount());
                assertEquals(wal2Name, reader.getWalName());
                assertEquals(tableName, reader.getTableName());
                assertEquals(34, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                int i = 0;
                while (cursor.hasNext()) {
                    assertEquals(i > 23 ? i - 24 : (i > 17 ? i - 18 : i), record.getByte(0));
                    assertNull(record.getStrA(1));
                    assertEquals(i, record.getRowId());
                    i++;
                }
                assertEquals(34, i);

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(18, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertTrue(eventCursor.hasNext());
                assertEquals(1, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                dataInfo = eventCursor.getDataInfo();
                assertEquals(18, dataInfo.getStartRowID());
                assertEquals(24, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertTrue(eventCursor.hasNext());
                assertEquals(2, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                dataInfo = eventCursor.getDataInfo();
                assertEquals(24, dataInfo.getStartRowID());
                assertEquals(34, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertFalse(eventCursor.hasNext());
            }
            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, wal2Name, 1, 7)) {
                assertEquals(3, reader.getColumnCount());
                assertEquals(wal2Name, reader.getWalName());
                assertEquals(tableName, reader.getTableName());
                assertEquals(7, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                int i = 0;
                while (cursor.hasNext()) {
                    assertEquals(i, record.getByte(0));
                    assertNull(record.getStrA(1));
                    assertEquals(i, record.getRowId());
                    i++;
                }
                assertEquals(7, i);

                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                final WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(7, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertFalse(eventCursor.hasNext());
            }
        });
    }

    /**
     * The rollback keeps the rows appended between the two marks.
     */
    @Test
    public void testSavepointMarkedAgainReplacesEarlierMark() throws Exception {
        setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 10);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (WalWriter w = engine.getWalWriter(engine.verifyTableName("t"))) {
                appendSavepointRow(w, 1, 1_000_000L);
                w.markSavepoint();
                appendSavepointRow(w, 2, 2_000_000L);
                w.markSavepoint();
                appendSavepointRow(w, 91, 9_000_000L);
                w.rollbackToSavepoint();
                Assert.assertEquals(2, w.getUncommittedRowCount());
                appendSavepointRow(w, 3, 3_000_000L);
                w.commit();
            }
            drainWalQueue();
            assertQuery("SELECT minTimestamp, maxTimestamp, rowCount FROM wal_transactions('t')")
                    .noRandomAccess()
                    .returns("""
                            minTimestamp\tmaxTimestamp\trowCount
                            1970-01-01T00:00:01.000000Z\t1970-01-01T00:00:03.000000Z\t3
                            """);
            assertQuery("SELECT v, ts FROM t").expectSize().timestamp("ts").returns("""
                    v\tts
                    1\t1970-01-01T00:00:01.000000Z
                    2\t1970-01-01T00:00:02.000000Z
                    3\t1970-01-01T00:00:03.000000Z
                    """);
        });
    }

    /**
     * A started, unappended row's timestamp and value go too: the next row takes its own slot, with nulls.
     */
    @Test
    public void testSavepointRollbackDropsStartedRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (WalWriter w = engine.getWalWriter(engine.verifyTableName("t"))) {
                appendSavepointRow(w, 1, 1_000_000L);
                w.markSavepoint();
                w.newRow(2_000_000L).putInt(0, 99);
                w.rollbackToSavepoint();
                Assert.assertEquals(1, w.getUncommittedRowCount());
                w.newRow(3_000_000L).append();
                w.commit();
            }
            drainWalQueue();
            assertQuery("SELECT v, ts FROM t").expectSize().timestamp("ts").returns("""
                    v\tts
                    1\t1970-01-01T00:00:01.000000Z
                    null\t1970-01-01T00:00:03.000000Z
                    """);
        });
    }

    /**
     * The rollback cannot remap an earlier page: the writer refuses a second rollback and commits nothing.
     */
    @Test
    public void testSavepointRollbackFailureDistressesWriter() throws Exception {
        final long pageSize = 16_384;
        setProperty(PropertyKey.CAIRO_WAL_WRITER_DATA_APPEND_PAGE_SIZE, pageSize);
        final AtomicBoolean isMmapFailing = new AtomicBoolean();
        final AtomicInteger failedMmaps = new AtomicInteger();
        ff = new TestFilesFacadeImpl() {
            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (isMmapFailing.compareAndSet(true, false)) {
                    failedMmaps.incrementAndGet();
                    return FilesFacade.MAP_FAILED;
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }
        };
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("t");
            try (WalWriter w = engine.getWalWriter(token)) {
                appendSavepointRow(w, 1, 1_000_000L);
                w.markSavepoint();
                // The designated timestamp column crosses onto later pages: the rollback to row
                // 1 maps its first page again.
                for (int i = 0, n = rowsCrossingAppendPages(pageSize); i < n; i++) {
                    appendSavepointRow(w, 100 + i, 2_000_000L + i);
                }
                isMmapFailing.set(true);
                try {
                    w.rollbackToSavepoint();
                    Assert.fail("the rollback must fail");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "could not mmap");
                }
                Assert.assertEquals("test setup: the rewind must map a page", 1, failedMmaps.get());
                Assert.assertTrue(w.isDistressed());
                try {
                    w.rollbackToSavepoint();
                    Assert.fail("a distressed writer must refuse the rollback");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "WAL writer is distressed");
                }
                Assert.assertEquals("the refusal does no I/O", 1, failedMmaps.get());
            }
            try (WalWriter w = engine.getWalWriter(token)) {
                appendSavepointRow(w, 7, 7_000_000L);
                w.commit();
            }
            drainWalQueue();
            assertQuery("SELECT v, ts FROM t").expectSize().timestamp("ts").returns("""
                    v\tts
                    7\t1970-01-01T00:00:07.000000Z
                    """);
        });
    }

    /**
     * The writer stays as it was: the columnar write completes and its rows commit.
     */
    @Test
    public void testSavepointRollbackRefusedDuringColumnarWrite() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (WalWriter w = engine.getWalWriter(engine.verifyTableName("t"))) {
                appendSavepointRow(w, 1, 1_000_000L);
                w.markSavepoint();
                final ColumnarRowAppender appender = w.getColumnarRowAppender();
                appender.beginColumnarWrite(2);
                w.putServerAssignedTimestampColumnar(2, 2_000_000L);
                try {
                    w.rollbackToSavepoint();
                    Assert.fail("the rollback must refuse a columnar write in progress");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "cannot rollback to savepoint during columnar write");
                }
                Assert.assertTrue(w.isInColumnarWrite());
                Assert.assertFalse(w.isDistressed());
                appender.endColumnarWrite(2_000_000L, 2_000_000L, false);
                Assert.assertEquals(3, w.getUncommittedRowCount());
                w.commit();
            }
            drainWalQueue();
            assertQuery("SELECT v, ts FROM t").expectSize().timestamp("ts").returns("""
                    v\tts
                    1\t1970-01-01T00:00:01.000000Z
                    null\t1970-01-01T00:00:02.000000Z
                    null\t1970-01-01T00:00:02.000000Z
                    """);
        });
    }

    /**
     * Rows before the mark are out of order and the rolled back row is not: the flag stays, the table reads sorted.
     */
    @Test
    public void testSavepointRollbackRestoresOutOfOrderOfRowsBeforeMark() throws Exception {
        setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 10);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("t");
            final String walName;
            final int segmentId;
            try (WalWriter w = engine.getWalWriter(token)) {
                walName = w.getWalName();
                segmentId = w.getSegmentId();
                appendSavepointRow(w, 2, 3_000_000L);
                appendSavepointRow(w, 1, 2_000_000L);
                w.markSavepoint();
                appendSavepointRow(w, 91, 9_000_000L);
                w.rollbackToSavepoint();
                appendSavepointRow(w, 3, 4_000_000L);
                w.commit();
            }
            assertWalEventOutOfOrder(token, walName, segmentId, 3, true);
            drainWalQueue();
            assertQuery("SELECT minTimestamp, maxTimestamp, rowCount FROM wal_transactions('t')")
                    .noRandomAccess()
                    .returns("""
                            minTimestamp\tmaxTimestamp\trowCount
                            1970-01-01T00:00:02.000000Z\t1970-01-01T00:00:04.000000Z\t3
                            """);
            assertQuery("SELECT v, ts FROM t").expectSize().timestamp("ts").returns("""
                    v\tts
                    1\t1970-01-01T00:00:02.000000Z
                    2\t1970-01-01T00:00:03.000000Z
                    3\t1970-01-01T00:00:04.000000Z
                    """);
        });
    }

    /**
     * Rows after the mark widen the bounds and break the order; the rollback restores both, or does nothing.
     */
    @Test
    public void testSavepointRollbackRestoresTransactionBounds() throws Exception {
        setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 10);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("t");
            final String walName;
            final int segmentId;
            try (WalWriter w = engine.getWalWriter(token)) {
                walName = w.getWalName();
                segmentId = w.getSegmentId();
                appendSavepointRow(w, 1, 2_000_000L);
                appendSavepointRow(w, 2, 3_000_000L);
                w.markSavepoint();
                appendSavepointRow(w, 91, 9_000_000L);
                appendSavepointRow(w, 92, 1_000_000L);
                Assert.assertEquals(4, w.getUncommittedRowCount());
                w.rollbackToSavepoint();
                Assert.assertEquals(2, w.getUncommittedRowCount());
                w.rollbackToSavepoint();
                Assert.assertEquals("nothing appended since the mark", 2, w.getUncommittedRowCount());
                appendSavepointRow(w, 3, 4_000_000L);
                w.commit();
            }
            assertWalEventOutOfOrder(token, walName, segmentId, 3, false);
            drainWalQueue();
            assertQuery("SELECT minTimestamp, maxTimestamp, rowCount FROM wal_transactions('t')")
                    .noRandomAccess()
                    .returns("""
                            minTimestamp\tmaxTimestamp\trowCount
                            1970-01-01T00:00:02.000000Z\t1970-01-01T00:00:04.000000Z\t3
                            """);
            assertQuery("SELECT v, ts FROM t").expectSize().timestamp("ts").returns("""
                    v\tts
                    1\t1970-01-01T00:00:02.000000Z
                    2\t1970-01-01T00:00:03.000000Z
                    3\t1970-01-01T00:00:04.000000Z
                    """);
        });
    }

    /**
     * Fixed, timestamp, var-size and symbol columns, with rolled back values longer than the rows around them.
     */
    @Test
    public void testSavepointRollbackRewindsEveryColumnType() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        i INT, vc VARCHAR, s STRING, bin BINARY, arr DOUBLE[], sym SYMBOL, l256 LONG256, u UUID, ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL""");
            final long bin = Unsafe.malloc(2, MemoryTag.NATIVE_DEFAULT);
            try (DirectArray array = new DirectArray(); WalWriter w = engine.getWalWriter(engine.verifyTableName("t"))) {
                appendEveryTypeRow(w, array, bin, 1, "v1-\u00e9\u20ac", 1_000_000L);
                appendEveryTypeRow(w, array, bin, 2, "v2-\u00e9\u20ac", 2_000_000L);
                w.markSavepoint();
                appendEveryTypeRow(w, array, bin, 91, "a rolled back VARCHAR too long to be inlined, 91", 3_000_000L);
                appendEveryTypeRow(w, array, bin, 92, "a rolled back VARCHAR too long to be inlined, 92", 4_000_000L);
                w.rollbackToSavepoint();
                appendEveryTypeRow(w, array, bin, 3, "v3-\u00e9\u20ac", 5_000_000L);
                final TableWriter.Row row = w.newRow(6_000_000L);
                row.putInt(0, 4);
                row.append();
                w.commit();
            } finally {
                Unsafe.free(bin, 2, MemoryTag.NATIVE_DEFAULT);
            }
            drainWalQueue();
            assertQuery("SELECT i, vc, s, base64(bin, 100) bin, arr, sym, l256, u, ts FROM t").expectSize().timestamp("ts").returns("""
                    i\tvc\ts\tbin\tarr\tsym\tl256\tu\tts
                    1\tv1-\u00e9\u20ac\ts1\tAQI=\t[1.0,1.5]\tsym1\t0x01000000000000000100000000000000010000000000000001\ta0eebc99-9c0b-4ef8-bb6d-6bb9bd380001\t1970-01-01T00:00:01.000000Z
                    2\tv2-\u00e9\u20ac\ts2\tAgM=\t[2.0,2.5]\tsym2\t0x02000000000000000200000000000000020000000000000002\ta0eebc99-9c0b-4ef8-bb6d-6bb9bd380002\t1970-01-01T00:00:02.000000Z
                    3\tv3-\u00e9\u20ac\ts3\tAwQ=\t[3.0,3.5]\tsym3\t0x03000000000000000300000000000000030000000000000003\ta0eebc99-9c0b-4ef8-bb6d-6bb9bd380003\t1970-01-01T00:00:05.000000Z
                    4\t\t\t\tnull\t\t\t\t1970-01-01T00:00:06.000000Z
                    """);
        });
    }

    /**
     * A mark of no rows with a segment roll pending: the savepoint counts from the transaction's start.
     */
    @Test
    public void testSavepointWithoutRowsSurvivesSegmentRoll() throws Exception {
        setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, 10);
        setProperty(PropertyKey.CAIRO_WAL_SEGMENT_ROLLOVER_ROW_COUNT, 2);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (WalWriter w = engine.getWalWriter(engine.verifyTableName("t"))) {
                appendSavepointRow(w, 1, 1_000_000L);
                appendSavepointRow(w, 2, 2_000_000L);
                // The segment reached the rollover row count: the next row rolls it.
                w.commit();
                final int segmentId = w.getSegmentId();
                w.markSavepoint();
                final ColumnarRowAppender appender = w.getColumnarRowAppender();
                appender.beginColumnarWrite(3);
                w.putServerAssignedTimestampColumnar(3, 5_000_000L);
                appender.endColumnarWrite(5_000_000L, 5_000_000L, false);
                Assert.assertEquals("test setup: the block must roll the segment", segmentId + 1, w.getSegmentId());
                Assert.assertEquals(3, w.getUncommittedRowCount());
                w.rollbackToSavepoint();
                Assert.assertEquals(0, w.getUncommittedRowCount());
                appendSavepointRow(w, 3, 3_000_000L);
                w.commit();
            }
            drainWalQueue();
            assertQuery("SELECT segmentId, minTimestamp, maxTimestamp, rowCount FROM wal_transactions('t')")
                    .noRandomAccess()
                    .returns("""
                            segmentId\tminTimestamp\tmaxTimestamp\trowCount
                            0\t1970-01-01T00:00:01.000000Z\t1970-01-01T00:00:02.000000Z\t2
                            1\t1970-01-01T00:00:03.000000Z\t1970-01-01T00:00:03.000000Z\t1
                            """);
            assertQuery("SELECT v, ts FROM t").expectSize().timestamp("ts").returns("""
                    v\tts
                    1\t1970-01-01T00:00:01.000000Z
                    2\t1970-01-01T00:00:02.000000Z
                    3\t1970-01-01T00:00:03.000000Z
                    """);
        });
    }

    @Test
    public void testSequencerFilesNotCached() throws Exception {
        AtomicInteger fdOpenCount = new AtomicInteger();
        AtomicInteger fdOpenNoCacheCount = new AtomicInteger();

        FilesFacade ff = new TestFilesFacadeImpl() {
            public long openRO(@NotNull LPSZ path) {
                long fd = super.openRO(path);
                if (Utf8s.containsAscii(path, WalUtils.WAL_NAME_BASE) || Utf8s.containsAscii(path, WalUtils.SEQ_DIR)) {
                    fdOpenCount.incrementAndGet();
                }

                return fd;
            }

            public long openRONoCache(@NotNull LPSZ path) {
                long fd = super.openRONoCache(path);
                if (Utf8s.containsAscii(path, WalUtils.WAL_NAME_BASE) || Utf8s.containsAscii(path, WalUtils.SEQ_DIR)) {
                    fdOpenNoCacheCount.incrementAndGet();
                }

                return fd;
            }
        };

        node1.setProperty(PropertyKey.CAIRO_WAL_MAX_SEGMENT_FILE_DESCRIPTORS_CACHE, 0);
        final String tableName = testName.getMethodName();

        assertMemoryLeak(ff, () -> {
            execute("create table " + tableName + " (ts timestamp) timestamp(ts) partition by day wal;");
            TableToken tt = engine.verifyTableName(tableName);

            engine.releaseInactive();

            // Keep _txnlog.meta.i open while replica is running to force it stying in fd cache.
            Path p = Path.getThreadLocal(root).concat(tt).concat(WalUtils.SEQ_DIR).concat(WalUtils.TXNLOG_FILE_NAME_META_INX);
            long fd = ff.openRO(p.$());
            Assert.assertTrue(fd > 0);
            Assert.assertEquals(1, fdOpenCount.get());

            for (int i = 0; i < 10; i++) {
                engine.execute("alter table " + tableName + " add column x" + i + " int;");
                engine.execute("insert into " + tableName + "(ts, x0) values ('2022-03-24', 1)");
            }

            drainWalQueue();

            assertQuery("select count() from " + tableName)
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\n10\n");
            ff.close(fd);

            Assert.assertEquals(1, fdOpenCount.get());
            Assert.assertTrue(fdOpenNoCacheCount.get() > 0);
        });

    }

    @Test
    public void testSymbolCapacityRebuildOnRollover() throws Exception {
        // Test that WAL writer correctly reopens symbol files when symbolTableNameTxn changes
        // due to a capacity rebuild on the main table. The key verification is that after
        // capacity rebuild, symbols can still be resolved (files were re-hardlinked correctly).
        assertMemoryLeak(() -> {
            final String tableName = "testSymCapRebuild";
            TableModel model = new TableModel(configuration, tableName, PartitionBy.YEAR)
                    .col("s", ColumnType.SYMBOL).symbolCapacity(4)  // Small initial capacity
                    .timestamp("ts")
                    .wal();
            TableToken tableToken = createTable(model);

            // Add symbols via first WAL writer to populate the table
            try (WalWriter walWriter = getWalWriter(tableName)) {
                for (int i = 0; i < 3; i++) {
                    TableWriter.Row row = walWriter.newRow(0);
                    row.putSym(0, "sym" + i);
                    row.append();
                }
                walWriter.commit();
            }

            drainWalQueue();

            // Open WAL writer - it starts with EmptySymbolMapReader (stale state)
            try (WalWriter walWriter = getWalWriter(tableName)) {
                // WAL writers always open with EmptySymbolMapReader, watermark is stale
                Assert.assertEquals(0, walWriter.getSymbolCountWatermark(0));
                Assert.assertTrue("Should start empty", walWriter.getSymbolMapReader(0) instanceof EmptySymbolMapReader);

                // First rollover - upgrades to real reader
                walWriter.rollSegment();

                Assert.assertFalse("Should be upgraded", walWriter.getSymbolMapReader(0) instanceof EmptySymbolMapReader);
                Assert.assertEquals(3, walWriter.getSymbolCountWatermark(0));

                // Verify symbols work before capacity change
                Assert.assertNotEquals(VALUE_NOT_FOUND, walWriter.getSymbolMapReader(0).keyOf("sym0"));

                // Now change capacity on the main table (while WAL writer is open with real reader)
                // This creates new symbol files with different txn in _cv
                try (TableWriter tableWriter = getWriter(tableToken)) {
                    tableWriter.changeSymbolCapacity("s", 64, AllowAllSecurityContext.INSTANCE);
                }

                // Second rollover - should detect new symbolTableNameTxn and re-hardlink files
                walWriter.rollSegment();

                // After second rollover, the reader should still be valid (re-hardlinked with new files)
                SymbolMapReader readerAfter = walWriter.getSymbolMapReader(0);
                Assert.assertFalse("Should still have real reader", readerAfter instanceof EmptySymbolMapReader);
                Assert.assertEquals(3, walWriter.getSymbolCountWatermark(0));

                // Verify symbols can still be resolved - this confirms files were re-hardlinked correctly
                Assert.assertNotEquals(VALUE_NOT_FOUND, readerAfter.keyOf("sym0"));
                Assert.assertNotEquals(VALUE_NOT_FOUND, readerAfter.keyOf("sym1"));
                Assert.assertNotEquals(VALUE_NOT_FOUND, readerAfter.keyOf("sym2"));
            }
        });
    }

    @Test
    public void testSymbolNullFlagResetOnRollover() throws Exception {
        // Test that symbolMapNullFlags is correctly reset on rollover when symbol column
        // stays empty. This prevents stale null flags from leaking into the WAL event stream.
        //
        // Real scenario: WAL writer has EmptySymbolMapReader but writes NULL to it,
        // which sets symbolMapNullFlags to true. On rollover, the flag should be reset
        // to false because the main table still has no symbols (EmptySymbolMapReader).
        assertMemoryLeak(() -> {
            final String tableName = "testSymNullFlag";
            TableModel model = new TableModel(configuration, tableName, PartitionBy.YEAR)
                    .col("s", ColumnType.SYMBOL)
                    .timestamp("ts")
                    .wal();
            createTable(model);

            try (WalWriter walWriter = getWalWriter(tableName)) {
                // Initially EmptySymbolMapReader - main table has no symbols
                Assert.assertTrue("Should start empty", walWriter.getSymbolMapReader(0) instanceof EmptySymbolMapReader);

                // Write NULL to symbol column - this sets symbolMapNullFlags to true
                // even though the reader is EmptySymbolMapReader
                TableWriter.Row row = walWriter.newRow(0);
                row.putSym(0, null);
                row.append();

                row = walWriter.newRow(1);
                row.putSym(0, "foo");
                row.append();

                walWriter.commit();

                // Note: NOT draining WAL queue - main table still has no symbols

                // Verify main table still has no symbols
                try (TableReader reader = engine.getReader(engine.verifyTableName(tableName))) {
                    Assert.assertEquals(0, reader.getSymbolMapReader(0).getSymbolCount());
                    Assert.assertFalse("Main table should have no NULLs yet", reader.getSymbolMapReader(0).containsNullValue());
                }

                // Roll segment - should reset symbolMapNullFlags to false
                // because main table still has EmptySymbolMapReader
                walWriter.rollSegment();

                // After rollover - but before WAL apply - the wal reader should have EmptySymbolMapReader
                // and null flag should be reset to false (not stale true)
                Assert.assertTrue("Should still be empty", walWriter.getSymbolMapReader(0) instanceof EmptySymbolMapReader);
                Assert.assertFalse("Null flag should be reset", walWriter.getSymbolMapReader(0).containsNullValue());


                // after WAL apply the table reader should see the symbols: both null and non-null
                drainWalQueue();
                try (TableReader reader = engine.getReader(engine.verifyTableName(tableName))) {
                    Assert.assertEquals(1, reader.getSymbolMapReader(0).getSymbolCount());
                    Assert.assertTrue("Main table should have no NULLs yet", reader.getSymbolMapReader(0).containsNullValue());
                }

                // the WAL writer should STILL not see the applied symbols - they will become visible only after a rollover
                Assert.assertTrue("Should still be empty", walWriter.getSymbolMapReader(0) instanceof EmptySymbolMapReader);
                Assert.assertFalse("Null flag should be reset", walWriter.getSymbolMapReader(0).containsNullValue());


                // now do a rollover -> after which the WAL writer should see committed and applied symbols
                // and null flag should be reset to false (not stale true)
                walWriter.rollSegment();
                Assert.assertFalse("Should NOT be empty", walWriter.getSymbolMapReader(0) instanceof EmptySymbolMapReader);
                Assert.assertTrue("Null flag should be reloaded", walWriter.getSymbolMapReader(0).containsNullValue());
                Assert.assertEquals(1, walWriter.getSymbolMapReader(0).getSymbolCount());
                Assert.assertEquals(1, walWriter.getSymbolCountWatermark(0));
            }
        });
    }

    @Test
    public void testSymbolNullValueOnRollover() throws Exception {
        // Test that null value flag is correctly refreshed on rollover
        // When symbols including null are added to the main table, the WAL writer should
        // see containsNullValue=true after rollover.
        assertMemoryLeak(() -> {
            final String tableName = "testSymNullVal";
            TableModel model = new TableModel(configuration, tableName, PartitionBy.YEAR)
                    .col("s", ColumnType.SYMBOL)
                    .timestamp("ts")
                    .wal();
            createTable(model);

            // Add symbols including explicit NULL via WAL writer
            try (WalWriter walWriter = getWalWriter(tableName)) {
                // Add regular symbol
                TableWriter.Row row1 = walWriter.newRow(0);
                row1.putSym(0, "sym1");
                row1.append();

                // Add NULL symbol - this sets the null flag in the symbol map
                TableWriter.Row row2 = walWriter.newRow(0);
                row2.putSym(0, null);
                row2.append();

                walWriter.commit();
            }

            drainWalQueue();

            // Open a new WAL writer - should pick up null flag on rollover
            try (WalWriter walWriter = getWalWriter(tableName)) {
                // Initial state - EmptySymbolMapReader which reports containsNullValue=false
                Assert.assertTrue("Should start empty", walWriter.getSymbolMapReader(0) instanceof EmptySymbolMapReader);
                Assert.assertFalse("Empty reader reports no null", walWriter.getSymbolMapReader(0).containsNullValue());

                // Trigger rollover
                walWriter.rollSegment();

                // After rollover - should have real reader with correct null flag
                SymbolMapReader reader = walWriter.getSymbolMapReader(0);
                Assert.assertFalse("Should be upgraded", reader instanceof EmptySymbolMapReader);
                Assert.assertTrue("Should detect null value", reader.containsNullValue());
                Assert.assertEquals(1, walWriter.getSymbolCountWatermark(0));  // Only "sym1", null doesn't count
            }
        });
    }

    /**
     * Tests symbol table behavior when same symbol is reused after cancel.
     * <p>
     * Current behavior: the symbol is cached in symbolMaps, so reusing it
     * returns the same key. Only one symbol entry is created.
     */
    @Test
    public void testSymbolReusedAfterCancel() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = "testSymbolReuse";
            TableModel model = new TableModel(configuration, tableName, PartitionBy.YEAR)
                    .col("s", ColumnType.SYMBOL)
                    .col("value", ColumnType.INT)
                    .timestamp("ts")
                    .wal();
            createTable(model);
            try (WalWriter walWriter = getWalWriter(tableName)) {
                // Row 1: Add symbol, then CANCEL
                TableWriter.Row row1 = walWriter.newRow(1_000_000L);
                row1.putSym(0, "reused_symbol");
                row1.putInt(1, 100);
                row1.cancel();

                // Row 2: Use SAME symbol, then COMMIT
                // This should find it in symbolMaps cache and reuse the key
                TableWriter.Row row2 = walWriter.newRow(2_000_000L);
                row2.putSym(0, "reused_symbol");  // Should get same key from cache
                row2.putInt(1, 200);
                row2.append();

                walWriter.commit();
            }

            // Apply WAL
            drainWalQueue();

            // Verify data
            assertQuery("select * from " + tableName)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            s\tvalue\tts
                            reused_symbol\t200\t1970-01-01T00:00:02.000000Z
                            """);

            // Check symbol table - only one symbol should exist (reused from cache)
            try (TableReader reader = getReader(tableName)) {
                SymbolMapReader symbolMapReader = reader.getSymbolMapReader(0);
                // Current behavior: symbol is cached, so reuse doesn't create duplicates
                assertEquals("Reused symbol should only appear once", 1, symbolMapReader.getSymbolCount());
                assertEquals("reused_symbol", symbolMapReader.valueOf(0).toString());
            }
        });
    }

    /**
     * Tests symbol table behavior with multiple cancelled rows.
     * <p>
     * Current behavior: all symbols (cancelled + committed) remain in the symbol table.
     * This is consistent with append-only symbol table design.
     */
    @Test
    public void testSymbolTableBehaviorMultipleCancels() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = "testSymbolMultiCancel";
            TableModel model = new TableModel(configuration, tableName, PartitionBy.YEAR)
                    .col("s", ColumnType.SYMBOL)
                    .col("value", ColumnType.INT)
                    .timestamp("ts")
                    .wal();
            createTable(model);
            try (WalWriter walWriter = getWalWriter(tableName)) {
                // Cancel 10 rows with unique symbols
                for (int i = 0; i < 10; i++) {
                    TableWriter.Row row = walWriter.newRow((i + 1) * 1_000_000L);
                    row.putSym(0, "cancelled_" + i);  // Each increments localSymbolIds
                    row.putInt(1, i);
                    row.cancel();  // localSymbolIds keeps incrementing!
                }

                // Now add one real row
                TableWriter.Row realRow = walWriter.newRow(100_000_000L);
                realRow.putSym(0, "real_symbol");  // Gets key 10 (keys 0-9 "wasted")
                realRow.putInt(1, 999);
                realRow.append();

                walWriter.commit();
            }

            // Apply WAL
            drainWalQueue();

            // Verify data
            assertQuery("select * from " + tableName)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            s\tvalue\tts
                            real_symbol\t999\t1970-01-01T00:01:40.000000Z
                            """);

            // Check symbol table - all 11 symbols should exist (10 cancelled + 1 committed)
            try (TableReader reader = getReader(tableName)) {
                SymbolMapReader symbolMapReader = reader.getSymbolMapReader(0);
                int symbolCount = symbolMapReader.getSymbolCount();

                // Current behavior: all symbols remain in the table
                // This is consistent with append-only symbol table design
                assertEquals("All symbols (cancelled + committed) should exist", 11, symbolCount);

                // The committed symbol should be at key 10
                assertEquals("real_symbol", symbolMapReader.valueOf(10).toString());
            }
        });
    }

    /**
     * Tests symbol table behavior when a row is cancelled after adding a new symbol.
     * <p>
     * Current behavior: cancelled symbols remain in the symbol table. This is consistent
     * with how QuestDB handles symbols in other scenarios (e.g., dropping partitions).
     * <p>
     * Scenario:
     * 1. Start row, add new symbol "sym_cancelled"
     * 2. Cancel row
     * 3. Start new row, add new symbol "sym_committed"
     * 4. Commit and apply WAL
     * 5. Verify both symbols exist in symbol table (even though only one has data)
     */
    @Test
    public void testSymbolTableBehaviorOnRowCancel() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = "testSymbolCancel";
            TableModel model = new TableModel(configuration, tableName, PartitionBy.YEAR)
                    .col("s", ColumnType.SYMBOL)
                    .col("value", ColumnType.INT)
                    .timestamp("ts")
                    .wal();
            createTable(model);

            try (WalWriter walWriter = getWalWriter(tableName)) {
                // Row 1: Add symbol, then CANCEL
                TableWriter.Row row1 = walWriter.newRow(1_000_000L);
                row1.putSym(0, "sym_cancelled");  // This increments localSymbolIds
                row1.putInt(1, 100);
                row1.cancel();  // Data rolled back, but localSymbolIds NOT reset!

                // Row 2: Add different symbol, then COMMIT
                TableWriter.Row row2 = walWriter.newRow(2_000_000L);
                row2.putSym(0, "sym_committed");  // Gets key 1 (key 0 was "used" by cancelled row)
                row2.putInt(1, 200);
                row2.append();

                walWriter.commit();
            }

            // Apply WAL to main table
            drainWalQueue();

            // Query the data - what do we get?
            assertQuery("select * from " + tableName)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            s\tvalue\tts
                            sym_committed\t200\t1970-01-01T00:00:02.000000Z
                            """);

            // Check symbol table - both symbols should exist (cancelled + committed)
            try (TableReader reader = getReader(tableName)) {
                SymbolMapReader symbolMapReader = reader.getSymbolMapReader(0);
                int symbolCount = symbolMapReader.getSymbolCount();

                // Current behavior: both symbols are in the table
                // This is consistent with partition drop behavior
                assertEquals("Both symbols should exist in symbol table", 2, symbolCount);
            }
        });
    }

    @Test
    public void testSymbolWal() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = "testSymTable";
            TableToken tableToken;
            TableModel model = new TableModel(configuration, tableName, PartitionBy.YEAR)
                    .col("a", ColumnType.BYTE)
                    .col("b", ColumnType.SYMBOL)
                    .col("c", ColumnType.SYMBOL)
                    .col("d", ColumnType.SYMBOL)
                    .timestamp("ts")
                    .wal();
            tableToken = createTable(model);

            final String walName;
            final IntList walSymbolCounts = new IntList();
            // Seed the table's symbol maps with keys 0-4, so the segment under test has to start its
            // symbol diff at key 5. A WAL table takes no direct TableWriter row appends, so the seed goes
            // through a WAL of its own. It stays open while the segment under test is written, which keeps
            // that segment on a second WAL at segment 0, the shape the WalReader assertions below expect.
            try (WalWriter seedWriter = engine.getWalWriter(tableToken)) {
                for (int i = 0; i < 5; i++) {
                    TableWriter.Row row = seedWriter.newRow(0);
                    row.putByte(0, (byte) i);
                    row.putSym(1, "sym" + i);
                    row.putSym(2, "s" + i % 2);
                    row.putSym(3, "symbol" + i % 2);
                    row.append();
                }
                seedWriter.commit();
                drainWalQueue();

                try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                    walName = walWriter.getWalName();
                    for (int i = 0; i < 10; i++) {
                        TableWriter.Row row = walWriter.newRow(0);
                        row.putByte(0, (byte) i);
                        row.putSym(1, "sym" + i);
                        row.putSym(2, "s" + i % 2);
                        row.putSym(3, "symbol" + i % 3);
                        row.append();
                    }

                    assertNull(walWriter.getSymbolMapReader(0));
                    walSymbolCounts.add(walWriter.getSymbolMapReader(1).getSymbolCount());
                    walSymbolCounts.add(walWriter.getSymbolMapReader(2).getSymbolCount());
                    walSymbolCounts.add(walWriter.getSymbolMapReader(3).getSymbolCount());

                    assertNull(walWriter.getSymbolMapReader(1).valueOf(10));

                    walWriter.commit();
                }
            }

            try (
                    TableReader reader = engine.getReader(tableToken);
                    TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor().of(reader)
            ) {
                assertEquals(5, reader.getMetadata().getColumnCount());
                assertEquals(5, reader.getTransientRowCount());
                Record record = cursor.getRecord();
                int i = 0;
                while (cursor.hasNext()) {
                    assertEquals(i, record.getByte(0));
                    assertEquals(i, record.getInt(1));
                    TestUtils.assertEquals("sym" + i, record.getSymA(1));
                    TestUtils.assertEquals("sym" + i, reader.getSymbolMapReader(1).valueOf(i));
                    assertEquals(i % 2, record.getInt(2));
                    TestUtils.assertEquals("s" + i % 2, record.getSymA(2));
                    TestUtils.assertEquals("s" + i % 2, reader.getSymbolMapReader(2).valueOf(i % 2));
                    assertEquals(i % 2, record.getInt(3));
                    TestUtils.assertEquals("symbol" + i % 2, record.getSymA(3));
                    TestUtils.assertEquals(record.getSymB(3), record.getSymA(3));
                    TestUtils.assertEquals("symbol" + i % 2, reader.getSymbolMapReader(3).valueOf(i % 2));
                    i++;
                }
                assertEquals(i, reader.getTransientRowCount());
                assertNull(reader.getSymbolMapReader(0));
                assertNull(reader.getSymbolMapReader(1).valueOf(5));
                assertNull(reader.getSymbolMapReader(2).valueOf(2));
                assertNull(reader.getSymbolMapReader(3).valueOf(2));
            }

            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName, 0, 10L)) {
                assertEquals(5, reader.getColumnCount());
                assertEquals(10, reader.size());
                RecordCursor cursor = reader.getDataCursor();
                Record record = cursor.getRecord();
                int i = 0;
                while (cursor.hasNext()) {
                    assertEquals(i, record.getByte(0));
                    assertEquals(i, record.getInt(1));
                    TestUtils.assertEquals("sym" + i, record.getSymA(1));
                    assertEquals(i % 2, record.getInt(2));
                    TestUtils.assertEquals("s" + i % 2, record.getSymA(2));
                    assertEquals(i % 3, record.getInt(3));
                    TestUtils.assertEquals("symbol" + i % 3, record.getSymA(3));
                    TestUtils.assertEquals(record.getSymB(3), record.getSymA(3));
                    i++;
                }
                assertEquals(i, reader.size());
                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                final WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(10, dataInfo.getEndRowID());
                assertEquals(0, dataInfo.getMinTimestamp());
                assertEquals(0, dataInfo.getMaxTimestamp());
                assertFalse(dataInfo.isOutOfOrder());

                SymbolMapDiff symbolMapDiff = dataInfo.nextSymbolMapDiff();
                assertEquals(1, symbolMapDiff.getColumnIndex());
                int expectedKey = 5;
                SymbolMapDiffEntry entry;
                while ((entry = symbolMapDiff.nextEntry()) != null) {
                    assertEquals(expectedKey, entry.getKey());
                    assertEquals("sym" + expectedKey, entry.getSymbol().toString());
                    expectedKey++;
                }
                assertEquals(10, expectedKey);
                assertEmptySymbolDiff(dataInfo, 2);

                symbolMapDiff = dataInfo.nextSymbolMapDiff();
                assertEquals(3, symbolMapDiff.getColumnIndex());
                expectedKey = 2;
                while ((entry = symbolMapDiff.nextEntry()) != null) {
                    assertEquals(expectedKey, entry.getKey());
                    assertEquals("symbol" + expectedKey, entry.getSymbol().toString());
                    expectedKey++;
                }
                assertEquals(3, expectedKey);
                assertNull(dataInfo.nextSymbolMapDiff());

                assertFalse(eventCursor.hasNext());
            }

            try (Path path = new Path().of(configuration.getDbRoot())) {
                assertWalFileExist(path, tableToken, walName, 0, "_meta");
                assertWalFileExist(path, tableToken, walName, 0, "_event");
                assertWalFileExist(path, tableToken, walName, 0, "a.d");
                assertWalFileExist(path, tableToken, walName, 0, "b.d");
                assertWalFileExist(path, tableToken, walName, 0, "c.d");
                assertWalFileExist(path, tableToken, walName, 0, "d.d");
                assertWalFileExist(path, tableToken, walName, "b.c");
                assertWalFileExist(path, tableToken, walName, "b.k");
                assertWalFileExist(path, tableToken, walName, "b.o");
                assertWalFileExist(path, tableToken, walName, "b.v");
                assertWalFileExist(path, tableToken, walName, "c.c");
                assertWalFileExist(path, tableToken, walName, "c.k");
                assertWalFileExist(path, tableToken, walName, "c.o");
                assertWalFileExist(path, tableToken, walName, "c.v");
                assertWalFileExist(path, tableToken, walName, "d.c");
                assertWalFileExist(path, tableToken, walName, "d.k");
                assertWalFileExist(path, tableToken, walName, "d.o");
                assertWalFileExist(path, tableToken, walName, "d.v");
            }
        });
    }

    @Test
    public void testSymbolWatermarkFallbackOnStructureVersionMismatch() throws Exception {
        // Test that on structure version mismatch we fall back to stale reader counts.
        assertMemoryLeak(() -> {
            final String tableName = "testSymFallback";
            TableModel model = new TableModel(configuration, tableName, PartitionBy.YEAR)
                    .col("s", ColumnType.SYMBOL)
                    .timestamp("ts")
                    .wal();
            createTable(model);

            try (WalWriter walWriter = getWalWriter(tableName)) {
                Assert.assertTrue("Should start empty", walWriter.getSymbolMapReader(0) instanceof EmptySymbolMapReader);
                Assert.assertEquals(0, walWriter.getSymbolCountWatermark(0));

                // Add symbols via another WAL writer and apply to table.
                try (WalWriter writer2 = getWalWriter(tableName)) {
                    TableWriter.Row row = writer2.newRow(0);
                    row.putSym(0, "sym1");
                    row.append();
                    writer2.commit();
                }
                drainWalQueue();

                try (TableReader reader = engine.getReader(engine.verifyTableName(tableName))) {
                    Assert.assertEquals(1, reader.getSymbolMapReader(0).getSymbolCount());
                }

                // Create structure version mismatch: add a column but do not apply WAL.
                walWriter.addColumn("x", ColumnType.INT, AllowAllSecurityContext.INSTANCE);
                try (TableReader reader = engine.getReader(engine.verifyTableName(tableName))) {
                    Assert.assertTrue("WAL metadata should be ahead of table", walWriter.getMetadataVersion() > reader.getMetadataVersion());
                }

                // Rollover should skip refresh and keep stale reader/watermark.
                walWriter.rollSegment();
                Assert.assertTrue("Fallback should keep empty reader", walWriter.getSymbolMapReader(0) instanceof EmptySymbolMapReader);
                Assert.assertEquals(0, walWriter.getSymbolCountWatermark(0));
            }
        });
    }

    @Test
    public void testSymbolWatermarkOnRollover() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = "testSymTable";
            TableModel model = new TableModel(configuration, tableName, PartitionBy.YEAR)
                    .col("s", ColumnType.SYMBOL)
                    .timestamp("ts")
                    .wal();
            createTable(model);

            int symbolCount = 5;
            try (WalWriter tableWriter = getWalWriter(tableName)) {
                for (int i = 0; i < symbolCount; i++) {
                    TableWriter.Row row = tableWriter.newRow(0);
                    row.putSym(0, "s" + i);
                    row.append();
                }
                tableWriter.commit();
            }

            drainWalQueue();

            // Test that symbol watermarks are refreshed on segment rollover
            try (WalWriter walWriter = getWalWriter(tableName)) {
                // Before rollover, watermark is stale (pool reuse case)
                int watermarkBeforeRollover = walWriter.getSymbolCountWatermark(0);
                Assert.assertEquals(0, watermarkBeforeRollover);

                // Trigger segment rollover - this should refresh symbol watermarks
                walWriter.rollSegment();

                // After rollover, watermark should be updated
                int watermarkAfterRollover = walWriter.getSymbolCountWatermark(0);
                SymbolMapReader symbolMapReader = walWriter.getSymbolMapReader(0);

                Assert.assertEquals(symbolCount, watermarkAfterRollover);
                Assert.assertFalse(symbolMapReader instanceof EmptySymbolMapReader);
                Assert.assertNotEquals(VALUE_NOT_FOUND, symbolMapReader.keyOf("s0"));
            }
        });
    }

    @Test
    public void testTableDropExceptionThrownIfSequencerCannotBeOpenTableIsDropped() throws Exception {
        assertMemoryLeak(() -> {
            createTable(testName.getMethodName());
            TableToken tableToken = engine.verifyTableName(testName.getMethodName());

            // Now that the table is really dropped
            engine.execute("drop table " + tableToken.getTableName());

            ff = new TestFilesFacadeImpl() {
                @Override
                public long openRW(LPSZ name, int opts) {
                    if (Utf8s.endsWithAscii(name, WAL_INDEX_FILE_NAME)) {
                        // Set errno to path does not exist
                        this.openRO(Path.getThreadLocal2("does-not-exist").$());
                        return -1;
                    }
                    return TestFilesFacadeImpl.INSTANCE.openRW(name, opts);
                }
            };

            try {
                engine.getTableSequencerAPI().lastTxn(tableToken);
                Assert.fail("Exception expected");
            } catch (CairoException e) {
                // We should receive table is dropped error
                Assert.assertTrue(e.isTableDropped());
                TestUtils.assertContains(e.getFlyweightMessage(), "table is dropped");
            }
        });
    }

    @Test
    public void testTenantCloseRunsPoolBookkeepingWhenColumnarCancelFails() throws Exception {
        // M2 follow-up: cleanupBeforeClose() also cancels a pending columnar
        // write, via WalColumnarRowAppender.cancelColumnarWrite() ->
        // WalWriter.cancelColumnarWrite(startRowId) -> setAppendPosition() --
        // the same IO-performing rollback call as
        // testTenantCloseRunsPoolBookkeepingWhenRollbackFails(). Before the
        // distressed latch was added to cleanupBeforeClose(), this path had
        // no try/catch and no distressed marking on failure, so routing
        // close() purely on isDistressed() would have handed this half-
        // cancelled, still-open writer back to the pool via returnToPool() --
        // a poisoned instance handed to the next acquirer, worse than the
        // plain stranding covered above. WalWriterTenant.close() still routes
        // on isCleanedUp, not just isDistressed(), so this stays correct even
        // if a future cleanup failure mode doesn't latch. This test pins both:
        // the pool routing above, and that the latch stops the expel branch's
        // retry from re-running the failing IO (mapFailures == 1, asserted
        // below).
        final long pageSize = 16_384;
        setProperty(PropertyKey.CAIRO_WAL_WRITER_DATA_APPEND_PAGE_SIZE, pageSize);
        AtomicBoolean armed = new AtomicBoolean(false);
        AtomicInteger mapFailures = new AtomicInteger();
        ff = new TestFilesFacadeImpl() {
            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                // Persistent while armed, unlike a one-shot: the expel branch
                // re-enters cleanupBeforeClose() via super.close(), and a
                // one-shot injection would let that retry silently succeed,
                // hiding whether close retried the failed IO at all.
                if (armed.get()) {
                    mapFailures.incrementAndGet();
                    return FilesFacade.MAP_FAILED;
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }
        };
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tenant_close_columnar (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            TableToken token = engine.verifyTableName("tenant_close_columnar");

            WalWriter w = engine.getWalWriter(token);
            ColumnarRowAppender appender = w.getColumnarRowAppender();
            final int rowCount = rowsCrossingAppendPages(pageSize);
            appender.beginColumnarWrite(rowCount);
            // cancelColumnarWrite() rolls back every column's append pointer
            // regardless of what was written, so writing only the designated-
            // timestamp column -- and pushing it across a page boundary, same
            // mechanism as the row-oriented test above -- is enough to force
            // the ff.mmap() remap on cancel.
            w.putServerAssignedTimestampColumnar(rowCount, 1_000_000L);

            armed.set(true);
            try {
                w.close();
                Assert.fail("close must propagate the columnar cancel failure");
            } catch (CairoException expected) {
            } finally {
                armed.set(false);
            }
            Assert.assertEquals("cleanup must not retry the failed IO on the expel path", 1, mapFailures.get());

            // In-body discriminator: on the unfixed pool the stranded busy
            // entry kept this writer open with its fds. The fresh acquire
            // below does NOT discriminate -- the pool simply hands out the
            // next free slot even when an entry is stranded -- it only proves
            // the pool still functions; assertMemoryLeak's shutdown check
            // backstops the stranded entry itself.
            Assert.assertFalse("expelled writer must be fully closed", w.isOpen());
            try (WalWriter w2 = engine.getWalWriter(token)) {
                Assert.assertNotSame(w, w2);
                TableWriter.Row row = w2.newRow(2_000_000L);
                row.putInt(1, 1);
                row.append();
                w2.commit();
            }
        });
    }

    @Test
    public void testTenantCloseRunsPoolBookkeepingWhenRollbackFails() throws Exception {
        // M2: the pooled WAL writer's close() ran cleanupBeforeClose() before any
        // pool bookkeeping and outside any try/finally -- unlike WalWriter.close()
        // itself, which is try { cleanupBeforeClose(); } finally { doClose(...); }.
        // A rollback IO failure therefore propagated before returnToPool/
        // expelFromPool ran, stranding the pool entry as busy with the writer's
        // fds open, permanently. rollback0() marks the writer distressed before
        // rethrowing, so with the try/finally in place the failure routes to the
        // expel branch: full close, entry released, exception still propagates.
        //
        // The injection targets ff.mmap(), not ff.truncate()/ff.allocate(): a
        // rollback to offset 0 only performs real IO when it forces MemoryPARWImpl
        // to remap a different page (jumpTo()'s p > pageLo && p < pageHi fast path
        // otherwise just moves the in-memory append pointer, and TableUtils
        // .allocateDiskSpaceAligned() skips ff.allocate() whenever the file is already
        // that long, which it is once rows have been appended). A small append
        // page size plus enough buffered rows forces the designated-timestamp
        // column across a page boundary, so its rollback must remap page 0 via
        // ff.mmap() -- confirmed empirically by instrumenting every FilesFacade
        // method the WAL writer path could plausibly touch during close().
        final long pageSize = 16_384;
        setProperty(PropertyKey.CAIRO_WAL_WRITER_DATA_APPEND_PAGE_SIZE, pageSize);
        AtomicBoolean armed = new AtomicBoolean(false);
        ff = new TestFilesFacadeImpl() {
            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (armed.compareAndSet(true, false)) {
                    return FilesFacade.MAP_FAILED;
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }
        };
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tenant_close (ts TIMESTAMP, val INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            TableToken token = engine.verifyTableName("tenant_close");

            WalWriter w = engine.getWalWriter(token);
            // Buffer enough uncommitted rows that the designated-timestamp column's
            // append pointer crosses into a second page: rollback to row 0 then has
            // to remap page 0, forcing a real ff.mmap() call.
            final int rowCount = rowsCrossingAppendPages(pageSize);
            for (int i = 0; i < rowCount; i++) {
                TableWriter.Row row = w.newRow(1_000_000L + i);
                row.putInt(1, i);
                row.append();
            }

            armed.set(true);
            try {
                w.close();
                Assert.fail("close must propagate the rollback failure -- the ff.mmap() injection never fired,"
                        + " so rolling back " + rowCount + " rows never left page 0"
                        + " of the " + Files.ceilPageSize(pageSize) + "-byte effective append page");
            } catch (CairoException expected) {
            } finally {
                armed.set(false);
            }

            // In-body discriminator: on the unfixed pool the stranded busy
            // entry kept this writer open with its fds. The fresh acquire
            // below does NOT discriminate -- the pool simply hands out the
            // next free slot even when an entry is stranded -- it only proves
            // the pool still functions; assertMemoryLeak's shutdown check
            // backstops the stranded entry itself.
            Assert.assertFalse("expelled writer must be fully closed", w.isOpen());
            try (WalWriter w2 = engine.getWalWriter(token)) {
                Assert.assertNotNull(w2);
            }
        });
    }

    @Test
    public void testTruncateFollowedByTwoInserts() throws Exception {
        // Reproduces a block-sizing bug: after TRUNCATE, two INSERT WAL transactions
        // are visible to the applier, but the second INSERT gets LAST_ROW_COMMIT
        // (mapped to FORCE_FULL_COMMIT) because it's the last loaded transaction.
        // calculateInsertTransactionBlock() breaks before including the second INSERT,
        // so the first INSERT is processed alone with block size 1.
        // With few rows and an empty table (post-TRUNCATE), processWalCommit() sends
        // the data to LAG instead of committing fully, creating an artificial 0-row
        // partition that can race with backup.
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("CREATE TABLE " + tableName + " (val INT, ts TIMESTAMP)" +
                    " TIMESTAMP(ts) PARTITION BY DAY WAL");
            TableToken tableToken = engine.verifyTableName(tableName);

            // Insert initial data and apply so the table has committed data.
            execute("INSERT INTO " + tableName + " VALUES (1, '2022-02-24T00:00:00.000000Z')");
            drainWalQueue();

            // Now add TRUNCATE + 2 INSERTs without draining.
            // This ensures all 3 sequencer txns are visible when the applier loads them.
            execute("TRUNCATE TABLE " + tableName);
            execute("INSERT INTO " + tableName + " VALUES " +
                    "(2, '2022-02-26T20:00:00.000000Z')," +
                    "(3, '2022-02-26T21:00:00.000000Z')");
            execute("INSERT INTO " + tableName + " VALUES " +
                    "(4, '2022-02-27T06:00:00.000000Z')," +
                    "(5, '2022-02-27T07:00:00.000000Z')");

            // Load WalTxnDetails and check block calculation directly.
            try (TableWriter writer = getWriter(tableToken)) {
                try (TransactionLogCursor cursor = engine.getTableSequencerAPI().getCursor(
                        tableToken, writer.getAppliedSeqTxn())) {
                    writer.readWalTxnDetails(cursor);
                }

                WalTxnDetails walTxnDetails = writer.getWalTnxDetails();
                long startTxn = writer.getAppliedSeqTxn();
                // seqTxn layout (startTxn = last applied seqTxn):
                //   startTxn+1 = TRUNCATE   → FORCE_FULL_COMMIT
                //   startTxn+2 = INSERT_A   → commitToTimestamp = minTs(INSERT_B)
                //   startTxn+3 = INSERT_B   → LAST_ROW_COMMIT → mapped to FORCE_FULL_COMMIT

                // TRUNCATE must have FORCE_FULL_COMMIT
                assertEquals(WalTxnDetails.FORCE_FULL_COMMIT, walTxnDetails.getCommitToTimestamp(startTxn + 1));

                // INSERT_A should have a real timestamp (minTs of INSERT_B), NOT FORCE_FULL_COMMIT
                long insertACommitTo = walTxnDetails.getCommitToTimestamp(startTxn + 2);
                Assert.assertNotEquals(WalTxnDetails.FORCE_FULL_COMMIT, insertACommitTo);

                // INSERT_B is the last loaded transaction → LAST_ROW_COMMIT → mapped to FORCE_FULL_COMMIT
                assertEquals(WalTxnDetails.FORCE_FULL_COMMIT, walTxnDetails.getCommitToTimestamp(startTxn + 3));

                // INSERT_A and INSERT_B should form a block of 2.
                // Previously, INSERT_B's LAST_ROW_COMMIT (mapped to FORCE_FULL_COMMIT)
                // caused a break before including it, leaving INSERT_A alone (block=1).
                int blockSize = walTxnDetails.calculateInsertTransactionBlock(
                        startTxn + 2,
                        TableWriterPressureControl.EMPTY,
                        Long.MAX_VALUE,
                        Long.MIN_VALUE,
                        false
                );

                assertEquals(2, blockSize);
            }

            // Drain and verify data correctness.
            drainWalQueue();
            assertQuery(tableName)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            val\tts
                            2\t2022-02-26T20:00:00.000000Z
                            3\t2022-02-26T21:00:00.000000Z
                            4\t2022-02-27T06:00:00.000000Z
                            5\t2022-02-27T07:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testTruncateParquetThenBlockCommitIntoEarlierPartition() throws Exception {
        // TRUNCATE resets the writer's append horizon. A stale one would survive a block commit into an
        // earlier partition, and on a parquet table the next single-transaction commit would suspend the table.
        assertMemoryLeak(() -> {
            String tableName = testName.getMethodName();
            execute("CREATE TABLE " + tableName + " (ts TIMESTAMP, val INT, sym SYMBOL)" +
                    " TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL");
            TableToken tableToken = engine.verifyTableName(tableName);

            execute("INSERT INTO " + tableName + " VALUES ('2022-02-25T10:00:00.000000Z', 1, 'a')");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));

            // Queue everything, then drain once, so a single writer applies all of it.
            execute("TRUNCATE TABLE " + tableName);
            // Two consecutive INSERTs form a block that lands in an earlier partition than
            // the one TRUNCATE dropped.
            execute("INSERT INTO " + tableName + " VALUES ('2022-02-24T10:00:00.000000Z', 2, 'b')");
            execute("INSERT INTO " + tableName + " VALUES ('2022-02-24T11:00:00.000000Z', 3, 'c')");
            // A structural change ends the block, so the next INSERT applies on its own.
            execute("ALTER TABLE " + tableName + " RENAME COLUMN val TO val2");
            execute("INSERT INTO " + tableName + " VALUES ('2022-02-25T12:00:00.000000Z', 4, 'd')");
            drainWalQueue();

            Assert.assertFalse("table suspended", engine.getTableSequencerAPI().isSuspended(tableToken));
            assertQuery(tableName)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tval2\tsym
                            2022-02-24T10:00:00.000000Z\t2\tb
                            2022-02-24T11:00:00.000000Z\t3\tc
                            2022-02-25T12:00:00.000000Z\t4\td
                            """);
        });
    }

    @Test
    public void testTruncateWithoutKeepingSymbolTablesThrows() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableToken = createTable(testName.getMethodName());

            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                walWriter.truncate();
                Assert.fail();
            } catch (UnsupportedOperationException ex) {
                TestUtils.assertContains(ex.getMessage(), "cannot truncate symbol tables on WAL table");
            }
        });
    }

    @Test
    public void testTxnTrackerIfExistsDoesNotCreateOrInstall() throws Exception {
        assertMemoryLeak(() -> {
            TableToken tableToken = createTable(testName.getMethodName());
            // registerTable() eagerly installs a tracker; purge it to reproduce the "no tracker
            // exists yet" case the same way a completed table drop does.
            engine.getTableSequencerAPI().purgeTxnTracker(tableToken.getDirName());
            Assert.assertNull(engine.getTableSequencerAPI().getTxnTrackerIfExists(tableToken));
            // The non-creating accessor must not install one as a side effect of the miss above.
            Assert.assertNull(engine.getTableSequencerAPI().getTxnTrackerIfExists(tableToken));

            final SeqTxnTracker created = engine.getTableSequencerAPI().getTxnTracker(tableToken);
            // Once a tracker exists, the non-creating accessor returns that same instance.
            Assert.assertSame(created, engine.getTableSequencerAPI().getTxnTrackerIfExists(tableToken));

            // No OSS caller passes a pre-resolved tracker to isWalApplySuspended(TableToken,
            // SeqTxnTracker): the 1-arg overload (CairoEngine:2975) always resolves one before
            // delegating here, so every OSS write path goes through that leg. The two callers
            // that pass an already-resolved tracker directly are both ENT. Pin its distinctive
            // legs: a null tracker (no lookup in hand yet) skips the hard-suspension check and
            // falls through to the config list, while a resolved tracker's hard-suspended flag
            // short-circuits ahead of the config list either way.
            final TableToken unconfiguredToken = createTable(testName.getMethodName() + "_unconfigured");
            final SeqTxnTracker unconfiguredTracker = engine.getTableSequencerAPI().getTxnTracker(unconfiguredToken);
            setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_TABLES, tableToken.getDirName());
            try {
                // 2-arg overload, null-tracker leg: config list decides, no tracker consulted
                Assert.assertTrue(engine.isWalApplySuspended(tableToken, null));
                Assert.assertFalse(engine.isWalApplySuspended(unconfiguredToken, null));
                // 2-arg overload, tracker-hit leg short-circuits ahead of the config list
                unconfiguredTracker.setHardSuspended(true);
                Assert.assertTrue(engine.isWalApplySuspended(unconfiguredToken, unconfiguredTracker));
                Assert.assertFalse(engine.isWalApplySuspended(unconfiguredToken, created));
            } finally {
                setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_TABLES, null);
            }
        });
    }

    @Test
    public void testWalApplySuspendDeniesSequencerCommit() throws Exception {
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, x int) timestamp(ts) partition by day wal");
            final TableToken tt = engine.verifyTableName("t");
            // Acquire the writer first, then suspend: the commit must be denied at the sequencer.
            try (WalWriter walWriter = engine.getWalWriter(tt)) {
                execute("alter table t suspend wal");
                TableWriter.Row row = walWriter.newRow(0);
                row.putInt(1, 1);
                row.append();
                try {
                    walWriter.commit();
                    Assert.fail("expected the commit to be denied");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isTableSuspended());
                }
            }
        });
    }

    @Test
    public void testWalApplySuspendDeniesWrites() throws Exception {
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, x int) timestamp(ts) partition by day wal");
            execute("insert into t values ('2024-01-01T00:00:00.000000Z', 1)");
            drainWalQueue();
            assertQuery("select count() from t").noLeakCheck().expectSize().noRandomAccess().returns("count\n1\n");

            // A suspended table denies WAL writes, like a dropped table but with a distinct error.
            execute("alter table t suspend wal");
            try {
                execute("insert into t values ('2024-01-02T00:00:00.000000Z', 2)");
                Assert.fail("expected the write to be denied");
            } catch (CairoException e) {
                Assert.assertTrue(e.isTableSuspended());
                Assert.assertFalse(e.isTableDropped());
                Assert.assertTrue(Chars.contains(e.getFlyweightMessage(), "table is suspended"));
            }

            // RESUME re-allows writes.
            execute("alter table t resume wal");
            execute("insert into t values ('2024-01-02T00:00:00.000000Z', 2)");
            drainWalQueue();
            assertQuery("select count() from t").noLeakCheck().expectSize().noRandomAccess().returns("count\n2\n");
        });
    }

    @Test
    public void testWalApplySuspendExcludesPendingTxnFromApply() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, x int) timestamp(ts) partition by day wal");
            // Pending WAL exists before suspension; it must not be applied while suspended.
            execute("insert into t values ('2024-01-01T00:00:00.000000Z', 1)");
            execute("alter table t suspend wal");
            Assert.assertTrue(engine.isWalApplySuspended(engine.verifyTableName("t")));

            try (ApplyWal2TableJob walApplyJob = createWalApplyJob()) {
                walApplyJob.drain(0);
            }
            assertQuery("select count() from t").noLeakCheck().expectSize().noRandomAccess().returns("count\n0\n");

            // RESUME lets the pending transaction apply.
            execute("alter table t resume wal");
            try (ApplyWal2TableJob walApplyJob = createWalApplyJob()) {
                walApplyJob.drain(0);
            }
            assertQuery("select count() from t").noLeakCheck().expectSize().noRandomAccess().returns("count\n1\n");
        });
    }

    @Test
    public void testRebaseWalTableKeepsDataResetsSequencerAndStaysWritable() throws Exception {
        // REBASE WAL requires suspension to block writes.
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, x int) timestamp(ts) partition by day wal");
            execute("insert into t values" +
                    " ('2024-01-01T00:00:00.000000Z', 1)," +
                    " ('2024-01-02T00:00:00.000000Z', 2)," +
                    " ('2024-01-03T00:00:00.000000Z', 3)");
            drainWalQueue();
            assertQuery("select count() from t").noLeakCheck().expectSize().noRandomAccess().returns("count\n3\n");

            final TableToken oldToken = engine.verifyTableName("t");
            final int oldTableId = oldToken.getTableId();

            // Rebase requires the table to be hard-suspended first.
            execute("alter table t suspend wal");
            execute("alter table t rebase wal");
            drainWalQueue();

            final TableToken newToken = engine.verifyTableName("t");
            // New identity (dir + id), old dir dropped.
            Assert.assertNotEquals(oldToken.getDirName(), newToken.getDirName());
            Assert.assertNotEquals(oldTableId, newToken.getTableId());
            Assert.assertNull(engine.getTableTokenByDirName(oldToken.getDirName()));

            // Applied data is preserved (hard-linked), counter is reset to a fresh sequencer.
            assertQuery("select count() from t").noLeakCheck().expectSize().noRandomAccess().returns("count\n3\n");
            Assert.assertTrue(engine.getTableSequencerAPI().getTxnTracker(newToken).getSeqTxn() <= 2);

            // The rebased table is live and writable.
            execute("insert into t values ('2024-01-04T00:00:00.000000Z', 4)");
            drainWalQueue();
            assertQuery("select count() from t").noLeakCheck().expectSize().noRandomAccess().returns("count\n4\n");
        });
    }

    /**
     * {@code ALTER TABLE ... REBASE WAL} on a nosync instance, from a source that still has the save point an
     * adaptive run left (nothing opened it since the mode changed). The clone is a new table with no lazy state:
     * it must not carry the source's save point, which binds metadata the clone no longer has, and a startup
     * then leaves it as it is.
     */
    @Test
    public void testRebaseWalCloneDoesNotInheritTheSourceSavePoint() throws Exception {
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
        try {
            assertMemoryLeak(() -> {
                execute("create table t (ts timestamp, x int) timestamp(ts) partition by day wal");
                execute("insert into t values ('2024-01-01T00:00:00.000000Z', 1)");
                drainWalQueue();
                final TableToken oldToken = engine.verifyTableName("t");
                engine.releaseInactive();

                // The operator turns adaptive off. Nothing opens the table in between, so it keeps its save point.
                setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
                final FilesFacade ff = configuration.getFilesFacade();
                try (Path path = new Path()) {
                    path.of(configuration.getDbRoot()).concat(oldToken);
                    Assert.assertTrue("precondition: the source still has its save point",
                            DurableEpochManifest.exists(ff, path, path.size()));
                }

                execute("alter table t suspend wal");
                execute("alter table t rebase wal");
                drainWalQueue();

                final TableToken newToken = engine.verifyTableName("t");
                Assert.assertNotEquals(oldToken.getDirName(), newToken.getDirName());

                try (Path path = new Path()) {
                    path.of(configuration.getDbRoot()).concat(newToken);
                    Assert.assertFalse("a nosync clone has no save point", DurableEpochManifest.exists(ff, path, path.size()));
                }

                // A startup leaves the clone as it is.
                new RecoveryCoordinator(engine).recover();
                assertQuery("select count() from t").noLeakCheck().expectSize().noRandomAccess().returns("count\n1\n");
            });
        } finally {
            setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        }
    }

    /**
     * REBASE clones {@code _meta} and then resets its metadataVersion in place. That field is checksummed
     * into the meta-format minor-version word, so rewriting it without re-stamping the checksum switches
     * off the version gate, and every gated tail field then reads as absent on the clone, for example TTL
     * as 0. Nothing fails: the rebased table silently loses properties.
     *
     * <p>The ADD COLUMN lifts metadataVersion off 0, so that resetting it to 0 changes the value the
     * checksum covers; without it the reset is a no-op and the test proves nothing.
     */
    @Test
    public void testRebaseWalPreservesVersionGatedMetadata() throws Exception {
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        try {
            assertMemoryLeak(() -> {
                execute("create table t (ts timestamp, x int) timestamp(ts) partition by day ttl 3 days wal");
                execute("insert into t values ('2024-01-01T00:00:00.000000Z', 1)");
                drainWalQueue();
                // Lift metadataVersion off zero, so the clone's reset changes it.
                execute("alter table t add column y int");
                drainWalQueue();

                final TableToken oldToken = engine.verifyTableName("t");
                engine.releaseInactive();
                try (TableReaderMetadata md = new TableReaderMetadata(configuration, oldToken)) {
                    md.loadMetadata();
                    Assert.assertEquals("precondition: TTL is set before the rebase", 72, md.getTtlHoursOrMonths());
                    Assert.assertTrue("precondition: metadataVersion must be off 0, or the reset changes nothing",
                            md.getMetadataVersion() > 0);
                }

                execute("alter table t suspend wal");
                execute("alter table t rebase wal");
                drainWalQueue();

                final TableToken newToken = engine.verifyTableName("t");
                Assert.assertNotEquals(oldToken.getDirName(), newToken.getDirName());
                try (TableReaderMetadata md = new TableReaderMetadata(configuration, newToken)) {
                    md.loadMetadata();
                    Assert.assertEquals("REBASE must not silently drop TTL", 72, md.getTtlHoursOrMonths());
                }
                assertQuery("select count() from t").noLeakCheck().expectSize().noRandomAccess().returns("count\n1\n");
            });
        } finally {
            setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
        }
    }

    @Test
    public void testRebaseWalComplexTablePreservesDataAndIndexes() throws Exception {
        // REBASE clones the applied table via hard-links. This exercises the clone over a table with
        // column tops, several column-version ALTERs, multiple partitions (mixed native + parquet),
        // symbol columns and all symbol index types, then verifies the rebased table returns the
        // identical data and is still queryable by every index.
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            // Designated ts, a default-indexed symbol plus one symbol per index type, a plain symbol
            // (to add+drop an index), and varied scalar types including UUID.
            execute("""
                    create table t (
                      ts timestamp,
                      sym_def symbol index,
                      sym_bmp symbol index type bitmap,
                      sym_post symbol index type posting,
                      sym_postd symbol index type posting delta,
                      sym_poste symbol index type posting ef,
                      sym_plain symbol,
                      i int, l long, d double, str string, vch varchar, b boolean, ts2 timestamp, u uuid
                    ) timestamp(ts) partition by day wal""");

            // Day 1 + day 2, before the column top is added.
            execute("""
                    insert into t values
                     ('2024-01-01T00:00:00.000000Z','A','A','A','A','A','P', 1, 10, 1.5, 's1', 'v1', true,  '2020-01-01T00:00:00.000000Z', '11111111-1111-1111-1111-111111111111'),
                     ('2024-01-02T00:00:00.000000Z','B','B','B','B','B','P', 2, 20, 2.5, 's2', 'v2', false, '2020-01-02T00:00:00.000000Z', '22222222-2222-2222-2222-222222222222')""");
            // Apply so day1/day2 exist and ADD COLUMN turns them into a genuine column top.
            drainWalQueue();

            // Column top: day1/day2 have no topcol; day3/day4 do.
            execute("alter table t add column topcol int");
            execute("""
                    insert into t values
                     ('2024-01-03T00:00:00.000000Z','A','C','A','C','A','P', 3, 30, 3.5, 's3', 'v3', true,  '2020-01-03T00:00:00.000000Z', '33333333-3333-3333-3333-333333333333', 300),
                     ('2024-01-04T00:00:00.000000Z','B','C','B','C','B','P', 4, 40, 4.5, 's4', 'v4', false, '2020-01-04T00:00:00.000000Z', '44444444-4444-4444-4444-444444444444', 400)""");

            // Column-version ALTERs: add+drop an index, change a symbol capacity (BITMAP only),
            // rename a column, and drop a column.
            execute("alter table t alter column sym_plain add index");
            execute("alter table t alter column sym_plain drop index");
            execute("alter table t alter column sym_bmp symbol capacity 2048");
            execute("alter table t rename column str to str_renamed");
            execute("alter table t drop column l");

            // Convert the two earliest (historic) partitions to parquet; day3/day4 stay native.
            execute("alter table t convert partition to parquet where ts < '2024-01-03'");

            // Apply everything BEFORE suspend: REBASE discards any pending (unapplied) WAL txns.
            drainWalQueue();

            // The conversion really happened: day1/day2 are parquet, day3/day4 are still native.
            assertQuery("select count() from table_partitions('t') where isParquet = true").noLeakCheck().expectSize().noRandomAccess().returns("count\n2\n");

            // Capture the full dataset and the indexed-query results to diff against the rebased table.
            final StringSink fullExpected = new StringSink();
            printSql("select * from t order by ts", fullExpected);
            final StringSink defExpected = new StringSink();
            printSql("select ts, sym_def from t where sym_def = 'A' order by ts", defExpected);
            final StringSink postExpected = new StringSink();
            printSql("select ts, sym_post from t where sym_post = 'A' order by ts", postExpected);

            final TableToken oldToken = engine.verifyTableName("t");
            final int oldTableId = oldToken.getTableId();

            execute("alter table t suspend wal");
            execute("alter table t rebase wal");
            drainWalQueue();

            // New identity: different dir + table id, old dir dropped, fresh sequencer (empty seed).
            final TableToken newToken = engine.verifyTableName("t");
            Assert.assertNotEquals(oldToken.getDirName(), newToken.getDirName());
            Assert.assertNotEquals(oldTableId, newToken.getTableId());
            Assert.assertNull(engine.getTableTokenByDirName(oldToken.getDirName()));
            Assert.assertTrue(engine.getTableSequencerAPI().getTxnTracker(newToken).getSeqTxn() <= 2);

            // Identical full dataset: all columns, all rows, the column-top NULLs (day1/day2 topcol),
            // and both parquet partitions reproduced exactly.
            assertQuery("select * from t order by ts").noLeakCheck().inferRandomAccess().inferTimestamp().sizeMayVary().returns(fullExpected);

            // Indexed queries return the same rows AND still use an index scan after the rebase.
            assertQuery("select ts, sym_def from t where sym_def = 'A' order by ts").noLeakCheck().inferRandomAccess().inferTimestamp().sizeMayVary().returns(defExpected);
            assertQuery("select ts, sym_post from t where sym_post = 'A' order by ts").noLeakCheck().inferRandomAccess().inferTimestamp().sizeMayVary().returns(postExpected);
            assertIndexScan("select * from t where sym_def = 'A'", "sym_def");
            assertIndexScan("select * from t where sym_bmp = 'C'", "sym_bmp");
            assertIndexScan("select * from t where sym_post = 'A'", "sym_post");
            assertIndexScan("select * from t where sym_postd = 'C'", "sym_postd");
            assertIndexScan("select * from t where sym_poste = 'A'", "sym_poste");

            // The clone preserved the parquet partitions: still 2 parquet after the rebase.
            assertQuery("select count() from table_partitions('t') where isParquet = true").noLeakCheck().expectSize().noRandomAccess().returns("count\n2\n");

            // The rebased table is still writable.
            execute("""
                    insert into t values
                     ('2024-01-05T00:00:00.000000Z','A','C','A','C','A','P', 5, 5.5, 's5', 'v5', true, '2020-01-05T00:00:00.000000Z', '55555555-5555-5555-5555-555555555555', 500)""");
            drainWalQueue();
            assertQuery("select count() from t").noLeakCheck().expectSize().noRandomAccess().returns("count\n5\n");
        });
    }

    @Test
    public void testRebaseWalDiscardsPendingStructuralChange() throws Exception {
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, x int) timestamp(ts) partition by day wal");
            execute("insert into t values ('2024-01-01T00:00:00.000000Z', 1)");
            drainWalQueue();

            // Queue pending WAL transactions that never get applied: a data row and a STRUCTURAL change.
            execute("insert into t values ('2024-01-02T00:00:00.000000Z', 2)");
            execute("alter table t add column c int");
            // Suspend before draining, so the two pending txns above stay unapplied.
            execute("alter table t suspend wal");

            execute("alter table t rebase wal");
            drainWalQueue();

            // Only the applied row survives; the pending insert AND the structural add-column are discarded.
            assertQuery("select count() from t").noLeakCheck().expectSize().noRandomAccess().returns("count\n1\n");
            assertQuery("select count() from table_columns('t')").noLeakCheck().expectSize().noRandomAccess().returns("count\n2\n");
        });
    }

    @Test
    public void testRebaseWalKeepsFormatParquet() throws Exception {
        // REBASE keeps the FORMAT PARQUET that an ALTER set, together with DEDUP SKIP: the rebased table
        // still writes new partitions as Parquet and discards a row that repeats the dedup key of a stored row.
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("ALTER TABLE t SET FORMAT PARQUET");
            execute("ALTER TABLE t DEDUP ENABLE SKIP KEYS(ts)");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 10)");
            drainWalQueue();

            final String expectedDdl = """
                    ddl
                    CREATE TABLE 't' (\s
                    \tts TIMESTAMP,
                    \tv LONG
                    ) timestamp(ts) PARTITION BY DAY FORMAT PARQUET
                    DEDUP SKIP KEYS(ts);
                    """;
            assertQuery("SHOW CREATE TABLE t").noLeakCheck().noRandomAccess().returns(expectedDdl);

            execute("ALTER TABLE t SUSPEND WAL");
            execute("ALTER TABLE t REBASE WAL");
            drainWalQueue();

            final TableToken tableToken = engine.verifyTableName("t");
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
            assertQuery("SHOW CREATE TABLE t").noLeakCheck().noRandomAccess().returns(expectedDdl);
            try (TableReaderMetadata initialMetadata = openInitialMetadata(tableToken)) {
                Assert.assertEquals(TableUtils.TABLE_FORMAT_PARQUET, initialMetadata.getTableFormat());
                Assert.assertEquals(TableUtils.DEDUP_MODE_SKIP, initialMetadata.getDedupMode());
            }

            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 30)");
            drainWalQueue();
            execute("INSERT INTO t VALUES ('2024-01-02T00:00:00.000000Z', 20)");
            drainWalQueue();
            assertQuery("t")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tv
                            2024-01-01T00:00:00.000000Z\t10
                            2024-01-02T00:00:00.000000Z\t20
                            """);
            assertQuery("SELECT name, isParquet FROM table_partitions('t')")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            name\tisParquet
                            2024-01-01\ttrue
                            2024-01-02\ttrue
                            """);
        });
    }

    @Test
    public void testRebaseWalKeepsKeyedDedupSkip() throws Exception {
        // DEDUP SKIP with a key besides the designated timestamp, the usual setup. After REBASE, the table
        // applies the two empty seed transactions, stays SKIP, and keeps the stored row of every key, while
        // a row with a new key gets in. A replica that builds the table from txn_seq/_meta.0 gets SKIP too.
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("ALTER TABLE t DEDUP ENABLE SKIP KEYS(ts, sym)");
            execute("ALTER TABLE t SET TTL 2 DAYS");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:00:00.000000Z', 'a', 10),
                    ('2024-01-01T00:00:00.000000Z', 'b', 20)
                    """);
            drainWalQueue();
            final String ddl = showCreateTable("t");
            TestUtils.assertContains(ddl, "TTL 2 DAYS");
            TestUtils.assertContains(ddl, "DEDUP SKIP KEYS(ts,sym)");

            execute("ALTER TABLE t SUSPEND WAL");
            execute("ALTER TABLE t REBASE WAL");
            drainWalQueue();

            final TableToken tableToken = engine.verifyTableName("t");
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
            assertQuery("SHOW CREATE TABLE t").noLeakCheck().noRandomAccess().returns(ddl);
            try (TableReaderMetadata initialMetadata = openInitialMetadata(tableToken)) {
                Assert.assertEquals(TableUtils.DEDUP_MODE_SKIP, initialMetadata.getDedupMode());
                Assert.assertEquals(48, initialMetadata.getTtlHoursOrMonths());
            }
            try (TableReaderMetadata replicaMetadata = openReplicaBootstrapMetadata(tableToken)) {
                Assert.assertEquals(TableUtils.DEDUP_MODE_SKIP, replicaMetadata.getDedupMode());
                Assert.assertEquals(48, replicaMetadata.getTtlHoursOrMonths());
                Assert.assertTrue(replicaMetadata.isDedupKey(replicaMetadata.getColumnIndex("sym")));
            }

            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:00:00.000000Z', 'a', 30),
                    ('2024-01-01T00:00:00.000000Z', 'c', 40)
                    """);
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
            assertQuery("SELECT * FROM t ORDER BY sym")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ts\tsym\tv
                            2024-01-01T00:00:00.000000Z\ta\t10
                            2024-01-01T00:00:00.000000Z\tb\t20
                            2024-01-01T00:00:00.000000Z\tc\t40
                            """);
        });
    }

    @Test
    public void testRebaseWalKeepsKeyedDedupUpsert() throws Exception {
        // The UPSERT counterpart of testRebaseWalKeepsKeyedDedupSkip: after REBASE, the table applies the two
        // empty seed transactions and stays UPSERT, so a re-sent row replaces the stored row of its key.
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("ALTER TABLE t DEDUP ENABLE UPSERT KEYS(ts, sym)");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:00:00.000000Z', 'a', 10),
                    ('2024-01-01T00:00:00.000000Z', 'b', 20)
                    """);
            drainWalQueue();
            final String ddl = showCreateTable("t");
            TestUtils.assertContains(ddl, "DEDUP UPSERT KEYS(ts,sym)");

            execute("ALTER TABLE t SUSPEND WAL");
            execute("ALTER TABLE t REBASE WAL");
            drainWalQueue();

            final TableToken tableToken = engine.verifyTableName("t");
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
            assertQuery("SHOW CREATE TABLE t").noLeakCheck().noRandomAccess().returns(ddl);

            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:00:00.000000Z', 'a', 30),
                    ('2024-01-01T00:00:00.000000Z', 'c', 40)
                    """);
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
            assertQuery("SELECT * FROM t ORDER BY sym")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ts\tsym\tv
                            2024-01-01T00:00:00.000000Z\ta\t30
                            2024-01-01T00:00:00.000000Z\tb\t20
                            2024-01-01T00:00:00.000000Z\tc\t40
                            """);
        });
    }

    @Test
    public void testRebaseWalKeepsMetaHeaderFields() throws Exception {
        // REBASE resets the metadata version of the cloned _meta. The header fields that the
        // Metadata Format Minor Version checksum guards (dedup mode, TTL, Parquet encoding config)
        // must survive the reset. The ALTERs take the metadata version above zero, so a reset that
        // left the checksum as it was made readers fall back to the defaults.
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("ALTER TABLE t DEDUP ENABLE SKIP KEYS(ts)");
            execute("ALTER TABLE t SET TTL 2 DAYS");
            execute("ALTER TABLE t ALTER COLUMN v SET PARQUET(delta_binary_packed, zstd(3))");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 10)");
            drainWalQueue();

            final String expectedDdl = """
                    ddl
                    CREATE TABLE 't' (\s
                    \tts TIMESTAMP,
                    \tv LONG PARQUET(delta_binary_packed, zstd(3))
                    ) timestamp(ts) PARTITION BY DAY TTL 2 DAYS
                    DEDUP SKIP KEYS(ts);
                    """;
            assertQuery("SHOW CREATE TABLE t").noLeakCheck().noRandomAccess().returns(expectedDdl);
            final int encodingConfig;
            try (TableReader reader = engine.getReader(engine.verifyTableName("t"))) {
                encodingConfig = reader.getMetadata().getColumnMetadata(1).getParquetEncodingConfig();
            }
            Assert.assertNotEquals(0, encodingConfig);

            execute("ALTER TABLE t SUSPEND WAL");
            execute("ALTER TABLE t REBASE WAL");
            drainWalQueue();

            assertQuery("SHOW CREATE TABLE t").noLeakCheck().noRandomAccess().returns(expectedDdl);

            // Replicas rebuild _meta from the sequencer's initial metadata, which REBASE writes from the
            // reset _meta, so it must carry the same header fields.
            try (TableReaderMetadata initialMetadata = openInitialMetadata(engine.verifyTableName("t"))) {
                Assert.assertEquals(TableUtils.DEDUP_MODE_SKIP, initialMetadata.getDedupMode());
                Assert.assertEquals(48, initialMetadata.getTtlHoursOrMonths());
                Assert.assertEquals(encodingConfig, initialMetadata.getColumnMetadata(1).getParquetEncodingConfig());
            }

            // The rebased table still discards a row that repeats the dedup key of a stored row.
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 30)");
            drainWalQueue();
            assertQuery("t")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tv
                            2024-01-01T00:00:00.000000Z\t10
                            """);
        });
    }

    @Test
    public void testRebaseWalKeepsMetaHeaderFieldsOnSecondRebase() throws Exception {
        // A rebased table starts over at metadata version zero. An ALTER takes it above zero again, and the
        // next REBASE must keep the header fields as well, including the one that ALTER changed.
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("ALTER TABLE t DEDUP ENABLE SKIP KEYS(ts)");
            execute("ALTER TABLE t SET TTL 2 DAYS");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 10)");
            drainWalQueue();
            execute("ALTER TABLE t SUSPEND WAL");
            execute("ALTER TABLE t REBASE WAL");
            drainWalQueue();

            execute("ALTER TABLE t SET TTL 4 DAYS");
            drainWalQueue();
            execute("ALTER TABLE t SUSPEND WAL");
            execute("ALTER TABLE t REBASE WAL");
            drainWalQueue();

            final TableToken tableToken = engine.verifyTableName("t");
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
            assertQuery("SHOW CREATE TABLE t")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            ddl
                            CREATE TABLE 't' (\s
                            \tts TIMESTAMP,
                            \tv LONG
                            ) timestamp(ts) PARTITION BY DAY TTL 4 DAYS
                            DEDUP SKIP KEYS(ts);
                            """);
            try (TableReaderMetadata initialMetadata = openInitialMetadata(tableToken)) {
                Assert.assertEquals(TableUtils.DEDUP_MODE_SKIP, initialMetadata.getDedupMode());
                Assert.assertEquals(96, initialMetadata.getTtlHoursOrMonths());
            }

            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 30)");
            drainWalQueue();
            assertQuery("t")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tv
                            2024-01-01T00:00:00.000000Z\t10
                            """);
        });
    }

    @Test
    public void testRebaseWalKeepsRebaseSourceMarkerThroughDropCleanup() throws Exception {
        // REBASE WAL drops the old dir through the ordinary WAL drop path, so ApplyWal2TableJob's
        // cleanDroppedTableDirectory sweeps its files. That sweep must NOT delete the `_rebase_source`
        // marker: the Enterprise replication uploader stats it to record the dir in index.msgpack as a
        // rebase SOURCE (high bit on last_txn, deleted_at null) instead of a plain drop, which is what
        // keeps the object-store baseline for the rebased table. Deleting it turns the source into a
        // drop that wipes the replica.
        //
        // The sweep only reaches the dir when the rebase could not tombstone it itself - its
        // `removeQuiet(_txn/_meta)` is best-effort and loses to open handles on Windows, where the drop
        // is then applied on the NEXT boot, a whole restart before the uploader gets to the marker. This
        // test reproduces that by refusing those two removals, so WalPurgeJob still sees a live-looking
        // table and pings ApplyWal2TableJob to clean the files.
        //
        // The sweep must still tombstone the dir (`_txn`/`_meta` removed): WalPurgeJob only reclaims a
        // dropped dir once it no longer looks like a table, otherwise it just pings ApplyWal2TableJob and
        // the two ping-pong forever, leaking the dir. Hence "skip the marker", not "skip the sweep".
        final AtomicReference<String> oldDirName = new AtomicReference<>();
        final AtomicBoolean denyTombstone = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean removeQuiet(LPSZ name) {
                if (denyTombstone.get()) {
                    final String dir = oldDirName.get();
                    if (Utf8s.endsWithAscii(name, dir + Files.SEPARATOR + TableUtils.TXN_FILE_NAME)
                            || Utf8s.endsWithAscii(name, dir + Files.SEPARATOR + TableUtils.META_FILE_NAME)) {
                        return false;
                    }
                }
                return super.removeQuiet(name);
            }
        };

        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(ff, () -> {
            execute("create table t (ts timestamp, x int) timestamp(ts) partition by day wal");
            execute("insert into t values ('2024-01-01T00:00:00.000000Z', 1)");
            drainWalQueue();

            final TableToken oldToken = engine.verifyTableName("t");
            oldDirName.set(oldToken.getDirName());

            execute("alter table t suspend wal");
            denyTombstone.set(true);
            try {
                execute("alter table t rebase wal");
            } finally {
                denyTombstone.set(false);
            }
            Assert.assertNotEquals(oldToken.getDirName(), engine.verifyTableName("t").getDirName());

            try (Path p = new Path()) {
                p.of(configuration.getDbRoot()).concat(oldToken.getDirName());
                final int len = p.size();
                // Precondition: the rebase could not tombstone the dir, so it still looks like a table
                // and the drop-file sweep is the one that will clean it.
                Assert.assertTrue(ff.exists(p.concat(TableUtils.TXN_FILE_NAME).$()));
                Assert.assertTrue(ff.exists(p.trimTo(len).concat(TableUtils.META_FILE_NAME).$()));
            }

            // Stand in for the restart: the rebase leaves the old token hard-suspended (REBASE requires
            // SUSPEND WAL first) and ApplyWal2TableJob skips suspended tokens, so the sweep only reaches
            // the dir on the next boot - which is exactly when the real failure happens, a whole restart
            // before the replication uploader gets to read the marker. Hard-suspension lives on the
            // SeqTxnTracker and a fresh process rebuilds it unsuspended.
            engine.getTableSequencerAPI().getTxnTracker(oldToken).setHardSuspended(false);

            // WalPurgeJob now sees a live-looking dropped table and pings ApplyWal2TableJob, whose sweep
            // runs on the next drain.
            engine.releaseInactive();
            drainPurgeJob();
            drainWalQueue();

            try (Path p = new Path()) {
                p.of(configuration.getDbRoot()).concat(oldToken.getDirName());
                final int len = p.size();
                Assert.assertTrue(
                        "the drop sweep must keep the _rebase_source marker for the replication uploader",
                        ff.exists(p.concat(WalUtils.REBASE_SOURCE_FILE_NAME).$())
                );
                // ... while still tombstoning the dir, so WalPurgeJob can reclaim it below.
                Assert.assertFalse(
                        "_txn must be removed so the dir stops looking like a live table",
                        ff.exists(p.trimTo(len).concat(TableUtils.TXN_FILE_NAME).$())
                );
                Assert.assertFalse(
                        "_meta must be removed so the dir stops looking like a live table",
                        ff.exists(p.trimTo(len).concat(TableUtils.META_FILE_NAME).$())
                );
            }

            // Keeping the marker must not strand the dir: WalPurgeJob still reclaims the lot.
            engine.releaseInactive();
            drainPurgeJob();
            try (Path p = new Path()) {
                Assert.assertFalse(
                        "the old table dir must still be reclaimed by WalPurgeJob",
                        ff.exists(p.of(configuration.getDbRoot()).concat(oldToken.getDirName()).$())
                );
            }
        });
    }

    @Test
    public void testRebaseWalReclaimsOldTableDirAfterPurge() throws Exception {
        // Regression test for M1 [OSS]: REBASE WAL must NOT leak the old table dir. The teardown leaves the
        // old dir's reverse-map entry in the dropped state rebaseSwap set (it does not purgeToken it), so
        // WalPurgeJob - which enumerates tables solely via forAllWalTables (the reverse map) - still visits
        // the dir and reclaims it like any dropped table. Before the fix the teardown called
        // removeTableToken, which erased the entry, so the purge job never visited the dir and it leaked
        // forever (txn_seq, _rebase_source marker, symbol maps) - exactly the oversized log the operator
        // rebased to shed.
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, x int) timestamp(ts) partition by day wal");
            execute("insert into t values" +
                    " ('2024-01-01T00:00:00.000000Z', 1)," +
                    " ('2024-01-02T00:00:00.000000Z', 2)," +
                    " ('2024-01-03T00:00:00.000000Z', 3)");
            drainWalQueue();
            assertQuery("select count() from t").noLeakCheck().expectSize().noRandomAccess().returns("count\n3\n");

            final TableToken oldToken = engine.verifyTableName("t");

            // Rebase requires the table to be hard-suspended first.
            execute("alter table t suspend wal");
            execute("alter table t rebase wal");
            drainWalQueue();

            // The rebase swapped to a fresh dir; the old dir's entry is kept but marked dropped (so it no
            // longer resolves by dir name, yet WalPurgeJob can still enumerate it via includeDropped).
            final TableToken newToken = engine.verifyTableName("t");
            Assert.assertNotEquals(oldToken.getDirName(), newToken.getDirName());
            Assert.assertNull(engine.getTableTokenByDirName(oldToken.getDirName()));
            Assert.assertTrue("old dir entry must be kept as dropped, not purged", engine.isTableDropped(oldToken));

            // Close inactive readers/writers/sequencers, drain the WAL queue, then run WalPurgeJob to
            // completion - the reclamation path that deletes dropped table dirs.
            engine.releaseInactive();
            drainWalQueue();
            try (WalPurgeJob job = new WalPurgeJob(
                    engine,
                    configuration.getFilesFacade(),
                    configuration.getMicrosecondClock())
            ) {
                //noinspection StatementWithEmptyBody
                while (job.run()) {
                }
            }

            // The old table dir (with its _rebase_source marker and txn_seq log) is gone, and the purge job
            // removed the reverse-map entry too - no permanent leak.
            final FilesFacade ff = configuration.getFilesFacade();
            try (Path p = new Path()) {
                Assert.assertFalse(
                        "M1: the old table dir must be reclaimed by WalPurgeJob",
                        ff.exists(p.of(configuration.getDbRoot()).concat(oldToken.getDirName()).$())
                );
            }
            Assert.assertFalse("old dir entry must be fully removed after purge", engine.isTableDropped(oldToken));

            // The rebased table is unaffected: still queryable and writable.
            assertQuery("select count() from t").noLeakCheck().expectSize().noRandomAccess().returns("count\n3\n");
            execute("insert into t values ('2024-01-04T00:00:00.000000Z', 4)");
            drainWalQueue();
            assertQuery("select count() from t").noLeakCheck().expectSize().noRandomAccess().returns("count\n4\n");
        });
    }

    @Test
    public void testRebaseWalRejectedForNonWalTable() throws Exception {
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, x int) timestamp(ts) partition by day bypass wal");
            try {
                execute("alter table t rebase wal");
                Assert.fail("expected rejection");
            } catch (SqlException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "is not a WAL table");
            }
        });
    }

    @Test
    public void testRebaseWalRejectedWhenNotSuspended() throws Exception {
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, x int) timestamp(ts) partition by day wal");
            try {
                execute("alter table t rebase wal");
                Assert.fail("expected rejection");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "requires the table to be suspended first");
            }
        });
    }

    @Test
    public void testRebaseWalRejectedWhenWriteNotDenied() throws Exception {
        // write-denial defaults to false; rebase requires it so suspension actually blocks writes.
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, x int) timestamp(ts) partition by day wal");
            execute("alter table t suspend wal");
            try {
                execute("alter table t rebase wal");
                Assert.fail("expected rejection");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "cairo.wal.apply.suspended.write.denied=true");
            }
        });
    }

    @Test
    public void testRebaseWalSucceedsWhenConfigSuspendsSameName() throws Exception {
        // Regression: a cairo.wal.apply.suspended.tables entry that shares the table's logical name
        // must not block REBASE WAL. The config list is matched by dir name, and the rebased table
        // gets a fresh dir, so its seed commit (getWalWriter on the new dir) is not denied. Before the
        // fix the config was matched by logical name, which the new dir shared, so the seed threw
        // "table is suspended" and the rebase rolled back.
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        // Logical name in the list; with dir-name matching this no longer suspends the table by itself.
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_TABLES, "t");
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, x int) timestamp(ts) partition by day wal");
            execute("insert into t values" +
                    " ('2024-01-01T00:00:00.000000Z', 1)," +
                    " ('2024-01-02T00:00:00.000000Z', 2)");
            drainWalQueue();
            assertQuery("select count() from t").noLeakCheck().expectSize().noRandomAccess().returns("count\n2\n");

            final TableToken oldToken = engine.verifyTableName("t");

            // Hard-suspend to block writes (the rebase precondition), then rebase.
            execute("alter table t suspend wal");
            execute("alter table t rebase wal");
            drainWalQueue();

            final TableToken newToken = engine.verifyTableName("t");
            Assert.assertNotEquals(oldToken.getDirName(), newToken.getDirName());
            // The fresh dir is not in the config list, so the rebased table is live and writable.
            Assert.assertFalse(engine.isWalApplySuspended(newToken));

            assertQuery("select count() from t").noLeakCheck().expectSize().noRandomAccess().returns("count\n2\n");
            execute("insert into t values ('2024-01-03T00:00:00.000000Z', 3)");
            drainWalQueue();
            assertQuery("select count() from t").noLeakCheck().expectSize().noRandomAccess().returns("count\n3\n");
        });
    }

    @Test
    public void testRebaseWalSeedFailureCommitsNewDirUnseeded() throws Exception {
        // REBASE WAL commits the registry swap (drop old, register new) and only then seeds the new
        // sequencer with empty transactions - the seed must follow the swap so the WAL apply job it wakes
        // sees the table live under its new dir. That seed (getWalWriter on the new dir plus
        // commitRebaseSeed) does real I/O and can fail on a full disk or a transient FS error. The swap is
        // intentionally NOT rolled back on a seed failure: the table stays committed on the new dir, intact
        // but unseeded - acceptable for this rare admin op. Crucially there is no data loss (the new dir
        // hard-links the partitions), and a name-registry reload (what a restart does) still finds the table
        // on the new dir. The failure is injected by refusing to open the new segment's _event file, which
        // is the only _event file opened during a rebase and only after the swap has committed.
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");

        final AtomicBoolean failSeed = new AtomicBoolean(false);
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (failSeed.get() && Utf8s.endsWithAscii(name, EVENT_FILE_NAME)) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };

        assertMemoryLeak(ff, () -> {
            execute("create table t (ts timestamp, x int) timestamp(ts) partition by day wal");
            execute("insert into t values" +
                    " ('2024-01-01T00:00:00.000000Z', 1)," +
                    " ('2024-01-02T00:00:00.000000Z', 2)," +
                    " ('2024-01-03T00:00:00.000000Z', 3)");
            drainWalQueue();
            assertQuery("select count() from t").noLeakCheck().expectSize().noRandomAccess().returns("count\n3\n");

            final TableToken oldToken = engine.verifyTableName("t");

            // Rebase requires the table to be hard-suspended first.
            execute("alter table t suspend wal");

            // Arm the seed failure, then rebase: the swap commits, the empty-seed commit then throws.
            failSeed.set(true);
            try {
                execute("alter table t rebase wal");
                Assert.fail("expected the seed I/O failure to abort the rebase");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), EVENT_FILE_NAME);
            } finally {
                failSeed.set(false);
            }

            // The swap committed before the seed failed, so the name now resolves to the NEW dir (a fresh
            // tableId), not the old one. The data survives via the new dir's hard-linked partitions.
            final TableToken afterToken = engine.verifyTableName("t");
            Assert.assertNotEquals(oldToken.getDirName(), afterToken.getDirName());
            Assert.assertNotEquals(oldToken.getTableId(), afterToken.getTableId());
            assertQuery("select count() from t").noLeakCheck().expectSize().noRandomAccess().returns("count\n3\n");

            // A name-registry reload (what a restart does) still finds the table on the new dir: registerName
            // durably logged ADD(new) and dropTable logged DROP(old) to tables.d.
            engine.releaseInactive();
            engine.reloadTableNames();
            engine.reconcileTableNameRegistryState();
            final TableToken afterReload = engine.verifyTableName("t");
            Assert.assertEquals(afterToken.getDirName(), afterReload.getDirName());
            assertQuery("select count() from t").noLeakCheck().expectSize().noRandomAccess().returns("count\n3\n");

            // The rebased table is functional (not suspended - the rebase installed a fresh sequencer): keep
            // ingesting on the new dir.
            execute("insert into t values ('2024-01-04T00:00:00.000000Z', 4)");
            drainWalQueue();
            assertQuery("select count() from t").noLeakCheck().expectSize().noRandomAccess().returns("count\n4\n");
        });
    }

    @Test
    public void testRebaseWalSeedsAppliedAloneThenEachInsertApplied() throws Exception {
        // An idle REBASE: the apply job reaches the two empty seed transactions before any new row and applies
        // them on their own. That must leave the table as it was, and every later insert, applied in a pass of
        // its own, must become visible.
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            // in order in the same day, out of order before the table's min (a new partition), a later day
            final String[] inserts = {"2022-02-24T01:00:00.000000Z", "2022-02-23T23:00:00.000000Z", "2022-02-26T01:00:00.000000Z"};
            for (boolean empty : new boolean[]{true, false}) {
                final String name = empty ? "empty_table" : "table_with_rows";
                execute("create table " + name + " (x long, ts timestamp) timestamp(ts) partition by day wal");
                String min = null;
                String max = null;
                int rowCount = 0;
                if (!empty) {
                    min = max = "2022-02-24T00:00:00.000000Z";
                    rowCount = 1;
                    execute("insert into " + name + " values (0, '" + min + "')");
                }
                drainWalQueue();
                execute("alter table " + name + " suspend wal");
                execute("alter table " + name + " rebase wal");
                drainWalQueueBounded(name + " seeds");
                assertRebasedTableState(name, name + " seeds", 2, min, max, rowCount);

                for (int i = 0; i < inserts.length; i++) {
                    final String ts = inserts[i];
                    execute("insert into " + name + " values (" + (i + 1) + ", '" + ts + "')");
                    final String label = name + " insert " + ts;
                    drainWalQueueBounded(label);
                    min = min == null || ts.compareTo(min) < 0 ? ts : min;
                    max = max == null || ts.compareTo(max) > 0 ? ts : max;
                    rowCount++;
                    assertRebasedTableState(name, label, 3 + i, min, max, rowCount);
                }
            }
        });
    }

    @Test
    public void testRebaseWalSeedsAppliedWithTheFirstInsertKeepTheMinTimestamp() throws Exception {
        // The two empty seed transactions REBASE WAL writes are applied in one block with the first insert when
        // no apply pass runs in between. A transaction with no rows must not move the table's min or max
        // timestamp; the seeds record min and max timestamp 0.
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            final String[][] cases = {
                    // row before the REBASE (null: an empty table), first insert after it, expected min, expected max
                    {"2022-02-24T00:00:00.000000Z", "2022-02-24T01:00:00.000000Z", "2022-02-24T00:00:00.000000Z", "2022-02-24T01:00:00.000000Z"},
                    {"2022-02-24T00:00:00.000000Z", "2022-02-23T23:00:00.000000Z", "2022-02-23T23:00:00.000000Z", "2022-02-24T00:00:00.000000Z"},
                    {"2022-02-24T00:00:00.000000Z", "2022-02-26T01:00:00.000000Z", "2022-02-24T00:00:00.000000Z", "2022-02-26T01:00:00.000000Z"},
                    {null, "2022-02-24T01:00:00.000000Z", "2022-02-24T01:00:00.000000Z", "2022-02-24T01:00:00.000000Z"},
            };
            int n = 0;
            for (String[] c : cases) {
                final String name = "t" + n++;
                execute("create table " + name + " (x long, ts timestamp) timestamp(ts) partition by day wal");
                final int rowCount = c[0] != null ? 2 : 1;
                if (c[0] != null) {
                    execute("insert into " + name + " values (1, '" + c[0] + "')");
                }
                drainWalQueue();
                execute("alter table " + name + " suspend wal");
                execute("alter table " + name + " rebase wal");
                // No apply pass between the REBASE and the insert.
                execute("insert into " + name + " values (2, '" + c[1] + "')");
                drainWalQueue();
                final String label = name + " insert=" + c[1];
                Assert.assertFalse(label, engine.getTableSequencerAPI().isSuspended(engine.verifyTableName(name)));
                assertQuery("select table_min_timestamp, table_max_timestamp from tables() where table_name = '" + name + "'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("table_min_timestamp\ttable_max_timestamp\n" + c[2] + '\t' + c[3] + '\n');
                assertQuery("select min(ts), max(ts), count() from " + name)
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .returns("min\tmax\tcount\n" + c[2] + '\t' + c[3] + '\t' + rowCount + '\n');
                assertQuery("select count() from table_partitions('" + name + "') where minTimestamp < '2022'")
                        .noLeakCheck()
                        .expectSize()
                        .noRandomAccess()
                        .returns("count\n0\n");
            }
        });
    }

    @Test
    public void testWalApplySuspendForcesAllNonStructuralAlters() throws Exception {
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            // Every non-structural change must force-apply on a hard-suspended table (no tableSuspended).
            final String[] nonStructural = {
                    "alter table %s drop partition list '2024-01-01'",
                    "alter table %s force drop partition list '2024-01-01'",
                    "alter table %s detach partition list '2024-01-01'",
                    "alter table %s squash partitions",
                    "alter table %s alter column sym drop index",
                    "alter table %s alter column sym2 add index",
                    "alter table %s alter column sym nocache",
                    "alter table %s alter column sym2 cache",
                    "alter table %s alter column sym2 symbol capacity 1024",
                    "alter table %s set param maxUncommittedRows = 1000",
                    "alter table %s set param o3MaxLag = 10s",
                    "alter table %s set ttl 4 weeks",
                    "alter table %s convert partition to parquet list '2024-01-01'",
            };
            int n = 0;
            for (String alter : nonStructural) {
                final String table = "tns_" + (n++);
                createSuspendableTable(table);
                execute("alter table " + table + " suspend wal");
                execute(String.format(alter, table)); // force-applied; must not throw
            }

            // CONVERT ... TO NATIVE needs a parquet partition first (done before suspending).
            createSuspendableTable("tns_native");
            execute("alter table tns_native convert partition to parquet list '2024-01-01'");
            drainWalQueue();
            execute("alter table tns_native suspend wal");
            execute("alter table tns_native convert partition to native list '2024-01-01'"); // must not throw

            // Every structural change stays denied on a hard-suspended table.
            final String[] structural = {
                    "alter table %s add column y int",
                    "alter table %s drop column x",
                    "alter table %s rename column x to z",
                    "alter table %s alter column x type long",
                    "alter table %s dedup enable upsert keys(ts)",
            };
            int s = 0;
            for (String alter : structural) {
                final String table = "ts_" + (s++);
                createSuspendableTable(table);
                execute("alter table " + table + " suspend wal");
                try {
                    execute(String.format(alter, table));
                    Assert.fail("expected the structural change to be denied: " + alter);
                } catch (CairoException e) {
                    Assert.assertTrue(alter + " -> " + e.getMessage(), e.isTableSuspended());
                }
            }
        });
    }

    @Test
    public void testWalApplySuspendForcesNonStructuralAlter() throws Exception {
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, sym symbol index, x int) timestamp(ts) partition by day wal");
            execute("insert into t values ('2024-01-01T00:00:00.000000Z', 'A', 1)");
            drainWalQueue();
            assertQuery("select count() from t").noLeakCheck().expectSize().noRandomAccess().returns("count\n1\n");

            final TableToken tt = engine.verifyTableName("t");
            try (TableReader reader = engine.getReader(tt)) {
                Assert.assertTrue(reader.getMetadata().isColumnIndexed(reader.getMetadata().getColumnIndex("sym")));
            }

            execute("alter table t suspend wal");

            // Non-structural change is force-applied directly to the suspended table (WAL bypass),
            // even though WAL writes are denied.
            execute("alter table t alter column sym drop index");
            try (TableReader reader = engine.getReader(tt)) {
                Assert.assertFalse(reader.getMetadata().isColumnIndexed(reader.getMetadata().getColumnIndex("sym")));
            }

            // A structural change is not forced; it stays denied on the hard-suspended table.
            try {
                execute("alter table t add column y int");
                Assert.fail("expected the structural change to be denied");
            } catch (CairoException e) {
                Assert.assertTrue(e.isTableSuspended());
            }
        });
    }

    @Test
    public void testWalApplySuspendViaConfigDeniesWrites() throws Exception {
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, x int) timestamp(ts) partition by day wal");
            execute("insert into t values ('2024-01-01T00:00:00.000000Z', 1)");
            drainWalQueue();
            assertQuery("select count() from t").noLeakCheck().expectSize().noRandomAccess().returns("count\n1\n");

            // The reloadable config list suspends the table and denies writes.
            final String dirName = engine.verifyTableName("t").getDirName();
            setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_TABLES, dirName);
            Assert.assertTrue(engine.isWalApplySuspended(engine.verifyTableName("t")));
            try {
                execute("insert into t values ('2024-01-02T00:00:00.000000Z', 2)");
                Assert.fail("expected the write to be denied");
            } catch (CairoException e) {
                Assert.assertTrue(e.isTableSuspended());
            }

            // Removing it from the config (a reload) re-allows writes.
            setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_TABLES, null);
            Assert.assertFalse(engine.isWalApplySuspended(engine.verifyTableName("t")));
            execute("insert into t values ('2024-01-02T00:00:00.000000Z', 2)");
            drainWalQueue();
            assertQuery("select count() from t").noLeakCheck().expectSize().noRandomAccess().returns("count\n2\n");
        });
    }

    @Test
    public void testWalApplySuspendWriteDeniedFlagIsReloadable() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, x int) timestamp(ts) partition by day wal");
            execute("alter table t suspend wal");
            Assert.assertTrue(engine.isWalApplySuspended(engine.verifyTableName("t")));

            // Flag off (default): a suspended table still accepts writes (buffered for later apply).
            Assert.assertFalse(engine.getConfiguration().isWalApplySuspendedWriteDenied());
            execute("insert into t values ('2024-01-01T00:00:00.000000Z', 1)");

            // Turn the flag on at runtime (reload): writes are now denied.
            setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
            Assert.assertTrue(engine.getConfiguration().isWalApplySuspendedWriteDenied());
            try {
                execute("insert into t values ('2024-01-02T00:00:00.000000Z', 2)");
                Assert.fail("expected the write to be denied");
            } catch (CairoException e) {
                Assert.assertTrue(e.isTableSuspended());
            }

            // Turn it back off (reload): writes are accepted again.
            setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "false");
            Assert.assertFalse(engine.getConfiguration().isWalApplySuspendedWriteDenied());
            execute("insert into t values ('2024-01-03T00:00:00.000000Z', 3)");

            // Resume and apply: the two accepted rows materialize, the denied one was never written.
            execute("alter table t resume wal");
            drainWalQueue();
            assertQuery("select count() from t").noLeakCheck().expectSize().noRandomAccess().returns("count\n2\n");
        });
    }

    @Test
    public void testWalEventReaderConcurrentReadWrite() throws Exception {
        AtomicReference<TestUtils.LeakProneCode> eventFileLengthCallBack = new AtomicReference<>();

        FilesFacade ff = new TestFilesFacadeImpl() {

            @Override
            public long length(long fd) {
                long len = super.length(fd);
                if (fd == this.fd && eventFileLengthCallBack.get() != null) {
                    TestUtils.unchecked(() -> {
                        eventFileLengthCallBack.get().run();
                        eventFileLengthCallBack.set(null);
                    });
                }
                return len;
            }

            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (fd == this.fd) {
                    if (eventFileLengthCallBack.get() != null) {
                        TestUtils.unchecked(() -> {
                            eventFileLengthCallBack.get().run();
                            eventFileLengthCallBack.set(null);
                        });
                    }

                    // Windows does not allow to map beyond file length
                    // simulate it with asserts for all other platforms
                    Assert.assertTrue(offset + len <= super.length(fd));
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }

            @Override
            public long openRO(LPSZ path) {
                long fd = super.openRO(path);
                if (Utf8s.endsWithAscii(path, EVENT_FILE_NAME)) {
                    this.fd = fd;
                }
                return fd;
            }
        };

        assertMemoryLeak(
                ff, () -> {
                    final String tableName = testName.getMethodName();
                    final TableModel model = new TableModel(configuration, tableName, PartitionBy.HOUR)
                            .col("a", ColumnType.INT)
                            .col("b", ColumnType.SYMBOL)
                            .timestamp("ts")
                            .wal();
                    final TableToken tableToken = createTable(model);

                    final WalWriter walWriter = engine.getWalWriter(tableToken);
                    final TableWriter.Row row = walWriter.newRow(0);
                    row.putInt(0, 1);
                    row.append();

                    walWriter.commit();

                    eventFileLengthCallBack.set(() -> {
                        // Close wal segments after the moment when _event file length is taken
                        // but before it's mapped to memory
                        walWriter.close();
                        engine.releaseInactive();
                    });

                    drainWalQueue();

                    assertQuery(tableName)
                            .noLeakCheck()
                            .expectSize()
                            .timestamp("ts")
                            .returns("""
                                    a\tb\tts
                                    1\t\t1970-01-01T00:00:00.000000Z
                                    """);
                }
        );
    }

    @Test
    public void testWalEventReaderMaxTxnTooLarge() throws Exception {
        // This test simulates the scenario where data was written via mmap,
        // but not fully flushed to disk.
        // The specific case is that the `_event` file has a `maxTxn` outside the index
        // recorded in `_event.i`.
        // On Windows we tolerate the `_event.i` file being shorter than expected (see `try/catch` in impl),
        // On other platforms we require the file to be at least as long, but can tolerate
        // null index data.

        assertMemoryLeak(() -> {
            final String tableName = testName.getMethodName();
            final TableModel model = new TableModel(configuration, tableName, PartitionBy.HOUR)
                    .col("a", ColumnType.INT)
                    .col("b", ColumnType.SYMBOL)
                    .timestamp("ts")
                    .wal();
            final TableToken tableToken = createTable(model);

            final WalWriter walWriter = engine.getWalWriter(tableToken);
            final TableWriter.Row row = walWriter.newRow(0);
            row.putInt(0, 1);
            row.append();

            walWriter.commit();
            walWriter.close();
            engine.releaseInactive();

            final int newMaxTxn = 200_000;
            try (
                    final Path walePath = new Path()
                            .of(configuration.getDbRoot())
                            .concat(tableToken)
                            .concat(WAL_NAME_BASE + 1)
                            .concat("0")
                            .concat(EVENT_FILE_NAME);
                    final MemoryMARW eventMem = Vm.getCMARWInstance()
            ) {
                Assert.assertTrue(Files.exists(walePath.$()));
                eventMem.of(
                        engine.getConfiguration().getFilesFacade(),
                        walePath.$(),
                        configuration.getWalEventAppendPageSize(),
                        WALE_HEADER_SIZE,
                        MemoryTag.MMAP_TABLE_WAL_WRITER,
                        CairoConfiguration.O_NONE,
                        Files.POSIX_MADV_RANDOM
                );

                // We hack the wale header's `maxTxn` so it's
                // well outside what's both the `_event` and `_event.i` files.
                eventMem.putInt(0, newMaxTxn);

                if (!Os.isWindows()) {
                    try (
                            final Path waleIndexPath = new Path()
                                    .of(configuration.getDbRoot())
                                    .concat(tableToken)
                                    .concat(WAL_NAME_BASE + 1)
                                    .concat("0")
                                    .concat(EVENT_INDEX_FILE_NAME)) {
                        try (
                                final MemoryMARW eventIndexMem = Vm.getCMARWInstance()
                        ) {
                            eventIndexMem.of(
                                    engine.getConfiguration().getFilesFacade(),
                                    waleIndexPath.$(),
                                    configuration.getWalEventAppendPageSize(),
                                    -1,
                                    MemoryTag.MMAP_TABLE_WAL_WRITER,
                                    CairoConfiguration.O_NONE,
                                    Files.POSIX_MADV_RANDOM
                            );

                            // Extend the file with 0 content to simulate unflushed pages.
                            eventIndexMem.putLong((newMaxTxn + 1) * Long.BYTES, 0);

                            // Don't truncate!
                            eventIndexMem.close(false);
                        }

                        final long newWaleIndexSize = engine.getConfiguration().getFilesFacade().length(waleIndexPath.$());
                        Assert.assertTrue(newWaleIndexSize >= (newMaxTxn + 2) * Long.BYTES);
                    }
                }
            }

            drainWalQueue();

            assertQuery(tableName)
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            a\tb\tts
                            1\t\t1970-01-01T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testWalSegmentInit() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = "testWalSegmentInit";
            TableToken tableToken;
            TableModel model = new TableModel(configuration, tableName, PartitionBy.YEAR)
                    .col("a", ColumnType.BYTE)
                    .timestamp("ts")
                    .wal();
            tableToken = createTable(model);

            assertTableExistence(true, tableToken);

            WalDirectoryPolicy oldPolicy = engine.getWalDirectoryPolicy();
            try {
                engine.setWalDirectoryPolicy(new WalDirectoryPolicy() {
                    @Override
                    public void initDirectory(Path dirPath) {
                        final File segmentDirFile = new File(dirPath.toString());
                        final File customInitFile = new File(segmentDirFile, "customInitFile");
                        try {
                            //noinspection ResultOfMethodCallIgnored
                            customInitFile.createNewFile();
                        } catch (IOException e) {
                            throw new RuntimeException(e);
                        }
                    }

                    @Override
                    public boolean isInUse(Path path) {
                        return false;
                    }

                    @Override
                    public void rollbackDirectory(Path path) {
                        // do nothing
                    }

                    @Override
                    public boolean truncateFilesOnClose() {
                        return true;
                    }
                });

                try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                    for (int i = 0; i < 10; i++) {
                        TableWriter.Row row = walWriter.newRow(0);
                        row.putByte(0, (byte) i);
                        row.append();
                    }

                    walWriter.commit();
                }

                assertWalExistence(true, tableToken, 1);
                File segmentDir = assertSegmentExistence(true, tableToken, 1, 0);

                final File customInitFile = new File(segmentDir, "customInitFile");
                assertTrue(customInitFile.exists());
            } finally {
                engine.setWalDirectoryPolicy(oldPolicy);
            }
        });
    }

    @Test
    public void testWalSegmentKeepsPendingOnClose() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = "testWalSegmentKeepsPendingOnClose";
            TableToken tableToken;
            TableModel model = new TableModel(configuration, tableName, PartitionBy.YEAR)
                    .col("a", ColumnType.BYTE)
                    .timestamp("ts")
                    .wal();
            tableToken = createTable(model);

            assertTableExistence(true, tableToken);
            String pending = "custom.pending";
            WalDirectoryPolicy oldPolicy = engine.getWalDirectoryPolicy();
            try {
                engine.setWalDirectoryPolicy(new WalDirectoryPolicy() {
                    @Override
                    public void initDirectory(Path dirPath) {
                        final File segmentDirFile = new File(dirPath.toString());
                        final File customInitFile = new File(segmentDirFile, pending);
                        try {
                            //noinspection ResultOfMethodCallIgnored
                            customInitFile.createNewFile();
                        } catch (IOException e) {
                            throw new RuntimeException(e);
                        }
                    }

                    @Override
                    public boolean isInUse(Path path) {
                        return true;
                    }

                    @SuppressWarnings("ResultOfMethodCallIgnored")
                    @Override
                    public void rollbackDirectory(Path path) {
                        final File segmentDirFile = new File(path.toString());
                        final File customInitFile = new File(segmentDirFile, pending);
                        customInitFile.delete();
                    }

                    @Override
                    public boolean truncateFilesOnClose() {
                        return true;
                    }
                });

                try (WalWriter wal1 = engine.getWalWriter(tableToken);
                     WalWriter wal2 = engine.getWalWriter(tableToken)
                ) {
                    for (int i = 0; i < 10; i++) {
                        TableWriter.Row row = wal1.newRow(0);
                        row.putByte(0, (byte) i);
                        row.append();
                    }
                    wal1.commit();

                    // wal2 without commits
                    wal2.truncateSoft();
                }

                assertWalExistence(true, tableToken, 1);
                File segmentDir = assertSegmentExistence(true, tableToken, 1, 0);

                final File pendingFile = new File(segmentDir, pending);
                assertTrue(pendingFile.exists());

                assertWalExistence(true, tableToken, 2);
                File segmentDir2 = assertSegmentExistence(true, tableToken, 2, 0);

                final File pendingFile2 = new File(segmentDir2, pending);
                assertTrue(pendingFile2.exists());
            } finally {
                engine.setWalDirectoryPolicy(oldPolicy);
            }
        });
    }

    @Test
    public void testWalWriterNonWalPrecedenceAndLifecycle() throws Exception {
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            // 1. Dropped non-WAL table: verifyTableToken runs before !isWal() and reports tableDoesNotExist.
            execute("CREATE TABLE t_drop (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            final TableToken droppedToken = engine.verifyTableName("t_drop");
            execute("DROP TABLE t_drop");
            assertGetWalWriterThrowsTableDoesNotExist(droppedToken);
            Assert.assertNull(engine.getTableSequencerAPI().getTxnTrackerIfExists(droppedToken));

            // 2. Non-WAL table dropped and recreated as WAL: stale non-WAL token trips verifyTableToken
            //    with TableReferenceOutOfDateException, while the fresh WAL token succeeds.
            execute("CREATE TABLE t_recreate (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            final TableToken staleNonWalToken = engine.verifyTableName("t_recreate");
            execute("DROP TABLE t_recreate");
            execute("CREATE TABLE t_recreate (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            final TableToken freshWalToken = engine.verifyTableName("t_recreate");
            assertGetWalWriterThrowsOutOfDate(staleNonWalToken);
            try (WalWriter writer = engine.getWalWriter(freshWalToken)) {
                TableWriter.Row row = writer.newRow(0);
                row.putInt(0, 7);
                row.append();
                writer.commit();
            }
            drainWalQueue();
            assertQuery("SELECT a FROM t_recreate").noLeakCheck().expectSize().returns("a\n7\n");

            // 3. Renamed non-WAL table: fresh token reports the new table name and leaks no SeqTxnTracker;
            //    old token throws tableDoesNotExist.
            execute("CREATE TABLE t_rename_old (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            final TableToken oldRenameToken = engine.verifyTableName("t_rename_old");
            execute("RENAME TABLE t_rename_old TO t_rename_new");
            final TableToken renamedToken = engine.verifyTableName("t_rename_new");
            assertGetWalWriterRejectedNonWal(renamedToken, "t_rename_new");
            Assert.assertNull(engine.getTableSequencerAPI().getTxnTrackerIfExists(renamedToken));
            assertGetWalWriterThrowsTableDoesNotExist(oldRenameToken);
            Assert.assertNull(engine.getTableSequencerAPI().getTxnTrackerIfExists(oldRenameToken));

            // 4. WAL table converted to BYPASS WAL and reloaded: stale WAL token throws
            //    TableReferenceOutOfDateException; fresh non-WAL token is rejected as non-WAL.
            execute("CREATE TABLE t_conv (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            final TableToken staleWalToken = engine.verifyTableName("t_conv");
            execute("ALTER TABLE t_conv SET TYPE BYPASS WAL");
            engine.load();
            final TableToken convertedToken = engine.verifyTableName("t_conv");
            Assert.assertFalse(convertedToken.isWal());
            assertGetWalWriterThrowsOutOfDate(staleWalToken);
            assertGetWalWriterRejectedNonWal(convertedToken, "t_conv");
            execute("INSERT INTO t_conv VALUES (99, '2024-01-01T00:00:00.000000Z')");
            assertQuery("SELECT a FROM t_conv").noLeakCheck().expectSize().returns("a\n99\n");

            // 5. Write-denied disabled: getWalWriter/getWalWriterUnsafe still reject non-WAL tables
            //    with the non-critical error and install no SeqTxnTracker.
            setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "false");
            execute("CREATE TABLE t_no_deny (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            final TableToken noDenyToken = engine.verifyTableName("t_no_deny");
            assertGetWalWriterRejectedNonWal(noDenyToken, "t_no_deny");
            Assert.assertNull(engine.getTableSequencerAPI().getTxnTrackerIfExists(noDenyToken));
            Assert.assertEquals(0, engine.getBusyWalWriterCount());
        });
    }

    @Test
    public void testWalWriterNonWalRejectedWithSuspendedWriteDenied() throws Exception {
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            final String tableName = testName.getMethodName();
            execute("CREATE TABLE " + tableName + " (a INT, b SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            final TableToken tableToken = engine.verifyTableName(tableName);
            Assert.assertFalse(tableToken.isWal());

            // Repeated rejections via both getWalWriter and getWalWriterUnsafe must return a
            // non-critical non-WAL error without installing a SeqTxnTracker or busy WAL writer.
            assertGetWalWriterRejectedNonWal(tableToken, tableName);
            assertGetWalWriterRejectedNonWal(tableToken, tableName);
            Assert.assertNull(engine.getTableSequencerAPI().getTxnTrackerIfExists(tableToken));
            Assert.assertEquals(0, engine.getBusyWalWriterCount());

            // Even if the non-WAL table dirName appears in cairo.wal.apply.suspended.tables,
            // !tableToken.isWal() must fire before isWalApplySuspended() and install no tracker.
            setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_TABLES, tableToken.getDirName());
            try {
                assertGetWalWriterRejectedNonWal(tableToken, tableName);
                Assert.assertNull(engine.getTableSequencerAPI().getTxnTrackerIfExists(tableToken));
            } finally {
                setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_TABLES, null);
            }

            // The non-WAL table remains healthy and writable after rejected WAL writer acquires.
            execute("INSERT INTO " + tableName + " VALUES (42, 'ok', '2024-01-01T00:00:00.000000Z')");
            assertQuery("SELECT a, b FROM " + tableName)
                    .noLeakCheck()
                    .expectSize()
                    .returns("a\tb\n42\tok\n");
            Assert.assertNull(engine.getTableSequencerAPI().getTxnTrackerIfExists(tableToken));
        });
    }

    @Test
    public void testWalWriterTableWriterApiLiveViewRejected() throws Exception {
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_lv (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("INSERT INTO base_lv VALUES (1, '2024-01-01T00:00:00.000000Z')");
            drainWalQueue();

            execute("""
                    CREATE LIVE VIEW lv_probe FLUSH EVERY 1s START FROM NOW AS
                    SELECT ts, a, row_number() OVER w AS rn FROM base_lv
                    WINDOW w AS (PARTITION BY a ORDER BY ts ANCHOR DAILY '00:00')
                    """);
            final TableToken lvToken = engine.verifyTableName("lv_probe");
            Assert.assertTrue(lvToken.isLiveView());
            Assert.assertFalse(lvToken.isView());
            Assert.assertTrue(lvToken.isWal());
            final long seqTxnBefore = engine.getTableSequencerAPI().lastTxn(lvToken);

            // Both getTableWriterAPI overloads must reject live views with write-denied enabled,
            // disabled, and even when the live view dirName is listed in cairo.wal.apply.suspended.tables.
            assertLiveViewTableWriterApiRejected(lvToken, "lv_probe");
            setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_TABLES, lvToken.getDirName());
            try {
                assertLiveViewTableWriterApiRejected(lvToken, "lv_probe");
            } finally {
                setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_TABLES, null);
            }
            setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "false");
            assertLiveViewTableWriterApiRejected(lvToken, "lv_probe");

            // Rejected getTableWriterAPI calls mint no WAL directory, busy writer, or sequencer transaction.
            Assert.assertEquals(0, engine.getBusyWalWriterCount());
            Assert.assertEquals(0, engine.getBusyWriterCount());
            Assert.assertEquals(seqTxnBefore, engine.getTableSequencerAPI().lastTxn(lvToken));
            assertWalExistence(false, lvToken, 1);

            // Positive control: LiveViewRefreshJob uses getWalWriter / getWalWriterUnsafe, and
            // getWriter remains open for live views.
            try (WalWriter ignored = engine.getWalWriter(lvToken)) {
                Assert.assertEquals(1, engine.getBusyWalWriterCount());
            }
            try (WalWriter ignored = engine.getWalWriterUnsafe(lvToken)) {
                Assert.assertEquals(1, engine.getBusyWalWriterCount());
            }
            try (TableWriter ignored = engine.getWriter(lvToken, "test")) {
                Assert.assertEquals(1, engine.getBusyWriterCount());
            }
            Assert.assertEquals(0, engine.getBusyWalWriterCount());
            Assert.assertEquals(0, engine.getBusyWriterCount());

            // Precedence: dropped live view throws tableDoesNotExist, and recreating as a WAL
            // table makes the stale live view token throw TableReferenceOutOfDateException while
            // the fresh table token and name succeed.
            execute("DROP LIVE VIEW lv_probe");
            try (TableWriterAPI ignored = engine.getTableWriterAPI(lvToken, "test")) {
                Assert.fail("expected tableDoesNotExist for dropped live view token");
            } catch (CairoException e) {
                Assert.assertTrue(e.isTableDoesNotExist());
            }
            try (TableWriterAPI ignored = engine.getTableWriterAPI("lv_probe", "test")) {
                Assert.fail("expected tableDoesNotExist for dropped live view name");
            } catch (CairoException e) {
                Assert.assertTrue(e.isTableDoesNotExist());
            }

            execute("CREATE TABLE lv_probe (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            final TableToken recreatedToken = engine.verifyTableName("lv_probe");
            try (TableWriterAPI ignored = engine.getTableWriterAPI(lvToken, "test")) {
                Assert.fail("expected TableReferenceOutOfDateException for stale live view token");
            } catch (TableReferenceOutOfDateException expected) {
                // expected
            }
            try (TableWriterAPI writer = engine.getTableWriterAPI(recreatedToken, "test")) {
                TableWriter.Row row = writer.newRow(0);
                row.putInt(0, 7);
                row.append();
                writer.commit();
            }
            try (TableWriterAPI writer = engine.getTableWriterAPI("lv_probe", "test")) {
                TableWriter.Row row = writer.newRow(1_000_000L);
                row.putInt(0, 8);
                row.append();
                writer.commit();
            }
            drainWalQueue();
            assertQuery("SELECT a FROM lv_probe").noLeakCheck().expectSize().returns("a\n7\n8\n");
        });
    }

    @Test
    public void testWalWriterViewRejected() throws Exception {
        setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_t (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("INSERT INTO base_t VALUES (1, '2024-01-01T00:00:00.000000Z')");
            drainWalQueue();

            execute("CREATE VIEW v_probe AS (SELECT a, ts FROM base_t)");
            drainViewQueue();
            final TableToken viewToken = engine.verifyTableName("v_probe");
            Assert.assertTrue(viewToken.isView());
            Assert.assertTrue(viewToken.isWal());
            final long seqTxnBefore = engine.getTableSequencerAPI().lastTxn(viewToken);

            // Regular SQL views must fail on getWalWriter, getWalWriterUnsafe, both getTableWriterAPI
            // overloads, getWriter, and both getWriterOrPublishCommand overloads with write-denied
            // enabled, disabled, and even when the view dirName is listed in cairo.wal.apply.suspended.tables.
            assertViewWriteRejected(viewToken, "v_probe");
            setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_TABLES, viewToken.getDirName());
            try {
                assertViewWriteRejected(viewToken, "v_probe");
            } finally {
                setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_TABLES, null);
            }
            setProperty(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED, "false");
            assertViewWriteRejected(viewToken, "v_probe");

            // No WAL directory, busy writer, or sequencer transaction may be minted on the view.
            Assert.assertEquals(0, engine.getBusyWalWriterCount());
            Assert.assertEquals(0, engine.getBusyWriterCount());
            Assert.assertEquals(seqTxnBefore, engine.getTableSequencerAPI().lastTxn(viewToken));
            assertWalExistence(false, viewToken, 1);

            // getWriterUnsafe stays open for ApplyWal2TableJob; while it holds the writer, both
            // getWriterOrPublishCommand overloads reject a non-structural command (which would
            // otherwise enqueue onto the WAL-backed writer) without mutating the view on tick().
            final AlterOperation viewCmd = new AlterOperationBuilder()
                    .ofSetParamUncommittedRows(0, viewToken, viewToken.getTableId(), 12_345)
                    .build();
            try (TableWriter held = engine.getWriterUnsafe(viewToken, "apply")) {
                Assert.assertNotNull(held);
                Assert.assertEquals(1, engine.getBusyWriterCount());
                final int maxUncommittedBefore = held.getMetadata().getMaxUncommittedRows();
                assertViewWriteRejectedOnPublishCommand(viewToken, "v_probe", viewCmd);
                held.tick(true);
                Assert.assertEquals(maxUncommittedBefore, held.getMetadata().getMaxUncommittedRows());
            }
            Assert.assertEquals(0, engine.getBusyWriterCount());

            // The view remains queryable and alterable via ViewWalWriter afterwards.
            assertQuery("SELECT a FROM v_probe").noLeakCheck().expectSize().returns("a\n1\n");
            execute("ALTER VIEW v_probe AS (SELECT a + 1 AS a, ts FROM base_t)");
            drainViewQueue();
            assertQuery("SELECT a FROM v_probe").noLeakCheck().expectSize().returns("a\n2\n");

            // Positive control: regular tables still acquire TableWriter through getWriter and
            // both getWriterOrPublishCommand overloads.
            final TableToken baseToken = engine.verifyTableName("base_t");
            final AlterOperation baseCmd = new AlterOperationBuilder()
                    .ofDropColumn(0, baseToken, baseToken.getTableId())
                    .build();
            final AtomicInteger baseSinkCalls = new AtomicInteger();
            try (TableWriter writer = engine.getWriter(baseToken, "test")) {
                Assert.assertNotNull(writer);
            }
            try (TableWriter writer = engine.getWriterOrPublishCommand(baseToken, baseCmd)) {
                Assert.assertNotNull(writer);
            }
            try (TableWriter writer = engine.getWriterOrPublishCommand(baseToken, baseCmd, id -> baseSinkCalls.incrementAndGet())) {
                Assert.assertNotNull(writer);
            }
            Assert.assertEquals(0, baseSinkCalls.get());
            Assert.assertEquals(0, engine.getBusyWriterCount());

            // Positive control: materialized views (isView() == false, isMatView() == true) still
            // acquire WalWriter and TableWriterAPI cleanly.
            execute("CREATE MATERIALIZED VIEW mv_probe AS (SELECT ts, count() cnt FROM base_t SAMPLE BY 1h) PARTITION BY DAY");
            final TableToken mvToken = engine.verifyTableName("mv_probe");
            Assert.assertTrue(mvToken.isMatView());
            Assert.assertFalse(mvToken.isView());
            try (WalWriter ignored = engine.getWalWriter(mvToken)) {
                Assert.assertEquals(1, engine.getBusyWalWriterCount());
            }
            try (TableWriterAPI ignored = engine.getTableWriterAPI(mvToken, "test")) {
                Assert.assertEquals(1, engine.getBusyWalWriterCount());
            }
            try (TableWriterAPI ignored = engine.getTableWriterAPI("mv_probe", "test")) {
                Assert.assertEquals(1, engine.getBusyWalWriterCount());
            }
            Assert.assertEquals(0, engine.getBusyWalWriterCount());

            // Precedence: dropped view token throws tableDoesNotExist, and recreating as a WAL
            // table makes the stale view token throw TableReferenceOutOfDateException while the
            // fresh WAL table token succeeds.
            execute("DROP VIEW v_probe");
            assertGetWalWriterThrowsTableDoesNotExist(viewToken);
            assertWriterDoorsThrowTableDoesNotExist(viewToken, "v_probe", viewCmd);

            execute("CREATE TABLE v_probe (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            final TableToken recreatedToken = engine.verifyTableName("v_probe");
            assertGetWalWriterThrowsOutOfDate(viewToken);
            assertWriterDoorsThrowOutOfDate(viewToken, viewCmd);
            try (WalWriter writer = engine.getWalWriter(recreatedToken)) {
                TableWriter.Row row = writer.newRow(0);
                row.putInt(0, 5);
                row.append();
                writer.commit();
            }
            drainWalQueue();
            assertQuery("SELECT a FROM v_probe").noLeakCheck().expectSize().returns("a\n5\n");
        });
    }

    @Test
    public void testWalWritersUnknownTable() throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = testName.getMethodName();
            TableModel model = new TableModel(configuration, tableName, PartitionBy.HOUR)
                    .col("a", ColumnType.INT)
                    .col("b", ColumnType.SYMBOL)
                    .timestamp("ts"); // not a WAL table
            final TableToken tableToken = createTable(model);
            assertGetWalWriterRejectedNonWal(tableToken, tableName);
            Assert.assertNull(engine.getTableSequencerAPI().getTxnTrackerIfExists(tableToken));
            Assert.assertEquals(0, engine.getBusyWalWriterCount());

            execute("INSERT INTO " + tableName + " VALUES (1, 'x', '2024-01-01T00:00:00.000000Z')");
            assertQuery("SELECT a, b FROM " + tableName)
                    .noLeakCheck()
                    .expectSize()
                    .returns("a\tb\n1\tx\n");
        });
    }

    // A row of the table of testSavepointRollbackRewindsEveryColumnType with every column
    // set from i, and the VARCHAR as given.
    private static void appendEveryTypeRow(WalWriter w, DirectArray array, long bin, int i, String varchar, long ts) {
        final TableWriter.Row row = w.newRow(ts);
        row.putInt(0, i);
        row.putVarchar(1, new Utf8String(varchar));
        row.putStr(2, "s" + i);
        Unsafe.putByte(bin, (byte) i);
        Unsafe.putByte(bin + 1, (byte) (i + 1));
        row.putBin(3, bin, 2);
        array.setType(ColumnType.encodeArrayType(ColumnType.DOUBLE, 1));
        array.setDimLen(0, 2);
        array.applyShape();
        array.putDouble(0, i);
        array.putDouble(1, i + 0.5);
        row.putArray(4, array);
        row.putSym(5, "sym" + i);
        row.putLong256(6, i, i, i, i);
        row.putUuid(7, "a0eebc99-9c0b-4ef8-bb6d-6bb9bd38" + (i < 10 ? "000" : "00") + i);
        row.append();
    }

    // A row of a table (v INT, ts TIMESTAMP).
    private static void appendSavepointRow(WalWriter w, int v, long ts) {
        final TableWriter.Row row = w.newRow(ts);
        row.putInt(0, v);
        row.append();
    }

    private static void assertGetWalWriterRejectedNonWal(TableToken tableToken, String expectedTableName) {
        final String expectedMessage = "table is not WAL enabled [table=" + expectedTableName + ']';
        for (int i = 0; i < 2; i++) {
            try (WalWriter ignored = i == 0 ? engine.getWalWriter(tableToken) : engine.getWalWriterUnsafe(tableToken)) {
                Assert.fail("expected non-WAL rejection for " + expectedTableName);
            } catch (CairoException e) {
                assertNonCriticalRejection(e, expectedMessage);
            }
        }
    }

    private static void assertGetWalWriterThrowsOutOfDate(TableToken tableToken) {
        for (int i = 0; i < 2; i++) {
            try (WalWriter ignored = i == 0 ? engine.getWalWriter(tableToken) : engine.getWalWriterUnsafe(tableToken)) {
                Assert.fail("expected TableReferenceOutOfDateException for " + tableToken.getTableName());
            } catch (TableReferenceOutOfDateException expected) {
                // expected
            }
        }
    }

    private static void assertGetWalWriterThrowsTableDoesNotExist(TableToken tableToken) {
        for (int i = 0; i < 2; i++) {
            try (WalWriter ignored = i == 0 ? engine.getWalWriter(tableToken) : engine.getWalWriterUnsafe(tableToken)) {
                Assert.fail("expected table-does-not-exist for " + tableToken.getTableName());
            } catch (CairoException e) {
                Assert.assertTrue("expected tableDoesNotExist, got: " + e.getFlyweightMessage(), e.isTableDoesNotExist());
            }
        }
    }

    private static void assertLiveViewTableWriterApiRejected(TableToken lvToken, String expectedViewName) {
        final String expectedMessage = "cannot modify live view [view=" + expectedViewName + ']';
        for (int i = 0; i < 2; i++) {
            try (TableWriterAPI ignored = i == 0
                    ? engine.getTableWriterAPI(lvToken, "test")
                    : engine.getTableWriterAPI(expectedViewName, "test")) {
                Assert.fail("expected live view write rejection for " + expectedViewName + " (case " + i + ')');
            } catch (CairoException e) {
                assertNonCriticalRejection(e, expectedMessage);
            }
        }
    }

    private static void assertViewWriteRejected(TableToken viewToken, String expectedViewName) {
        final String expectedMessage = "cannot modify view [view=" + expectedViewName + ']';
        final AlterOperation viewCmd = new AlterOperationBuilder()
                .ofDropColumn(0, viewToken, viewToken.getTableId())
                .build();
        final AtomicInteger sinkCalls = new AtomicInteger();
        for (int i = 0; i < 7; i++) {
            try (TableWriterAPI ignored = switch (i) {
                case 0 -> engine.getWalWriter(viewToken);
                case 1 -> engine.getWalWriterUnsafe(viewToken);
                case 2 -> engine.getTableWriterAPI(viewToken, "test");
                case 3 -> engine.getTableWriterAPI(expectedViewName, "test");
                case 4 -> engine.getWriter(viewToken, "test");
                case 5 -> engine.getWriterOrPublishCommand(viewToken, viewCmd);
                default -> engine.getWriterOrPublishCommand(viewToken, viewCmd, id -> sinkCalls.incrementAndGet());
            }) {
                Assert.fail("expected view write rejection for " + expectedViewName + " (case " + i + ')');
            } catch (CairoException e) {
                assertNonCriticalRejection(e, expectedMessage);
            }
        }
        Assert.assertEquals(0, sinkCalls.get());
    }

    private static void assertViewWriteRejectedOnPublishCommand(
            TableToken viewToken,
            String expectedViewName,
            AlterOperation viewCmd
    ) {
        final String expectedMessage = "cannot modify view [view=" + expectedViewName + ']';
        final AtomicInteger sinkCalls = new AtomicInteger();
        for (int i = 0; i < 2; i++) {
            try (TableWriter ignored = i == 0
                    ? engine.getWriterOrPublishCommand(viewToken, viewCmd)
                    : engine.getWriterOrPublishCommand(viewToken, viewCmd, id -> sinkCalls.incrementAndGet())) {
                Assert.fail("expected view write rejection for " + expectedViewName + " (publish case " + i + ')');
            } catch (CairoException e) {
                assertNonCriticalRejection(e, expectedMessage);
            }
        }
        Assert.assertEquals(0, sinkCalls.get());
    }

    // The out-of-order flag that the WAL event of the segment's only transaction carries.
    private static void assertWalEventOutOfOrder(TableToken token, String walName, int segmentId, long segmentRows, boolean isOutOfOrderExpected) {
        try (WalReader reader = engine.getWalReader(AllowAllSecurityContext.INSTANCE, token, walName, segmentId, segmentRows)) {
            final WalEventCursor eventCursor = reader.getWalEventCursor();
            assertTrue(eventCursor.hasNext());
            assertEquals(WalTxnType.DATA, eventCursor.getType());
            final WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
            assertEquals(0, dataInfo.getStartRowID());
            assertEquals(segmentRows, dataInfo.getEndRowID());
            assertEquals(isOutOfOrderExpected, dataInfo.isOutOfOrder());
            assertFalse(eventCursor.hasNext());
        }
    }

    private static void assertWriterDoorsThrowOutOfDate(TableToken token, AlterOperation cmd) {
        final AtomicInteger sinkCalls = new AtomicInteger();
        for (int i = 0; i < 4; i++) {
            try (TableWriterAPI ignored = switch (i) {
                case 0 -> engine.getTableWriterAPI(token, "test");
                case 1 -> engine.getWriter(token, "test");
                case 2 -> engine.getWriterOrPublishCommand(token, cmd);
                default -> engine.getWriterOrPublishCommand(token, cmd, id -> sinkCalls.incrementAndGet());
            }) {
                Assert.fail("expected TableReferenceOutOfDateException (case " + i + ')');
            } catch (TableReferenceOutOfDateException expected) {
                // expected
            }
        }
        Assert.assertEquals(0, sinkCalls.get());
    }

    private static void assertWriterDoorsThrowTableDoesNotExist(TableToken token, String name, AlterOperation cmd) {
        final AtomicInteger sinkCalls = new AtomicInteger();
        for (int i = 0; i < 5; i++) {
            try (TableWriterAPI ignored = switch (i) {
                case 0 -> engine.getTableWriterAPI(token, "test");
                case 1 -> engine.getTableWriterAPI(name, "test");
                case 2 -> engine.getWriter(token, "test");
                case 3 -> engine.getWriterOrPublishCommand(token, cmd);
                default -> engine.getWriterOrPublishCommand(token, cmd, id -> sinkCalls.incrementAndGet());
            }) {
                Assert.fail("expected tableDoesNotExist (case " + i + ')');
            } catch (CairoException e) {
                Assert.assertTrue("expected tableDoesNotExist, got: " + e.getFlyweightMessage(), e.isTableDoesNotExist());
            }
        }
        Assert.assertEquals(0, sinkCalls.get());
    }

    @SuppressWarnings("SameParameterValue")
    private static void checkWalEvents(TableToken tableToken, long refreshTxn, boolean newFormat) {
        try (Path path = new Path();
             WalEventReader walEventReader = new WalEventReader(configuration);
             TransactionLogCursor transactionLogCursor = engine.getTableSequencerAPI().getCursor(tableToken, 0)) {
            path.of(configuration.getDbRoot()).concat(tableToken.getDirName());
            int pathLen = path.size();
            while (transactionLogCursor.hasNext()) {
                final int walId = transactionLogCursor.getWalId();
                final int segmentId = transactionLogCursor.getSegmentId();
                final int segmentTxn = transactionLogCursor.getSegmentTxn();
                path.trimTo(pathLen).concat(WAL_NAME_BASE).put(walId).slash().put(segmentId);
                WalEventCursor walEventCursor = walEventReader.of(path, segmentTxn);
                if (walEventCursor.getType() == WalTxnType.MAT_VIEW_INVALIDATE) {
                    if (newFormat) {
                        WalEventCursor.MatViewInvalidationInfo info = walEventCursor.getMatViewInvalidationInfo();
                        assertTrue(info.isInvalid());
                        assertEquals("test_invalidate", info.getInvalidationReason().toString());
                    } else {
                        Assert.fail("Invalidation event should not be present in old format");
                    }
                }
                if (WalTxnType.isDataType(walEventCursor.getType())) {
                    WalEventCursor.DataInfo info = walEventCursor.getDataInfo();
                    assertEquals(segmentTxn, info.getStartRowID());
                    assertEquals(segmentTxn + 1, info.getEndRowID());
                }
                if (walEventCursor.getType() == WalTxnType.MAT_VIEW_DATA) {
                    if (newFormat) {
                        WalEventCursor.MatViewDataInfo info = walEventCursor.getMatViewDataInfo();
                        assertEquals(segmentTxn, info.getStartRowID());
                        assertEquals(segmentTxn + 1, info.getEndRowID());
                        assertEquals(refreshTxn + segmentTxn, info.getLastRefreshBaseTableTxn());
                        assertEquals(segmentTxn, info.getLastRefreshTimestampUs());
                    } else {
                        Assert.fail("MVData event should not be present in old format");
                    }
                }
            }
        }
    }

    private static Path constructPath(Path path, TableToken tableName, CharSequence walName, long segment, CharSequence fileName) {
        return segment < 0
                ? path.concat(tableName).slash().concat(walName).slash().concat(fileName)
                : path.concat(tableName).slash().concat(walName).slash().put(segment).slash().concat(fileName);
    }

    private static TableModel defaultModel(String tableName) {
        return new TableModel(configuration, tableName, PartitionBy.HOUR)
                .col("a", ColumnType.BYTE)
                .col("b", ColumnType.STRING)
                .timestamp("ts")
                .wal();
    }

    // drainWalQueue() that fails instead of spinning for ever when the apply job keeps reporting work.
    private static void drainWalQueueBounded(String label) {
        try (ApplyWal2TableJob walApplyJob = createWalApplyJob()) {
            final CheckWalTransactionsJob checkWalTransactionsJob = new CheckWalTransactionsJob(engine);
            do {
                int runs = 0;
                while (walApplyJob.run()) {
                    Assert.assertTrue(label + ": the WAL apply job keeps reporting work", ++runs < 100);
                }
            } while (checkWalTransactionsJob.run());
        }
    }

    private static Path initialMetadataPath(Path path, TableToken tableToken) {
        return path.of(configuration.getDbRoot()).concat(tableToken).concat(WalUtils.SEQ_DIR).concat(WalUtils.INITIAL_META_FILE_NAME);
    }

    // Opens txn_seq/_meta.0, the sequencer's initial metadata that a replica rebuilds the table's _meta from.
    private static TableReaderMetadata openInitialMetadata(TableToken tableToken) {
        final TableReaderMetadata metadata = new TableReaderMetadata(configuration);
        try (Path path = new Path()) {
            metadata.loadMetadata(initialMetadataPath(path, tableToken).$());
            return metadata;
        } catch (Throwable th) {
            Misc.free(metadata);
            throw th;
        }
    }

    // Builds a table from txn_seq/_meta.0 the way a replica does when it first registers the table: it reloads
    // the initial metadata and creates the table files from it. Opens the metadata of the result.
    private static TableReaderMetadata openReplicaBootstrapMetadata(TableToken tableToken) {
        final FilesFacade ff = configuration.getFilesFacade();
        final String replicaDirName = "replica_bootstrap";
        try (
                Path path = new Path();
                MemoryCMARW metaMem = Vm.getCMARWInstance();
                TableWriterMetadata initialMetadata = new TableWriterMetadata(tableToken)
        ) {
            metaMem.smallFile(ff, initialMetadataPath(path, tableToken).$(), MemoryTag.MMAP_DEFAULT);
            initialMetadata.reload(path, metaMem);
            path.of(configuration.getDbRoot()).concat(replicaDirName);
            final int tableDirLen = path.size();
            Assert.assertEquals(0, ff.mkdirs(path.slash(), configuration.getMkDirMode()));
            TableUtils.createTableOrViewOrMatViewFiles(
                    ff,
                    metaMem,
                    null,
                    null,
                    path.trimTo(tableDirLen),
                    tableDirLen,
                    replicaDirName,
                    initialMetadata,
                    ColumnType.VERSION,
                    tableToken.getTableId(),
                    configuration.getCommitMode()
            );
        }
        final TableReaderMetadata metadata = new TableReaderMetadata(configuration);
        try (Path path = new Path()) {
            metadata.loadMetadata(path.of(configuration.getDbRoot()).concat(replicaDirName).concat(TableUtils.META_FILE_NAME).$());
            return metadata;
        } catch (Throwable th) {
            Misc.free(metadata);
            throw th;
        }
    }

    private static int rowsCrossingAppendPages(long requestedPageSize) {
        // PropServerConfiguration wraps CAIRO_WAL_WRITER_DATA_APPEND_PAGE_SIZE
        // in Files.ceilPageSize(), and Files.PAGE_SIZE is the OS allocation
        // granularity: 4 KB on Linux x64, 16 KB on macOS arm64, but 64 KB on
        // Windows (GetSystemInfo().dwAllocationGranularity). A hard-coded row
        // count is therefore a silent no-op on Windows -- the append pointer
        // never leaves page 0, rollback takes jumpTo()'s in-page fast path,
        // and the injected ff.mmap() failure never fires. The WAL designated
        // timestamp occupies a 128-bit (timestamp, rowId) pair per row, so
        // size the count off the effective page size: two full pages plus a
        // margin, which also lands the append pointer mid-page instead of
        // exactly on a page boundary.
        final long timestampEntryBytes = 2L * Long.BYTES;
        return (int) ((Files.ceilPageSize(requestedPageSize) / timestampEntryBytes) * 2 + 100);
    }

    // Deletes a part of the table's transaction log, as the WAL purge job does with the parts below the one of the
    // applied seqTxn.
    private static void removeTxnLogPart(Path path, int tableLen, int part) {
        path.trimTo(tableLen).concat(SEQ_DIR).concat(TXNLOG_PARTS_DIR).slash().put(part);
        assertTrue(configuration.getFilesFacade().removeQuiet(path.$()));
        path.trimTo(tableLen);
    }

    private static String showCreateTable(String tableName) throws SqlException {
        printSql("SHOW CREATE TABLE " + tableName);
        return sink.toString();
    }

    // The load passes the unapplied transactions without view state to the newest view state event below them. When it
    // reaches the applied transactions without one, it takes the state from the newest applied transaction: its view
    // state event, or _mv.s, which holds the state of the applied transactions, when it has none; without _mv.s it goes
    // on below them. The transactions are 1, 3 and 4 without view state and 2 the refresh commit of base txn 42, and
    // _mv.s holds base txn 7, as after an apply of the refresh commit that failed to write it.
    private static void testReadMatViewStateDefersUnappliedTxnsWithoutState(int chunkSize) {
        int chunkSizeOld = node1.getConfiguration().getDefaultSeqPartTxnCount();
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, chunkSize);
        final String tableName = "testReadMatViewStateDefers" + (chunkSize > 0 ? "_v2" : "_v1");
        TableModel model = new TableModel(configuration, tableName, PartitionBy.YEAR)
                .col("a", ColumnType.BYTE)
                .col("b", ColumnType.SYMBOL)
                .timestamp("ts")
                .wal();
        final TableToken tableToken = createTable(model);

        final FilesFacade ff = configuration.getFilesFacade();
        try (
                Path path = new Path();
                MemoryCMR txnMem = Vm.getCMRInstance();
                BlockFileReader reader = new BlockFileReader(configuration);
                WalEventReader walEventReader = new WalEventReader(configuration);
                BlockFileWriter stateWriter = new BlockFileWriter(ff, configuration.getCommitMode())
        ) {
            final MatViewStateReader matViewStateReader = new MatViewStateReader();
            path.of(configuration.getDbRoot()).concat(tableToken.getDirName());
            final int tableLen = path.size();
            stateWriter.of(path.concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$());
            MatViewState.append(
                    Numbers.LONG_NULL,
                    7,
                    false,
                    null,
                    Numbers.LONG_NULL,
                    null,
                    -1,
                    Long.MIN_VALUE,
                    Numbers.LONG_NULL,
                    0,
                    stateWriter
            );

            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                final TableWriter.Row row = walWriter.newRow(0);
                row.putByte(0, (byte) 1);
                row.append();
                walWriter.commit();
            }
            // a transaction without view state alone: the state file, at the first transaction
            assertTrue(WalUtils.readMatViewState(path.trimTo(tableLen), tableToken, configuration, txnMem, walEventReader, reader, matViewStateReader, 0));
            assertEquals(7, matViewStateReader.getLastRefreshBaseTxn());
            assertTrue(WalUtils.readMatViewState(path.trimTo(tableLen), tableToken, configuration, txnMem, walEventReader, reader, matViewStateReader, -1));
            assertEquals(7, matViewStateReader.getLastRefreshBaseTxn());

            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                for (int i = 2; i < 5; i++) {
                    final TableWriter.Row row = walWriter.newRow(0);
                    row.putByte(0, (byte) i);
                    row.append();
                    if (i == 2) {
                        walWriter.commitMatView(42, 42, 42, 0, 1);
                    } else {
                        walWriter.commit();
                    }
                }
            }
            // every transaction unapplied: the refresh commit below the two without view state
            assertTrue(WalUtils.readMatViewState(path.trimTo(tableLen), tableToken, configuration, txnMem, walEventReader, reader, matViewStateReader, 0));
            assertEquals(42, matViewStateReader.getLastRefreshBaseTxn());
            // the refresh commit applied, the two above it not: the refresh commit, the newest applied transaction
            assertTrue(WalUtils.readMatViewState(path.trimTo(tableLen), tableToken, configuration, txnMem, walEventReader, reader, matViewStateReader, 2));
            assertEquals(42, matViewStateReader.getLastRefreshBaseTxn());
            // every transaction applied: the state file, at the newest applied transaction, which carries no view state
            assertTrue(WalUtils.readMatViewState(path.trimTo(tableLen), tableToken, configuration, txnMem, walEventReader, reader, matViewStateReader, 4));
            assertEquals(7, matViewStateReader.getLastRefreshBaseTxn());
            // the applied seqTxn unknown: every transaction counts as unapplied
            assertTrue(WalUtils.readMatViewState(path.trimTo(tableLen), tableToken, configuration, txnMem, walEventReader, reader, matViewStateReader, -1));
            assertEquals(42, matViewStateReader.getLastRefreshBaseTxn());

            path.trimTo(tableLen).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME);
            assertTrue(ff.removeQuiet(path.$()));
            // without the state file, the load goes on below the applied transactions
            assertTrue(WalUtils.readMatViewState(path.trimTo(tableLen), tableToken, configuration, txnMem, walEventReader, reader, matViewStateReader, 2));
            assertEquals(42, matViewStateReader.getLastRefreshBaseTxn());
            // and past applied transactions without view state, to the newest view state event
            assertTrue(WalUtils.readMatViewState(path.trimTo(tableLen), tableToken, configuration, txnMem, walEventReader, reader, matViewStateReader, 4));
            assertEquals(42, matViewStateReader.getLastRefreshBaseTxn());
        } finally {
            node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, chunkSizeOld);
        }
    }

    // A structural transaction carries no WAL event, so the load passes it and takes the state from the newest
    // transaction with one: the event of the refresh commit of base txn 42, whether the column change above it is
    // applied or not. _mv.s holds base txn 7, as after an apply of the refresh commit that failed to write it. The
    // transactions are 1 without view state, 2 the refresh commit and 3 a column added.
    private static void testReadMatViewStateTakesAppliedEventBelowStructuralTxns(int chunkSize) {
        int chunkSizeOld = node1.getConfiguration().getDefaultSeqPartTxnCount();
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, chunkSize);
        final String tableName = "testReadMatViewStateStructural" + (chunkSize > 0 ? "_v2" : "_v1");
        TableModel model = new TableModel(configuration, tableName, PartitionBy.YEAR)
                .col("a", ColumnType.BYTE)
                .col("b", ColumnType.SYMBOL)
                .timestamp("ts")
                .wal();
        final TableToken tableToken = createTable(model);

        try (
                Path path = new Path();
                MemoryCMR txnMem = Vm.getCMRInstance();
                BlockFileReader reader = new BlockFileReader(configuration);
                WalEventReader walEventReader = new WalEventReader(configuration);
                BlockFileWriter stateWriter = new BlockFileWriter(configuration.getFilesFacade(), configuration.getCommitMode())
        ) {
            final MatViewStateReader matViewStateReader = new MatViewStateReader();
            path.of(configuration.getDbRoot()).concat(tableToken.getDirName());
            final int tableLen = path.size();
            stateWriter.of(path.concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$());
            MatViewState.append(
                    Numbers.LONG_NULL,
                    7,
                    false,
                    null,
                    Numbers.LONG_NULL,
                    null,
                    -1,
                    Long.MIN_VALUE,
                    Numbers.LONG_NULL,
                    0,
                    stateWriter
            );

            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                TableWriter.Row row = walWriter.newRow(0);
                row.putByte(0, (byte) 1);
                row.append();
                walWriter.commit();
                row = walWriter.newRow(0);
                row.putByte(0, (byte) 2);
                row.append();
                walWriter.commitMatView(42, 42, 42, 0, 1);
                addColumn(walWriter, "c", ColumnType.INT);
            }
            try (TransactionLogCursor cursor = engine.getTableSequencerAPI().getCursor(tableToken, 2)) {
                assertTrue(cursor.hasNext());
                assertEquals(3, cursor.getTxn());
                assertEquals(TableTransactionLogFile.STRUCTURAL_CHANGE_WAL_ID, cursor.getWalId());
                assertFalse(cursor.hasNext());
            }

            // the refresh commit applied, the column added above it not
            assertTrue(WalUtils.readMatViewState(path.trimTo(tableLen), tableToken, configuration, txnMem, walEventReader, reader, matViewStateReader, 2));
            assertEquals(42, matViewStateReader.getLastRefreshBaseTxn());
            // every transaction applied: the refresh commit below the applied column change
            assertTrue(WalUtils.readMatViewState(path.trimTo(tableLen), tableToken, configuration, txnMem, walEventReader, reader, matViewStateReader, 3));
            assertEquals(42, matViewStateReader.getLastRefreshBaseTxn());
            // the applied seqTxn unknown: the column change counts as unapplied, and the refresh commit below it gives
            // the state
            assertTrue(WalUtils.readMatViewState(path.trimTo(tableLen), tableToken, configuration, txnMem, walEventReader, reader, matViewStateReader, -1));
            assertEquals(42, matViewStateReader.getLastRefreshBaseTxn());

            path.trimTo(tableLen).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME);
            assertTrue(configuration.getFilesFacade().removeQuiet(path.$()));
            // without the state file, the load goes on below the applied column change, to the refresh commit
            assertTrue(WalUtils.readMatViewState(path.trimTo(tableLen), tableToken, configuration, txnMem, walEventReader, reader, matViewStateReader, 3));
            assertEquals(42, matViewStateReader.getLastRefreshBaseTxn());
        } finally {
            node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, chunkSizeOld);
        }
    }

    private static void testReadMatViewState(int chunkSize) {
        int chunkSizeOld = node1.getConfiguration().getDefaultSeqPartTxnCount();
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, chunkSize);
        assertEquals(node1.getConfiguration().getDefaultSeqPartTxnCount(), chunkSize);
        final String tableName = "testReadMatViewState" + (chunkSize > 0 ? "_v2" : "_v1");
        TableToken tableToken;
        TableModel model = new TableModel(configuration, tableName, PartitionBy.YEAR)
                .col("a", ColumnType.BYTE)
                .col("b", ColumnType.SYMBOL)
                .timestamp("ts")
                .wal();
        tableToken = createTable(model);

        FilesFacade ff = configuration.getFilesFacade();
        try (
                Path path = new Path();
                MemoryCMR txnMem = Vm.getCMRInstance();
                BlockFileReader reader = new BlockFileReader(configuration);
                WalEventReader walEventReader = new WalEventReader(configuration)
        ) {
            MatViewStateReader matViewStateReader = new MatViewStateReader();
            path.of(configuration.getDbRoot()).concat(tableToken.getDirName());
            int tableLen = path.size();
            boolean success = WalUtils.readMatViewState(path.trimTo(tableLen), tableToken, configuration, txnMem, walEventReader, reader, matViewStateReader);
            assertFalse(success); // no transactions

            long maxTxn = 3;
            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                for (int i = 0; i < maxTxn; i++) {
                    TableWriter.Row row = walWriter.newRow(0);
                    row.putByte(0, (byte) i);
                    row.putSym(1, "sym" + i);
                    row.append();
                    walWriter.commit();
                }
            }

            success = WalUtils.readMatViewState(path.trimTo(tableLen), tableToken, configuration, txnMem, walEventReader, reader, matViewStateReader);
            assertFalse(success); // incomplete refresh, no commitMatView

            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                for (int i = 0; i < maxTxn; i++) {
                    TableWriter.Row row = walWriter.newRow(0);
                    row.putByte(0, (byte) i);
                    row.putSym(1, "sym" + i);
                    row.append();
                    if (i == 1) {
                        walWriter.commitMatView(42, 42, 42, 0, 1);
                    } else {
                        walWriter.commit();
                    }
                }
            }

            success = WalUtils.readMatViewState(path.trimTo(tableLen), tableToken, configuration, txnMem, walEventReader, reader, matViewStateReader);
            assertTrue(success);
            assertEquals(42, matViewStateReader.getLastRefreshBaseTxn()); // refresh commit

            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                walWriter.resetMatViewState(45, 45, true, "test_invalidate", 45, null, -1);
            }

            success = WalUtils.readMatViewState(path.trimTo(tableLen), tableToken, configuration, txnMem, walEventReader, reader, matViewStateReader);
            assertTrue(success);
            assertTrue(matViewStateReader.isInvalid());
            assertEquals(45, matViewStateReader.getLastRefreshBaseTxn()); // invalidate commit

            final LongList intervals = new LongList();
            intervals.add(1L, 2L);
            intervals.add(3L, 4L);
            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                // reset invalidation
                walWriter.resetMatViewState(43, 43, false, "test_invalidate", 43, intervals, 48);
            }

            drainWalQueue();
            engine.clear(); // release WAL writers
            path.trimTo(tableLen).concat(WAL_NAME_BASE).put(1).slash().put(0).concat(EVENT_FILE_NAME);
            ff.remove(path.$());
            Assert.assertFalse(ff.exists(path.$()));
            success = WalUtils.readMatViewState(path.trimTo(tableLen), tableToken, configuration, txnMem, walEventReader, reader, matViewStateReader);
            assertTrue(success);
            assertEquals(43, matViewStateReader.getLastRefreshBaseTxn()); // no _event file, state file
            TestUtils.assertEquals(intervals, matViewStateReader.getRefreshIntervals());
            assertEquals(48, matViewStateReader.getRefreshIntervalsBaseTxn());

            path.trimTo(tableLen).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME);
            ff.remove(path.$());
            Assert.assertFalse(ff.exists(path.$()));
            success = WalUtils.readMatViewState(path.trimTo(tableLen), tableToken, configuration, txnMem, walEventReader, reader, matViewStateReader);
            assertFalse(success); // no _event file, no state file
        } finally {
            node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, chunkSizeOld);
        }
    }

    private void assertBitmapIndexMaxValue(String tableName, long expectedMaxRow) {
        try (
                Path path = new Path().of(configuration.getDbRoot())
                        .concat(engine.verifyTableName(tableName))
                        .concat("2022-01-01");
                MemoryCMR keyMem = Vm.getCMRInstance()
        ) {
            final FilesFacade ff = configuration.getFilesFacade();
            final LPSZ keyPath = path.concat("sym").put(".k").$();
            keyMem.of(
                    ff,
                    keyPath,
                    ff.getMapPageSize(),
                    ff.length(keyPath),
                    MemoryTag.MMAP_DEFAULT,
                    CairoConfiguration.O_NONE,
                    -1
            );
            assertEquals(
                    "bitmap index max row must be inclusive",
                    expectedMaxRow,
                    keyMem.getLong(BITMAP_INDEX_MAX_VALUE_OFFSET)
            );
        }
    }

    private void assertColumnMetadata(TableModel expected, WalReader reader) {
        final int columnCount = expected.getColumnCount();
        assertEquals(columnCount, reader.getRealColumnCount());
        int skip = 0;
        for (int i = 0; i < reader.getColumnCount(); i++) {
            if (reader.getColumnType(i) < 0) {
                skip++;
                continue;
            }
            assertEquals(expected.getColumnName(i - skip), reader.getColumnName(i));
            assertEquals(expected.getColumnType(i - skip), reader.getColumnType(i));
        }
    }

    @SuppressWarnings("SameParameterValue")
    private void assertEmptySymbolDiff(WalEventCursor.DataInfo dataInfo, int columnIndex) {
        SymbolMapDiff symbolMapDiff = dataInfo.nextSymbolMapDiff();
        assertEquals(columnIndex, symbolMapDiff.getColumnIndex());
        assertEquals(0, symbolMapDiff.getRecordCount());
        assertNotNull(symbolMapDiff);
        assertNull(symbolMapDiff.nextEntry());
    }

    // Asserts that the EXPLAIN plan for `sql` chooses an index scan on `column`. The "Index forward scan
    // on: <col>" text is the stable contract across both BITMAP and POSTING index types and over both
    // native and parquet partitions; the exact plan also embeds the integer symbol key, which is brittle.
    private void assertIndexScan(String sql, String column) throws Exception {
        assertQuery(sql).noLeakCheck().assertsPlanContaining("Index forward scan on: " + column);
    }

    private void assertIsDropped(TableTransactionLogFile log, Path path, String dir) {
        log.addEntry(0, 1, 1, 1, 100, 0, 0, 0);
        assertFalse("should not be dropped after normal entry", log.isDropped());

        log.addEntry(0, DROP_TABLE_WAL_ID, 0, 0, 200, 0, 0, 0);
        assertTrue("should be dropped after drop entry", log.isDropped());

        try (TransactionLogCursor cursor = log.getCursor(0, path.of(root).concat(dir))) {
            assertTrue(cursor.hasNext());
            assertEquals(1, cursor.getWalId());

            assertTrue(cursor.hasNext());
            assertEquals(DROP_TABLE_WAL_ID, cursor.getWalId());
        }
    }

    // Applied up to the sequencer, not suspended, the rows and the table's min and max as expected (null min and
    // max: no rows), and no partition without rows.
    private void assertRebasedTableState(String name, String label, long txn, String min, String max, int rowCount) throws Exception {
        Assert.assertFalse(label, engine.getTableSequencerAPI().isSuspended(engine.verifyTableName(name)));
        assertQuery("select writerTxn, sequencerTxn from wal_tables() where name = '" + name + "'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("writerTxn\tsequencerTxn\n" + txn + '\t' + txn + '\n');
        final String minText = min != null ? min : "";
        final String maxText = max != null ? max : "";
        if (min != null) {
            assertQuery("select table_min_timestamp, table_max_timestamp from tables() where table_name = '" + name + "'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("table_min_timestamp\ttable_max_timestamp\n" + min + '\t' + max + '\n');
        } else {
            // No rows: the values of a table that never had any.
            try (TableReader reader = engine.getReader(engine.verifyTableName(name))) {
                Assert.assertEquals(label, Long.MAX_VALUE, reader.getMinTimestamp());
                Assert.assertEquals(label, Long.MIN_VALUE, reader.getMaxTimestamp());
            }
        }
        assertQuery("select min(ts), max(ts), count() from " + name)
                .noLeakCheck()
                .expectSize()
                .noRandomAccess()
                .returns("min\tmax\tcount\n" + minText + '\t' + maxText + '\t' + rowCount + '\n');
        assertQuery("select count() from table_partitions('" + name + "') where numRows = 0")
                .noLeakCheck()
                .expectSize()
                .noRandomAccess()
                .returns("count\n0\n");
    }

    private void assertWalFileExist(Path path, TableToken tableName, String walName, int segment, String fileName) {
        final int pathLen = path.size();
        try {
            path = constructPath(path, tableName, walName, segment, fileName);
            if (!Files.exists(path.$())) {
                throw new AssertionError("Path " + path + " does not exist!");
            }
        } finally {
            path.trimTo(pathLen);
        }
    }

    @SuppressWarnings("SameParameterValue")
    private void assertWalFileExist(Path path, TableToken tableName, String walName, String fileName) {
        assertWalFileExist(path, tableName, walName, -1, fileName);
    }

    @SuppressWarnings("SameParameterValue")
    private TableToken createPopulateTable(String tableName, long refreshTxn, boolean newFormat) {
        TableModel model = new TableModel(configuration, tableName, PartitionBy.YEAR)
                .col("a", ColumnType.BYTE)
                .col("b", ColumnType.SYMBOL)
                .timestamp("ts")
                .wal();

        TableToken tableToken = createTable(model);
        try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
            for (int i = 0; i < 10; i++) {
                TableWriter.Row row = walWriter.newRow(i);
                row.putByte(0, (byte) i);
                row.putSym(1, "sym" + i);
                row.append();

                if (i % 2 == 0) {
                    walWriter.commit();
                } else {
                    if (newFormat) {
                        walWriter.commitMatView(refreshTxn + i, i, i, i, i + 1);
                    } else {
                        walWriter.commit();
                    }
                }
            }
            if (newFormat) {
                walWriter.resetMatViewState(1, 1, true, "test_invalidate", 1, null, -1);
            }
        }
        return tableToken;
    }

    private void createSuspendableTable(String table) throws Exception {
        execute("create table " + table + " (ts timestamp, sym symbol index, sym2 symbol nocache, x int) timestamp(ts) partition by day wal");
        execute("insert into " + table + " values" +
                " ('2024-01-01T00:00:00.000000Z', 'A', 'a', 1)," +
                " ('2024-01-02T00:00:00.000000Z', 'B', 'b', 2)," +
                " ('2024-01-03T00:00:00.000000Z', 'C', 'c', 3)");
        drainWalQueue();
    }

    private void generateRow(WalWriter writer, Rnd threadRnd, long timestamp) {
        var row = writer.newRow(timestamp);
        var meta = writer.getMetadata();
        for (int c = 0, n = meta.getColumnCount(); c < n; c++) {
            int type = meta.getColumnType(c);
            if (type > 0) {
                if (threadRnd.nextInt(10) > 0) {
                    switch (type) {
                        case ColumnType.SYMBOL:
                            row.putSym(c, threadRnd.nextChars(2));
                            break;
                        case ColumnType.DOUBLE:
                            if (threadRnd.nextInt(50) != 0) {
                                row.putDouble(c, threadRnd.nextDouble());
                            }
                            break;
                        case ColumnType.STRING:
                            row.putStr(c, threadRnd.nextChars(6));
                            break;
                        case ColumnType.LONG:
                            row.putLong(c, threadRnd.nextLong());
                            break;
                    }
                }
            }
        }
        row.append();
    }

    private void testApply1RowCommitManyWriters(long tsStep, int totalRows, int walWriterCount) throws Exception {
        // The volume arms run under nosync; see the overload's javadoc.
        testApply1RowCommitManyWriters(tsStep, totalRows, walWriterCount, "nosync");
    }

    /**
     * Applies {@code totalRows} single-row commits across {@code walWriterCount} writers.
     * <p>
     * The caller passes the commit mode instead of inheriting the suite default: each commit under a
     * syncing mode costs a device barrier, so a million commits under adaptive or sync exceed the
     * 20-minute test timeout. The behaviour under test, 1-row commit application, does not depend on the
     * mode; {@link #apply1RowCommitsAdaptive()} covers the adaptive path at a row count that fits.
     */
    private void testApply1RowCommitManyWriters(long tsStep, int totalRows, int walWriterCount, String commitMode) throws Exception {
        testApplyRowCommits(tsStep, totalRows, walWriterCount, commitMode, 1);
    }

    /**
     * As above, but committing every {@code rowsPerCommit} rows; {@link #adaptiveBatchSizeSweep()} varies it.
     */
    private void testApplyRowCommits(long tsStep, int totalRows, int walWriterCount, String commitMode, int rowsPerCommit) throws Exception {
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, commitMode);
        setProperty(PropertyKey.CAIRO_MAX_UNCOMMITTED_ROWS, 500_000);
        assertMemoryLeak(() -> {
            // setProperty takes effect only while the per-test configuration is being built, so a second
            // call of this helper in one test method silently keeps the first call's mode. The assertion
            // enforces one commit mode per test method.
            final int expectedMode = CommitMode.fromString(commitMode);
            Assert.assertEquals(
                    "requested commit mode '" + commitMode + "' did not reach the engine (got "
                            + configuration.getCommitMode() + "). setProperty is honoured only while the"
                            + " per-test configuration is being built -- use ONE mode per @Test method.",
                    expectedMode,
                    configuration.getCommitMode()
            );
            // Dropped first because adaptiveBatchSizeSweep calls this helper once per batch size.
            execute("drop table if exists sm");
            execute("create table sm (id int, ts timestamp, y long, s string, v varchar, m symbol) timestamp(ts) partition by DAY WAL");
            TableToken tableToken = engine.verifyTableName("sm");

            long ts = MicrosTimestampDriver.floor("2022-02-24");
            int symbolCount = 75;

            Utf8StringSink sink = new Utf8StringSink();
            StringSink stringSink = new StringSink();

            Rnd rnd = TestUtils.generateRandom(LOG);

            ObjList<WalWriter> writerObjList = new ObjList<>();
            for (int c = 0; c < walWriterCount; c++) {
                writerObjList.add(engine.getWalWriter(tableToken));
            }

            try {
                for (int i = 0; i < totalRows; i++) {
                    var writer = writerObjList.getQuick(rnd.nextInt(walWriterCount));

                    TableWriter.Row row = writer.newRow(ts);
                    row.putInt(0, i);
                    row.putLong(2, i + 1);
                    stringSink.clear();
                    stringSink.put(i);
                    row.putStr(3, stringSink);
                    sink.clear();
                    sink.put(i);
                    row.putVarchar(4, sink);
                    stringSink.clear();
                    stringSink.put(i % symbolCount);
                    row.putSym(5, stringSink);
                    row.append();
                    if (rowsPerCommit <= 1 || (i + 1) % rowsPerCommit == 0) {
                        writer.commit();
                    }

                    ts += tsStep;
                }
            } finally {
                Misc.freeObjListIfCloseable(writerObjList);
            }

            WorkerPool sharedWorkerPool = null;
            try {
                sharedWorkerPool = new TestWorkerPool(4, node1.getMetrics());
                WorkerPoolUtils.setupWriterJobs(sharedWorkerPool, engine);
                sharedWorkerPool.start(LOG);

                long start = Os.currentTimeMicros();
                drainWalQueue();
                long end = Os.currentTimeMicros();

                LOG.info().$("Time to drain WAL queue: ").$((end - start) / 1_000_000.0).$("s").$();

            } finally {
                if (sharedWorkerPool != null) {
                    sharedWorkerPool.halt();
                }
            }

            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
            assertQuery("select count(*), min(ts), max(ts) from sm")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("count\tmin\tmax\n" +
                            totalRows + "\t2022-02-24T00:00:00.000000Z\t" + Micros.toUSecString(ts - tsStep) + "\n");
            assertSqlCursors("sm", "select * from sm order by id");
            assertQuery("select * from sm WHERE id <> cast(s as int)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("id\tts\ty\ts\tv\tm\n");
            assertQuery("select * from sm WHERE id <> cast(v as int)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("id\tts\ty\ts\tv\tm\n");
            assertQuery("select * from sm WHERE id % " + symbolCount + " <> cast(m as int)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("id\tts\ty\ts\tv\tm\n");

            Assert.assertTrue(engine.getTableSequencerAPI().getTxnTracker(tableToken).getMemPressureControl().getMaxBlockRowCount() > 1000);

        });
    }

    private void testDesignatedTimestampIncludesSegmentRowNumber(int[] timestampOffsets, boolean expectedOutOfOrder) throws Exception {
        assertMemoryLeak(() -> {
            final String tableName = "testTable";
            TableToken tableToken = createTable();

            final String walName;
            final long ts = Os.currentTimeMicros();
            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                walName = walWriter.getWalName();
                TableWriter.Row row = walWriter.newRow(ts);
                row.putByte(0, (byte) 1);
                row.append();
                row = walWriter.newRow(ts + timestampOffsets[0]);
                row.putByte(0, (byte) 17);
                row.append();
                row = walWriter.newRow(ts + timestampOffsets[1]);
                row.append();
                walWriter.commit();
            }

            try (WalReader reader = engine.getWalReader(sqlExecutionContext.getSecurityContext(), tableToken, walName, 0, 3)) {
                assertEquals(3, reader.getColumnCount());
                assertEquals(walName, reader.getWalName());
                assertEquals(tableName, reader.getTableName());
                assertEquals(3, reader.size());

                final RecordCursor cursor = reader.getDataCursor();
                final Record record = cursor.getRecord();
                assertTrue(cursor.hasNext());
                assertEquals(1, record.getByte(0));
                assertNull(record.getStrA(1));
                assertEquals(ts, record.getTimestamp(2));
                assertEquals(0, record.getRowId());
                assertEquals(0, ((WalDataRecord) record).getDesignatedTimestampRowId(2));
                assertTrue(cursor.hasNext());
                assertEquals(17, record.getByte(0));
                assertNull(record.getStrA(1));
                assertEquals(ts + timestampOffsets[0], record.getTimestamp(2));
                assertEquals(1, record.getRowId());
                assertEquals(1, ((WalDataRecord) record).getDesignatedTimestampRowId(2));
                assertTrue(cursor.hasNext());
                assertEquals(0, record.getByte(0));
                assertNull(record.getStrA(1));
                assertEquals(ts + timestampOffsets[1], record.getTimestamp(2));
                assertEquals(2, record.getRowId());
                assertEquals(2, ((WalDataRecord) record).getDesignatedTimestampRowId(2));
                assertFalse(cursor.hasNext());

                TableModel model = defaultModel(tableName);
                assertColumnMetadata(model, reader);

                final WalEventCursor eventCursor = reader.getWalEventCursor();
                assertTrue(eventCursor.hasNext());
                assertEquals(0, eventCursor.getTxn());
                assertEquals(WalTxnType.DATA, eventCursor.getType());

                final WalEventCursor.DataInfo dataInfo = eventCursor.getDataInfo();
                assertEquals(0, dataInfo.getStartRowID());
                assertEquals(3, dataInfo.getEndRowID());
                assertEquals(ts, dataInfo.getMinTimestamp());
                assertEquals(ts + Math.max(timestampOffsets[0], timestampOffsets[1]), dataInfo.getMaxTimestamp());
                assertEquals(expectedOutOfOrder, dataInfo.isOutOfOrder());
                assertNull(dataInfo.nextSymbolMapDiff());

                assertFalse(eventCursor.hasNext());
            }
        });
    }

    static void addColumn(WalWriter writer, String columnName, int columnType) {
        writer.addColumn(columnName, columnType, AllowAllSecurityContext.INSTANCE);
    }

    static void assertBinSeqEquals(BinarySequence expected, BinarySequence actual) {
        assertNotNull(expected);
        assertNotNull(actual);
        assertEquals(expected.length(), actual.length());
        for (int i = 0; i < expected.length(); i++) {
            byte expectedByte = expected.byteAt(i);
            byte actualByte = actual.byteAt(i);
            assertEquals(
                    "Binary sequences not equals at offset " + i
                            + ". Expected byte: " + expectedByte + ", actual byte: " + actualByte + ".",
                    expectedByte, actualByte
            );
        }
    }

    private static void assertSameSymbolResolution(WalReader a, WalReader b, int col) {
        final int countB = b.getSymbolCount(col);
        Assert.assertEquals("symbol count col=" + col, countB, a.getSymbolCount(col));
        final DirectString va = new DirectString();
        final DirectString vb = new DirectString();
        for (int key = 0; key < countB; key++) {
            final CharSequence sa = a.getSymbolValue(col, key, va);
            final CharSequence sb = b.getSymbolValue(col, key, vb);
            Assert.assertEquals(
                    "value col=" + col + " key=" + key,
                    sb == null ? null : Chars.toString(sb),
                    sa == null ? null : Chars.toString(sa)
            );
        }
    }

    static void assertNonCriticalRejection(CairoException e, String expectedMessage) {
        Assert.assertFalse("expected non-critical error: " + e.getFlyweightMessage(), e.isCritical());
        Assert.assertEquals(CairoException.NON_CRITICAL, e.getErrno());
        Assert.assertFalse("unexpected file-cannot-read error: " + e.getFlyweightMessage(), e.isFileCannotRead());
        Assert.assertFalse("unexpected table-suspended error: " + e.getFlyweightMessage(), e.isTableSuspended());
        Assert.assertFalse("unexpected table-dropped error: " + e.getFlyweightMessage(), e.isTableDropped());
        Assert.assertFalse("unexpected table-does-not-exist error: " + e.getFlyweightMessage(), e.isTableDoesNotExist());
        TestUtils.assertEquals(expectedMessage, e.getFlyweightMessage());
    }

    static TableToken createTable(String tableName) {
        return createTable(defaultModel(tableName));
    }

    static TableToken createTable() {
        return createTable(defaultModel("testTable"));
    }

    static void prepareBinPayload(long pointer, int limit) {
        for (int offset = 0; offset < limit; offset++) {
            Unsafe.putByte(pointer + offset, (byte) limit);
        }
    }

    // NOTE: These tests validate CURRENT behavior, not prescribe it. They document how
    // symbol tables behave when rows are cancelled. This behavior is consistent with
    // other QuestDB scenarios like dropping partitions - symbols remain in the symbol
    // table even when the data referencing them is removed.
    //
    // Symbol tables are append-only by design and never shrink. This is not a bug.
    // These tests can be removed or modified if the behavior changes in the future.

    static void removeColumn(TableWriterAPI writer, String columnName) {
        AlterOperationBuilder removeColumnBuilder = new AlterOperationBuilder().ofDropColumn(0, writer.getTableToken(), 0);
        removeColumnBuilder.ofDropColumn(columnName);
        AlterOperation alterOp = removeColumnBuilder.build();
        alterOp.withSecurityContext(AllowAllSecurityContext.INSTANCE);
        writer.apply(alterOp, true);
    }

    static void renameColumn(TableWriterAPI writer) {
        AlterOperationBuilder renameColumnBuilder = new AlterOperationBuilder().ofRenameColumn(0, writer.getTableToken(), 0);
        renameColumnBuilder.ofRenameColumn("b", "c");
        AlterOperation alterOp = renameColumnBuilder.build();
        alterOp.withSecurityContext(AllowAllSecurityContext.INSTANCE);
        writer.apply(alterOp, true);
    }

    interface RowInserter {
        long getCount();

        void insertRow();
    }
}
