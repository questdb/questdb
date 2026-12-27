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

package io.questdb.test.cairo.fuzz;

import io.questdb.PropertyKey;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.DirectArray;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.SqlException;
import io.questdb.log.Log;
import io.questdb.std.Chars;
import io.questdb.std.Files;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongHashSet;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjIntHashMap;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.cairo.TestTableReaderRecord;
import io.questdb.test.cairo.parquet.ParquetDedupColumnTopTest;
import io.questdb.test.cairo.parquet.ParquetDedupColumnTopTest.KeyType;
import io.questdb.test.cairo.parquet.ParquetDedupColumnTopTest.Shape;
import io.questdb.test.fuzz.DuplicateFuzzInsertOperation;
import io.questdb.test.fuzz.FuzzAddColumnOperation;
import io.questdb.test.fuzz.FuzzDropCreateTableOperation;
import io.questdb.test.fuzz.FuzzDropPartitionOperation;
import io.questdb.test.fuzz.FuzzInsertOperation;
import io.questdb.test.fuzz.FuzzStableInsertOperation;
import io.questdb.test.fuzz.FuzzTransaction;
import io.questdb.test.fuzz.FuzzTransactionOperation;
import io.questdb.test.fuzz.FuzzTruncateTableOperation;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

import static io.questdb.test.tools.TestUtils.assertEquals;

public class DedupInsertFuzzTest extends AbstractFuzzTest {
    private static final String NULL_SYMBOL_VALUE = "nullSymbolValue_unlikely_to_be_generated_by_random";

    @Test
    public void testDedupVarColumnZeroByteMergeTrimFuzz() throws Exception {
        final Rnd rnd = generateRandom(LOG);
        // Cover all four key shapes on every seed while fuzzing cache size, I/O mode, page size, column tops,
        // string/array lengths, and trim triggers:
        // 1) UPSERT full-piece replace with 0-byte VARCHAR/ARRAY values (pre-commit reader hazard)
        // 2) UPSERT cut 1..5-row merge in a large partition (untouched live rows + pre-commit reader hazard)
        // 3) SKIP cut merge where skipped rows carry long data and the kept/new rows write 0 data bytes
        // 4) UPSERT cut merge with a non-zero column top on both VARCHAR and ARRAY columns
        runDedupVarZeroByteMergeScenario(rnd, "upsert_full", false, false, false);
        runDedupVarZeroByteMergeScenario(rnd, "upsert_cut", false, true, rnd.nextBoolean());
        runDedupVarZeroByteMergeScenario(rnd, "skip_cut", true, true, rnd.nextBoolean());
        runDedupVarZeroByteMergeScenario(rnd, "upsert_cut_top", false, true, true);
    }

    @Test
    public void testDedupWithRandomShiftAndStep() throws Exception {
        assertMemoryLeak(() -> {
            Rnd rnd = generateRandomAndProps();
            final double conversionRequestProb = randomParquetConversionRequestProb(rnd);
            // A requested conversion needs a native partition to convert.
            boolean createAsParquet = conversionRequestProb == 0 && rnd.nextBoolean();
            boolean convertToParquet = conversionRequestProb == 0 && !createAsParquet && rnd.nextBoolean();
            boolean isSkipMode = rnd.nextBoolean();

            String tableName = getTestName();
            createEmptyTable(tableName, "DEDUP " + dedupModeSql(rnd.nextBoolean()) + " keys(ts, commit)", createAsParquet);
            execute("alter table " + tableName + " dedup disable");
            execute("alter table " + tableName + " dedup enable " + dedupModeSql(isSkipMode) + " keys(ts)");

            ObjList<FuzzTransaction> transactions = new ObjList<>();
            try {
                long initialDelta = Micros.MINUTE_MICROS * 15;
                int initialCount = 4 * 24 * 5;
                generateInsertsTransactions(
                        transactions,
                        1,
                        MicrosTimestampDriver.floor("2020-02-24T04:30"),
                        initialDelta,
                        initialCount,
                        1 + rnd.nextInt(1),
                        null,
                        rnd
                );
                applyWal(transactions, tableName, 1, rnd);
                maybeConvertToParquet(tableName, convertToParquet);
                ObjHashSet<String> firstBatchKeys = collectDedupKeys(transactions, false);
                transactions.clear();

                double deltaMultiplier = rnd.nextBoolean() ? (1 << rnd.nextInt(4)) : 1.0 / (1 << rnd.nextInt(4));
                long delta = (long) (initialDelta * deltaMultiplier);
                long shift = (-100 + rnd.nextLong((long) (initialCount / deltaMultiplier + 150))) * delta;
                long from = parseFloorPartialTimestamp("2020-02-24") + shift;
                int count = rnd.nextInt((int) (initialCount / deltaMultiplier + 1) * 2);
                int rowsWithSameTimestamp = 1 + rnd.nextInt(2);

                generateInsertsTransactions(
                        transactions,
                        2,
                        from,
                        delta,
                        count,
                        rowsWithSameTimestamp,
                        null,
                        rnd
                );

                splitTransactionInserts(transactions, 1 + rnd.nextInt(3), rnd);
                fuzzer.setParquetConversionRequestProb(conversionRequestProb);
                // The commits of the second batch start at from: the partition they split.
                fuzzer.setParquetConversionRequestHint(from);
                CommitOracle oracle = applyWithDedupModeSwitch(rnd, tableName, "ts", false, isSkipMode, transactions, firstBatchKeys);
                validateNoTimestampDuplicates(tableName, from, delta, count, null, 1, ColumnType.NULL, oracle);
            } finally {
                Misc.freeObjListAndClear(transactions);
            }
        });
    }

    @Test
    public void testDedupWithRandomShiftAndStepAndSymbolKey() throws Exception {
        assertMemoryLeak(() -> {
            Rnd rnd = generateRandomAndProps();
            final double conversionRequestProb = randomParquetConversionRequestProb(rnd);
            // A requested conversion needs a native partition to convert.
            boolean createAsParquet = conversionRequestProb == 0 && rnd.nextBoolean();
            boolean convertToParquet = conversionRequestProb == 0 && !createAsParquet && rnd.nextBoolean();
            boolean isSkipMode = rnd.nextBoolean();

            String tableName = getTestName();
            execute(
                    "create table " + tableName +
                            " (ts timestamp, commit int, s symbol) " +
                            " , index(s) timestamp(ts) partition by DAY " + (createAsParquet ? "FORMAT PARQUET " : "") + "WAL "
                            + " DEDUP " + dedupModeSql(isSkipMode) + " KEYS(ts, s)"
            );

            runDedupWithShiftAndStep(rnd, tableName, ColumnType.SYMBOL, convertToParquet, isSkipMode, conversionRequestProb);
        });
    }

    @Test
    public void testDedupWithRandomShiftAndStepAndSymbolKeyAndColumnTops() throws Exception {
        assertMemoryLeak(() -> {
            Rnd rnd = generateRandomAndProps();
            boolean createAsParquet = rnd.nextBoolean();
            boolean convertToParquet = !createAsParquet && rnd.nextBoolean();

            String tableName = getTestName();
            execute(
                    "create table " + tableName +
                            " (ts timestamp, commit int) " +
                            " timestamp(ts) partition by DAY " + (createAsParquet ? "FORMAT PARQUET " : "") + "WAL "
                            + " DEDUP " + dedupModeSql(rnd.nextBoolean()) + " KEYS(ts)"
            );
            testDedupWithRandomShiftAndStepAndColumnTops(rnd, ColumnType.SYMBOL, tableName, convertToParquet);
        });
    }

    @Test
    public void testDedupWithRandomShiftAndStepAndVarcharKey() throws Exception {
        assertMemoryLeak(() -> {
            Rnd rnd = generateRandomAndProps();
            final double conversionRequestProb = randomParquetConversionRequestProb(rnd);
            // A requested conversion needs a native partition to convert.
            boolean createAsParquet = conversionRequestProb == 0 && rnd.nextBoolean();
            boolean convertToParquet = conversionRequestProb == 0 && !createAsParquet && rnd.nextBoolean();
            boolean isSkipMode = rnd.nextBoolean();

            String tableName = getTestName();
            execute(
                    "create table " + tableName +
                            " (ts timestamp, commit int, s varchar) " +
                            " timestamp(ts) partition by DAY " + (createAsParquet ? "FORMAT PARQUET " : "") + "WAL "
                            + " DEDUP " + dedupModeSql(isSkipMode) + " KEYS(ts, s)"
            );

            runDedupWithShiftAndStep(rnd, tableName, ColumnType.VARCHAR, convertToParquet, isSkipMode, conversionRequestProb);
        });
    }

    @Test
    public void testDedupWithRandomShiftAndStepAndVarcharKeyAndColumnTops() throws Exception {
        assertMemoryLeak(() -> {
            Rnd rnd = generateRandomAndProps();
            boolean createAsParquet = rnd.nextBoolean();
            boolean convertToParquet = !createAsParquet && rnd.nextBoolean();

            String tableName = getTestName();
            execute(
                    "create table " + tableName +
                            " (ts timestamp, commit int) " +
                            " timestamp(ts) partition by DAY " + (createAsParquet ? "FORMAT PARQUET " : "") + "WAL "
                            + " DEDUP " + dedupModeSql(rnd.nextBoolean()) + " KEYS(ts)"
            );
            testDedupWithRandomShiftAndStepAndColumnTops(rnd, ColumnType.VARCHAR, tableName, convertToParquet);
        });
    }

    @Test
    public void testDedupWithRandomShiftAndStepWithExistingDups() throws Exception {
        assertMemoryLeak(() -> {
            ObjList<FuzzTransaction> transactions = new ObjList<>();
            Rnd rnd = generateRandomAndProps();
            final double conversionRequestProb = randomParquetConversionRequestProb(rnd);
            // A requested conversion needs a native partition to convert.
            boolean createAsParquet = conversionRequestProb == 0 && rnd.nextBoolean();
            boolean convertToParquet = conversionRequestProb == 0 && !createAsParquet && rnd.nextBoolean();

            String tableName = getTestName();
            createEmptyTable(tableName, "", createAsParquet);

            try {
                long initialDelta = Micros.MINUTE_MICROS * 15;
                int initialCount = 4 * 24 * 5;
                int initialDuplicates = 2 + rnd.nextInt(5);
                generateInsertsTransactions(
                        transactions,
                        1,
                        parseFloorPartialTimestamp("2020-02-24T04:30"),
                        initialDelta,
                        initialCount,
                        initialDuplicates,
                        null,
                        rnd
                );
                applyWal(transactions, tableName, 1, rnd);
                maybeConvertToParquet(tableName, convertToParquet);
                boolean isSkipMode = rnd.nextBoolean();
                execute("alter table " + tableName + " dedup " + dedupModeSql(isSkipMode) + " keys(ts)");

                ObjHashSet<String> firstBatchKeys = collectDedupKeys(transactions, false);
                transactions.clear();

                double deltaMultiplier = rnd.nextBoolean() ? (1 << rnd.nextInt(4)) : 1.0 / (1 << rnd.nextInt(4));
                long delta = (long) (initialDelta * deltaMultiplier);
                long shift = (-100 + rnd.nextLong((long) (initialCount / deltaMultiplier + 150))) * delta;
                long from = parseFloorPartialTimestamp("2020-02-24") + shift;
                int count = rnd.nextInt((int) (initialCount / deltaMultiplier + 1) * 2);
                int rowsWithSameTimestamp = 1 + rnd.nextInt(2);

                generateInsertsTransactions(
                        transactions,
                        2,
                        from,
                        delta,
                        count,
                        rowsWithSameTimestamp,
                        null,
                        rnd
                );

                splitTransactionInserts(transactions, 1 + rnd.nextInt(3), rnd);
                fuzzer.setParquetConversionRequestProb(conversionRequestProb);
                // The commits of the second batch start at from: the partition they split.
                fuzzer.setParquetConversionRequestHint(from);
                CommitOracle oracle = applyWithDedupModeSwitch(rnd, tableName, "ts", false, isSkipMode, transactions, firstBatchKeys);
                // SKIP keeps all pre-existing duplicates of a key, UPSERT replaces them with one row
                validateNoTimestampDuplicates(tableName, from, delta, count, null, initialDuplicates, ColumnType.NULL, oracle);
            } finally {
                Misc.freeObjListAndClear(transactions);
            }
        });
    }

    @Test
    public void testDedupWithRandomShiftWithColumnTop() throws Exception {
        runDedupWithRandomShiftWithColumnTop(false);
    }

    @Test
    public void testDedupWithRandomShiftWithColumnTopParquet() throws Exception {
        // every seed replays stored rows into a Parquet partition that is not the last one, then appends to it
        runDedupWithRandomShiftWithColumnTop(true);
    }

    /**
     * Commits that leave a parquet partition as it is - re-sends of rows it holds, and replace ranges that hold none of
     * its rows - land while a requested rebuild of the partition sits between its build and its swap. The covering
     * index is added after in-place O3 updates made while no symbol was indexed, so the files keep no index row map
     * and the rebuild carries the index files into staging as hard links, which the commits must leave alone. The
     * rebuilds must land, the commits must change no row, and every covering lookup must equal a scan that reads no
     * index.
     */
    @Test
    public void testNoopCommitsDuringRequestedParquetRebuild() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = generateRandomAndProps();
            // Several row groups per partition, each wider than the up to 5 rows a timestamp holds, and no dead-bytes
            // rewrite, so the O3 rows below update the parquet partitions in place; no WAL lag, so a commit the
            // rebuild's window applies reaches the partitions there.
            final int rowGroupSize = 6 + rnd.nextInt(27);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, rowGroupSize);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_RATIO, "1.0");
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_MAX_BYTES, Long.MAX_VALUE);
            setProperty(PropertyKey.CAIRO_WAL_MAX_LAG_SIZE, 0);

            final String tableName = getTestName();
            execute("create table " + tableName + " (ts timestamp, commit int, s symbol) timestamp(ts) partition by DAY WAL dedup upsert keys(ts, s)");
            final int keyCount = 1 + rnd.nextInt(4);
            // Half the time the trailing slot stays null: a NULL key at every timestamp.
            final String[] symbols = new String[keyCount + (rnd.nextBoolean() ? 1 : 0)];
            for (int i = 0; i < keyCount; i++) {
                symbols[i] = "k" + i;
            }
            final long start = parseFloorPartialTimestamp("2020-02-24T04:30");
            final long delta = Micros.MINUTE_MICROS * 15;
            final int count = 4 * 24 * 5;
            final long gridEnd = start + count * delta;
            final Utf8StringSink sink = new Utf8StringSink();

            final ObjList<FuzzTransaction> transactions = new ObjList<>();
            try {
                generateInsertsTransactions(transactions, 1, start, delta, count, 1, symbols, rnd, ColumnType.SYMBOL);
                applyWal(transactions, tableName, 1, rnd);
                transactions.clear();
                maybeConvertToParquet(tableName, true);
                final LongList parquetPartitions = parquetPartitionTimestamps(tableName);
                Assert.assertTrue("no parquet partition to rebuild", parquetPartitions.size() > 0);

                // New keys inside a row group of every parquet partition, while no symbol is indexed: in-place updates
                // that leave dead bytes and no index row map.
                final FuzzTransaction inPlaceUpdates = new FuzzTransaction();
                for (int i = 0, n = parquetPartitions.size(); i < n; i++) {
                    for (int r = 0, rn = 1 + rnd.nextInt(3); r < rn; r++) {
                        final long ts = randomInsideRowGroupTimestamp(rnd, parquetPartitions.getQuick(i), start, delta, gridEnd, symbols.length, rowGroupSize);
                        inPlaceUpdates.operationList.add(new FuzzStableInsertOperation(ts, 2, symbols[rnd.nextInt(keyCount)], ColumnType.SYMBOL, sink));
                    }
                }
                transactions.add(inPlaceUpdates);
                // Applied with no compaction sweep, which would drop the dead bytes before the requests below.
                fuzzer.applyToWal(transactions, tableName, 1, rnd);
                drainWalQueue();
                transactions.clear();

                final String postingType = switch (rnd.nextInt(3)) {
                    case 0 -> "POSTING";
                    case 1 -> "POSTING DELTA";
                    default -> "POSTING EF";
                };
                execute("alter table " + tableName + " alter column s add index type " + postingType + " include (commit)");
                drainWalQueue();
                execute("create table " + tableName + "_expected as (select * from " + tableName + ") timestamp(ts) partition by DAY BYPASS WAL");
                final String parquetNameTxnsBefore = parquetPartitionNameTxns(tableName);

                // The first commit re-sends rows of every parquet partition, so the first request's window applies a
                // no-op to whichever partition it rebuilds.
                final FuzzTransaction resendToEveryParquetPartition = new FuzzTransaction();
                for (int i = 0, n = parquetPartitions.size(); i < n; i++) {
                    final long from = randomGridTimestamp(rnd, parquetPartitions.getQuick(i), start, delta, gridEnd);
                    addIdenticalResend(resendToEveryParquetPartition, from, 1 + rnd.nextInt(8), delta, gridEnd, symbols, sink);
                }
                transactions.add(resendToEveryParquetPartition);
                for (int i = 0, n = rnd.nextInt(10); i < n; i++) {
                    final FuzzTransaction transaction = new FuzzTransaction();
                    if (rnd.nextBoolean()) {
                        // Any rows of the grid, the native last partition's included.
                        addIdenticalResend(transaction, start + rnd.nextInt(count) * delta, 1 + rnd.nextInt(96), delta, gridEnd, symbols, sink);
                    } else {
                        // Between two rows of a parquet partition, and the commit brings none.
                        final long lo = randomGridTimestamp(rnd, parquetPartitions.getQuick(rnd.nextInt(parquetPartitions.size())), start, delta, gridEnd)
                                + Micros.MINUTE_MICROS;
                        transaction.setReplaceRange(lo, lo + 4 * Micros.MINUTE_MICROS);
                    }
                    transactions.add(transaction);
                }

                fuzzer.setParquetConversionRequestProb(1.0);
                final O3ParquetPathCounts counts = new O3ParquetPathCounts();
                applyWal(transactions, tableName, 1, rnd);
                counts.log(LOG, getTestName());

                Assert.assertTrue(
                        "no commit that leaves a partition unchanged landed in a requested rebuild's window: " + counts,
                        fuzzer.getNoopCommitsDuringParquetRebuild() > 0
                );
                Assert.assertEquals(
                        "a commit changed a parquet partition: " + counts,
                        0,
                        counts.getWritten() + counts.getDropInPlace() + counts.getDropRewrite() + counts.getReplaceRemoval()
                );
                Assert.assertNotEquals("no requested rebuild landed", parquetNameTxnsBefore, parquetPartitionNameTxns(tableName));
                TestUtils.assertSqlCursors(engine, sqlExecutionContext, tableName + "_expected", tableName, LOG);
                fuzzer.assertCoveredValuesMatchUnindexed(tableName);
            } finally {
                Misc.freeObjListAndClear(transactions);
            }
        });
    }

    @Test
    public void testParquetColumnTopReplayFuzz() throws Exception {
        assertMemoryLeak(() -> {
            Rnd rnd = TestUtils.generateRandom(LOG);
            int budget = Integer.getInteger("questdb.fuzz.parquet.dedup.replays", 8);
            List<KeyType> types = ParquetDedupColumnTopTest.parameters();
            List<Shape> shapes = List.of(Shape.TOP, Shape.PARTIAL, Shape.NO_TOP, Shape.TWO_SPANS);
            for (int i = 0; i < budget; i++) {
                KeyType type = types.get(rnd.nextInt(types.size()));
                Shape shape = shapes.get(rnd.nextInt(shapes.size()));
                int groups = shape == Shape.TWO_SPANS ? 4 : 2 + rnd.nextInt(3);
                // Keep no-sentinel -> sentinel/variable conversions out: the existing range
                // conversion bug treats interior NULL runs as a prefix, independently of dedup.
                ParquetDedupColumnTopTest.runReplayScenario(
                        type, 4 + rnd.nextInt(5), groups, shape, 1 + rnd.nextInt(2),
                        rnd.nextBoolean(), rnd.nextInt(4), rnd.nextBoolean()
                );
            }
        });
    }

    @Test
    public void testParquetColumnTopReplayGeneratorShapes() throws Exception {
        assertMemoryLeak(() -> {
            for (KeyType type : ParquetDedupColumnTopTest.parameters()) {
                for (Shape shape : List.of(Shape.TOP, Shape.PARTIAL, Shape.NO_TOP, Shape.TWO_SPANS)) {
                    for (int groups : new int[]{2, 3}) {
                        ParquetDedupColumnTopTest.runReplayScenario(
                                type, 4, shape == Shape.TWO_SPANS ? 4 : groups, shape, 1,
                                true, 0, false
                        );
                    }
                }
            }
        });
    }

    @Test
    public void testRandomColumnsDedupAllEqualTimestamps() throws Exception {
        Rnd rnd = generateRandomAndProps();
        boolean createAsParquet = rnd.nextBoolean();
        setFuzzProbabilities(
                rnd.nextDouble() / 100,
                rnd.nextDouble(),
                rnd.nextDouble(),
                0.1 * rnd.nextDouble(),
                0.1 * rnd.nextDouble(),
                0,
                rnd.nextDouble(),
                0.0,
                rnd.nextDouble(),
                1.0,
                0.0,
                0.1 * rnd.nextDouble(),
                0.0,
                0.0,
                0.0,
                0
        );

        setFuzzCounts(
                rnd.nextBoolean(),
                500 + rnd.nextInt(50_000),
                5 + rnd.nextInt(20),
                rnd.nextInt(20),
                rnd.nextInt(20),
                10 + rnd.nextInt(500),
                0,
                1
        );

        runFuzzWithRandomColsDedup(rnd, 1 + rnd.nextInt(3), createAsParquet, false, rnd.nextBoolean(), true);
    }

    @Test
    public void testRandomColumnsDedupMultipleKeyCol() throws Exception {
        Rnd rnd = generateRandomAndProps();
        boolean createAsParquet = rnd.nextBoolean();
        boolean convertToParquet = !createAsParquet && rnd.nextBoolean();
        setFuzzProbabilities(
                rnd.nextDouble() / 100,
                rnd.nextDouble(),
                rnd.nextDouble(),
                0.1 * rnd.nextDouble(),
                0.1 * rnd.nextDouble(),
                0,
                rnd.nextDouble(),
                0.0,
                rnd.nextDouble(),
                0.5,
                0.0,
                0.1 * rnd.nextDouble(),
                0.0,
                0.5,
                0.0,
                0
        );

        setFuzzCounts(
                rnd.nextBoolean(),
                rnd.nextInt(100_000),
                rnd.nextInt(20),
                rnd.nextInt(20),
                rnd.nextInt(20),
                rnd.nextInt(1000),
                rnd.nextInt(100_000),
                1 + rnd.nextInt(1)
        );

        runFuzzWithRandomColsDedup(rnd, -1, createAsParquet, convertToParquet, rnd.nextBoolean());
    }

    @Test
    public void testRandomColumnsDedupMultipleKeyColWithRCommits() throws Exception {
        Rnd rnd = generateRandomAndProps();
        boolean createAsParquet = rnd.nextBoolean();
        boolean convertToParquet = !createAsParquet && rnd.nextBoolean();
        setFuzzProbabilities(
                rnd.nextDouble() / 100,
                rnd.nextDouble(),
                rnd.nextDouble(),
                0.1 * rnd.nextDouble(),
                0.1 * rnd.nextDouble(),
                0,
                rnd.nextDouble(),
                0.0,
                rnd.nextDouble(),
                0.0,
                0.0,
                0.1 * rnd.nextDouble(),
                0.0,
                0.5,
                0.5,
                0
        );

        // Set isO3 to false to enforce unique timestamps inside the transactions,
        // replace commits do not run deduplication inside the transaction rows.
        setFuzzCounts(
                false,
                rnd.nextInt(100_000),
                rnd.nextInt(20),
                rnd.nextInt(20),
                rnd.nextInt(20),
                rnd.nextInt(1000),
                rnd.nextInt(100_000),
                1 + rnd.nextInt(1)
        );

        // a replace commit replaces its range in either dedup mode, the other commits deduplicate
        runFuzzWithRandomColsDedup(rnd, -1, createAsParquet, convertToParquet, rnd.nextBoolean());
    }

    @Test
    public void testRandomColumnsDedupOneKeyCol() throws Exception {
        Rnd rnd = generateRandomAndProps();
        boolean createAsParquet = rnd.nextBoolean();
        boolean convertToParquet = !createAsParquet && rnd.nextBoolean();
        setFuzzProbabilities(
                rnd.nextDouble() / 100,
                rnd.nextDouble(),
                rnd.nextDouble(),
                0.1 * rnd.nextDouble(),
                0.2 * rnd.nextDouble(),
                0,
                rnd.nextDouble(),
                0.0,
                rnd.nextDouble(),
                0.5,
                0.0,
                0.1 * rnd.nextDouble(),
                0.0,
                0.5,
                0.0,
                0
        );

        setFuzzCounts(
                rnd.nextBoolean(),
                rnd.nextInt(100_000),
                rnd.nextInt(20),
                rnd.nextInt(20),
                rnd.nextInt(20),
                rnd.nextInt(1000),
                rnd.nextInt(100_000),
                1 + rnd.nextInt(1)
        );

        runFuzzWithRandomColsDedup(rnd, 1, createAsParquet, convertToParquet, rnd.nextBoolean());
    }

    @Test
    public void testRandomDedupRepeat() throws Exception {
        Rnd rnd = generateRandomAndProps();
        final double conversionRequestProb = randomParquetConversionRequestProb(rnd);
        // The table does not start as FORMAT PARQUET: in that format, the commit that follows an O3
        // commit into the table emptied by TRUNCATE trips the last partition assertion in
        // TableWriter.processWalCommit(), with or without dedup. A requested conversion needs a native
        // partition to convert.
        boolean convertToParquet = conversionRequestProb == 0 && rnd.nextBoolean();
        setFuzzProbabilities(
                0,
                rnd.nextDouble(),
                rnd.nextDouble(),
                0.5 * rnd.nextDouble(),
                rnd.nextDouble() / 100,
                rnd.nextDouble() / 100,
                rnd.nextDouble(),
                rnd.nextDouble(),
                rnd.nextDouble(),
                0.0,
                // This test does not support Drop Partition operations,
                // it is not trivial to build the result set of data to assert against with drop partitions
                0.0,
                0.1 * rnd.nextDouble(),
                // uniqueInserts() makes the drop recreate the table with the same dedup key and mode
                0.25,
                0.4,
                0.0,
                0
        );

        setFuzzCounts(
                rnd.nextBoolean(),
                rnd.nextInt(1000),
                rnd.nextInt(1000),
                fuzzer.randomiseStringLengths(rnd, 1000),
                rnd.nextInt(1000),
                rnd.nextInt(1000),
                rnd.nextInt(1_000_000),
                5 + rnd.nextInt(10)
        );

        runFuzzWithRepeatDedup(rnd, convertToParquet, rnd.nextBoolean(), conversionRequestProb);
    }

    @Test
    public void testSkipDuplicatesOfLastInsertCommitBeforeColumnAdd() throws Exception {
        // FuzzInsertOperation draws the values of a row for the columns the table has, so after a column add
        // the copies of the last insert commit would get other dedup key values
        assertSkipDuplicatesOfLastInsertCommit(new FuzzAddColumnOperation("new_col", ColumnType.INT, false, 256, false), false);
    }

    @Test
    public void testSkipDuplicatesOfLastInsertCommitBeforeTruncate() throws Exception {
        // after a truncate, the copies of the last insert commit would land in an empty table
        assertSkipDuplicatesOfLastInsertCommit(new FuzzTruncateTableOperation(), true);
    }

    // Collects the dedup keys of the stable inserts, see dedupKey().
    private static ObjHashSet<String> collectDedupKeys(ObjList<FuzzTransaction> transactions, boolean isSymbolKey) {
        ObjHashSet<String> keys = new ObjHashSet<>();
        for (int i = 0, n = transactions.size(); i < n; i++) {
            ObjList<FuzzTransactionOperation> operations = transactions.getQuick(i).operationList;
            for (int j = 0, m = operations.size(); j < m; j++) {
                if (operations.getQuick(j) instanceof FuzzStableInsertOperation insert) {
                    keys.add(dedupKey(insert.getTimestamp(), isSymbolKey ? insert.getSymbol() : null));
                }
            }
        }
        return keys;
    }

    // Identifies a row by the dedup key: ts, or ts and the s column. A row added before
    // the s column exists has null in it.
    private static String dedupKey(long timestamp, CharSequence symbol) {
        return timestamp + "|" + (symbol != null ? symbol : NULL_SYMBOL_VALUE);
    }

    private static String dedupModeSql(boolean isSkipMode) {
        return isSkipMode ? "SKIP" : "UPSERT";
    }

    private static boolean hasInsertCommit(ObjList<FuzzTransaction> transactions) {
        for (int i = 0, n = transactions.size(); i < n; i++) {
            if (isInsertCommit(transactions.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    // A committed batch of inserts, which addDuplicates() can repeat in a duplicate commit
    private static boolean isInsertCommit(FuzzTransaction transaction) {
        return !transaction.rollback && transaction.operationList.size() > 1 && !transaction.hasReplaceRange();
    }

    /**
     * Adds to {@code transaction} a copy of the rows {@link #generateInsertsTransactions} wrote with commit 1, every
     * symbol at each of {@code timestampCount} grid timestamps from {@code from}, stopping at {@code gridEnd}.
     */
    private static void addIdenticalResend(
            FuzzTransaction transaction,
            long from,
            int timestampCount,
            long delta,
            long gridEnd,
            String[] symbols,
            Utf8StringSink sink
    ) {
        for (long ts = from, end = Math.min(from + timestampCount * delta, gridEnd); ts < end; ts += delta) {
            for (String symbol : symbols) {
                transaction.operationList.add(new FuzzStableInsertOperation(ts, 1, symbol, ColumnType.SYMBOL, sink));
            }
        }
    }

    /**
     * A random timestamp of the grid {@code start + i * delta}, ending before {@code gridEnd}, inside the day that
     * starts at {@code dayStart}.
     */
    private static long randomGridTimestamp(Rnd rnd, long dayStart, long start, long delta, long gridEnd) {
        final long first = start + (Math.max(dayStart, start) - start + delta - 1) / delta * delta;
        final long end = Math.min(dayStart + Micros.DAY_MICROS, gridEnd);
        return first + rnd.nextInt((int) ((end - first + delta - 1) / delta)) * delta;
    }

    /**
     * A random timestamp halfway between two grid timestamps of the day starting at {@code dayStart} whose rows share a
     * row group of the day's parquet file, which holds {@code rowsPerTimestamp} rows at each grid timestamp in row
     * groups of {@code rowGroupSize} rows. A row there merges into that row group, never into a gap between two.
     */
    private static long randomInsideRowGroupTimestamp(
            Rnd rnd,
            long dayStart,
            long start,
            long delta,
            long gridEnd,
            int rowsPerTimestamp,
            int rowGroupSize
    ) {
        assert rowGroupSize > rowsPerTimestamp;
        final long first = start + (Math.max(dayStart, start) - start + delta - 1) / delta * delta;
        final long end = Math.min(dayStart + Micros.DAY_MICROS, gridEnd);
        final int gapCount = (int) ((end - first + delta - 1) / delta) - 1;
        // The gap after the k-th timestamp holds a row group boundary when the k timestamps' rows fill whole row
        // groups; the first gap never does, as a row group is wider than one timestamp's rows.
        int k = 1 + rnd.nextInt(gapCount);
        while ((long) k * rowsPerTimestamp % rowGroupSize == 0) {
            k = k % gapCount + 1;
        }
        return first + (k - 1) * delta + delta / 2;
    }

    private void addDuplicates(ObjList<FuzzTransaction> transactions, Rnd rnd, IntList upsertKeyIndexes, boolean isSkipMode) {
        int duplicateCommits = rnd.nextInt(transactions.size());

        IntHashSet upsertKeyIndexesMap = new IntHashSet();
        upsertKeyIndexesMap.addAll(upsertKeyIndexes);
        int lastInsertIndex = -1;
        // the position after the last insert commit and the duplicate commit the loop puts after it
        int lastInsertEnd = -1;

        for (int i = 0; i < transactions.size(); i++) {
            FuzzTransaction transaction = transactions.getQuick(i);
            if (!isInsertCommit(transaction)) {
                continue;
            }
            lastInsertIndex = i;

            if (duplicateCommits > 0 && rnd.nextInt(duplicateCommits) > (transactions.size() - i - duplicateCommits)) {
                FuzzTransaction duplicateTrans = newDuplicateCommit(transaction, rnd, upsertKeyIndexesMap, isSkipMode);
                if (duplicateTrans != null) {
                    transactions.insert(i + 1, 1, duplicateTrans);
                    i++;
                }
                duplicateCommits--;
            }
            lastInsertEnd = i + 1;
        }

        if (isSkipMode && lastInsertIndex > -1) {
            // Whatever the loop added, a commit re-sends the keys of the last insert commit with other values,
            // which the table must not take. The commit goes right after the last insert commit and its duplicates:
            // after a later column change the copies would get other dedup key values, and after a truncate or a
            // replace commit the originals would be gone.
            FuzzTransaction duplicateTrans = newDuplicateCommit(transactions.getQuick(lastInsertIndex), rnd, upsertKeyIndexesMap, true);
            if (duplicateTrans != null) {
                transactions.insert(lastInsertEnd, 1, duplicateTrans);
            }
        }
    }

    // Writes the second batch to the WAL in two runs with an ALTER between them that re-enables the dedup in a
    // random mode. The WAL is applied after all of it is written, so the apply job meets the mode switch in the
    // middle of one pass, possibly with rows of the first run still in the O3 lag.
    private CommitOracle applyWithDedupModeSwitch(
            Rnd rnd,
            String tableName,
            String dedupKeys,
            boolean isSymbolKey,
            boolean isSkipMode,
            ObjList<FuzzTransaction> transactions,
            ObjHashSet<String> firstBatchKeys
    ) throws SqlException {
        return applyWithDedupModeSwitch(rnd, tableName, null, null, dedupKeys, isSymbolKey, isSkipMode, transactions, firstBatchKeys);
    }

    // twinTableName (null: none) takes the same commits with the same mode switch, after tableName
    private CommitOracle applyWithDedupModeSwitch(
            Rnd rnd,
            String tableName,
            String twinTableName,
            Rnd twinRnd,
            String dedupKeys,
            boolean isSymbolKey,
            boolean isSkipMode,
            ObjList<FuzzTransaction> transactions,
            ObjHashSet<String> firstBatchKeys
    ) throws SqlException {
        int switchIndex = rnd.nextInt(transactions.size() + 1);
        boolean isSkipAfterSwitch = rnd.nextBoolean();
        ObjList<FuzzTransaction> beforeSwitch = new ObjList<>();
        beforeSwitch.addAll(transactions, 0, switchIndex);
        ObjList<FuzzTransaction> afterSwitch = new ObjList<>();
        afterSwitch.addAll(transactions, switchIndex, transactions.size());

        LOG.info().$("switching dedup mode [table=").$(tableName)
                .$(", from=").$(dedupModeSql(isSkipMode))
                .$(", to=").$(dedupModeSql(isSkipAfterSwitch))
                .$(", afterTransactions=").$(switchIndex)
                .$(", transactions=").$(transactions.size())
                .I$();
        fuzzer.applyToWal(beforeSwitch, tableName, 1, rnd);
        execute("alter table " + tableName + " dedup enable " + dedupModeSql(isSkipAfterSwitch) + " keys(" + dedupKeys + ")");
        applyWal(afterSwitch, tableName, 1, rnd);
        if (twinTableName != null) {
            // the twin stays native: no parquet conversion request while it applies
            fuzzer.setParquetConversionRequestProb(0);
            fuzzer.applyToWal(beforeSwitch, twinTableName, 1, twinRnd);
            execute("alter table " + twinTableName + " dedup enable " + dedupModeSql(isSkipAfterSwitch) + " keys(" + dedupKeys + ")");
            applyWal(afterSwitch, twinTableName, 1, twinRnd);
        }

        return new CommitOracle(
                firstBatchKeys,
                collectDedupKeys(beforeSwitch, isSymbolKey),
                isSkipMode,
                collectDedupKeys(afterSwitch, isSymbolKey),
                isSkipAfterSwitch
        );
    }

    private void assertAllSymbolsSet(
            boolean[] foundSymbols,
            String[] symbols,
            long timestamp
    ) {
        for (int i = 0; i < foundSymbols.length; i++) {
            if (!foundSymbols[i]) {
                CharSequence symbol = symbols[i];
                Assert.fail("Symbol '" + symbol + "' not found for timestamp " + Micros.toUSecString(timestamp));
            }
            foundSymbols[i] = false;
        }
    }

    // Changes the BYTE column b of the table and of its native twin to SYMBOL, which reads the rows below a
    // column top as NULL and a materialized top as 0, then compares the tables
    private void assertByteColumnTopMatchesTwin(String tableName, String twinTableName) throws SqlException {
        for (String t : new String[]{tableName, twinTableName}) {
            execute("alter table " + t + " alter column b type symbol", sqlExecutionContext);
        }
        drainWalQueue();
        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName(tableName)));
        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName(twinTableName)));
        assertSqlCursors(twinTableName, tableName);
    }

    // addDuplicates() writes the copies of the last insert commit of a SKIP run before the transaction that follows
    // that commit, so SKIP drops them all
    private void assertSkipDuplicatesOfLastInsertCommit(FuzzTransactionOperation laterOperation, boolean isTruncate) throws Exception {
        assertMemoryLeak(() -> {
            final String tableDefinition = " (ts TIMESTAMP, k LONG, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL";
            execute("CREATE TABLE originals" + tableDefinition);
            execute("CREATE TABLE skip_dedup" + tableDefinition + " DEDUP SKIP KEYS(ts, k)");

            final Rnd rnd = generateRandomAndProps();
            final ObjList<FuzzTransaction> transactions = new ObjList<>();
            try {
                final FuzzTransaction insertCommit = new FuzzTransaction();
                final long timestamp = MicrosTimestampDriver.floor("2022-02-24");
                for (int i = 0; i < 100; i++) {
                    insertCommit.operationList.add(new FuzzInsertOperation(
                            rnd.nextLong(),
                            rnd.nextLong(),
                            timestamp + i * Micros.SECOND_MICROS,
                            0,
                            0,
                            0,
                            10,
                            new String[0]
                    ));
                }
                transactions.add(insertCommit);
                applyWal(transactions, "originals", 1, rnd);

                final FuzzTransaction laterTransaction = new FuzzTransaction();
                laterTransaction.operationList.add(laterOperation);
                laterTransaction.waitAllDone = true;
                transactions.add(laterTransaction);

                final IntList dedupKeyIndexes = new IntList();
                dedupKeyIndexes.add(0);
                dedupKeyIndexes.add(1);
                addDuplicates(transactions, rnd, dedupKeyIndexes, true);
                applyWal(transactions, "skip_dedup", 1, rnd);
            } finally {
                Misc.freeObjListAndClear(transactions);
            }

            if (isTruncate) {
                assertQuery("SELECT count() FROM skip_dedup")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n0\n");
            } else {
                // SKIP keeps the original rows and drops every copy
                assertSqlCursors("SELECT ts, k, v FROM originals", "SELECT ts, k, v FROM skip_dedup");
            }
        });
    }

    private void assertSqlCursorsNoDups(
            String tableNameNoWal,
            ObjList<CharSequence> upsertKeyNames,
            String tableNameWal,
            boolean isSkipMode
    ) throws SqlException {
        Log log = LOG;
        // Define where clause for debugging
        String filter = "";
        try (
                RecordCursorFactory factory = select(tableNameNoWal + filter);
                RecordCursorFactory factoryPreview = select(tableNameNoWal + filter)
        ) {
            try (RecordCursorFactory factory2 = select(tableNameWal + filter)) {
                try (
                        RecordCursor cursor1 = factory.getCursor(sqlExecutionContext);
                        RecordCursor previewCursor = factoryPreview.getCursor(sqlExecutionContext)
                ) {
                    try (
                            RecordCursor dedupWrapper = new DedupCursor(factory.getMetadata(), cursor1, previewCursor, upsertKeyNames, isSkipMode);
                            RecordCursor actualCursor = factory2.getCursor(sqlExecutionContext)
                    ) {
                        try {
                            assertEquals(dedupWrapper, factory.getMetadata(), actualCursor, factory2.getMetadata(), false);
                        } catch (AssertionError e) {
                            try {
                                dedupWrapper.toTop();
                                actualCursor.toTop();
                                TestUtils.logCursors(log, dedupWrapper, factory.getMetadata(), actualCursor, factory2.getMetadata());
                            } catch (Throwable th) {
                                e.addSuppressed(th);
                            }
                            throw e;
                        }
                    }
                }
            }
        }
    }

    private void chooseUpsertKeys(RecordMetadata metadata, int dedupKeyCount, Rnd rnd, IntList upsertKeyIndexes) {
        upsertKeyIndexes.add(metadata.getTimestampIndex());
        int dedupKeys = dedupKeyCount > -1 ? dedupKeyCount : rnd.nextInt(metadata.getColumnCount() - 1);
        for (int i = 0; i < dedupKeys; i++) {
            int start = rnd.nextInt(metadata.getColumnCount());
            for (int c = 0; c < metadata.getColumnCount(); c++) {
                int col = (c + start) % metadata.getColumnCount();
                if (!upsertKeyIndexes.contains(col)) {
                    upsertKeyIndexes.add(col);
                    break;
                }
            }
        }
    }

    private void collectUpsertKeyNames(TableRecordMetadata metadata, IntList upsertKeys, ObjList<CharSequence> upsertKeyNames) {
        for (int i = 0; i < upsertKeys.size(); i++) {
            int columnType = metadata.getColumnType(upsertKeys.get(i));
            if (columnType > 0) {
                upsertKeyNames.add(metadata.getColumnName(upsertKeys.get(i)));
            }
        }
    }

    private void createEmptyTable(String tableName, String dedupOption, boolean createAsParquet) throws SqlException {
        String format = createAsParquet ? "FORMAT PARQUET " : "";
        execute("create table " + tableName + " (ts timestamp, commit int) timestamp(ts) partition by DAY " + format + "WAL " + dedupOption
                , sqlExecutionContext);
    }

    // Adds rows that repeat the timestamp, the dedup key, of an insert with random values in the other columns.
    // UPSERT keeps the row written last, so a duplicate goes before its original: earlier in the same transaction
    // or into the previous insert transaction. SKIP keeps the row written first, so a duplicate goes after its
    // original: later in the same transaction or into the next insert transaction. Either way, the table must end
    // up with the original rows.
    private ObjList<FuzzTransaction> duplicateInserts(ObjList<FuzzTransaction> transactions, Rnd rnd, boolean isSkipMode) {
        ObjList<FuzzTransaction> result = new ObjList<>();
        FuzzTransaction prevInsertTrans = null;
        ObjList<FuzzTransactionOperation> nextInsertDuplicates = new ObjList<>();

        for (int i = 0; i < transactions.size(); i++) {
            FuzzTransaction transaction = transactions.getQuick(i);

            if (!transaction.rollback && transaction.operationList.size() > 1) {
                int size = transaction.operationList.size();
                FuzzTransaction duplicateTrans = new FuzzTransaction();
                // SKIP: the originals of these duplicates are in the previous insert transaction
                duplicateTrans.operationList.addAll(nextInsertDuplicates);
                nextInsertDuplicates.clear();
                for (int op = 0; op < size; op++) {
                    int dupStep = Math.max(2, transaction.operationList.size() / (1 + rnd.nextInt(10)));
                    FuzzTransactionOperation operation = transaction.operationList.getQuick(op);
                    if (operation instanceof FuzzInsertOperation insertOperation && op % dupStep == 1) {
                        FuzzInsertOperation duplicate = new FuzzInsertOperation(
                                rnd.nextLong(),
                                rnd.nextLong(),
                                insertOperation.getTimestamp(),
                                rnd.nextDouble(),
                                rnd.nextDouble(),
                                rnd.nextDouble(),
                                insertOperation.getStrLen(),
                                insertOperation.getSymbols()
                        );
                        if (isSkipMode) {
                            duplicateTrans.operationList.add(operation);
                            if (rnd.nextBoolean()) {
                                nextInsertDuplicates.add(duplicate);
                            } else {
                                duplicateTrans.operationList.add(duplicate);
                            }
                            continue;
                        }
                        if (prevInsertTrans != null && rnd.nextBoolean()) {
                            prevInsertTrans.operationList.add(duplicate);
                        } else {
                            duplicateTrans.operationList.add(duplicate);
                        }
                    }
                    duplicateTrans.operationList.add(operation);
                }

                duplicateTrans.reopenTable = transaction.reopenTable;
                result.add(duplicateTrans);
                prevInsertTrans = duplicateTrans;
            } else {
                if (transaction.operationList.size() > 0) {
                    var operation = transaction.operationList.getQuick(0);
                    if (operation instanceof FuzzDropCreateTableOperation || operation instanceof FuzzTruncateTableOperation
                            || operation instanceof FuzzDropPartitionOperation) {
                        // the operation removes the originals, their duplicates must not land in an empty range
                        prevInsertTrans = null;
                        Misc.freeObjListAndClear(nextInsertDuplicates);
                    }
                }
                result.add(transaction);
            }
        }

        if (nextInsertDuplicates.size() > 0) {
            // SKIP: the duplicates of the last insert transaction go into a commit of their own
            FuzzTransaction duplicateTrans = new FuzzTransaction();
            duplicateTrans.operationList.addAll(nextInsertDuplicates);
            result.add(duplicateTrans);
        }
        return result;
    }

    private void generateInsertsTransactions(
            ObjList<FuzzTransaction> transactions,
            int commit,
            long fromTimestamp,
            long delta,
            int count,
            int rowsWithSameTimestamp,
            String[] symbols,
            Rnd rnd
    ) {
        generateInsertsTransactions(
                transactions,
                commit,
                fromTimestamp,
                delta,
                count,
                rowsWithSameTimestamp,
                symbols,
                rnd,
                ColumnType.SYMBOL
        );
    }

    private void generateInsertsTransactions(
            ObjList<FuzzTransaction> transactions,
            int commit,
            long fromTimestamp,
            long delta,
            int count,
            int rowsWithSameTimestamp,
            String[] symbols,
            Rnd rnd,
            int columnType
    ) {
        FuzzTransaction transaction = new FuzzTransaction();
        transactions.add(transaction);
        Utf8StringSink sink = new Utf8StringSink();
        for (int i = 0; i < count; i++) {
            for (int j = 0; j < rowsWithSameTimestamp; j++) {
                if (symbols != null && symbols.length > 0) {
                    for (int s = 0; s < symbols.length; s++) {
                        transaction.operationList.add(new FuzzStableInsertOperation(fromTimestamp, commit, symbols[s], columnType, sink));
                    }
                } else {
                    transaction.operationList.add(new FuzzStableInsertOperation(fromTimestamp, commit));
                }
            }
            fromTimestamp += delta;
        }
        if (rnd.nextBoolean()) {
            shuffle(transaction.operationList, rnd);
        }
    }

    private Rnd generateRandomAndProps() {
        Rnd rnd = fuzzer.generateRandom(io.questdb.test.AbstractCairoTest.LOG);
        setFuzzProperties(rnd);
        setRandomAppendPageSize(rnd);
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, String.valueOf(rnd.nextBoolean()));
        return rnd;
    }

    @SuppressWarnings("unused")
    private Rnd generateRandomAndProps(long s0, long s1) {
        Rnd rnd = fuzzer.generateRandom(io.questdb.test.AbstractCairoTest.LOG, s0, s1);
        setFuzzProperties(rnd);
        setRandomAppendPageSize(rnd);
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, String.valueOf(rnd.nextBoolean()));
        return rnd;
    }

    // True when the first row the where clause selects lies in a parquet partition.
    private boolean isFirstRowInParquetPartition(String tableName, String timestampColumnName, String where) throws SqlException {
        final long firstTs;
        try (
                RecordCursorFactory factory = select("select " + timestampColumnName + " from " + tableName + where + " limit 1");
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            if (!cursor.hasNext()) {
                return false;
            }
            firstTs = cursor.getRecord().getTimestamp(0);
        }
        try (TableReader reader = getReader(tableName)) {
            final int partitionIndex = reader.getTxFile().getPartitionIndex(firstTs);
            return partitionIndex > -1 && reader.getTxFile().isPartitionParquet(partitionIndex);
        }
    }

    private void maybeConvertToParquet(String tableName, boolean convertToParquet) {
        if (convertToParquet) {
            // convert to parquet, so we can test dedup with parquet
            try {
                execute("alter table " + tableName + " convert partition to parquet where ts >= 0");
                drainWalQueue();
            } catch (SqlException e) {
                Assert.fail("Failed to convert to parquet: " + e.getMessage());
            }
        }
    }

    // Returns a commit that repeats the dedup keys of some rows of the transaction, or null when it picks none.
    // The commit has to follow the transaction with no column change in between, see DuplicateFuzzInsertOperation.
    private FuzzTransaction newDuplicateCommit(
            FuzzTransaction transaction,
            Rnd rnd,
            IntHashSet upsertKeyIndexesMap,
            boolean isSkipMode
    ) {
        FuzzTransaction duplicateTrans = new FuzzTransaction();
        duplicateTrans.waitAllDone = transaction.waitAllDone;
        duplicateTrans.reopenTable = transaction.reopenTable;
        duplicateTrans.rollback = false;
        duplicateTrans.structureVersion = transaction.structureVersion;
        duplicateTrans.waitBarrierVersion = transaction.waitBarrierVersion;

        ObjList<FuzzTransactionOperation> txnList = transaction.operationList;
        int dupCount = rnd.nextInt(txnList.size() - 1) + 1;

        ObjList<FuzzTransactionOperation> newTxnList = duplicateTrans.operationList;
        int generateNonIdenticalCount = rnd.nextInt(2);

        for (int t = 0, n = txnList.size(); t < n && dupCount > 0; t++) {
            if (dupCount + rnd.nextInt(n - t) > (n - t - dupCount)) {
                // Add a duplicate operation
                FuzzInsertOperation operation = (FuzzInsertOperation) txnList.getQuick(t);

                // UPSERT: at most 1 row of the commit differs from its original, so the check whether the commit
                // carries the values the partition has must find that row. SKIP keeps the row written first, so
                // there every duplicate that writes a column outside the dedup keys differs from its original, and
                // the table must keep the original values.
                boolean generatedNonIdentical = isSkipMode || (generateNonIdenticalCount > 0 && rnd.nextBoolean());
                FuzzInsertOperation dup = new DuplicateFuzzInsertOperation(operation, upsertKeyIndexesMap, !generatedNonIdentical);
                if (generatedNonIdentical) {
                    generateNonIdenticalCount--;
                }

                newTxnList.add(dup);
                dupCount--;
            }
        }

        if (newTxnList.size() > 0) {
            shuffle(newTxnList, rnd);
            return duplicateTrans;
        }
        return null;
    }

    // The name txn of the partition of the table that starts at partitionLo
    private long getPartitionNameTxn(String tableName, long partitionLo) {
        try (TableReader reader = getReader(tableName)) {
            return reader.getTxFile().getPartitionNameTxnByPartitionTimestamp(partitionLo);
        }
    }

    // Whether the table has a Parquet partition that starts at partitionLo
    private boolean isParquetPartition(String tableName, long partitionLo) {
        try (TableReader reader = getReader(tableName)) {
            final int partitionIndex = reader.getPartitionIndexByTimestamp(partitionLo);
            return partitionIndex >= 0
                    && reader.getPartitionTimestampByIndex(partitionIndex) == partitionLo
                    && reader.getPartitionFormatFromMetadata(partitionIndex) == PartitionFormat.PARQUET;
        }
    }

    /**
     * Each parquet partition's timestamp and name txn: a rebuild that lands moves the name txn.
     */
    private String parquetPartitionNameTxns(String tableName) {
        final StringSink nameTxns = new StringSink();
        try (TableReader reader = getReader(tableName)) {
            final TxReader txFile = reader.getTxFile();
            for (int i = 0, n = txFile.getPartitionCount(); i < n; i++) {
                if (txFile.isPartitionParquet(i)) {
                    nameTxns.put(txFile.getPartitionTimestampByIndex(i)).put('.').put(txFile.getPartitionNameTxn(i)).put(',');
                }
            }
        }
        return nameTxns.toString();
    }

    private LongList parquetPartitionTimestamps(String tableName) {
        final LongList timestamps = new LongList();
        try (TableReader reader = getReader(tableName)) {
            final TxReader txFile = reader.getTxFile();
            for (int i = 0, n = txFile.getPartitionCount(); i < n; i++) {
                if (txFile.isPartitionParquet(i)) {
                    timestamps.add(txFile.getPartitionTimestampByIndex(i));
                }
            }
        }
        return timestamps;
    }

    // The timestamp of a random row of a random Parquet partition that is not the last partition of the table, or
    // LONG_NULL when the table has no such partition
    private long pickRowOfParquetPartitionBeforeLast(Rnd rnd, String tableName) throws SqlException {
        final LongList parquetPartitionTimestamps = new LongList();
        final LongList parquetPartitionRowCounts = new LongList();
        try (TableReader reader = getReader(tableName)) {
            for (int i = 0, n = reader.getPartitionCount() - 1; i < n; i++) {
                if (reader.getPartitionFormat(i) == PartitionFormat.PARQUET && reader.getPartitionRowCount(i) > 0) {
                    parquetPartitionTimestamps.add(reader.getPartitionTimestampByIndex(i));
                    parquetPartitionRowCounts.add(reader.getPartitionRowCount(i));
                }
            }
        }
        if (parquetPartitionTimestamps.size() == 0) {
            return Numbers.LONG_NULL;
        }
        final int partition = rnd.nextInt(parquetPartitionTimestamps.size());
        final long partitionLo = parquetPartitionTimestamps.getQuick(partition);
        final long row = rnd.nextLong(parquetPartitionRowCounts.getQuick(partition));
        try (
                RecordCursorFactory factory = select("select ts from " + tableName + " where ts >= " + partitionLo + " and ts < " + (partitionLo + Micros.DAY_MICROS));
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            for (long r = 0; cursor.hasNext(); r++) {
                if (r == row) {
                    return cursor.getRecord().getTimestamp(0);
                }
            }
        }
        throw new AssertionError("partition has fewer rows than its row count [partition=" + partitionLo + ", row=" + row + ']');
    }

    private long readLong(String sql) throws SqlException {
        try (
                RecordCursorFactory factory = select(sql);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            Assert.assertTrue(cursor.hasNext());
            return cursor.getRecord().getLong(0);
        }
    }

    /**
     * Half the runs ask the compaction job to convert random partitions to parquet while WAL apply lands between a
     * conversion's build and its swap; the caller turns the requests on for the upserts, so a swap that installs a
     * build the upserts overwrote fails the assertions. Merge-append is already randomized per run by
     * {@link #generateRandomAndProps()}: with merge-append off (the production default), an upsert into an older
     * partition splits it, and a squash puts the split back in place, keeping the name txn and the row count the
     * build saw. Half the time a small prefix splits the partition and the squash runs in the commit that split it.
     *
     * @return the per-apply-step request probability, 0 for a run without requests
     */
    private double randomParquetConversionRequestProb(Rnd rnd) {
        if (!rnd.nextBoolean()) {
            return 0.0;
        }
        if (rnd.nextBoolean()) {
            // These partitions hold a few hundred rows: a split needs a prefix of a few rows, and squashes at once,
            // in the commit that made it.
            setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 1 + rnd.nextInt(512));
            setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_HOT_COMMITS, 0);
            setProperty(PropertyKey.CAIRO_O3_PARTITION_MAX_SPLITS, 1);
        }
        return 0.5 + 0.5 * rnd.nextDouble();
    }

    private CharSequence readStrValue(Record rec, int colType) {
        return switch (colType) {
            case ColumnType.SYMBOL -> rec.getSymA(2);
            case ColumnType.STRING -> rec.getStrA(2);
            case ColumnType.VARCHAR -> Utf8s.toString(rec.getVarcharA(2));
            default -> throw new IllegalArgumentException();
        };
    }

    /**
     * Copies rows of the reference table, which has every written row, into the dedup table. UPSERT keeps the
     * last copy of a key, which is the row the table already has. SKIP drops every copy, including those that
     * differ from the kept row outside the dedup keys. Either way, no partition gets rewritten. Returns how many
     * inserts start in a parquet partition, each of which takes a dedup no-op there.
     */
    private int reinsertWrittenRows(
            Rnd rnd,
            String tableNameDedup,
            String tableNameReference,
            String timestampColumnName
    ) throws SqlException {
        execute("ALTER TABLE \"" + tableNameDedup + "\" SQUASH PARTITIONS", sqlExecutionContext);
        drainWalQueue();

        LOG.info().$("Re-inserting written rows into table ").$(tableNameDedup).$();
        TableToken tt = engine.verifyTableName(tableNameDedup);
        String partitions = readTxnToString(tt, false, true, true, false);
        int inserts = 2 + rnd.nextInt(10);
        long minTs, maxTs;
        TimestampDriver driver;
        try (TableReader reader = getReader(tableNameDedup)) {
            if (reader.size() == 0) {
                return 0;
            }
            minTs = reader.getMinTimestamp();
            maxTs = reader.getMaxTimestamp();
            driver = ColumnType.getTimestampDriver(reader.getMetadata().getTimestampType());
        }

        StringSink fromTsSink = new StringSink();
        StringSink toTsSink = new StringSink();
        int parquetInserts = 0;
        for (int i = 0; i < inserts; i++) {
            // maxTs > minTs condition prevents arithmetic exception thrown from rnd.nextLong() when maxTs = minTs
            long fromTs = minTs + (maxTs > minTs ? rnd.nextLong(maxTs - minTs) : 0);
            long toTs = (long) (fromTs + driver.fromDays(1) * Math.pow(1.2, rnd.nextDouble()));
            fromTsSink.clear();
            driver.append(fromTsSink, fromTs);
            toTsSink.clear();
            driver.append(toTsSink, toTs);

            String where = " where " + timestampColumnName + " >= '" + fromTsSink + "' and ts < '" + toTsSink + "'";
            // no LIMIT: it could cut the rows of one key and leave UPSERT with a row that is not the last
            String insertSql = "insert into " + tableNameDedup + " select * from " + tableNameReference + where;

            // the table holds the keys of the reference table, so its rows tell the partition the insert starts in
            if (isFirstRowInParquetPartition(tableNameDedup, timestampColumnName, where)) {
                parquetInserts++;
            }
            execute(insertSql);
        }
        drainWalQueue();

        Assert.assertFalse("table should not be suspended", engine.getTableSequencerAPI().getTxnTracker(tt).isSuspended());
        String partitionsAfter = readTxnToString(tt, false, true, true, false);
        Assert.assertEquals("partitions should be not rewritten", partitions, partitionsAfter);
        return parquetInserts;
    }

    // Adds BYTE w, a column without a NULL value, whose top then spans every stored row, and appends rows with values
    // in w to the day that starts at dayLo. Then resends every row of the day up to a random appended row unchanged,
    // which ends the tops of w and b, together with the last row of the day with another commit value, as a client
    // that resends a window with an update at its end. The merge writes 0 over the NULLs of w and b in the row
    // groups of the stored rows, as native materializes the tops, and may leave the row groups of the appended rows
    // as stored. The window covers every stored row of the day, so that no row group under an ended top stays out of
    // the merge. The table must match its twin, also once w changes type to INT, which reads a NULL left in w as NULL.
    // When the day is a Parquet partition, half the runs append more than three row groups of rows and resend every
    // appended row but the changed one: whether the append extends the small last row group of the stored rows, whose
    // merge splits into chunks of at most 1.5 row groups, or adds row groups of its own, a row group of appended rows
    // only lies before the one of the changed row. Its MERGE reproduces it as stored and holds no NULL, so an update
    // in place writes fewer rows than the day holds.
    private void replayDayThenChange(Rnd rnd, String tableName, String twinTableName, long dayLo) throws SqlException {
        for (String t : new String[]{tableName, twinTableName}) {
            execute("alter table " + t + " add column w byte", sqlExecutionContext);
        }
        drainWalQueue();
        final TableToken tableToken = engine.verifyTableName(tableName);
        final TableToken twinToken = engine.verifyTableName(twinTableName);
        final String dayFilter = "ts >= " + dayLo + " and ts < " + (dayLo + Micros.DAY_MICROS);
        long dayMin = Numbers.LONG_NULL;
        long dayMax = Numbers.LONG_NULL;
        try (
                RecordCursorFactory factory = select("select min(ts), max(ts) from " + tableName + " where " + dayFilter);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            if (cursor.hasNext()) {
                dayMin = cursor.getRecord().getTimestamp(0);
                dayMax = cursor.getRecord().getTimestamp(1);
            }
        }
        final long room = dayLo + Micros.DAY_MICROS - 1 - dayMax;
        if (dayMin == Numbers.LONG_NULL || room < 1) {
            return;
        }
        final int rowGroupSize = configuration.getPartitionEncoderParquetRowGroupSize();
        // whether the merge of the window leaves a row group of appended rows as stored, see above
        final boolean isUnchangedRowGroupExpected = isParquetPartition(tableName, dayLo) && room > 3L * rowGroupSize && rnd.nextBoolean();
        final int appendCount = isUnchangedRowGroupExpected
                ? (int) Math.min(3L * rowGroupSize + 1 + rnd.nextInt(64), room)
                : (int) Math.min(1 + rnd.nextInt(64), room);
        final long step = Math.max(1, room / (appendCount + 1));
        for (String t : new String[]{tableName, twinTableName}) {
            execute("insert into " + t + " (ts, commit, s, b, w) select (" + dayMax + " + x * " + step + ")::timestamp"
                    + ", x::int, null, (x % 100)::byte, (x % 100)::byte from long_sequence(" + appendCount + ")");
        }
        drainWalQueue();
        final long changedTs = dayMax + appendCount * step;
        // the last row of the window: the last stored row or an appended row before the last one
        final long windowHi = dayMax + (isUnchangedRowGroupExpected ? appendCount - 1 : rnd.nextInt(appendCount)) * step;
        LOG.info().$("replaying a day with a change [table=").$(tableName)
                .$(", lo=").$ts(dayMin).$(", hi=").$ts(windowHi).$(", changed=").$ts(changedTs)
                .$(", appended=").$(appendCount).$(", rowGroupSize=").$(rowGroupSize).I$();
        final long dayRowCount = readLong("select count() from " + tableName + " where " + dayFilter);
        final long dayNameTxn = getPartitionNameTxn(tableName, dayLo);
        long writtenRows = 0;
        for (String t : new String[]{tableName, twinTableName}) {
            final long writtenRowsBefore = engine.getMetrics().tableWriterMetrics().getPhysicallyWrittenRows();
            execute("insert into " + t + " select * from ("
                    + "select ts, commit, s, b, w from " + t + " where ts >= " + dayMin + " and ts <= " + windowHi
                    + " union all select ts, case when commit = 1 then 2 else 1 end commit, s, b, w from " + t
                    + " where ts = " + changedTs + ")");
            // the tables apply one at a time, so that the rows the table writes count apart from those of the twin
            drainWalQueue();
            if (t.equals(tableName)) {
                writtenRows = engine.getMetrics().tableWriterMetrics().getPhysicallyWrittenRows() - writtenRowsBefore;
            }
        }
        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(twinToken));
        Assert.assertEquals(dayRowCount, readLong("select count() from " + tableName + " where " + dayFilter));
        // a rewrite, which moves the partition to a new name txn, copies every row group it does not merge
        if (isUnchangedRowGroupExpected && getPartitionNameTxn(tableName, dayLo) == dayNameTxn) {
            LOG.info().$("replayed a day in place [table=").$(tableName).$(", writtenRows=").$(writtenRows)
                    .$(", dayRows=").$(dayRowCount).I$();
            Assert.assertTrue(
                    "the merge must leave a row group of appended rows as stored [writtenRows=" + writtenRows
                            + ", dayRows=" + dayRowCount + ']',
                    writtenRows < dayRowCount
            );
        }
        assertSqlCursors(twinTableName, tableName);
        for (String t : new String[]{tableName, twinTableName}) {
            execute("alter table " + t + " alter column w type int", sqlExecutionContext);
        }
        drainWalQueue();
        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(twinToken));
        assertSqlCursors(twinTableName, tableName);
    }

    // Switches the table and its native twin to UPSERT and resends stored rows unchanged, as an at-least-once
    // client does after a reconnect: first rows of a random interval, which every partition keeps as it is, then
    // the rows of a day up to its last row together with a new row 1us after it, which appends to the partition of
    // that day. The rows of the first batch hold NULL in s and b, as their column tops read. When the table has a
    // Parquet partition before the last one, the interval starts at a row of such a partition, and the append goes
    // into it: an identical replay leaves the Parquet file as it is and the append keeps the top of b. Last, it
    // resends the rows of that day with a change, see replayDayThenChange().
    private void replayStoredRows(Rnd rnd, String tableName, String twinTableName, boolean isParquetReplayExpected) throws SqlException {
        for (String t : new String[]{tableName, twinTableName}) {
            execute("alter table " + t + " dedup upsert keys(ts)", sqlExecutionContext);
            // The writer may compact a composite partition or squash split ones after any commit, the replay's
            // too, and that moves name txns and the column version in _txn even for partitions the commit never
            // wrote to. SQUASH PARTITIONS does both up front, so _txn moves only if the replay rewrites a partition.
            execute("alter table " + t + " squash partitions", sqlExecutionContext);
        }
        drainWalQueue();
        final TableToken tableToken = engine.verifyTableName(tableName);
        final TableToken twinToken = engine.verifyTableName(twinTableName);
        final long minTs, maxTs;
        try (TableReader reader = getReader(tableName)) {
            if (reader.size() == 0) {
                return;
            }
            minTs = reader.getMinTimestamp();
            maxTs = reader.getMaxTimestamp();
        }

        final long parquetRowTs = pickRowOfParquetPartitionBeforeLast(rnd, tableName);
        Assert.assertTrue(
                "no Parquet partition before the last one to replay into",
                !isParquetReplayExpected || parquetRowTs != Numbers.LONG_NULL
        );
        final long replayLo = parquetRowTs != Numbers.LONG_NULL
                ? parquetRowTs
                : minTs + (maxTs > minTs ? rnd.nextLong(maxTs - minTs) : 0);
        final long replayHi = replayLo + rnd.nextLong(Micros.DAY_MICROS);
        LOG.info().$("replaying stored rows [table=").$(tableName).$(", lo=").$ts(replayLo).$(", hi=").$ts(replayHi).I$();
        final String replayCountSql = "select count() from " + tableName + " where ts >= " + replayLo + " and ts <= " + replayHi;
        final long replayRowCount = readLong(replayCountSql);
        Assert.assertTrue(
                "the replay must resend rows of the Parquet partition",
                parquetRowTs == Numbers.LONG_NULL || replayRowCount > 0
        );
        final String partitions = readTxnToString(tableToken, false, true, true, true);
        final String twinPartitions = readTxnToString(twinToken, false, true, true, true);
        for (String t : new String[]{tableName, twinTableName}) {
            execute("insert into " + t + " select * from " + t + " where ts >= " + replayLo + " and ts <= " + replayHi);
        }
        drainWalQueue();
        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
        Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(twinToken));
        Assert.assertEquals(twinPartitions, readTxnToString(twinToken, false, true, true, true));
        Assert.assertEquals(partitions, readTxnToString(tableToken, false, true, true, true));
        Assert.assertEquals(replayRowCount, readLong(replayCountSql));

        // the last row of the day of replayLo, the new row goes 1us after it when that is still the same day
        final long dayLo = Micros.floorDD(replayLo);
        long dayMax = Long.MIN_VALUE;
        try (
                RecordCursorFactory factory = select("select max(ts) from " + tableName + " where ts >= " + dayLo + " and ts < " + (dayLo + Micros.DAY_MICROS));
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            if (cursor.hasNext()) {
                dayMax = cursor.getRecord().getTimestamp(0);
            }
        }
        final boolean isAppend = dayMax != Numbers.LONG_NULL && dayMax != Long.MIN_VALUE && dayMax + 1 < dayLo + Micros.DAY_MICROS;
        Assert.assertTrue("the Parquet partition must take the append", parquetRowTs == Numbers.LONG_NULL || isAppend);
        if (isAppend) {
            final long appendLo = Math.max(dayLo, dayMax - rnd.nextLong(Micros.DAY_MICROS));
            LOG.info().$("replaying stored rows with an append [table=").$(tableName).$(", lo=").$ts(appendLo).$(", dayMax=").$ts(dayMax).I$();
            for (String t : new String[]{tableName, twinTableName}) {
                execute("insert into " + t + " select * from ("
                        + "select ts, commit, s, b from " + t + " where ts >= " + appendLo + " and ts <= " + dayMax
                        + " union all select ts + 1 ts, commit, s, b from " + t + " where ts = " + dayMax + ")");
            }
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(tableToken));
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(twinToken));
        }

        replayDayThenChange(rnd, tableName, twinTableName, dayLo);
    }

    private void runDedupWithRandomShiftWithColumnTop(boolean isParquetForced) throws Exception {
        assertMemoryLeak(() -> {
            ObjList<FuzzTransaction> transactions = new ObjList<>();
            Rnd rnd = generateRandomAndProps();
            // Disable WAL lag and multi-transaction WAL apply blocks so the native twin and Parquet table
            // (which never uses WAL lag) commit the same transaction boundaries and agree on column-top preservation.
            setProperty(PropertyKey.CAIRO_WAL_MAX_LAG_SIZE, 0);
            setProperty(PropertyKey.CAIRO_WAL_APPLY_BLOCK_SIZE, 0);
            // A requested conversion needs a native partition to convert.
            final double conversionRequestProb = isParquetForced ? 0 : randomParquetConversionRequestProb(rnd);
            boolean createAsParquet = isParquetForced || (conversionRequestProb == 0 && rnd.nextBoolean());
            boolean convertToParquet = conversionRequestProb == 0 && !createAsParquet && rnd.nextBoolean();

            boolean isSkipMode = rnd.nextBoolean();

            String tableName = getTestName();
            createEmptyTable(tableName, "DEDUP " + dedupModeSql(isSkipMode) + " keys(ts)", createAsParquet);
            // the native twin takes the same commits, see assertByteColumnTopMatchesTwin()
            String twinTableName = tableName + "_native";
            createEmptyTable(twinTableName, "DEDUP " + dedupModeSql(isSkipMode) + " keys(ts)", false);
            Rnd twinRnd = new Rnd();

            long initialDelta = Micros.MINUTE_MICROS * 15;
            int initialCount = 2 * 24 * 5;
            node1.setProperty(PropertyKey.CAIRO_DEFAULT_SYMBOL_INDEX_TYPE, TestUtils.randomSymbolIndexTypeName(rnd));
            generateInsertsTransactions(
                    transactions,
                    1,
                    parseFloorPartialTimestamp("2020-02-24T04:30"),
                    initialDelta,
                    initialCount,
                    1 + rnd.nextInt(1),
                    null,
                    rnd
            );

            int strLen = 4 + rnd.nextInt(20);
            String[] symbols = generateSymbols(rnd, 20, strLen, tableName);

            applyWal(transactions, tableName, 1, rnd);
            applyWal(transactions, twinTableName, 1, twinRnd);
            ObjHashSet<String> firstBatchKeys = collectDedupKeys(transactions, false);
            transactions.clear();

            for (String t : new String[]{tableName, twinTableName}) {
                execute("alter table " + t + " add s symbol index", sqlExecutionContext);
                // a column without a NULL value: the rows of the first batch read NULL only through its top
                execute("alter table " + t + " add b byte", sqlExecutionContext);
            }

            double deltaMultiplier = rnd.nextBoolean() ? (1 << rnd.nextInt(4)) : 1.0 / (1 << rnd.nextInt(4));
            long delta = (long) (initialDelta * deltaMultiplier);
            long shift = (-100 + rnd.nextLong((long) (initialCount / deltaMultiplier + 150))) * delta;
            long from = parseFloorPartialTimestamp("2020-02-24") + shift;
            int count = rnd.nextInt((int) (initialCount / deltaMultiplier + 1) * 2);
            int rowsWithSameTimestamp = 1 + rnd.nextInt(2);

            generateInsertsTransactions(
                    transactions,
                    2,
                    from,
                    delta,
                    count,
                    rowsWithSameTimestamp,
                    symbols,
                    rnd
            );

            maybeConvertToParquet(tableName, convertToParquet);
            splitTransactionInserts(transactions, 1 + rnd.nextInt(3), rnd);
            fuzzer.setParquetConversionRequestProb(conversionRequestProb);
            // The commits of the second batch start at from: the partition they split.
            fuzzer.setParquetConversionRequestHint(from);
            // ts is the only dedup key, the rows of one timestamp differ in the s column
            CommitOracle oracle = applyWithDedupModeSwitch(rnd, tableName, twinTableName, twinRnd, "ts", false, isSkipMode, transactions, firstBatchKeys);
            validateNoTimestampDuplicates(tableName, from, delta, count, null, 1, ColumnType.NULL, oracle);
            replayStoredRows(rnd, tableName, twinTableName, createAsParquet);
            assertByteColumnTopMatchesTwin(tableName, twinTableName);
        });
    }

    private void runDedupWithShiftAndStep(
            Rnd rnd,
            String tableName,
            int colType,
            boolean convertToParquet,
            boolean isSkipMode,
            double conversionRequestProb
    ) throws SqlException {
        ObjList<FuzzTransaction> transactions = new ObjList<>();
        try {
            long initialDelta = Micros.MINUTE_MICROS * 15;
            int rndCount = rnd.nextInt(10);
            int strLen = 4 + rnd.nextInt(20);
            List<String> distinctSymbols = Arrays
                    .stream(generateSymbols(rnd, 1 + rndCount, strLen, tableName))
                    .distinct()
                    .toList();
            String[] symbols = new String[distinctSymbols.size()];
            distinctSymbols.toArray(symbols);
            String[] initialSymbols = symbols.length == 1
                    ? symbols
                    : Arrays.copyOf(symbols, 1 + rnd.nextInt(symbols.length - 1));
            int initialDuplicates = 1 + rnd.nextInt(1);

            generateInsertsTransactions(
                    transactions,
                    1,
                    parseFloorPartialTimestamp("2020-02-24T04:30"),
                    initialDelta,
                    4 * 24 * 5,
                    initialDuplicates,
                    initialSymbols,
                    rnd,
                    colType
            );

            int transactionCount = 1 + rnd.nextInt(3);
            splitTransactionInserts(transactions, transactionCount, rnd);
            applyWal(transactions, tableName, 1, rnd);
            maybeConvertToParquet(tableName, convertToParquet);

            ObjHashSet<String> firstBatchKeys = collectDedupKeys(transactions, true);
            transactions.clear();
            long shift = rnd.nextLong(4 * 24 * 5) * Micros.MINUTE_MICROS * 15 +
                    rnd.nextLong(15) * Micros.MINUTE_MICROS;
            long from = parseFloorPartialTimestamp("2020-02-24") + shift;
            long delta = Micros.MINUTE_MICROS;
            int count = rnd.nextInt(48) * 60;
            int rowsWithSameTimestamp = 1 + rnd.nextInt(2);
            generateInsertsTransactions(
                    transactions,
                    2,
                    from,
                    delta,
                    count,
                    rowsWithSameTimestamp,
                    symbols,
                    rnd,
                    colType
            );

            transactionCount = 1 + rnd.nextInt(3);
            splitTransactionInserts(transactions, transactionCount, rnd);
            fuzzer.setParquetConversionRequestProb(conversionRequestProb);
            // The commits of the second batch start at from: the partition they split.
            fuzzer.setParquetConversionRequestHint(from);
            CommitOracle oracle = applyWithDedupModeSwitch(rnd, tableName, "ts, s", true, isSkipMode, transactions, firstBatchKeys);

            validateNoTimestampDuplicates(tableName, from, delta, count, symbols, 1, colType, oracle);
        } finally {
            Misc.freeObjListAndClear(transactions);
        }
    }

    private void runFuzzWithRandomColsDedup(
            Rnd rnd,
            int dedupKeys,
            boolean createAsParquet,
            boolean convertToParquet,
            boolean isSkipMode
    ) throws Exception {
        runFuzzWithRandomColsDedup(rnd, dedupKeys, createAsParquet, convertToParquet, isSkipMode, false);
    }

    private void runFuzzWithRandomColsDedup(
            Rnd rnd,
            int dedupKeys,
            boolean createAsParquet,
            boolean convertToParquet,
            boolean isSkipMode,
            boolean allEqualTimestamps
    ) throws Exception {
        assertMemoryLeak(() -> {
            String tableNameBase = getTestName();
            String tableNameDedup = tableNameBase + "_wal";
            String tableNameWalNoDedup = tableNameBase + "_nodedup";

            // The reference table stays native, see DedupCursor. A parquet replace or dedup bug
            // that hit both tables would cancel out in the compare, too.
            setCreateWalAsParquet(false);
            fuzzer.createInitialTableWal(tableNameWalNoDedup);
            setCreateWalAsParquet(createAsParquet);
            fuzzer.createInitialTableWal(tableNameDedup);

            // Add long256 type to have to be a chance of a dedup key
            execute("alter table " + tableNameDedup + " add column col256 long256");
            execute("alter table " + tableNameWalNoDedup + " add column col256 long256");

            drainWalQueue();
            if (convertToParquet) {
                // The initial rows start at 2022-02-24 and the transactions straddle the end of that
                // day, so its partition is the last one and CONVERT would skip it. A row on a later
                // day, in both tables, makes it convertible. CONVERT runs after the ADD COLUMN, so
                // the files hold every column and an O3 merge can update them in place.
                execute("insert into " + tableNameDedup + " (ts) values ('2022-02-27T12:00:00.000000Z')");
                execute("insert into " + tableNameWalNoDedup + " (ts) values ('2022-02-27T12:00:00.000000Z')");
                drainWalQueue();
                maybeConvertToParquet(tableNameDedup, true);
            }
            if (createAsParquet || convertToParquet) {
                setRndParquetRewriteGate(rnd);
            }
            final O3ParquetPathCounts counts = new O3ParquetPathCounts();

            ObjList<FuzzTransaction> transactions = null;
            IntList upsertKeyIndexes = new IntList();
            String comaSeparatedUpsertCols;
            String timestampColumnName;

            try {

                try (
                        TableReader reader = getReader(tableNameWalNoDedup);
                        TableRecordMetadata sequencerMetadata = engine.getSequencerMetadata(reader.getTableToken())
                ) {
                    TableReaderMetadata readerMetadata = reader.getMetadata();
                    chooseUpsertKeys(readerMetadata, dedupKeys, rnd, upsertKeyIndexes);
                    timestampColumnName = readerMetadata.getColumnName(readerMetadata.getTimestampIndex());

                    long start = MicrosTimestampDriver.floor("2022-02-24T23:59:59");
                    long end = start + 2 * Micros.SECOND_MICROS;
                    transactions = generateSet(rnd, sequencerMetadata, readerMetadata, start, end, tableNameWalNoDedup);
                    // without an insert commit, the run writes no duplicates for the dedup to resolve
                    for (int attempt = 0; attempt < 10 && !hasInsertCommit(transactions); attempt++) {
                        Misc.freeObjListAndClear(transactions);
                        transactions = generateSet(rnd, sequencerMetadata, readerMetadata, start, end, tableNameWalNoDedup);
                    }
                    if (allEqualTimestamps) {
                        long fixedTs = ColumnType.getTimestampDriver(readerMetadata.getTimestampType()).fromMicros(start);
                        pinAllInsertTimestamps(transactions, fixedTs);
                    }
                    comaSeparatedUpsertCols = toCommaSeparatedString(readerMetadata, upsertKeyIndexes);
                }
                String alterStatement = String.format(
                        "alter table %s dedup %s keys(%s)",
                        tableNameDedup,
                        dedupModeSql(isSkipMode),
                        comaSeparatedUpsertCols
                );
                LOG.info().$("enabling dedup: ").$(alterStatement).$();
                execute(alterStatement);

                setupWriterJobs();
                sharedWorkerPool.start(LOG);

                try {
                    addDuplicates(transactions, rnd, upsertKeyIndexes, isSkipMode);
                    applyWal(transactions, tableNameWalNoDedup, 1, new Rnd(rnd.nextLong(), rnd.nextLong()));
                    applyWal(transactions, tableNameDedup, 1 + rnd.nextInt(4), rnd);

                    String renamedUpsertKeys;
                    ObjList<CharSequence> upsertKeyNames = new ObjList<>();
                    try (TableWriter writer = getWriter(tableNameDedup)) {
                        collectUpsertKeyNames(writer.getMetadata(), upsertKeyIndexes, upsertKeyNames);
                        renamedUpsertKeys = toCommaSeparatedStringDebug(writer.getMetadata(), upsertKeyIndexes);
                    }

                    LOG.info().$("asserting no dups on keys: ").$(renamedUpsertKeys).$();
                    assertSqlCursorsNoDups(
                            tableNameWalNoDedup,
                            upsertKeyNames,
                            tableNameDedup,
                            isSkipMode
                    );

                    fuzzer.assertCounts(tableNameDedup, timestampColumnName);
                    fuzzer.assertStringColDensity(tableNameDedup);
                    fuzzer.assertNoExcessColumnFileSlack(tableNameDedup);
                    if (allEqualTimestamps) {
                        try (TableReader reader = getReader(tableNameDedup)) {
                            Assert.assertTrue("expected at most 1 partition", reader.getPartitionCount() <= 1);
                            if (reader.size() > 0) {
                                Assert.assertEquals("all rows must share one timestamp", reader.getMinTimestamp(), reader.getMaxTimestamp());
                            }
                        }
                    }

                    counts.log(LOG, getTestName());

                    // Re-insert every written row of random intervals, duplicates included, into the table with
                    // dedup enabled. The rows go in commit order, so the dedup must keep the same rows as before.
                    final O3ParquetPathCounts reinsertCounts = new O3ParquetPathCounts();
                    final int parquetInserts = reinsertWrittenRows(
                            rnd,
                            tableNameDedup,
                            tableNameWalNoDedup,
                            timestampColumnName
                    );
                    reinsertCounts.log(LOG, getTestName());
                    if (parquetInserts > 0) {
                        // a re-insert whose rows start in a parquet partition must leave it as it is through
                        // the dedup no-op there, not merge it or leave it untouched by chance
                        Assert.assertTrue(
                                "re-inserts reached " + parquetInserts + " parquet partition(s) without the dedup no-op: " + reinsertCounts,
                                reinsertCounts.getDedupIdentical() > 0
                        );
                    }
                    assertSqlCursorsNoDups(
                            tableNameWalNoDedup,
                            upsertKeyNames,
                            tableNameDedup,
                            isSkipMode
                    );
                    // The no-op leaves each partition's covering index as the last real change built it.
                    fuzzer.assertCoveredValuesMatchUnindexed(tableNameDedup);
                    fuzzer.assertNoExcessColumnFileSlack(tableNameDedup);

                } finally {
                    haltWorkerPool();
                }
            } finally {
                Misc.freeObjListAndClear(transactions);
            }
        });
    }

    private static void pinAllInsertTimestamps(ObjList<FuzzTransaction> transactions, long fixedTs) {
        for (int i = 0, n = transactions.size(); i < n; i++) {
            ObjList<FuzzTransactionOperation> ops = transactions.getQuick(i).operationList;
            for (int j = 0, m = ops.size(); j < m; j++) {
                FuzzTransactionOperation op = ops.getQuick(j);
                if (op instanceof FuzzInsertOperation insertOp) {
                    ops.setQuick(j, new FuzzInsertOperation(insertOp, fixedTs));
                }
            }
        }
    }

    private void runFuzzWithRepeatDedup(Rnd rnd, boolean convertToParquet, boolean isSkipMode, double conversionRequestProb) throws Exception {
        assertMemoryLeak(() -> {
            String tableNameBase = getTestName();
            String tableNameDedup = tableNameBase + "_wal";
            String tableNameNoWal = tableNameBase + "_nonwal";

            TableToken dedupTt = fuzzer.createInitialTableWal(tableNameDedup);
            maybeConvertToParquet(tableNameDedup, convertToParquet);
            fuzzer.createInitialTableNonWal(tableNameNoWal, null);

            String timestampColumnName;
            try (TableRecordMetadata meta = engine.getSequencerMetadata(dedupTt)) {
                timestampColumnName = meta.getColumnName(meta.getTimestampIndex());
            }

            long start = fuzzer.getTransactionStartMicros();
            long end = start + fuzzer.partitionCount * fuzzer.getPartitionDurationMicros();
            ObjList<FuzzTransaction> transactions = fuzzer.generateTransactions(tableNameDedup, rnd, start, end);

            try {
                long initialMinTs, initialMaxTs;
                try (TableReader reader = getReader(tableNameNoWal)) {
                    initialMinTs = reader.getMinTimestamp();
                    initialMaxTs = reader.getMaxTimestamp();
                }

                final int dedupMode = isSkipMode ? TableUtils.DEDUP_MODE_SKIP : TableUtils.DEDUP_MODE_UPSERT;
                // initial rows are 1 second / partitions-per-day apart, see FuzzRunner.createInitialTable()
                long initialStep = ColumnType.getTimestampDriver(fuzzer.getTimestampType()).fromSeconds(1) / fuzzer.getPartitionsPerDay();
                transactions = uniqueInserts(transactions, initialMinTs, initialMaxTs, initialStep, dedupMode);
                setupWriterJobs();
                sharedWorkerPool.start(LOG);

                try {
                    fuzzer.applyNonWal(transactions, tableNameNoWal, rnd);

                    ObjList<FuzzTransaction> transactionsWithDups = duplicateInserts(transactions, rnd, isSkipMode);
                    try {
                        LOG.info().$("enabling dedup [table=").$(tableNameDedup).$(", mode=").$(dedupModeSql(isSkipMode)).I$();
                        execute("alter table " + tableNameDedup + " dedup " + dedupModeSql(isSkipMode) + " keys(ts)", sqlExecutionContext);
                        fuzzer.setParquetConversionRequestProb(conversionRequestProb);
                        applyWal(transactionsWithDups, tableNameDedup, 1 + rnd.nextInt(4), rnd);

                        String limit = "";
                        TestUtils.assertSqlCursors(engine, sqlExecutionContext, tableNameNoWal + limit, tableNameDedup + limit, LOG);
                        fuzzer.assertRandomIndexes(tableNameNoWal, tableNameDedup, rnd);
                        // assert table count() values
                        fuzzer.assertCounts(tableNameDedup, timestampColumnName);
                        fuzzer.assertCounts(tableNameNoWal, timestampColumnName);
                        fuzzer.assertStringColDensity(tableNameDedup);
                        fuzzer.assertNoExcessColumnFileSlack(tableNameDedup);
                    } finally {
                        Misc.freeObjListAndClear(transactionsWithDups);
                    }
                } finally {
                    haltWorkerPool();
                }
            } finally {
                Misc.freeObjListAndClear(transactions);
            }
        });
    }

    private void shuffle(ObjList<FuzzTransactionOperation> operationList, Rnd rnd) {
        for (int i = operationList.size(); i > 1; i--) {
            swap(operationList, i - 1, rnd.nextInt(i));
        }
    }

    private void splitTransactionInserts(ObjList<FuzzTransaction> transactions, int count, Rnd rnd) {
        if (count > 1) {
            ObjList<FuzzTransactionOperation> operationList = transactions.get(0).operationList;

            if (operationList.size() > 0) {
                int[] sizes = new int[count];
                for (int i = 0; i < count - 1; i++) {
                    sizes[i] = rnd.nextInt(1 + rnd.nextInt(operationList.size()));
                }
                sizes[count - 1] = operationList.size();
                Arrays.sort(sizes);

                for (int i = count - 1; i > 0; i--) {
                    int chunkSize = sizes[i] - sizes[i - 1];
                    FuzzTransaction transaction = new FuzzTransaction();
                    transaction.operationList.addAll(operationList, operationList.size() - chunkSize, operationList.size());
                    operationList.setPos(operationList.size() - chunkSize);
                    transactions.insert(0, 1, transaction);
                }
            }
        }
    }

    private void swap(ObjList<FuzzTransactionOperation> operationList, int i, int j) {
        FuzzTransactionOperation tmp = operationList.getQuick(i);
        operationList.setQuick(i, operationList.getQuick(j));
        operationList.setQuick(j, tmp);
    }

    private void testDedupWithRandomShiftAndStepAndColumnTops(
            Rnd rnd,
            short columType,
            String tableName,
            boolean convertToParquet
    ) throws SqlException {
        ObjList<FuzzTransaction> transactions = new ObjList<>();
        try {
            long initialDelta = Micros.MINUTE_MICROS * 15;

            int initialDuplicates = 1 + rnd.nextInt(1);
            long startTimestamp = parseFloorPartialTimestamp("2020-02-24T04:30");
            int startCount = rnd.nextInt(24 * 60 / 15 * 10);
            generateInsertsTransactions(
                    transactions,
                    1,
                    startTimestamp,
                    initialDelta,
                    startCount,
                    initialDuplicates,
                    null,
                    rnd,
                    columType
            );
            long maxTimestamp = startTimestamp + startCount * initialDelta;
            LOG.info().$("adding rows with commit = 1 from=").$ts(startTimestamp).$(", to=").$ts(maxTimestamp).$();

            int transactionCount = 1 + rnd.nextInt(3);
            splitTransactionInserts(transactions, transactionCount, rnd);
            applyWal(transactions, tableName, 1, rnd);
            // Parquet partitions miss the s column, which the dedup compares as a column top
            maybeConvertToParquet(tableName, convertToParquet);

            LOG.info().$("adding S column after ").$ts(maxTimestamp).$();
            execute("alter table " + tableName + " add column s " + ColumnType.nameOf(columType));
            boolean isSkipMode = rnd.nextBoolean();
            execute("alter table " + tableName + " dedup " + dedupModeSql(isSkipMode) + " keys(ts, s)");

            int rndCount = rnd.nextInt(10);
            int strLen = 4 + rnd.nextInt(20);
            List<String> distinctSymbols = Arrays.stream(generateSymbols(rnd, 1 + rndCount, strLen, tableName)).distinct()
                    .collect(Collectors.toList());
            distinctSymbols.add(null);
            String[] symbols = new String[distinctSymbols.size()];
            distinctSymbols.toArray(symbols);
            String[] initialSymbols = symbols.length == 1
                    ? symbols
                    : Arrays.copyOf(symbols, 1 + rnd.nextInt(symbols.length - 1));

            long fromTops = startTimestamp + (startCount > 0 ? rnd.nextLong(startCount) : 0) * initialDelta;
            generateInsertsTransactions(
                    transactions,
                    1,
                    fromTops,
                    initialDelta,
                    startCount,
                    initialDuplicates,
                    initialSymbols,
                    rnd,
                    columType
            );
            LOG.info().$("adding more rows with commit = 1 from=").$ts(fromTops).$(", to=")
                    .$ts(fromTops + initialDelta * startCount).$();

            transactionCount = 1 + rnd.nextInt(3);
            splitTransactionInserts(transactions, transactionCount, rnd);
            applyWal(transactions, tableName, 1, rnd);

            // the rows added before the s column have null in it
            ObjHashSet<String> firstBatchKeys = collectDedupKeys(transactions, true);
            transactions.clear();
            long shift = (startCount > 0 ? rnd.nextLong(startCount) : 0) * Micros.MINUTE_MICROS * 15 +
                    rnd.nextLong(15) * Micros.MINUTE_MICROS;
            long from = startTimestamp + shift;
            long delta = Micros.MINUTE_MICROS;
            int count = rnd.nextInt(48) * 60;
            int rowsWithSameTimestamp = 1 + rnd.nextInt(2);
            generateInsertsTransactions(
                    transactions,
                    2,
                    from,
                    delta,
                    count,
                    rowsWithSameTimestamp,
                    symbols,
                    rnd,
                    columType
            );

            LOG.info().$("adding rows with commit = 2 from=").$ts(from).$(", to=")
                    .$ts(from + count * delta).$();

            transactionCount = 1 + rnd.nextInt(3);
            splitTransactionInserts(transactions, transactionCount, rnd);

            // adding rows with commit = 2 from=2020-02-25T10:29:00.000000Z, to=2020-02-26T10:29:00.000000Z
            CommitOracle oracle = applyWithDedupModeSwitch(rnd, tableName, "ts, s", true, isSkipMode, transactions, firstBatchKeys);
            validateNoTimestampDuplicates(tableName, from, delta, count, symbols, 1, columType, oracle);
        } finally {
            Misc.freeObjListAndClear(transactions);
        }
    }

    private String toCommaSeparatedString(RecordMetadata metadata, IntList upsertKeys) {
        StringSink sink = new StringSink();
        for (int i = 0; i < upsertKeys.size(); i++) {
            int columnType = metadata.getColumnType(upsertKeys.get(i));
            if (columnType > 0) {
                if (i > 0) {
                    sink.put(',');
                }
                sink.put(metadata.getColumnName(upsertKeys.get(i)));
            }
        }
        return sink.toString();
    }

    private String toCommaSeparatedStringDebug(RecordMetadata metadata, IntList upsertKeys) {
        StringSink sink = new StringSink();
        for (int i = 0; i < upsertKeys.size(); i++) {
            int columnType = metadata.getColumnType(upsertKeys.get(i));
            if (columnType > 0) {
                if (i > 0) {
                    sink.put(',');
                }
                sink.put(metadata.getColumnName(upsertKeys.get(i)) + ":" + ColumnType.nameOf(columnType));
            }
        }
        return sink.toString();
    }

    private ObjList<FuzzTransaction> uniqueInserts(
            ObjList<FuzzTransaction> transactions,
            long minTs,
            long maxTs,
            long step,
            int dedupMode
    ) {
        ObjList<FuzzTransaction> uniqueTransactions = new ObjList<>();
        LongHashSet uniqueTimestamps = new LongHashSet();

        for (int i = 0; i < transactions.size(); i++) {
            FuzzTransaction transaction = transactions.getQuick(i);
            if (!transaction.rollback) {
                FuzzTransaction unique = new FuzzTransaction();
                for (int j = 0; j < transaction.operationList.size(); j++) {
                    FuzzTransactionOperation operation = transaction.operationList.getQuick(j);
                    if (operation instanceof FuzzInsertOperation) {
                        long timestamp = ((FuzzInsertOperation) operation).getTimestamp();

                        boolean isInitialRange = timestamp >= minTs && timestamp <= maxTs && (timestamp - minTs) % step == 0;
                        if (!isInitialRange && uniqueTimestamps.add(timestamp)) {
                            unique.operationList.add(operation);
                        } else {
                            Misc.free(operation);
                        }
                    } else {
                        if (operation instanceof FuzzDropCreateTableOperation) {
                            ((FuzzDropCreateTableOperation) operation).setDedupEnable(true, dedupMode);
                        }
                        unique.operationList.add(operation);
                    }
                }
                unique.reopenTable = transaction.reopenTable;
                uniqueTransactions.add(unique);
            } else {
                uniqueTransactions.add(transaction);
            }
        }
        return uniqueTransactions;
    }

    private void validateNoTimestampDuplicates(
            String tableName,
            long fromTimestamp,
            long delta,
            long commit2Count,
            String[] symbols,
            int existingDups,
            int colType,
            CommitOracle oracle
    ) {
        LOG.info().$("Validating no timestamp duplicates [from=").$ts(fromTimestamp)
                .$(", delta=").$(delta)
                .$(", commit2Count=").$(commit2Count)
                .I$();

        long lastTimestamp = Long.MIN_VALUE;
        long toTimestamp = fromTimestamp + delta * commit2Count;
        StringSink sink = new StringSink();
        boolean started = false;
        ObjIntHashMap<CharSequence> symbolSet = new ObjIntHashMap<>();
        boolean[] foundSymbols = null;
        if (symbols != null) {
            for (int i = 0; i < symbols.length; i++) {
                if (symbols[i] != null) {
                    symbolSet.put(symbols[i], i);
                } else {
                    symbolSet.put(NULL_SYMBOL_VALUE, i);
                }
            }
            foundSymbols = new boolean[symbols.length];
        }

        try (
                RecordCursorFactory factory = select(tableName);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            Record rec = cursor.getRecord();
            AssertionError fail = null;
            int dups = existingDups;

            while (cursor.hasNext()) {
                try {
                    long timestamp = rec.getTimestamp(0);
                    int commit = rec.getInt(1);
                    if (timestamp >= (fromTimestamp - Micros.MINUTE_MICROS * 5) || started) {
                        // Keep printing whole insert time range, regardless of the failures
                        started = true;
                        sink.putISODate(timestamp).put(',').put(commit);
                        if (symbols != null) {
                            sink.put(',');
                            CharSequence cs = readStrValue(rec, colType);
                            sink.put(cs != null ? cs : "<null>");
                        }
                        sink.put('\n');
                    }

                    // Until first failure
                    if (fail == null && timestamp < toTimestamp && timestamp >= fromTimestamp) {
                        CharSequence keySymbol = null;
                        if (symbols != null) {
                            if (timestamp > lastTimestamp && lastTimestamp >= fromTimestamp) {
                                // New timestamp, check all symbols were set
                                // and reset foundSymbols to false
                                assertAllSymbolsSet(foundSymbols, symbols, lastTimestamp);
                            }
                            CharSequence sym = readStrValue(rec, colType);
                            if (sym == null) {
                                sym = NULL_SYMBOL_VALUE;
                            }
                            keySymbol = sym;
                            int symbolIndex = symbolSet.get(sym);
                            if (symbolIndex < 0) {
                                Assert.fail("Unknown symbol found: timestamp " + Micros.toUSecString(timestamp) + ", symbol '" + sym + "'");
                            }
                            if (foundSymbols[symbolIndex]) {
                                Assert.fail("Duplicate timestamp " + Micros.toUSecString(timestamp) + " for symbol '" + sym + "'");
                            }
                            foundSymbols[symbolIndex] = true;
                        } else {
                            if (timestamp == lastTimestamp) {
                                if (++dups > existingDups) {
                                    Assert.fail("Duplicate timestamp " + Micros.toUSecString(timestamp));
                                }
                            } else {
                                dups = 1;
                            }
                        }

                        if (timestamp < lastTimestamp) {
                            Assert.fail("Out of order timestamp " +
                                    Micros.toUSecString(lastTimestamp) +
                                    " followed by " +
                                    Micros.toUSecString(timestamp)
                            );
                        }

                        if ((timestamp - fromTimestamp) % delta == 0) {
                            // a SKIP commit must not overwrite a row that has the same dedup key and a different commit
                            String key = dedupKey(timestamp, keySymbol);
                            Assert.assertEquals(
                                    "expected commit at timestamp " + Micros.toUSecString(timestamp) + ", key " + key,
                                    oracle.expectedCommit(key),
                                    commit
                            );
                        }

                        Assert.assertTrue("commit must be 1 or 2", commit > 0);
                    }
                    lastTimestamp = timestamp;

                    if (timestamp > (toTimestamp + Micros.MINUTE_MICROS * 5)) {
                        break;
                    }
                } catch (AssertionError e) {
                    // Save failure, keep printing
                    fail = e;
                }
            }

            if (fail != null) {
                System.out.println(sink);
                throw fail;
            }
        } catch (SqlException e) {
            Assert.fail(e.getMessage());
        }
    }

    // Predicts the commit column of the row that the dedup keeps for a key. The first batch writes commit=1 rows,
    // the second batch writes commit=2 rows in two runs with a dedup mode switch between them. UPSERT replaces
    // the existing row, SKIP keeps it and drops the new one. So the row of a run in UPSERT mode that wrote the
    // key survives. Without one, the first batch row survives, and without that, the row the second batch wrote
    // first.
    private record CommitOracle(
            ObjHashSet<String> firstBatchKeys,
            ObjHashSet<String> beforeSwitchKeys,
            boolean isSkipBeforeSwitch,
            ObjHashSet<String> afterSwitchKeys,
            boolean isSkipAfterSwitch
    ) {
        int expectedCommit(String key) {
            if ((!isSkipAfterSwitch && afterSwitchKeys.contains(key)) || (!isSkipBeforeSwitch && beforeSwitchKeys.contains(key))) {
                return 2;
            }
            return firstBatchKeys.contains(key) ? 1 : 2;
        }
    }

    // Deduplicates the rows of a reference table that has no dedup: keeps the first (SKIP) or the last (UPSERT)
    // row of each dedup key, in the order the reference table returns the rows of one timestamp. That order is
    // the commit order only when the reference table is native. A Parquet O3 merge without dedup puts a new row
    // that lands on a row group boundary timestamp before the existing rows of the next row group.
    private static double[] randomDoubleArray(Rnd rnd) {
        final int len = 2 + rnd.nextInt(11);
        final double[] values = new double[len];
        for (int i = 0; i < len; i++) {
            values[i] = rnd.nextDouble() * 1000.0;
        }
        return values;
    }

    private static String randomLongVarchar(Rnd rnd) {
        final int len = 12 + rnd.nextInt(53);
        final Utf8StringSink sink = new Utf8StringSink();
        rnd.nextUtf8Str(len, sink);
        // Ensure UTF-8 byte length is strictly > 9 so the value is stored out-of-line in v.d.
        while (sink.size() <= 9) {
            sink.put('x');
        }
        return Utf8s.toString(sink);
    }

    private static String randomZeroByteVarchar(Rnd rnd) {
        if (rnd.nextBoolean()) {
            return null;
        }
        // 0..9 ASCII chars -> always <= 9 UTF-8 bytes -> stored inline in v.i, 0 bytes in v.d.
        final int len = rnd.nextInt(10);
        final StringSink sink = new StringSink();
        for (int i = 0; i < len; i++) {
            sink.put((char) ('a' + rnd.nextInt(26)));
        }
        return sink.toString();
    }

    private static void appendVarRow(
            WalWriter ww,
            DirectArray array,
            Utf8StringSink utf8Sink,
            int arrayType,
            long ts,
            long k,
            long payload,
            String v,
            double[] a,
            boolean hasVarCols
    ) {
        final TableWriter.Row row = ww.newRow(ts);
        row.putLong(1, k);
        row.putLong(2, payload);
        if (hasVarCols) {
            if (v == null) {
                row.putVarchar(3, null);
            } else {
                utf8Sink.clear();
                utf8Sink.put(v);
                row.putVarchar(3, utf8Sink);
            }
            if (a == null) {
                array.ofNull();
            } else {
                array.setType(arrayType);
                array.setDimLen(0, a.length);
                array.applyShape();
                for (int i = 0; i < a.length; i++) {
                    array.putDouble(i, a[i]);
                }
            }
            row.putArray(4, array);
        }
        row.append();
    }

    private static void assertReaderMatchesOracle(TableReader reader, TreeMap<Long, VarRow> expected, int arrayType) {
        final TestTableReaderRecord record = new TestTableReaderRecord();
        record.of(reader);
        long actualCount = 0;
        final var it = expected.entrySet().iterator();
        for (int p = 0, np = reader.getPartitionCount(); p < np; p++) {
            final long size = reader.openPartition(p);
            for (long r = 0; r < size; r++) {
                Assert.assertTrue("reader has more rows than oracle", it.hasNext());
                final Map.Entry<Long, VarRow> entry = it.next();
                final VarRow exp = entry.getValue();
                record.jumpTo(p, r);
                Assert.assertEquals("ts mismatch at row " + actualCount, entry.getKey().longValue(), record.getTimestamp(0));
                Assert.assertEquals("k mismatch at row " + actualCount, exp.k, record.getLong(1));
                Assert.assertEquals("payload mismatch at row " + actualCount, exp.payload, record.getLong(2));
                final Utf8Sequence actualV = record.getVarcharA(3);
                final String actualVStr = actualV == null ? null : Utf8s.toString(actualV);
                Assert.assertEquals("varchar mismatch at row " + actualCount, exp.v, actualVStr);
                final ArrayView actualA = record.getArray(4, arrayType);
                if (exp.a == null) {
                    Assert.assertTrue("expected null array at row " + actualCount, actualA.isNull());
                } else {
                    Assert.assertFalse("expected non-null array at row " + actualCount, actualA.isNull());
                    Assert.assertEquals("array len mismatch at row " + actualCount, exp.a.length, actualA.getDimLen(0));
                    for (int i = 0; i < exp.a.length; i++) {
                        Assert.assertEquals("array element mismatch at row " + actualCount + "[" + i + "]", exp.a[i], actualA.getDouble(i), 0.0);
                    }
                }
                actualCount++;
            }
        }
        Assert.assertFalse("oracle has more rows than reader", it.hasNext());
        Assert.assertEquals(expected.size(), actualCount);
    }

    private void runDedupVarZeroByteMergeScenario(
            Rnd rnd,
            String suffix,
            boolean isSkipMode,
            boolean isCutShape,
            boolean useColumnTop
    ) throws Exception {
        assertMemoryLeak(() -> {
            final int frameCacheSize = rnd.nextInt(3); // 0, 1, or 2
            final boolean allowMixedIo = rnd.nextBoolean();
            final long pageSize = switch (rnd.nextInt(3)) {
                case 0 -> Files.PAGE_SIZE;
                case 1 -> 64 * 1024L;
                default -> 1024 * 1024L;
            };
            final int avgRowsPieceLim = 64;
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_FRAME_CACHE_SIZE, frameCacheSize);
            node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, "1G");
            node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_AVG_ROWS_PIECE_LIM, avgRowsPieceLim);
            node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_DEAD_ROWS_RATIO, "10.0");
            node1.setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, pageSize);
            if (configuration.getFilesFacade().allowMixedIO(root)) {
                node1.setProperty(PropertyKey.DEBUG_CAIRO_ALLOW_MIXED_IO, allowMixedIo);
            }
            engine.releaseAllWriters();
            engine.resetFrameFactory();

            final String tableName = getTestName() + "_" + suffix;
            final String dedupMode = dedupModeSql(isSkipMode);
            if (useColumnTop) {
                execute("CREATE TABLE " + tableName + " (ts TIMESTAMP, k LONG, payload LONG) "
                        + "TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP " + dedupMode + " KEYS(ts, k)");
            } else {
                execute("CREATE TABLE " + tableName + " (ts TIMESTAMP, k LONG, payload LONG, v VARCHAR, a DOUBLE[]) "
                        + "TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP " + dedupMode + " KEYS(ts, k)");
            }

            final TableToken token = engine.verifyTableName(tableName);
            final int arrayType = ColumnType.encodeArrayType(ColumnType.DOUBLE, 1);
            final long day0 = MicrosTimestampDriver.floor("2024-01-01");
            final long stepMicros = 10 * Micros.SECOND_MICROS;
            final TreeMap<Long, VarRow> oracle = new TreeMap<>();
            final Utf8StringSink utf8Sink = new Utf8StringSink();

            final int topRows = useColumnTop ? 5 + rnd.nextInt(11) : 0;
            final int mainRows = isCutShape ? 600 + rnd.nextInt(300) : 10 + rnd.nextInt(40);
            final int targetCount = isCutShape ? 1 + rnd.nextInt(5) : mainRows;
            final int targetStart = isCutShape ? topRows + mainRows / 2 : topRows;

            // Phase 1: optional column top rows before adding v and a.
            if (useColumnTop) {
                try (WalWriter ww = engine.getWalWriter(token); DirectArray array = new DirectArray()) {
                    for (int i = 0; i < topRows; i++) {
                        final long ts = day0 + i * stepMicros;
                        final long k = i + 1L;
                        appendVarRow(ww, array, utf8Sink, arrayType, ts, k, i, null, null, false);
                        oracle.put(ts, new VarRow(k, i, null, null));
                    }
                    ww.commit();
                }
                drainWalQueue();
                execute("ALTER TABLE " + tableName + " ADD COLUMN v VARCHAR");
                execute("ALTER TABLE " + tableName + " ADD COLUMN a DOUBLE[]");
                drainWalQueue();
            }

            // Phase 2: seed partition 2024-01-01 with out-of-line VARCHAR and non-null DOUBLE[] data, plus a
            // sentinel row in 2024-01-02 so 2024-01-01 is non-active.
            try (WalWriter ww = engine.getWalWriter(token); DirectArray array = new DirectArray()) {
                for (int i = 0; i < mainRows; i++) {
                    final int idx = topRows + i;
                    final long ts = day0 + idx * stepMicros;
                    final long k = idx + 1L;
                    final boolean isSkipTarget = isSkipMode && idx >= targetStart && idx < targetStart + targetCount;
                    final String v = isSkipTarget ? randomZeroByteVarchar(rnd) : randomLongVarchar(rnd);
                    final double[] a = isSkipTarget ? null : randomDoubleArray(rnd);
                    appendVarRow(ww, array, utf8Sink, arrayType, ts, k, idx, v, a, true);
                    oracle.put(ts, new VarRow(k, idx, v, a));
                }
                final long day1Ts = MicrosTimestampDriver.floor("2024-01-02");
                final String v1 = randomLongVarchar(rnd);
                final double[] a1 = randomDoubleArray(rnd);
                appendVarRow(ww, array, utf8Sink, arrayType, day1Ts, 1_000_000L, 1_000_000L, v1, a1, true);
                oracle.put(day1Ts, new VarRow(1_000_000L, 1_000_000L, v1, a1));
                ww.commit();
            }
            drainWalQueue();
            if (rnd.nextBoolean()) {
                engine.releaseAllWriters();
            }

            // Phase 3: hold a pre-commit TableReader across the zero-byte dedup merge and trim.
            final TreeMap<Long, VarRow> preCommitOracle = new TreeMap<>(oracle);
            try (TableReader preCommitReader = getReader(token)) {
                assertReaderMatchesOracle(preCommitReader, preCommitOracle, arrayType);

                try (WalWriter ww = engine.getWalWriter(token); DirectArray array = new DirectArray()) {
                    for (int i = 0; i < targetCount; i++) {
                        final int idx = targetStart + i;
                        final long ts = day0 + idx * stepMicros;
                        final long k = idx + 1L;
                        final long payload = 10_000L + i;
                        if (isSkipMode) {
                            // Incoming duplicate carries long out-of-line data so reserve() reserves > 0 bytes,
                            // while DEDUP SKIP drops it.
                            appendVarRow(ww, array, utf8Sink, arrayType, ts, k, payload, randomLongVarchar(rnd), randomDoubleArray(rnd), true);
                        } else {
                            // Incoming upsert replaces existing out-of-line data with 0-byte values.
                            final String newV = randomZeroByteVarchar(rnd);
                            appendVarRow(ww, array, utf8Sink, arrayType, ts, k, payload, newV, null, true);
                            oracle.put(ts, new VarRow(k, payload, newV, null));
                        }
                    }
                    if (isSkipMode) {
                        // One brand-new 0-byte row inside the cut window so the merge is not a no-op, yet
                        // writes 0 bytes to both v.d and a.d.
                        final long newTs = day0 + targetStart * stepMicros + Micros.SECOND_MICROS;
                        final long newK = 500_000L;
                        final String newV = randomZeroByteVarchar(rnd);
                        appendVarRow(ww, array, utf8Sink, arrayType, newTs, newK, 500_000L, newV, null, true);
                        oracle.put(newTs, new VarRow(newK, 500_000L, newV, null));
                    }
                    ww.commit();
                }
                drainWalQueue();

                // Force a trim via cache eviction (writing extra days) or writer release while preCommitReader is open.
                if (frameCacheSize > 0 && rnd.nextBoolean()) {
                    for (int d = 3; d <= 3 + frameCacheSize; d++) {
                        try (WalWriter ww = engine.getWalWriter(token); DirectArray array = new DirectArray()) {
                            final long ts = MicrosTimestampDriver.floor("2024-01-0" + d);
                            final String v = randomLongVarchar(rnd);
                            final double[] a = randomDoubleArray(rnd);
                            appendVarRow(ww, array, utf8Sink, arrayType, ts, 2_000_000L + d, d, v, a, true);
                            oracle.put(ts, new VarRow(2_000_000L + d, d, v, a));
                            ww.commit();
                        }
                        drainWalQueue();
                    }
                } else {
                    engine.releaseAllWriters();
                }

                // Re-read every committed row through the pre-commit reader: truncating .d below committed size
                // would SIGBUS or corrupt values here.
                assertReaderMatchesOracle(preCommitReader, preCommitOracle, arrayType);
            }

            Assert.assertFalse("table suspended", engine.getTableSequencerAPI().isSuspended(token));
            fuzzer.assertNoExcessColumnFileSlack(tableName);
            fuzzer.assertStringColDensity(tableName);
            try (TableReader postReader = getReader(token)) {
                Assert.assertTrue("expected partition 0 to be composite", postReader.getTxFile().isPartitionComposite(0));
                assertReaderMatchesOracle(postReader, oracle, arrayType);
            }

            // Phase 4: follow-up zero-byte merge on the now-composite partition (after reopening), plus a long-value
            // commit, verifying cache reuse and trim coherence.
            engine.releaseAllWriters();
            try (WalWriter ww = engine.getWalWriter(token); DirectArray array = new DirectArray()) {
                final int idx = targetStart;
                final long ts = day0 + idx * stepMicros;
                final long k = idx + 1L;
                if (isSkipMode) {
                    appendVarRow(ww, array, utf8Sink, arrayType, ts, k, 20_000L, randomLongVarchar(rnd), randomDoubleArray(rnd), true);
                    final long newTs = day0 + targetStart * stepMicros + 2 * Micros.SECOND_MICROS;
                    final String newV = randomZeroByteVarchar(rnd);
                    appendVarRow(ww, array, utf8Sink, arrayType, newTs, 600_000L, 600_000L, newV, null, true);
                    oracle.put(newTs, new VarRow(600_000L, 600_000L, newV, null));
                } else {
                    final String newV = randomZeroByteVarchar(rnd);
                    appendVarRow(ww, array, utf8Sink, arrayType, ts, k, 20_000L, newV, null, true);
                    oracle.put(ts, new VarRow(k, 20_000L, newV, null));
                }
                ww.commit();
            }
            drainWalQueue();

            try (WalWriter ww = engine.getWalWriter(token); DirectArray array = new DirectArray()) {
                final long newTs = day0 + (topRows + mainRows + 1L) * stepMicros;
                final String newV = randomLongVarchar(rnd);
                final double[] newA = randomDoubleArray(rnd);
                appendVarRow(ww, array, utf8Sink, arrayType, newTs, 700_000L, 700_000L, newV, newA, true);
                oracle.put(newTs, new VarRow(700_000L, 700_000L, newV, newA));
                ww.commit();
            }
            drainWalQueue();

            Assert.assertFalse("table suspended after follow-up", engine.getTableSequencerAPI().isSuspended(token));
            fuzzer.assertNoExcessColumnFileSlack(tableName);
            fuzzer.assertStringColDensity(tableName);
            try (TableReader finalReader = getReader(token)) {
                assertReaderMatchesOracle(finalReader, oracle, arrayType);
            }
        });
    }

    private record VarRow(long k, long payload, String v, double[] a) {
    }

    private static class DedupCursor implements RecordCursor {

        private final StringSink currentRecordKeys = new StringSink();
        // SKIP keeps the first row of each duplicate group, UPSERT keeps the last one
        private final boolean isKeepFirst;
        private final IntList keyColumns = new IntList();
        private final ObjHashSet<String> keyProcessed = new ObjHashSet<>();
        private final RecordMetadata metadata;
        private final RecordCursor nextRecCursor;
        private final StringSink nextRecordKeys = new StringSink();
        private final RecordCursor recordCursor;
        private final IntList skipRecords = new IntList();
        ObjList<String> recordKeys = new ObjList<>();
        private long lastTimestamp = -1;
        // records of the previous timestamp group, after the last record dispatched from it, which the
        // inner cursor still has to skip; it is non-zero only when the last record of a group is a dropped duplicate
        private int skipCarry;
        private int timestampColIndex = -1;

        public DedupCursor(
                RecordMetadata cursorMetadata,
                RecordCursor innerCursor,
                RecordCursor previewCursor,
                ObjList<CharSequence> keyColumnNames,
                boolean isKeepFirst
        ) {
            this.recordCursor = innerCursor;
            this.isKeepFirst = isKeepFirst;
            this.metadata = cursorMetadata;
            this.nextRecCursor = previewCursor;

            for (int i = 0; i < cursorMetadata.getColumnCount(); i++) {
                CharSequence columnName = cursorMetadata.getColumnName(i);
                if (keyColumnNames.contains(columnName)) {
                    keyColumns.add(i);
                }
                if (Chars.equals(columnName, "ts")) {
                    this.timestampColIndex = i;
                }
            }
        }

        @Override
        public void close() {
        }

        @Override
        public Record getRecord() {
            return recordCursor.getRecord();
        }

        @Override
        public Record getRecordB() {
            return recordCursor.getRecordB();
        }

        @Override
        public boolean hasNext() {
            if (dispatchRecordsWithOffsets()) {
                return true;
            }

            boolean hasNext;
            do {
                hasNext = nextRecCursor.hasNext();
                long currentTs = hasNext ? nextRecCursor.getRecord().getLong(timestampColIndex) : Long.MIN_VALUE;
                if (currentTs != lastTimestamp) {
                    lastTimestamp = currentTs;

                    // unleash the first or the last records for each key, in ascending position order
                    if (isKeepFirst) {
                        for (int i = 0, n = recordKeys.size(); i < n; i++) {
                            if (keyProcessed.add(recordKeys.get(i))) {
                                skipRecords.add(i);
                            }
                        }
                    } else {
                        for (int i = recordKeys.size() - 1; i > -1; i--) {
                            if (keyProcessed.add(recordKeys.get(i))) {
                                skipRecords.add(i);
                            }
                        }
                        reverse(skipRecords);
                    }
                    final int groupSize = recordKeys.size();
                    recordKeys.clear();
                    keyProcessed.clear();

                    // find differences between indexes in skipRecords, the inner cursor sits on the record
                    // before the group, minus the records left over from the previous group
                    int last = -1 - skipCarry;
                    for (int i = 0; i < skipRecords.size(); i++) {
                        int val = skipRecords.get(i);
                        skipRecords.set(i, val - last);
                        last = val;
                    }
                    skipCarry = groupSize - 1 - last;

                    // reverse skip records for easier removal from the end
                    reverse(skipRecords);
                    if (dispatchRecordsWithOffsets()) {
                        if (hasNext) {
                            nextRecordKeys.clear();
                            printRecordToSink(nextRecCursor.getRecord(), nextRecordKeys);
                            recordKeys.add(nextRecordKeys.toString());
                        }
                        return true;
                    }
                }

                if (hasNext) {
                    nextRecordKeys.clear();
                    printRecordToSink(nextRecCursor.getRecord(), nextRecordKeys);
                    recordKeys.add(nextRecordKeys.toString());
                }
            } while (hasNext);

            return false;
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public void recordAt(Record record, long atRowId) {
            recordCursor.recordAt(record, atRowId);
        }

        @Override
        public long size() {
            return -1;
        }

        @Override
        public void toTop() {
            recordCursor.toTop();
            nextRecCursor.toTop();
            nextRecordKeys.clear();
            currentRecordKeys.clear();
            skipRecords.clear();
            recordKeys.clear();
            skipCarry = 0;
        }

        private boolean dispatchRecordsWithOffsets() {
            if (skipRecords.size() > 0) {
                int skip = skipRecords.getLast();
                skipRecords.setPos(skipRecords.size() - 1);
                for (int i = 0; i < skip; i++) {
                    if (!recordCursor.hasNext()) {
                        Assert.fail("expected to have a record");
                    }
                }
                return true;
            }
            return false;
        }

        private void printRecordToSink(Record record, StringSink currentRecordKeys) {
            for (int i = 0; i < keyColumns.size(); i++) {
                CursorPrinter.printColumn(record, metadata, keyColumns.get(i), currentRecordKeys, false, false, "<null>");
                currentRecordKeys.put('\t');
            }
        }

        private void reverse(IntList skipRecords) {
            int size = skipRecords.size();
            for (int i = 0; i < size / 2; i++) {
                int temp = skipRecords.get(i);
                skipRecords.set(i, skipRecords.get(size - i - 1));
                skipRecords.set(size - i - 1, temp);
            }
        }
    }
}
