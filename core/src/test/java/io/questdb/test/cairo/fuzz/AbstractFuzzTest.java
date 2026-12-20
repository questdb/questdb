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
import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.idx.PostingIndexUtils;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.log.Log;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.std.Chars;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.fuzz.FuzzTransaction;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.ObjLongConsumer;

import static io.questdb.test.cairo.fuzz.FuzzRunner.MAX_WAL_APPLY_TIME_PER_TABLE_CEIL;

public class AbstractFuzzTest extends AbstractCairoTest {
    public final static int MAX_WAL_APPLY_O3_SPLIT_PARTITION_CEIL = 20000;
    public final static int MAX_WAL_APPLY_O3_SPLIT_PARTITION_MIN = 200;
    protected final FuzzRunner fuzzer = new FuzzRunner();
    protected final WorkerPool sharedWorkerPool;
    private final Rnd setUpRnd = TestUtils.generateRandom(LOG);

    protected AbstractFuzzTest() {
        sharedWorkerPool = new TestWorkerPool(
                "testing",
                4,
                node1.getMetrics(),
                TestUtils.getWorkerPoolMode(setUpRnd)
        );
    }

    public static int getRndO3PartitionSplit(Rnd rnd) {
        return MAX_WAL_APPLY_O3_SPLIT_PARTITION_MIN + rnd.nextInt(MAX_WAL_APPLY_O3_SPLIT_PARTITION_CEIL - MAX_WAL_APPLY_O3_SPLIT_PARTITION_MIN);
    }

    public static int getRndO3PartitionSplitMaxCount(Rnd rnd) {
        return 1 + rnd.nextInt(2);
    }

    public static int getRndParquetRowGroupSize(Rnd rnd) {
        // 50..10000 rows: small enough that fuzz partitions routinely span
        // multiple row groups, exercising the per-row-group write/read paths.
        return 50 + rnd.nextInt(9951);
    }

    /**
     * Small enough that fuzz parquet partitions span several row groups; with one row group every
     * O3 merge rewrites the file and the in-place update path is never fuzzed.
     */
    public static int getRndSmallParquetRowGroupSize(Rnd rnd) {
        return 4 + rnd.nextInt(29);
    }

    public static long getRndPartitionCompactionCheckInterval(Rnd rnd) {
        // 70% of runs: near-zero, so PartitionCompactionScanJob's cool-off is bypassed and it
        // sweeps on effectively every drain() call - the interesting, bug-finding regime that
        // maximizes interaction between the job and concurrent O3/WAL writes.
        // 30% of runs: a more realistic interval (1s..2min, up to the production default), so
        // the job mostly stays quiet, covering the "normal" regime too.
        return rnd.nextInt(10) < 7 ? rnd.nextInt(5) : 1_000 + rnd.nextInt(119_000);
    }

    public static long getRndPartitionCompactionIdleTimeout(Rnd rnd) {
        // 70% of runs: near-zero (sub-millisecond), so a composite/Parquet partition becomes a
        // compaction candidate almost immediately after its last write.
        // 30% of runs: a realistic timeout (1..180s), so the job mostly leaves partitions alone.
        return rnd.nextInt(10) < 7 ? rnd.nextLong(1_000) : Micros.SECOND_MICROS * (1 + rnd.nextInt(180));
    }

    public static int getRndPartitionCompactionHotCommits(Rnd rnd) {
        // 0 to 3, well under the shipped default of 10. A fuzz run applies its whole workload in a few
        // dozen commits, so at the default EVERY partition it writes stays hot for the rest of the run,
        // and the table-pressure rule - the one rule whose pick the hot window filters - would never fire
        // again, taking the REWRITE, MOVE-TAIL and MAKE-PLAIN coverage that rule drives with it. 0 turns
        // the window off outright; 1 to 3 leave it narrow enough that a partition the workload has moved
        // on from cools within a few commits, which is the regime this filter has to get right.
        return rnd.nextInt(4);
    }

    /**
     * The server.conf line of {@link #setRndSmallWalApplyBlock(Rnd, ObjLongConsumer)}, empty when it keeps the
     * defaults.
     */
    public static String getRndSmallWalApplyBlockConfig(Rnd rnd) {
        final StringSink sink = new StringSink();
        setRndSmallWalApplyBlock(rnd, (key, value) -> sink.put(key.getPropertyPath()).put('=').put(value));
        return sink.toString();
    }

    public static long getRndSmallWalApplyBlockSize(Rnd rnd) {
        // Down to a single row per block
        return 1 + rnd.nextLong(rnd.nextBoolean() ? 64 * 1024 : 10 * Numbers.SIZE_1MB);
    }

    public static long getRndWalApplyBlockMaxRows(Rnd rnd) {
        // cairo.wal.apply.block.max.rows: the hard row cap of an adaptive WAL apply block. Under an RSS limit the
        // block's row limit doubles after every block it cuts, so without a small cap a long fuzz backlog grows its
        // blocks past the drawn block size and back to one big block.
        return switch (rnd.nextInt(3)) {
            case 0 -> 1 + rnd.nextInt(100);
            case 1 -> 1 + rnd.nextInt(10_000);
            default -> 1 + rnd.nextInt(1_000_000);
        };
    }

    public static long getRndWalApplyBlockSize(Rnd rnd) {
        // cairo.wal.apply.block.size: 0 sizes WAL apply blocks from the lag settings, a positive size switches
        // to the adaptive block. The 75 MiB default would apply a whole fuzz backlog as one block, so draw sizes
        // small enough to split it - down to a few rows - and cover the block boundaries in both modes.
        return rnd.nextInt(3) == 0 ? 0 : getRndSmallWalApplyBlockSize(rnd);
    }

    /**
     * Half the time shrinks WAL apply blocks far below the 75 MiB default, by a small block size or a small row cap
     * picked at random, so a fuzz backlog applies across many block boundaries. Hands the property it overrides to
     * the setter; the other half of the time it sets nothing and the defaults apply.
     */
    public static void setRndSmallWalApplyBlock(Rnd rnd, ObjLongConsumer<PropertyKey> setter) {
        if (rnd.nextBoolean()) {
            return;
        }
        if (rnd.nextBoolean()) {
            setter.accept(PropertyKey.CAIRO_WAL_APPLY_BLOCK_SIZE, getRndSmallWalApplyBlockSize(rnd));
        } else {
            setter.accept(PropertyKey.CAIRO_WAL_APPLY_BLOCK_MAX_ROWS, getRndWalApplyBlockMaxRows(rnd));
        }
    }

    @BeforeClass
    public static void setUpStatic() throws Exception {
        AbstractCairoTest.setUpStatic();
    }

    public void applyWal(ObjList<FuzzTransaction> transactions, String tableName, int walWriterCount, Rnd applyRnd) {
        fuzzer.applyWal(transactions, tableName, walWriterCount, applyRnd);
    }

    public Rnd generateRandom(Log log) {
        return fuzzer.generateRandom(log);
    }

    public Rnd generateRandom(Log log, long s0, long s1) {
        return fuzzer.generateRandom(log, s0, s1);
    }

    public ObjList<FuzzTransaction> generateSet(
            Rnd rnd,
            TableRecordMetadata sequencerMetadata,
            TableMetadata readerMetadata,
            long start,
            long end,
            String tableName
    ) {
        return fuzzer.generateSet(rnd, sequencerMetadata, readerMetadata, start, end, tableName);
    }

    @Before
    public void setUp() {
        setProperty(PropertyKey.CAIRO_DEFAULT_SYMBOL_INDEX_TYPE, TestUtils.randomSymbolIndexTypeName(setUpRnd));
        // Draws from the set-up Rnd, so that the seeds a test pins still generate the same transactions. Most fuzz
        // tests generate up to 1,000 symbols.
        if (setUpRnd.nextBoolean()) {
            lowerPostingDirectKeyFloor(setUpRnd, 1_000);
        }
        super.setUp();
        fuzzer.withDb(engine, sqlExecutionContext);
    }

    @After
    public void tearDown() throws Exception {
        super.tearDown();
        sharedWorkerPool.halt();
        fuzzer.after();
    }

    private static void setZeroWalPurgeInterval() {
        node1.setProperty(PropertyKey.CAIRO_WAL_PURGE_INTERVAL, 0L);
    }

    protected void fullRandomFuzz(Rnd rnd) throws Exception {
        fuzzer.setFuzzProbabilities(
                0.5 * rnd.nextDouble(),
                rnd.nextDouble(),
                rnd.nextDouble(),
                0.5 * rnd.nextDouble(),
                rnd.nextDouble(),
                rnd.nextDouble(),
                rnd.nextDouble(),
                rnd.nextDouble(),
                rnd.nextDouble(),
                0.01,
                rnd.nextDouble(),
                0.0,
                0.0,
                0.1 * rnd.nextDouble(),
                rnd.nextDouble(),
                rnd.nextDouble(),
                rnd.nextDouble(),
                0.1 * rnd.nextDouble(),
                0.1 * rnd.nextDouble()
        );

        fuzzer.setFuzzCounts(
                rnd.nextBoolean(),
                rnd.nextInt(2_000_000),
                rnd.nextInt(1000),
                fuzzer.randomiseStringLengths(rnd, 1000),
                rnd.nextInt(1000),
                rnd.nextInt(1000),
                rnd.nextInt(1_000_000),
                5 + rnd.nextInt(10)
        );

        assertMemoryLeak(fuzzer.getFileFacade(), () -> fuzzer.runFuzz(getTestName(), rnd));
    }

    protected void fullRandomFuzz(Rnd rnd, int tableCount) throws Exception {
        assertMemoryLeak(fuzzer.getFileFacade(), () -> fuzzer.runFuzz(rnd, getTestName(), tableCount, true, true));
    }

    protected String[] generateSymbols(Rnd rnd, int totalSymbols, int strLen, String baseSymbolTableName) {
        String[] symbols = new String[totalSymbols];
        int symbolIndex = 0;

        try (TableReader reader = getReader(baseSymbolTableName)) {
            TableReaderMetadata metadata = reader.getMetadata();
            for (int i = 0; i < metadata.getColumnCount(); i++) {
                int columnType = metadata.getColumnType(i);
                if (ColumnType.isSymbol(columnType)) {
                    SymbolMapReader symbolReader = reader.getSymbolMapReader(i);
                    for (int sym = 0; symbolIndex < totalSymbols && sym < symbolReader.getSymbolCount() - 1; sym++) {
                        symbols[symbolIndex++] = Chars.toString(symbolReader.valueOf(sym));
                    }
                }
            }
        }

        Utf8StringSink sink = new Utf8StringSink();
        for (; symbolIndex < totalSymbols; symbolIndex++) {
            // Create strings with unicode chars
            sink.clear();
            rnd.nextUtf8Str(rnd.nextInt(strLen), sink);
            symbols[symbolIndex] = strLen > 0 ? Utf8s.toString(sink) : "";
        }
        return symbols;
    }

    protected int getMaxWalFdCache(Rnd rnd) {
        // Generate 0s in 30% of the cases
        // 0 forces to bypass fd cache which is an important case to test
        return Math.max(0, rnd.nextInt(1000) - 300);
    }

    protected long getMaxWalSize(Rnd rnd) {
        return rnd.nextLong(10 * Numbers.SIZE_1MB);
    }

    protected int getRndPostingSealGenThreshold(Rnd rnd) {
        final int current = Math.max(1, configuration.getPostingSealGenThreshold());
        if (rnd.nextInt(5) != 0) {
            return 1 + rnd.nextInt(current);
        }
        return rnd.nextBoolean()
                ? current + 1 + rnd.nextInt(Math.max(1, PostingIndexUtils.MAX_GEN_COUNT - current))
                : Integer.MAX_VALUE;
    }

    protected String getTestName() {
        return testName.getMethodName()
                .replace('[', '_')
                .replace(']', '_')
                .replace('=', '_');
    }

    protected void haltWorkerPool() {
        sharedWorkerPool.halt();
        fuzzer.setHasPoolColumnPurgeJob(false);
    }

    // The symbols of a fuzz table stay far below PostingIndexWriter.DIRECT_KEY_FLOOR. The direct range of a POSTING
    // batch starts at 64 slots, so any floor up to 64 puts every higher key of a sparse batch in a compact slot, which
    // a batch that turns dense moves to a direct slot. A floor among the higher symbol IDs stops the direct range of a
    // batch there instead: the keys below it take direct slots, and the sparse keys above it compact slots.
    protected void lowerPostingDirectKeyFloor(Rnd rnd, int symbolCountMax) {
        final int floor = rnd.nextBoolean() ? 0 : 65 + rnd.nextInt(Math.max(1, symbolCountMax - 65));
        node1.setProperty(PropertyKey.DEBUG_CAIRO_POSTING_INDEX_DIRECT_KEY_FLOOR, floor);
        LOG.info().$("posting index direct key floor [floor=").$(floor).I$();
    }

    protected void runFuzz(Rnd rnd) throws Exception {
        runFuzz(rnd, (FuzzRunner.FollowUpList) null);
    }

    protected void runFuzz(Rnd rnd, @Nullable FuzzRunner.FollowUpList followUp) throws Exception {
        assertMemoryLeak(fuzzer.getFileFacade(), () -> {
            try {
                setupWriterJobs();
                WorkerPoolUtils.setupAsyncMunmapJob(sharedWorkerPool, engine);
                sharedWorkerPool.start(LOG);

                int size = rnd.nextInt(8 * 1024 * 1024);
                node1.setProperty(PropertyKey.DEBUG_CAIRO_O3_COLUMN_MEMORY_SIZE, size);
                setZeroWalPurgeInterval();
                fuzzer.runFuzz(getTestName(), rnd, followUp);
            } finally {
                haltWorkerPool();
            }
        });
    }

    protected void runFuzz(Rnd rnd, String tableNameBase, int tableCount) throws Exception {
        assertMemoryLeak(fuzzer.getFileFacade(), () -> {
            try {
                setupWriterJobs();
                WorkerPoolUtils.setupAsyncMunmapJob(sharedWorkerPool, engine);
                sharedWorkerPool.start(LOG);

                setZeroWalPurgeInterval();
                fuzzer.runFuzz(rnd, tableNameBase, tableCount, false, false);
            } finally {
                haltWorkerPool();
            }
        });
    }

    protected void setCreateWalAsParquet(boolean createWalAsParquet) {
        fuzzer.setCreateWalAsParquet(createWalAsParquet);
    }

    protected void setFuzzCounts(
            boolean isO3,
            int fuzzRowCount,
            int transactionCount,
            int strLen,
            int symbolStrLenMax,
            int symbolCountMax,
            int initialRowCount,
            int partitionCount
    ) {
        fuzzer.setFuzzCounts(isO3, fuzzRowCount, transactionCount, strLen,
                symbolStrLenMax, symbolCountMax, initialRowCount, partitionCount);
    }

    protected void setFuzzProbabilities(
            double cancelRowsProb,
            double notSetProb,
            double nullSetProb,
            double rollbackProb,
            double colAddProb,
            double colRemoveProb,
            double colRenameProb,
            double colTypeChangeProb,
            double dataAddProb,
            double equalTsRowsProb,
            double partitionDropProb,
            double truncateProb,
            double tableDropProb,
            double setTtlProb,
            double replaceProb,
            double symbolAccessProb
    ) {
        fuzzer.setFuzzProbabilities(
                cancelRowsProb, notSetProb, nullSetProb, rollbackProb,
                colAddProb, colRemoveProb, colRenameProb, colTypeChangeProb, dataAddProb,
                equalTsRowsProb, partitionDropProb, truncateProb, tableDropProb, setTtlProb,
                replaceProb, symbolAccessProb
        );
    }

    protected void setFuzzProbabilities(
            double cancelRowsProb,
            double notSetProb,
            double nullSetProb,
            double rollbackProb,
            double colAddProb,
            double colRemoveProb,
            double colRenameProb,
            double colTypeChangeProb,
            double dataAddProb,
            double equalTsRowsProb,
            double partitionDropProb,
            double partitionToParquetProb,
            double partitionToNativeProb,
            double truncateProb,
            double tableDropProb,
            double setTtlProb,
            double replaceProb,
            double symbolAccessProb,
            double queryProb
    ) {
        fuzzer.setFuzzProbabilities(
                cancelRowsProb, notSetProb, nullSetProb, rollbackProb,
                colAddProb, colRemoveProb, colRenameProb, colTypeChangeProb, dataAddProb,
                equalTsRowsProb, partitionDropProb, partitionToParquetProb, partitionToNativeProb, truncateProb, tableDropProb, setTtlProb,
                replaceProb, symbolAccessProb, queryProb
        );
    }

    protected void setFuzzProbabilities(
            double cancelRowsProb,
            double notSetProb,
            double nullSetProb,
            double rollbackProb,
            double colAddProb,
            double colRemoveProb,
            double colRenameProb,
            double colTypeChangeProb,
            double dataAddProb,
            double equalTsRowsProb,
            double partitionDropProb,
            double partitionToParquetProb,
            double partitionToNativeProb,
            double truncateProb,
            double tableDropProb,
            double setTtlProb,
            double replaceProb,
            double symbolAccessProb,
            double queryProb,
            double setParquetEncodingProb
    ) {
        fuzzer.setFuzzProbabilities(
                cancelRowsProb, notSetProb, nullSetProb, rollbackProb,
                colAddProb, colRemoveProb, colRenameProb, colTypeChangeProb, dataAddProb,
                equalTsRowsProb, partitionDropProb, partitionToParquetProb, partitionToNativeProb, truncateProb, tableDropProb, setTtlProb,
                replaceProb, symbolAccessProb, queryProb, setParquetEncodingProb
        );
    }

    protected void setFuzzProbabilities(
            double cancelRowsProb,
            double notSetProb,
            double nullSetProb,
            double rollbackProb,
            double colAddProb,
            double colRemoveProb,
            double colRenameProb,
            double colTypeChangeProb,
            double dataAddProb,
            double equalTsRowsProb,
            double partitionDropProb,
            double partitionToParquetProb,
            double partitionToNativeProb,
            double truncateProb,
            double tableDropProb,
            double setTtlProb,
            double replaceProb,
            double symbolAccessProb,
            double queryProb,
            double setParquetEncodingProb,
            double addCoveringIndexProb,
            double setTableFormatProb
    ) {
        fuzzer.setFuzzProbabilities(
                cancelRowsProb, notSetProb, nullSetProb, rollbackProb,
                colAddProb, colRemoveProb, colRenameProb, colTypeChangeProb, dataAddProb,
                equalTsRowsProb, partitionDropProb, partitionToParquetProb, partitionToNativeProb, truncateProb, tableDropProb, setTtlProb,
                replaceProb, symbolAccessProb, queryProb, setParquetEncodingProb, setTableFormatProb, addCoveringIndexProb
        );
    }

    protected void setFuzzProperties(long maxApplyTimePerTable, long splitPartitionThreshold, int o3PartitionSplitMaxCount) {
        node1.setProperty(PropertyKey.CAIRO_WAL_APPLY_TABLE_TIME_QUOTA, maxApplyTimePerTable);
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, splitPartitionThreshold);
        node1.setProperty(PropertyKey.CAIRO_O3_LAST_PARTITION_MAX_SPLITS, o3PartitionSplitMaxCount);
    }

    protected void setFuzzProperties(
            long maxApplyTimePerTable,
            long splitPartitionThreshold,
            int o3PartitionSplitMaxCount,
            long walMaxLagSize,
            int maxWalFdCache,
            long walApplyBlockMaxRows
    ) {
        node1.setProperty(PropertyKey.CAIRO_WAL_APPLY_TABLE_TIME_QUOTA, maxApplyTimePerTable);
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, splitPartitionThreshold);
        node1.setProperty(PropertyKey.CAIRO_O3_LAST_PARTITION_MAX_SPLITS, o3PartitionSplitMaxCount);
        node1.setProperty(PropertyKey.CAIRO_WAL_MAX_LAG_SIZE, walMaxLagSize);
        // The lag size bounds WAL apply blocks only at block size 0; size the adaptive block the same
        node1.setProperty(PropertyKey.CAIRO_WAL_APPLY_BLOCK_SIZE, walMaxLagSize);
        node1.setProperty(PropertyKey.CAIRO_WAL_APPLY_BLOCK_MAX_ROWS, walApplyBlockMaxRows);
        node1.setProperty(PropertyKey.CAIRO_WAL_MAX_SEGMENT_FILE_DESCRIPTORS_CACHE, maxWalFdCache);
    }

    protected void setFuzzProperties(Rnd rnd) {
        // Force non-handleable errors to be thrown if block application fails
        node1.setProperty(PropertyKey.DEBUG_WAL_APPLY_BLOCK_FAILURE_NO_RETRY, true);
        node1.setProperty(PropertyKey.CAIRO_WAL_APPLY_TABLE_TIME_QUOTA, rnd.nextLong(MAX_WAL_APPLY_TIME_PER_TABLE_CEIL));
        node1.setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, getRndO3PartitionSplit(rnd));
        node1.setProperty(PropertyKey.CAIRO_O3_LAST_PARTITION_MAX_SPLITS, getRndO3PartitionSplitMaxCount(rnd));
        node1.setProperty(PropertyKey.CAIRO_WAL_MAX_LAG_SIZE, getMaxWalSize(rnd));
        node1.setProperty(PropertyKey.CAIRO_WAL_MAX_SEGMENT_FILE_DESCRIPTORS_CACHE, getMaxWalFdCache(rnd));
        node1.setProperty(PropertyKey.CAIRO_WAL_APPLY_LOOK_AHEAD_TXN_COUNT, 1 + rnd.nextInt(200));
        node1.setProperty(PropertyKey.CAIRO_WAL_APPLY_BLOCK_SIZE, getRndWalApplyBlockSize(rnd));
        node1.setProperty(PropertyKey.CAIRO_WAL_APPLY_BLOCK_MAX_ROWS, getRndWalApplyBlockMaxRows(rnd));
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, getRndParquetRowGroupSize(rnd));
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, getRndPartitionCompactionCheckInterval(rnd));
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_IDLE_TIMEOUT, getRndPartitionCompactionIdleTimeout(rnd));
        node1.setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_HOT_COMMITS, getRndPartitionCompactionHotCommits(rnd));
        node1.setProperty(PropertyKey.CAIRO_POSTING_SEAL_GEN_THRESHOLD, getRndPostingSealGenThreshold(rnd));

        int txnCount = Math.max(10, fuzzer.getTransactionCount());
        long walChunk = Math.max(0, rnd.nextInt((int) (3.5 * txnCount)) - txnCount);
        node1.setProperty(PropertyKey.CAIRO_DEFAULT_SEQ_PART_TXN_COUNT, walChunk);

        // Make call to move random even if it will not be used.
        // To avoid ZFS runs being very different to the non-ZFS
        // with the same seeds.
        boolean allowMixedIO = rnd.nextBoolean();
        if (configuration.getFilesFacade().allowMixedIO(root)) {
            node1.setProperty(PropertyKey.DEBUG_CAIRO_ALLOW_MIXED_IO, allowMixedIO);
        }
    }

    // plants purge log faults, see FuzzRunner.setPurgeLogFaultProbability(), with draws from the seeds of the set-up Rnd
    protected void setPurgeLogFaultProbability(double purgeLogFaultProb) {
        fuzzer.setPurgeLogFaultProbability(purgeLogFaultProb, setUpRnd.getSeed0(), setUpRnd.getSeed1());
    }

    /**
     * Draws the parquet O3 dead-bytes rewrite gate for the run: the defaults, low thresholds
     * (ratio 0.1-0.5, max 4-64 KiB) that send most merges to rewrite, or no gate at all. Without
     * the last, commits that re-encode much of a partition cross the gate and never run in place.
     */
    protected void setRndParquetRewriteGate(Rnd rnd) {
        switch (rnd.nextInt(3)) {
            case 0 -> LOG.info().$("parquet rewrite gate: defaults").$();
            case 1 -> {
                final double ratio = 0.1 + rnd.nextDouble() * 0.4;
                final long maxBytes = 4096 + rnd.nextLong(60_000);
                node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_RATIO, String.valueOf(ratio));
                node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_MAX_BYTES, maxBytes);
                LOG.info().$("parquet rewrite gate: low [ratio=").$(ratio).$(", maxBytes=").$(maxBytes).I$();
            }
            default -> {
                node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_RATIO, "1.0");
                node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_MAX_BYTES, Long.MAX_VALUE);
                LOG.info().$("parquet rewrite gate: never on dead bytes").$();
            }
        }
    }

    /**
     * Sets a parquet row group size small enough for fuzz partitions to hold several row groups,
     * plus a random rewrite gate. A single-row-group partition always rewrites, so the default
     * size (100_000) would leave the in-place paths untested.
     */
    protected void setRndParquetO3Properties(Rnd rnd, int minRowGroupSize, int maxRowGroupSize) {
        final int rowGroupSize = minRowGroupSize + rnd.nextInt(maxRowGroupSize - minRowGroupSize + 1);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, rowGroupSize);
        LOG.info().$("parquet row group size: ").$(rowGroupSize).$();
        setRndParquetRewriteGate(rnd);
    }

    protected void setRandomAppendPageSize(Rnd rnd) {
        int minPage = 18;
        setProperty(PropertyKey.CAIRO_WRITER_DATA_APPEND_PAGE_SIZE, 1L << (minPage + rnd.nextInt(22 - minPage))); // MAX page size 4Mb
        long dataAppendPageSize = configuration.getDataAppendPageSize();
        LOG.info().$("dataAppendPageSize=").$(dataAppendPageSize).$();
    }

    protected void setupWriterJobs() throws SqlException {
        WorkerPoolUtils.setupWriterJobs(sharedWorkerPool, engine);
        fuzzer.setHasPoolColumnPurgeJob(!engine.getConfiguration().disableColumnPurgeJob());
        // the first write of the PostingSealPurgeJob of the pool opens a partition of its log
        fuzzer.plantPostingSealPurgeLogFault();
    }

    // Joins every job the caller started, including a partially started batch, so a failure mid-run
    // does not leave background jobs alive against test teardown.
    protected void stopAndJoinJobs(AtomicBoolean stop, ObjList<Thread> jobs) {
        stop.set(true);
        for (int i = 0, n = jobs.size(); i < n; i++) {
            int k = i;
            TestUtils.unchecked(() -> jobs.getQuick(k).join());
        }
    }
}
