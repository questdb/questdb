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

package io.questdb.test.griffin.batch;

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.ReaderScanProfile;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.MmapPrefetchCoordinator;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.vm.MemoryCMRImpl;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.scan.DictionaryConjuncts;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.griffin.engine.table.ParquetRowGroupFilter;
import io.questdb.griffin.engine.table.PushdownFilterCondition;
import io.questdb.griffin.engine.table.parquet.ParquetDecodeProgress;
import io.questdb.griffin.engine.table.parquet.ParquetDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.mp.SOCountDownLatch;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Verifies the mmap-backed Parquet cold-read amplification fixes:
 * <ol>
 *   <li>{@code POSIX_MADV_RANDOM} on {@code data.parquet} while preserving {@link io.questdb.std.MmapCache} sharing
 *       and honoring non-default {@link ReaderScanProfile} sequential hints.</li>
 *   <li>Coordinated {@code MADV_WILLNEED} prefetching in {@link DictionaryConjuncts} for both static predicates and
 *       dynamic runtime filter bindings, across forward/backward/brief scans.</li>
 *   <li>Footer and coalesced page-index tail {@code MADV_WILLNEED} in
 *       {@link ParquetPartitionDecoder#ensureMmapPageIndex()}, including missing/corrupt edge cases.</li>
 *   <li>Initial partition-claim prefetch in {@link TableScan} without opening unrequested future partitions on
 *       {@code LIMIT} queries.</li>
 * </ol>
 */
public class ParquetMmapColdReadOptimizationTest extends AbstractBatchEngineTest {

    private static void assertBatch(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            CharSequence expected
    ) throws Exception {
        final StringSink batchOut = new StringSink();
        final QueryEngine prev = context.getQueryEngine();
        try {
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory f = compiler.compile(sql, context).getRecordCursorFactory();
                 RecordCursor c = f.getCursor(context)) {
                CursorPrinter.println(f.getMetadata(), batchOut);
                while (c.hasNext()) {
                    CursorPrinter.println(c.getRecord(), f.getMetadata(), batchOut);
                }
            }
            TestUtils.assertEquals(sql, expected, batchOut);
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static String rpad(String value, int length, char pad) {
        return value.length() >= length ? value.substring(0, length) : value + String.valueOf(pad).repeat(length - value.length());
    }

    @Test
    public void testDictionaryConjunctsMmapPrefetchRegularDynamicRfBriefAndAlteredSchema() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 500);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 4_096);
            try {
                // 2 Parquet partitions x 40 RGs of 500 rows = 40,000 Parquet rows (> 32-RG lookahead per partition)
                // plus 1 native tail row in 2024-01-03.
                engine.execute(
                        """
                                CREATE TABLE dict_prefetch_pq (
                                    ts TIMESTAMP,
                                    id LONG,
                                    k INT PARQUET(RLE_DICTIONARY),
                                    sym_tag VARCHAR PARQUET(RLE_DICTIONARY),
                                    rf_tag VARCHAR PARQUET(RLE_DICTIONARY),
                                    cat SYMBOL,
                                    payload VARCHAR
                                ) TIMESTAMP(ts) PARTITION BY DAY""",
                        context
                );
                engine.execute(
                        """
                                INSERT INTO dict_prefetch_pq
                                SELECT
                                    ('2024-01-01'::TIMESTAMP + (x - 1) * 4_000_000L)::TIMESTAMP,
                                    x,
                                    (x % 64)::INT,
                                    CASE
                                        WHEN x <= 250 THEN 'needle_start'
                                        WHEN x BETWEEN 19_750 AND 19_950 THEN 'needle_mid'
                                        WHEN x >= 19_990 THEN 'needle_p0_end'
                                        ELSE 'common_' || (x % 16)::VARCHAR
                                    END::VARCHAR,
                                    CASE
                                        WHEN (x - 1) % 500 = 0 THEN 'aaa_min'
                                        WHEN (x - 1) % 500 = 1 THEN 'zzz_max'
                                        WHEN x BETWEEN 19_750 AND 19_950 THEN 'rf_needle_mid'
                                        ELSE 'mid_' || (x % 16)::VARCHAR
                                    END::VARCHAR,
                                    ('cat_' || (x % 12)::VARCHAR)::SYMBOL,
                                    rpad('wide_payload_' || x::VARCHAR, 128, 'w')
                                FROM long_sequence(20_000)""",
                        context
                );
                engine.execute(
                        """
                                INSERT INTO dict_prefetch_pq
                                SELECT
                                    ('2024-01-02'::TIMESTAMP + (x - 1) * 4_000_000L)::TIMESTAMP,
                                    20_000 + x,
                                    ((20_000 + x) % 64)::INT,
                                    CASE
                                        WHEN x BETWEEN 10_000 AND 10_200 THEN 'needle_mid'
                                        WHEN x >= 19_980 THEN 'needle_end'
                                        ELSE 'common_' || (x % 16)::VARCHAR
                                    END::VARCHAR,
                                    CASE
                                        WHEN (x - 1) % 500 = 0 THEN 'aaa_min'
                                        WHEN (x - 1) % 500 = 1 THEN 'zzz_max'
                                        WHEN x BETWEEN 10_000 AND 10_200 THEN 'rf_needle_mid'
                                        WHEN x >= 19_980 THEN 'rf_needle_end'
                                        ELSE 'mid_' || (x % 16)::VARCHAR
                                    END::VARCHAR,
                                    ('cat_' || ((20_000 + x) % 12)::VARCHAR)::SYMBOL,
                                    rpad('wide_payload_' || (20_000 + x)::VARCHAR, 128, 'w')
                                FROM long_sequence(20_000)""",
                        context
                );
                engine.execute(
                        "INSERT INTO dict_prefetch_pq VALUES ('2024-01-03T00:00:00', 99_999, 1, 'tail_tag', 'tail_rf', 'cat_0', 'tail')",
                        context
                );
                engine.execute("ALTER TABLE dict_prefetch_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'", context);

                engine.execute(
                        """
                                CREATE TABLE dict_prefetch_dim (
                                    rf_tag VARCHAR,
                                    lbl VARCHAR
                                )""",
                        context
                );
                engine.execute(
                        "INSERT INTO dict_prefetch_dim VALUES ('rf_needle_mid', 'matched_mid'), ('rf_needle_end', 'matched_end')",
                        context
                );
            } finally {
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 1_048_576);
            }

            final String expectedNeedleMidCountSum = "count\tsum\n402\t10039950\n";
            final StringBuilder expectedNeedleMidDesc = new StringBuilder("id\tsym_tag\n");
            for (long id = 30_200; id >= 30_000; id--) {
                expectedNeedleMidDesc.append(id).append("\tneedle_mid\n");
            }
            for (long id = 19_950; id >= 19_750; id--) {
                expectedNeedleMidDesc.append(id).append("\tneedle_mid\n");
            }
            final StringBuilder expectedNeedleStartLim5 = new StringBuilder("id\tsym_tag\tpayload\n");
            for (long id = 1; id <= 5; id++) {
                expectedNeedleStartLim5.append(id).append("\tneedle_start\t").append(rpad("wide_payload_" + id, 128, 'w')).append('\n');
            }
            final StringBuilder expectedNeedleEndLim5 = new StringBuilder("id\tsym_tag\tpayload\n");
            for (long id = 39_980; id <= 39_984; id++) {
                expectedNeedleEndLim5.append(id).append("\tneedle_end\t").append(rpad("wide_payload_" + id, 128, 'w')).append('\n');
            }
            long rfJoinCount = 0;
            long rfJoinSum = 0;
            final StringBuilder expectedChainedRf = new StringBuilder("id\tlbl\n");
            for (long x = 1; x <= 20_000; x++) {
                if ((x - 1) % 500 != 0 && (x - 1) % 500 != 1 && x >= 19_750 && x <= 19_950) {
                    rfJoinCount++;
                    rfJoinSum += x;
                    if (x % 12 == 2) {
                        expectedChainedRf.append(x).append("\tmatched_mid\n");
                    }
                }
            }
            for (long x = 1; x <= 20_000; x++) {
                final long id = 20_000 + x;
                if ((x - 1) % 500 != 0 && (x - 1) % 500 != 1) {
                    final String lbl;
                    if (x >= 10_000 && x <= 10_200) {
                        lbl = "matched_mid";
                    } else if (x >= 19_980) {
                        lbl = "matched_end";
                    } else {
                        lbl = null;
                    }
                    if (lbl != null) {
                        rfJoinCount++;
                        rfJoinSum += id;
                        if (id % 12 == 2) {
                            expectedChainedRf.append(id).append('\t').append(lbl).append('\n');
                        }
                    }
                }
            }
            final String expectedRfJoinCountSum = "count\tsum\n" + rfJoinCount + '\t' + rfJoinSum + '\n';

            final String prevMode = configuration.getBatchReadMode().getName();
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
            try {
                // 1a. Selective dictionary-filtered scan ('needle_mid' survives in only 4 of 80 RGs):
                //     stateless RG pruning skips all ~76 pruned RGs on both initial claim and cross-partition prefetch!
                MmapPrefetchCoordinator.resetGlobalCounters();
                DictionaryConjuncts.resetGlobalPrefetchCounters();
                assertBatch(
                        compiler,
                        context,
                        "SELECT count(), sum(id) FROM dict_prefetch_pq WHERE sym_tag = 'needle_mid'",
                        expectedNeedleMidCountSum
                );
                Assert.assertTrue(
                        "expected DictionaryConjuncts mmap prefetch calls > 0",
                        DictionaryConjuncts.getGlobalMmapPrefetchCalls() > 0
                );
                Assert.assertTrue(
                        "pruned RGs must not be prefetched for selective dictionary filter, prefetched="
                                + MmapPrefetchCoordinator.getGlobalPrefetchedRgs(),
                        MmapPrefetchCoordinator.getGlobalPrefetchedRgs() <= 5
                );

                // 1b. Full forward dictionary-filtered scan where ALL 80 RGs survive (2 partitions x 40 RGs > 32 lookahead):
                //     DictionaryConjuncts must coordinate MADV_WILLNEED and advance frontier past initial 32 RGs.
                long common0Count = 0;
                long common0Sum = 0;
                for (long x = 1; x <= 20_000; x++) {
                    if (x > 250 && !(x >= 19_750 && x <= 19_950) && x < 19_990 && (x % 16) == 0) {
                        common0Count++;
                        common0Sum += x;
                    }
                    if (!(x >= 10_000 && x <= 10_200) && x < 19_980 && (x % 16) == 0) {
                        common0Count++;
                        common0Sum += 20_000 + x;
                    }
                }
                final String expectedCommon0CountSum = "count\tsum\n" + common0Count + '\t' + common0Sum + '\n';
                MmapPrefetchCoordinator.resetGlobalCounters();
                DictionaryConjuncts.resetGlobalPrefetchCounters();
                assertBatch(
                        compiler,
                        context,
                        "SELECT count(), sum(id) FROM dict_prefetch_pq WHERE sym_tag = 'common_0'",
                        expectedCommon0CountSum
                );
                Assert.assertTrue(
                        "expected DictionaryConjuncts mmap prefetch calls > 0",
                        DictionaryConjuncts.getGlobalMmapPrefetchCalls() > 0
                );
                Assert.assertTrue(
                        "expected DictionaryConjuncts to advance prefetched RGs beyond initial 32-RG window",
                        DictionaryConjuncts.getGlobalMmapPrefetchedRgs() > 0
                );
                Assert.assertEquals(
                        MmapPrefetchCoordinator.DEFAULT_MAX_LOOKAHEAD_RGS,
                        MmapPrefetchCoordinator.getGlobalMaxLookaheadObserved()
                );

                // 2a. Selective backward dictionary-filtered scan (ORDER BY ts DESC):
                MmapPrefetchCoordinator.resetGlobalCounters();
                DictionaryConjuncts.resetGlobalPrefetchCounters();
                assertBatch(
                        compiler,
                        context,
                        "SELECT id, sym_tag FROM dict_prefetch_pq WHERE sym_tag = 'needle_mid' ORDER BY ts DESC",
                        expectedNeedleMidDesc
                );
                Assert.assertTrue(
                        "backward dictionary scan must invoke mmap prefetch",
                        DictionaryConjuncts.getGlobalMmapPrefetchCalls() > 0
                );
                Assert.assertTrue(
                        "pruned RGs must not be prefetched on backward selective dictionary filter, prefetched="
                                + MmapPrefetchCoordinator.getGlobalPrefetchedRgs(),
                        MmapPrefetchCoordinator.getGlobalPrefetchedRgs() <= 5
                );

                // 2b. Full backward dictionary-filtered scan across all 80 surviving RGs (ORDER BY ts DESC):
                MmapPrefetchCoordinator.resetGlobalCounters();
                DictionaryConjuncts.resetGlobalPrefetchCounters();
                assertBatch(
                        compiler,
                        context,
                        "SELECT count(), sum(id) FROM (SELECT id FROM dict_prefetch_pq WHERE sym_tag = 'common_0' ORDER BY ts DESC)",
                        expectedCommon0CountSum
                );
                Assert.assertTrue(
                        "backward 80-RG dictionary scan must invoke mmap prefetch",
                        DictionaryConjuncts.getGlobalMmapPrefetchCalls() > 0
                );
                Assert.assertTrue(
                        "backward 80-RG dictionary scan must prefetch RGs past 32-RG window",
                        DictionaryConjuncts.getGlobalMmapPrefetchedRgs() > 0
                );

                // 3. Brief small-LIMIT dictionary scan finishing in RG 0: lookahead must stay 0!
                MmapPrefetchCoordinator.resetGlobalCounters();
                DictionaryConjuncts.resetGlobalPrefetchCounters();
                assertBatch(
                        compiler,
                        context,
                        "SELECT id, sym_tag, payload FROM dict_prefetch_pq WHERE sym_tag = 'needle_start' LIMIT 5",
                        expectedNeedleStartLim5
                );
                Assert.assertEquals(
                        "brief LIMIT 5 finishing in RG 0 must keep lookahead at 0",
                        0,
                        MmapPrefetchCoordinator.getGlobalMaxLookaheadObserved()
                );
                Assert.assertTrue(
                        "brief dictionary scan must still invoke coordinated prefetch for RG 0",
                        DictionaryConjuncts.getGlobalMmapPrefetchCalls() > 0
                );

                // 4. Selective small-LIMIT dictionary scan hitting only at end of partition 1 (RG 79):
                //    lookahead must ramp up > 0 cleanly!
                MmapPrefetchCoordinator.resetGlobalCounters();
                DictionaryConjuncts.resetGlobalPrefetchCounters();
                assertBatch(
                        compiler,
                        context,
                        "SELECT id, sym_tag, payload FROM dict_prefetch_pq WHERE sym_tag = 'needle_end' LIMIT 5",
                        expectedNeedleEndLim5
                );
                Assert.assertTrue(
                        "selective small-LIMIT dictionary scan across many RGs must ramp lookahead > 0",
                        MmapPrefetchCoordinator.getGlobalMaxLookaheadObserved() > 0
                );
                Assert.assertTrue(
                        "selective small-LIMIT dictionary scan must prefetch RGs",
                        DictionaryConjuncts.getGlobalMmapPrefetchedRgs() > 0
                );

                // 5. Dynamic runtime filter (rfBindings) dictionary pushdown on hash join across all 80 RGs:
                MmapPrefetchCoordinator.resetGlobalCounters();
                DictionaryConjuncts.resetGlobalPrefetchCounters();
                final String rfJoinSql = "SELECT /*+ leading(f d) runtime_filter */ count(), sum(f.id) "
                        + "FROM dict_prefetch_pq f JOIN dict_prefetch_dim d ON f.rf_tag = d.rf_tag "
                        + "WHERE f.ts < '2024-01-03'";
                assertBatch(compiler, context, rfJoinSql, expectedRfJoinCountSum);
                Assert.assertTrue(
                        "dynamic runtime filter dictionary scan must invoke mmap prefetch",
                        DictionaryConjuncts.getGlobalMmapPrefetchCalls() > 0
                );
                Assert.assertTrue(
                        "dynamic runtime filter dictionary scan must prefetch RGs across 40-RG partitions",
                        DictionaryConjuncts.getGlobalMmapPrefetchedRgs() > 0
                );

                // 6. Chained Stage-0 RF + Stage-1 static dictionary filter:
                MmapPrefetchCoordinator.resetGlobalCounters();
                DictionaryConjuncts.resetGlobalPrefetchCounters();
                final String chainedRfSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.lbl "
                        + "FROM dict_prefetch_pq f JOIN dict_prefetch_dim d ON f.rf_tag = d.rf_tag "
                        + "WHERE f.cat = 'cat_2' ORDER BY f.id";
                assertBatch(compiler, context, chainedRfSql, expectedChainedRf);
                Assert.assertTrue(
                        "chained RF + static dictionary scan must invoke mmap prefetch",
                        DictionaryConjuncts.getGlobalMmapPrefetchCalls() > 0
                );
                Assert.assertTrue(
                        "chained RF + static dictionary scan must prefetch RGs",
                        DictionaryConjuncts.getGlobalMmapPrefetchedRgs() > 0
                );

                // 7. Schema evolution (column added after Parquet conversion -> absent in Parquet partitions):
                engine.execute("ALTER TABLE dict_prefetch_pq ADD COLUMN added_tag VARCHAR", context);
                assertBatch(
                        compiler,
                        context,
                        "SELECT count(), sum(id) FROM dict_prefetch_pq WHERE sym_tag = 'needle_mid' AND added_tag IS NULL",
                        expectedNeedleMidCountSum
                );

                // 8. Explicit IO mode (chunks != null): DictionaryConjuncts must NOT trigger mmap prefetch!
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
                DictionaryConjuncts.resetGlobalPrefetchCounters();
                assertBatch(
                        compiler,
                        context,
                        "SELECT count(), sum(id) FROM dict_prefetch_pq WHERE sym_tag = 'needle_mid'",
                        expectedNeedleMidCountSum
                );
                Assert.assertEquals(
                        "explicit io mode must never invoke mmap dictionary prefetch",
                        0L,
                        DictionaryConjuncts.getGlobalMmapPrefetchCalls()
                );
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, prevMode);
            }
        });
    }

    @Test
    public void testEnsureMmapPageIndexFooterAndTailPrefetchAndCorruptEdgeCases() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 4_096);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "snappy");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_MIN_COMPRESSION_RATIO, "0.0");
        final String prevMode = configuration.getBatchReadMode().getName();
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        try {
            assertMemoryLeak(() -> {
                execute(
                        """
                                CREATE TABLE pi_prefetch_pq (
                                    ts TIMESTAMP,
                                    k LONG PARQUET(PLAIN),
                                    payload VARCHAR
                                ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL"""
                );
                execute(
                        """
                                INSERT INTO pi_prefetch_pq
                                SELECT
                                    ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP,
                                    x,
                                    rpad('p_' || x::VARCHAR, 96, 'x')
                                FROM long_sequence(20_000)"""
                );
                execute("INSERT INTO pi_prefetch_pq VALUES ('2024-01-02T00:00:00', 99_999, 'tail')");
                execute("ALTER TABLE pi_prefetch_pq CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
                engine.releaseAllReaders();

                // 1. Direct ParquetPartitionDecoder.ensureMmapPageIndex() prefetches footer + tail ONCE and caches.
                try (TableReader reader = getReader("pi_prefetch_pq")) {
                    Assert.assertEquals(PartitionFormat.PARQUET, reader.getPartitionFormatFromMetadata(0));
                    reader.openPartition(0);

                    ParquetPartitionDecoder.resetGlobalPageIndexPrefetchCounters();
                    final ParquetPartitionDecoder decoder = reader.getAndInitParquetPartitionDecoder(0);
                    final long expectedFooterLen = decoder.metadata().getParquetFooterLength();
                    final long expectedFooterOff = decoder.metadata().getParquetFooterOffset();

                    final long piPtr = decoder.ensureMmapPageIndex();
                    Assert.assertNotEquals("expected valid FilePageIndex pointer", 0L, piPtr);
                    Assert.assertEquals(1L, ParquetPartitionDecoder.getGlobalPageIndexFooterPrefetchCalls());
                    Assert.assertEquals(expectedFooterLen, ParquetPartitionDecoder.getGlobalPageIndexFooterPrefetchBytes());
                    Assert.assertEquals(1L, ParquetPartitionDecoder.getGlobalPageIndexTailPrefetchCalls());
                    Assert.assertTrue(
                            "tail prefetch bytes must be positive and bounded by footerOff",
                            ParquetPartitionDecoder.getGlobalPageIndexTailPrefetchBytes() > 0
                                    && ParquetPartitionDecoder.getGlobalPageIndexTailPrefetchBytes() <= expectedFooterOff
                    );

                    // Second call on same decoder is idempotent -> 0 additional prefetch calls.
                    Assert.assertEquals(piPtr, decoder.ensureMmapPageIndex());
                    Assert.assertEquals(1L, ParquetPartitionDecoder.getGlobalPageIndexFooterPrefetchCalls());
                    Assert.assertEquals(1L, ParquetPartitionDecoder.getGlobalPageIndexTailPrefetchCalls());

                    // Shallow copy inherits isPageIndexAttempted + pageIndexPtr -> 0 additional prefetch calls.
                    try (ParquetPartitionDecoder copy = new ParquetPartitionDecoder()) {
                        copy.of(decoder);
                        Assert.assertEquals(piPtr, copy.ensureMmapPageIndex());
                        Assert.assertEquals(1L, ParquetPartitionDecoder.getGlobalPageIndexFooterPrefetchCalls());
                        Assert.assertEquals(1L, ParquetPartitionDecoder.getGlobalPageIndexTailPrefetchCalls());
                    }

                    // 2. Fresh decoder bound to same mapped regions: pruneRowGroupPagesWithRf() triggers footer + tail ONCE.
                    try (
                            ParquetPartitionDecoder fresh = new ParquetPartitionDecoder();
                            DirectLongList filters = new DirectLongList(ParquetRowGroupFilter.LONGS_PER_FILTER, MemoryTag.NATIVE_DEFAULT);
                            DirectLongList outRanges = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT)
                    ) {
                        fresh.of(
                                decoder.getParquetMetaAddr(),
                                decoder.getParquetMetaSize(),
                                decoder.getParquetAddr(),
                                decoder.getParquetSize(),
                                MemoryTag.NATIVE_PARQUET_PARTITION_DECODER
                        );
                        ParquetPartitionDecoder.resetGlobalPageIndexPrefetchCounters();

                        final long valBuf = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                        try {
                            Unsafe.putLong(valBuf, 10_000L);
                            final int kPqIdx = fresh.metadata().getColumnIndex("k");
                            Assert.assertTrue(kPqIdx >= 0);
                            filters.add(ParquetRowGroupFilter.encodeColumnCountAndOp(kPqIdx, 1, PushdownFilterCondition.OP_EQ));
                            filters.add(valBuf);
                            filters.add(ColumnType.LONG);

                            final int rangeCount = fresh.pruneRowGroupPagesWithRf(0, filters, valBuf + Long.BYTES, null, null, outRanges);
                            Assert.assertTrue("expected page pruning to narrow RG to >= 1 surviving range", rangeCount >= 1);
                            Assert.assertEquals(1L, ParquetPartitionDecoder.getGlobalPageIndexFooterPrefetchCalls());
                            Assert.assertEquals(1L, ParquetPartitionDecoder.getGlobalPageIndexTailPrefetchCalls());

                            // Subsequent computeRgPageSlices() reuses cached FilePageIndex with 0 extra prefetch calls.
                            final int slices = fresh.computeRgPageSlices(0, null, 0, 20_000, 4, 1_000, outRanges);
                            Assert.assertTrue("expected >= 2 page-aligned slices", slices >= 2);
                            Assert.assertEquals(1L, ParquetPartitionDecoder.getGlobalPageIndexFooterPrefetchCalls());
                            Assert.assertEquals(1L, ParquetPartitionDecoder.getGlobalPageIndexTailPrefetchCalls());
                        } finally {
                            Unsafe.free(valBuf, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                        }
                    }

                    // 3. Unopened decoder (parquetAddr == 0) returns 0 with 0 prefetch calls.
                    try (ParquetPartitionDecoder unopened = new ParquetPartitionDecoder()) {
                        ParquetPartitionDecoder.resetGlobalPageIndexPrefetchCounters();
                        Assert.assertEquals(0L, unopened.ensureMmapPageIndex());
                        Assert.assertEquals(0L, ParquetPartitionDecoder.getGlobalPageIndexFooterPrefetchCalls());
                        Assert.assertEquals(0L, ParquetPartitionDecoder.getGlobalPageIndexTailPrefetchCalls());
                    }

                    // 4. Corrupt Thrift footer bytes (zeroed footer in a private copy):
                    //    footer prefetch runs once, createPageIndexFromFooter safely returns 0, tail prefetch NEVER runs.
                    final long fileSize = decoder.getParquetSize();
                    final long copyBuf = Unsafe.malloc(fileSize, MemoryTag.NATIVE_DEFAULT);
                    try {
                        Vect.memcpy(copyBuf, decoder.getParquetAddr(), fileSize);
                        Vect.memset(copyBuf + expectedFooterOff, expectedFooterLen, 0);
                        try (ParquetPartitionDecoder corrupt = new ParquetPartitionDecoder()) {
                            corrupt.of(
                                    decoder.getParquetMetaAddr(),
                                    decoder.getParquetMetaSize(),
                                    copyBuf,
                                    fileSize,
                                    MemoryTag.NATIVE_PARQUET_PARTITION_DECODER
                            );
                            ParquetPartitionDecoder.resetGlobalPageIndexPrefetchCounters();
                            Assert.assertEquals(0L, corrupt.ensureMmapPageIndex());
                            Assert.assertEquals(1L, ParquetPartitionDecoder.getGlobalPageIndexFooterPrefetchCalls());
                            Assert.assertEquals(0L, ParquetPartitionDecoder.getGlobalPageIndexTailPrefetchCalls());

                            // Second call is cached as attempted -> 0 additional prefetch calls.
                            Assert.assertEquals(0L, corrupt.ensureMmapPageIndex());
                            Assert.assertEquals(1L, ParquetPartitionDecoder.getGlobalPageIndexFooterPrefetchCalls());
                            Assert.assertEquals(0L, ParquetPartitionDecoder.getGlobalPageIndexTailPrefetchCalls());
                        }

                        // 5. Truncated parquetSize (footerOff + footerLen > parquetSize):
                        //    rejected before issuing any MADV_WILLNEED (0 footer, 0 tail calls).
                        final ParquetMetaFileReader tmpMeta = new ParquetMetaFileReader();
                        try {
                            tmpMeta.of(decoder.getParquetMetaAddr(), decoder.getParquetMetaSize());
                            Assert.assertTrue(tmpMeta.resolveFooter(fileSize));
                            try (ParquetPartitionDecoder truncated = new ParquetPartitionDecoder()) {
                                truncated.of(tmpMeta, copyBuf, Math.max(1L, expectedFooterOff), MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                                ParquetPartitionDecoder.resetGlobalPageIndexPrefetchCounters();
                                Assert.assertEquals(0L, truncated.ensureMmapPageIndex());
                                Assert.assertEquals(0L, ParquetPartitionDecoder.getGlobalPageIndexFooterPrefetchCalls());
                                Assert.assertEquals(0L, ParquetPartitionDecoder.getGlobalPageIndexTailPrefetchCalls());
                            }
                        } finally {
                            tmpMeta.clear();
                        }
                    } finally {
                        Unsafe.free(copyBuf, fileSize, MemoryTag.NATIVE_DEFAULT);
                    }

                    // 6. Concurrent 8-worker cold ensureMmapPageIndex() race on a shared decoder:
                    //    double-checked locking guarantees footer + tail prefetch execute strictly ONCE.
                    try (ParquetPartitionDecoder sharedCold = new ParquetPartitionDecoder()) {
                        sharedCold.of(
                                decoder.getParquetMetaAddr(),
                                decoder.getParquetMetaSize(),
                                decoder.getParquetAddr(),
                                decoder.getParquetSize(),
                                MemoryTag.NATIVE_PARQUET_PARTITION_DECODER
                        );
                        ParquetPartitionDecoder.resetGlobalPageIndexPrefetchCounters();

                        final int workers = 8;
                        final long[] ptrs = new long[workers];
                        final CyclicBarrier barrier = new CyclicBarrier(workers);
                        final AtomicReference<Throwable> failure = new AtomicReference<>();
                        final ObjList<Thread> threads = new ObjList<>(workers);
                        for (int t = 0; t < workers; t++) {
                            final int idx = t;
                            final Thread th = new Thread(() -> {
                                try {
                                    barrier.await();
                                    ptrs[idx] = sharedCold.ensureMmapPageIndex();
                                } catch (Throwable th1) {
                                    failure.compareAndSet(null, th1);
                                }
                            });
                            threads.add(th);
                            th.start();
                        }
                        for (int t = 0; t < workers; t++) {
                            threads.getQuick(t).join();
                        }
                        if (failure.get() != null) {
                            throw new AssertionError("concurrent ensureMmapPageIndex failed", failure.get());
                        }
                        Assert.assertNotEquals("expected non-zero FilePageIndex pointer", 0L, ptrs[0]);
                        for (int t = 1; t < workers; t++) {
                            Assert.assertEquals("all concurrent workers must observe identical FilePageIndex pointer", ptrs[0], ptrs[t]);
                        }
                        Assert.assertEquals(
                                "concurrent cold ensureMmapPageIndex must prefetch footer strictly once",
                                1L,
                                ParquetPartitionDecoder.getGlobalPageIndexFooterPrefetchCalls()
                        );
                        Assert.assertEquals(
                                "concurrent cold ensureMmapPageIndex must prefetch page-index tail strictly once",
                                1L,
                                ParquetPartitionDecoder.getGlobalPageIndexTailPrefetchCalls()
                        );
                    }
                }

                // 7. End-to-end SQL query exercising mmap Page Index pruning on a cold reader.
                final StringBuilder expectedPiRows = new StringBuilder("k\tpayload\n");
                for (long k = 10_000; k <= 10_020; k++) {
                    expectedPiRows.append(k).append('\t').append(rpad("p_" + k, 96, 'x')).append('\n');
                }
                engine.releaseAllReaders();
                ParquetPartitionDecoder.resetGlobalPageIndexPrefetchCounters();
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    assertBatch(
                            compiler,
                            sqlExecutionContext,
                            "SELECT k, payload FROM pi_prefetch_pq WHERE ts IN '2024-01-01' AND k BETWEEN 10_000 AND 10_020 ORDER BY k",
                            expectedPiRows
                    );
                }
                Assert.assertTrue(
                        "expected SQL mmap page-index query to prefetch footer",
                        ParquetPartitionDecoder.getGlobalPageIndexFooterPrefetchCalls() >= 1
                );
                Assert.assertTrue(
                        "expected SQL mmap page-index query to prefetch page-index tail",
                        ParquetPartitionDecoder.getGlobalPageIndexTailPrefetchCalls() >= 1
                );
            });
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, prevMode);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 1_048_576);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_MIN_COMPRESSION_RATIO, "1.2");
        }
    }

    @Test
    public void testMemoryCmrRandomAccessPreservesMmapCacheAndResetsLifecycle() throws Exception {
        Assert.assertEquals(Files.POSIX_MADV_RANDOM > -1, FilesFacadeImpl.INSTANCE.isMadviseRandomSupported());

        final RandomTrackingFilesFacade trackingFf = new RandomTrackingFilesFacade(true);
        assertMemoryLeak(trackingFf, () -> {
            final boolean prevFsCache = Files.FS_CACHE_ENABLED;
            Files.FS_CACHE_ENABLED = true;
            try (Path filePath = new Path().of(root).concat("random_access_test.parquet")) {
                final long initialSize = 16 * 1024;
                final long largerSize = 64 * 1024;
                final long rwFd = trackingFf.openCleanRW(filePath.$(), largerSize);
                Assert.assertTrue(rwFd > 0);
                // Write a valid 8-byte header size so ofWithSizeFromHeader() can test reset behavior.
                final long headerBuf = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                try {
                    Unsafe.putLong(headerBuf, initialSize);
                    Assert.assertEquals(Long.BYTES, trackingFf.write(rwFd, headerBuf, Long.BYTES, 0));
                } finally {
                    Unsafe.free(headerBuf, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                }
                trackingFf.close(rwFd);

                // 1. Two MemoryCMRImpl instances with setRandomAccess(true) and madviseOpts == -1 share MmapCache
                //    and issue madviseRandom STRICTLY ONCE for the shared VMA!
                trackingFf.reset();
                final long reuseBefore = Files.getMmapReuseCount();
                try (MemoryCMRImpl mem1 = new MemoryCMRImpl()) {
                    mem1.setRandomAccess(true);
                    mem1.of(trackingFf, filePath.$(), initialSize, initialSize, MemoryTag.MMAP_DEFAULT, 0, -1);
                    try (MemoryCMRImpl mem2 = new MemoryCMRImpl()) {
                        mem2.setRandomAccess(true);
                        mem2.of(trackingFf, filePath.$(), initialSize, initialSize, MemoryTag.MMAP_DEFAULT, 0, -1);

                        Assert.assertEquals(
                                "setRandomAccess(true) with madviseOpts == -1 must preserve MmapCache sharing",
                                mem1.addressOf(0),
                                mem2.addressOf(0)
                        );
                        Assert.assertEquals(reuseBefore + 1, Files.getMmapReuseCount());
                        Assert.assertEquals("must NOT bypass MmapCache via mmapNoCache", 0, trackingFf.mmapNoCacheCount.get());
                        Assert.assertFalse(mem1.hasMadviseOpts());
                        Assert.assertFalse(mem2.hasMadviseOpts());
                        Assert.assertEquals(
                                "shared MmapCache VMA must be random-advised strictly once across readers",
                                1,
                                trackingFf.randomCalls.size()
                        );
                        Assert.assertEquals(initialSize, trackingFf.randomCalls.get(0).len);
                    }

                    // 2. With mem2 closed (MmapCache record.count == 1), in-place mremap growth resets
                    //    record.isRandomAdvised and re-advises the grown VMA once with largerSize.
                    mem1.changeSize(largerSize);
                    Assert.assertEquals(
                            "in-place mremap growth must re-advise grown VMA once",
                            2,
                            trackingFf.randomCalls.size()
                    );
                    Assert.assertEquals(largerSize, trackingFf.randomCalls.get(1).len);

                    // Same-size changeSize when address doesn't change does NOT re-advise.
                    mem1.changeSize(largerSize);
                    Assert.assertEquals(2, trackingFf.randomCalls.size());
                }

                // 2b. Growing via changeSize when record.count > 1 allocates a new MmapCache record and advises it once.
                trackingFf.reset();
                try (MemoryCMRImpl mem1 = new MemoryCMRImpl(); MemoryCMRImpl mem2 = new MemoryCMRImpl()) {
                    mem1.setRandomAccess(true);
                    mem2.setRandomAccess(true);
                    mem1.of(trackingFf, filePath.$(), initialSize, initialSize, MemoryTag.MMAP_DEFAULT, 0, -1);
                    mem2.of(trackingFf, filePath.$(), initialSize, initialSize, MemoryTag.MMAP_DEFAULT, 0, -1);
                    Assert.assertEquals(1, trackingFf.randomCalls.size());

                    mem1.changeSize(largerSize);
                    Assert.assertEquals(2, trackingFf.randomCalls.size());
                    Assert.assertEquals(largerSize, trackingFf.randomCalls.get(1).len);

                    // mem2 growing into mem1's already-advised larger cached mapping emits 0 extra calls!
                    mem2.changeSize(largerSize);
                    Assert.assertEquals(mem1.addressOf(0), mem2.addressOf(0));
                    Assert.assertEquals(2, trackingFf.randomCalls.size());
                }

                // 3. Explicit madviseOpts != -1 (SEQUENTIAL) takes precedence over setRandomAccess(true).
                trackingFf.reset();
                try (MemoryCMRImpl mem = new MemoryCMRImpl()) {
                    mem.setRandomAccess(true);
                    mem.of(trackingFf, filePath.$(), initialSize, initialSize, MemoryTag.MMAP_DEFAULT, 0, trackingFf.getPosixMadvSequential());
                    Assert.assertTrue(mem.hasMadviseOpts());
                    Assert.assertEquals(1, trackingFf.mmapNoCacheCount.get());
                    Assert.assertEquals(1, trackingFf.sequentialCount.get());
                    Assert.assertEquals(0, trackingFf.randomCalls.size());

                    // 4. smallFile() resets isRandomAccess to false.
                    trackingFf.reset();
                    mem.smallFile(trackingFf, filePath.$(), MemoryTag.MMAP_DEFAULT);
                    Assert.assertEquals(0, trackingFf.randomCalls.size());

                    // 5. ofWithSizeFromHeader() resets isRandomAccess to false (protects _pm sidecars).
                    mem.setRandomAccess(true);
                    trackingFf.reset();
                    mem.ofWithSizeFromHeader(trackingFf, filePath.$(), MemoryTag.MMAP_DEFAULT);
                    Assert.assertEquals(0, trackingFf.randomCalls.size());
                }

                // 6. Concurrent 4-thread cold open race converges on one shared MmapCache VMA
                //    with 0 mmapNoCache and AT MOST ONE madviseRandom call!
                final long anchorFd = trackingFf.openRO(filePath.$());
                Assert.assertTrue(anchorFd > 0);
                try {
                    trackingFf.reset();
                    final int nThreads = 4;
                    final MemoryCMRImpl[] mems = new MemoryCMRImpl[nThreads];
                    final long[] addrs = new long[nThreads];
                    final CyclicBarrier barrier = new CyclicBarrier(nThreads);
                    final SOCountDownLatch done = new SOCountDownLatch(nThreads);
                    final AtomicInteger errors = new AtomicInteger();
                    try {
                        for (int i = 0; i < nThreads; i++) {
                            mems[i] = new MemoryCMRImpl();
                            mems[i].setRandomAccess(true);
                        }
                        for (int i = 0; i < nThreads; i++) {
                            final int idx = i;
                            new Thread(() -> {
                                try {
                                    barrier.await();
                                    try (Path p = new Path().of(filePath)) {
                                        mems[idx].of(trackingFf, p.$(), initialSize, initialSize, MemoryTag.MMAP_DEFAULT, 0, -1);
                                        addrs[idx] = mems[idx].addressOf(0);
                                    }
                                } catch (Throwable th) {
                                    LOG.error().$("concurrent random-access map failed: ").$(th).$();
                                    errors.incrementAndGet();
                                } finally {
                                    done.countDown();
                                }
                            }).start();
                        }
                        done.await();
                        Assert.assertEquals(0, errors.get());
                        Assert.assertTrue(addrs[0] != 0);
                        for (int i = 1; i < nThreads; i++) {
                            Assert.assertEquals("all concurrent readers must share one MmapCache VMA", addrs[0], addrs[i]);
                        }
                        Assert.assertEquals(0, trackingFf.mmapNoCacheCount.get());
                        Assert.assertEquals(
                                "concurrent readers sharing one MmapCache VMA must issue madviseRandom strictly once",
                                1,
                                trackingFf.randomCalls.size()
                        );
                        Assert.assertEquals(initialSize, trackingFf.randomCalls.get(0).len);
                    } finally {
                        for (MemoryCMRImpl m : mems) {
                            if (m != null) {
                                m.close();
                            }
                        }
                    }
                } finally {
                    trackingFf.close(anchorFd);
                }

                // 7. Uncached mapping (FS_CACHE_ENABLED = false -> tryAcquireRandomHint returns -1)
                //    falls back cleanly to ff.madviseRandom(pageAddress, size).
                Files.FS_CACHE_ENABLED = false;
                try {
                    trackingFf.reset();
                    try (MemoryCMRImpl mem = new MemoryCMRImpl()) {
                        mem.setRandomAccess(true);
                        mem.of(trackingFf, filePath.$(), initialSize, initialSize, MemoryTag.MMAP_DEFAULT, 0, -1);
                        Assert.assertEquals(1, trackingFf.randomCalls.size());
                        Assert.assertEquals(initialSize, trackingFf.randomCalls.get(0).len);
                    }
                } finally {
                    Files.FS_CACHE_ENABLED = true;
                }

                // 8. Facade reporting isMadviseRandomSupported() == false emits zero random madvise calls.
                final RandomTrackingFilesFacade unsupportedFf = new RandomTrackingFilesFacade(false);
                try (MemoryCMRImpl mem = new MemoryCMRImpl()) {
                    mem.setRandomAccess(true);
                    mem.of(unsupportedFf, filePath.$(), initialSize, initialSize, MemoryTag.MMAP_DEFAULT, 0, -1);
                    Assert.assertEquals(0, unsupportedFf.randomCalls.size());
                }
            } finally {
                Files.FS_CACHE_ENABLED = prevFsCache;
            }
        });
    }

    @Test
    public void testMmapPrefetchCoordinatorConcurrentSetLookaheadNoTornPairs() throws Exception {
        assertMemoryLeak(() -> {
            final int totalRgs = 400_000;
            final long rgBytes = 1L << 20; // 1 MiB per RG
            final int stateALookahead = 1;
            final long stateABudget = 10L << 20; // fresh RG -> count = 2, maxBytes = 10 MiB
            final int stateBLookahead = 10;
            final long stateBBudget = 3L << 20;  // fresh RG -> count = 3, maxBytes = 3 MiB
            // Torn pairs would produce (count = 2, maxBytes = 3 MiB) or (count = 10, maxBytes = 10 MiB)!

            final int readerCount = 4;
            final int itersPerReader = 2_000;
            final int stride = 40; // > default lookahead + 1 (33) so per-iteration windows never overlap

            try (DirectIntList cols = new DirectIntList(2, MemoryTag.NATIVE_DEFAULT)) {
                cols.add(0);
                cols.add(ColumnType.LONG);

                for (boolean includeConcurrentReset : new boolean[]{false, true}) {
                    final AtomicInteger observedCalls = new AtomicInteger();
                    final AtomicReference<String> tornError = new AtomicReference<>();
                    final ParquetDecoder spyDecoder = new LookaheadInvariantDecoder(
                            totalRgs,
                            rgBytes,
                            includeConcurrentReset,
                            observedCalls,
                            tornError
                    );
                    final MmapPrefetchCoordinator coord = new MmapPrefetchCoordinator();
                    coord.reset(totalRgs, false);
                    coord.setLookahead(stateALookahead, stateABudget);

                    final CyclicBarrier startBarrier = new CyclicBarrier(readerCount + 1);
                    final AtomicBoolean stopWriter = new AtomicBoolean(false);
                    final AtomicReference<Throwable> failure = new AtomicReference<>();
                    final ObjList<Thread> readers = new ObjList<>(readerCount);

                    final Thread writer = new Thread(() -> {
                        try {
                            startBarrier.await();
                            int step = 0;
                            while (!stopWriter.get()) {
                                final int phase = includeConcurrentReset ? (step % 3) : (step & 1);
                                if (phase == 0) {
                                    coord.setLookahead(stateALookahead, stateABudget);
                                } else if (phase == 1) {
                                    coord.setLookahead(stateBLookahead, stateBBudget);
                                } else {
                                    coord.reset(totalRgs, false);
                                }
                                step++;
                            }
                        } catch (Throwable th) {
                            failure.compareAndSet(null, th);
                        }
                    });
                    writer.start();

                    for (int t = 0; t < readerCount; t++) {
                        final int tid = t;
                        final Thread reader = new Thread(() -> {
                            try {
                                startBarrier.await();
                                final int baseRg = tid * 100_000;
                                for (int i = 0; i < itersPerReader; i++) {
                                    final int rg = baseRg + i * stride;
                                    coord.prefetchForDecode(spyDecoder, cols, rg);
                                }
                            } catch (Throwable th) {
                                failure.compareAndSet(null, th);
                            }
                        });
                        readers.add(reader);
                        reader.start();
                    }

                    for (int t = 0; t < readerCount; t++) {
                        readers.getQuick(t).join();
                    }
                    stopWriter.set(true);
                    writer.join();

                    if (failure.get() != null) {
                        throw new AssertionError("concurrent setLookahead stress failed", failure.get());
                    }
                    Assert.assertNull(
                            "observed torn (lookaheadRgs, lookaheadBudgetBytes) pair: " + tornError.get(),
                            tornError.get()
                    );
                    Assert.assertEquals(
                            "expected every disjoint RG call to execute invariant check",
                            readerCount * itersPerReader,
                            observedCalls.get()
                    );
                }
            }
        });
    }

    @Test
    public void testTableReaderParquetMadvRandomSharesMmapCacheAndRespectsScanProfiles() throws Exception {
        final RandomTrackingFilesFacade trackingFf = new RandomTrackingFilesFacade(true);
        final String prevMode = configuration.getBatchReadMode().getName();
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        try {
            assertMemoryLeak(trackingFf, () -> {
                execute(
                        """
                                CREATE TABLE tr_madv_pq (
                                    ts TIMESTAMP,
                                    a LONG,
                                    v VARCHAR
                                ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL"""
                );
                execute(
                        """
                                INSERT INTO tr_madv_pq
                                SELECT
                                    ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP,
                                    x,
                                    rpad('val_' || x::VARCHAR, 64, 'v')
                                FROM long_sequence(5_000)"""
                );
                execute(
                        """
                                INSERT INTO tr_madv_pq
                                SELECT
                                    ('2024-01-02'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP,
                                    5_000 + x,
                                    rpad('val_' || (5_000 + x)::VARCHAR, 64, 'v')
                                FROM long_sequence(5_000)"""
                );
                execute("INSERT INTO tr_madv_pq VALUES ('2024-01-03T00:00:00', 99_999, 'tail')");
                execute("ALTER TABLE tr_madv_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'");
                engine.releaseAllReaders();

                // 1. ReaderScanProfile.DEFAULT opens data.parquet with POSIX_MADV_RANDOM and zero mmapNoCache,
                //    never advising _pm or native column files.
                trackingFf.reset();
                final String advisedPath;
                try (TableReader r1 = getReader("tr_madv_pq")) {
                    Assert.assertEquals(PartitionFormat.PARQUET, r1.getPartitionFormatFromMetadata(0));
                    Assert.assertEquals(PartitionFormat.NATIVE, r1.getPartitionFormatFromMetadata(2));
                    r1.openPartition(0);
                    r1.openPartition(2);

                    Assert.assertEquals(0, trackingFf.mmapNoCacheCount.get());
                    Assert.assertEquals(0, trackingFf.sequentialCount.get());
                    Assert.assertEquals(1, trackingFf.randomCalls.size());
                    advisedPath = trackingFf.randomCalls.get(0).path;
                    Assert.assertTrue("expected data.parquet, got " + advisedPath, advisedPath.endsWith(TableUtils.PARQUET_PARTITION_NAME));
                    Assert.assertFalse("_pm must never get MADV_RANDOM", advisedPath.endsWith(TableUtils.PARQUET_METADATA_FILE_NAME));
                }

                // 2. Keeping an anchor RO fd open (simulating concurrent readers sharing FdCache/MmapCache):
                //    a second TableReader opening partition 0 shares the exact same mmap address!
                try (Path pqPath = new Path().of(advisedPath)) {
                    final long anchorFd = trackingFf.openRO(pqPath.$());
                    Assert.assertTrue(anchorFd > 0);
                    try {
                        engine.releaseAllReaders();
                        trackingFf.reset();
                        final long reuseBefore = Files.getMmapReuseCount();
                        try (TableReader a = getReader("tr_madv_pq"); TableReader b = getReader("tr_madv_pq")) {
                            Assert.assertNotSame(a, b);
                            a.openPartition(0);
                            b.openPartition(0);

                            final long addrA = a.getAndInitParquetPartitionDecoder(0).getFileAddr();
                            final long addrB = b.getAndInitParquetPartitionDecoder(0).getFileAddr();
                            Assert.assertTrue(addrA != 0);
                            Assert.assertEquals("TableReader data.parquet mapping must share MmapCache entry", addrA, addrB);
                            Assert.assertTrue("expected MmapCache reuse count to increase", Files.getMmapReuseCount() > reuseBefore);
                            Assert.assertEquals(0, trackingFf.mmapNoCacheCount.get());
                            Assert.assertEquals(
                                    "shared TableReader data.parquet VMA must issue madviseRandom strictly once",
                                    1,
                                    trackingFf.countRandomEndingWith(TableUtils.PARQUET_PARTITION_NAME)
                            );
                        }
                    } finally {
                        trackingFf.close(anchorFd);
                    }
                }

                // 3. ReaderScanProfile.SEQUENTIAL_EVICT bypasses MADV_RANDOM and uses SEQUENTIAL + mmapNoCache + DONTNEED.
                engine.releaseAllReaders();
                trackingFf.reset();
                final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
                try {
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    try (
                            RecordCursorFactory factory = select("SELECT a, v FROM tr_madv_pq");
                            PageFrameCursor cursor = factory.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC)
                    ) {
                        cursor.setScanProfile(ReaderScanProfile.SEQUENTIAL_EVICT);
                        while (cursor.next() != null) {
                            // scan all 3 partitions (2 parquet + 1 native)
                        }
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(prevEngine);
                }
                Assert.assertEquals("SEQUENTIAL_EVICT must never emit POSIX_MADV_RANDOM", 0, trackingFf.randomCalls.size());
                Assert.assertTrue("SEQUENTIAL_EVICT must emit POSIX_MADV_SEQUENTIAL", trackingFf.sequentialCount.get() >= 2);
                Assert.assertTrue("SEQUENTIAL_EVICT must emit POSIX_MADV_DONTNEED", trackingFf.dontneedCount.get() >= 2);
                Assert.assertTrue("SEQUENTIAL_EVICT must use mmapNoCache", trackingFf.mmapNoCacheCount.get() >= 2);

                // 4. Subsequent DEFAULT query in BATCH engine re-applies MADV_RANDOM cleanly and matches exact results.
                engine.releaseAllReaders();
                trackingFf.reset();
                final QueryEngine savedEngine = sqlExecutionContext.getQueryEngine();
                try {
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    assertQuery("SELECT count(), sum(a) FROM tr_madv_pq")
                            .noLeakCheck()
                            .withContext(sqlExecutionContext)
                            .inferRandomAccess()
                            .inferTimestamp()
                            .sizeMayVary()
                            .returns("count\tsum\n10001\t50104999\n");
                } finally {
                    sqlExecutionContext.setQueryEngine(savedEngine);
                }
                Assert.assertEquals(0, trackingFf.mmapNoCacheCount.get());
                Assert.assertEquals(2, trackingFf.countRandomEndingWith(TableUtils.PARQUET_PARTITION_NAME));
            });
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, prevMode);
        }
    }

    private static void assertBatchWithColdReset(
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext context,
            PartitionOpenTrackingFilesFacade trackingFf,
            String sql,
            CharSequence expected
    ) throws Exception {
        engine.releaseAllReaders();
        trackingFf.reset();
        MmapPrefetchCoordinator.resetGlobalCounters();
        TableScan.resetGlobalInitialPrefetchCounters();
        assertBatch(compiler, context, sql, expected);
    }

    @Test
    public void testTableScanInitialPartitionClaimPrefetchAndLazyPartitionOpening() throws Exception {
        final PartitionOpenTrackingFilesFacade trackingFf = new PartitionOpenTrackingFilesFacade();
        final String prevMode = configuration.getBatchReadMode().getName();
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_000);
        try {
            final CairoConfiguration cfgWithTrackingFf = new CairoConfigurationWrapper(configuration) {
                @Override
                public FilesFacade getFilesFacade() {
                    return trackingFf;
                }
            };
            runParallel(
                    new TestWorkerPool("batch-parallel", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                    cfgWithTrackingFf,
                    (engine, compiler, context) -> {
                        // 4 Parquet daily partitions (10 RGs of 1,000 rows each = 40 RGs total) + 1 native tail partition.
                        engine.execute(
                                """
                                        CREATE TABLE init_claim_pq (
                                            ts TIMESTAMP,
                                            a LONG,
                                            sym_tag VARCHAR PARQUET(RLE_DICTIONARY),
                                            url VARCHAR
                                        ) TIMESTAMP(ts) PARTITION BY DAY""",
                                context
                        );
                        for (int day = 1; day <= 4; day++) {
                            final long base = (day - 1L) * 10_000L;
                            engine.execute(
                                    "INSERT INTO init_claim_pq "
                                            + "SELECT ('2024-01-0" + day + "'::TIMESTAMP + (x - 1) * 8_000_000L)::TIMESTAMP, "
                                            + base + " + x, "
                                            + "CASE WHEN x = 500 THEN 'rare_d" + day + "' ELSE 'tag_' || (x % 8)::VARCHAR END::VARCHAR, "
                                            + "rpad('https://example.org/p" + day + "/' || x::VARCHAR, 96, 'u') "
                                            + "FROM long_sequence(10_000)",
                                    context
                            );
                        }
                        engine.execute(
                                "INSERT INTO init_claim_pq VALUES ('2024-01-05T00:00:00', 99_999, 'tail', 'https://example.org/tail')",
                                context
                        );
                        engine.execute("ALTER TABLE init_claim_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-05'", context);

                        // 1. Small LIMIT 5: MUST open ONLY partition 0 (2024-01-01) and prefetch ONLY RG 0 (lookahead = 0).
                        final StringBuilder expectedLim5 = new StringBuilder("ts\ta\turl\n");
                        for (int x = 1; x <= 5; x++) {
                            final int sec = (x - 1) * 8;
                            expectedLim5.append("2024-01-01T00:00:");
                            if (sec < 10) {
                                expectedLim5.append('0');
                            }
                            expectedLim5.append(sec).append(".000000Z\t").append(x).append('\t')
                                    .append(rpad("https://example.org/p1/" + x, 96, 'u')).append('\n');
                        }
                        assertBatchWithColdReset(engine, compiler, context, trackingFf, "SELECT ts, a, url FROM init_claim_pq LIMIT 5", expectedLim5);
                        Assert.assertEquals(
                                "LIMIT 5 must open ONLY the first Parquet partition, opened=" + trackingFf.openedParquetDirs,
                                1,
                                trackingFf.openedParquetDirs.size()
                        );
                        Assert.assertTrue(
                                "expected first opened partition to be 2024-01-01, got " + trackingFf.openedParquetDirs,
                                trackingFf.hasOpenedDirContaining("2024-01-01")
                        );
                        Assert.assertEquals(
                                "LIMIT 5 must issue exactly 1 initial partition-claim prefetch",
                                1L,
                                TableScan.getGlobalInitialPartitionPrefetchCalls()
                        );
                        Assert.assertEquals(
                                "LIMIT 5 must prefetch ONLY RG 0 at claim time (never RG 1..9)",
                                1L,
                                TableScan.getGlobalInitialPartitionPrefetchedRgs()
                        );
                        Assert.assertEquals(0, MmapPrefetchCoordinator.getGlobalMaxLookaheadObserved());

                        // 2. Full parallel scan across all 4 Parquet partitions (40 RGs):
                        //    partition 0 prefetches at initial claim, partitions 1..3 prefetch cross-partition
                        //    and adopt their pending coordinator on claim, with 0 duplicate MADV_WILLNEED calls.
                        assertBatchWithColdReset(
                                engine,
                                compiler,
                                context,
                                trackingFf,
                                "SELECT count(), sum(a) FROM init_claim_pq WHERE ts < '2024-01-05'",
                                "count\tsum\n40000\t800020000\n"
                        );
                        Assert.assertEquals(4, trackingFf.openedParquetDirs.size());
                        Assert.assertEquals(
                                "expected 1 initial partition-claim prefetch on partition 0",
                                1L,
                                TableScan.getGlobalInitialPartitionPrefetchCalls()
                        );
                        Assert.assertEquals(
                                "expected 3 cross-partition prefetches for partitions 1..3",
                                3L,
                                TableScan.getGlobalCrossPartitionPrefetchCalls()
                        );
                        Assert.assertEquals(
                                "expected 3 adopted pending coordinators for partitions 1..3",
                                3L,
                                TableScan.getGlobalCrossPartitionAdoptedCoordinators()
                        );
                        Assert.assertEquals(
                                "expected all 40 RGs (4 partitions x 10 RGs) prefetched with zero duplicates",
                                40L,
                                TableScan.getGlobalInitialPartitionPrefetchedRgs() + TableScan.getGlobalCrossPartitionPrefetchedRgs()
                        );
                        Assert.assertEquals(
                                "workers entering decode() must issue 0 duplicate MADV_WILLNEED calls across initial + cross-partition prefetch",
                                4L,
                                MmapPrefetchCoordinator.getGlobalPrefetchCalls()
                        );

                        // 3. Backward scan across 2.5 partitions (LIMIT 25_000): opens 3 partitions (04, 03, 02), NEVER 01!
                        final StringBuilder expectedDesc25k = new StringBuilder("a\n");
                        for (long a = 40_000; a >= 15_001; a--) {
                            expectedDesc25k.append(a).append('\n');
                        }
                        assertBatchWithColdReset(
                                engine,
                                compiler,
                                context,
                                trackingFf,
                                "SELECT a FROM init_claim_pq WHERE ts < '2024-01-05' ORDER BY ts DESC LIMIT 25_000",
                                expectedDesc25k
                        );
                        Assert.assertEquals(
                                "backward LIMIT 25_000 must open only 3 Parquet partitions, opened=" + trackingFf.openedParquetDirs,
                                3,
                                trackingFf.openedParquetDirs.size()
                        );
                        Assert.assertFalse(
                                "backward LIMIT 25_000 must NOT eagerly open 2024-01-01",
                                trackingFf.hasOpenedDirContaining("2024-01-01")
                        );
                        Assert.assertEquals(3L, TableScan.getGlobalInitialPartitionPrefetchCalls());

                        // 4. Repeated execution of the same compiled factory (reopens prefetchColumnsScratch cleanly, 0 leaks).
                        final QueryEngine prevEngine = context.getQueryEngine();
                        try {
                            context.setQueryEngine(QueryEngine.BATCH);
                            try (RecordCursorFactory factory = compiler.compile(
                                    "SELECT count(), sum(a) FROM init_claim_pq WHERE ts < '2024-01-05'",
                                    context
                            ).getRecordCursorFactory()) {
                                for (int pass = 0; pass < 2; pass++) {
                                    TableScan.resetGlobalInitialPrefetchCounters();
                                    final StringSink out = new StringSink();
                                    try (RecordCursor cursor = factory.getCursor(context)) {
                                        CursorPrinter.println(factory.getMetadata(), out);
                                        while (cursor.hasNext()) {
                                            CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), out);
                                        }
                                    }
                                    TestUtils.assertEquals("count\tsum\n40000\t800020000\n", out);
                                    Assert.assertEquals(1L, TableScan.getGlobalInitialPartitionPrefetchCalls());
                                    Assert.assertEquals(3L, TableScan.getGlobalCrossPartitionPrefetchCalls());
                                    Assert.assertEquals(3L, TableScan.getGlobalCrossPartitionAdoptedCoordinators());
                                }
                            }
                        } finally {
                            context.setQueryEngine(prevEngine);
                        }

                        // 5. Selective filter, dictionary filter, and Top-K queries prefetch Phase-1 columns cleanly.
                        assertBatchWithColdReset(
                                engine,
                                compiler,
                                context,
                                trackingFf,
                                "SELECT a, url FROM init_claim_pq WHERE ts < '2024-01-05' AND sym_tag = 'rare_d3'",
                                "a\turl\n20500\t" + rpad("https://example.org/p3/500", 96, 'u') + "\n"
                        );
                        Assert.assertTrue(TableScan.getGlobalInitialPartitionPrefetchCalls() >= 1);

                        final StringBuilder expectedTop10 = new StringBuilder("a\turl\n");
                        for (int x = 10_000; x >= 9_991; x--) {
                            expectedTop10.append(30_000 + x).append('\t')
                                    .append(rpad("https://example.org/p4/" + x, 96, 'u')).append('\n');
                        }
                        assertBatchWithColdReset(
                                engine,
                                compiler,
                                context,
                                trackingFf,
                                "SELECT a, url FROM init_claim_pq WHERE ts < '2024-01-05' ORDER BY a DESC LIMIT 10",
                                expectedTop10
                        );
                        Assert.assertTrue(TableScan.getGlobalInitialPartitionPrefetchCalls() >= 1);
                    }
            );
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, prevMode);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
        }
    }

    private record MadviseCall(String path, long address, long len) {
    }

    private static final class LookaheadInvariantDecoder implements ParquetDecoder {
        private final boolean allowResetDefault;
        private final AtomicInteger observedCalls;
        private final long rgBytes;
        private final int rgCount;
        private final AtomicReference<String> tornError;

        private LookaheadInvariantDecoder(
                int rgCount,
                long rgBytes,
                boolean allowResetDefault,
                AtomicInteger observedCalls,
                AtomicReference<String> tornError
        ) {
            this.rgCount = rgCount;
            this.rgBytes = rgBytes;
            this.allowResetDefault = allowResetDefault;
            this.observedCalls = observedCalls;
            this.tornError = tornError;
        }

        @Override
        public int decodeRowGroup(RowGroupBuffers buffers, DirectIntList columns, int rowGroupIndex, int rowLo, int rowHi) {
            return 0;
        }

        @Override
        public void decodeRowGroupWithRowFilter(RowGroupBuffers buffers, int columnOffset, DirectIntList columns, int rowGroup, int rowLo, int rowHi, long filteredRowsAddr, long filteredRowsCount) {
        }

        @Override
        public void decodeRowGroupWithRowFilterFillNulls(RowGroupBuffers buffers, int columnOffset, DirectIntList columns, int rowGroup, int rowLo, int rowHi, DirectLongList filteredRows) {
        }

        @Override
        public void decodeRowGroupWithRowFilterFillNulls(RowGroupBuffers buffers, int columnOffset, DirectIntList columns, int rowGroup, int rowLo, int rowHi, long filteredRowsAddr, long filteredRowsCount) {
        }

        @Override
        public int getColumnCount() {
            return 1;
        }

        @Override
        public int getColumnId(int columnIndex) {
            return columnIndex;
        }

        @Override
        public int getColumnType(int columnIndex) {
            return ColumnType.LONG;
        }

        @Override
        public long getFileAddr() {
            return 0x2000L;
        }

        @Override
        public long getFileSize() {
            return rgCount * rgBytes;
        }

        @Override
        public long getRowGroupColumnsCompressedBytes(int rowGroupIndex, DirectIntList columns) {
            return rgBytes;
        }

        @Override
        public int getRowGroupCount() {
            return rgCount;
        }

        @Override
        public long getRowGroupRows(int rowGroup) {
            return 1_000;
        }

        @Override
        public boolean isMmapBacked() {
            return true;
        }

        @Override
        public long prefetchRowGroupRange(DirectIntList columns, int rgLo, int rgHi, long maxBytes, boolean isBackward) {
            observedCalls.incrementAndGet();
            final int count = rgHi - rgLo;
            final boolean isStateA = count == 2 && maxBytes == (10L << 20);
            final boolean isStateB = count == 3 && maxBytes == (3L << 20);
            final boolean isResetDefault = allowResetDefault
                    && count == (MmapPrefetchCoordinator.DEFAULT_MAX_LOOKAHEAD_RGS + 1)
                    && maxBytes == MmapPrefetchCoordinator.DEFAULT_LOOKAHEAD_BUDGET_BYTES;
            if (!isStateA && !isStateB && !isResetDefault) {
                tornError.compareAndSet(null, "count=" + count + ", maxBytes=" + maxBytes + ", rgLo=" + rgLo + ", rgHi=" + rgHi);
            }
            return Math.min((long) count * rgBytes, maxBytes);
        }

        @Override
        public long windowPageBytes(long allocator, DirectIntList columns, int rowGroup, int rowLo, int rowHi, ParquetDecodeProgress progress) {
            return 0;
        }
    }

    private static final class PartitionOpenTrackingFilesFacade extends TestFilesFacadeImpl {
        private final Set<String> openedParquetDirs = ConcurrentHashMap.newKeySet();

        @Override
        public long openRO(LPSZ name) {
            final long fd = super.openRO(name);
            if (fd > -1) {
                final String p = Utf8s.stringFromUtf8Bytes(name.ptr(), name.ptr() + name.size());
                if (p.endsWith(Files.SEPARATOR + TableUtils.PARQUET_PARTITION_NAME)) {
                    openedParquetDirs.add(p);
                }
            }
            return fd;
        }

        boolean hasOpenedDirContaining(String fragment) {
            for (String p : openedParquetDirs) {
                if (p.contains(fragment)) {
                    return true;
                }
            }
            return false;
        }

        void reset() {
            openedParquetDirs.clear();
        }
    }

    private static final class RandomTrackingFilesFacade extends TestFilesFacadeImpl {
        private static final int SYNTHETIC_DONTNEED = Files.POSIX_MADV_DONTNEED != -1 ? Files.POSIX_MADV_DONTNEED : 4;
        private static final int SYNTHETIC_SEQUENTIAL = Files.POSIX_MADV_SEQUENTIAL != -1 ? Files.POSIX_MADV_SEQUENTIAL : 2;

        private final ConcurrentHashMap<Long, String> addrToPath = new ConcurrentHashMap<>();
        private final AtomicInteger dontneedCount = new AtomicInteger();
        private final ConcurrentHashMap<Long, String> fdToPath = new ConcurrentHashMap<>();
        private final AtomicInteger mmapNoCacheCount = new AtomicInteger();
        private final List<MadviseCall> randomCalls = new ArrayList<>();
        private final AtomicInteger sequentialCount = new AtomicInteger();
        private final boolean simulateLinuxHints;

        private RandomTrackingFilesFacade(boolean simulateLinuxHints) {
            this.simulateLinuxHints = simulateLinuxHints;
        }

        @Override
        public int getPosixMadvDontneed() {
            return simulateLinuxHints ? SYNTHETIC_DONTNEED : -1;
        }

        @Override
        public int getPosixMadvSequential() {
            return simulateLinuxHints ? SYNTHETIC_SEQUENTIAL : -1;
        }

        @Override
        public boolean isMadviseRandomSupported() {
            return simulateLinuxHints;
        }

        @Override
        public void madvise(long address, long len, int advise) {
            if (address != 0 && advise > -1) {
                if (advise == getPosixMadvSequential()) {
                    sequentialCount.incrementAndGet();
                } else if (advise == getPosixMadvDontneed()) {
                    dontneedCount.incrementAndGet();
                }
            }
            super.madvise(address, len, advise);
        }

        @Override
        public void madviseRandom(long address, long len) {
            if (address != 0 && len > 0) {
                final String path = addrToPath.getOrDefault(address, "<unknown>");
                synchronized (randomCalls) {
                    randomCalls.add(new MadviseCall(path, address, len));
                }
            }
            super.madviseRandom(address, len);
        }

        @Override
        public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
            final long addr = super.mmap(fd, len, offset, flags, memoryTag);
            if (addr != MAP_FAILED) {
                final String path = fdToPath.get(fd);
                if (path != null) {
                    addrToPath.put(addr, path);
                }
            }
            return addr;
        }

        @Override
        public long mmapNoCache(long fd, long len, long offset, int flags, int memoryTag) {
            final long addr = super.mmapNoCache(fd, len, offset, flags, memoryTag);
            if (addr != MAP_FAILED) {
                mmapNoCacheCount.incrementAndGet();
                final String path = fdToPath.get(fd);
                if (path != null) {
                    addrToPath.put(addr, path);
                }
            }
            return addr;
        }

        @Override
        public long mremap(long fd, long addr, long previousSize, long newSize, long offset, int mode, int memoryTag) {
            final long newAddr = super.mremap(fd, addr, previousSize, newSize, offset, mode, memoryTag);
            if (newAddr != MAP_FAILED) {
                final String path = fdToPath.get(fd);
                if (path != null) {
                    addrToPath.put(newAddr, path);
                }
            }
            return newAddr;
        }

        @Override
        public long mremapNoCache(long fd, long addr, long previousSize, long newSize, long offset, int mode, int memoryTag) {
            final long newAddr = super.mremapNoCache(fd, addr, previousSize, newSize, offset, mode, memoryTag);
            if (newAddr != MAP_FAILED) {
                final String path = fdToPath.get(fd);
                if (path != null) {
                    addrToPath.put(newAddr, path);
                }
            }
            return newAddr;
        }

        @Override
        public long openRO(LPSZ name) {
            final long fd = super.openRO(name);
            if (fd > -1) {
                fdToPath.put(fd, Utf8s.stringFromUtf8Bytes(name.ptr(), name.ptr() + name.size()));
            }
            return fd;
        }

        @Override
        public long openRONoCache(LPSZ name) {
            final long fd = super.openRONoCache(name);
            if (fd > -1) {
                fdToPath.put(fd, Utf8s.stringFromUtf8Bytes(name.ptr(), name.ptr() + name.size()));
            }
            return fd;
        }

        int countRandomEndingWith(String fileName) {
            final String suffix = Files.SEPARATOR + fileName;
            int count = 0;
            synchronized (randomCalls) {
                for (MadviseCall call : randomCalls) {
                    if (call.path.endsWith(suffix)) {
                        count++;
                    }
                }
            }
            return count;
        }

        void reset() {
            synchronized (randomCalls) {
                randomCalls.clear();
            }
            mmapNoCacheCount.set(0);
            sequentialCount.set(0);
            dontneedCount.set(0);
        }
    }
}
