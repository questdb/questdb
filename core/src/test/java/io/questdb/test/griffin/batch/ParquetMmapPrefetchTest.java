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

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.MmapPrefetchCoordinator;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetDecodeProgress;
import io.questdb.griffin.engine.table.parquet.ParquetDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjList;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Verifies coordinated cross-worker {@code MADV_WILLNEED} prefetch deduplication, progressive small-{@code LIMIT}
 * lookahead ramp-up on selective filters, and end-to-end Snappy SIMD full + aux-only partial decompression.
 */
public class ParquetMmapPrefetchTest extends AbstractBatchEngineTest {

    private static final String ABCD_320 = "abcd".repeat(80);
    private static final String PAD_120 = "p".repeat(120);
    private static final String XY_200 = "xy".repeat(100);
    private static final String Z_150 = "z".repeat(150);

    private static void appendBriefRow(StringSink sink, long baseTs, long x) {
        MicrosTimestampDriver.INSTANCE.append(sink, baseTs + (x - 1L) * 1_000_000L);
        sink.put('\t').put(x).put('\t');
        if (x >= 19_500) {
            sink.put("https://needle-at-end.example/").put(x);
        } else if (x <= 500) {
            sink.put("https://needle-at-start.example/").put(x);
        } else {
            sink.put("https://ordinary.example/").put(x);
        }
        sink.put('\t');
        final String raw = "pad_" + x;
        sink.put(raw).put(PAD_120, 0, 120 - raw.length()).put('\n');
    }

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
            try (RecordCursorFactory f = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int pass = 0; pass < 2; pass++) {
                    batchOut.clear();
                    try (RecordCursor c = f.getCursor(context)) {
                        CursorPrinter.println(f.getMetadata(), batchOut);
                        while (c.hasNext()) {
                            CursorPrinter.println(c.getRecord(), f.getMetadata(), batchOut);
                        }
                    }
                    TestUtils.assertEquals(sql + " (pass " + pass + ")", expected, batchOut);
                }
            }
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static String snappyUrl(int x) {
        if (x % 17 == 0) {
            return null;
        }
        if (x % 19 == 0) {
            return "";
        }
        if (x % 5 == 0) {
            return ABCD_320 + "_" + x;
        }
        if (x % 7 == 0) {
            return "hello_\u00e9_\u4e2d\u6587_\ud83d\ude80_" + Z_150 + "_" + x;
        }
        return "https://www.google.com/search?q=" + XY_200 + "_" + x;
    }

    private static void writeSnappyParquet(CairoEngine engine, String table, String file, int rowGroupSize, int dataPageSize) throws Exception {
        if (inputRoot == null) {
            inputRoot = temp.newFolder().getAbsolutePath();
        }
        try (Path path = new Path(); PartitionDescriptor descriptor = new PartitionDescriptor(); TableReader reader = engine.getReader(table)) {
            PartitionEncoder.populateFromTableReader(reader, descriptor, 0);
            PartitionEncoder.encodeWithOptions(
                    descriptor,
                    path.of(inputRoot).concat(file),
                    ParquetCompression.WRITER_COMPRESSION_SNAPPY,
                    true,
                    false,
                    rowGroupSize,
                    dataPageSize,
                    ParquetVersion.PARQUET_VERSION_V2,
                    0.0
            );
        }
    }

    @Test
    public void testMmapPrefetchCoordinatorConcurrentZeroDuplicatesForwardAndBackward() throws Exception {
        assertMemoryLeak(() -> {
            final int rgCount = 32;
            final int workers = 16;
            final long rgBytes = 4L << 20; // 4 MiB/RG -> 16 RGs fit in 64 MiB budget

            try (DirectIntList cols = new DirectIntList(4, MemoryTag.NATIVE_DEFAULT)) {
                cols.add(0);
                cols.add(ColumnType.LONG);
                cols.add(1);
                cols.add(ColumnType.VARCHAR);

                for (boolean isBackward : new boolean[]{false, true}) {
                    final AtomicIntegerArray rgPrefetchCounts = new AtomicIntegerArray(rgCount);
                    final AtomicInteger callCount = new AtomicInteger();
                    final RecordingMmapDecoder decoder = new RecordingMmapDecoder(rgCount, rgBytes, rgPrefetchCounts, callCount);
                    final MmapPrefetchCoordinator coord = new MmapPrefetchCoordinator();
                    coord.reset(rgCount, isBackward);

                    final CyclicBarrier startBarrier = new CyclicBarrier(workers);
                    final AtomicReference<Throwable> failure = new AtomicReference<>();
                    final ObjList<Thread> threads = new ObjList<>(workers);
                    for (int t = 0; t < workers; t++) {
                        final int tid = t;
                        final Thread th = new Thread(() -> {
                            try {
                                startBarrier.await();
                                // Each worker claims 2 interleaved RGs in scan direction.
                                for (int step = 0; step < 2; step++) {
                                    final int logicalRg = step * workers + tid;
                                    final int rg = isBackward ? rgCount - 1 - logicalRg : logicalRg;
                                    coord.prefetchForDecode(
                                            decoder,
                                            cols,
                                            rg,
                                            MmapPrefetchCoordinator.DEFAULT_MAX_LOOKAHEAD_RGS,
                                            MmapPrefetchCoordinator.DEFAULT_LOOKAHEAD_BUDGET_BYTES
                                    );
                                }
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
                        throw new AssertionError("worker failed", failure.get());
                    }
                    // Every RG must be prefetched EXACTLY ONCE across all 16 concurrent workers!
                    for (int rg = 0; rg < rgCount; rg++) {
                        Assert.assertEquals(
                                "duplicate or missing prefetch for rg=" + rg + " (isBackward=" + isBackward + ")",
                                1,
                                rgPrefetchCounts.get(rg)
                        );
                    }
                    Assert.assertTrue(
                            "expected bounded coordinated prefetch calls (<= 32), got " + callCount.get(),
                            callCount.get() >= 1 && callCount.get() <= rgCount
                    );
                    Assert.assertEquals(
                            "expected decoder to receive exact scan direction",
                            isBackward,
                            decoder.isLastBackward()
                    );
                }

                // Zero lookahead on RG 0 prefetches ONLY RG 0, never RG 1; repeating RG 0 (multi-window) is deduplicated.
                final AtomicIntegerArray rgCounts = new AtomicIntegerArray(8);
                final AtomicInteger calls = new AtomicInteger();
                final RecordingMmapDecoder decoder = new RecordingMmapDecoder(8, 2L << 20, rgCounts, calls);
                final MmapPrefetchCoordinator coord = new MmapPrefetchCoordinator();
                coord.reset(8, false);

                coord.prefetchForDecode(decoder, cols, 0, 0, 0);
                coord.prefetchForDecode(decoder, cols, 0, 0, 0); // window 2 on RG 0 -> 0 duplicate
                Assert.assertEquals(1, rgCounts.get(0));
                for (int rg = 1; rg < 8; rg++) {
                    Assert.assertEquals("lookahead=0 must not prefetch rg=" + rg, 0, rgCounts.get(rg));
                }

                // Ramping lookahead to 2 from RG 1 prefetches RG 1..3 (never re-prefetching RG 0).
                coord.prefetchForDecode(decoder, cols, 1, 2, 16L << 20);
                Assert.assertEquals(1, rgCounts.get(0));
                Assert.assertEquals(1, rgCounts.get(1));
                Assert.assertEquals(1, rgCounts.get(2));
                Assert.assertEquals(1, rgCounts.get(3));
                Assert.assertEquals(0, rgCounts.get(4));

                // Alternating between distinct projected column sets (e.g. Phase-1 key vs Phase-2 payload)
                // keeps independent coverage masks without wiping each other.
                try (DirectIntList cols2 = new DirectIntList(2, MemoryTag.NATIVE_DEFAULT);
                     DirectIntList cols3 = new DirectIntList(2, MemoryTag.NATIVE_DEFAULT)) {
                    cols2.add(2);
                    cols2.add(ColumnType.DOUBLE);
                    cols3.add(3);
                    cols3.add(ColumnType.INT);

                    Assert.assertEquals(1, coord.prefetchForDecode(decoder, cols2, 1, 0, 0));
                    Assert.assertEquals(2, rgCounts.get(1));
                    // Returning to cols MUST NOT re-prefetch RG 1..3 (no mask wipe!).
                    Assert.assertEquals(0, coord.prefetchForDecode(decoder, cols, 1, 2, 16L << 20));
                    Assert.assertEquals(2, rgCounts.get(1));
                    Assert.assertEquals(1, rgCounts.get(2));
                    Assert.assertEquals(1, rgCounts.get(3));
                    // Interleaving a third column set also preserves cols and cols2 masks.
                    Assert.assertEquals(2, coord.prefetchForDecode(decoder, cols3, 1, 1, 16L << 20));
                    Assert.assertEquals(0, coord.prefetchForDecode(decoder, cols2, 1, 0, 0));
                    Assert.assertEquals(0, coord.prefetchForDecode(decoder, cols, 0, 0, 0));
                    Assert.assertEquals(0, coord.prefetchForDecode(decoder, cols3, 2, 0, 0));
                }
            }
        });
    }

    @Test
    public void testMmapPrefetchCoordinatorLargeRgBudgetCapForwardAndBackward() throws Exception {
        assertMemoryLeak(() -> {
            final int rgCount = 10;
            final long rgBytes = 25L << 20; // 25 MiB/RG: 2 RGs = 50 MiB <= 64 MiB, 3 RGs = 75 MiB > 64 MiB

            try (DirectIntList cols = new DirectIntList(4, MemoryTag.NATIVE_DEFAULT)) {
                cols.add(0);
                cols.add(ColumnType.LONG);
                cols.add(1);
                cols.add(ColumnType.VARCHAR);

                // Forward scan: each coordinated call must stay strictly <= 64 MiB (at most 2 RGs).
                final AtomicIntegerArray fwdCounts = new AtomicIntegerArray(rgCount);
                final AtomicInteger fwdCalls = new AtomicInteger();
                final RecordingMmapDecoder fwdDecoder = new RecordingMmapDecoder(rgCount, rgBytes, fwdCounts, fwdCalls);
                final MmapPrefetchCoordinator coord = new MmapPrefetchCoordinator();
                coord.reset(rgCount, false);

                Assert.assertEquals(
                        2,
                        coord.prefetchForDecode(
                                fwdDecoder,
                                cols,
                                0,
                                MmapPrefetchCoordinator.DEFAULT_MAX_LOOKAHEAD_RGS,
                                MmapPrefetchCoordinator.DEFAULT_LOOKAHEAD_BUDGET_BYTES
                        )
                );
                Assert.assertFalse(fwdDecoder.isLastBackward());
                Assert.assertEquals(1, fwdCounts.get(0));
                Assert.assertEquals(1, fwdCounts.get(1));
                Assert.assertEquals(0, fwdCounts.get(2));
                for (int rg = 1; rg < rgCount; rg++) {
                    coord.prefetchForDecode(
                            fwdDecoder,
                            cols,
                            rg,
                            MmapPrefetchCoordinator.DEFAULT_MAX_LOOKAHEAD_RGS,
                            MmapPrefetchCoordinator.DEFAULT_LOOKAHEAD_BUDGET_BYTES
                    );
                }
                for (int rg = 0; rg < rgCount; rg++) {
                    Assert.assertEquals("forward rg=" + rg + " must be prefetched once", 1, fwdCounts.get(rg));
                }
                Assert.assertTrue(
                        "forward batch must never overshoot 64 MiB budget, max was " + fwdDecoder.getMaxClaimedRangeBytes(),
                        fwdDecoder.getMaxClaimedRangeBytes() <= MmapPrefetchCoordinator.DEFAULT_LOOKAHEAD_BUDGET_BYTES
                );

                // Backward scan: starts at rgCount - 1, prioritizes active RG and stops before 3rd RG (75 MiB > 64 MiB).
                final AtomicIntegerArray bwdCounts = new AtomicIntegerArray(rgCount);
                final AtomicInteger bwdCalls = new AtomicInteger();
                final RecordingMmapDecoder bwdDecoder = new RecordingMmapDecoder(rgCount, rgBytes, bwdCounts, bwdCalls);
                coord.reset(rgCount, true);

                Assert.assertEquals(
                        2,
                        coord.prefetchForDecode(
                                bwdDecoder,
                                cols,
                                rgCount - 1,
                                MmapPrefetchCoordinator.DEFAULT_MAX_LOOKAHEAD_RGS,
                                MmapPrefetchCoordinator.DEFAULT_LOOKAHEAD_BUDGET_BYTES
                        )
                );
                Assert.assertTrue(bwdDecoder.isLastBackward());
                Assert.assertEquals(1, bwdCounts.get(rgCount - 1));
                Assert.assertEquals(1, bwdCounts.get(rgCount - 2));
                Assert.assertEquals(0, bwdCounts.get(rgCount - 3));
                for (int rg = rgCount - 2; rg >= 0; rg--) {
                    coord.prefetchForDecode(
                            bwdDecoder,
                            cols,
                            rg,
                            MmapPrefetchCoordinator.DEFAULT_MAX_LOOKAHEAD_RGS,
                            MmapPrefetchCoordinator.DEFAULT_LOOKAHEAD_BUDGET_BYTES
                    );
                }
                for (int rg = 0; rg < rgCount; rg++) {
                    Assert.assertEquals("backward rg=" + rg + " must be prefetched once", 1, bwdCounts.get(rg));
                }
                Assert.assertTrue(
                        "backward batch must never overshoot 64 MiB budget, max was " + bwdDecoder.getMaxClaimedRangeBytes(),
                        bwdDecoder.getMaxClaimedRangeBytes() <= MmapPrefetchCoordinator.DEFAULT_LOOKAHEAD_BUDGET_BYTES
                );

                // Single oversized RG (> 64 MiB): active RG itself still prefetches alone (count = 1), never 2.
                final AtomicIntegerArray hugeCounts = new AtomicIntegerArray(4);
                final AtomicInteger hugeCalls = new AtomicInteger();
                final RecordingMmapDecoder hugeDecoder = new RecordingMmapDecoder(4, 80L << 20, hugeCounts, hugeCalls);
                coord.reset(4, false);
                Assert.assertEquals(
                        1,
                        coord.prefetchForDecode(
                                hugeDecoder,
                                cols,
                                0,
                                MmapPrefetchCoordinator.DEFAULT_MAX_LOOKAHEAD_RGS,
                                MmapPrefetchCoordinator.DEFAULT_LOOKAHEAD_BUDGET_BYTES
                        )
                );
                Assert.assertEquals(1, hugeCounts.get(0));
                Assert.assertEquals(0, hugeCounts.get(1));
                Assert.assertEquals(MmapPrefetchCoordinator.DEFAULT_LOOKAHEAD_BUDGET_BYTES, hugeDecoder.getLastMaxBytes());
            }
        });
    }

    @Test
    public void testBriefSmallLimitStartsAtZeroLookaheadAndRampsOnSelectiveFilter() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            // Create a multi-RG native FORMAT PARQUET table (1 partition, ~20 RGs of 1_000 rows each).
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_000);
            try {
                engine.execute(
                        "CREATE TABLE brief_ramp_pq ("
                                + "ts TIMESTAMP, "
                                + "id LONG, "
                                + "url VARCHAR, "
                                + "payload VARCHAR"
                                + ") TIMESTAMP(ts) PARTITION BY YEAR",
                        context
                );
                engine.execute(
                        "INSERT INTO brief_ramp_pq "
                                + "SELECT timestamp_sequence('2024-01-01T00:00:00', 1_000_000L), "
                                + "x, "
                                + "CASE WHEN x >= 19_500 THEN 'https://needle-at-end.example/' || x::VARCHAR "
                                + "     WHEN x <= 500 THEN 'https://needle-at-start.example/' || x::VARCHAR "
                                + "     ELSE 'https://ordinary.example/' || x::VARCHAR END, "
                                + "rpad('pad_' || x::VARCHAR, 120, 'p') "
                                + "FROM long_sequence(20_000)",
                        context
                );
                // Insert a trailing row in 2025 so the 2024 partition is inactive and converts to Parquet (20 RGs).
                engine.execute(
                        "INSERT INTO brief_ramp_pq VALUES ('2025-01-01T00:00:00', 99_999, 'https://tail.example/end', 'tail')",
                        context
                );
                engine.execute("ALTER TABLE brief_ramp_pq CONVERT PARTITION TO PARQUET WHERE ts < '2025-01-01'", context);
            } finally {
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
            }

            final long baseTs = MicrosTimestampDriver.floor("2024-01-01T00:00:00.000000Z");
            final String briefHeader = "ts\tid\turl\tpayload\n";
            final String tailRow = "2025-01-01T00:00:00.000000Z\t99999\thttps://tail.example/end\ttail\n";

            final StringSink expLimit5 = new StringSink();

            expLimit5.put(briefHeader);
            for (long x = 1; x <= 5; x++) {
                appendBriefRow(expLimit5, baseTs, x);
            }
            final StringSink expNeedleEnd = new StringSink();
            expNeedleEnd.put(briefHeader);
            for (long x = 19_500; x <= 19_504; x++) {
                appendBriefRow(expNeedleEnd, baseTs, x);
            }
            final StringSink expNeedleStartDesc = new StringSink();
            expNeedleStartDesc.put(briefHeader);
            for (long x = 500; x >= 496; x--) {
                appendBriefRow(expNeedleStartDesc, baseTs, x);
            }
            final StringSink expLimitNeg5 = new StringSink();
            expLimitNeg5.put(briefHeader);
            for (long x = 19_997; x <= 20_000; x++) {
                appendBriefRow(expLimitNeg5, baseTs, x);
            }
            expLimitNeg5.put(tailRow);
            final StringSink expLimitNeg15k = new StringSink();
            expLimitNeg15k.put(briefHeader);
            for (long x = 5_002; x <= 20_000; x++) {
                appendBriefRow(expLimitNeg15k, baseTs, x);
            }
            expLimitNeg15k.put(tailRow);

            final String prevMode = configuration.getBatchReadMode().getName();
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
            try {
                // 1. Unfiltered LIMIT 5 finishes in RG 0: lookahead MUST stay 0 (zero cold waste).
                MmapPrefetchCoordinator.resetGlobalCounters();
                assertBatch(compiler, context, "SELECT * FROM brief_ramp_pq LIMIT 5", expLimit5);
                Assert.assertEquals(
                        "unfiltered LIMIT 5 finishing in RG 0 must keep lookahead at 0",
                        0,
                        MmapPrefetchCoordinator.getGlobalMaxLookaheadObserved()
                );

                // 2. Selective filter with LIMIT 5 scanning through 20 RGs: lookahead MUST ramp up > 0!
                MmapPrefetchCoordinator.resetGlobalCounters();
                assertBatch(
                        compiler,
                        context,
                        "SELECT * FROM brief_ramp_pq WHERE url LIKE '%needle-at-end%' LIMIT 5",
                        expNeedleEnd
                );
                Assert.assertTrue(
                        "selective filter with small LIMIT scanning many RGs must ramp up lookahead, got "
                                + MmapPrefetchCoordinator.getGlobalMaxLookaheadObserved(),
                        MmapPrefetchCoordinator.getGlobalMaxLookaheadObserved() > 0
                );
                Assert.assertTrue(
                        "expected coordinated prefetched row groups > 0",
                        MmapPrefetchCoordinator.getGlobalPrefetchedRgs() > 0
                );

                // 3. Full scan across 4 parallel workers uses coordinated deduplicated prefetch.
                MmapPrefetchCoordinator.resetGlobalCounters();
                assertBatch(
                        compiler,
                        context,
                        "SELECT COUNT(*) FROM brief_ramp_pq WHERE url LIKE '%ordinary%'",
                        "count\n18999\n"
                );
                Assert.assertTrue(
                        "expected coordinated prefetch calls > 0 on parallel full scan",
                        MmapPrefetchCoordinator.getGlobalPrefetchCalls() > 0
                );
                Assert.assertEquals(
                        "expected max lookahead on full scan to reach coordinated default",
                        MmapPrefetchCoordinator.DEFAULT_MAX_LOOKAHEAD_RGS,
                        MmapPrefetchCoordinator.getGlobalMaxLookaheadObserved()
                );

                // 4. Backward scan (ORDER BY ts DESC) and negative LIMIT (tailCursor != null) end-to-end exactness
                //    and coordinated backward prefetch (use non-prunable LIKE filter so all 20 RGs are scanned).
                MmapPrefetchCoordinator.resetGlobalCounters();
                assertBatch(
                        compiler,
                        context,
                        "SELECT * FROM brief_ramp_pq WHERE url LIKE '%needle-at-start%' ORDER BY ts DESC LIMIT 5",
                        expNeedleStartDesc
                );
                Assert.assertTrue(
                        "backward selective scan must ramp up coordinated lookahead",
                        MmapPrefetchCoordinator.getGlobalMaxLookaheadObserved() > 0
                );
                Assert.assertTrue(
                        "backward scan must issue coordinated prefetches",
                        MmapPrefetchCoordinator.getGlobalPrefetchedRgs() > 0
                );

                MmapPrefetchCoordinator.resetGlobalCounters();
                assertBatch(compiler, context, "SELECT * FROM brief_ramp_pq LIMIT -5", expLimitNeg5);
                Assert.assertEquals(
                        "unfiltered LIMIT -5 finishing in last RG must keep lookahead at 0",
                        0,
                        MmapPrefetchCoordinator.getGlobalMaxLookaheadObserved()
                );

                MmapPrefetchCoordinator.resetGlobalCounters();
                assertBatch(compiler, context, "SELECT * FROM brief_ramp_pq LIMIT -15_000", expLimitNeg15k);
                Assert.assertTrue(
                        "large negative LIMIT (tailCursor) must prefetch backward across Parquet RGs",
                        MmapPrefetchCoordinator.getGlobalPrefetchedRgs() > 0
                );
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, prevMode);
            }
        });
    }

    @Test
    public void testSnappyParquetFullAndAuxOnlyPartialDecompressionParity() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            // Wide Snappy V2 Parquet file with DELTA_LENGTH_BYTE_ARRAY strings:
            // long repetitive strings (RLE offsets 1..16), UTF-8 multi-byte & 4-byte emoji, empty vs NULL,
            // plus integer/double/timestamp columns.
            engine.execute(
                    "CREATE TABLE snappy_wide AS ("
                            + "SELECT "
                            + "x::LONG id, "
                            + "(1_700_000_000_000_000L + x * 1000L)::TIMESTAMP ts, "
                            + "CASE "
                            + "  WHEN x % 17 = 0 THEN NULL "
                            + "  WHEN x % 19 = 0 THEN '' "
                            + "  WHEN x % 5 = 0 THEN rpad('', 320, 'abcd') || '_' || x::VARCHAR "
                            + "  WHEN x % 7 = 0 THEN 'hello_\u00e9_\u4e2d\u6587_\ud83d\ude80_' || rpad('', 150, 'z') || '_' || x::VARCHAR "
                            + "  ELSE 'https://www.google.com/search?q=' || rpad('', 200, 'xy') || '_' || x::VARCHAR "
                            + "END::VARCHAR url, "
                            + "(x * 0.5)::DOUBLE val "
                            + "FROM long_sequence(16_000))",
                    context
            );
            writeSnappyParquet(engine, "snappy_wide", "snappy_wide.parquet", 4_000, 32_768);

            final StringSink expGoogle = new StringSink();

            expGoogle.put("id\turl\tval\n");
            int googleCount = 0;
            for (int x = 16_000; x >= 1 && googleCount < 20; x--) {
                final String url = snappyUrl(x);
                if (url != null && url.contains("google")) {
                    expGoogle.put(x).put('\t').put(url).put('\t').put(x * 0.5).put('\n');
                    googleCount++;
                }
            }
            final StringSink expEmoji = new StringSink();
            expEmoji.put("id\turl\n");
            int emojiCount = 0;
            long nonNullCount = 0;
            long charLenSum = 0;
            long byteLenSum = 0;
            for (int x = 1; x <= 16_000; x++) {
                final String url = snappyUrl(x);
                if (url != null) {
                    nonNullCount++;
                    charLenSum += url.codePointCount(0, url.length());
                    byteLenSum += url.getBytes(StandardCharsets.UTF_8).length;
                    if (emojiCount < 20 && url.contains("\ud83d\ude80")) {
                        expEmoji.put(x).put('\t').put(url).put('\n');
                        emojiCount++;
                    }
                } else {
                    // QuestDB returns -1 (TableUtils.NULL_LEN) for length(NULL) and length_bytes(NULL).
                    charLenSum -= 1;
                    byteLenSum -= 1;
                }
            }
            final String expCharLen = "COUNT\tSUM\n" + nonNullCount + '\t' + charLenSum + '\n';
            final String expByteLen = "COUNT\tSUM\n" + nonNullCount + '\t' + byteLenSum + '\n';

            final String prevMode = configuration.getBatchReadMode().getName();
            for (String readMode : new String[]{"mmap", "io"}) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, readMode);
                try {
                    // Full Snappy VARCHAR decode + filter + ORDER BY.
                    assertBatch(
                            compiler,
                            context,
                            "SELECT id, url, val FROM read_parquet('snappy_wide.parquet', true) WHERE url LIKE '%google%' ORDER BY id DESC LIMIT 20",
                            expGoogle
                    );
                    assertBatch(
                            compiler,
                            context,
                            "SELECT id, url FROM read_parquet('snappy_wide.parquet', true) WHERE url LIKE '%\ud83d\ude80%' ORDER BY id LIMIT 20",
                            expEmoji
                    );

                    // Full UTF-8 character-length decode (non-ASCII column requires UTF-8 bytes).
                    assertBatch(
                            compiler,
                            context,
                            "SELECT COUNT(url), SUM(length(url)) FROM read_parquet('snappy_wide.parquet', true)",
                            expCharLen
                    );

                    // Aux-only Snappy partial prefix decompression (DELTA_LENGTH_BYTE_ARRAY skips UTF-8 payload!).
                    final long skippedBefore = ParquetPartitionDecoder.getPartialSkippedBytes();
                    assertBatch(
                            compiler,
                            context,
                            "SELECT COUNT(url), SUM(length_bytes(url)) FROM read_parquet('snappy_wide.parquet', true)",
                            expByteLen
                    );
                    final long skippedAfter = ParquetPartitionDecoder.getPartialSkippedBytes();
                    Assert.assertTrue(
                            "expected Snappy aux-only partial prefix decompression to skip UTF-8 payload bytes (mode="
                                    + readMode + ", delta=" + (skippedAfter - skippedBefore) + ")",
                            skippedAfter > skippedBefore
                    );
                } finally {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, prevMode);
                }
            }
        });
    }

    private static final class RecordingMmapDecoder implements ParquetDecoder {
        private final AtomicInteger callCount;
        private final long rgBytes;
        private final int rgCount;
        private final AtomicIntegerArray rgPrefetchCounts;
        private volatile boolean isLastBackward;
        private volatile long lastMaxBytes;
        private volatile long maxClaimedRangeBytes;

        RecordingMmapDecoder(int rgCount, long rgBytes, AtomicIntegerArray rgPrefetchCounts, AtomicInteger callCount) {
            this.rgCount = rgCount;
            this.rgBytes = rgBytes;
            this.rgPrefetchCounts = rgPrefetchCounts;
            this.callCount = callCount;
        }

        long getLastMaxBytes() {
            return lastMaxBytes;
        }

        long getMaxClaimedRangeBytes() {
            return maxClaimedRangeBytes;
        }

        boolean isLastBackward() {
            return isLastBackward;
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
            return 3;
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
            return 0x1000L;
        }

        @Override
        public long getFileSize() {
            return rgCount * rgBytes;
        }

        @Override
        public int getRowGroupCount() {
            return rgCount;
        }

        @Override
        public long getRowGroupColumnsCompressedBytes(int rowGroupIndex, DirectIntList columns) {
            return rgBytes;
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
            callCount.incrementAndGet();
            lastMaxBytes = maxBytes;
            isLastBackward = isBackward;
            long bytes = 0;
            for (int rg = rgLo; rg < rgHi; rg++) {
                rgPrefetchCounts.incrementAndGet(rg);
                bytes += rgBytes;
            }
            if (bytes > maxClaimedRangeBytes) {
                maxClaimedRangeBytes = bytes;
            }
            return Math.min(bytes, maxBytes);
        }

        @Override
        public long windowPageBytes(long allocator, DirectIntList columns, int rowGroup, int rowLo, int rowHi, ParquetDecodeProgress progress) {
            return 0;
        }
    }
}
