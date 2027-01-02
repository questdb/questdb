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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.PartitionDeltaStats;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.idx.AbstractPostingIndexReader;
import io.questdb.cairo.idx.BitpackUtils;
import io.questdb.cairo.idx.CoveringRowCursor;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.idx.PostingIndexBwdReader;
import io.questdb.cairo.idx.PostingIndexFwdReader;
import io.questdb.cairo.idx.PostingIndexNative;
import io.questdb.cairo.idx.PostingIndexUtils;
import io.questdb.cairo.idx.PostingIndexWriter;
import io.questdb.cairo.read.ChunkWindow;
import io.questdb.cairo.read.FileRead;
import io.questdb.cairo.read.FileReadListener;
import io.questdb.cairo.read.FileReadPool;
import io.questdb.cairo.read.FileReadQueue;
import io.questdb.cairo.read.IoParquetFile;
import io.questdb.cairo.sql.PartitionFrameDecoder;
import io.questdb.cairo.sql.PartitionFrameSource;
import io.questdb.cairo.sql.PartitionFrameStateFactory;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.vm.MemoryCMARWImpl;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetDecodeProgress;
import io.questdb.griffin.engine.table.parquet.ParquetFileDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.CharSequenceHashSet;
import io.questdb.std.CharSequenceIntHashMap;
import io.questdb.std.DirectIntList;
import io.questdb.std.FilesFacade;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.IntHashSet;
import io.questdb.std.LongHashSet;
import io.questdb.std.LongList;
import io.questdb.std.LongObjHashMap;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.sql.TestDeltaHarness;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.LimitedMemoryTracker;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.CRC32;

import static io.questdb.cairo.TableUtils.COLUMN_NAME_TXN_NONE;

/**
 * Focused regression tests for Java scan, explicit I/O, direct I/O, posting/covering index,
 * Parquet decoder resource handoff, and C++ bp_bitpack audit fixes.
 */
public class BatchScanIoIndexAuditFixTest extends AbstractCairoTest {
    private static final long DAY1_TS = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");

    @Override
    @Before
    public void setUp() {
        super.setUp();
        inputRoot = root;
    }

    @Override
    @After
    public void tearDown() throws Exception {
        AbstractPostingIndexReader.SparseGenSidecarPrefixSum.setTrackComputeOrdinalCallsForTesting(false);
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LOCATOR_OPEN_PARTITIONS, 16);
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_MATERIALIZATION_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_STATISTICS_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 1_048_576);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
        setProperty(PropertyKey.CAIRO_POSTING_INDEX_ROW_ID_ENCODING, "delta");
        sqlExecutionContext.setQueryEngine(configuration.getSqlQueryEngine());
        super.tearDown();
    }

    /**
     * Verifies {@code bp_bitpack.cpp} ({@code unpack_from_scalar}) and {@link BitpackUtils}:
     * zero {@code valueCount} returns without touching {@code srcAddr}/{@code destAddr},
     * widths 57..64 handle spill bits and shift-by-64 without UB across every unaligned
     * {@code startIndex} (all {@code skip_bits} 0..7) on exact-sized buffers with zero trailing slack,
     * and {@link BitpackUtils#unpackValue} handles {@code bitWidth == 0}.
     */
    @Test
    public void testBitpackUtilsAndNativeUnpackValuesFromEdgeWidthsAndZeroCount() throws Exception {
        assertMemoryLeak(() -> {
            // valueCount == 0 with null pointers must immediately return without dereferencing src/dest.
            BitpackUtils.unpackValuesFrom(0L, 0, 0, 63, 123L, 0L);
            BitpackUtils.unpackValuesFrom(0L, 5, 0, 64, 123L, 0L);
            BitpackUtils.unpackAllValues(0L, 0, 64, 123L, 0L);
            if (PostingIndexNative.isNativeAvailable()) {
                PostingIndexNative.unpackValuesFrom(0L, 0, 0, 63, 123L, 0L);
                PostingIndexNative.unpackValuesFrom(0L, 7, 0, 64, 123L, 0L);
                PostingIndexNative.unpackAllValuesNative(0L, 0, 64, 123L, 0L);
            }

            // bitWidth == 0 returns minValue directly without reading srcAddr.
            Assert.assertEquals(42_000L, BitpackUtils.unpackValue(0L, 17, 0, 42_000L));

            final int count = 64;
            final int[] widths = {1, 7, 8, 13, 16, 23, 31, 32, 33, 56, 57, 58, 59, 60, 61, 62, 63, 64};
            final long valuesBytes = (long) count * Long.BYTES;
            final long valuesAddr = Unsafe.malloc(valuesBytes, MemoryTag.NATIVE_DEFAULT);
            final long outJavaAddr = Unsafe.malloc(valuesBytes, MemoryTag.NATIVE_DEFAULT);
            final long outNativeAddr = Unsafe.malloc(valuesBytes, MemoryTag.NATIVE_DEFAULT);
            try {
                for (int w : widths) {
                    final long mask = w == 64 ? -1L : (1L << w) - 1L;
                    final long minValue = w == 64 ? 0L : 1_000_000L;
                    final long[] expected = new long[count];
                    long expectedSum = 0L;
                    for (int i = 0; i < count; i++) {
                        final long raw;
                        if (i == 0) {
                            raw = 0L;
                        } else if (i == 1) {
                            raw = mask;
                        } else if (i == 2) {
                            raw = (w == 64 ? Long.MIN_VALUE : (1L << (w - 1))) & mask;
                        } else if (i == 3) {
                            raw = 0x5555_5555_5555_5555L & mask;
                        } else if (i == 4) {
                            raw = 0xAAAA_AAAA_AAAA_AAAAL & mask;
                        } else {
                            raw = (0x9E37_79B9_7F4A_7C15L * (i + 1L)) & mask;
                        }
                        expected[i] = minValue + raw;
                        expectedSum += expected[i];
                        Unsafe.putLong(valuesAddr + (long) i * Long.BYTES, expected[i]);
                    }

                    final int packedBytes = BitpackUtils.packedDataSize(count, w);
                    final long packedAddr = Unsafe.malloc(packedBytes, MemoryTag.NATIVE_DEFAULT);
                    try {
                        PostingIndexNative.packValuesNative(valuesAddr, count, minValue, w, packedAddr);

                        // Full unpack + sum + single-value parity
                        BitpackUtils.unpackAllValues(packedAddr, count, w, minValue, outJavaAddr);
                        Assert.assertEquals("sum mismatch for bitWidth=" + w,
                                expectedSum, BitpackUtils.sumUnpackedValues(packedAddr, count, w, minValue));
                        for (int i = 0; i < count; i++) {
                            Assert.assertEquals("unpackAll mismatch [w=" + w + ", i=" + i + "]",
                                    expected[i], Unsafe.getLong(outJavaAddr + (long) i * Long.BYTES));
                            Assert.assertEquals("unpackValue mismatch [w=" + w + ", i=" + i + "]",
                                    expected[i], BitpackUtils.unpackValue(packedAddr, i, w, minValue));
                        }

                        // Slice unpack across every unaligned startIndex (0..15 covers all skip_bits 0..7)
                        final int[] sliceLens = {0, 1, 2, 7, 8, 17};
                        for (int start = 0; start < 16; start++) {
                            for (int len : sliceLens) {
                                final int sliceCount = Math.min(len, count - start);
                                BitpackUtils.unpackValuesFrom(packedAddr, start, sliceCount, w, minValue, outJavaAddr);
                                for (int k = 0; k < sliceCount; k++) {
                                    Assert.assertEquals("Java unpackValuesFrom mismatch [w=" + w + ", start=" + start + ", k=" + k + "]",
                                            expected[start + k], Unsafe.getLong(outJavaAddr + (long) k * Long.BYTES));
                                }
                                if (PostingIndexNative.isNativeAvailable()) {
                                    PostingIndexNative.unpackValuesFrom(packedAddr, start, sliceCount, w, minValue, outNativeAddr);
                                    for (int k = 0; k < sliceCount; k++) {
                                        Assert.assertEquals("Native unpackValuesFrom mismatch [w=" + w + ", start=" + start + ", k=" + k + "]",
                                                expected[start + k], Unsafe.getLong(outNativeAddr + (long) k * Long.BYTES));
                                    }
                                }
                            }
                            // Remainder to exact buffer end (checks zero trailing overread)
                            final int rem = count - start;
                            BitpackUtils.unpackValuesFrom(packedAddr, start, rem, w, minValue, outJavaAddr);
                            if (PostingIndexNative.isNativeAvailable()) {
                                PostingIndexNative.unpackValuesFrom(packedAddr, start, rem, w, minValue, outNativeAddr);
                            }
                            for (int k = 0; k < rem; k++) {
                                Assert.assertEquals("Java tail unpack mismatch [w=" + w + ", start=" + start + ", k=" + k + "]",
                                        expected[start + k], Unsafe.getLong(outJavaAddr + (long) k * Long.BYTES));
                                if (PostingIndexNative.isNativeAvailable()) {
                                    Assert.assertEquals("Native tail unpack mismatch [w=" + w + ", start=" + start + ", k=" + k + "]",
                                            expected[start + k], Unsafe.getLong(outNativeAddr + (long) k * Long.BYTES));
                                }
                            }
                        }
                    } finally {
                        Unsafe.free(packedAddr, packedBytes, MemoryTag.NATIVE_DEFAULT);
                    }
                }
            } finally {
                Unsafe.free(outNativeAddr, valuesBytes, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(outJavaAddr, valuesBytes, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(valuesAddr, valuesBytes, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    /**
     * Verifies {@link ChunkWindow#open(IoParquetFile, int, IntHashSet)} clears its open cache
     * ({@code source}, {@code lastOpenFileId}, {@code lastOpenedColumns}) before {@code planExtents}
     * so an OOM failure inside {@code planExtents} cannot leave stale cache keys that cause the next
     * {@code open} for the same file, row group, and columns to skip planning extents.
     */
    @Test
    public void testChunkWindowFailedPlanExtentsResetsCacheWithoutStaleHit() throws Exception {
        assertMemoryLeak(() -> {
            final int rowCount = 4_000;
            execute("""
                    CREATE TABLE cw_src AS (
                        SELECT
                            '2024-01-01T00:00:00'::TIMESTAMP + x * 1_000L ts,
                            x::LONG k,
                            ('wide_chunk_window_payload_value_for_oom_reopen_verification_' || x)::VARCHAR v
                        FROM long_sequence(4_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            final String fileName = "cw_oom_reopen.parquet";
            exportTableToParquet("cw_src", fileName, rowCount, 8_192, ParquetCompression.COMPRESSION_UNCOMPRESSED, true);

            try (
                    Path pqPath = new Path().of(root).concat(fileName);
                    FileReadPool pool = new FileReadPool(TestFilesFacadeImpl.INSTANCE, 0);
                    ChunkWindow chunkWindow = new ChunkWindow();
                    ParquetFileDecoder extentsDecoder = new ParquetFileDecoder();
                    RowGroupBuffers buffers = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                    DirectIntList decodeCols = new DirectIntList(4, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                    ParquetDecodeProgress progress = new ParquetDecodeProgress();
                    LimitedMemoryTracker tracker = new LimitedMemoryTracker(16L << 20)
            ) {
                final FileReadQueue queue = pool.acquireQueue();
                final IoParquetFile ioFile = new IoParquetFile(TestFilesFacadeImpl.INSTANCE, () -> {
                });
                try {
                    Assert.assertTrue(ioFile.open(pqPath, false, null));
                    ioFile.checkOpen();

                    final IntHashSet col1Only = new IntHashSet();
                    col1Only.add(1);
                    final IntHashSet cols1And2 = new IntHashSet();
                    cols1And2.add(1);
                    cols1And2.add(2);

                    chunkWindow.of(4_096L, queue, tracker, w -> {
                    });
                    // Prime cache with narrow column 1 only.
                    chunkWindow.open(ioFile, 0, col1Only);
                    final long usedAfterNarrow = tracker.getUsed();
                    Assert.assertTrue(usedAfterNarrow > 0L);

                    // Lower tracker ceiling so opening cols1And2 fails with OOM inside planExtents -> memory.allocate().
                    tracker.setLimit(usedAfterNarrow + 1_024L);
                    final CairoException oom = Assert.assertThrows(
                            CairoException.class,
                            () -> chunkWindow.open(ioFile, 0, cols1And2)
                    );
                    Assert.assertTrue("expected OOM from planExtents", oom.isOutOfMemory());

                    // Raise limit and re-open the EXACT same (ioFile, rg=0, cols1And2).
                    // If openSource published lastOpenFileId/lastOpenedColumns before planExtents threw,
                    // this call would wrongly take the cache hit with empty extents and fail/corrupt decode.
                    tracker.setLimit(16L << 20);
                    chunkWindow.open(ioFile, 0, cols1And2);

                    decodeCols.add(1);
                    decodeCols.add(ColumnType.LONG);
                    decodeCols.add(2);
                    decodeCols.add(ColumnType.VARCHAR);
                    extentsDecoder.ofExtents(ioFile.getDecoder(), chunkWindow.getExtentsAddress(), ioFile.getOpenId());

                    final long allocator = Unsafe.getNativeAllocator(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                    progress.forget();
                    while (true) {
                        Assert.assertTrue(chunkWindow.advance());
                        extentsDecoder.listMissing(allocator, decodeCols, 0, 0, rowCount, 0, 0, progress);
                        if (!chunkWindow.readMissing()) {
                            break;
                        }
                    }
                    extentsDecoder.decodeRowGroup(buffers, decodeCols, 0, 0, rowCount, progress, false);
                    final long dataPtr = buffers.getChunkDataPtr(0);
                    long actualSum = 0L;
                    for (int r = 0; r < rowCount; r++) {
                        actualSum += Unsafe.getLong(dataPtr + (long) r * Long.BYTES);
                    }
                    Assert.assertEquals((long) rowCount * (rowCount + 1L) / 2L, actualSum);
                } finally {
                    chunkWindow.detachPartition();
                    ioFile.release();
                    ioFile.closePath();
                    queue.close();
                }
            }
        });
    }

    /**
     * Verifies {@link io.questdb.griffin.batch.scan.DictionaryConjuncts} resets {@code isApplied} and
     * {@code hasDroppedRows} when a subsequent partition/row-group declines dictionary filtering,
     * keys its prefetch cache by {@code fileId}, and tracks {@code prefetchColumns} under
     * {@code MemoryTracker} across both {@code mmap} and {@code io} modes.
     */
    @Test
    public void testDictionaryConjunctsFlagResetAcrossMixedDictionaryAndPlainPartitions() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 2_000);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 1_024);

            // Partition 0: low-cardinality dictionary-encoded INT column v (values 0..9 -> dictionary filter applies).
            // Partition 1: high-cardinality unique values in v so dictionary falls back to PLAIN (ok == false).
            execute("""
                    CREATE TABLE dict_reset_t (
                        k LONG,
                        v INT,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    INSERT INTO dict_reset_t
                    SELECT x, (x % 10)::INT, '2024-01-01T00:00:00'::TIMESTAMP + x * 1_000L
                    FROM long_sequence(4_000)
                    """);
            execute("""
                    INSERT INTO dict_reset_t
                    SELECT 10_000 + x, (CASE WHEN x % 500 = 0 THEN 3 ELSE 100_000 + x END)::INT,
                           '2024-01-02T00:00:00'::TIMESTAMP + x * 1_000L
                    FROM long_sequence(4_000)
                    """);
            // Add an active Day 3 partition so both Day 1 and Day 2 convert to Parquet.
            execute("INSERT INTO dict_reset_t VALUES (99_999, 999_999, '2024-01-03T00:00:00')");
            execute("ALTER TABLE dict_reset_t CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");

            // Plain Java oracle:
            // Partition 0: x in 1..4000 with x % 10 == 3 -> 400 rows (3, 13, ..., 3993)
            // Partition 1: x in 1..4000 with x % 500 == 0 -> 8 rows (k = 10500, 11000, ..., 14000)
            long expectedCount = 0L;
            long expectedSum = 0L;
            for (int x = 1; x <= 4_000; x++) {
                if (x % 10 == 3) {
                    expectedCount++;
                    expectedSum += x;
                }
                if (x % 500 == 0) {
                    expectedCount++;
                    expectedSum += 10_000L + x;
                }
            }
            final String expected = "c\ts\n" + expectedCount + "\t" + expectedSum + "\n";

            final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String mode : new String[]{"mmap", "io"}) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, "io".equals(mode) ? 2 : 0);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16L << 20);
                    // Forward and backward scans cross dictionary -> plain and plain -> dictionary transitions.
                    assertQuery("SELECT count() c, sum(k) s FROM dict_reset_t WHERE v = 3")
                            .noLeakCheck()
                            .returns(expected);
                    assertQuery("SELECT count() c, sum(k) s FROM (SELECT k, v, ts FROM dict_reset_t WHERE v = 3 ORDER BY ts DESC)")
                            .noLeakCheck()
                            .returns(expected);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prevEngine);
            }
        });
    }

    /**
     * Verifies {@link FileReadPool} partial-prefix resume on {@code RWF_NOWAIT} {@code EAGAIN}
     * reads only the cold tail suffix (no 2x read amplification while preserving {@link FileRead}
     * offset/length metadata), large batches on {@code !isNowaitSupported} do not trigger cold
     * backoff, and {@link FileReadQueue#submitBatch(ObjList)} submits non-null reads in one batch.
     */
    @Test
    public void testFileReadPoolNowaitPartialPrefixLargeBatchAndSubmitBatchList() throws Exception {
        assertMemoryLeak(() -> {
            final int totalLen = 64;
            final int prefixLen = 16;
            final long largeLen = (2L << 20) + 4_096L;
            final java.nio.file.Path dataFile = java.nio.file.Path.of(root, "pool_audit_test.bin");
            final byte[] fileBytes = new byte[(int) largeLen + 4_096];
            for (int i = 0; i < fileBytes.length; i++) {
                fileBytes[i] = (byte) ((i * 31 + 7) & 0xFF);
            }
            java.nio.file.Files.write(dataFile, fileBytes);

            final AtomicLong lastReadOffset = new AtomicLong(-1L);
            final AtomicLong lastReadLen = new AtomicLong(-1L);
            final FilesFacade spyFf = new TestFilesFacadeImpl() {
                @Override
                public boolean isCachingSafe() {
                    return true;
                }

                @Override
                public long read(long fd, long buf, long len, long offset) {
                    lastReadOffset.set(offset);
                    lastReadLen.set(len);
                    return super.read(fd, buf, len, offset);
                }
            };

            final long buf = Unsafe.malloc(largeLen, MemoryTag.NATIVE_DEFAULT);
            long fd = -1;
            try (
                    Path p = new Path().of(dataFile.toString());
                    FileReadPool pool = new FileReadPool(spyFf, 2)
            ) {
                fd = spyFf.openRO(p.$());
                Assert.assertTrue(fd >= 0);

                // 1. Partial prefix hit (16B) followed by NOWAIT_EAGAIN: async worker reads ONLY [offset+16, offset+64).
                final long startOffset = 256L;
                final AtomicInteger nowaitCalls = new AtomicInteger();
                pool.setNowaitReaderForTesting((readFd, dst, len, offset) -> {
                    nowaitCalls.incrementAndGet();
                    if (offset == startOffset) {
                        return TestFilesFacadeImpl.INSTANCE.read(readFd, dst, prefixLen, offset);
                    }
                    return FileReadPool.NOWAIT_EAGAIN;
                });
                final FileReadQueue q1 = pool.acquireQueue();
                try {
                    q1.setTryNonBlocking(true);
                    final CountDownLatch done = new CountDownLatch(1);
                    final FileRead read = new FileRead().of(fd, buf, totalLen, startOffset, r -> done.countDown());
                    q1.submit(read);
                    Assert.assertTrue(done.await(10, TimeUnit.SECONDS));
                    Assert.assertEquals("must probe prefix then EAGAIN via preadNowait", 2, nowaitCalls.get());
                    Assert.assertEquals(totalLen, read.getResult());
                    Assert.assertEquals("read offset must remain unchanged", startOffset, read.getOffset());
                    Assert.assertEquals("read length must remain unchanged", totalLen, read.getLength());
                    Assert.assertEquals("async fallback must start past warm prefix", startOffset + prefixLen, lastReadOffset.get());
                    Assert.assertEquals("async fallback must read only cold suffix", totalLen - prefixLen, lastReadLen.get());
                    for (int i = 0; i < totalLen; i++) {
                        Assert.assertEquals("byte mismatch at " + i, fileBytes[(int) startOffset + i], Unsafe.getByte(buf + i));
                    }
                } finally {
                    q1.close();
                }

                // 2. On !isNowaitSupported, bypassing inline read for > 2 MiB batch must NOT mark queue cold.
                pool.setNowaitReaderForTesting((readFd, dst, len, offset) -> FileReadPool.NOWAIT_UNSUPPORTED);
                final FileReadQueue q2 = pool.acquireQueue();
                try {
                    q2.setTryNonBlocking(true);
                    final CountDownLatch primeDone = new CountDownLatch(1);
                    q2.submit(new FileRead().of(fd, buf, 64L, 0L, r -> primeDone.countDown()));
                    Assert.assertTrue(primeDone.await(10, TimeUnit.SECONDS));
                    Assert.assertTrue(q2.isWarmNonBlocking());

                    final CountDownLatch largeDone = new CountDownLatch(1);
                    final FileRead largeRead = new FileRead().of(fd, buf, largeLen, 0L, r -> largeDone.countDown());
                    q2.submit(largeRead);
                    Assert.assertTrue(largeDone.await(10, TimeUnit.SECONDS));
                    Assert.assertEquals(largeLen, largeRead.getResult());
                    Assert.assertTrue("oversized inline bypass must not mark queue cold", q2.isWarmNonBlocking());
                } finally {
                    q2.close();
                    pool.setNowaitReaderForTesting(null);
                }

                // 3. FileReadQueue.submitBatch(ObjList<FileRead>) skips nulls and submits remaining reads in one lock.
                final FileReadQueue q3 = pool.acquireQueue();
                try {
                    q3.setTryNonBlocking(false);
                    final CountDownLatch batchDone = new CountDownLatch(3);
                    final FileReadListener listener = r -> batchDone.countDown();
                    final ObjList<FileRead> batch = new ObjList<>();
                    final FileRead r0 = new FileRead().of(fd, buf, 32L, 0L, listener);
                    final FileRead r1 = new FileRead().of(fd, buf + 32L, 32L, 64L, listener);
                    final FileRead r2 = new FileRead().of(fd, buf + 64L, 32L, 128L, listener);
                    batch.add(r0);
                    batch.add(null);
                    batch.add(r1);
                    batch.add(r2);
                    final long locksBefore = pool.getSubmitLockCount();
                    q3.submitBatch(batch);
                    Assert.assertTrue(batchDone.await(10, TimeUnit.SECONDS));
                    Assert.assertEquals(locksBefore + 1L, pool.getSubmitLockCount());
                    Assert.assertEquals(32L, r0.getResult());
                    Assert.assertEquals(32L, r1.getResult());
                    Assert.assertEquals(32L, r2.getResult());
                    for (int i = 0; i < 32; i++) {
                        Assert.assertEquals(fileBytes[i], Unsafe.getByte(buf + i));
                        Assert.assertEquals(fileBytes[64 + i], Unsafe.getByte(buf + 32L + i));
                        Assert.assertEquals(fileBytes[128 + i], Unsafe.getByte(buf + 64L + i));
                    }
                } finally {
                    q3.close();
                }

                // 4. Throwing NowaitReader on single-read submit() must still hand off the read so isPending
                //    is never stranded true and the inline probe is released cleanly.
                final FileReadQueue q4 = pool.acquireQueue();
                try {
                    q4.setTryNonBlocking(true);
                    pool.setNowaitReaderForTesting((readFd, dst, len, offset) -> {
                        throw new RuntimeException("simulated-nowait-single-boom");
                    });
                    final CountDownLatch handoffDone = new CountDownLatch(1);
                    final FileRead singleRead = new FileRead().of(fd, buf, totalLen, startOffset, r -> handoffDone.countDown());
                    final RuntimeException boom = Assert.assertThrows(RuntimeException.class, () -> q4.submit(singleRead));
                    Assert.assertEquals("simulated-nowait-single-boom", boom.getMessage());
                    Assert.assertTrue("throwing NowaitReader must still complete single read asynchronously",
                            handoffDone.await(10, TimeUnit.SECONDS));
                    Assert.assertEquals(totalLen, singleRead.getResult());
                    for (int i = 0; i < totalLen; i++) {
                        Assert.assertEquals("byte mismatch at " + i, fileBytes[(int) startOffset + i], Unsafe.getByte(buf + i));
                    }

                    // Resubmitting the same FileRead after clearing the failing hook succeeds (proves isPending
                    // was cleared and the inline probe was released).
                    pool.setNowaitReaderForTesting((readFd, dst, len, offset) ->
                            TestFilesFacadeImpl.INSTANCE.read(readFd, dst, len, offset));
                    final CountDownLatch retryDone = new CountDownLatch(1);
                    singleRead.of(fd, buf, totalLen, startOffset, r -> retryDone.countDown());
                    q4.submit(singleRead);
                    Assert.assertTrue(retryDone.await(10, TimeUnit.SECONDS));
                    Assert.assertEquals(totalLen, singleRead.getResult());
                } finally {
                    pool.setNowaitReaderForTesting(null);
                    q4.close();
                }
            } finally {
                if (fd >= 0) {
                    spyFf.close(fd);
                }
                Unsafe.free(buf, largeLen, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    /**
     * Verifies {@link io.questdb.griffin.batch.scan.IoParquetScan} keeps {@code isLoadingPageIndex}
     * consistent across concurrent late-filter collapse and concurrent {@code applyRuntimeFilters()}
     * under multi-worker explicit {@code io} reads and memory limits.
     */
    @Test(timeout = 60_000)
    public void testIoParquetScanPageIndexLateFilterCollapseAndConcurrentRuntimeFilters() throws Exception {
        assertMemoryLeak(() -> {
            final int totalRows = 65_536;
            execute("""
                    CREATE TABLE pq_pi_src AS (
                        SELECT
                            '2024-01-01T00:00:00'::TIMESTAMP + x * 1_000L ts,
                            (x % 100)::INT k1,
                            (x % 40)::INT k3,
                            (x % 64)::INT join_k,
                            (x % 1_024)::LONG price_x2,
                            'late_payload_text_for_page_index_collapse_' || (x % 5_000) wide_text
                        FROM long_sequence(65_536)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            final String file = "pq_page_index_collapse_16rg.parquet";
            exportTableToParquet("pq_pi_src", file, 4_096, 4_096, ParquetCompression.COMPRESSION_UNCOMPRESSED, true);

            // Compute independent plain-Java expectations for both queries.
            long collapseCount = 0L;
            long collapseSum = 0L;
            long joinCount = 0L;
            long joinSum = 0L;
            for (int x = 1; x <= totalRows; x++) {
                final int k1 = x % 100;
                final int k3 = x % 40;
                final int jk = x % 64;
                final long priceX2 = x % 1_024;
                if (((k1 * 2 + k3) % 50) == 7) {
                    collapseCount++;
                    collapseSum += priceX2;
                }
                if ((jk == 3 || jk == 17 || jk == 41) && ((k1 * 2 + k3) % 25) == 3) {
                    joinCount++;
                    joinSum += priceX2;
                }
            }
            final String collapseExpected = "c\ts\n" + collapseCount + "\t" + collapseSum + "\n";
            final String joinExpected = "c\ts\n" + joinCount + "\t" + joinSum + "\n";

            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_MATERIALIZATION_ENABLED, "true");
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16L << 20);

            final TestWorkerPool pool = new TestWorkerPool("pq-pi-collapse", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            engine.closeNameRegistry();
            try {
                TestUtils.execute(pool, (eng, compiler, ctx) -> {
                    eng.execute("""
                            CREATE TABLE rhs_keys (jk INT)
                            """, ctx);
                    eng.execute("INSERT INTO rhs_keys VALUES (3), (17), (41)", ctx);

                    final QueryEngine prevEngine = ctx.getQueryEngine();
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    try {
                        final String collapseSql = "SELECT count() c, sum(price_x2) s FROM read_parquet('" + file + "') "
                                + "WHERE ((k1 * 2 + k3) % 50) = 7 AND length(wide_text) > 0";
                        final String joinSql = "SELECT count() c, sum(p.price_x2) s "
                                + "FROM read_parquet('" + file + "') p "
                                + "JOIN rhs_keys r ON p.join_k = r.jk "
                                + "WHERE ((p.k1 * 2 + p.k3) % 25) = 3 AND length(p.wide_text) > 0";

                        // Execute twice per compiled factory (exercises rewind + concurrent runtime filter pushdown).
                        try (RecordCursorFactory f = compiler.compile(collapseSql, ctx).getRecordCursorFactory()) {
                            for (int pass = 0; pass < 2; pass++) {
                                try (RecordCursor c = f.getCursor(ctx)) {
                                    TestUtils.assertCursor(collapseExpected, c, f.getMetadata(), true, new StringSink());
                                }
                            }
                        }
                        try (RecordCursorFactory f = compiler.compile(joinSql, ctx).getRecordCursorFactory()) {
                            for (int pass = 0; pass < 2; pass++) {
                                try (RecordCursor c = f.getCursor(ctx)) {
                                    TestUtils.assertCursor(joinExpected, c, f.getMetadata(), true, new StringSink());
                                }
                            }
                        }
                    } finally {
                        ctx.setQueryEngine(prevEngine);
                    }
                }, configuration, LOG);
            } finally {
                engine.reloadTableNames();
            }
        });
    }

    /**
     * Verifies {@link io.questdb.griffin.batch.scan.IoRowFetch}:
     * <ol>
     *   <li>Bounds open partitions across multi-partition fetches ({@code maxOpenPartitions = 2} across 8 partitions)
     *       and slices wide native windows via bounded {@code FetchWindow} {@code byteLimit} across both
     *       {@code STRING} (deferred texts) and {@code VARCHAR}/{@code LONG} columns.</li>
     *   <li>Checks {@code partition.checkFiles()} before branching on {@code isDelta()} in {@code planWave()}
     *       so a failed async Delta open throws immediately instead of looping infinitely in the native branch.</li>
     * </ol>
     */
    @Test(timeout = 60_000)
    public void testIoRowFetchBoundedPartitionsSubWindowByteLimitAndFailedDeltaOpen() throws Exception {
        // Part A: Multi-partition bounded open partitions + tiny window byte limit forcing sub-window continuations.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LOCATOR_OPEN_PARTITIONS, 2);

            final CairoConfiguration tinyWindowCfg = new CairoConfigurationWrapper(configuration) {
                @Override
                public long getBatchReadWindowByteLimit() {
                    return 8_192L;
                }
            };
            final TestWorkerPool pool = new TestWorkerPool("row-fetch-bounded", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            engine.closeNameRegistry();
            try {
                TestUtils.execute(pool, (eng, compiler, ctx) -> {
                    eng.getBatchTestHooks().setSmallDataShared(true);
                    eng.execute("""
                            CREATE TABLE fetch_multi (
                                k LONG,
                                ord LONG,
                                s STRING,
                                v VARCHAR,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                            """, ctx);

                    // 8 daily partitions x 40 rows = 320 rows; wide STRING + VARCHAR exceeds 8 KiB per partition.
                    final String pad = "x".repeat(300);
                    for (int day = 0; day < 8; day++) {
                        final long baseTs = DAY1_TS + day * 86_400_000_000L;
                        eng.execute(
                                "INSERT INTO fetch_multi SELECT "
                                        + "((" + day + " * 40) + x)::LONG, "
                                        + "((x * 13 + " + day + ") % 1_000)::LONG, "
                                        + "('str_" + day + "_' || x || '_" + pad + "'), "
                                        + "('vc_" + day + "_' || x || '_" + pad + "')::VARCHAR, "
                                        + "(" + baseTs + "L + x * 1_000L)::TIMESTAMP "
                                        + "FROM long_sequence(40)",
                                ctx
                        );
                    }
                    // Mix native (days 0..3) and Parquet (days 4..7) partitions.
                    eng.execute("ALTER TABLE fetch_multi CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-05'", ctx);

                    // Compute exact Top-120 ordered by (ord, k) independently in plain Java.
                    final int total = 8 * 40;
                    final long[] keys = new long[total];
                    final long[] ords = new long[total];
                    final int[] days = new int[total];
                    final int[] xs = new int[total];
                    int idx = 0;
                    for (int day = 0; day < 8; day++) {
                        for (int x = 1; x <= 40; x++) {
                            keys[idx] = day * 40L + x;
                            ords[idx] = (x * 13L + day) % 1_000L;
                            days[idx] = day;
                            xs[idx] = x;
                            idx++;
                        }
                    }
                    final Integer[] order = new Integer[total];
                    for (int i = 0; i < total; i++) {
                        order[i] = i;
                    }
                    Arrays.sort(order, (a, b) -> {
                        final int c = Long.compare(ords[a], ords[b]);
                        return c != 0 ? c : Long.compare(keys[a], keys[b]);
                    });
                    final StringSink expectedWithStr = new StringSink();
                    expectedWithStr.put("k\tord\ts\tv\n");
                    final StringSink expectedNoStr = new StringSink();
                    expectedNoStr.put("k\tord\tv\n");
                    for (int i = 0; i < 120; i++) {
                        final int row = order[i];
                        final String sVal = "str_" + days[row] + "_" + xs[row] + "_" + pad;
                        final String vVal = "vc_" + days[row] + "_" + xs[row] + "_" + pad;
                        expectedWithStr.put(keys[row]).put('\t').put(ords[row]).put('\t').put(sVal).put('\t').put(vVal).put('\n');
                        expectedNoStr.put(keys[row]).put('\t').put(ords[row]).put('\t').put(vVal).put('\n');
                    }

                    final QueryEngine prevEngine = ctx.getQueryEngine();
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    try {
                        // Deferred-texts path (includes STRING across mixed native + Parquet waves)
                        try (RecordCursorFactory f = compiler.compile(
                                "SELECT k, ord, s, v FROM fetch_multi ORDER BY ord, k LIMIT 120", ctx).getRecordCursorFactory();
                             RecordCursor c = f.getCursor(ctx)) {
                            TestUtils.assertCursor(expectedWithStr, c, f.getMetadata(), true, new StringSink());
                        }
                        // Non-deferred-texts path (VARCHAR only: evicts both native and Parquet waves)
                        try (RecordCursorFactory f = compiler.compile(
                                "SELECT k, ord, v FROM fetch_multi ORDER BY ord, k LIMIT 120", ctx).getRecordCursorFactory();
                             RecordCursor c = f.getCursor(ctx)) {
                            TestUtils.assertCursor(expectedNoStr, c, f.getMetadata(), true, new StringSink());
                        }
                    } finally {
                        ctx.setQueryEngine(prevEngine);
                    }
                }, tinyWindowCfg, LOG);
            } finally {
                engine.reloadTableNames();
            }
        });

        // Part B: Failed async Delta open during IoRowFetch must throw immediately instead of looping.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);

            final String table = "delta_fetch_open_fail";
            final TestDeltaHarness harness = new TestDeltaHarness()
                    .setExplicitIo(true)
                    .setExplicitIoSupported(true);
            final AtomicInteger workerReadSourceCalls = new AtomicInteger();
            final CairoConfiguration wrappedCfg = new CairoConfigurationWrapper(configuration) {
                @Override
                public PartitionFrameDecoder newPartitionFrameDecoder() {
                    return harness.newDecoder(this);
                }

                @Override
                public PartitionFrameStateFactory newPartitionFrameStateFactory(TableToken tableToken) {
                    if (table.equals(tableToken.getTableName())) {
                        final PartitionFrameStateFactory delegate = harness.newStateFactory(this, tableToken);
                        return new DelegatingPartitionFrameStateFactory(delegate) {
                            @Override
                            public void readSource(long state, PartitionFrameSource target) {
                                if (Thread.currentThread().getName().startsWith(FileReadPool.WORKER_NAME_PREFIX)
                                        && workerReadSourceCalls.incrementAndGet() >= 2) {
                                    throw CairoException.critical(0).put("simulated delta fetch open failure");
                                }
                                super.readSource(state, target);
                            }
                        };
                    }
                    return null;
                }
            };
            final TestWorkerPool pool = new TestWorkerPool("delta-fetch-fail", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            engine.closeNameRegistry();
            try {
                TestUtils.execute(pool, (deltaEng, compiler, ctx) -> {
                    deltaEng.getBatchTestHooks().setSmallDataShared(true);
                    deltaEng.execute(
                            "CREATE TABLE " + table + " (k LONG, ord LONG, wide_late VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                            ctx
                    );
                    deltaEng.execute(
                            "INSERT INTO " + table + " SELECT x, (50 - x)::LONG, "
                                    + "('delta_wide_late_payload_' || x || '_' || '" + "z".repeat(200) + "')::VARCHAR, "
                                    + "timestamp_sequence('2024-01-01T00:00:00', 10_000_000) FROM long_sequence(50)",
                            ctx
                    );
                    final TableToken token = deltaEng.verifyTableName(table);
                    final long baseNameTxn;
                    final long colVer;
                    final int tsColId;
                    try (TableReader r = deltaEng.getReader(token)) {
                        Assert.assertEquals(50, r.openPartition(0));
                        baseNameTxn = r.getTxFile().getPartitionNameTxn(0);
                        colVer = r.getColumnVersionReader().getVersion();
                        tsColId = r.getMetadata().getOriginalWriterIndex(3);
                    }
                    final ObjList<TestDeltaHarness.WindowSpec> windows = new ObjList<>();
                    windows.add(new TestDeltaHarness.WindowSpec(0, 50, false, false, new ObjList<>()));
                    harness.registerPartition(new TestDeltaHarness.PartitionSpec(
                            DAY1_TS, PartitionBy.DAY, ColumnType.TIMESTAMP, tsColId,
                            PartitionFrameSource.NATIVE,
                            baseNameTxn, colVer, 0, 50L, 64, new int[0], new int[0], windows
                    ));
                    markDeltaPartition(deltaEng, table, 0, DAY1_TS);

                    final QueryEngine prevEngine = ctx.getQueryEngine();
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    try {
                        final CairoException err = Assert.assertThrows(CairoException.class, () -> {
                            try (RecordCursorFactory f = compiler.compile(
                                    "SELECT k, ord, wide_late FROM " + table + " ORDER BY ord LIMIT 10", ctx).getRecordCursorFactory();
                                 RecordCursor c = f.getCursor(ctx)) {
                                while (c.hasNext()) {
                                    // expected to throw when IoRowFetch opens the Delta partition
                                }
                            }
                        });
                        TestUtils.assertContains(err.getFlyweightMessage(), "simulated delta fetch open failure");
                        Assert.assertTrue("expected worker readSource failure path", workerReadSourceCalls.get() >= 2);
                    } finally {
                        ctx.setQueryEngine(prevEngine);
                    }
                }, wrappedCfg, LOG);
            } finally {
                engine.reloadTableNames();
            }
            harness.assertNoLeaks();
        });
    }

    /**
     * Verifies {@link io.questdb.griffin.batch.scan.IoRowFetch} strictly bounds peak concurrently
     * open partitions to {@code maxOpenPartitions} across {@code > maxOpenPartitions} mixed
     * native + Parquet and pure-Parquet partitions for BOTH {@code STRING} and non-{@code STRING}
     * queries (no cross-wave Parquet partition pinning).
     */
    @Test(timeout = 60_000)
    public void testIoRowFetchPeakOpenPartitionsBoundedWithAndWithoutStrings() throws Exception {
        assertMemoryLeak(() -> {
            final int maxOpenPartitions = 2;
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LOCATOR_OPEN_PARTITIONS, maxOpenPartitions);

            final PartitionOpenTrackingFilesFacade trackingFf = new PartitionOpenTrackingFilesFacade();
            final CairoConfiguration trackingCfg = new CairoConfigurationWrapper(configuration) {
                @Override
                public long getBatchReadWindowByteLimit() {
                    return 8_192L;
                }

                @Override
                public FilesFacade getFilesFacade() {
                    return trackingFf;
                }
            };
            final TestWorkerPool pool = new TestWorkerPool("row-fetch-peak", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            engine.closeNameRegistry();
            try {
                TestUtils.execute(pool, (eng, compiler, ctx) -> {
                    eng.execute("""
                            CREATE TABLE fetch_peak (
                                k LONG,
                                ord LONG,
                                s STRING,
                                v VARCHAR,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                            """, ctx);

                    // 8 daily partitions x 40 rows = 320 rows, plus a trailing active Day 9 partition
                    // so all 4 Parquet partitions (days 4..7) are inactive and convert cleanly.
                    final String pad = "p".repeat(300);
                    for (int day = 0; day < 8; day++) {
                        final long baseTs = DAY1_TS + day * 86_400_000_000L;
                        eng.execute(
                                "INSERT INTO fetch_peak SELECT "
                                        + "((" + day + " * 40) + x)::LONG, "
                                        + "((x * 13 + " + day + ") % 1_000)::LONG, "
                                        + "('str_" + day + "_' || x || '_" + pad + "'), "
                                        + "('vc_" + day + "_' || x || '_" + pad + "')::VARCHAR, "
                                        + "(" + baseTs + "L + x * 1_000L)::TIMESTAMP "
                                        + "FROM long_sequence(40)",
                                ctx
                        );
                    }
                    eng.execute(
                            "INSERT INTO fetch_peak VALUES (99_999, 10_000, 'trail', 'trail', '2024-01-09T00:00:01')",
                            ctx
                    );
                    eng.execute(
                            "ALTER TABLE fetch_peak CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-05' AND ts < '2024-01-09'",
                            ctx
                    );

                    // Verify days 0..3 are native and days 4..7 are Parquet (4 Parquet > maxOpenPartitions = 2).
                    try (TableReader r = eng.getReader("fetch_peak")) {
                        Assert.assertEquals(9, r.getPartitionCount());
                        for (int p = 0; p < 4; p++) {
                            Assert.assertFalse("partition " + p + " must be native", r.getTxFile().isPartitionParquet(p));
                        }
                        for (int p = 4; p < 8; p++) {
                            Assert.assertTrue("partition " + p + " must be Parquet", r.getTxFile().isPartitionParquet(p));
                        }
                    }
                    eng.releaseAllReaders();
                    eng.releaseAllWriters();

                    // Compute exact Top-120 (days 0..7) and Top-80 (Parquet days 4..7) in plain Java.
                    final int total = 8 * 40;
                    final long[] keys = new long[total];
                    final long[] ords = new long[total];
                    final int[] days = new int[total];
                    final int[] xs = new int[total];
                    final LongList allOrder = new LongList(total);
                    final LongList pqOrder = new LongList(4 * 40);
                    int idx = 0;
                    for (int day = 0; day < 8; day++) {
                        for (int x = 1; x <= 40; x++) {
                            final long key = day * 40L + x;
                            final long ord = (x * 13L + day) % 1_000L;
                            keys[idx] = key;
                            ords[idx] = ord;
                            days[idx] = day;
                            xs[idx] = x;
                            final long packed = (ord << 32) | (key << 16) | idx;
                            allOrder.add(packed);
                            if (day >= 4) {
                                pqOrder.add(packed);
                            }
                            idx++;
                        }
                    }
                    allOrder.sort();
                    pqOrder.sort();

                    final StringSink expectedMixedWithStr = new StringSink();
                    expectedMixedWithStr.put("k\tord\ts\tv\n");
                    final StringSink expectedMixedNoStr = new StringSink();
                    expectedMixedNoStr.put("k\tord\tv\n");
                    for (int i = 0; i < 120; i++) {
                        final int row = (int) (allOrder.getQuick(i) & 0xFFFFL);
                        final String sVal = "str_" + days[row] + "_" + xs[row] + "_" + pad;
                        final String vVal = "vc_" + days[row] + "_" + xs[row] + "_" + pad;
                        expectedMixedWithStr.put(keys[row]).put('\t').put(ords[row]).put('\t').put(sVal).put('\t').put(vVal).put('\n');
                        expectedMixedNoStr.put(keys[row]).put('\t').put(ords[row]).put('\t').put(vVal).put('\n');
                    }

                    final StringSink expectedPqWithStr = new StringSink();
                    expectedPqWithStr.put("k\tord\ts\tv\n");
                    final StringSink expectedPqNoStr = new StringSink();
                    expectedPqNoStr.put("k\tord\tv\n");
                    for (int i = 0; i < 80; i++) {
                        final int row = (int) (pqOrder.getQuick(i) & 0xFFFFL);
                        final String sVal = "str_" + days[row] + "_" + xs[row] + "_" + pad;
                        final String vVal = "vc_" + days[row] + "_" + xs[row] + "_" + pad;
                        expectedPqWithStr.put(keys[row]).put('\t').put(ords[row]).put('\t').put(sVal).put('\t').put(vVal).put('\n');
                        expectedPqNoStr.put(keys[row]).put('\t').put(ords[row]).put('\t').put(vVal).put('\n');
                    }

                    final QueryEngine prevEngine = ctx.getQueryEngine();
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    try {
                        // 1. Mixed native + Parquet (8 partitions > maxOpenPartitions = 2) WITH STRING
                        assertBoundedPartitionQuery(
                                compiler, ctx, trackingFf,
                                "SELECT k, ord, s, v FROM fetch_peak WHERE ts < '2024-01-09' ORDER BY ord, k LIMIT 120",
                                expectedMixedWithStr, 8, maxOpenPartitions, true
                        );
                        // 2. Mixed native + Parquet (8 partitions > maxOpenPartitions = 2) WITHOUT STRING
                        assertBoundedPartitionQuery(
                                compiler, ctx, trackingFf,
                                "SELECT k, ord, v FROM fetch_peak WHERE ts < '2024-01-09' ORDER BY ord, k LIMIT 120",
                                expectedMixedNoStr, 8, maxOpenPartitions, true
                        );
                        // 3. Pure Parquet (4 Parquet partitions > maxOpenPartitions = 2) WITH STRING
                        assertBoundedPartitionQuery(
                                compiler, ctx, trackingFf,
                                "SELECT k, ord, s, v FROM fetch_peak WHERE ts >= '2024-01-05' AND ts < '2024-01-09' ORDER BY ord, k LIMIT 80",
                                expectedPqWithStr, 4, maxOpenPartitions, false
                        );
                        // 4. Pure Parquet (4 Parquet partitions > maxOpenPartitions = 2) WITHOUT STRING
                        assertBoundedPartitionQuery(
                                compiler, ctx, trackingFf,
                                "SELECT k, ord, v FROM fetch_peak WHERE ts >= '2024-01-05' AND ts < '2024-01-09' ORDER BY ord, k LIMIT 80",
                                expectedPqNoStr, 4, maxOpenPartitions, false
                        );
                    } finally {
                        ctx.setQueryEngine(prevEngine);
                    }
                }, trackingCfg, LOG);
            } finally {
                engine.reloadTableNames();
            }
        });
    }

    /**
     * Verifies {@link io.questdb.griffin.batch.scan.IoRowGroups} guards row-group interval pruning and
     * prefetch selection with {@code hasInlinedMinStat} and {@code hasInlinedMaxStat} so Parquet
     * partitions written without statistics do not get pruned away as out-of-interval.
     */
    @Test
    public void testIoRowGroupsMissingInlinedTimestampStats() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_STATISTICS_ENABLED, "false");
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 2_000);

            execute("""
                    CREATE TABLE pq_no_stats (
                        k LONG,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    INSERT INTO pq_no_stats
                    SELECT x, '2024-01-01T00:00:00'::TIMESTAMP + x * 1_000_000L
                    FROM long_sequence(10_000)
                    """);
            execute("""
                    INSERT INTO pq_no_stats
                    SELECT 10_000 + x, '2024-01-02T00:00:00'::TIMESTAMP + x * 1_000_000L
                    FROM long_sequence(10_000)
                    """);
            // Add a trailing Day 3 active partition so both Day 1 and Day 2 convert to Parquet.
            execute("INSERT INTO pq_no_stats VALUES (99_999, '2024-01-03T00:00:00')");
            execute("ALTER TABLE pq_no_stats CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");

            // QuestDB's Parquet writer always forces write_statistics=true on the designated timestamp column.
            // Strip the designated timestamp's inlined min/max stat flags and zero its raw min/max bytes (with
            // recomputed CRC32) in both Parquet partitions' _pm files to exercise missing inlined stats.
            final TableToken token = engine.verifyTableName("pq_no_stats");
            final long[] partNameTxns = new long[2];
            final long[] partTimestamps = {DAY1_TS, DAY1_TS + 86_400_000_000L};
            final int tsColIdx;
            try (TableReader reader = getReader("pq_no_stats")) {
                Assert.assertEquals(3, reader.getPartitionCount());
                int foundTsCol = -1;
                for (int p = 0; p < 2; p++) {
                    Assert.assertEquals(10_000L, reader.openPartition(p));
                    Assert.assertTrue(reader.getTxFile().isPartitionParquet(p));
                    partNameTxns[p] = reader.getTxFile().getPartitionNameTxn(p);
                    final ParquetMetaFileReader meta = new ParquetMetaFileReader();
                    meta.of(reader.getParquetMetadataAddr(p), reader.getParquetMetadataSize(p));
                    Assert.assertTrue(meta.resolveFooter(reader.getTxFile().getPartitionParquetFileSize(p)));
                    foundTsCol = meta.getDesignatedTimestampColumnIndex();
                    Assert.assertTrue(foundTsCol >= 0);
                }
                tsColIdx = foundTsCol;
            }
            engine.releaseAllReaders();
            for (int p = 0; p < 2; p++) {
                try (Path pmPath = new Path().of(configuration.getDbRoot()).concat(token)) {
                    TableUtils.setPathForNativePartition(pmPath, ColumnType.TIMESTAMP, PartitionBy.DAY, partTimestamps[p], partNameTxns[p]);
                    pmPath.concat(TableUtils.PARQUET_METADATA_FILE_NAME);
                    stripTimestampInlinedStats(java.nio.file.Path.of(pmPath.toString()), tsColIdx);
                }
            }

            // Confirm the Parquet partitions truly lack inlined timestamp stats across every row group.
            try (TableReader reader = getReader("pq_no_stats")) {
                Assert.assertEquals(3, reader.getPartitionCount());
                for (int p = 0; p < 2; p++) {
                    Assert.assertEquals(10_000L, reader.openPartition(p));
                    Assert.assertTrue(reader.getTxFile().isPartitionParquet(p));
                    final long pmAddr = reader.getParquetMetadataAddr(p);
                    final long pmSize = reader.getParquetMetadataSize(p);
                    final long pqSize = reader.getTxFile().getPartitionParquetFileSize(p);
                    final ParquetMetaFileReader meta = new ParquetMetaFileReader();
                    meta.of(pmAddr, pmSize);
                    Assert.assertTrue(meta.resolveFooter(pqSize));
                    final int tsCol = meta.getDesignatedTimestampColumnIndex();
                    final int rgCount = meta.getRowGroupCount();
                    Assert.assertTrue(rgCount >= 5);
                    for (int rg = 0; rg < rgCount; rg++) {
                        Assert.assertFalse("partition " + p + " rg " + rg + " must lack inlined min stat",
                                tsCol >= 0 && meta.hasInlinedMinStat(rg, tsCol));
                        Assert.assertFalse("partition " + p + " rg " + rg + " must lack inlined max stat",
                                tsCol >= 0 && meta.hasInlinedMaxStat(rg, tsCol));
                    }
                }
            }

            // Interval across both days: [DAY1 + 2501s, DAY2 + 1500s]
            // -> Day 1 rows 2501..10000 (7500 rows) + Day 2 rows 1..1500 (1500 rows) = 9000 rows.
            long expectedSum = 0L;
            for (int x = 2_501; x <= 10_000; x++) {
                expectedSum += x;
            }
            for (int x = 1; x <= 1_500; x++) {
                expectedSum += 10_000L + x;
            }
            final String expected = "c\ts\n9000\t" + expectedSum + "\n";

            final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String mode : new String[]{"mmap", "io"}) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, "io".equals(mode) ? 2 : 0);
                    final String where = "WHERE ts >= '2024-01-01T00:41:41.000000Z' AND ts <= '2024-01-02T00:25:00.000000Z'";
                    assertQuery("SELECT count() c, sum(k) s FROM pq_no_stats " + where)
                            .noLeakCheck()
                            .returns(expected);
                    assertQuery("SELECT count() c, sum(k) s FROM (SELECT k, ts FROM pq_no_stats " + where + " ORDER BY ts DESC)")
                            .noLeakCheck()
                            .returns(expected);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prevEngine);
            }
        });
    }

    /**
     * Verifies {@link ParquetPartitionDecoder} synchronizes {@code handedLocalResources} and
     * {@code handedLocalTrackers} across concurrent {@link ParquetPartitionDecoder#takeDecodeResource()}
     * and {@link ParquetPartitionDecoder#releaseDecodeResource(long)} calls with zero exceptions
     * and zero tracked memory leaks.
     */
    @Test(timeout = 30_000)
    public void testParquetPartitionDecoderConcurrentTakeAndReleaseDecodeResource() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 40);
            execute("""
                    CREATE TABLE pd_concurrent_res AS (
                        SELECT
                            x::LONG k,
                            ('varchar_value_' || x)::VARCHAR v,
                            '2024-01-01T00:00:00'::TIMESTAMP + x * 1_000L ts
                        FROM long_sequence(120)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            // Add an active Day 2 partition so Day 1 is inactive and converts to Parquet.
            execute("INSERT INTO pd_concurrent_res VALUES (0, 'active', '2024-01-02T00:00:00')");
            execute("ALTER TABLE pd_concurrent_res CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

            final TableToken token = engine.verifyTableName("pd_concurrent_res");
            try (
                    TableReader r = engine.getReader(token);
                    ParquetPartitionDecoder localDec = new ParquetPartitionDecoder();
                    RowGroupBuffers localBufs = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
                    DirectIntList cols = new DirectIntList(6, MemoryTag.NATIVE_DEFAULT);
                    LimitedMemoryTracker tracker = new LimitedMemoryTracker(64L << 20)
            ) {
                Assert.assertEquals(120, r.openPartition(0));
                Assert.assertTrue("partition 0 must be Parquet", r.getTxFile().isPartitionParquet(0));
                final long baseNameTxn = r.getTxFile().getPartitionNameTxn(0);
                final long pqSize = r.getTxFile().getPartitionParquetFileSize(0);
                final long pmAddr = r.getParquetMetadataAddr(0);
                final long pmSize = r.getParquetMetadataSize(0);
                final String pqPathStr;
                try (Path p = new Path().of(configuration.getDbRoot()).concat(token)) {
                    TableUtils.setPathForNativePartition(p, ColumnType.TIMESTAMP, PartitionBy.DAY, DAY1_TS, baseNameTxn);
                    p.concat(TableUtils.PARQUET_PARTITION_NAME);
                    pqPathStr = p.toString();
                }

                cols.add(0);
                cols.add(ColumnType.LONG);
                cols.add(1);
                cols.add(ColumnType.VARCHAR);
                cols.add(2);
                cols.add(ColumnType.TIMESTAMP);

                localDec.ofLocalFile(pmAddr, pmSize, FilesFacadeImpl.INSTANCE, pqPathStr, pqSize, false, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                localBufs.setMemoryTracker(tracker);
                localBufs.reopen();

                final ConcurrentLinkedQueue<Long> toRelease = new ConcurrentLinkedQueue<>();
                final AtomicBoolean producerDone = new AtomicBoolean(false);
                final AtomicInteger releasedCount = new AtomicInteger();
                final AtomicReference<Throwable> workerError = new AtomicReference<>();
                final int releaserThreads = 4;
                final Thread[] workers = new Thread[releaserThreads];
                for (int t = 0; t < releaserThreads; t++) {
                    workers[t] = new Thread(() -> {
                        try {
                            while (true) {
                                final Long handle = toRelease.poll();
                                if (handle != null) {
                                    localDec.releaseDecodeResource(handle);
                                    releasedCount.incrementAndGet();
                                } else if (producerDone.get()) {
                                    break;
                                } else {
                                    Thread.onSpinWait();
                                }
                            }
                        } catch (Throwable th) {
                            workerError.compareAndSet(null, th);
                        }
                    }, "pd-releaser-" + t);
                    workers[t].start();
                }

                final int iterations = 240;
                int takenCount = 0;
                try {
                    for (int i = 0; i < iterations; i++) {
                        final int rg = i % 3;
                        final int rows = localDec.decodeRowGroup(localBufs, cols, rg, 0, 40);
                        Assert.assertEquals(40, rows);
                        final long res = localDec.takeDecodeResource();
                        if (res != 0L) {
                            takenCount++;
                            toRelease.add(res);
                        }
                    }
                } finally {
                    producerDone.set(true);
                    for (Thread worker : workers) {
                        worker.join(10_000L);
                    }
                }
                if (workerError.get() != null) {
                    throw new AssertionError(workerError.get());
                }
                Assert.assertTrue("expected non-zero local decode resources handed out", takenCount > 0);
                Assert.assertEquals(takenCount, releasedCount.get());

                localBufs.close();
                localBufs.setMemoryTracker(null);
                Assert.assertEquals("zero tracked memory must remain after concurrent releaseDecodeResource", 0L, tracker.getUsed());
            }
        });
    }

    /**
     * Verifies {@link PostingIndexBwdReader} multi-word Elias-Fano batching matches
     * {@link PostingIndexFwdReader} across multi-checkpoint dense lists, sparse empty-word gaps,
     * small scalar lists, and clipped {@code [minValue, maxValue]} bounds, and rejects corrupt
     * {@code efL > 63} consistently with {@link PostingIndexFwdReader}.
     */
    @Test
    public void testPostingIndexBwdReaderMultiWordEfBatchingAndInvalidBitsLRejection() throws Exception {
        assertMemoryLeak(() -> {
            try (Path path = new Path().of(configuration.getDbRoot())) {
                final int pathLen = path.size();
                final String name = "ef_bwd_multiword_audit";

                final long[] key0Expected = new long[2_500];
                final long[] key1Expected = new long[1_200];
                final long[] key2Expected = new long[12];

                try (PostingIndexWriter writer = new PostingIndexWriter(configuration, PostingIndexUtils.ENCODING_EF)) {
                    writer.of(path.trimTo(pathLen), name, COLUMN_NAME_TXN_NONE, true);
                    writer.setNextTxnAtSeal(0);

                    long v0 = 0L;
                    for (int i = 0; i < key0Expected.length; i++) {
                        v0 += 1L + (i % 13);
                        key0Expected[i] = v0;
                        writer.add(0, v0);
                    }
                    long v1 = 10L;
                    for (int i = 0; i < key1Expected.length; i++) {
                        v1 += (i % 100 == 50) ? 500_000L : (3L + (i & 7));
                        key1Expected[i] = v1;
                        writer.add(1, v1);
                    }
                    long v2 = 5L;
                    for (int i = 0; i < key2Expected.length; i++) {
                        v2 += 7L + i;
                        key2Expected[i] = v2;
                        writer.add(2, v2);
                    }
                    writer.setMaxValue(Math.max(v0, Math.max(v1, v2)));
                    writer.commit();
                }

                try (
                        PostingIndexFwdReader fwd = new PostingIndexFwdReader(
                                configuration, path.trimTo(pathLen), name, COLUMN_NAME_TXN_NONE, 0, 0);
                        PostingIndexBwdReader bwd = new PostingIndexBwdReader(
                                configuration, path.trimTo(pathLen), name, COLUMN_NAME_TXN_NONE, 0, 0, null, null, 0)
                ) {
                    final long[][] allExpected = {key0Expected, key1Expected, key2Expected};
                    for (int k = 0; k < allExpected.length; k++) {
                        final long[] exp = allExpected[k];
                        assertFwdBwdExactMatch(fwd, bwd, k, 0L, Long.MAX_VALUE, exp);
                        // Clipped interior range crossing multiple checkpoints and word boundaries
                        final long midLo = exp[exp.length / 4];
                        final long midHi = exp[(3 * exp.length) / 4];
                        assertFwdBwdExactMatch(fwd, bwd, k, midLo, midHi, exp);
                        // Exact single-element match at head and tail
                        assertFwdBwdExactMatch(fwd, bwd, k, exp[0], exp[0], exp);
                        assertFwdBwdExactMatch(fwd, bwd, k, exp[exp.length - 1], exp[exp.length - 1], exp);
                        // Empty range above max and below min
                        assertFwdBwdExactMatch(fwd, bwd, k, exp[exp.length - 1] + 1L, Long.MAX_VALUE, exp);
                        assertFwdBwdExactMatch(fwd, bwd, k, 0L, exp[0] - 1L, exp);
                    }
                }

                // Corrupt efL byte to 64 in a dedicated EF index and verify PostingIndexBwdReader rejects bitsL > 63.
                final String corruptName = "ef_bwd_corrupt_bitsl64";
                final int corruptCount = 200;
                try (PostingIndexWriter writer = new PostingIndexWriter(configuration, PostingIndexUtils.ENCODING_EF)) {
                    writer.of(path.trimTo(pathLen), corruptName, COLUMN_NAME_TXN_NONE, true);
                    writer.setNextTxnAtSeal(0);
                    long v = 0L;
                    for (int i = 0; i < corruptCount; i++) {
                        v += 17L + (i & 7);
                        writer.add(0, v);
                    }
                    writer.setMaxValue(v);
                    writer.commit();
                }

                path.trimTo(pathLen);
                final long fileSize = configuration.getFilesFacade().length(
                        PostingIndexUtils.valueFileName(path, corruptName, COLUMN_NAME_TXN_NONE, 0));
                path.trimTo(pathLen);
                boolean patched = false;
                try (MemoryCMARWImpl valueMem = new MemoryCMARWImpl(
                        configuration.getFilesFacade(),
                        PostingIndexUtils.valueFileName(path, corruptName, COLUMN_NAME_TXN_NONE, 0),
                        configuration.getFilesFacade().getPageSize(),
                        fileSize,
                        MemoryTag.MMAP_DEFAULT,
                        0)) {
                    for (long off = 0; off + 17L <= fileSize; off++) {
                        if (valueMem.getInt(off) == PostingIndexUtils.EF_FORMAT_SENTINEL
                                && valueMem.getInt(off + 4L) == corruptCount) {
                            valueMem.putByte(off + 8L, (byte) 64);
                            patched = true;
                            break;
                        }
                    }
                }
                Assert.assertTrue("failed to locate EF_FORMAT_SENTINEL header in value file", patched);

                try (PostingIndexBwdReader bwd = new PostingIndexBwdReader(
                        configuration, path.trimTo(pathLen), corruptName, COLUMN_NAME_TXN_NONE, 0, 0, null, null, 0)) {
                    final CairoException err = Assert.assertThrows(
                            CairoException.class,
                            () -> {
                                try (RowCursor cursor = bwd.getCursor(0, 0L, Long.MAX_VALUE)) {
                                    while (cursor.hasNext()) {
                                        cursor.next();
                                    }
                                }
                            }
                    );
                    TestUtils.assertContains(err.getFlyweightMessage(), "invalid EF bitsL [bitsL=64]");
                }
            }
        });
    }

    /**
     * Verifies {@link AbstractPostingIndexReader.SparseGenSidecarPrefixSum} bounds validation,
     * unfrozen adoption of {@code frozenFullPrefixes}, zero-RMW gating of {@code computeOrdinalCalls},
     * unconditional {@link AbstractPostingIndexReader#prepareForFreeze(int, int[])} priming on
     * sparse covering generations (including {@code key == -1}), and {@link PostingIndexFwdReader}
     * non-covering cursor execution while frozen.
     */
    @Test(timeout = 30_000)
    public void testSparseGenSidecarPrefixSumPrepareForFreezeValidationAndFrozenReaders() throws Exception {
        // Part A: Direct unit invariants on SparseGenSidecarPrefixSum.
        assertMemoryLeak(() -> {
            final int activeKeyCount = 256;
            final int genCount = 2;
            final long version = 11L;
            final long countsBase = Unsafe.malloc((long) activeKeyCount * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
            try {
                final int[] expected = new int[activeKeyCount];
                int acc = 0;
                for (int i = 0; i < activeKeyCount; i++) {
                    final int c = 1 + (i % 5);
                    Unsafe.putInt(countsBase + (long) i * Integer.BYTES, c);
                    expected[i] = acc;
                    acc += c;
                }

                final AbstractPostingIndexReader.SparseGenSidecarPrefixSum memo =
                        new AbstractPostingIndexReader.SparseGenSidecarPrefixSum();
                // Invalid slot / gen / activeKeyCount must throw CairoException instead of AIOOBE / OOM.
                Assert.assertThrows(CairoException.class, () -> memo.baseOrdinal(version, genCount, 0, -1, countsBase, activeKeyCount, false));
                Assert.assertThrows(CairoException.class, () -> memo.baseOrdinal(version, genCount, 0, activeKeyCount, countsBase, activeKeyCount, false));
                Assert.assertThrows(CairoException.class, () -> memo.baseOrdinal(version, genCount, -1, 1, countsBase, activeKeyCount, false));
                Assert.assertThrows(CairoException.class, () -> memo.baseOrdinal(version, genCount, 0, 1, countsBase, 0, false));
                Assert.assertThrows(CairoException.class, () -> memo.baseOrdinal(version, genCount, 0, 1, countsBase, 1 << 29, false));

                // When tracking is disabled (production default), unfrozen misses do not execute atomic RMWs.
                AbstractPostingIndexReader.SparseGenSidecarPrefixSum.setTrackComputeOrdinalCallsForTesting(false);
                memo.prepareForFreeze(version, genCount, null);
                Assert.assertEquals(expected[3], memo.baseOrdinal(version, genCount, 0, 3, countsBase, activeKeyCount, false));
                // Calling getComputeOrdinalCalls() observes 0 for the untracked call and enables tracking for subsequent calls.
                Assert.assertEquals(0L, memo.getComputeOrdinalCalls());
                Assert.assertEquals(expected[4], memo.baseOrdinal(version, genCount, 0, 4, countsBase, activeKeyCount, false));
                Assert.assertEquals(1L, memo.getComputeOrdinalCalls());

                // Promote gen 0 while frozen, then perform an UNFROZEN lookup on an unprimed slot:
                // unfrozen path must adopt frozenFullPrefixes without calling computeOrdinal again!
                Assert.assertEquals(expected[200], memo.baseOrdinal(version, genCount, 0, 200, countsBase, activeKeyCount, true));
                Assert.assertTrue(memo.isFullPrefix(0));
                final long callsAfterFrozenPromote = memo.getComputeOrdinalCalls();
                Assert.assertEquals(expected[201], memo.baseOrdinal(version, genCount, 0, 201, countsBase, activeKeyCount, false));
                Assert.assertEquals("unfrozen lookup must adopt frozenFullPrefixes instead of rescanning",
                        callsAfterFrozenPromote, memo.getComputeOrdinalCalls());
            } finally {
                AbstractPostingIndexReader.SparseGenSidecarPrefixSum.setTrackComputeOrdinalCallsForTesting(false);
                Unsafe.free(countsBase, (long) activeKeyCount * Integer.BYTES, MemoryTag.NATIVE_DEFAULT);
            }
        });

        // Part B: Real covering posting index with sparse generations: prepareForFreeze(-1, cols) + concurrent frozen reads.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE cov_freeze_sparse (
                        sym SYMBOL CAPACITY 256 INDEX TYPE POSTING INCLUDE (px),
                        px LONG,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            // Create multiple sparse generations inside partition 0 via separate INSERT commits touching subsets of symbols.
            execute("""
                    INSERT INTO cov_freeze_sparse
                    SELECT ('S' || (x % 64))::SYMBOL, x * 10L, '2024-01-01T00:00:00'::TIMESTAMP + x * 1_000L
                    FROM long_sequence(256)
                    """);
            execute("""
                    INSERT INTO cov_freeze_sparse
                    SELECT ('S' || (x % 8))::SYMBOL, 100_000L + x, '2024-01-01T01:00:00'::TIMESTAMP + x * 1_000L
                    FROM long_sequence(32)
                    """);
            execute("""
                    INSERT INTO cov_freeze_sparse
                    SELECT ('S' || (40 + (x % 8)))::SYMBOL, 200_000L + x, '2024-01-01T02:00:00'::TIMESTAMP + x * 1_000L
                    FROM long_sequence(32)
                    """);

            final int[] includePx = {0};
            try (TableReader reader = getReader("cov_freeze_sparse")) {
                Assert.assertEquals(320, reader.openPartition(0));
                final IndexReader rawReader = reader.getIndexReader(0, 0, IndexReader.DIR_FORWARD);
                Assert.assertTrue(rawReader instanceof PostingIndexFwdReader);
                final PostingIndexFwdReader fwd = (PostingIndexFwdReader) rawReader;

                // Prime reader with key == -1 (simulating PageFrameAddressCache.freezeCoveredReaders when rawKey == VALUE_NOT_FOUND).
                fwd.prepareForFreeze(-1, includePx);
                fwd.setFrozen(true);
                try {
                    final int threadCount = 4;
                    final CyclicBarrier barrier = new CyclicBarrier(threadCount);
                    final AtomicReference<Throwable> error = new AtomicReference<>();
                    final Thread[] threads = new Thread[threadCount];
                    for (int t = 0; t < threadCount; t++) {
                        final int tid = t;
                        threads[t] = new Thread(() -> {
                            try {
                                barrier.await();
                                CoveringRowCursor covCursor = null;
                                CoveringRowCursor bareCursor = null;
                                try {
                                    for (int symIdx = tid; symIdx < 64; symIdx += threadCount) {
                                        final int indexKey = TableUtils.toIndexKey(symIdx);
                                        covCursor = fwd.getDetachedCursor(indexKey, 0L, Long.MAX_VALUE, includePx, covCursor);
                                        final LongList covRowIds = new LongList();
                                        long covPxSum = 0L;
                                        while (covCursor.hasNext()) {
                                            covRowIds.add(covCursor.next());
                                            covPxSum += covCursor.getCoveredLong(0);
                                        }
                                        // Non-covering cursor on the same frozen reader (isSkippingSidecarCache == true)
                                        bareCursor = fwd.getDetachedCursor(indexKey, 0L, Long.MAX_VALUE, null, bareCursor);
                                        final LongList bareRowIds = new LongList();
                                        while (bareCursor.hasNext()) {
                                            bareRowIds.add(bareCursor.next());
                                        }
                                        if (covRowIds.size() != bareRowIds.size() || covRowIds.size() == 0) {
                                            throw new AssertionError("row count mismatch for symIdx=" + symIdx
                                                    + ": cov=" + covRowIds.size() + " bare=" + bareRowIds.size());
                                        }
                                        for (int i = 0, n = covRowIds.size(); i < n; i++) {
                                            if (covRowIds.getQuick(i) != bareRowIds.getQuick(i)) {
                                                throw new AssertionError("rowId mismatch for symIdx=" + symIdx + " at " + i);
                                            }
                                        }
                                        if (covPxSum <= 0L) {
                                            throw new AssertionError("unexpected non-positive covered px sum for symIdx=" + symIdx);
                                        }
                                    }
                                } finally {
                                    if (covCursor != null) {
                                        covCursor.close();
                                    }
                                    if (bareCursor != null) {
                                        bareCursor.close();
                                    }
                                }
                            } catch (Throwable th) {
                                error.compareAndSet(null, th);
                            }
                        }, "cov-frozen-reader-" + t);
                        threads[t].start();
                    }
                    for (Thread thread : threads) {
                        thread.join(10_000L);
                    }
                    if (error.get() != null) {
                        throw new AssertionError(error.get());
                    }
                } finally {
                    fwd.setFrozen(false);
                }
            }
        });
    }

    private static void assertBoundedPartitionQuery(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            PartitionOpenTrackingFilesFacade trackingFf,
            String sql,
            CharSequence expected,
            int expectedUniquePartitions,
            int maxOpenPartitions,
            boolean expectNativeLateOpens
    ) throws Exception {
        trackingFf.beginTracking(expectedUniquePartitions);
        try (
                RecordCursorFactory f = compiler.compile(sql, ctx).getRecordCursorFactory();
                RecordCursor c = f.getCursor(ctx)
        ) {
            TestUtils.assertCursor(expected, c, f.getMetadata(), true, new StringSink());
        } finally {
            trackingFf.endTracking();
        }
        Assert.assertEquals("unexpected unique scan partitions opened for: " + sql,
                expectedUniquePartitions, trackingFf.getUniquePartitionsOpened());
        Assert.assertEquals("unexpected unique IoRowFetch partitions opened for: " + sql,
                expectedUniquePartitions, trackingFf.getFetchUniquePartitionsOpened());
        Assert.assertTrue("IoRowFetch peak open partitions exceeded cap [" + trackingFf.getPeakFetchOpenPartitions()
                        + " > " + maxOpenPartitions + "] for: " + sql,
                trackingFf.getPeakFetchOpenPartitions() <= maxOpenPartitions);
        Assert.assertTrue("IoRowFetch peak Parquet open partitions exceeded cap [" + trackingFf.getPeakFetchParquetOpenPartitions()
                        + " > " + maxOpenPartitions + "] for: " + sql,
                trackingFf.getPeakFetchParquetOpenPartitions() <= maxOpenPartitions);
        Assert.assertTrue("expected both scan and late IoRowFetch partition opens for: " + sql,
                trackingFf.getTotalPartitionOpens() >= 2 * expectedUniquePartitions);
        if (expectNativeLateOpens) {
            Assert.assertTrue("expected native late column file opens for: " + sql,
                    trackingFf.getLateNativeFileOpens() > 0);
        }
        Assert.assertEquals("open partition FDs leaked after cursor close for: " + sql,
                0, trackingFf.getCurrentOpenPartitions());
        Assert.assertEquals("open Parquet partition FDs leaked after cursor close for: " + sql,
                0, trackingFf.getCurrentParquetOpenPartitions());
    }

    private static void assertFwdBwdExactMatch(
            PostingIndexFwdReader fwd,
            PostingIndexBwdReader bwd,
            int key,
            long minValue,
            long maxValue,
            long[] allSortedExpected
    ) {
        final LongList expected = new LongList();
        for (long v : allSortedExpected) {
            if (v >= minValue && v <= maxValue) {
                expected.add(v);
            }
        }
        final LongList fwdActual = new LongList();
        try (RowCursor c = fwd.getCursor(key, minValue, maxValue)) {
            while (c.hasNext()) {
                fwdActual.add(c.next());
            }
        }
        final LongList bwdActual = new LongList();
        try (RowCursor c = bwd.getCursor(key, minValue, maxValue)) {
            while (c.hasNext()) {
                bwdActual.add(c.next());
            }
            // Repeated hasNext() after exhaustion (including early exit on value < minValue) must stay false.
            Assert.assertFalse("exhausted bwd cursor must remain exhausted on repeated hasNext()", c.hasNext());
        }
        Assert.assertEquals("fwd count mismatch [key=" + key + "]", expected.size(), fwdActual.size());
        Assert.assertEquals("bwd count mismatch [key=" + key + "]", expected.size(), bwdActual.size());
        for (int i = 0, n = expected.size(); i < n; i++) {
            // RowCursor.next() returns rowId - minValue for both forward and backward posting index readers.
            Assert.assertEquals("fwd value mismatch [key=" + key + ", i=" + i + "]",
                    expected.getQuick(i) - minValue, fwdActual.getQuick(i));
            Assert.assertEquals("bwd value mismatch [key=" + key + ", i=" + i + "]",
                    expected.getQuick(n - 1 - i) - minValue, bwdActual.getQuick(i));
        }
    }

    private static void stripTimestampInlinedStats(java.nio.file.Path pmFile, int tsColIdx) throws Exception {
        final byte[] bytes = java.nio.file.Files.readAllBytes(pmFile);
        final int size = bytes.length;
        final ByteBuffer bb = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        final int footerLen = bb.getInt(size - Integer.BYTES);
        final int footerOff = size - Integer.BYTES - footerLen;
        final int rgCount = bb.getInt(footerOff + 12);
        for (int rg = 0; rg < rgCount; rg++) {
            final int rgOff = (int) (Integer.toUnsignedLong(bb.getInt(footerOff + 40 + rg * Integer.BYTES)) << 3);
            final int chunkOff = rgOff + Long.BYTES + tsColIdx * 64;
            // Clear stat_flags (min/max present & inlined) and zero raw min_stat/max_stat slots.
            bytes[chunkOff + 2] = 0;
            bb.putLong(chunkOff + 48, 0L);
            bb.putLong(chunkOff + 56, 0L);
        }
        final CRC32 crc = new CRC32();
        crc.update(bytes, Long.BYTES, size - Long.BYTES - 2 * Integer.BYTES);
        bb.putInt(size - 2 * Integer.BYTES, (int) crc.getValue());
        java.nio.file.Files.write(pmFile, bytes);
    }

    private static void markDeltaPartition(CairoEngine eng, String tableName, int partitionIndex, long partitionTs) {
        eng.releaseAllReaders();
        eng.releaseAllWriters();
        try (TableWriter writer = TestUtils.newOffPoolWriter(eng.getConfiguration(), eng.verifyTableName(tableName), eng)) {
            writer.getTxWriter().setPartitionDeltaActiveByTimestamp(partitionTs);
            writer.getTxWriter().setPartitionHasDelta(partitionIndex, true);
            writer.bumpPartitionTableVersion();
        }
    }

    private void exportTableToParquet(
            String tableName,
            String fileName,
            long rowGroupSize,
            long dataPageSize,
            int compression,
            boolean statisticsEnabled
    ) {
        final int level = compression == ParquetCompression.COMPRESSION_ZSTD ? 1 : 0;
        try (
                Path outPath = new Path().of(root).concat(fileName);
                TableReader reader = getReader(tableName);
                PartitionDescriptor descriptor = new PartitionDescriptor()
        ) {
            PartitionEncoder.populateFromTableReader(reader, descriptor, 0);
            PartitionEncoder.encodeWithOptions(
                    descriptor,
                    outPath,
                    ParquetCompression.packCompressionCodecLevel(compression, level),
                    statisticsEnabled,
                    false,
                    rowGroupSize,
                    dataPageSize,
                    ParquetVersion.PARQUET_VERSION_V1,
                    0.0
            );
        }
    }

    private static class DelegatingPartitionFrameStateFactory implements PartitionFrameStateFactory {
        private final PartitionFrameStateFactory delegate;

        private DelegatingPartitionFrameStateFactory(PartitionFrameStateFactory delegate) {
            this.delegate = delegate;
        }

        @Override
        public void bind(long state) {
            delegate.bind(state);
        }

        @Override
        public void close() {
            delegate.close();
        }

        @Override
        public void destroy(long state) {
            delegate.destroy(state);
        }

        @Override
        public @Nullable IndexReader getIndexReader(TableReader reader, long state, int partitionIndex, int columnIndex, int direction) {
            return delegate.getIndexReader(reader, state, partitionIndex, columnIndex, direction);
        }

        @Override
        public long getLogicalRowCount(long state) {
            return delegate.getLogicalRowCount(state);
        }

        @Override
        public long getResolvedRowCount(TableReader reader, long state, int partitionIndex) {
            return delegate.getResolvedRowCount(reader, state, partitionIndex);
        }

        @Override
        public long getResolvedRowCount(TableReader reader, long state, int partitionIndex, SqlExecutionCircuitBreaker circuitBreaker) {
            return delegate.getResolvedRowCount(reader, state, partitionIndex, circuitBreaker);
        }

        @Override
        public long getResolvedWindowRowCount(long state, int window) {
            return delegate.getResolvedWindowRowCount(state, window);
        }

        @Override
        public boolean hasInexactRowCount(long state) {
            return delegate.hasInexactRowCount(state);
        }

        @Override
        public boolean isDirectIo(long state) {
            return delegate.isDirectIo(state);
        }

        @Override
        public boolean isExplicitIo(long state) {
            return delegate.isExplicitIo(state);
        }

        @Override
        public void mapParquet(long state) {
            delegate.mapParquet(state);
        }

        @Override
        public long open(TableReader reader, int partitionIndex, long readerSeqTxn) {
            return delegate.open(reader, partitionIndex, readerSeqTxn);
        }

        @Override
        public void readSource(long state, PartitionFrameSource target) {
            delegate.readSource(state, target);
        }

        @Override
        public void readStats(long state, PartitionDeltaStats target) {
            delegate.readStats(state, target);
        }

        @Override
        public void releaseQueryMemory() {
            delegate.releaseQueryMemory();
        }

        @Override
        public boolean supportsExplicitIo() {
            return delegate.supportsExplicitIo();
        }
    }

    private static final class PartitionOpenTrackingFilesFacade extends TestFilesFacadeImpl {
        private final CharSequenceHashSet fetchUniquePartitions = new CharSequenceHashSet();
        private final LongObjHashMap<String> fdToPartition = new LongObjHashMap<>();
        private final Object lock = new Object();
        private final CharSequenceIntHashMap openFdsByPartition = new CharSequenceIntHashMap();
        private final LongHashSet parquetFds = new LongHashSet();
        private final CharSequenceHashSet uniquePartitions = new CharSequenceHashSet();
        private int currentOpenPartitions;
        private int currentParquetOpenPartitions;
        private int expectedScanPartitions;
        private boolean isInFetchPhase;
        private boolean isTracking;
        private int lateNativeFileOpens;
        private int peakFetchOpenPartitions;
        private int peakFetchParquetOpenPartitions;
        private int totalPartitionOpens;

        @Override
        public boolean close(long fd) {
            recordClose(fd);
            return super.close(fd);
        }

        @Override
        public boolean isCachingSafe() {
            return false;
        }

        @Override
        public long openRODirect(LPSZ name) {
            final long fd = super.openRODirect(name);
            if (fd >= 0) {
                recordOpen(fd, name);
            }
            return fd;
        }

        @Override
        public long openRONoCache(LPSZ path) {
            final long fd = super.openRONoCache(path);
            if (fd >= 0) {
                recordOpen(fd, path);
            }
            return fd;
        }

        void beginTracking(int expectedScanPartitions) {
            synchronized (lock) {
                fdToPartition.clear();
                fetchUniquePartitions.clear();
                openFdsByPartition.clear();
                parquetFds.clear();
                uniquePartitions.clear();
                currentOpenPartitions = 0;
                currentParquetOpenPartitions = 0;
                this.expectedScanPartitions = expectedScanPartitions;
                isInFetchPhase = false;
                lateNativeFileOpens = 0;
                peakFetchOpenPartitions = 0;
                peakFetchParquetOpenPartitions = 0;
                totalPartitionOpens = 0;
                isTracking = true;
            }
        }

        void endTracking() {
            synchronized (lock) {
                isTracking = false;
            }
        }

        int getCurrentOpenPartitions() {
            synchronized (lock) {
                return currentOpenPartitions;
            }
        }

        int getCurrentParquetOpenPartitions() {
            synchronized (lock) {
                return currentParquetOpenPartitions;
            }
        }

        int getLateNativeFileOpens() {
            synchronized (lock) {
                return lateNativeFileOpens;
            }
        }

        int getFetchUniquePartitionsOpened() {
            synchronized (lock) {
                return fetchUniquePartitions.size();
            }
        }

        int getPeakFetchOpenPartitions() {
            synchronized (lock) {
                return peakFetchOpenPartitions;
            }
        }

        int getPeakFetchParquetOpenPartitions() {
            synchronized (lock) {
                return peakFetchParquetOpenPartitions;
            }
        }

        int getTotalPartitionOpens() {
            synchronized (lock) {
                return totalPartitionOpens;
            }
        }

        int getUniquePartitionsOpened() {
            synchronized (lock) {
                return uniquePartitions.size();
            }
        }

        private void recordClose(long fd) {
            synchronized (lock) {
                final int fdIdx = fdToPartition.keyIndex(fd);
                if (fdIdx < 0) {
                    final String partDir = fdToPartition.valueAtQuick(fdIdx);
                    fdToPartition.removeAt(fdIdx);
                    final int countIdx = openFdsByPartition.keyIndex(partDir);
                    if (countIdx < 0) {
                        final int remaining = openFdsByPartition.valueAt(countIdx) - 1;
                        openFdsByPartition.putAt(countIdx, partDir, remaining);
                        if (remaining == 0) {
                            currentOpenPartitions--;
                        }
                    }
                }
                if (parquetFds.remove(fd) >= 0) {
                    currentParquetOpenPartitions--;
                }
                if (isTracking && !isInFetchPhase
                        && currentOpenPartitions == 0
                        && uniquePartitions.size() >= expectedScanPartitions) {
                    isInFetchPhase = true;
                }
            }
        }

        private void recordOpen(long fd, LPSZ path) {
            synchronized (lock) {
                if (!isTracking || path == null || fdToPartition.keyIndex(fd) < 0) {
                    return;
                }
                final String pathStr = path.asAsciiCharSequence().toString();
                if (pathStr == null) {
                    return;
                }
                final int lastSep = Math.max(pathStr.lastIndexOf('/'), pathStr.lastIndexOf('\\'));
                if (lastSep <= 0) {
                    return;
                }
                final int prevSep = Math.max(pathStr.lastIndexOf('/', lastSep - 1), pathStr.lastIndexOf('\\', lastSep - 1));
                if (prevSep < 0 || lastSep <= prevSep + 1) {
                    return;
                }
                final String partDir = pathStr.substring(prevSep + 1, lastSep);
                if (!partDir.startsWith("2024-01-")) {
                    return;
                }
                final String fileName = pathStr.substring(lastSep + 1);
                fdToPartition.put(fd, partDir);
                final int countIdx = openFdsByPartition.keyIndex(partDir);
                final int prev = countIdx < 0 ? openFdsByPartition.valueAt(countIdx) : 0;
                openFdsByPartition.putAt(countIdx, partDir, prev + 1);
                if (prev == 0) {
                    currentOpenPartitions++;
                    totalPartitionOpens++;
                    uniquePartitions.add(partDir);
                    if (isInFetchPhase) {
                        fetchUniquePartitions.add(partDir);
                        if (currentOpenPartitions > peakFetchOpenPartitions) {
                            peakFetchOpenPartitions = currentOpenPartitions;
                        }
                    }
                }
                if (TableUtils.PARQUET_PARTITION_NAME.equals(fileName)) {
                    parquetFds.add(fd);
                    currentParquetOpenPartitions++;
                    if (isInFetchPhase && currentParquetOpenPartitions > peakFetchParquetOpenPartitions) {
                        peakFetchParquetOpenPartitions = currentParquetOpenPartitions;
                    }
                }
                if (fileName.startsWith("s.") || fileName.startsWith("v.")) {
                    lateNativeFileOpens++;
                }
            }
        }
    }
}
