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

package io.questdb.test.cairo.read;

import io.questdb.PropertyKey;
import io.questdb.cairo.AbstractPartitionFrameCursorFactory;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.FullPartitionFrameCursorFactory;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.read.ChunkWindow;
import io.questdb.cairo.read.FileReadPool;
import io.questdb.cairo.read.FileReadQueue;
import io.questdb.cairo.read.IoFdCache;
import io.questdb.cairo.read.IoParquetFile;
import io.questdb.cairo.read.IoPartition;
import io.questdb.cairo.read.IoTableReader;
import io.questdb.cairo.read.ParquetFile;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.read.FileWindow;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.table.ParquetFooterCache;
import io.questdb.griffin.engine.table.ParquetRowGroupFilter;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetDecodeProgress;
import io.questdb.griffin.engine.table.parquet.ParquetFileDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.attribute.FileTime;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

/**
 * Deterministic tests covering four Parquet explicit-IO caching and reuse invariants:
 * <ol>
 *   <li>{@link ParquetPartitionDecoder#ofExtents} and {@link ParquetPartitionDecoder#detachForReuse()}
 *       reuse the native Rust {@code DecodeContext} (and ZSTD context) across row groups and partitions,
 *       and free it cleanly on {@link ParquetPartitionDecoder#close()} and error paths.</li>
 *   <li>{@link ParquetFile} retains the shared immutable {@code Arc<JniParquetMetaReader>} in
 *       {@link IoFdCache.CachedParquetMeta} across warm opens, row-group decodes, concurrent reads,
 *       LRU eviction, and DDL invalidation with zero leaks or use-after-free.</li>
 *   <li>{@code IoRetainedRows.bind()} routes sampled Parquet partition {@code _pm} metadata reads
 *       through {@link IoFdCache} (warming on cold queries and hitting with zero extra {@code _pm}
 *       opens on warm queries), with clean fallback and fault handling.</li>
 *   <li>{@link IoParquetFile#readFooterFromFd} populates {@code cachedTailAddr} for large-footer
 *       ({@code > 64 KiB}) Parquet files covering their exact Page Index ({@code ColumnIndex} +
 *       {@code OffsetIndex}) byte span within the configured cap, so {@link IoParquetFile#hasCachedTail()}
 *       is {@code true} and {@link IoParquetFile#tryLoadRgIndexBuffersSync} succeeds synchronously on
 *       every row group across both uncached and {@link ParquetFooterCache}-backed opens.</li>
 * </ol>
 */
public class ParquetIoCachingAndReuseTest extends AbstractCairoTest {

    @Override
    @Before
    public void setUp() {
        super.setUp();
        inputRoot = root;
    }

    @Override
    @After
    public void tearDown() throws Exception {
        IoParquetFile.setMaxCachedTailBytesForTest(IoParquetFile.DEFAULT_MAX_CACHED_TAIL_BYTES);
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
        super.tearDown();
    }

    @Test
    public void testIoParquetFileLargeFooterCachesPageIndexTailAndServesSync() throws Exception {
        assertMemoryLeak(() -> {
            // 30 columns x 80 row groups = 2,400 ColumnChunk metadata entries -> Thrift footer > 120 KiB
            // with full ColumnIndex + OffsetIndex written immediately before the footer.
            final int colCount = 30;
            final int rowsPerRg = 50;
            final int rgCount = 80;
            final int totalRows = rowsPerRg * rgCount;
            final String fileName = "wide_large_footer_tail.parquet";
            createWideParquetFile("wide_tail_src", fileName, colCount, totalRows, rowsPerRg, 1024, true);

            final java.nio.file.Path diskPath = java.nio.file.Path.of(root, fileName);
            final byte[] rawBytes = Files.readAllBytes(diskPath);
            final int footerLen = ByteBuffer.wrap(rawBytes, rawBytes.length - 8, 4)
                    .order(ByteOrder.LITTLE_ENDIAN)
                    .getInt();
            Assert.assertTrue("expected Thrift footer > 64 KiB, got " + footerLen, footerLen > (64 << 10));

            final long expectedSumC0 = (long) totalRows * (totalRows + 1) / 2;
            final long expectedFilteredCount = 50;
            // Filter: c0 BETWEEN 501 AND 550 (exact 1 row group, rows 501..550)
            final long expectedFilteredSumC0 = 50L * (501L + 550L) / 2;
            final long expectedFilteredSumLast = expectedFilteredSumC0 + 50L * (colCount - 1);

            try (
                    Path filePath = new Path().of(diskPath.toString());
                    DirectLongList filterStubs = new DirectLongList(ParquetRowGroupFilter.LONGS_PER_FILTER, MemoryTag.NATIVE_DEFAULT);
                    DirectIntList offsetCols = new DirectIntList(4, MemoryTag.NATIVE_DEFAULT);
                    DirectLongList tmpRanges = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT);
                    DirectLongList outBufMeta = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT)
            ) {
                filterStubs.setPos(ParquetRowGroupFilter.LONGS_PER_FILTER);
                filterStubs.zero();
                filterStubs.set(0, 0); // column 0 (c0)
                offsetCols.add(0);
                offsetCols.add(colCount - 1);

                // 1. Both buffered (io) and direct (direct_io) uncached opens populate cachedTailAddr
                //    and satisfy tryLoadRgIndexBuffersSync synchronously for EVERY row group.
                for (boolean isDirect : new boolean[]{false, true}) {
                    final IoParquetFile ioFile = new IoParquetFile(TestFilesFacadeImpl.INSTANCE, () -> {
                    });
                    try {
                        Assert.assertTrue(ioFile.open(filePath, isDirect, null, null));
                        ioFile.checkOpen();
                        Assert.assertTrue("expected PageIndex in wide file (isDirect=" + isDirect + ")", ioFile.getDecoder().hasPageIndex());
                        Assert.assertTrue("expected cachedTailAddr populated for >64KiB footer (isDirect=" + isDirect + ")", ioFile.hasCachedTail());
                        Assert.assertEquals(rgCount, ioFile.getDecoder().metadata().getRowGroupCount());
                        final long[] span = new long[2];
                        final long fileLen = rawBytes.length;
                        Assert.assertTrue(ioFile.getDecoder().getPageIndexByteSpan(fileLen, span));
                        Assert.assertTrue(span[0] > 0 && span[0] < span[1] && span[1] <= fileLen);
                        Assert.assertFalse(ioFile.getDecoder().getPageIndexByteSpan(0, span));
                        Assert.assertFalse(ioFile.getDecoder().getPageIndexByteSpan(-1, span));
                        Assert.assertFalse(ioFile.getDecoder().getPageIndexByteSpan(fileLen, null));
                        Assert.assertFalse(ioFile.getDecoder().getPageIndexByteSpan(fileLen, new long[1]));
                        for (int rg = 0; rg < rgCount; rg++) {
                            final int bufs = ioFile.tryLoadRgIndexBuffersSync(
                                    rg,
                                    filterStubs,
                                    offsetCols,
                                    64L << 10,
                                    true,
                                    tmpRanges,
                                    outBufMeta
                            );
                            Assert.assertEquals("RG " + rg + " must be served synchronously from cached tail (isDirect=" + isDirect + ")", 1, bufs);
                            Assert.assertEquals(3, outBufMeta.size());
                            outBufMeta.clear();
                        }
                    } finally {
                        ioFile.release();
                        ioFile.closePath();
                    }
                }

                // 2. Cached open via ParquetFooterCache: cold open populates cache + tail buffer,
                //    second open hits cache with 0 footer read bytes and STILL serves every RG synchronously.
                if (!Os.isWindows()) {
                    try (ParquetFooterCache footerCache = new ParquetFooterCache(8)) {
                        final IoParquetFile cold = new IoParquetFile(TestFilesFacadeImpl.INSTANCE, () -> {
                        });
                        try {
                            Assert.assertTrue(cold.open(filePath, false, null, footerCache));
                            cold.checkOpen();
                            Assert.assertTrue(cold.hasCachedTail());
                            Assert.assertTrue(cold.getFooterReadBytes() > footerLen);
                            Assert.assertEquals(1, footerCache.getMisses());
                            Assert.assertEquals(0, footerCache.getHits());
                            Assert.assertTrue("footer cache must account cached tail bytes", footerCache.getCachedDataBytes() > 0);
                        } finally {
                            cold.release();
                            cold.closePath();
                        }

                        final IoParquetFile warm = new IoParquetFile(TestFilesFacadeImpl.INSTANCE, () -> {
                        });
                        try {
                            Assert.assertTrue(warm.open(filePath, false, null, footerCache));
                            warm.checkOpen();
                            Assert.assertEquals(1, footerCache.getHits());
                            Assert.assertEquals(0L, warm.getFooterReadBytes());
                            Assert.assertTrue("warm footer cache hit must preserve cachedTailAddr", warm.hasCachedTail());
                            for (int rg = 0; rg < rgCount; rg++) {
                                final int bufs = warm.tryLoadRgIndexBuffersSync(
                                        rg,
                                        filterStubs,
                                        offsetCols,
                                        64L << 10,
                                        true,
                                        tmpRanges,
                                        outBufMeta
                                );
                                Assert.assertEquals("warm RG " + rg + " must serve synchronously", 1, bufs);
                                outBufMeta.clear();
                            }
                        } finally {
                            warm.release();
                            warm.closePath();
                        }
                    }
                }

                // 3. Cap boundary (both 0 and smaller than PageIndex span), metadata-only readFooterOnly
                //    (outTailMeta == null), and uncached ParquetFooterCache opens must skip tail reads cleanly.
                try (ParquetFileDecoder footerOnly = new ParquetFileDecoder()) {
                    IoParquetFile.readFooterOnly(TestFilesFacadeImpl.INSTANCE, filePath.$(), false, footerOnly);
                    Assert.assertEquals(rgCount, footerOnly.metadata().getRowGroupCount());
                    Assert.assertTrue(footerOnly.hasPageIndex());
                }
                final AtomicInteger uncachedReads = new AtomicInteger();
                final FilesFacade countReadsFf = new TestFilesFacadeImpl() {
                    @Override
                    public long read(long fd, long buf, long len, long offset) {
                        uncachedReads.incrementAndGet();
                        return super.read(fd, buf, len, offset);
                    }
                };
                final ParquetFooterCache.CachedParquetFile uncachedNull = ParquetFooterCache.openFooter(null, countReadsFf, filePath.$(), false, LOG);
                try {
                    Assert.assertEquals("uncached openFooter(null) must read only 64KiB tail + footer (no speculative PageIndex tail)", 2, uncachedReads.get());
                    Assert.assertEquals(0L, uncachedNull.getCachedTailAddr());
                    Assert.assertEquals(rgCount, uncachedNull.getDecoder().metadata().getRowGroupCount());
                } finally {
                    Assert.assertNull(uncachedNull.release(null));
                }
                uncachedReads.set(0);
                try (ParquetFooterCache disabledCache = new ParquetFooterCache(0)) {
                    final ParquetFooterCache.CachedParquetFile uncachedDisabled = disabledCache.acquireFooter(countReadsFf, filePath.$(), false, LOG);
                    try {
                        Assert.assertEquals("disabled ParquetFooterCache(0) must skip speculative PageIndex tail read", 2, uncachedReads.get());
                        Assert.assertEquals(0L, uncachedDisabled.getCachedTailAddr());
                    } finally {
                        Assert.assertNull(uncachedDisabled.release(null));
                    }
                }
                for (long cap : new long[]{0L, 512L}) {
                    IoParquetFile.setMaxCachedTailBytesForTest(cap);
                    try {
                        final IoParquetFile capped = new IoParquetFile(TestFilesFacadeImpl.INSTANCE, () -> {
                        });
                        try {
                            Assert.assertTrue(capped.open(filePath, false, null, null));
                            capped.checkOpen();
                            Assert.assertTrue(capped.getDecoder().hasPageIndex());
                            Assert.assertFalse("tail exceeding cap=" + cap + " must not be cached", capped.hasCachedTail());
                            final int bufs = capped.tryLoadRgIndexBuffersSync(
                                    0,
                                    filterStubs,
                                    offsetCols,
                                    64L << 10,
                                    true,
                                    tmpRanges,
                                    outBufMeta
                            );
                            Assert.assertEquals(-1, bufs);
                        } finally {
                            capped.release();
                            capped.closePath();
                        }
                    } finally {
                        IoParquetFile.setMaxCachedTailBytesForTest(IoParquetFile.DEFAULT_MAX_CACHED_TAIL_BYTES);
                    }
                }

                // 4. Fault injection on the 3rd pread (PageIndex tail read) and file mutation mid-open
                //    must throw cleanly and leak zero native memory.
                final AtomicInteger readCount = new AtomicInteger();
                final AtomicInteger failOnCall = new AtomicInteger(3);
                final AtomicBoolean shortOnCall = new AtomicBoolean(false);
                final FilesFacade faultFf = new TestFilesFacadeImpl() {
                    @Override
                    public long read(long fd, long buf, long len, long offset) {
                        final int call = readCount.incrementAndGet();
                        if (call == failOnCall.get()) {
                            return shortOnCall.get() ? Math.min(4L, len - 1) : -1L;
                        }
                        return super.read(fd, buf, len, offset);
                    }
                };
                for (boolean isShort : new boolean[]{false, true}) {
                    readCount.set(0);
                    shortOnCall.set(isShort);
                    final IoParquetFile failing = new IoParquetFile(faultFf, () -> {
                    });
                    try {
                        Assert.assertTrue(failing.open(filePath, false, null, null));
                        final CairoException err = Assert.assertThrows(CairoException.class, failing::checkOpen);
                        TestUtils.assertContains(err.getFlyweightMessage(), "could not read parquet page index tail");
                        Assert.assertFalse(failing.hasCachedTail());
                    } finally {
                        failing.release();
                        failing.closePath();
                    }
                }

                // Mutate file mtime right after the 3rd pread (PageIndex tail read) to verify
                // IoParquetFile.Open.execute() frees the attached cachedTailRaw when verifyIdentity fails.
                if (!Os.isWindows()) {
                    final AtomicInteger mutateReadCount = new AtomicInteger();
                    final FilesFacade mutateOnTailFf = new TestFilesFacadeImpl() {
                        @Override
                        public long read(long fd, long buf, long len, long offset) {
                            final long n = super.read(fd, buf, len, offset);
                            if (mutateReadCount.incrementAndGet() == 3) {
                                try {
                                    final FileTime cur = Files.getLastModifiedTime(diskPath);
                                    Files.setLastModifiedTime(diskPath, FileTime.fromMillis(cur.toMillis() + 5_000L));
                                } catch (Exception e) {
                                    throw new RuntimeException(e);
                                }
                            }
                            return n;
                        }
                    };
                    final IoParquetFile mutated = new IoParquetFile(mutateOnTailFf, () -> {
                    });
                    try {
                        Assert.assertTrue(mutated.open(filePath, false, null, null));
                        final CairoException err = Assert.assertThrows(CairoException.class, mutated::checkOpen);
                        TestUtils.assertContains(err.getFlyweightMessage(), "parquet file changed while it was read");
                        Assert.assertFalse(mutated.hasCachedTail());
                    } finally {
                        mutated.release();
                        mutated.closePath();
                    }
                }

                // 4b. Large-footer (> 64 KiB) file WITHOUT Page Index (strip ColumnIndex/OffsetIndex
                //     fields from Thrift FileMetaData): hasPageIndex() == false, hasCachedTail() == false,
                //     exact SQL results, zero leaks.
                final String noIndexFileName = "wide_large_footer_no_index.parquet";
                final java.nio.file.Path noIdxDiskPath = java.nio.file.Path.of(root, noIndexFileName);
                final byte[] noIdxRaw = stripPageIndexFromParquet(rawBytes);
                Files.write(noIdxDiskPath, noIdxRaw);
                final int noIdxFooterLen = ByteBuffer.wrap(noIdxRaw, noIdxRaw.length - 8, 4)
                        .order(ByteOrder.LITTLE_ENDIAN)
                        .getInt();
                Assert.assertTrue("expected no-index Thrift footer > 64 KiB, got " + noIdxFooterLen, noIdxFooterLen > (64 << 10));
                try (Path noIdxPath = new Path().of(noIdxDiskPath.toString())) {
                    final IoParquetFile noIdxFile = new IoParquetFile(TestFilesFacadeImpl.INSTANCE, () -> {
                    });
                    try {
                        Assert.assertTrue(noIdxFile.open(noIdxPath, false, null, null));
                        noIdxFile.checkOpen();
                        Assert.assertFalse(noIdxFile.getDecoder().hasPageIndex());
                        Assert.assertFalse(noIdxFile.hasCachedTail());
                        final long[] noIdxSpan = new long[]{123L, 456L};
                        Assert.assertFalse(noIdxFile.getDecoder().getPageIndexByteSpan(noIdxRaw.length, noIdxSpan));
                        Assert.assertEquals(123L, noIdxSpan[0]);
                        Assert.assertEquals(456L, noIdxSpan[1]);
                        try (ParquetFileDecoder closed = new ParquetFileDecoder()) {
                            Assert.assertFalse(closed.getPageIndexByteSpan(noIdxRaw.length, noIdxSpan));
                        }
                    } finally {
                        noIdxFile.release();
                        noIdxFile.closePath();
                    }
                }

                // 4c. OOM inside readLargeFooterPageIndexTail(): create a large-footer (> 64 KiB) file whose
                //     Page Index span is larger than its Thrift footer, then sweep tight RSS limits
                //     so ofFooter (including FilePageIndex) succeeds while Page Index tail allocation hits OOM and gracefully skips.
                final String oomFileName = "wide_large_footer_oom_tail.parquet";
                createWideParquetFile("wide_oom_src", oomFileName, 30, 80 * 300, 300, 512, true);
                final java.nio.file.Path oomDiskPath = java.nio.file.Path.of(root, oomFileName);
                final byte[] oomRaw = Files.readAllBytes(oomDiskPath);
                final int oomFooterLen = ByteBuffer.wrap(oomRaw, oomRaw.length - 8, 4)
                        .order(ByteOrder.LITTLE_ENDIAN)
                        .getInt();
                Assert.assertTrue("expected oom-test Thrift footer > 64 KiB, got " + oomFooterLen, oomFooterLen > (64 << 10));
                try (Path oomPath = new Path().of(oomDiskPath.toString())) {
                    final long baselineFooterBytes;
                    final long fullTailBytes;
                    final IoParquetFile probe = new IoParquetFile(TestFilesFacadeImpl.INSTANCE, () -> {
                    });
                    try {
                        Assert.assertTrue(probe.open(oomPath, false, null, null));
                        probe.checkOpen();
                        Assert.assertTrue(probe.getDecoder().hasPageIndex());
                        Assert.assertTrue(probe.hasCachedTail());
                        fullTailBytes = probe.getFooterReadBytes();
                    } finally {
                        probe.release();
                        probe.closePath();
                    }
                    try (ParquetFileDecoder footerProbe = new ParquetFileDecoder()) {
                        final long before = Unsafe.getRssMemUsed();
                        IoParquetFile.readFooterOnly(TestFilesFacadeImpl.INSTANCE, oomPath.$(), false, footerProbe);
                        baselineFooterBytes = Math.max(64L << 10, Unsafe.getRssMemUsed() - before);
                    }
                    boolean hasObservedOomSkip = false;
                    final long step = 32L << 10;
                    final long maxSlack = baselineFooterBytes + fullTailBytes + (2L << 20);
                    for (long slack = baselineFooterBytes; slack <= maxSlack; slack += step) {
                        final IoParquetFile oomFile = new IoParquetFile(TestFilesFacadeImpl.INSTANCE, () -> {
                        });
                        final long rssBefore = Unsafe.getRssMemUsed();
                        Unsafe.setRssMemLimit(rssBefore + slack);
                        try {
                            Assert.assertTrue(oomFile.open(oomPath, false, null, null));
                            oomFile.checkOpen();
                            if (!oomFile.hasCachedTail() && oomFile.getDecoder().hasPageIndex()) {
                                hasObservedOomSkip = true;
                                Assert.assertEquals(
                                        -1,
                                        oomFile.tryLoadRgIndexBuffersSync(0, filterStubs, offsetCols, 64L << 10, true, tmpRanges, outBufMeta)
                                );
                                break;
                            }
                        } catch (CairoException e) {
                            Assert.assertTrue("unexpected non-OOM error during RSS sweep: " + e.getFlyweightMessage(), e.isOutOfMemory());
                        } finally {
                            Unsafe.setRssMemLimit(0);
                            oomFile.release();
                            oomFile.closePath();
                        }
                    }
                    Assert.assertTrue("expected RSS limit sweep to trigger graceful PageIndex tail OOM skip", hasObservedOomSkip);
                }
            }

            // 5. End-to-end SQL queries across BATCH (mmap, io, direct_io) and LEGACY return identical
            //    exact results on both full scan and page-pruned filtered + ORDER BY LIMIT queries.
            final String fullSql = "SELECT count() c, sum(c0) s0 FROM read_parquet('" + fileName + "')";
            final String fullExpected = "c\ts0\n" + totalRows + "\t" + expectedSumC0 + "\n";
            final String noIdxFullSql = "SELECT count() c, sum(c0) s0 FROM read_parquet('wide_large_footer_no_index.parquet')";
            final String filteredSql = "SELECT count() c, sum(c0) s0, sum(c" + (colCount - 1) + ") sLast FROM read_parquet('" + fileName + "') WHERE c0 >= 501 AND c0 <= 550";
            final String filteredExpected = "c\ts0\tsLast\n" + expectedFilteredCount + "\t" + expectedFilteredSumC0 + "\t" + expectedFilteredSumLast + "\n";
            final String topKSql = "SELECT c0, c" + (colCount - 1) + " FROM read_parquet('" + fileName + "') WHERE c0 >= 100 AND c0 <= 1900 ORDER BY c0 DESC LIMIT 3";
            final String topKExpected = "c0\tc" + (colCount - 1) + "\n1900\t" + (1900 + colCount - 1) + "\n1899\t" + (1899 + colCount - 1) + "\n1898\t" + (1898 + colCount - 1) + "\n";

            final ObjList<QueryEngine> engines = new ObjList<>(2);
            engines.add(QueryEngine.LEGACY);
            engines.add(QueryEngine.BATCH);
            final ObjList<String> batchModes = new ObjList<>(3);
            batchModes.add("mmap");
            batchModes.add("io");
            batchModes.add("direct_io");
            final ObjList<String> legacyModes = new ObjList<>(1);
            legacyModes.add("mmap");

            final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
            try {
                for (int e = 0, en = engines.size(); e < en; e++) {
                    final QueryEngine qe = engines.getQuick(e);
                    sqlExecutionContext.setQueryEngine(qe);
                    final ObjList<String> modes = qe == QueryEngine.BATCH ? batchModes : legacyModes;
                    for (int m = 0, mn = modes.size(); m < mn; m++) {
                        final String mode = modes.getQuick(m);
                        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                        assertQuery(fullSql).noLeakCheck().noRandomAccess().expectSize().returns(fullExpected);
                        assertQuery(noIdxFullSql).noLeakCheck().noRandomAccess().expectSize().returns(fullExpected);
                        assertQuery(filteredSql).noLeakCheck().noRandomAccess().expectSize().returns(filteredExpected);
                        assertQuery(topKSql).noLeakCheck().inferRandomAccess().sizeMayVary().returns(topKExpected);
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                sqlExecutionContext.setQueryEngine(prevEngine);
            }
        });
    }

    @Test
    public void testIoRetainedRowsBindUsesIoFdCacheAndFallbackAndFaultHandling() throws Exception {
        final AtomicInteger pmOpenCalls = new AtomicInteger();
        final AtomicBoolean failPmRead = new AtomicBoolean();
        final FilesFacade countingFf = new TestFilesFacadeImpl() {
            @Override
            public boolean isCachingSafe() {
                return true;
            }

            @Override
            public long openRO(LPSZ name) {
                if (Utf8s.endsWithAscii(name, TableUtils.PARQUET_METADATA_FILE_NAME)) {
                    pmOpenCalls.incrementAndGet();
                }
                return super.openRO(name);
            }

            @Override
            public long openRONoCache(LPSZ name) {
                if (Utf8s.endsWithAscii(name, TableUtils.PARQUET_METADATA_FILE_NAME)) {
                    pmOpenCalls.incrementAndGet();
                }
                return super.openRONoCache(name);
            }

            @Override
            public long read(long fd, long buf, long len, long offset) {
                if (failPmRead.get()) {
                    return -1L;
                }
                return super.read(fd, buf, len, offset);
            }
        };

        assertMemoryLeak(countingFf, () -> {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "zstd");
            // 6 closed daily Parquet partitions with a wide (> 128 byte) VARCHAR column so
            // IoRetainedRows locates it on ORDER BY id DESC LIMIT 5.
            execute("""
                    CREATE TABLE retained_pq AS (
                        SELECT
                            x::LONG id,
                            ('wide_payload_0123456789abcdef_0123456789abcdef_0123456789abcdef_0123456789abcdef_0123456789abcdef_' || x)::VARCHAR wide_v,
                            ('2024-01-01'::TIMESTAMP + ((x - 1) / 200) * 86_400_000_000L + ((x - 1) % 200) * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(1_200)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("INSERT INTO retained_pq VALUES (0, 'active_tail', '2024-01-10T00:00:00.000000Z')");
            execute("ALTER TABLE retained_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-10'");
            execute("ALTER TABLE retained_pq DROP PARTITION LIST '2024-01-10'");

            final String tableDirName = engine.verifyTableName("retained_pq").getDirName();
            final java.nio.file.Path tableDir = java.nio.file.Path.of(root, tableDirName);
            final java.nio.file.Path firstDataPath;
            try (Stream<java.nio.file.Path> walk = Files.walk(tableDir)) {
                firstDataPath = walk
                        .filter(p -> p.getFileName().toString().equals(TableUtils.PARQUET_PARTITION_NAME))
                        .sorted()
                        .findFirst()
                        .orElseThrow();
            }
            final java.nio.file.Path firstPartDir = firstDataPath.getParent();
            final long firstPqSize = Files.size(firstDataPath);

            // 1. Direct unit test of ParquetFile.readMetadata(Path, ...) cache hit/miss, fallback, and fault paths.
            pmOpenCalls.set(0);
            final long statBuf = Unsafe.malloc(ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_DEFAULT);
            try (IoFdCache fdCache = new IoFdCache(16); Path partPath = new Path().of(firstPartDir.toString())) {
                final ParquetFile pf = new ParquetFile(countingFf);
                try {
                    // Cold cached read: populates IoFdCache once.
                    pf.readMetadata(partPath, firstPqSize, 0, fdCache, tableDirName, statBuf);
                    Assert.assertEquals(200L, pf.getMetadata().getPartitionRowCount());
                    Assert.assertEquals("partitionPath must be restored after readMetadata", firstPartDir.toString(), partPath.toString());
                    if (!Os.isWindows()) {
                        Assert.assertEquals(1, pmOpenCalls.get());
                        Assert.assertEquals(1, fdCache.getParquetMetaMisses());
                        Assert.assertEquals(0, fdCache.getParquetMetaHits());
                        Assert.assertTrue("cached _pm metadata must retain shared nativeReaderPtr", pf.getMetadata().hasNativeReader());
                    }
                } finally {
                    Assert.assertNull(pf.close());
                }

                // Warm cached read: 0 _pm opens, cache hit!
                try {
                    pf.readMetadata(partPath, firstPqSize, 0, fdCache, tableDirName, statBuf);
                    Assert.assertEquals(200L, pf.getMetadata().getPartitionRowCount());
                    if (!Os.isWindows()) {
                        Assert.assertEquals("warm cached readMetadata must not open _pm on disk", 1, pmOpenCalls.get());
                        Assert.assertEquals(1, fdCache.getParquetMetaHits());
                        Assert.assertEquals(1, fdCache.getParquetMetaMisses());
                    }
                } finally {
                    Assert.assertNull(pf.close());
                }

                // Fallback when fdCache is null or statBuf == 0: reads directly without failing.
                final int opensBeforeFallback = pmOpenCalls.get();
                try {
                    pf.readMetadata(partPath, firstPqSize, 0, null, tableDirName, statBuf);
                    Assert.assertEquals(200L, pf.getMetadata().getPartitionRowCount());
                    Assert.assertEquals(opensBeforeFallback + 1, pmOpenCalls.get());
                } finally {
                    Assert.assertNull(pf.close());
                }
                try {
                    pf.readMetadata(partPath, firstPqSize, 0, fdCache, tableDirName, 0);
                    Assert.assertEquals(200L, pf.getMetadata().getPartitionRowCount());
                    Assert.assertEquals(opensBeforeFallback + 2, pmOpenCalls.get());
                } finally {
                    Assert.assertNull(pf.close());
                }

                // Fallback when data.parquet cannot be stat'd (missing beside _pm.b, slot=1): falls back
                // cleanly to direct uncached _pm.b read and restores partitionPath.
                final java.nio.file.Path pmOnlyDir = Files.createDirectory(java.nio.file.Path.of(root, "pm_only_slot_b"));
                Files.copy(
                        firstPartDir.resolve(TableUtils.PARQUET_METADATA_FILE_NAME),
                        pmOnlyDir.resolve(TableUtils.PARQUET_METADATA_B_FILE_NAME)
                );
                try (Path pmOnlyPath = new Path().of(pmOnlyDir.toString())) {
                    pf.readMetadata(pmOnlyPath, firstPqSize, 1, fdCache, tableDirName, statBuf);
                    Assert.assertEquals(200L, pf.getMetadata().getPartitionRowCount());
                    Assert.assertEquals(pmOnlyDir.toString(), pmOnlyPath.toString());
                } finally {
                    Assert.assertNull(pf.close());
                }

                // Fault injection on cold miss: read fails cleanly, restores partitionPath, leaks nothing, publishes nothing.
                fdCache.clear();
                failPmRead.set(true);
                try {
                    Assert.assertThrows(CairoException.class, () -> pf.readMetadata(partPath, firstPqSize, 0, fdCache, tableDirName, statBuf));
                    Assert.assertEquals("partitionPath must be restored after fault", firstPartDir.toString(), partPath.toString());
                    Assert.assertEquals(0, fdCache.getParquetMetaSize());
                } finally {
                    failPmRead.set(false);
                    Assert.assertNull(pf.close());
                }

                // Recovery after fault succeeds cleanly; calling readMetadata repeatedly without close()
                // defensively releases prior cached/uncached metadata with zero leaks under -ea and -da.
                try {
                    pf.readMetadata(partPath, firstPqSize, 0, fdCache, tableDirName, statBuf);
                    Assert.assertEquals(200L, pf.getMetadata().getPartitionRowCount());
                    // Second cached read without intervening close()
                    pf.readMetadata(partPath, firstPqSize, 0, fdCache, tableDirName, statBuf);
                    Assert.assertEquals(200L, pf.getMetadata().getPartitionRowCount());
                    // Uncached read after cached read without intervening close()
                    try (Path pmFile = new Path().of(firstPartDir.resolve(TableUtils.PARQUET_METADATA_FILE_NAME).toString())) {
                        pf.readMetadata(pmFile.$(), firstPqSize);
                        Assert.assertEquals(200L, pf.getMetadata().getPartitionRowCount());
                        // Cached read after uncached read without intervening close()
                        pf.readMetadata(partPath, firstPqSize, 0, fdCache, tableDirName, statBuf);
                        Assert.assertEquals(200L, pf.getMetadata().getPartitionRowCount());
                    }
                } finally {
                    Assert.assertNull(pf.close());
                }

                // In-place _pm MVCC update (O3 append into existing Parquet partition): data.parquet is
                // appended in-place and _pm updates with a new committedSize, invalidating the stale entry.
                if (!Os.isWindows()) {
                    execute("INSERT INTO retained_pq VALUES (99999, 'o3_in_place_update', '2024-01-01T00:00:00.500000Z')");
                    final long updatedPqSize;
                    final long updatedNameTxn;
                    try (TableReader r = getReader("retained_pq")) {
                        updatedPqSize = r.getTxFile().getPartitionParquetFileSize(0);
                        updatedNameTxn = r.getTxFile().getPartitionNameTxn(0);
                    }
                    final java.nio.file.Path updatedPartDir = updatedNameTxn == -1
                            ? firstPartDir
                            : firstPartDir.getParent().resolve("2024-01-01." + updatedNameTxn);
                    final long missesBeforeO3 = fdCache.getParquetMetaMisses();
                    final long hitsBeforeO3 = fdCache.getParquetMetaHits();
                    try (Path updatedPath = new Path().of(updatedPartDir.toString())) {
                        try {
                            pf.readMetadata(updatedPath, updatedPqSize, 0, fdCache, tableDirName, statBuf);
                            Assert.assertEquals(201L, pf.getMetadata().getPartitionRowCount());
                            Assert.assertEquals("in-place _pm MVCC update must miss cache", missesBeforeO3 + 1, fdCache.getParquetMetaMisses());
                        } finally {
                            Assert.assertNull(pf.close());
                        }
                        try {
                            pf.readMetadata(updatedPath, updatedPqSize, 0, fdCache, tableDirName, statBuf);
                            Assert.assertEquals(201L, pf.getMetadata().getPartitionRowCount());
                            Assert.assertEquals("subsequent read of updated _pm must hit cache", hitsBeforeO3 + 1, fdCache.getParquetMetaHits());
                        } finally {
                            Assert.assertNull(pf.close());
                        }
                    }
                }
            } finally {
                Unsafe.free(statBuf, ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_DEFAULT);
            }

            // 2. End-to-end ORDER BY ... LIMIT query exercising IoRetainedRows.bind() through CairoEngine's IoFdCache.
            final String topKSql = "SELECT id, wide_v FROM retained_pq ORDER BY id DESC LIMIT 5";
            final StringBuilder expectedTopK = new StringBuilder("id\twide_v\n");
            if (!Os.isWindows()) {
                expectedTopK.append("99999\to3_in_place_update\n");
                for (int id = 1200; id >= 1197; id--) {
                    expectedTopK.append(id)
                            .append("\twide_payload_0123456789abcdef_0123456789abcdef_0123456789abcdef_0123456789abcdef_0123456789abcdef_")
                            .append(id)
                            .append('\n');
                }
            } else {
                for (int id = 1200; id >= 1196; id--) {
                    expectedTopK.append(id)
                            .append("\twide_payload_0123456789abcdef_0123456789abcdef_0123456789abcdef_0123456789abcdef_0123456789abcdef_")
                            .append(id)
                            .append('\n');
                }
            }

            final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
                final IoFdCache engineCache = engine.getIoFdCache();
                engineCache.clear();
                pmOpenCalls.set(0);

                // Cold execution: populates IoFdCache for sampled partitions in bind() and scanned partitions.
                final StringSink sink = new StringSink();
                printSql(topKSql, sink);
                TestUtils.assertEquals(expectedTopK.toString(), sink);

                if (!Os.isWindows()) {
                    Assert.assertEquals("cold execution must cache all 6 Parquet _pm entries", 6, engineCache.getParquetMetaSize());
                    final int pmOpensAfterCold = pmOpenCalls.get();
                    final long metaHitsAfterCold = engineCache.getParquetMetaHits();
                    final long metaMissesAfterCold = engineCache.getParquetMetaMisses();

                    // Warm execution: BOTH IoRetainedRows.bind() (4 sampled partitions) AND scan opens
                    // hit IoFdCache with ZERO new _pm disk opens and ZERO _pm cache misses!
                    sink.clear();
                    printSql(topKSql, sink);
                    TestUtils.assertEquals(expectedTopK.toString(), sink);
                    Assert.assertEquals("warm ORDER BY LIMIT must incur 0 _pm disk opens", pmOpensAfterCold, pmOpenCalls.get());
                    Assert.assertEquals("warm ORDER BY LIMIT must incur 0 _pm cache misses", metaMissesAfterCold, engineCache.getParquetMetaMisses());
                    Assert.assertTrue(
                            "warm ORDER BY LIMIT must hit IoFdCache for bind() samples + scan partitions (delta="
                                    + (engineCache.getParquetMetaHits() - metaHitsAfterCold) + ")",
                            engineCache.getParquetMetaHits() - metaHitsAfterCold >= 10
                    );
                }

                // Also verify two-pass cursor consistency through assertQuery().returns().
                assertQuery(topKSql).noLeakCheck().inferRandomAccess().sizeMayVary().returns(expectedTopK.toString());
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                sqlExecutionContext.setQueryEngine(prevEngine);
            }
        });
    }

    @Test
    public void testParquetPartitionDecoderOfExtentsReusesDecodeContextAndSharedNativeReader() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "zstd");
            execute("""
                    CREATE TABLE reuse_pq AS (
                        SELECT
                            x::LONG id,
                            CASE WHEN x % 7 = 0 THEN NULL ELSE ('zstd_row_' || x)::VARCHAR END v,
                            ('2024-01-01'::TIMESTAMP + ((x - 1) / 300) * 86_400_000_000L + ((x - 1) % 300) * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(600)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("INSERT INTO reuse_pq VALUES (9999, 'tail', '2024-01-10T00:00:00.000000Z')");
            execute("ALTER TABLE reuse_pq CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");

            final IntList cols = new IntList();
            cols.add(0);
            cols.add(1);
            cols.add(2);

            try (
                    IoFdCache fdCache = new IoFdCache(16);
                    FileReadPool pool = new FileReadPool(TestFilesFacadeImpl.INSTANCE, 0, fdCache);
                    TableReader metaReader = getReader("reuse_pq");
                    FullPartitionFrameCursorFactory frames = new FullPartitionFrameCursorFactory(
                            metaReader.getTableToken(),
                            metaReader.getMetadataVersion(),
                            TestUtils.tableDescriptor(metaReader.getMetadata()),
                            PartitionFrameCursorFactory.ORDER_ASC,
                            null,
                            false
                    );
                    IoTableReader ioReader = new IoTableReader(configuration);
                    ChunkWindow chunkWindow = new ChunkWindow();
                    ParquetPartitionDecoder decoder = new ParquetPartitionDecoder();
                    RowGroupBuffers buffers = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                    DirectIntList decodeCols = new DirectIntList(4, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                    ParquetDecodeProgress progress = new ParquetDecodeProgress()
            ) {
                decodeCols.add(0);
                decodeCols.add(ColumnType.LONG);
                decodeCols.add(1);
                decodeCols.add(ColumnType.VARCHAR);

                final IntHashSet fileCols = new IntHashSet();
                fileCols.add(0);
                fileCols.add(1);

                final FileReadQueue queue = pool.acquireQueue();
                final AbstractPartitionFrameCursorFactory.Snapshot snapshot = new AbstractPartitionFrameCursorFactory.Snapshot();
                frames.setSnapshotColumns(cols, true);
                frames.setSnapshot(snapshot);
                final TableReader tr = frames.openReader(sqlExecutionContext, cols);
                try {
                    ioReader.setFdCache(fdCache);
                    ioReader.of(tr, cols, false, false, queue);

                    // Partition 0 (rows 1..300 across 3 ZSTD row groups of 100 rows each)
                    final IoPartition p0 = ioReader.acquirePartition(0);
                    final long p0NativeReaderPtr;
                    final long firstDecodeContextPtr;
                    try {
                        p0.checkFiles();
                        final ParquetMetaFileReader p0Meta = p0.getParquetFile().getMetadata();
                        Assert.assertEquals(3, p0Meta.getRowGroupCount());
                        if (!Os.isWindows()) {
                            Assert.assertTrue("cached ParquetFile metadata must immediately have shared nativeReaderPtr", p0Meta.hasNativeReader());
                        }
                        p0NativeReaderPtr = p0Meta.getOrCreateNativeReaderPtr();
                        Assert.assertNotEquals(0L, p0NativeReaderPtr);

                        // Decode RG 0, RG 1, RG 2 of partition 0 through ofExtents on the SAME ParquetPartitionDecoder.
                        long capturedCtxPtr = 0;
                        long decodedSum = 0;
                        for (int rg = 0; rg < 3; rg++) {
                            chunkWindow.of(ioReader, queue, null, w -> {
                            });
                            decoder.ofExtents(p0Meta, p0Meta.getParquetFileSize(), chunkWindow.getExtentsAddress(), 0, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                            Assert.assertEquals("decoder must share exact Arc nativeReaderPtr without reparsing", p0NativeReaderPtr, decoder.metadata().getNativeReaderPtrForTest());
                            chunkWindow.open(p0, rg, fileCols);
                            final int rgRows = (int) p0Meta.getRowGroupSize(rg);
                            readAllMissing(chunkWindow, decoder, decodeCols, rg, 0, rgRows, progress);
                            final int decoded = decoder.decodeRowGroup(buffers, decodeCols, rg, 0, rgRows);
                            Assert.assertEquals(rgRows, decoded);
                            final long ctxPtr = decoder.getDecodeContextPtr();
                            Assert.assertNotEquals("DecodeContext must be allocated on first decode", 0L, ctxPtr);
                            if (rg == 0) {
                                capturedCtxPtr = ctxPtr;
                            } else {
                                Assert.assertEquals("ofExtents must reuse the SAME DecodeContext across RGs", capturedCtxPtr, ctxPtr);
                            }
                            final long dataPtr = buffers.getChunkDataPtr(0);
                            for (int r = 0; r < rgRows; r++) {
                                decodedSum += Unsafe.getLong(dataPtr + (long) r * Long.BYTES);
                            }
                            decoder.detachForReuse();
                            Assert.assertEquals("detachForReuse must keep DecodeContext alive", capturedCtxPtr, decoder.getDecodeContextPtr());
                            Assert.assertEquals("detachForReuse must release metadata nativeReaderPtr", 0L, decoder.metadata().getNativeReaderPtrForTest());
                        }
                        firstDecodeContextPtr = capturedCtxPtr;
                        Assert.assertEquals(300L * 301L / 2, decodedSum);
                    } finally {
                        chunkWindow.detachPartition();
                        p0.release();
                    }

                    // Warm reopen of partition 0 must reuse the exact same shared nativeReaderPtr from IoFdCache.
                    if (!Os.isWindows()) {
                        final IoPartition p0Warm = ioReader.acquirePartition(0);
                        try {
                            Assert.assertNull("warm hit must be synchronous", p0Warm.getPendingOpen());
                            p0Warm.checkFiles();
                            Assert.assertEquals(p0NativeReaderPtr, p0Warm.getParquetFile().getMetadata().getNativeReaderPtrForTest());
                        } finally {
                            p0Warm.release();
                        }
                    }

                    // Switch to Partition 1 (rows 301..600 across 3 ZSTD row groups) on the SAME ParquetPartitionDecoder!
                    final IoPartition p1 = ioReader.acquirePartition(1);
                    try {
                        p1.checkFiles();
                        final ParquetMetaFileReader p1Meta = p1.getParquetFile().getMetadata();
                        Assert.assertEquals(3, p1Meta.getRowGroupCount());
                        long decodedSum = 0;
                        for (int rg = 0; rg < 3; rg++) {
                            chunkWindow.of(ioReader, queue, null, w -> {
                            });
                            decoder.ofExtents(p1Meta, p1Meta.getParquetFileSize(), chunkWindow.getExtentsAddress(), 1, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                            chunkWindow.open(p1, rg, fileCols);
                            final int rgRows = (int) p1Meta.getRowGroupSize(rg);
                            readAllMissing(chunkWindow, decoder, decodeCols, rg, 0, rgRows, progress);
                            final int decoded = decoder.decodeRowGroup(buffers, decodeCols, rg, 0, rgRows);
                            Assert.assertEquals(rgRows, decoded);
                            Assert.assertEquals(
                                    "ofExtents must reuse the SAME DecodeContext across different partitions",
                                    firstDecodeContextPtr,
                                    decoder.getDecodeContextPtr()
                            );
                            final long dataPtr = buffers.getChunkDataPtr(0);
                            for (int r = 0; r < rgRows; r++) {
                                decodedSum += Unsafe.getLong(dataPtr + (long) r * Long.BYTES);
                            }
                        }
                        Assert.assertEquals(300L * (301L + 600L) / 2, decodedSum);
                    } finally {
                        decoder.detachForReuse();
                        chunkWindow.detachPartition();
                        p1.release();
                    }

                    // Error path: passing null reader to ofExtents must destroy() any retained DecodeContext cleanly.
                    Assert.assertThrows(
                            NullPointerException.class,
                            () -> decoder.ofExtents(null, 0, 0, 0, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER)
                    );
                    Assert.assertEquals("failed ofExtents must destroy DecodeContext to avoid leaks", 0L, decoder.getDecodeContextPtr());

                    decoder.close();
                    Assert.assertEquals(0L, decoder.getDecodeContextPtr());
                    ioReader.clear();
                } finally {
                    queue.close();
                    tr.releaseFrameCursor();
                    Misc.free(snapshot);
                }
            }
        });
    }

    @Test
    public void testParquetPartitionDecoderMmapOfAndFileDecoderDetachReuseDecodeContext() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "zstd");
            execute("""
                    CREATE TABLE mmap_reuse_pq AS (
                        SELECT
                            x::LONG id,
                            ('mmap_zstd_' || x)::VARCHAR v,
                            ('2024-01-01'::TIMESTAMP + ((x - 1) / 200) * 86_400_000_000L + ((x - 1) % 200) * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(400)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("INSERT INTO mmap_reuse_pq VALUES (9999, 'tail', '2024-01-10T00:00:00.000000Z')");
            execute("ALTER TABLE mmap_reuse_pq CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");

            // Second table with a completely different schema (5 columns: INT, DOUBLE, BOOLEAN, SYMBOL, TIMESTAMP)
            // to verify DecodeContext reuse across different column counts/types and mmap <-> ofExtents switches.
            execute("""
                    CREATE TABLE diff_schema_pq AS (
                        SELECT
                            x::INT i,
                            (x * 1.5)::DOUBLE d,
                            (x % 2 = 0)::BOOLEAN b,
                            ('sym_' || (x % 5))::SYMBOL s,
                            ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(200)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("INSERT INTO diff_schema_pq VALUES (0, 0.0, false, 'tail', '2024-01-10T00:00:00.000000Z')");
            execute("ALTER TABLE diff_schema_pq CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

            final String tableDirName = engine.verifyTableName("mmap_reuse_pq").getDirName();
            final java.nio.file.Path tableDir = java.nio.file.Path.of(root, tableDirName);
            final ObjList<java.nio.file.Path> parquetFiles = new ObjList<>(2);
            try (Stream<java.nio.file.Path> walk = Files.walk(tableDir)) {
                walk.filter(p -> p.getFileName().toString().equals(TableUtils.PARQUET_PARTITION_NAME))
                        .sorted()
                        .forEach(parquetFiles::add);
            }
            Assert.assertEquals(2, parquetFiles.size());

            // 1. ParquetPartitionDecoder.of(...) reuses DecodeContext across partitions, different
            //    schemas/types, mmap <-> ofExtents switches, and recovers cleanly after corrupt ZSTD.
            try (
                    ParquetPartitionDecoder decoder = new ParquetPartitionDecoder();
                    RowGroupBuffers buffers = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                    DirectIntList decodeCols = new DirectIntList(8, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                    Path pmPath = new Path()
            ) {
                decodeCols.add(0);
                decodeCols.add(ColumnType.LONG);
                long prevCtxPtr = 0;
                for (int p = 0; p < 2; p++) {
                    final java.nio.file.Path pqPath = parquetFiles.getQuick(p);
                    final java.nio.file.Path pmDiskPath = pqPath.resolveSibling(TableUtils.PARQUET_METADATA_FILE_NAME);
                    final byte[] pqBytes = Files.readAllBytes(pqPath);
                    final long pqBuf = Unsafe.malloc(pqBytes.length, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                    final ParquetFile pf = new ParquetFile(TestFilesFacadeImpl.INSTANCE);
                    try {
                        for (int i = 0; i < pqBytes.length; i++) {
                            Unsafe.putByte(pqBuf + i, pqBytes[i]);
                        }
                        pf.readMetadata(pmPath.of(pmDiskPath.toString()).$(), pqBytes.length);
                        decoder.of(pf.getMetadata(), pqBuf, pqBytes.length, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                        Assert.assertEquals(100, decoder.decodeRowGroup(buffers, decodeCols, 0, 0, 100));
                        final long ctxPtr = decoder.getDecodeContextPtr();
                        Assert.assertNotEquals(0L, ctxPtr);
                        if (p == 0) {
                            prevCtxPtr = ctxPtr;
                        } else {
                            Assert.assertEquals("of(ParquetMetaFileReader, ...) must reuse DecodeContext", prevCtxPtr, ctxPtr);
                        }
                        Assert.assertEquals(p * 200L + 1L, Unsafe.getLong(buffers.getChunkDataPtr(0)));
                        decoder.detachForReuse();
                    } finally {
                        Assert.assertNull(pf.close());
                        Unsafe.free(pqBuf, pqBytes.length, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                    }
                }

                // Switch SAME decoder from mmap of(...) to explicit-IO ofExtents(...) on a DIFFERENT schema!
                final IntList diffCols = new IntList();
                diffCols.add(0);
                diffCols.add(1);
                diffCols.add(2);
                diffCols.add(3);
                diffCols.add(4);
                try (
                        FileReadPool diffPool = new FileReadPool(TestFilesFacadeImpl.INSTANCE, 0);
                        TableReader diffMeta = getReader("diff_schema_pq");
                        FullPartitionFrameCursorFactory diffFrames = new FullPartitionFrameCursorFactory(
                                diffMeta.getTableToken(),
                                diffMeta.getMetadataVersion(),
                                TestUtils.tableDescriptor(diffMeta.getMetadata()),
                                PartitionFrameCursorFactory.ORDER_ASC,
                                null,
                                false
                        );
                        IoTableReader diffIo = new IoTableReader(configuration);
                        ChunkWindow diffWindow = new ChunkWindow();
                        ParquetDecodeProgress diffProgress = new ParquetDecodeProgress()
                ) {
                    final FileReadQueue diffQueue = diffPool.acquireQueue();
                    final AbstractPartitionFrameCursorFactory.Snapshot snap = new AbstractPartitionFrameCursorFactory.Snapshot();
                    diffFrames.setSnapshotColumns(diffCols, true);
                    diffFrames.setSnapshot(snap);
                    final TableReader tr = diffFrames.openReader(sqlExecutionContext, diffCols);
                    try {
                        diffIo.of(tr, diffCols, false, false, diffQueue);
                        final IoPartition part = diffIo.acquirePartition(0);
                        try {
                            part.checkFiles();
                            final ParquetMetaFileReader diffPm = part.getParquetFile().getMetadata();
                            decodeCols.clear();
                            decodeCols.add(0);
                            decodeCols.add(ColumnType.INT);
                            decodeCols.add(1);
                            decodeCols.add(ColumnType.DOUBLE);
                            decodeCols.add(2);
                            decodeCols.add(ColumnType.BOOLEAN);
                            final IntHashSet diffFileCols = new IntHashSet();
                            diffFileCols.add(0);
                            diffFileCols.add(1);
                            diffFileCols.add(2);
                            diffWindow.of(diffIo, diffQueue, null, w -> {
                            });
                            decoder.ofExtents(diffPm, diffPm.getParquetFileSize(), diffWindow.getExtentsAddress(), 7, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                            diffWindow.open(part, 0, diffFileCols);
                            readAllMissing(diffWindow, decoder, decodeCols, 0, 0, 100, diffProgress);
                            Assert.assertEquals(100, decoder.decodeRowGroup(buffers, decodeCols, 0, 0, 100));
                            Assert.assertEquals("switching mmap -> ofExtents with different schema must reuse DecodeContext", prevCtxPtr, decoder.getDecodeContextPtr());
                            Assert.assertEquals(1, Unsafe.getInt(buffers.getChunkDataPtr(0)));
                            Assert.assertEquals(1.5, Unsafe.getDouble(buffers.getChunkDataPtr(1)), 0.0);
                            Assert.assertEquals(0, Unsafe.getByte(buffers.getChunkDataPtr(2)));
                        } finally {
                            decoder.detachForReuse();
                            diffWindow.detachPartition();
                            part.release();
                        }
                        diffIo.clear();
                    } finally {
                        diffQueue.close();
                        tr.releaseFrameCursor();
                        Misc.free(snap);
                    }
                }

                // Corrupt ZSTD payload decode failure -> rebind to valid partition -> SAME DecodeContext recovers cleanly!
                decodeCols.clear();
                decodeCols.add(0);
                decodeCols.add(ColumnType.LONG);
                decodeCols.add(1);
                decodeCols.add(ColumnType.VARCHAR);
                final java.nio.file.Path validPq = parquetFiles.getQuick(0);
                final java.nio.file.Path validPm = validPq.resolveSibling(TableUtils.PARQUET_METADATA_FILE_NAME);
                final byte[] validBytes = Files.readAllBytes(validPq);
                final long corruptBuf = Unsafe.malloc(validBytes.length, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                final long cleanBuf = Unsafe.malloc(validBytes.length, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                final ParquetFile pfCorrupt = new ParquetFile(TestFilesFacadeImpl.INSTANCE);
                try {
                    for (int i = 0; i < validBytes.length; i++) {
                        Unsafe.putByte(cleanBuf + i, validBytes[i]);
                        Unsafe.putByte(corruptBuf + i, validBytes[i]);
                    }
                    pfCorrupt.readMetadata(pmPath.of(validPm.toString()).$(), validBytes.length);
                    final long chunkOff = pfCorrupt.getMetadata().getChunkOffset(0, 1);
                    final long chunkLen = pfCorrupt.getMetadata().getChunkSize(0, 1);
                    // Corrupt bytes inside the ZSTD-compressed VARCHAR column chunk payload (after page header).
                    for (long off = chunkOff + Math.min(24L, chunkLen / 2); off < chunkOff + chunkLen; off++) {
                        Unsafe.putByte(corruptBuf + off, (byte) ~Unsafe.getByte(corruptBuf + off));
                    }
                    decoder.of(pfCorrupt.getMetadata(), corruptBuf, validBytes.length, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                    Assert.assertThrows(CairoException.class, () -> decoder.decodeRowGroup(buffers, decodeCols, 0, 0, 100));
                    Assert.assertEquals("DecodeContext stays intact after decode failure", prevCtxPtr, decoder.getDecodeContextPtr());

                    // Rebind to valid data on the SAME decoder and verify exact recovery!
                    decoder.of(pfCorrupt.getMetadata(), cleanBuf, validBytes.length, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                    Assert.assertEquals(100, decoder.decodeRowGroup(buffers, decodeCols, 0, 0, 100));
                    Assert.assertEquals("DecodeContext reused cleanly after decode error", prevCtxPtr, decoder.getDecodeContextPtr());
                    Assert.assertEquals(1L, Unsafe.getLong(buffers.getChunkDataPtr(0)));
                    Assert.assertEquals(100L, Unsafe.getLong(buffers.getChunkDataPtr(0) + 99L * Long.BYTES));
                    decoder.detachForReuse();
                } finally {
                    Assert.assertNull(pfCorrupt.close());
                    Unsafe.free(corruptBuf, validBytes.length, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                    Unsafe.free(cleanBuf, validBytes.length, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                }

                Assert.assertThrows(
                        NullPointerException.class,
                        () -> decoder.of(null, 0, 0, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER)
                );
                Assert.assertEquals(0L, decoder.getDecodeContextPtr());
            }

            // 2. ParquetFileDecoder.detachForReuse() preserves DecodeContext, clears metadata names,
            //    and destroys DecodeContext cleanly on invalid ofExtents / of errors under -ea and -da.
            final java.nio.file.Path pq0 = parquetFiles.getQuick(0);
            try (
                    Path filePath = new Path().of(pq0.toString());
                    FileReadPool pool = new FileReadPool(TestFilesFacadeImpl.INSTANCE, 0);
                    ChunkWindow window = new ChunkWindow();
                    ParquetFileDecoder view = new ParquetFileDecoder();
                    ParquetFileDecoder closedSource = new ParquetFileDecoder();
                    RowGroupBuffers buffers = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                    DirectIntList decodeCols = new DirectIntList(2, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                    ParquetDecodeProgress progress = new ParquetDecodeProgress()
            ) {
                decodeCols.add(0);
                decodeCols.add(ColumnType.LONG);
                final IntHashSet fileCols = new IntHashSet();
                fileCols.add(0);
                final FileReadQueue queue = pool.acquireQueue();
                final IoParquetFile ioFile = new IoParquetFile(TestFilesFacadeImpl.INSTANCE, () -> {
                });
                try {
                    Assert.assertTrue(ioFile.open(filePath, false, null, null));
                    ioFile.checkOpen();
                    long firstCtx = 0;
                    for (int rg = 0; rg < 2; rg++) {
                        window.of(64L << 10, queue, null, w -> {
                        });
                        view.ofExtents(ioFile.getDecoder(), window.getExtentsAddress(), ioFile.getOpenId());
                        Assert.assertEquals(3, view.getColumnNameCountForTest());
                        window.open(ioFile, rg, fileCols);
                        progress.forget();
                        final long allocator = Unsafe.getNativeAllocator(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                        while (true) {
                            Assert.assertTrue(window.advance());
                            view.listMissing(allocator, decodeCols, rg, 0, 100, 0, 0, progress);
                            if (!window.readMissing()) {
                                break;
                            }
                        }
                        view.decodeRowGroup(buffers, decodeCols, rg, 0, 100);
                        final long ctxPtr = view.getDecodeContextPtr();
                        Assert.assertNotEquals(0L, ctxPtr);
                        if (rg == 0) {
                            firstCtx = ctxPtr;
                        } else {
                            Assert.assertEquals("ParquetFileDecoder.detachForReuse must preserve DecodeContext", firstCtx, ctxPtr);
                        }
                        Assert.assertEquals(rg * 100L + 1L, Unsafe.getLong(buffers.getChunkDataPtr(0)));
                        view.detachForReuse();
                        Assert.assertEquals(firstCtx, view.getDecodeContextPtr());
                        Assert.assertEquals("detachForReuse must clear DirectString columnNames", 0, view.getColumnNameCountForTest());
                    }

                    // Error paths on ofExtents() and of() must destroy retained DecodeContext cleanly under -ea and -da.
                    Assert.assertThrows(CairoException.class, () -> view.ofExtents(null, window.getExtentsAddress(), 0));
                    Assert.assertEquals(0L, view.getDecodeContextPtr());

                    // Re-allocate DecodeContext, then test closed source & null extentsAddr & of(null/closed).
                    view.ofExtents(ioFile.getDecoder(), window.getExtentsAddress(), ioFile.getOpenId());
                    view.decodeRowGroup(buffers, decodeCols, 1, 0, 100);
                    Assert.assertNotEquals(0L, view.getDecodeContextPtr());
                    Assert.assertThrows(CairoException.class, () -> view.ofExtents(closedSource, window.getExtentsAddress(), 0));
                    Assert.assertEquals(0L, view.getDecodeContextPtr());

                    view.ofExtents(ioFile.getDecoder(), window.getExtentsAddress(), ioFile.getOpenId());
                    view.decodeRowGroup(buffers, decodeCols, 1, 0, 100);
                    Assert.assertNotEquals(0L, view.getDecodeContextPtr());
                    Assert.assertThrows(CairoException.class, () -> view.ofExtents(ioFile.getDecoder(), 0L, 0));
                    Assert.assertEquals(0L, view.getDecodeContextPtr());

                    view.ofExtents(ioFile.getDecoder(), window.getExtentsAddress(), ioFile.getOpenId());
                    view.decodeRowGroup(buffers, decodeCols, 1, 0, 100);
                    Assert.assertNotEquals(0L, view.getDecodeContextPtr());
                    Assert.assertThrows(CairoException.class, () -> view.of(closedSource));
                    Assert.assertEquals(0L, view.getDecodeContextPtr());
                    Assert.assertThrows(CairoException.class, () -> view.of((ParquetFileDecoder) null));
                    Assert.assertEquals(0L, view.getDecodeContextPtr());
                } finally {
                    view.close();
                    Assert.assertEquals(0L, view.getDecodeContextPtr());
                    window.detachPartition();
                    ioFile.release();
                    ioFile.closePath();
                    queue.close();
                }
            }
        });
    }

    @Test
    public void testConcurrentSharedNativeReaderWithActiveEvictionAndDdlInvalidation() throws Exception {
        if (Os.isWindows()) {
            return;
        }
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "zstd");
            execute("""
                    CREATE TABLE conc_pq AS (
                        SELECT
                            x::LONG id,
                            ('conc_val_' || x)::VARCHAR v,
                            ('2024-01-01'::TIMESTAMP + ((x - 1) / 200) * 86_400_000_000L + ((x - 1) % 200) * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(800)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("INSERT INTO conc_pq VALUES (0, 'tail', '2024-01-10T00:00:00.000000Z')");
            execute("ALTER TABLE conc_pq CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02', '2024-01-03', '2024-01-04'");

            final String tableDirName = engine.verifyTableName("conc_pq").getDirName();
            final IntList cols = new IntList();
            cols.add(0);
            cols.add(1);
            cols.add(2);

            // Tiny byte cap (forces constant LRU eviction while concurrent workers actively decode
            // row groups using shared Arc<JniParquetMetaReader> pointers with separate DecodeContexts!).
            final AtomicLong clockUs = new AtomicLong(1_000_000L);
            try (
                    IoFdCache tinyCache = new IoFdCache(2, 16L << 10, clockUs::get, 5_000L);
                    FileReadPool pool = new FileReadPool(TestFilesFacadeImpl.INSTANCE, 0, tinyCache)
            ) {
                final int readerThreads = 6;
                final int iterations = 25;
                final CountDownLatch start = new CountDownLatch(1);
                final CountDownLatch readersDone = new CountDownLatch(readerThreads);
                final AtomicBoolean stopEvictor = new AtomicBoolean(false);
                final AtomicReference<Throwable> failure = new AtomicReference<>();
                final ObjList<Thread> workers = new ObjList<>(readerThreads + 1);

                for (int t = 0; t < readerThreads; t++) {
                    final int tid = t;
                    final Thread worker = new Thread(() -> {
                        final IntList localCols = new IntList();
                        localCols.add(0);
                        localCols.add(1);
                        localCols.add(2);
                        final IntHashSet fileCols = new IntHashSet();
                        fileCols.add(0);
                        fileCols.add(1);
                        final FileReadQueue queue = pool.acquireQueue();
                        try (
                                SqlExecutionContextImpl localCtx = new SqlExecutionContextImpl(engine, 1)
                                        .with(sqlExecutionContext.getSecurityContext());
                                TableReader metaReader = getReader("conc_pq");
                                FullPartitionFrameCursorFactory frames = new FullPartitionFrameCursorFactory(
                                        metaReader.getTableToken(),
                                        metaReader.getMetadataVersion(),
                                        TestUtils.tableDescriptor(metaReader.getMetadata()),
                                        PartitionFrameCursorFactory.ORDER_ASC,
                                        null,
                                        false
                                );
                                IoTableReader localIo = new IoTableReader(configuration);
                                ChunkWindow window = new ChunkWindow();
                                ParquetPartitionDecoder dec = new ParquetPartitionDecoder();
                                RowGroupBuffers bufs = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                                DirectIntList decCols = new DirectIntList(4, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                                DirectLongList emptyFilters = new DirectLongList(0, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                                ParquetDecodeProgress progress = new ParquetDecodeProgress()
                        ) {
                            decCols.add(0);
                            decCols.add(ColumnType.LONG);
                            decCols.add(1);
                            decCols.add(ColumnType.VARCHAR);
                            final AbstractPartitionFrameCursorFactory.Snapshot snapshot = new AbstractPartitionFrameCursorFactory.Snapshot();
                            frames.setSnapshotColumns(localCols, true);
                            frames.setSnapshot(snapshot);
                            final TableReader tr = frames.openReader(localCtx, localCols);
                            try {
                                localIo.setFdCache(tinyCache);
                                localIo.of(tr, localCols, false, false, queue);
                                Assert.assertTrue(start.await(10, TimeUnit.SECONDS));
                                for (int iter = 0; iter < iterations; iter++) {
                                    final int partIdx = (tid + iter) & 3;
                                    final long expectedSum = 200L * ((partIdx * 200L + 1L) + (partIdx * 200L + 200L)) / 2L;
                                    final IoPartition p = localIo.acquirePartition(partIdx);
                                    try {
                                        p.checkFiles();
                                        final ParquetMetaFileReader pm = p.getParquetFile().getMetadata();
                                        long actualSum = 0;
                                        for (int rg = 0, rgs = pm.getRowGroupCount(); rg < rgs; rg++) {
                                            Assert.assertFalse(pm.canSkipRowGroup(rg, emptyFilters, 0));
                                            window.of(localIo, queue, null, w -> {
                                            });
                                            dec.ofExtents(pm, pm.getParquetFileSize(), window.getExtentsAddress(), partIdx, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                                            window.open(p, rg, fileCols);
                                            final int rgRows = (int) pm.getRowGroupSize(rg);
                                            readAllMissing(window, dec, decCols, rg, 0, rgRows, progress);
                                            Assert.assertEquals(rgRows, dec.decodeRowGroup(bufs, decCols, rg, 0, rgRows));
                                            final long ptr = bufs.getChunkDataPtr(0);
                                            for (int r = 0; r < rgRows; r++) {
                                                actualSum += Unsafe.getLong(ptr + (long) r * Long.BYTES);
                                            }
                                            dec.detachForReuse();
                                        }
                                        Assert.assertEquals("sum mismatch on part " + partIdx, expectedSum, actualSum);
                                    } finally {
                                        dec.detachForReuse();
                                        window.detachPartition();
                                        p.release();
                                    }
                                }
                                localIo.clear();
                            } finally {
                                tr.releaseFrameCursor();
                                Misc.free(snapshot);
                            }
                        } catch (Throwable th) {
                            failure.compareAndSet(null, th);
                        } finally {
                            queue.close();
                            Path.clearThreadLocals();
                            readersDone.countDown();
                        }
                    }, "shared-meta-reader-" + tid);
                    workers.add(worker);
                    worker.start();
                }

                // Concurrent evictor driving evictTable + TTL releaseInactive while readers hold & decode!
                final Thread evictor = new Thread(() -> {
                    try {
                        Assert.assertTrue(start.await(10, TimeUnit.SECONDS));
                        int step = 0;
                        while (!stopEvictor.get()) {
                            if ((step++ & 1) == 0) {
                                tinyCache.evictTable(tableDirName);
                            } else {
                                clockUs.addAndGet(10_000_000L);
                                tinyCache.releaseInactive();
                            }
                            Thread.yield();
                        }
                    } catch (Throwable th) {
                        failure.compareAndSet(null, th);
                    } finally {
                        Path.clearThreadLocals();
                    }
                }, "shared-meta-evictor");
                workers.add(evictor);
                evictor.start();

                start.countDown();
                Assert.assertTrue("concurrent readers timed out", readersDone.await(30, TimeUnit.SECONDS));
                stopEvictor.set(true);
                for (int i = 0, n = workers.size(); i < n; i++) {
                    workers.getQuick(i).join(10_000);
                }
                if (failure.get() != null) {
                    throw new AssertionError("concurrent shared Arc nativeReaderPtr stress failed", failure.get());
                }
            }

            // Verify DDL (DROP PARTITION, ALTER TABLE ADD COLUMN, TRUNCATE) under BATCH io mode
            // invalidates cached _pm entries cleanly with exact SQL results and zero leaks.
            final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
                assertQuery("SELECT count() c, sum(id) s FROM conc_pq").noLeakCheck().noRandomAccess().expectSize().returns("c\ts\n801\t320400\n");

                execute("ALTER TABLE conc_pq DROP PARTITION LIST '2024-01-01'");
                assertQuery("SELECT count() c, sum(id) s FROM conc_pq").noLeakCheck().noRandomAccess().expectSize().returns("c\ts\n601\t300300\n");

                execute("ALTER TABLE conc_pq ADD COLUMN extra INT");
                assertQuery("SELECT count() c, count(extra) e FROM conc_pq").noLeakCheck().noRandomAccess().expectSize().returns("c\te\n601\t0\n");

                execute("TRUNCATE TABLE conc_pq");
                assertQuery("SELECT count() c FROM conc_pq").noLeakCheck().noRandomAccess().expectSize().returns("c\n0\n");
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                sqlExecutionContext.setQueryEngine(prevEngine);
            }
        });
    }

    @Test
    public void testAsyncFileWindowHandOffWithActiveIoFdCacheEviction() throws Exception {
        final ConcurrentHashMap<Long, Boolean> parquetDataFds = new ConcurrentHashMap<>();
        final AtomicBoolean isHolding = new AtomicBoolean(false);
        final AtomicBoolean hasEntered = new AtomicBoolean(false);
        final CountDownLatch readEntered = new CountDownLatch(1);
        final CountDownLatch allowReadFinish = new CountDownLatch(1);
        final FilesFacade heldReadFf = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                parquetDataFds.remove(fd);
                return super.close(fd);
            }

            @Override
            public boolean isCachingSafe() {
                return true;
            }

            @Override
            public long openRO(LPSZ name) {
                final long fd = super.openRO(name);
                if (fd >= 0 && Utf8s.endsWithAscii(name, TableUtils.PARQUET_PARTITION_NAME)) {
                    parquetDataFds.put(fd, Boolean.TRUE);
                }
                return fd;
            }

            @Override
            public long openRONoCache(LPSZ name) {
                final long fd = super.openRONoCache(name);
                if (fd >= 0 && Utf8s.endsWithAscii(name, TableUtils.PARQUET_PARTITION_NAME)) {
                    parquetDataFds.put(fd, Boolean.TRUE);
                }
                return fd;
            }

            @Override
            public long read(long fd, long buf, long len, long offset) {
                if (isHolding.get() && parquetDataFds.containsKey(fd) && hasEntered.compareAndSet(false, true)) {
                    readEntered.countDown();
                    try {
                        allowReadFinish.await(30, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                return super.read(fd, buf, len, offset);
            }
        };

        assertMemoryLeak(heldReadFf, () -> {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "zstd");
            execute("""
                    CREATE TABLE handoff_pq AS (
                        SELECT
                            x::LONG id,
                            ('handoff_zstd_payload_' || x)::VARCHAR v,
                            ('2024-01-01'::TIMESTAMP + ((x - 1) / 300) * 86_400_000_000L + ((x - 1) % 300) * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(900)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("INSERT INTO handoff_pq VALUES (0, 'tail', '2024-01-10T00:00:00.000000Z')");
            execute("ALTER TABLE handoff_pq CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02', '2024-01-03'");
            execute("ALTER TABLE handoff_pq DROP PARTITION LIST '2024-01-10'");

            final String tableDirName = engine.verifyTableName("handoff_pq").getDirName();
            final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
            final FileReadPool pool = engine.getFileReadPool();
            final Object settleLock = new Object();
            final int[] handOffAndSettle = new int[2];
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            try (SqlExecutionContextImpl cancellable = new SqlExecutionContextImpl(engine, 2)
                    .with(sqlExecutionContext.getSecurityContext(), null, null, -1, breaker)) {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                cancellable.setQueryEngine(QueryEngine.BATCH);
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");

                // Warm IoFdCache with shared Arc<JniParquetMetaReader> prototypes first.
                assertQuery("SELECT count() c, sum(id) s FROM handoff_pq")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("c\ts\n900\t405450\n");

                pool.setReleaseObserver(new FileWindow.ReleaseObserver() {
                    @Override
                    public void onHandOff(FileWindow window) {
                        synchronized (settleLock) {
                            handOffAndSettle[0]++;
                        }
                    }

                    @Override
                    public void onSettled(FileWindow window) {
                        synchronized (settleLock) {
                            handOffAndSettle[1]++;
                            settleLock.notifyAll();
                        }
                    }
                });

                // Block the first data.parquet chunk read on a FileReadPool worker and cancel the query
                // so ChunkStorage.letGo() hands off the window while reads are in flight.
                isHolding.set(true);
                final Thread canceller = new Thread(() -> {
                    try {
                        Assert.assertTrue("timed out waiting for data.parquet read to block", readEntered.await(15, TimeUnit.SECONDS));
                        breaker.cancel();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }, "handoff-canceller");
                canceller.start();
                try (RecordCursorFactory factory = select("SELECT id, v FROM handoff_pq ORDER BY v DESC", cancellable)) {
                    final RecordCursor cursor = factory.getCursor(cancellable);
                    try {
                        final CairoException err = Assert.assertThrows(CairoException.class, () -> {
                            while (cursor.hasNext()) {
                                Assert.assertNotNull(cursor.getRecord());
                            }
                        });
                        Assert.assertTrue("expected cancellation error", err.isCancellation());
                    } finally {
                        // Close the cursor while the read is STILL held in FileReadPool -> triggers async hand-off.
                        cursor.close();
                    }
                    // At least one ChunkWindow is now handed off to in-flight reads.
                    synchronized (settleLock) {
                        Assert.assertTrue("expected async FileWindow hand-off", handOffAndSettle[0] > 0);
                        Assert.assertTrue("handed-off window must still be in flight before release", handOffAndSettle[1] < handOffAndSettle[0]);
                    }

                    // Evict IoFdCache completely BEFORE FileWindow.settle() runs!
                    // FileWindow.settle() will free IoPartition's _pm buffer BEFORE calling ChunkStorage.onReadsSettled().
                    // Because ChunkStorage.onBeforeLetGo() detached PartitionDecoder BEFORE hand-off, no UAF occurs.
                    engine.getIoFdCache().evictTable(tableDirName);
                    engine.getIoFdCache().clear();
                    Assert.assertEquals(0, engine.getIoFdCache().getParquetMetaSize());
                } finally {
                    isHolding.set(false);
                    allowReadFinish.countDown();
                    canceller.join(10_000);
                }

                // Wait deterministically for all handed-off windows to finish settling.
                synchronized (settleLock) {
                    final long deadline = System.currentTimeMillis() + 15_000L;
                    while (handOffAndSettle[1] < handOffAndSettle[0]) {
                        final long left = deadline - System.currentTimeMillis();
                        Assert.assertTrue("handed-off windows failed to settle", left > 0);
                        settleLock.wait(left);
                    }
                    Assert.assertEquals("all handed-off windows must settle", handOffAndSettle[0], handOffAndSettle[1]);
                }
                breaker.reset();

                // Verify table and engine remain completely healthy after async hand-off + eviction.
                assertQuery("SELECT count() c, sum(id) s FROM handoff_pq")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("c\ts\n900\t405450\n");
            } finally {
                pool.setReleaseObserver(null);
                isHolding.set(false);
                allowReadFinish.countDown();
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                sqlExecutionContext.setQueryEngine(prevEngine);
            }
        });
    }

    private static void readAllMissing(
            ChunkWindow chunkWindow,
            ParquetPartitionDecoder decoder,
            DirectIntList decodeCols,
            int rg,
            int rowLo,
            int rowHi,
            ParquetDecodeProgress progress
    ) {
        final long allocator = Unsafe.getNativeAllocator(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
        progress.forget();
        while (true) {
            Assert.assertTrue("inline pool must settle reads synchronously", chunkWindow.advance());
            decoder.listMissing(allocator, decodeCols, rg, rowLo, rowHi, 0, 0, progress);
            if (!chunkWindow.readMissing()) {
                return;
            }
        }
    }

    private void createWideParquetFile(
            String tableName,
            String fileName,
            int colCount,
            int totalRows,
            int rowsPerRg,
            int pageSize,
            boolean isStatisticsEnabled
    ) throws Exception {
        final StringBuilder ddl = new StringBuilder("CREATE TABLE ").append(tableName).append(" (");
        for (int c = 0; c < colCount; c++) {
            if (c > 0) {
                ddl.append(", ");
            }
            ddl.append("c").append(c).append(" LONG");
        }
        if (isStatisticsEnabled) {
            ddl.append(", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        } else {
            ddl.append(')');
        }
        execute(ddl.toString());

        final StringBuilder ins = new StringBuilder("INSERT INTO ").append(tableName).append(" SELECT ");
        for (int c = 0; c < colCount; c++) {
            if (c > 0) {
                ins.append(", ");
            }
            ins.append("x + ").append(c);
        }
        if (isStatisticsEnabled) {
            ins.append(", ('2024-01-01'::TIMESTAMP + x * 1_000L)::TIMESTAMP");
        }
        ins.append(" FROM long_sequence(").append(totalRows).append(')');
        execute(ins.toString());

        try (
                Path outPath = new Path().of(root).concat(fileName);
                TableReader reader = getReader(tableName);
                PartitionDescriptor descriptor = new PartitionDescriptor()
        ) {
            PartitionEncoder.populateFromTableReader(reader, descriptor, 0);
            PartitionEncoder.encodeWithOptions(
                    descriptor,
                    outPath,
                    ParquetCompression.packCompressionCodecLevel(ParquetCompression.COMPRESSION_UNCOMPRESSED, 0),
                    isStatisticsEnabled,
                    false,
                    rowsPerRg,
                    pageSize,
                    ParquetVersion.PARQUET_VERSION_V1,
                    0.0
            );
        }
    }

    /**
     * Rewrites a Parquet file's Thrift Compact {@code FileMetaData} omitting {@code ColumnChunk}
     * Page Index fields (4..7: {@code offset_index_offset/length}, {@code column_index_offset/length}),
     * keeping all data pages at their original offsets so {@code hasPageIndex()} is {@code false}.
     */
    private static byte[] stripPageIndexFromParquet(byte[] fileBytes) {
        final int footerLen = ByteBuffer.wrap(fileBytes, fileBytes.length - 8, 4)
                .order(ByteOrder.LITTLE_ENDIAN)
                .getInt();
        final int footerStart = fileBytes.length - 8 - footerLen;
        final int footerEnd = fileBytes.length - 8;
        final ThriftCursor cur = new ThriftCursor(fileBytes, footerStart, footerEnd);
        final ByteArrayOutputStream stripped = new ByteArrayOutputStream(footerLen);
        int lastId = 0;
        while (true) {
            final int fieldStart = cur.pos;
            final int[] fh = cur.readFieldHeader(lastId);
            if (fh[1] == 0) {
                stripped.write(0);
                break;
            }
            lastId = fh[0];
            if (fh[0] == 4 && fh[1] == 9) { // FileMetaData.row_groups: list<RowGroup>
                final int listHeaderStart = cur.pos;
                final int[] rgList = cur.readListHeader();
                stripped.write(fileBytes, fieldStart, cur.pos - fieldStart);
                Assert.assertEquals(12, rgList[0]);
                for (int rg = 0; rg < rgList[1]; rg++) {
                    int rgLast = 0;
                    while (true) {
                        final int rgFieldStart = cur.pos;
                        final int[] rgFh = cur.readFieldHeader(rgLast);
                        if (rgFh[1] == 0) {
                            stripped.write(0);
                            break;
                        }
                        rgLast = rgFh[0];
                        if (rgFh[0] == 1 && rgFh[1] == 9) { // RowGroup.columns: list<ColumnChunk>
                            final int[] colList = cur.readListHeader();
                            stripped.write(fileBytes, rgFieldStart, cur.pos - rgFieldStart);
                            Assert.assertEquals(12, colList[0]);
                            for (int c = 0; c < colList[1]; c++) {
                                int colLast = 0;
                                int prevEmitted = 0;
                                while (true) {
                                    final int[] colFh = cur.readFieldHeader(colLast);
                                    if (colFh[1] == 0) {
                                        stripped.write(0);
                                        break;
                                    }
                                    colLast = colFh[0];
                                    final int valStart = cur.pos;
                                    cur.skipValue(colFh[1]);
                                    final int valEnd = cur.pos;
                                    if (colFh[0] >= 4 && colFh[0] <= 7) {
                                        continue;
                                    }
                                    writeThriftFieldHeader(stripped, colFh[0], prevEmitted, colFh[1]);
                                    stripped.write(fileBytes, valStart, valEnd - valStart);
                                    prevEmitted = colFh[0];
                                }
                            }
                        } else {
                            cur.skipValue(rgFh[1]);
                            stripped.write(fileBytes, rgFieldStart, cur.pos - rgFieldStart);
                        }
                    }
                }
                Assert.assertTrue(listHeaderStart < cur.pos);
            } else {
                cur.skipValue(fh[1]);
                stripped.write(fileBytes, fieldStart, cur.pos - fieldStart);
            }
        }
        final byte[] newFooter = stripped.toByteArray();
        final byte[] out = new byte[footerStart + newFooter.length + 8];
        System.arraycopy(fileBytes, 0, out, 0, footerStart);
        System.arraycopy(newFooter, 0, out, footerStart, newFooter.length);
        ByteBuffer.wrap(out, footerStart + newFooter.length, 4).order(ByteOrder.LITTLE_ENDIAN).putInt(newFooter.length);
        out[out.length - 4] = 'P';
        out[out.length - 3] = 'A';
        out[out.length - 2] = 'R';
        out[out.length - 1] = '1';
        return out;
    }

    private static void writeThriftFieldHeader(ByteArrayOutputStream out, int fieldId, int prevId, int type) {
        final int delta = fieldId - prevId;
        if (delta > 0 && delta <= 15) {
            out.write((delta << 4) | (type & 0x0F));
        } else {
            out.write(type & 0x0F);
            long zz = ((long) fieldId << 1) ^ ((long) fieldId >> 63);
            while ((zz & ~0x7FL) != 0) {
                out.write((int) ((zz & 0x7FL) | 0x80L));
                zz >>>= 7;
            }
            out.write((int) (zz & 0x7FL));
        }
    }

    private static final class ThriftCursor {
        private final byte[] buf;
        private final int end;
        private int pos;

        private ThriftCursor(byte[] buf, int start, int end) {
            this.buf = buf;
            this.pos = start;
            this.end = end;
        }

        private int[] readFieldHeader(int lastId) {
            final int b = readU8();
            if (b == 0) {
                return new int[]{0, 0};
            }
            final int delta = (b >>> 4) & 0x0F;
            final int type = b & 0x0F;
            final int id = delta == 0 ? (int) readZigZag() : lastId + delta;
            return new int[]{id, type};
        }

        private int[] readListHeader() {
            final int b = readU8();
            int size = (b >>> 4) & 0x0F;
            final int elemType = b & 0x0F;
            if (size == 15) {
                size = (int) readVarint();
            }
            return new int[]{elemType, size};
        }

        private int readU8() {
            Assert.assertTrue("unexpected EOF in Thrift footer", pos < end);
            return buf[pos++] & 0xFF;
        }

        private long readVarint() {
            long result = 0;
            int shift = 0;
            while (true) {
                final int b = readU8();
                result |= (long) (b & 0x7F) << shift;
                if ((b & 0x80) == 0) {
                    return result;
                }
                shift += 7;
            }
        }

        private long readZigZag() {
            final long n = readVarint();
            return (n >>> 1) ^ -(n & 1L);
        }

        private void skipValue(int type) {
            switch (type) {
                case 1, 2 -> {
                    // compact bool true/false carries value in field header
                }
                case 3 -> pos += 1;
                case 4, 5, 6 -> readVarint();
                case 7 -> pos += 8;
                case 8 -> {
                    final int len = (int) readVarint();
                    pos += len;
                }
                case 9, 10 -> {
                    final int[] lh = readListHeader();
                    for (int i = 0; i < lh[1]; i++) {
                        if (lh[0] == 1 || lh[0] == 2) {
                            pos += 1;
                        } else {
                            skipValue(lh[0]);
                        }
                    }
                }
                case 11 -> {
                    final int len = (int) readVarint();
                    if (len > 0) {
                        final int kv = readU8();
                        final int kt = (kv >>> 4) & 0x0F;
                        final int vt = kv & 0x0F;
                        for (int i = 0; i < len; i++) {
                            skipValue(kt);
                            skipValue(vt);
                        }
                    }
                }
                case 12 -> {
                    int last = 0;
                    while (true) {
                        final int[] fh = readFieldHeader(last);
                        if (fh[1] == 0) {
                            break;
                        }
                        last = fh[0];
                        skipValue(fh[1]);
                    }
                }
                default -> throw new AssertionError("unexpected Thrift compact type: " + type);
            }
        }
    }
}
