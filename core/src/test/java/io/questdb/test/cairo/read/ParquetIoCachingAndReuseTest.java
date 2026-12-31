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
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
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

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.attribute.FileTime;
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
            createWideParquetFile("wide_tail_src", fileName, colCount, totalRows, rowsPerRg);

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

                // 3. Cap boundary (both 0 and smaller than PageIndex span) and metadata-only readFooter
                //    (outTailMeta == null) behave cleanly without leaks.
                try (ParquetFileDecoder footerOnly = new ParquetFileDecoder()) {
                    IoParquetFile.readFooterOnly(TestFilesFacadeImpl.INSTANCE, filePath.$(), false, footerOnly);
                    Assert.assertEquals(rgCount, footerOnly.metadata().getRowGroupCount());
                    Assert.assertTrue(footerOnly.hasPageIndex());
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
            }

            // 5. End-to-end SQL queries across BATCH (mmap, io, direct_io) and LEGACY return identical
            //    exact results on both full scan and page-pruned filtered + ORDER BY LIMIT queries.
            final String fullSql = "SELECT count() c, sum(c0) s0 FROM read_parquet('" + fileName + "')";
            final String fullExpected = "c\ts0\n" + totalRows + "\t" + expectedSumC0 + "\n";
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
                        final StringSink sink = new StringSink();
                        printSql(fullSql, sink);
                        TestUtils.assertEquals(qe + "/" + mode + " full", fullExpected, sink);

                        sink.clear();
                        printSql(filteredSql, sink);
                        TestUtils.assertEquals(qe + "/" + mode + " filtered", filteredExpected, sink);

                        sink.clear();
                        printSql(topKSql, sink);
                        TestUtils.assertEquals(qe + "/" + mode + " topK", topKExpected, sink);
                    }
                }
            } finally {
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

                // Fault injection on cold miss: read fails cleanly, leaks nothing, publishes nothing.
                fdCache.clear();
                failPmRead.set(true);
                try {
                    Assert.assertThrows(CairoException.class, () -> pf.readMetadata(partPath, firstPqSize, 0, fdCache, tableDirName, statBuf));
                    Assert.assertEquals(0, fdCache.getParquetMetaSize());
                } finally {
                    failPmRead.set(false);
                    Assert.assertNull(pf.close());
                }

                // Recovery after fault succeeds cleanly.
                try {
                    pf.readMetadata(partPath, firstPqSize, 0, fdCache, tableDirName, statBuf);
                    Assert.assertEquals(200L, pf.getMetadata().getPartitionRowCount());
                } finally {
                    Assert.assertNull(pf.close());
                }
            } finally {
                Unsafe.free(statBuf, ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_DEFAULT);
            }

            // 2. End-to-end ORDER BY ... LIMIT query exercising IoRetainedRows.bind() through CairoEngine's IoFdCache.
            final String topKSql = "SELECT id, wide_v FROM retained_pq ORDER BY id DESC LIMIT 5";
            final StringBuilder expectedTopK = new StringBuilder("id\twide_v\n");
            for (int id = 1200; id >= 1196; id--) {
                expectedTopK.append(id)
                        .append("\twide_payload_0123456789abcdef_0123456789abcdef_0123456789abcdef_0123456789abcdef_0123456789abcdef_")
                        .append(id)
                        .append('\n');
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
            } finally {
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

            final String tableDirName = engine.verifyTableName("mmap_reuse_pq").getDirName();
            final java.nio.file.Path tableDir = java.nio.file.Path.of(root, tableDirName);
            final ObjList<java.nio.file.Path> parquetFiles = new ObjList<>(2);
            try (Stream<java.nio.file.Path> walk = Files.walk(tableDir)) {
                walk.filter(p -> p.getFileName().toString().equals(TableUtils.PARQUET_PARTITION_NAME))
                        .sorted()
                        .forEach(parquetFiles::add);
            }
            Assert.assertEquals(2, parquetFiles.size());

            // 1. ParquetPartitionDecoder.of(ParquetMetaFileReader, ...) reuses DecodeContext across partitions.
            try (
                    ParquetPartitionDecoder decoder = new ParquetPartitionDecoder();
                    RowGroupBuffers buffers = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                    DirectIntList decodeCols = new DirectIntList(4, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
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
                Assert.assertThrows(
                        NullPointerException.class,
                        () -> decoder.of(null, 0, 0, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER)
                );
                Assert.assertEquals(0L, decoder.getDecodeContextPtr());
            }

            // 2. ParquetFileDecoder.detachForReuse() preserves DecodeContext across ofExtents rebinds.
            final java.nio.file.Path pq0 = parquetFiles.getQuick(0);
            try (
                    Path filePath = new Path().of(pq0.toString());
                    FileReadPool pool = new FileReadPool(TestFilesFacadeImpl.INSTANCE, 0);
                    ChunkWindow window = new ChunkWindow();
                    ParquetFileDecoder view = new ParquetFileDecoder();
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
                    }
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
                final StringSink sink = new StringSink();
                printSql("SELECT count() c, sum(id) s FROM conc_pq", sink);
                TestUtils.assertEquals("c\ts\n801\t320400\n", sink);

                execute("ALTER TABLE conc_pq DROP PARTITION LIST '2024-01-01'");
                sink.clear();
                printSql("SELECT count() c, sum(id) s FROM conc_pq", sink);
                TestUtils.assertEquals("c\ts\n601\t300300\n", sink);

                execute("ALTER TABLE conc_pq ADD COLUMN extra INT");
                sink.clear();
                printSql("SELECT count() c, count(extra) e FROM conc_pq", sink);
                TestUtils.assertEquals("c\te\n601\t0\n", sink);

                execute("TRUNCATE TABLE conc_pq");
                sink.clear();
                printSql("SELECT count() c FROM conc_pq", sink);
                TestUtils.assertEquals("c\n0\n", sink);
            } finally {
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
            int rowsPerRg
    ) throws Exception {
        final StringBuilder ddl = new StringBuilder("CREATE TABLE ").append(tableName).append(" (");
        for (int c = 0; c < colCount; c++) {
            ddl.append("c").append(c).append(" LONG, ");
        }
        ddl.append("ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute(ddl.toString());

        final StringBuilder ins = new StringBuilder("INSERT INTO ").append(tableName).append(" SELECT ");
        for (int c = 0; c < colCount; c++) {
            ins.append("x + ").append(c).append(", ");
        }
        ins.append("('2024-01-01'::TIMESTAMP + x * 1_000L)::TIMESTAMP FROM long_sequence(").append(totalRows).append(')');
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
                    true,
                    false,
                    rowsPerRg,
                    1024,
                    ParquetVersion.PARQUET_VERSION_V1,
                    0.0
            );
        }
    }
}
