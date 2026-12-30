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
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.engine.functions.table.ParquetFooterCache;
import io.questdb.griffin.engine.table.ParquetRowGroupFilter;
import io.questdb.std.FilesFacade;
import io.questdb.std.Os;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * End-to-end hardening and performance tests covering:
 * <ul>
 *   <li>P0-10: Maximum Parquet schema nesting depth enforcement without stack overflow.</li>
 *   <li>P0-11: Corrupt short row-group row count validation across full scan, negative LIMIT, and WHERE.</li>
 *   <li>P0-16b: Zero-mmap external {@code read_parquet()} truncation and overwrite safety.</li>
 *   <li>P1-35 / L1: {@code read_mode(io)} / {@code direct_io} wide Top-K late materialization and bar pruning.</li>
 *   <li>M1 / M3: {@code IoParquetFile} footer cache hits/invalidation and tiny row-group page index fast paths.</li>
 * </ul>
 */
public class ParquetHardeningRound2Test extends AbstractBatchEngineTest {
    private static final String[] BATCH_MODES = {"mmap", "io", "direct_io"};

    @Override
    @After
    public void tearDown() throws Exception {
        ParquetFooterCache.setMaxSnapshotFileBytesForTest(ParquetFooterCache.DEFAULT_MAX_SNAPSHOT_FILE_BYTES);
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_READ_PARQUET_ENABLED, "true");
        super.tearDown();
    }

    @Test
    public void testCorruptShortRowGroupFailsCleanlyAcrossAllModes() throws Exception {
        runParallel(2, (eng, compiler, ctx) -> {
            if (inputRoot == null) {
                inputRoot = temp.newFolder().getAbsolutePath();
            }

            // Variant A: column_meta.num_values (4) < row_group.num_rows (50)
            final String shortMetaFile = "p0_11_short_meta.parquet";
            Files.write(Path.of(inputRoot, shortMetaFile), buildShortRowGroupParquet(4, 50, 4));

            // Variant B: column_meta.num_values forged to 50 while DataPage only holds 4 rows
            final String shortPageFile = "p0_11_short_page.parquet";
            Files.write(Path.of(inputRoot, shortPageFile), buildShortRowGroupParquet(4, 50, 50));

            // Valid companion file to confirm engine stays healthy after rejections
            eng.execute("CREATE TABLE p0_11_ok AS (SELECT x::INT x FROM long_sequence(10))", ctx);
            writeParquet(eng, "p0_11_ok", "p0_11_ok.parquet", 0);

            for (String file : new String[]{shortMetaFile, shortPageFile}) {
                final String[] queries = {
                        "SELECT * FROM read_parquet('" + file + "')",
                        "SELECT * FROM read_parquet('" + file + "') LIMIT -3",
                        "SELECT * FROM read_parquet('" + file + "') WHERE x = 5"
                };
                for (String sql : queries) {
                    assertQueryFailsAcrossAllEnginesAndModes(compiler, ctx, sql, null);
                }
            }

            // Engine and footer cache remain healthy for valid files after corrupt rejections
            final StringSink okOut = new StringSink();
            ctx.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("SELECT sum(x) s FROM read_parquet('p0_11_ok.parquet')", ctx).getRecordCursorFactory()) {
                printCursor(factory, ctx, okOut);
            }
            TestUtils.assertEquals("s\n55\n", okOut);
        });
    }

    @Test
    public void testDeeplyNestedSchemaFailsCleanlyWithoutStackOverflow() throws Exception {
        runParallel(2, (eng, compiler, ctx) -> {
            if (inputRoot == null) {
                inputRoot = temp.newFolder().getAbsolutePath();
            }

            final String hostileFile = "p0_10_nested_2500.parquet";
            final byte[] hostileBytes = buildDeeplyNestedSchemaParquet(2_500);
            Files.write(Path.of(inputRoot, hostileFile), hostileBytes);

            final String sql = "SELECT * FROM read_parquet('" + hostileFile + "')";
            assertQueryFailsAcrossAllEnginesAndModes(compiler, ctx, sql, "nesting depth");

            // Confirm engine still reads normal Parquet files after rejecting hostile schema
            eng.execute("CREATE TABLE p0_10_ok AS (SELECT x::INT id FROM long_sequence(500))", ctx);
            writeParquet(eng, "p0_10_ok", "p0_10_ok.parquet", 100);
            final StringSink okOut = new StringSink();
            ctx.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("SELECT sum(id) s FROM read_parquet('p0_10_ok.parquet')", ctx).getRecordCursorFactory()) {
                printCursor(factory, ctx, okOut);
            }
            TestUtils.assertEquals("s\n125250\n", okOut);
        });
    }

    @Test
    public void testExternalParquetTruncationAndOverwriteSafeZeroMmap() throws Exception {
        assertMemoryLeak(() -> {
            final String tempDir = temp.newFolder().getAbsolutePath();
            final String file = "p0_16b_trunc_target.parquet";
            final Path filePath = Path.of(tempDir, file);

            // Produce two valid Parquet snapshots of different sizes/contents
            execute("CREATE TABLE p0_16b_v1 AS (SELECT x::INT id, rpad('v1_' || x::VARCHAR, 128, 'a')::VARCHAR payload FROM long_sequence(4_000))");
            execute("CREATE TABLE p0_16b_v2 AS (SELECT (x + 10_000)::INT id, rpad('v2_' || x::VARCHAR, 64, 'b')::VARCHAR payload FROM long_sequence(500))");
            final String prevInputRoot = inputRoot;
            inputRoot = tempDir;
            try {
                writeCompressedParquet(engine, "p0_16b_v1", file, 1_000, 8_192);
                final byte[] v1Bytes = Files.readAllBytes(filePath);
                writeCompressedParquet(engine, "p0_16b_v2", "p0_16b_v2.parquet", 250, 4_096);
                final byte[] v2Bytes = Files.readAllBytes(Path.of(tempDir, "p0_16b_v2.parquet"));
                Files.write(filePath, v1Bytes);

                final AtomicInteger mmapCalls = new AtomicInteger();
                final AtomicBoolean truncateOnNextRead = new AtomicBoolean();
                final Set<Long> parquetFds = ConcurrentHashMap.newKeySet();
                final FilesFacade trackingFf = new TestFilesFacadeImpl() {
                    @Override
                    public boolean close(long fd) {
                        parquetFds.remove(fd);
                        return super.close(fd);
                    }

                    @Override
                    public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                        if (parquetFds.contains(fd)) {
                            mmapCalls.incrementAndGet();
                        }
                        return super.mmap(fd, len, offset, flags, memoryTag);
                    }

                    @Override
                    public long openRO(LPSZ name) {
                        final long fd = super.openRO(name);
                        if (fd >= 0 && Utf8s.endsWithAscii(name, ".parquet")) {
                            parquetFds.add(fd);
                        }
                        return fd;
                    }

                    @Override
                    public long openRODirect(LPSZ name) {
                        final long fd = super.openRODirect(name);
                        if (fd >= 0 && Utf8s.endsWithAscii(name, ".parquet")) {
                            parquetFds.add(fd);
                        }
                        return fd;
                    }

                    @Override
                    public long openRONoCache(LPSZ name) {
                        final long fd = super.openRONoCache(name);
                        if (fd >= 0 && Utf8s.endsWithAscii(name, ".parquet")) {
                            parquetFds.add(fd);
                        }
                        return fd;
                    }

                    @Override
                    public long read(long fd, long buf, long len, long offset) {
                        if (parquetFds.contains(fd) && truncateOnNextRead.compareAndSet(true, false)) {
                            try (RandomAccessFile raf = new RandomAccessFile(filePath.toFile(), "rw")) {
                                raf.setLength(16);
                            } catch (IOException e) {
                                throw new RuntimeException(e);
                            }
                        }
                        return super.read(fd, buf, len, offset);
                    }
                };

                final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                    @Override
                    public int getBatchReadWorkerCount() {
                        return 2;
                    }

                    @Override
                    public FilesFacade getFilesFacade() {
                        return trackingFf;
                    }

                    @Override
                    public CharSequence getSqlCopyInputRoot() {
                        return tempDir;
                    }
                };

                try (
                        CairoEngine eng = new CairoEngine(cfg);
                        SqlCompiler compiler = eng.getSqlCompiler();
                        SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(eng, 2)
                ) {
                    final String sql = "SELECT count() c, sum(id) s FROM read_parquet('" + file + "')";

                    // 1. All external read_parquet() paths must do ZERO mmap calls.
                    final StringSink expectedV1 = new StringSink();
                    for (boolean parallel : new boolean[]{false, true}) {
                        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_READ_PARQUET_ENABLED, String.valueOf(parallel));
                        ctx.setQueryEngine(QueryEngine.LEGACY);
                        final StringSink out = new StringSink();
                        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                            printCursor(factory, ctx, out);
                        }
                        if (expectedV1.length() == 0) {
                            expectedV1.put(out);
                        } else {
                            TestUtils.assertEquals("legacy parallel=" + parallel, expectedV1, out);
                        }
                    }

                    ctx.setQueryEngine(QueryEngine.BATCH);
                    for (String mode : BATCH_MODES) {
                        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                        final StringSink out = new StringSink();
                        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                            printCursor(factory, ctx, out);
                        }
                        TestUtils.assertEquals("batch mode=" + mode, expectedV1, out);
                    }
                    Assert.assertEquals("external read_parquet() must never call mmap", 0, mmapCalls.get());

                    // 2. Truncate the file mid-read in both default and io modes: must fail cleanly (no SIGBUS, no leak).
                    for (String mode : new String[]{"mmap", "io"}) {
                        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                        eng.getParquetFooterCache().clear();
                        Files.write(filePath, v1Bytes);
                        truncateOnNextRead.set(true);
                        boolean sawCleanError = false;
                        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                while (cursor.hasNext()) {
                                    // drain
                                }
                            }
                        } catch (CairoException | SqlException expected) {
                            sawCleanError = true;
                        } finally {
                            truncateOnNextRead.set(false);
                        }
                        Assert.assertTrue("expected clean error on mid-read truncation in mode=" + mode, sawCleanError);
                    }

                    // 3. Truncate external file on disk while an open cursor is halfway through reading:
                    //    buffered snapshot finishes cleanly without SIGBUS; io mode finishes or throws CairoException without SIGBUS.
                    for (String mode : new String[]{"mmap", "io"}) {
                        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                        eng.getParquetFooterCache().clear();
                        Files.write(filePath, v1Bytes);
                        final String scanSql = "SELECT id, payload FROM read_parquet('" + file + "')";
                        try (RecordCursorFactory factory = compiler.compile(scanSql, ctx).getRecordCursorFactory()) {
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                Assert.assertTrue(cursor.hasNext());
                                try (RandomAccessFile raf = new RandomAccessFile(filePath.toFile(), "rw")) {
                                    raf.setLength(0);
                                }
                                while (cursor.hasNext()) {
                                    cursor.getRecord().getInt(0);
                                }
                            }
                        } catch (CairoException expected) {
                            // Explicit io mode detects truncation via short pread / fstat verification
                        }
                    }

                    // 4. Overwrite in-place with v2 and verify cache invalidates and returns new data cleanly.
                    Files.write(filePath, v2Bytes);
                    for (String mode : new String[]{"mmap", "io"}) {
                        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                        final StringSink outV2 = new StringSink();
                        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                            printCursor(factory, ctx, outV2);
                        }
                        TestUtils.assertEquals("v2 overwrite mode=" + mode, "c\ts\n500\t5125250\n", outV2);
                    }
                    Assert.assertEquals("external read_parquet() must still have 0 mmap calls", 0, mmapCalls.get());
                }
            } finally {
                inputRoot = prevInputRoot;
            }
        });
    }

    @Test
    public void testIoModeFooterCacheHitInvalidationAndTinyRowGroups() throws Exception {
        runParallel(2, (eng, compiler, ctx) -> {
            if (inputRoot == null) {
                inputRoot = temp.newFolder().getAbsolutePath();
            }

            // Tiny row groups (20 RGs x 50 rows = 1,000 rows, each RG well below 128 KiB threshold)
            eng.execute("CREATE TABLE tiny_rgs_v1 AS (SELECT x::INT id, (x % 17)::INT grp, ('row_' || x::VARCHAR)::VARCHAR s FROM long_sequence(1_000))", ctx);
            eng.execute("CREATE TABLE tiny_rgs_v2 AS (SELECT (x * 10)::INT id, (x % 5)::INT grp, ('new_' || x::VARCHAR)::VARCHAR s FROM long_sequence(200))", ctx);
            final String file = "tiny_rgs_m1_m3.parquet";
            writeCompressedParquet(eng, "tiny_rgs_v1", file, 50, 512);
            writeCompressedParquet(eng, "tiny_rgs_v2", "tiny_rgs_v2.parquet", 50, 512);
            final byte[] v2Bytes = Files.readAllBytes(Path.of(inputRoot, "tiny_rgs_v2.parquet"));

            final ParquetFooterCache cache = eng.getParquetFooterCache();
            final String filteredSql = "SELECT id, grp, s FROM read_parquet('" + file + "') WHERE id >= 400 AND id <= 600 ORDER BY id";

            for (String mode : new String[]{"io", "direct_io"}) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                cache.clear();
                final long missesBefore = cache.getMisses();
                final long hitsBefore = cache.getHits();

                // First execution warms ParquetFooterCache in IoParquetFile.open() (M1)
                assertMatchesLegacy(compiler, ctx, filteredSql);
                final long missesAfterFirst = cache.getMisses();
                Assert.assertTrue("expected footer cache miss on first open in " + mode, missesAfterFirst > missesBefore);

                // Second execution must hit ParquetFooterCache with zero additional misses
                final long hitsBeforeSecond = cache.getHits();
                assertMatchesLegacy(compiler, ctx, filteredSql);
                Assert.assertEquals("repeat query in " + mode + " must incur 0 new footer misses",
                        missesAfterFirst, cache.getMisses());
                Assert.assertTrue("repeat query in " + mode + " must record footer cache hits",
                        cache.getHits() > hitsBeforeSecond && cache.getHits() > hitsBefore);
            }

            // Overwrite file on disk -> footer cache must invalidate and read v2
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            Files.write(Path.of(inputRoot, file), v2Bytes);
            final long missesBeforeReplace = cache.getMisses();
            final StringSink v2Out = new StringSink();
            ctx.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("SELECT count() c, max(id) m FROM read_parquet('" + file + "')", ctx).getRecordCursorFactory()) {
                printCursor(factory, ctx, v2Out);
            }
            TestUtils.assertEquals("c\tm\n200\t2000\n", v2Out);
            Assert.assertTrue("replacing file must invalidate footer cache", cache.getMisses() > missesBeforeReplace);
        });
    }

    @Test
    public void testIoModeWideTopKLateMaterializationAndBarPruning() throws Exception {
        for (int workers : new int[]{1, 4}) {
            runParallel(workers, (eng, compiler, ctx) -> {
                final String shufTbl = "io_topk_shuf_" + workers;
                final String shufFile = shufTbl + ".parquet";
                final String monoTbl = "io_topk_mono_" + workers;
                final String monoFile = monoTbl + ".parquet";

                eng.execute(createWideTableSql(shufTbl, 32_000, false), ctx);
                writeCompressedParquet(eng, shufTbl, shufFile, 4_000, 16_384);

                eng.execute(createWideTableSql(monoTbl, 48_000, true), ctx);
                writeCompressedParquet(eng, monoTbl, monoFile, 4_000, 16_384);

                for (String mode : new String[]{"io", "direct_io"}) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);

                    // Baseline: full wide scan READ_BYTES
                    final PlanAnalysis fullWideMetrics = runBatchMetrics(
                            compiler,
                            ctx,
                            "SELECT count() c, sum(length(p0)) + sum(length(p2)) + sum(length(p4)) + sum(length(p6)) s "
                                    + "FROM read_parquet('" + shufFile + "', true)"
                    );
                    final long fullWideBytes = fullWideMetrics.getMetric(PlanAnalysis.Metric.READ_BYTES);
                    Assert.assertTrue("expected full wide READ_BYTES > 0", fullWideBytes > 0);

                    // 1. Wide filtered Top-K in io/direct_io: must use late materialization (P1-35)
                    final String wideFilteredTopK = "SELECT * FROM read_parquet('" + shufFile + "', true) "
                            + "WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10";
                    final PlanAnalysis topKMetrics = assertMatchesLegacyWithMetrics(compiler, ctx, wideFilteredTopK);
                    Assert.assertTrue(
                            "expected late FETCH_DECODES > 0 in mode=" + mode + ", workers=" + workers,
                            topKMetrics.getMetric(PlanAnalysis.Metric.FETCH_DECODES) > 0
                    );
                    Assert.assertTrue(
                            "expected low DECOMPRESSED_PAGES in mode=" + mode + ": "
                                    + topKMetrics.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES),
                            topKMetrics.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES) < 160
                    );
                    final long topKBytes = topKMetrics.getMetric(PlanAnalysis.Metric.READ_BYTES);
                    Assert.assertTrue(
                            "wide Top-K in " + mode + " should read far fewer bytes than full scan [topK="
                                    + topKBytes + ", fullWide=" + fullWideBytes + "]",
                            topKBytes > 0 && topKBytes < fullWideBytes
                    );

                    // 2. Unfiltered wide Top-K LIMIT 1 (also exercises NativeOrderBy.barBound == 1 fix L1!)
                    final String wideLimitOne = "SELECT * FROM read_parquet('" + monoFile + "', true) "
                            + "ORDER BY EventTime LIMIT 1";
                    final int skippedBefore = ParquetRowGroupFilter.getRowGroupsSkipped();
                    final PlanAnalysis limitOneMetrics = assertMatchesLegacyWithMetrics(compiler, ctx, wideLimitOne);
                    final int skippedAfter = ParquetRowGroupFilter.getRowGroupsSkipped();
                    Assert.assertTrue(
                            "expected late FETCH_DECODES > 0 on LIMIT 1 in mode=" + mode,
                            limitOneMetrics.getMetric(PlanAnalysis.Metric.FETCH_DECODES) > 0
                    );
                    Assert.assertTrue(
                            "expected Top-K Bar row-group pruning on LIMIT 1 in mode=" + mode
                                    + " (delta=" + (skippedAfter - skippedBefore) + ")",
                            skippedAfter > skippedBefore
                    );
                }
            });
        }
    }

    @Test
    public void testLargeExternalParquetBoundedMemoryCompileBatchAndLegacy() throws Exception {
        assertMemoryLeak(() -> {
            final String tempDir = temp.newFolder().getAbsolutePath();
            final String file = "c1_large_bounded.parquet";
            final Path filePath = Path.of(tempDir, file);

            // Multi-RG file (~400+ KiB) with 32 row groups of 1_000 rows so fileSize >> lowered 32 KiB cap
            // and fileSize >> 2 * 64 KiB footer tail reads (even when custom TestFilesFacadeImpl bypasses cache).
            execute("CREATE TABLE c1_src AS ("
                    + "SELECT x::INT id, "
                    + "rpad('payload_' || x::VARCHAR || '_', 160, 'p')::VARCHAR payload, "
                    + "(x * 3L) val "
                    + "FROM long_sequence(32_000))");
            final String prevInputRoot = inputRoot;
            inputRoot = tempDir;
            try {
                writeCompressedParquet(engine, "c1_src", file, 1_000, 8_192);
                final byte[] originalBytes = Files.readAllBytes(filePath);
                final long fileSize = originalBytes.length;
                final long snapshotCap = 32L << 10;
                Assert.assertTrue("test file must exceed lowered snapshot cap [size=" + fileSize + "]", fileSize > snapshotCap * 8L);

                final AtomicInteger mmapCalls = new AtomicInteger();
                final AtomicLong totalReadBytes = new AtomicLong();
                final AtomicBoolean truncateOnNextRead = new AtomicBoolean();
                final Set<Long> parquetFds = ConcurrentHashMap.newKeySet();

                final FilesFacade trackingFf = new TestFilesFacadeImpl() {
                    @Override
                    public boolean close(long fd) {
                        parquetFds.remove(fd);
                        return super.close(fd);
                    }

                    @Override
                    public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                        if (parquetFds.contains(fd)) {
                            mmapCalls.incrementAndGet();
                        }
                        return super.mmap(fd, len, offset, flags, memoryTag);
                    }

                    @Override
                    public long openRO(LPSZ name) {
                        final long fd = super.openRO(name);
                        if (fd >= 0 && Utf8s.endsWithAscii(name, file)) {
                            parquetFds.add(fd);
                        }
                        return fd;
                    }

                    @Override
                    public long openRODirect(LPSZ name) {
                        final long fd = super.openRODirect(name);
                        if (fd >= 0 && Utf8s.endsWithAscii(name, file)) {
                            parquetFds.add(fd);
                        }
                        return fd;
                    }

                    @Override
                    public long openRONoCache(LPSZ name) {
                        final long fd = super.openRONoCache(name);
                        if (fd >= 0 && Utf8s.endsWithAscii(name, file)) {
                            parquetFds.add(fd);
                        }
                        return fd;
                    }

                    @Override
                    public long read(long fd, long buf, long len, long offset) {
                        if (parquetFds.contains(fd) && truncateOnNextRead.compareAndSet(true, false)) {
                            try (RandomAccessFile raf = new RandomAccessFile(filePath.toFile(), "rw")) {
                                raf.setLength(16);
                            } catch (IOException e) {
                                throw new RuntimeException(e);
                            }
                        }
                        final long n = super.read(fd, buf, len, offset);
                        if (parquetFds.contains(fd) && n > 0) {
                            totalReadBytes.addAndGet(n);
                        }
                        return n;
                    }
                };

                final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                    @Override
                    public int getBatchReadWorkerCount() {
                        return 2;
                    }

                    @Override
                    public FilesFacade getFilesFacade() {
                        return trackingFf;
                    }

                    @Override
                    public CharSequence getSqlCopyInputRoot() {
                        return tempDir;
                    }
                };

                ParquetFooterCache.setMaxSnapshotFileBytesForTest(snapshotCap);
                try (
                        CairoEngine eng = new CairoEngine(cfg);
                        SqlCompiler compiler = eng.getSqlCompiler();
                        SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(eng, 2)
                ) {
                    // (a) Compile & EXPLAIN must read footer-only, never allocating or reading the full file.
                    totalReadBytes.set(0);
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory ignored = compiler.compile("SELECT * FROM read_parquet('" + file + "')", ctx).getRecordCursorFactory()) {
                        Assert.assertTrue(
                                "compile must read only footer tail, not full file [read=" + totalReadBytes.get() + ", fileSize=" + fileSize + "]",
                                totalReadBytes.get() > 0 && totalReadBytes.get() < fileSize / 2
                        );
                        Assert.assertTrue(
                                "compile must not cache a full-file data buffer",
                                eng.getParquetFooterCache().getCachedDataBytes() < fileSize
                        );
                    }
                    totalReadBytes.set(0);
                    try (RecordCursorFactory explainFactory = compiler.compile("EXPLAIN SELECT count() FROM read_parquet('" + file + "')", ctx).getRecordCursorFactory()) {
                        final StringSink sink = new StringSink();
                        printCursor(explainFactory, ctx, sink);
                        Assert.assertTrue(
                                "EXPLAIN must read only footer tail [read=" + totalReadBytes.get() + ", fileSize=" + fileSize + "]",
                                totalReadBytes.get() < fileSize / 2
                        );
                    }

                    // (b) Above-cap file: count(), LIMIT 5, WHERE, and full scan work with bounded reads
                    // across BOTH BATCH (mmap, io) and LEGACY (parallel=true, parallel=false).
                    final String countSql = "SELECT count() c FROM read_parquet('" + file + "')";
                    final String limitSql = "SELECT id, val FROM read_parquet('" + file + "') LIMIT 5";
                    final String filterSql = "SELECT count() c, sum(id) s FROM read_parquet('" + file + "') WHERE id >= 30_500 AND id <= 31_500";
                    final String fullSql = "SELECT count() c, sum(id) s, sum(length(payload)) p FROM read_parquet('" + file + "')";
                    final String expectedCount = "c\n32000\n";
                    final String expectedLimit = "id\tval\n1\t3\n2\t6\n3\t9\n4\t12\n5\t15\n";
                    final String expectedFilter = "c\ts\n1001\t31031000\n";
                    final String expectedFull = "c\ts\tp\n32000\t512016000\t5120000\n";
                    final StringSink out = new StringSink();

                    // LEGACY parallel=false and parallel=true (both stream per-row-group extents when > cap)
                    ctx.setQueryEngine(QueryEngine.LEGACY);
                    for (boolean parallel : new boolean[]{false, true}) {
                        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_READ_PARQUET_ENABLED, String.valueOf(parallel));

                        totalReadBytes.set(0);
                        try (RecordCursorFactory f = compiler.compile(countSql, ctx).getRecordCursorFactory()) {
                            printCursor(f, ctx, out);
                        }
                        TestUtils.assertEquals("legacy count parallel=" + parallel, expectedCount, out);
                        Assert.assertTrue(
                                "legacy count() must not read full file [read=" + totalReadBytes.get() + ", size=" + fileSize + "]",
                                totalReadBytes.get() < fileSize / 2
                        );

                        totalReadBytes.set(0);
                        try (RecordCursorFactory f = compiler.compile(limitSql, ctx).getRecordCursorFactory()) {
                            printCursor(f, ctx, out);
                        }
                        TestUtils.assertEquals("legacy limit parallel=" + parallel, expectedLimit, out);
                        Assert.assertTrue(
                                "legacy LIMIT 5 must stream only early row group [read=" + totalReadBytes.get() + ", size=" + fileSize + "]",
                                totalReadBytes.get() < fileSize / 2
                        );

                        try (RecordCursorFactory f = compiler.compile(filterSql, ctx).getRecordCursorFactory()) {
                            printCursor(f, ctx, out);
                        }
                        TestUtils.assertEquals("legacy filter parallel=" + parallel, expectedFilter, out);

                        try (RecordCursorFactory f = compiler.compile(fullSql, ctx).getRecordCursorFactory()) {
                            printCursor(f, ctx, out);
                        }
                        TestUtils.assertEquals("legacy full parallel=" + parallel, expectedFull, out);
                        Assert.assertTrue(eng.getParquetFooterCache().getCachedDataBytes() < fileSize);
                    }

                    // BATCH mmap and io (both use IoParquetScan with bounded per-RG ChunkWindow extents)
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    for (String mode : new String[]{"mmap", "io"}) {
                        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);

                        totalReadBytes.set(0);
                        try (RecordCursorFactory f = compiler.compile(countSql, ctx).getRecordCursorFactory()) {
                            printCursor(f, ctx, out);
                        }
                        TestUtils.assertEquals("batch count mode=" + mode, expectedCount, out);
                        Assert.assertTrue(
                                "batch count() in " + mode + " must not read full file [read=" + totalReadBytes.get() + ", size=" + fileSize + "]",
                                totalReadBytes.get() < fileSize / 2
                        );

                        totalReadBytes.set(0);
                        try (RecordCursorFactory f = compiler.compile(limitSql, ctx).getRecordCursorFactory()) {
                            printCursor(f, ctx, out);
                        }
                        TestUtils.assertEquals("batch limit mode=" + mode, expectedLimit, out);
                        Assert.assertTrue(
                                "batch LIMIT 5 in " + mode + " must not read full file [read=" + totalReadBytes.get() + ", size=" + fileSize + "]",
                                totalReadBytes.get() < fileSize / 2
                        );

                        try (RecordCursorFactory f = compiler.compile(filterSql, ctx).getRecordCursorFactory()) {
                            printCursor(f, ctx, out);
                        }
                        TestUtils.assertEquals("batch filter mode=" + mode, expectedFilter, out);

                        try (RecordCursorFactory f = compiler.compile(fullSql, ctx).getRecordCursorFactory()) {
                            printCursor(f, ctx, out);
                        }
                        TestUtils.assertEquals("batch full mode=" + mode, expectedFull, out);
                        Assert.assertTrue(eng.getParquetFooterCache().getCachedDataBytes() < fileSize);
                    }

                    // (c) Concurrent truncation mid-scan on >cap file fails cleanly in both BATCH and LEGACY (zero SIGBUS, zero leak).
                    for (QueryEngine qe : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        ctx.setQueryEngine(qe);
                        for (String mode : qe == QueryEngine.BATCH ? new String[]{"mmap", "io"} : new String[]{"mmap"}) {
                            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                            Files.write(filePath, originalBytes);
                            eng.getParquetFooterCache().clear();
                            boolean sawCleanError = false;
                            try (RecordCursorFactory f = compiler.compile("SELECT id, payload FROM read_parquet('" + file + "')", ctx).getRecordCursorFactory()) {
                                truncateOnNextRead.set(true);
                                try (RecordCursor c = f.getCursor(ctx)) {
                                    while (c.hasNext()) {
                                        c.getRecord().getInt(0);
                                    }
                                }
                            } catch (CairoException | SqlException expected) {
                                sawCleanError = true;
                            } finally {
                                truncateOnNextRead.set(false);
                            }
                            Assert.assertTrue("expected clean truncation failure in " + qe + " mode=" + mode, sawCleanError);
                        }
                    }

                    // (d) File growing above snapshot cap after LEGACY parallel compile triggers TableReferenceOutOfDateException cleanly.
                    Files.write(filePath, originalBytes);
                    setProperty(PropertyKey.CAIRO_SQL_PARALLEL_READ_PARQUET_ENABLED, "true");
                    ctx.setQueryEngine(QueryEngine.LEGACY);
                    ParquetFooterCache.setMaxSnapshotFileBytesForTest(fileSize + 1024L);
                    try (RecordCursorFactory f = compiler.compile("SELECT id FROM read_parquet('" + file + "')", ctx).getRecordCursorFactory()) {
                        ParquetFooterCache.setMaxSnapshotFileBytesForTest(snapshotCap);
                        try (RecordCursor ignored = f.getCursor(ctx)) {
                            Assert.fail("expected TableReferenceOutOfDateException when file exceeds snapshot cap at open time");
                        } catch (TableReferenceOutOfDateException expected) {
                            // Expected recompile trigger onto streaming cursor
                        }
                    }

                    Assert.assertEquals("external read_parquet() must never call mmap", 0, mmapCalls.get());
                } finally {
                    ParquetFooterCache.setMaxSnapshotFileBytesForTest(ParquetFooterCache.DEFAULT_MAX_SNAPSHOT_FILE_BYTES);
                }
            } finally {
                inputRoot = prevInputRoot;
            }
        });
    }

    @Test
    public void testLateMaterializationTopKDetectsFileMutationBeforePublish() throws Exception {
        assertMemoryLeak(() -> {
            final String tempDir = temp.newFolder().getAbsolutePath();
            final String file = "h3_late_fetch_mutation.parquet";
            final Path filePath = Path.of(tempDir, file);

            execute(createWideTableSql("h3_src", 24_000, false));
            final String prevInputRoot = inputRoot;
            inputRoot = tempDir;
            try {
                writeCompressedParquet(engine, "h3_src", file, 3_000, 16_384);
                final byte[] originalBytes = Files.readAllBytes(filePath);
                final long origSize = originalBytes.length;

                final AtomicInteger readCount = new AtomicInteger();
                final AtomicInteger mutateOnReadCall = new AtomicInteger(-1);
                final Set<Long> targetFds = ConcurrentHashMap.newKeySet();

                final FilesFacade mutatingFf = new TestFilesFacadeImpl() {
                    @Override
                    public boolean close(long fd) {
                        targetFds.remove(fd);
                        return super.close(fd);
                    }

                    @Override
                    public long openRO(LPSZ name) {
                        final long fd = super.openRO(name);
                        if (fd >= 0 && Utf8s.endsWithAscii(name, file)) {
                            targetFds.add(fd);
                        }
                        return fd;
                    }

                    @Override
                    public long openRODirect(LPSZ name) {
                        final long fd = super.openRODirect(name);
                        if (fd >= 0 && Utf8s.endsWithAscii(name, file)) {
                            targetFds.add(fd);
                        }
                        return fd;
                    }

                    @Override
                    public long openRONoCache(LPSZ name) {
                        final long fd = super.openRONoCache(name);
                        if (fd >= 0 && Utf8s.endsWithAscii(name, file)) {
                            targetFds.add(fd);
                        }
                        return fd;
                    }

                    @Override
                    public long read(long fd, long buf, long len, long offset) {
                        final long n = super.read(fd, buf, len, offset);
                        if (targetFds.contains(fd) && n > 0) {
                            final int call = readCount.incrementAndGet();
                            if (call == mutateOnReadCall.get()) {
                                // Append 1 byte AFTER pread succeeds: pread gets all requested bytes,
                                // so only ParquetFileRowFetch's post-advance verifyFileUnchanged() catches it!
                                try (RandomAccessFile raf = new RandomAccessFile(filePath.toFile(), "rw")) {
                                    raf.setLength(origSize + 1);
                                } catch (IOException e) {
                                    throw new RuntimeException(e);
                                }
                            }
                        }
                        return n;
                    }
                };

                final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                    @Override
                    public int getBatchReadWorkerCount() {
                        return 1;
                    }

                    @Override
                    public FilesFacade getFilesFacade() {
                        return mutatingFf;
                    }

                    @Override
                    public CharSequence getSqlCopyInputRoot() {
                        return tempDir;
                    }
                };

                final String topKSql = "SELECT * FROM read_parquet('" + file + "', true) "
                        + "WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10";

                try (
                        CairoEngine eng = new CairoEngine(cfg);
                        SqlCompiler compiler = eng.getSqlCompiler();
                        SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(eng, 1)
                ) {
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    for (String mode : new String[]{"io", "mmap"}) {
                        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                        Files.write(filePath, originalBytes);
                        mutateOnReadCall.set(-1);

                        // Compile once so readCount measures execution-time reads only.
                        try (RecordCursorFactory factory = compiler.compile(topKSql, ctx).getRecordCursorFactory()) {
                            readCount.set(0);
                            final PlanAnalysis baselineMetrics;
                            try (BatchMetrics bm = BatchMetrics.open();
                                 RecordCursor cursor = factory.getCursor(ctx)) {
                                int rows = 0;
                                while (cursor.hasNext()) {
                                    rows++;
                                }
                                Assert.assertEquals(10, rows);
                                baselineMetrics = bm.metrics();
                            }
                            Assert.assertTrue(
                                    "expected late fetch decodes in mode=" + mode,
                                    baselineMetrics.getMetric(PlanAnalysis.Metric.FETCH_DECODES) > 0
                            );
                            final int totalExecReads = readCount.get();
                            Assert.assertTrue("expected multiple reads for early scan + late fetch", totalExecReads >= 2);

                            // Mutate file right after the very last late-fetch pread succeeds.
                            readCount.set(0);
                            mutateOnReadCall.set(totalExecReads);
                            boolean sawChangeError = false;
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                while (cursor.hasNext()) {
                                    // drain
                                }
                            } catch (CairoException e) {
                                TestUtils.assertContains(e.getFlyweightMessage(), "parquet file changed while it was read");
                                sawChangeError = true;
                            } finally {
                                mutateOnReadCall.set(-1);
                            }
                            Assert.assertTrue(
                                    "ParquetFileRowFetch must detect file mutation via verifyFileUnchanged in mode=" + mode,
                                    sawChangeError
                            );
                        }
                    }
                }
            } finally {
                inputRoot = prevInputRoot;
            }
        });
    }

    @Test
    public void testParquetFooterCachePreservesBufferedEntryAndTracksTailBytes() throws Exception {
        if (Os.isWindows()) {
            return;
        }
        assertMemoryLeak(() -> {
            final String tempDir = temp.newFolder().getAbsolutePath();
            final String file = "m2_cache_tail.parquet";
            final Path filePath = Path.of(tempDir, file);
            execute("CREATE TABLE m2_src AS (SELECT x::INT id, ('v_' || x::VARCHAR)::VARCHAR s FROM long_sequence(2_000))");
            final String prevInputRoot = inputRoot;
            inputRoot = tempDir;
            try {
                writeCompressedParquet(engine, "m2_src", file, 500, 4_096);
                final FilesFacade ff = configuration.getFilesFacade();
                try (
                        ParquetFooterCache cache = new ParquetFooterCache(4);
                        io.questdb.std.str.Path nativePath = new io.questdb.std.str.Path().of(filePath.toString())
                ) {
                    // 1. Footer-only acquire caches tail bytes and accounts cachedTailRawSize in cachedDataBytes.
                    final ParquetFooterCache.CachedParquetFile footerOnly = cache.acquireFooter(ff, nativePath.$(), false, LOG);
                    try {
                        Assert.assertFalse(footerOnly.hasDataBuffer());
                        Assert.assertTrue("expected cached tail buffer for page-indexed file", footerOnly.getCachedTailRawSize() > 0);
                        Assert.assertEquals(footerOnly.getCachedTailRawSize(), cache.getCachedDataBytes());
                    } finally {
                        CairoException.rethrowCleanupFailure(footerOnly.release(null));
                    }

                    // 2. Buffered acquire upgrades the entry and tracks full fileSize in cachedDataBytes.
                    final ParquetFooterCache.CachedParquetFile buffered = cache.acquire(ff, nativePath.$(), LOG);
                    final long bufferedSize = buffered.getFileSize();
                    try {
                        Assert.assertTrue(buffered.hasDataBuffer());
                        Assert.assertEquals(bufferedSize, cache.getCachedDataBytes());
                    } finally {
                        CairoException.rethrowCleanupFailure(buffered.release(null));
                    }

                    // 3. Subsequent footer-only lookup hits and does NOT downgrade the buffered entry.
                    final long missesBefore = cache.getMisses();
                    final ParquetFooterCache.CachedParquetFile afterFooter = cache.acquireFooter(ff, nativePath.$(), false, LOG);
                    try {
                        Assert.assertTrue("buffered entry must not be downgraded by footer lookup", afterFooter.hasDataBuffer());
                        Assert.assertEquals(missesBefore, cache.getMisses());
                        Assert.assertEquals(bufferedSize, cache.getCachedDataBytes());
                    } finally {
                        CairoException.rethrowCleanupFailure(afterFooter.release(null));
                    }
                }
            } finally {
                inputRoot = prevInputRoot;
            }
        });
    }

    @Test
    public void testPooledBatchReexecutionAcrossSnapshotCapBoundary() throws Exception {
        runParallel(2, (eng, compiler, ctx2) -> {
            if (inputRoot == null) {
                inputRoot = temp.newFolder().getAbsolutePath();
            }

            // Build small (<= cap) and large (> cap) Parquet files with identical schema.
            eng.execute("CREATE TABLE cap_small_src AS ("
                    + "SELECT x::INT id, rpad('s_' || x::VARCHAR, 64, 'a')::VARCHAR payload FROM long_sequence(100))", ctx2);
            eng.execute("CREATE TABLE cap_large_src AS ("
                    + "SELECT x::INT id, rpad('l_' || x::VARCHAR, 160, 'b')::VARCHAR payload FROM long_sequence(12_000))", ctx2);
            writeCompressedParquet(eng, "cap_small_src", "cap_small.parquet", 100, 4_096);
            writeCompressedParquet(eng, "cap_large_src", "cap_large.parquet", 1_000, 8_192);

            final byte[] smallBytes = Files.readAllBytes(Path.of(inputRoot, "cap_small.parquet"));
            final byte[] largeBytes = Files.readAllBytes(Path.of(inputRoot, "cap_large.parquet"));
            final long snapshotCap = (smallBytes.length + largeBytes.length) / 2L;
            Assert.assertTrue("small file must be <= cap", smallBytes.length <= snapshotCap);
            Assert.assertTrue("large file must be > cap", largeBytes.length > snapshotCap);

            final String targetName = "cap_cross_target.parquet";
            final Path targetPath = Path.of(inputRoot, targetName);
            final String frameSql = "SELECT id, payload FROM read_parquet('" + targetName + "')";
            final String touchSql = "SELECT touch(SELECT id FROM read_parquet('" + targetName + "'))";

            final QueryEngine prevEngine = ctx2.getQueryEngine();
            final SqlExecutionContextImpl ctx1 = new SqlExecutionContextImpl(eng, 1);
            ctx1.with(ctx2.getSecurityContext(), null, null);
            ctx1.setQueryEngine(QueryEngine.BATCH);
            ctx2.setQueryEngine(QueryEngine.BATCH);

            ParquetFooterCache.setMaxSnapshotFileBytesForTest(snapshotCap);
            try {
                // Direction 1: compile while file <= cap (hasFrameRows == true), then grow file > cap
                // and force pooled BatchExecutionPool.newExecution() via both worker-count switch and concurrency.
                Files.write(targetPath, smallBytes);
                try (RecordCursorFactory factory = compiler.compile(frameSql, ctx1).getRecordCursorFactory()) {
                    try (RecordCursor cSmall = factory.getCursor(ctx1)) {
                        long rows = 0;
                        long sum = 0;
                        while (cSmall.hasNext()) {
                            rows++;
                            sum += cSmall.getRecord().getInt(0);
                        }
                        Assert.assertEquals(100, rows);
                        Assert.assertEquals(5_050L, sum);
                    }

                    // Replace file with oversized (> cap) file and trigger pooled newExecution() with 2 workers + concurrent open.
                    Files.write(targetPath, largeBytes);
                    try (
                            RecordCursor cConcurrent1 = factory.getCursor(ctx1);
                            RecordCursor cConcurrent2 = factory.getCursor(ctx2)
                    ) {
                        long rows1 = 0;
                        long sum1 = 0;
                        while (cConcurrent1.hasNext()) {
                            rows1++;
                            sum1 += cConcurrent1.getRecord().getInt(0);
                        }
                        Assert.assertEquals(12_000, rows1);
                        Assert.assertEquals(72_006_000L, sum1);

                        long rows2 = 0;
                        long sum2 = 0;
                        while (cConcurrent2.hasNext()) {
                            rows2++;
                            sum2 += cConcurrent2.getRecord().getInt(0);
                        }
                        Assert.assertEquals(12_000, rows2);
                        Assert.assertEquals(72_006_000L, sum2);
                    }
                }

                // touch() compiled while <= cap, then file grows > cap: must fail cleanly with non-retryable
                // CairoException (not TableReferenceOutOfDateException retry loop, not AssertionError/NPE).
                Files.write(targetPath, smallBytes);
                try (RecordCursorFactory touchFactory = compiler.compile(touchSql, ctx1).getRecordCursorFactory()) {
                    Files.write(targetPath, largeBytes);
                    for (SqlExecutionContext c : new SqlExecutionContext[]{ctx1, ctx2}) {
                        try (RecordCursor cursor = touchFactory.getCursor(c)) {
                            while (cursor.hasNext()) {
                                cursor.getRecord().getStrA(0);
                            }
                            Assert.fail("expected clean error when touch() opens oversized external parquet file");
                        } catch (TableReferenceOutOfDateException unexpected) {
                            Assert.fail("oversized touch() must not throw retryable TableReferenceOutOfDateException: " + unexpected);
                        } catch (CairoException expected) {
                            TestUtils.assertContains(expected.getFlyweightMessage(), "exceeds page-frame snapshot size limit");
                        }
                    }
                }

                // Direction 2: compile while file > cap (hasFrameRows == false), then shrink file <= cap
                // and force pooled BatchExecutionPool.newExecution() via both worker-count switch and concurrency.
                Files.write(targetPath, largeBytes);
                try (RecordCursorFactory factory = compiler.compile(frameSql, ctx1).getRecordCursorFactory()) {
                    try (RecordCursor cLarge = factory.getCursor(ctx1)) {
                        long rows = 0;
                        while (cLarge.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals(12_000, rows);
                    }

                    Files.write(targetPath, smallBytes);
                    try (
                            RecordCursor cConcurrent1 = factory.getCursor(ctx1);
                            RecordCursor cConcurrent2 = factory.getCursor(ctx2)
                    ) {
                        long rows1 = 0;
                        long sum1 = 0;
                        while (cConcurrent1.hasNext()) {
                            rows1++;
                            sum1 += cConcurrent1.getRecord().getInt(0);
                        }
                        Assert.assertEquals(100, rows1);
                        Assert.assertEquals(5_050L, sum1);

                        long rows2 = 0;
                        long sum2 = 0;
                        while (cConcurrent2.hasNext()) {
                            rows2++;
                            sum2 += cConcurrent2.getRecord().getInt(0);
                        }
                        Assert.assertEquals(100, rows2);
                        Assert.assertEquals(5_050L, sum2);
                    }
                }
            } finally {
                ParquetFooterCache.setMaxSnapshotFileBytesForTest(ParquetFooterCache.DEFAULT_MAX_SNAPSHOT_FILE_BYTES);
                ctx2.setQueryEngine(prevEngine);
                ctx1.close();
            }
        });
    }

    private static void assertQueryFailsAcrossAllEnginesAndModes(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            String sql,
            String expectedSubstring
    ) throws Exception {
        final QueryEngine prevEngine = ctx.getQueryEngine();
        try {
            // LEGACY serial & parallel
            for (boolean parallel : new boolean[]{false, true}) {
                setProperty(PropertyKey.CAIRO_SQL_PARALLEL_READ_PARQUET_ENABLED, String.valueOf(parallel));
                ctx.setQueryEngine(QueryEngine.LEGACY);
                assertFailsCleanly(compiler, ctx, sql, expectedSubstring, "LEGACY parallel=" + parallel);
            }
            // BATCH mmap, io, direct_io
            ctx.setQueryEngine(QueryEngine.BATCH);
            for (String mode : BATCH_MODES) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                assertFailsCleanly(compiler, ctx, sql, expectedSubstring, "BATCH mode=" + mode);
            }
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_READ_PARQUET_ENABLED, "true");
            ctx.setQueryEngine(prevEngine);
        }
    }

    private static void assertFailsCleanly(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            String sql,
            String expectedSubstring,
            String label
    ) {
        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
            try (RecordCursor cursor = factory.getCursor(ctx)) {
                while (cursor.hasNext()) {
                    // drain
                }
            }
            Assert.fail("expected clean failure for [" + label + "]: " + sql);
        } catch (CairoException | SqlException e) {
            if (expectedSubstring != null) {
                Assert.assertTrue(
                        "expected error containing '" + expectedSubstring + "' for [" + label + "], got: " + e.getMessage(),
                        e.getMessage() != null && e.getMessage().contains(expectedSubstring)
                );
            }
        }
    }

    private static void assertMatchesLegacy(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws Exception {
        assertMatchesLegacyWithMetrics(compiler, context, sql);
    }

    private static PlanAnalysis assertMatchesLegacyWithMetrics(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws Exception {
        final StringSink legacyOut = new StringSink();
        final StringSink batchOut1 = new StringSink();
        final StringSink batchOut2 = new StringSink();
        final QueryEngine prev = context.getQueryEngine();
        try {
            context.setQueryEngine(QueryEngine.LEGACY);
            try (RecordCursorFactory legacyFactory = compiler.compile(sql, context).getRecordCursorFactory()) {
                printCursor(legacyFactory, context, legacyOut);
            }

            context.setQueryEngine(QueryEngine.BATCH);
            final PlanAnalysis metrics;
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                try (BatchMetrics batchMetrics = BatchMetrics.open()) {
                    printCursor(factory, context, batchOut1);
                    metrics = batchMetrics.metrics();
                }
                // Second execution on the same compiled factory checks renew() & retained-row reset
                printCursor(factory, context, batchOut2);
            }
            TestUtils.assertEquals(sql + " (run 1)", legacyOut, batchOut1);
            TestUtils.assertEquals(sql + " (run 2)", legacyOut, batchOut2);
            return metrics;
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static PlanAnalysis runBatchMetrics(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (
                BatchMetrics batchMetrics = BatchMetrics.open();
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            while (cursor.hasNext()) {
                // drain
            }
            return batchMetrics.metrics();
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static void printCursor(RecordCursorFactory factory, SqlExecutionContext context, StringSink sink) throws SqlException {
        sink.clear();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(factory.getMetadata(), sink);
            while (cursor.hasNext()) {
                CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink);
            }
        }
    }

    private static String createWideTableSql(String name, int rows, boolean isMonotonicTime) {
        final StringBuilder sb = new StringBuilder();
        sb.append("CREATE TABLE ").append(name).append(" AS (SELECT ");
        if (isMonotonicTime) {
            sb.append("(1_372_636_800L + (x / 100) * 1000L + ((x * 37L) % 97L)) EventTime, ");
        } else {
            sb.append("(((x * 2_654_435_761L) % 1_000_000_000L) + 1_372_636_800L) EventTime, ");
        }
        sb.append("(15_887 + (x % 15))::SHORT EventDate, ");
        sb.append("CASE WHEN x % 50 = 0 THEN 'https://www.google.com/search?q=' || x::VARCHAR ")
                .append("ELSE 'https://example.org/page/' || x::VARCHAR END::VARCHAR URL, ");
        sb.append("CASE WHEN x % 5 = 0 THEN NULL WHEN x % 10 = 1 THEN '' ")
                .append("ELSE 'phrase_' || (x % 1000)::VARCHAR END::VARCHAR SearchPhrase");
        for (int i = 0; i < 20; i++) {
            if (i % 2 == 0) {
                sb.append(", rpad('payload_").append(i).append("_' || x::VARCHAR, 200, 'x')::VARCHAR p").append(i);
            } else {
                sb.append(", (x + ").append(i).append(") p").append(i);
            }
        }
        sb.append(" FROM long_sequence(").append(rows).append("))");
        return sb.toString();
    }

    // -------------------------------------------------------------------------
    // Minimal Thrift Compact Protocol builders for synthetic hostile Parquet files
    // -------------------------------------------------------------------------

    private static byte[] buildDeeplyNestedSchemaParquet(int groupDepth) {
        final ByteArrayOutputStream footer = new ByteArrayOutputStream();
        // FileMetaData.version (field 1, I32) = 1
        footer.write((1 << 4) | 5);
        writeZigZag32(footer, 1);

        // FileMetaData.schema (field 2, LIST<STRUCT>) of length groupDepth + 1
        footer.write((1 << 4) | 9);
        writeListHeader(footer, 12, groupDepth + 1);

        // Root schema element: name = "root", num_children = 1
        footer.write((4 << 4) | 8);
        writeString(footer, "root");
        footer.write((1 << 4) | 5);
        writeZigZag32(footer, 1);
        footer.write(0);

        // Nested group elements: repetition = OPTIONAL(1), name = "g", num_children = 1
        for (int i = 1; i < groupDepth; i++) {
            footer.write((3 << 4) | 5);
            writeZigZag32(footer, 1);
            footer.write((1 << 4) | 8);
            writeString(footer, "g");
            footer.write((1 << 4) | 5);
            writeZigZag32(footer, 1);
            footer.write(0);
        }

        // Leaf: type = INT32(1), repetition = OPTIONAL(1), name = "leaf"
        footer.write((1 << 4) | 5);
        writeZigZag32(footer, 1);
        footer.write((2 << 4) | 5);
        writeZigZag32(footer, 1);
        footer.write((1 << 4) | 8);
        writeString(footer, "leaf");
        footer.write(0);

        // FileMetaData.num_rows (field 3, I64) = 0
        footer.write((1 << 4) | 6);
        writeZigZag64(footer, 0);

        // FileMetaData.row_groups (field 4, LIST<STRUCT>) = []
        footer.write((1 << 4) | 9);
        writeListHeader(footer, 12, 0);
        footer.write(0);

        return wrapParquet(new byte[0], footer.toByteArray());
    }

    private static byte[] buildShortRowGroupParquet(int actualRows, long declaredRgRows, long declaredChunkNumValues) {
        final ByteArrayOutputStream page = new ByteArrayOutputStream();
        final int dataBytes = actualRows * Integer.BYTES;

        // PageHeader:
        // 1: type = DATA_PAGE (0)
        page.write((1 << 4) | 5);
        writeZigZag32(page, 0);
        // 2: uncompressed_page_size
        page.write((1 << 4) | 5);
        writeZigZag32(page, dataBytes);
        // 3: compressed_page_size
        page.write((1 << 4) | 5);
        writeZigZag32(page, dataBytes);
        // 5: data_page_header (delta 2, STRUCT)
        page.write((2 << 4) | 12);
        //   1: num_values = actualRows
        page.write((1 << 4) | 5);
        writeZigZag32(page, actualRows);
        //   2: encoding = PLAIN (0)
        page.write((1 << 4) | 5);
        writeZigZag32(page, 0);
        //   3: definition_level_encoding = RLE (3)
        page.write((1 << 4) | 5);
        writeZigZag32(page, 3);
        //   4: repetition_level_encoding = RLE (3)
        page.write((1 << 4) | 5);
        writeZigZag32(page, 3);
        page.write(0); // end DataPageHeader
        page.write(0); // end PageHeader

        final ByteBuffer vals = ByteBuffer.allocate(dataBytes).order(ByteOrder.LITTLE_ENDIAN);
        for (int i = 0; i < actualRows; i++) {
            vals.putInt(i);
        }
        page.write(vals.array(), 0, dataBytes);
        final byte[] pageBytes = page.toByteArray();

        final ByteArrayOutputStream footer = new ByteArrayOutputStream();
        // 1: version = 1
        footer.write((1 << 4) | 5);
        writeZigZag32(footer, 1);
        // 2: schema (2 elements: root + REQUIRED INT32 x)
        footer.write((1 << 4) | 9);
        writeListHeader(footer, 12, 2);
        //   root
        footer.write((4 << 4) | 8);
        writeString(footer, "schema");
        footer.write((1 << 4) | 5);
        writeZigZag32(footer, 1);
        footer.write(0);
        //   x: type=INT32(1), repetition=REQUIRED(0), name="x"
        footer.write((1 << 4) | 5);
        writeZigZag32(footer, 1);
        footer.write((2 << 4) | 5);
        writeZigZag32(footer, 0);
        footer.write((1 << 4) | 8);
        writeString(footer, "x");
        footer.write(0);

        // 3: num_rows = declaredRgRows
        footer.write((1 << 4) | 6);
        writeZigZag64(footer, declaredRgRows);
        // 4: row_groups (1 RowGroup)
        footer.write((1 << 4) | 9);
        writeListHeader(footer, 12, 1);
        //   RowGroup:
        //   1: columns (1 ColumnChunk)
        footer.write((1 << 4) | 9);
        writeListHeader(footer, 12, 1);
        //     ColumnChunk:
        //     2: file_offset = 0
        footer.write((2 << 4) | 6);
        writeZigZag64(footer, 0);
        //     3: meta_data (ColumnMetaData)
        footer.write((1 << 4) | 12);
        //       1: type = INT32(1)
        footer.write((1 << 4) | 5);
        writeZigZag32(footer, 1);
        //       2: encodings = [PLAIN(0)]
        footer.write((1 << 4) | 9);
        writeListHeader(footer, 5, 1);
        writeZigZag32(footer, 0);
        //       3: path_in_schema = ["x"]
        footer.write((1 << 4) | 9);
        writeListHeader(footer, 8, 1);
        writeString(footer, "x");
        //       4: codec = UNCOMPRESSED(0)
        footer.write((1 << 4) | 5);
        writeZigZag32(footer, 0);
        //       5: num_values = declaredChunkNumValues
        footer.write((1 << 4) | 6);
        writeZigZag64(footer, declaredChunkNumValues);
        //       6: total_uncompressed_size = pageBytes.length
        footer.write((1 << 4) | 6);
        writeZigZag64(footer, pageBytes.length);
        //       7: total_compressed_size = pageBytes.length
        footer.write((1 << 4) | 6);
        writeZigZag64(footer, pageBytes.length);
        //       9: data_page_offset = 4 (delta 2)
        footer.write((2 << 4) | 6);
        writeZigZag64(footer, 4);
        footer.write(0); // end ColumnMetaData
        footer.write(0); // end ColumnChunk
        //   2: total_byte_size = pageBytes.length
        footer.write((1 << 4) | 6);
        writeZigZag64(footer, pageBytes.length);
        //   3: num_rows = declaredRgRows
        footer.write((1 << 4) | 6);
        writeZigZag64(footer, declaredRgRows);
        footer.write(0); // end RowGroup
        footer.write(0); // end FileMetaData

        return wrapParquet(pageBytes, footer.toByteArray());
    }

    private static byte[] wrapParquet(byte[] body, byte[] footer) {
        final ByteBuffer out = ByteBuffer.allocate(4 + body.length + footer.length + 8).order(ByteOrder.LITTLE_ENDIAN);
        out.put(new byte[]{'P', 'A', 'R', '1'});
        out.put(body);
        out.put(footer);
        out.putInt(footer.length);
        out.put(new byte[]{'P', 'A', 'R', '1'});
        return out.array();
    }

    private static void writeListHeader(ByteArrayOutputStream out, int elemType, int size) {
        if (size < 15) {
            out.write((size << 4) | elemType);
        } else {
            out.write(0xF0 | elemType);
            writeVarint(out, size);
        }
    }

    private static void writeString(ByteArrayOutputStream out, String s) {
        final byte[] utf8 = s.getBytes(StandardCharsets.UTF_8);
        writeVarint(out, utf8.length);
        out.write(utf8, 0, utf8.length);
    }

    private static void writeVarint(ByteArrayOutputStream out, long v) {
        long u = v;
        while ((u & ~0x7FL) != 0) {
            out.write((int) ((u & 0x7FL) | 0x80L));
            u >>>= 7;
        }
        out.write((int) u);
    }

    private static void writeZigZag32(ByteArrayOutputStream out, int v) {
        writeVarint(out, ((long) (v << 1) ^ (v >> 31)) & 0xFFFF_FFFFL);
    }

    private static void writeZigZag64(ByteArrayOutputStream out, long v) {
        writeVarint(out, (v << 1) ^ (v >> 63));
    }
}
