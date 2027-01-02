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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.PlanAnalysis.Metric;
import io.questdb.griffin.engine.table.parquet.ParquetFileDecoder;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Files;
import io.questdb.std.MemoryTag;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

import static io.questdb.cairo.TableUtils.PARQUET_PARTITION_NAME;

public class Round4PqReadExprScanWindowFixesTest extends AbstractCairoTest {

    @Test
    public void testComputedFallibleFilterBoundWhenRowZeroUnselected() throws Exception {
        for (String readMode : new String[]{"mmap", "io"}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, readMode);
            assertMemoryLeak(() -> {
                execute("""
                        CREATE TABLE t_bound AS (
                            SELECT x::INT id,
                                   (x * 1000)::LONG l,
                                   (x * 1.5)::DOUBLE d,
                                   ('2024-01-01T00:00:00.000000000Z'::TIMESTAMP_NS + x * 1_000_000_000L)::TIMESTAMP_NS ts_ns
                            FROM long_sequence(10)
                        )
                        """);

                withQueryEngine(QueryEngine.BATCH, () -> {
                    // 1. Re-executed bind variable on LONG bound (row 0 filtered out by id > 2):
                    //    coalesce($1, '5000') has Scope < Row and fallible cast, so it is evaluated as a dense vector.
                    bindVariableService.clear();
                    bindVariableService.setStr(0, null);
                    assertQuery("SELECT id, l FROM t_bound WHERE id > 2 AND l > coalesce($1, '5000') ORDER BY id")
                            .returns("""
                                    id\tl
                                    6\t6000
                                    7\t7000
                                    8\t8000
                                    9\t9000
                                    10\t10000
                                    """);

                    // Re-execute with a non-null bind variable value.
                    bindVariableService.setStr(0, "8000");
                    assertQuery("SELECT id, l FROM t_bound WHERE id > 2 AND l > coalesce($1, '5000') ORDER BY id")
                            .returns("""
                                    id\tl
                                    9\t9000
                                    10\t10000
                                    """);

                    // 2. Empty selection before fallible bound must not read row 0 or fail.
                    bindVariableService.setStr(0, null);
                    assertQuery("SELECT id, l FROM t_bound WHERE id > 100 AND l > coalesce($1, '5000') ORDER BY id")
                            .returns("id\tl\n");

                    // 3. DOUBLE range and equality bounds (covers both run and run_doubles).
                    bindVariableService.clear();
                    bindVariableService.setStr(0, null);
                    assertQuery("SELECT id, d FROM t_bound WHERE id > 2 AND d > coalesce($1, '9.0')::DOUBLE ORDER BY id")
                            .returns("""
                                    id\td
                                    7\t10.5
                                    8\t12.0
                                    9\t13.5
                                    10\t15.0
                                    """);
                    assertQuery("SELECT id, d FROM t_bound WHERE id > 2 AND d = coalesce($1, '7.5')::DOUBLE ORDER BY id")
                            .returns("""
                                    id\td
                                    5\t7.5
                                    """);

                    // 4. TIMESTAMP -> TIMESTAMP_NS fallible conversion as shared bound.
                    bindVariableService.clear();
                    bindVariableService.setStr(0, null);
                    assertQuery("""
                            SELECT id FROM t_bound
                            WHERE id > 2 AND ts_ns > coalesce($1, '2024-01-01T00:00:07.000000Z')::TIMESTAMP_NS
                            ORDER BY id
                            """)
                            .returns("""
                                    id
                                    8
                                    9
                                    10
                                    """);

                    // 5. CASE projection with sparse selection feeding fallible bound.
                    bindVariableService.clear();
                    bindVariableService.setStr(0, null);
                    assertQuery("""
                            SELECT id, CASE WHEN id > 2 AND l > coalesce($1, '7000') THEN 1 ELSE 0 END flag
                            FROM t_bound
                            ORDER BY id
                            """)
                            .returns("""
                                    id\tflag
                                    1\t0
                                    2\t0
                                    3\t0
                                    4\t0
                                    5\t0
                                    6\t0
                                    7\t0
                                    8\t1
                                    9\t1
                                    10\t1
                                    """);
                });

                execute("DROP TABLE t_bound");
            });
        }
    }

    @Test
    public void testExplicitIoFilteredWindowCoalescesSmallReadGaps() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_DIRECT_IO_ENABLED, "false");
        final CountingReadFiles ff = new CountingReadFiles("nat_win~");
        assertMemoryLeak(ff, () -> {
            engine.clear();
            execute("""
                    CREATE TABLE nat_win AS (
                        SELECT x,
                               (x % 1_000)::INT i,
                               rnd_double() d,
                               rpad(x::VARCHAR, 80, 'v')::VARCHAR v,
                               timestamp_sequence('2024-01-01', 10_000) ts
                        FROM long_sequence(100_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);

            final String sql1 = "SELECT x, row_number() OVER (ORDER BY d) rn FROM nat_win WHERE i < 100";
            final String sql2 = "SELECT x, v, row_number() OVER (ORDER BY d) rn FROM nat_win WHERE i < 100";

            final StringSink expected1 = new StringSink();
            final StringSink expected2 = new StringSink();
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
            withQueryEngine(QueryEngine.BATCH, () -> {
                printSql(sql1, expected1);
                printSql(sql2, expected2);
            });

            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_DIRECT_IO_ENABLED, "false");
            withQueryEngine(QueryEngine.BATCH, () -> {
                ff.reset();
                final StringSink actual1 = new StringSink();
                printSql(sql1, actual1);
                TestUtils.assertEquals(expected1, actual1);
                final long xReads = ff.readCalls("x.d");
                Assert.assertTrue("expected buffered gap coalescing on x.d (< 500 reads), got " + xReads,
                        xReads > 0 && xReads < 500);

                ff.reset();
                final StringSink actual2 = new StringSink();
                printSql(sql2, actual2);
                TestUtils.assertEquals(expected2, actual2);
                final long vReads = ff.readCalls("v.d");
                Assert.assertTrue("expected buffered gap coalescing on v.d (< 2_500 reads), got " + vReads,
                        vReads > 0 && vReads < 2_500);
            });
            execute("DROP TABLE nat_win");
        });
    }

    @Test
    public void testExplicitIoWideTextOrderByAvoidsReadAmplification() throws Exception {
        for (String readMode : new String[]{"io", "direct_io"}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, readMode);
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_DIRECT_IO_ENABLED, "direct_io".equals(readMode) ? "true" : "false");
            final CountingReadFiles ff = new CountingReadFiles("fat_sort~");
            assertMemoryLeak(ff, () -> {
                engine.clear();
                execute("""
                        CREATE TABLE fat_sort AS (
                            SELECT x,
                                   rnd_double() d,
                                   rpad(x::VARCHAR, 600, 'w')::VARCHAR w,
                                   timestamp_sequence('2024-01-01', 100_000) ts
                            FROM long_sequence(12_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """);

                final String fullSql = "SELECT x, w FROM fat_sort ORDER BY d";
                final String topKSql = "SELECT x, w FROM fat_sort ORDER BY d LIMIT 20";

                final StringSink expectedFull = new StringSink();
                final StringSink expectedTopK = new StringSink();
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                withQueryEngine(QueryEngine.BATCH, () -> {
                    printSql(fullSql, expectedFull);
                    printSql(topKSql, expectedTopK);
                });

                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, readMode);
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_DIRECT_IO_ENABLED, "direct_io".equals(readMode) ? "true" : "false");
                final long rawDataBytes = 12_000L * 600L;
                withQueryEngine(QueryEngine.BATCH, () -> {
                    // 1. Unbounded ORDER BY copies 600 B text sequentially (< 4 KiB threshold): 0 refetches and bounded I/O.
                    ff.reset();
                    final PlanAnalysis fullEvidence;
                    final StringSink actualFull = new StringSink();
                    try (RecordCursorFactory factory = select(fullSql);
                         BatchMetrics metrics = BatchMetrics.open();
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        TestUtils.assertCursor(expectedFull, cursor, factory.getMetadata(), true, actualFull);
                        fullEvidence = metrics.metrics();
                    }
                    Assert.assertEquals(readMode + ": unbounded 600B sort should copy sequentially", 0L, fullEvidence.getMetric(Metric.REFETCHED_ROWS));
                    final long fullBytes = ff.readBytes("w.d");
                    final long fullCalls = ff.readCalls("w.d");
                    Assert.assertTrue(readMode + ": w.d read bytes " + fullBytes + " should stay within 2x of " + rawDataBytes,
                            fullBytes >= rawDataBytes && fullBytes <= rawDataBytes * 2L);
                    Assert.assertTrue(readMode + ": w.d read calls " + fullCalls + " should be sequential (< 200)",
                            fullCalls > 0 && fullCalls < 200);

                    // 2. Top-K ORDER BY LIMIT 20 keeps 64 B locator threshold: refetches only 20 rows.
                    ff.reset();
                    final PlanAnalysis topKEvidence;
                    final StringSink actualTopK = new StringSink();
                    try (RecordCursorFactory factory = select(topKSql);
                         BatchMetrics metrics = BatchMetrics.open();
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        TestUtils.assertCursor(expectedTopK, cursor, factory.getMetadata(), true, actualTopK);
                        topKEvidence = metrics.metrics();
                    }
                    Assert.assertEquals(readMode + ": Top-K should locate and refetch 20 rows", 20L, topKEvidence.getMetric(Metric.REFETCHED_ROWS));
                    Assert.assertTrue(readMode + ": Top-K w.d read bytes " + ff.readBytes("w.d") + " should be far smaller than full file",
                            ff.readBytes("w.d") < rawDataBytes / 10L);
                });

                execute("DROP TABLE fat_sort");
            });
        }
    }

    @Test
    public void testFilteredTopKAndWindowDeferWideNativeColumnsWithoutUnreadRegression() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        node1.setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_MATERIALIZATION_ENABLED, true);
        final CountingReadFiles ff = new CountingReadFiles("fat_mmap~");
        assertMemoryLeak(ff, () -> {
            engine.clear();
            execute("""
                    CREATE TABLE fat_mmap AS (
                        SELECT x,
                               (x % 1_000)::INT i,
                               rnd_double() d,
                               rpad(x::VARCHAR, 600, 'w')::VARCHAR w,
                               timestamp_sequence('2024-01-01', 100_000) ts
                        FROM long_sequence(10_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);

            final String topKSql = "SELECT x, w FROM fat_mmap WHERE i < 10 ORDER BY d DESC LIMIT 10";
            final String sortSql = "SELECT x, w FROM fat_mmap WHERE i < 10 ORDER BY d DESC";
            final String winSql = "SELECT x, w, row_number() OVER (ORDER BY d DESC) rn FROM fat_mmap WHERE i < 10";
            final String unconsumedSql = "SELECT x FROM fat_mmap WHERE i < 10 ORDER BY d DESC LIMIT 10";
            final String consumedSql = "SELECT x, length(w) len FROM fat_mmap WHERE i < 10 ORDER BY x";

            final String[] queries = {topKSql, sortSql, winSql, unconsumedSql, consumedSql};
            final StringSink[] legacyExpected = new StringSink[queries.length];
            withQueryEngine(QueryEngine.LEGACY, () -> {
                for (int i = 0; i < queries.length; i++) {
                    legacyExpected[i] = new StringSink();
                    printSql(queries[i], legacyExpected[i]);
                }
            });

            withQueryEngine(QueryEngine.BATCH, () -> {
                // Top-K, full sort, and window over filtered native scan must NOT eagerly pread deferred wide column w.d.
                for (int i = 0; i < 3; i++) {
                    ff.reset();
                    final StringSink actual = new StringSink();
                    printSql(queries[i], actual);
                    TestUtils.assertEquals(queries[i], legacyExpected[i], actual);
                    Assert.assertEquals("deferred wide column w.d must not be eagerly pread for: " + queries[i],
                            0L, ff.readCalls("w.d"));
                }
                // Unconsumed wide column and consumed projection must both return exact results with no LAYOUT_UNREAD error.
                for (int i = 3; i < queries.length; i++) {
                    final StringSink actual = new StringSink();
                    printSql(queries[i], actual);
                    TestUtils.assertEquals(queries[i], legacyExpected[i], actual);
                }
            });
            execute("DROP TABLE fat_mmap");
        });
    }

    @Test
    public void testParallelWholePartitionDoubleWindowCteSharedConsistentAcrossReads() throws Exception {
        for (String readMode : new String[]{"mmap", "io"}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, readMode);
            assertMemoryLeak(() -> {
                final TestWorkerPool pool = new TestWorkerPool("win-cte", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
                TestUtils.execute(pool, (engine, compiler, ctx) -> {
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    engine.execute("""
                            CREATE TABLE t_win_cte AS (
                                SELECT x,
                                       (x % 10)::INT k,
                                       ((x % 97) * 0.1 + x * 1e-7)::DOUBLE d,
                                       timestamp_sequence('2024-01-01', 100_000) ts
                                FROM long_sequence(100_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                            """, ctx);

                    final String singleFnSql = """
                            WITH q AS (SELECT x, k, d, sum(d) OVER (PARTITION BY k) s FROM t_win_cte)
                            SELECT count() FROM q WHERE s = (SELECT max(s) FROM q)
                            """;
                    final String multiFnSql = """
                            WITH q AS (
                                SELECT x, k, d,
                                       sum(d) OVER (PARTITION BY k) s,
                                       avg(d) OVER (PARTITION BY k) a
                                FROM t_win_cte
                            )
                            SELECT count() FROM q WHERE s = (SELECT max(s) FROM q)
                            """;
                    final String exceptSql = """
                            WITH q AS (SELECT x, k, sum(d) OVER (PARTITION BY k) s FROM t_win_cte)
                            SELECT x, s FROM q
                            EXCEPT
                            SELECT x, s FROM q
                            """;
                    final String selfJoinSql = """
                            WITH q AS (SELECT x, k, sum(d) OVER (PARTITION BY k) s FROM t_win_cte)
                            SELECT count() FROM q a JOIN q b ON a.x = b.x WHERE a.s <> b.s
                            """;

                    // Verify EXPLAIN shares the whole-partition window CTE (both single-function and pruned multi-function).
                    final StringSink planSingle = new StringSink();
                    TestUtils.printSql(compiler, ctx, "EXPLAIN " + singleFnSql, planSingle);
                    TestUtils.assertContains(planSingle.toString(), "Shared");

                    final StringSink planMulti = new StringSink();
                    TestUtils.printSql(compiler, ctx, "EXPLAIN " + multiFnSql, planMulti);
                    TestUtils.assertContains(planMulti.toString(), "Shared");

                    for (int iter = 0; iter < 5; iter++) {
                        final StringSink out1 = new StringSink();
                        TestUtils.printSql(compiler, ctx, singleFnSql, out1);
                        TestUtils.assertEquals("iter=" + iter + " mode=" + readMode, "count\n10000\n", out1);

                        final StringSink out2 = new StringSink();
                        TestUtils.printSql(compiler, ctx, multiFnSql, out2);
                        TestUtils.assertEquals("iter=" + iter + " mode=" + readMode, "count\n10000\n", out2);

                        final StringSink out3 = new StringSink();
                        TestUtils.printSql(compiler, ctx, exceptSql, out3);
                        TestUtils.assertEquals("iter=" + iter + " mode=" + readMode, "x\ts\n", out3);

                        final StringSink out4 = new StringSink();
                        TestUtils.printSql(compiler, ctx, selfJoinSql, out4);
                        TestUtils.assertEquals("iter=" + iter + " mode=" + readMode, "count\n0\n", out4);
                    }
                    engine.execute("DROP TABLE t_win_cte", ctx);
                }, configuration, LOG);
            });
        }
    }

    @Test
    public void testParquetDictionaryFilterReusesVerdictAndSkipsLargeDictSlicing() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 16_384);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "snappy");
        setProperty(PropertyKey.CAIRO_PARQUET_PAGE_INDEX_MIN_SLICE_ROWS, 8_192);
        inputRoot = root;

        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t_large_dict AS (
                        SELECT x,
                               CASE WHEN x % 100 = 0 THEN 'needle_' || to_uuid((x % 50) * 1_000_003L, (x % 50) * 9_999_991L)
                                    ELSE 'other_' || to_uuid((x % 4_000) * 1_000_003L, (x % 4_000) * 9_999_991L) END::VARCHAR s,
                               ('2024-01-01'::TIMESTAMP + x * 1_000L)::TIMESTAMP ts
                        FROM long_sequence(80_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("INSERT INTO t_large_dict VALUES (0, 'sentinel', '2024-01-02'::TIMESTAMP)");
            execute("ALTER TABLE t_large_dict CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");
            final String largeRelPath = partitionFile("t_large_dict");

            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 1_024);
            execute("""
                    CREATE TABLE t_small_dict AS (
                        SELECT x,
                               CASE WHEN x % 50 = 0 THEN 'hit' ELSE 'miss_' || (x % 8) END::VARCHAR s,
                               ('2024-01-01'::TIMESTAMP + x * 1_000L)::TIMESTAMP ts
                        FROM long_sequence(64_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("INSERT INTO t_small_dict VALUES (0, 'sentinel', '2024-01-02'::TIMESTAMP)");
            execute("ALTER TABLE t_small_dict CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");
            final String smallRelPath = partitionFile("t_small_dict");

            // Verify metadata reports a large compressed dictionary page (>= 32 KiB) for large_dict
            // and a small one (< 32 KiB) for small_dict.
            try (ParquetFileDecoder decoder = new ParquetFileDecoder(); Path p = new Path()) {
                p.of(root).concat(largeRelPath);
                final long fd = Files.openRO(p.$());
                try {
                    final long size = Files.length(fd);
                    final long addr = Files.mmap(fd, size, 0, Files.MAP_RO, MemoryTag.MMAP_PARQUET_PARTITION_DECODER);
                    try {
                        decoder.of(addr, size, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                        Assert.assertTrue("expected compressed dictionary page >= 32 KiB, got " + decoder.getDictionaryPageSize(0, 1),
                                decoder.getDictionaryPageSize(0, 1) >= (32L << 10));
                    } finally {
                        Files.munmap(addr, size, MemoryTag.MMAP_PARQUET_PARTITION_DECODER);
                    }
                } finally {
                    Files.close(fd);
                }
                p.of(root).concat(smallRelPath);
                final long smallFd = Files.openRO(p.$());
                try {
                    final long size = Files.length(smallFd);
                    final long addr = Files.mmap(smallFd, size, 0, Files.MAP_RO, MemoryTag.MMAP_PARQUET_PARTITION_DECODER);
                    try {
                        decoder.of(addr, size, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                        final long smallDictBytes = decoder.getDictionaryPageSize(0, 1);
                        Assert.assertTrue("expected compressed dictionary page in (0, 32 KiB), got " + smallDictBytes,
                                smallDictBytes > 0 && smallDictBytes < (32L << 10));
                    } finally {
                        Files.munmap(addr, size, MemoryTag.MMAP_PARQUET_PARTITION_DECODER);
                    }
                } finally {
                    Files.close(smallFd);
                }
            }

            final String largeMatchSql = "SELECT count() FROM read_parquet('" + largeRelPath + "') WHERE s LIKE '%needle%'";
            final String largeMissSql = "SELECT count() FROM read_parquet('" + largeRelPath + "') WHERE s LIKE '%zzz_absent%'";
            final String smallMissSql = "SELECT count() FROM read_parquet('" + smallRelPath + "') WHERE s LIKE '%zzz_absent%'";
            final String smallHitSql = "SELECT count() FROM read_parquet('" + smallRelPath + "') WHERE s = 'hit'";

            for (String readMode : new String[]{"io", "mmap"}) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, readMode);
                final TestWorkerPool pool = new TestWorkerPool("dict-slice", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
                TestUtils.execute(pool, (engine, compiler, ctx) -> {
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    final PlanAnalysis largeMatchEvidence;
                    final StringSink actualLargeMatch = new StringSink();
                    try (RecordCursorFactory factory = compiler.compile(largeMatchSql, ctx).getRecordCursorFactory();
                         BatchMetrics metrics = BatchMetrics.open();
                         RecordCursor cursor = factory.getCursor(ctx)) {
                        TestUtils.assertCursor("count\n800\n", cursor, factory.getMetadata(), true, actualLargeMatch);
                        largeMatchEvidence = metrics.metrics();
                    }
                    final PlanAnalysis largeMissEvidence;
                    final StringSink actualLargeMiss = new StringSink();
                    try (RecordCursorFactory factory = compiler.compile(largeMissSql, ctx).getRecordCursorFactory();
                         BatchMetrics metrics = BatchMetrics.open();
                         RecordCursor cursor = factory.getCursor(ctx)) {
                        TestUtils.assertCursor("count\n0\n", cursor, factory.getMetadata(), true, actualLargeMiss);
                        largeMissEvidence = metrics.metrics();
                    }
                    if ("io".equals(readMode)) {
                        Assert.assertEquals("large dictionary row group must not be sliced (match)",
                                1L, largeMatchEvidence.getMetric(Metric.MORSELS));
                        Assert.assertEquals("large dictionary row group must not be sliced (miss)",
                                1L, largeMissEvidence.getMetric(Metric.MORSELS));
                        Assert.assertEquals("large dictionary miss must decompress dictionary once",
                                1L, largeMissEvidence.getMetric(Metric.DICTIONARY_PAGES));
                    }

                    // Small-dictionary file under 4 workers still slices for parallelism while reusing cached
                    // dictionary filter verdicts across slices on each driver (DICTIONARY_PAGES <= drivers < MORSELS).
                    final PlanAnalysis smallMissEvidence;
                    final StringSink actualSmallMiss = new StringSink();
                    try (RecordCursorFactory factory = compiler.compile(smallMissSql, ctx).getRecordCursorFactory();
                         BatchMetrics metrics = BatchMetrics.open();
                         RecordCursor cursor = factory.getCursor(ctx)) {
                        TestUtils.assertCursor("count\n0\n", cursor, factory.getMetadata(), true, actualSmallMiss);
                        smallMissEvidence = metrics.metrics();
                    }
                    final StringSink actualSmallHit = new StringSink();
                    try (RecordCursorFactory factory = compiler.compile(smallHitSql, ctx).getRecordCursorFactory();
                         RecordCursor cursor = factory.getCursor(ctx)) {
                        TestUtils.assertCursor("count\n1280\n", cursor, factory.getMetadata(), true, actualSmallHit);
                    }
                    final long drivers = smallMissEvidence.getMetric(Metric.DRIVERS);
                    final long morsels = smallMissEvidence.getMetric(Metric.MORSELS);
                    final long dictPages = smallMissEvidence.getMetric(Metric.DICTIONARY_PAGES);
                    Assert.assertTrue(readMode + ": expected parallel drivers > 1, got " + drivers, drivers > 1L);
                    Assert.assertTrue(readMode + ": small dictionary should still slice across workers, morsels=" + morsels + ", drivers=" + drivers,
                            morsels > drivers);
                    Assert.assertTrue(readMode + ": cached dictionary verdicts must decompress at most once per driver: dictPages=" + dictPages + ", drivers=" + drivers + ", morsels=" + morsels,
                            dictPages >= 1L && dictPages <= drivers && dictPages < morsels);
                }, configuration, LOG);
            }

            execute("DROP TABLE t_large_dict");
            execute("DROP TABLE t_small_dict");
        });
    }

    @Test
    public void testParquetSchemaExpandedPathBoundsAndSharedBaseName() throws Exception {
        final File largePathFile = new File(temp.getRoot(), "wide_nested_long_name.parquet");
        final File modestGroupFile = new File(temp.getRoot(), "wide_nested_modest.parquet");
        writeNestedGroupParquet(largePathFile, "g".repeat(16 * 1024), 512);
        writeNestedGroupParquet(modestGroupFile, "nested_grp", 32);

        assertMemoryLeak(() -> {
            // 1. A Parquet schema whose expanded ancestor path bytes exceed the limit fails cleanly without leaking.
            try (ParquetFileDecoder decoder = new ParquetFileDecoder(); Path p = new Path()) {
                p.of(largePathFile.getAbsolutePath());
                final long fd = Files.openRO(p.$());
                try {
                    final long size = Files.length(fd);
                    final long addr = Files.mmap(fd, size, 0, Files.MAP_RO, MemoryTag.MMAP_PARQUET_PARTITION_DECODER);
                    try {
                        decoder.of(addr, size, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                        Assert.fail("expected ParquetFileDecoder.of to reject excessive expanded path bytes");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "expanded path bytes exceed limit");
                    } finally {
                        Files.munmap(addr, size, MemoryTag.MMAP_PARQUET_PARTITION_DECODER);
                    }
                } finally {
                    Files.close(fd);
                }
            }

            // 2. A modest nested group opens cleanly, shares its base name across leaves, and skips unsupported columns.
            try (ParquetFileDecoder decoder = new ParquetFileDecoder(); Path p = new Path()) {
                p.of(modestGroupFile.getAbsolutePath());
                final long fd = Files.openRO(p.$());
                try {
                    final long size = Files.length(fd);
                    final long addr = Files.mmap(fd, size, 0, Files.MAP_RO, MemoryTag.MMAP_PARQUET_PARTITION_DECODER);
                    try {
                        decoder.of(addr, size, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                        final ParquetFileDecoder.Metadata meta = decoder.metadata();
                        Assert.assertEquals(33, meta.getColumnCount());
                        final GenericRecordMetadata dest = new GenericRecordMetadata();
                        meta.copyToSansUnsupported(dest, true, false);
                        Assert.assertEquals(1, dest.getColumnCount());
                        Assert.assertEquals("flat_id", dest.getColumnName(0));
                    } finally {
                        Files.munmap(addr, size, MemoryTag.MMAP_PARQUET_PARTITION_DECODER);
                    }
                } finally {
                    Files.close(fd);
                }
            }

            // Server continues executing normal queries cleanly after rejecting the oversized schema.
            assertQuery("SELECT 42 AS ok").returns("ok\n42\n");
        });
    }

    @Test
    public void testParquetSelectiveFilterOnLargeTextDictionaryReturnsExactRows() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 60_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 4_096);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "snappy");
        inputRoot = root;

        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t_dict_sel AS (
                        SELECT x,
                               (x % 100)::INT k,
                               ('val_' || lpad((x % 1_500)::VARCHAR, 24, 'x'))::VARCHAR v,
                               ('str_' || lpad((x % 1_500)::VARCHAR, 24, 'y'))::STRING s,
                               ('2024-01-01'::TIMESTAMP + x * 1_000L)::TIMESTAMP ts
                        FROM long_sequence(60_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);

            final String expectedOrderSql = "SELECT x, v, s FROM t_dict_sel WHERE k < 3 ORDER BY x LIMIT 200";
            final String expectedGroupSql = "SELECT v, count() c FROM t_dict_sel WHERE k < 3 GROUP BY v ORDER BY v LIMIT 50";
            final StringSink expectedOrder = new StringSink();
            final StringSink expectedGroup = new StringSink();
            printSql(expectedOrderSql, expectedOrder);
            printSql(expectedGroupSql, expectedGroup);

            execute("INSERT INTO t_dict_sel VALUES (0, 99, 'sentinel', 'sentinel', '2024-01-02'::TIMESTAMP)");
            execute("ALTER TABLE t_dict_sel CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");
            final String relPath = partitionFile("t_dict_sel");
            final String pqOrderSql = "SELECT x, v, s FROM read_parquet('" + relPath + "') WHERE k < 3 ORDER BY x LIMIT 200";
            final String pqGroupSql = "SELECT v, count() c FROM read_parquet('" + relPath + "') WHERE k < 3 GROUP BY v ORDER BY v LIMIT 50";

            for (String readMode : new String[]{"mmap", "io"}) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, readMode);
                withQueryEngine(QueryEngine.BATCH, () -> {
                    final StringSink actualOrder = new StringSink();
                    printSql(pqOrderSql, actualOrder);
                    TestUtils.assertEquals(readMode + " order", expectedOrder, actualOrder);

                    final StringSink actualGroup = new StringSink();
                    printSql(pqGroupSql, actualGroup);
                    TestUtils.assertEquals(readMode + " group", expectedGroup, actualGroup);
                });
            }
            execute("DROP TABLE t_dict_sel");
        });
    }

    @Test
    public void testUnsealedCoveringIndexAsofJoinWithLateGrowingKeySet() throws Exception {
        for (String readMode : new String[]{"mmap", "io"}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, readMode);
            assertMemoryLeak(() -> {
                final TestWorkerPool pool = new TestWorkerPool("cov-asof", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
                TestUtils.execute(pool, (engine, compiler, ctx) -> {
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    engine.execute("CREATE TABLE rhs_cov (ts TIMESTAMP, k SYMBOL INDEX TYPE POSTING INCLUDE (px), px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                    engine.execute("CREATE TABLE rhs_ref (ts TIMESTAMP, k SYMBOL, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                    engine.execute("CREATE TABLE lhs (ts TIMESTAMP, k SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);

                    // Leave rhs_cov UNSEALED (no releaseAllWriters) with sparse multi-gen partitions across 500 keys.
                    engine.execute("""
                            INSERT INTO rhs_cov
                            SELECT dateadd('s', (x * 5)::INT, '2024-01-01T00:00:00Z'::TIMESTAMP),
                                   'S' || (x % 500),
                                   x * 1.25
                            FROM long_sequence(20_000)
                            """, ctx);
                    engine.execute("INSERT INTO rhs_ref SELECT * FROM rhs_cov", ctx);

                    // First 2_048 left rows use only 1 key ('S0'); later batches touch all 500 keys.
                    engine.execute("""
                            INSERT INTO lhs
                            SELECT dateadd('s', (x * 10)::INT, '2024-01-01T00:01:00Z'::TIMESTAMP),
                                   CASE WHEN x <= 2_048 THEN 'S0' ELSE 'S' || (x % 500) END
                            FROM long_sequence(8_000)
                            """, ctx);

                    final String covSql = "SELECT count(), round(sum(r.px), 2) FROM lhs l ASOF JOIN rhs_cov r ON (k)";
                    final String refSql = "SELECT count(), round(sum(r.px), 2) FROM lhs l ASOF JOIN rhs_ref r ON (k)";
                    TestUtils.assertSqlCursors(compiler, ctx, refSql, covSql, LOG);

                    engine.execute("DROP TABLE lhs", ctx);
                    engine.execute("DROP TABLE rhs_cov", ctx);
                    engine.execute("DROP TABLE rhs_ref", ctx);
                }, configuration, LOG);
            });
        }
    }

    @Test
    public void testWindowTopNPreservesTimestampOrderOverCoveringPostingIndex() throws Exception {
        for (String readMode : new String[]{"mmap", "io"}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, readMode);
            assertMemoryLeak(() -> {
                execute("""
                        CREATE TABLE t_cov_win (
                            ts TIMESTAMP,
                            k SYMBOL INDEX TYPE POSTING INCLUDE (v),
                            v INT
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """);
                execute("""
                        INSERT INTO t_cov_win VALUES
                            ('2024-01-01T00:00:00.000000Z', 'k1', 10),
                            ('2024-01-01T00:01:00.000000Z', 'k1', 11),
                            ('2024-01-01T00:02:00.000000Z', 'k2', 20),
                            ('2024-01-01T00:03:00.000000Z', 'k2', 21),
                            ('2024-01-01T00:04:00.000000Z', 'k3', 30)
                        """);

                withQueryEngine(QueryEngine.BATCH, () -> {
                    // 1. row_number() = 1 with WHERE k IN ('k2', 'k1') LIMIT 1 MUST pick k1 (timestamp order), not k2 (IN-list order).
                    assertQuery("""
                            SELECT k, v, ts
                            FROM (
                                SELECT k, v, ts, row_number() OVER (PARTITION BY k ORDER BY ts DESC) rn
                                FROM t_cov_win
                                WHERE k IN ('k2', 'k1')
                            )
                            WHERE rn = 1
                            LIMIT 1
                            """)
                            .timestamp("ts")
                            .returns("""
                                    k\tv\tts
                                    k1\t11\t2024-01-01T00:01:00.000000Z
                                    """);

                    // 2. Full row_number() = 1 emits in timestamp order (k1 then k2).
                    assertQuery("""
                            SELECT k, v, ts
                            FROM (
                                SELECT k, v, ts, row_number() OVER (PARTITION BY k ORDER BY ts DESC) rn
                                FROM t_cov_win
                                WHERE k IN ('k2', 'k1')
                            )
                            WHERE rn = 1
                            """)
                            .timestamp("ts")
                            .returns("""
                                    k\tv\tts
                                    k1\t11\t2024-01-01T00:01:00.000000Z
                                    k2\t21\t2024-01-01T00:03:00.000000Z
                                    """);

                    // 3. Order-observing aggregates (first/last) and SAMPLE BY over row_number() = 1 observe timestamp order.
                    assertQuery("""
                            SELECT first(k) fk, last(k) lk, count() c
                            FROM (
                                SELECT k, v, ts, row_number() OVER (PARTITION BY k ORDER BY ts DESC) rn
                                FROM t_cov_win
                                WHERE k IN ('k2', 'k1')
                            )
                            WHERE rn = 1
                            """)
                            .returns("""
                                    fk\tlk\tc
                                    k1\tk2\t2
                                    """);

                    assertQuery("""
                            SELECT ts, count() c
                            FROM (
                                SELECT k, v, ts, row_number() OVER (PARTITION BY k ORDER BY ts DESC) rn
                                FROM t_cov_win
                                WHERE k IN ('k2', 'k1')
                            )
                            WHERE rn = 1
                            SAMPLE BY 2m
                            """)
                            .timestamp("ts")
                            .returns("""
                                    ts\tc
                                    2024-01-01T00:00:00.000000Z\t1
                                    2024-01-01T00:02:00.000000Z\t1
                                    """);

                    assertQuery("""
                            SELECT ts, count() c
                            FROM (
                                SELECT k, v, ts, row_number() OVER (PARTITION BY k ORDER BY ts DESC) rn
                                FROM t_cov_win
                                WHERE k IN ('k2', 'k1')
                            )
                            WHERE rn = 1
                            SAMPLE BY 2m ALIGN TO FIRST OBSERVATION
                            """)
                            .timestamp("ts")
                            .returns("""
                                    ts\tc
                                    2024-01-01T00:01:00.000000Z\t1
                                    2024-01-01T00:03:00.000000Z\t1
                                    """);

                    // 4. Outer key filter pushed directly below an explicit LatestByPlan via
                    //    FilterPushdown.pushDownKeyConjuncts must preserve timestamp order (k1 before k2)
                    //    rather than switching to IN-list order (k2 before k1).
                    assertQuery("""
                            SELECT k, v, ts
                            FROM (
                                SELECT k, v, ts FROM t_cov_win LATEST ON ts PARTITION BY k
                            )
                            WHERE k IN ('k2', 'k1')
                            LIMIT 1
                            """)
                            .timestamp("ts")
                            .returns("""
                                    k\tv\tts
                                    k1\t11\t2024-01-01T00:01:00.000000Z
                                    """);

                    assertQuery("""
                            SELECT k, v, ts
                            FROM (
                                SELECT k, v, ts FROM t_cov_win LATEST ON ts PARTITION BY k
                            )
                            WHERE k IN ('k2', 'k1')
                            """)
                            .timestamp("ts")
                            .returns("""
                                    k\tv\tts
                                    k1\t11\t2024-01-01T00:01:00.000000Z
                                    k2\t21\t2024-01-01T00:03:00.000000Z
                                    """);

                    assertQuery("""
                            SELECT first(k) fk, last(k) lk, count() c
                            FROM (
                                SELECT k, v, ts FROM t_cov_win LATEST ON ts PARTITION BY k
                            )
                            WHERE k IN ('k2', 'k1')
                            """)
                            .returns("""
                                    fk\tlk\tc
                                    k1\tk2\t2
                                    """);

                    assertQuery("""
                            SELECT ts, count() c
                            FROM (
                                SELECT k, v, ts FROM t_cov_win LATEST ON ts PARTITION BY k
                            )
                            WHERE k IN ('k2', 'k1')
                            SAMPLE BY 2m
                            """)
                            .timestamp("ts")
                            .returns("""
                                    ts\tc
                                    2024-01-01T00:00:00.000000Z\t1
                                    2024-01-01T00:02:00.000000Z\t1
                                    """);
                });

                execute("DROP TABLE t_cov_win");
            });
        }
    }

    @Test
    public void testInnerJoinPreservesLeftOrderForPositionalConsumersAndInsertInto() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t_ord_l AS (
                        SELECT ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts,
                               x::INT id,
                               ('s' || (x % 5))::SYMBOL s
                        FROM long_sequence(300)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    CREATE TABLE t_ord_o AS (
                        SELECT ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts,
                               ('s' || (x % 5))::SYMBOL s
                        FROM long_sequence(1_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("CREATE TABLE t_ord_empty (ts TIMESTAMP, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE t_ord_np (ts TIMESTAMP, id INT, s SYMBOL) TIMESTAMP(ts) PARTITION BY NONE BYPASS WAL");

            withQueryEngine(QueryEngine.BATCH, () -> {
                execute("INSERT INTO t_ord_np SELECT l.ts, l.id, d.s FROM t_ord_l l JOIN (SELECT DISTINCT s FROM t_ord_o) d ON l.s = d.s");
                assertQuery("SELECT count() c, min(id) mn, max(id) mx FROM t_ord_np")
                        .returns("""
                                c\tmn\tmx
                                300\t1\t300
                                """);
                assertQuery("SELECT l.id, d.s FROM t_ord_l l JOIN (SELECT DISTINCT s FROM t_ord_o) d ON l.s = d.s LIMIT -2")
                        .returns("""
                                id\ts
                                299\ts4
                                300\ts0
                                """);

                // Unordered GROUP BY UNION ALL ordered empty scan must stay pinned (conjunctive total-order check).
                execute("TRUNCATE TABLE t_ord_np");
                execute("""
                        INSERT INTO t_ord_np
                        SELECT l.ts, l.id, d.s
                        FROM t_ord_l l
                        JOIN ((SELECT s FROM t_ord_o GROUP BY s) UNION ALL (SELECT s FROM t_ord_empty)) d
                          ON l.s = d.s""");
                assertQuery("SELECT count() c, min(id) mn, max(id) mx FROM t_ord_np")
                        .returns("""
                                c\tmn\tmx
                                300\t1\t300
                                """);

                // Subquery planned under HASH_BUILD (e.g., ASOF JOIN) must stay pinned and keep left timestamp order.
                execute("TRUNCATE TABLE t_ord_np");
                execute("""
                        INSERT INTO t_ord_np
                        SELECT l.ts, l.id, d.s
                        FROM t_ord_l l
                        JOIN (
                            SELECT a.ts, a.s
                            FROM (SELECT ts, s FROM t_ord_o LIMIT 5) a
                            ASOF JOIN t_ord_o b ON (s)
                        ) d
                          ON l.s = d.s""");
                assertQuery("SELECT count() c, min(id) mn, max(id) mx FROM t_ord_np")
                        .returns("""
                                c\tmn\tmx
                                300\t1\t300
                                """);

                // Deep diamond shared-plan DAG (2^25 paths via ReadPlan) joined to a scan must compile in linear time.
                String diamondProbe = "SELECT s FROM t_ord_empty";
                for (int i = 1; i <= 25; i++) {
                    final String alias = "d" + i;
                    diamondProbe = "SELECT " + alias + ".s FROM (" + diamondProbe + ") " + alias
                            + " WHERE (SELECT count() FROM t_ord_empty e WHERE e.s != " + alias + ".s) >= 0";
                }
                assertQuery("SELECT top.s, l.id FROM (" + diamondProbe + ") top JOIN t_ord_l l ON top.s = l.s")
                        .assertsPlanContaining("Hash Join");

                // Materialized CTE diamond UNION ALL joined to a scan must also stay fast and deterministic.
                final StringBuilder cteDiamondSql = new StringBuilder("WITH c0 AS MATERIALIZED (SELECT s FROM t_ord_empty)");
                for (int i = 1; i <= 8; i++) {
                    cteDiamondSql.append(", c").append(i)
                            .append(" AS MATERIALIZED (SELECT s FROM c").append(i - 1)
                            .append(" UNION ALL SELECT s FROM c").append(i - 1).append(')');
                }
                cteDiamondSql.append(" SELECT c8.s, l.id FROM c8 JOIN t_ord_l l ON c8.s = l.s");
                assertQuery(cteDiamondSql.toString()).assertsPlanContaining("Hash Join");
            });

            execute("DROP TABLE t_ord_np");
            execute("DROP TABLE t_ord_empty");
            execute("DROP TABLE t_ord_o");
            execute("DROP TABLE t_ord_l");
        });
    }

    private static String partitionFile(String table) throws Exception {
        final String directory = engine.verifyTableName(table).getDirName();
        engine.releaseInactive();
        try (Stream<java.nio.file.Path> files = java.nio.file.Files.walk(java.nio.file.Path.of(root, directory))) {
            final java.nio.file.Path file = files
                    .filter(path -> path.getFileName().toString().equals(PARQUET_PARTITION_NAME))
                    .findFirst()
                    .orElseThrow();
            return java.nio.file.Path.of(root).relativize(file).toString();
        }
    }

    private static void writeCompactFieldHeader(ByteArrayOutputStream out, int lastFieldId, int fieldId, int type) {
        final int delta = fieldId - lastFieldId;
        assert delta > 0 && delta < 16;
        out.write((delta << 4) | (type & 0x0F));
    }

    private static void writeCompactI32(ByteArrayOutputStream out, int value) {
        final int zigzag = (value << 1) ^ (value >> 31);
        writeVarint(out, zigzag & 0xFFFFFFFFL);
    }

    private static void writeCompactString(ByteArrayOutputStream out, String value) {
        final byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        writeVarint(out, bytes.length);
        out.write(bytes, 0, bytes.length);
    }

    private static void writeNestedGroupParquet(File file, String groupName, int leafCount) throws Exception {
        // Minimal Parquet file containing a 0-row FileMetaData whose schema holds one flat INT32 column ("flat_id")
        // and one nested group with `leafCount` INT32 leaves sharing `groupName`.
        final ByteArrayOutputStream footer = new ByteArrayOutputStream();
        // Field 1: version (I32 = 5) -> 2
        writeCompactFieldHeader(footer, 0, 1, 5);
        writeCompactI32(footer, 2);
        // Field 2: schema (LIST = 9 of STRUCT = 12)
        writeCompactFieldHeader(footer, 1, 2, 9);
        final int totalSchemaElems = 3 + leafCount; // root + flat_id + group + leaves
        if (totalSchemaElems < 15) {
            footer.write((totalSchemaElems << 4) | 0x0C);
        } else {
            footer.write(0xFC);
            writeVarint(footer, totalSchemaElems);
        }
        // Element 0: root group (name="schema", num_children=2)
        writeSchemaElement(footer, "schema", -1, -1, -1, 2);
        // Element 1: flat primitive column (name="flat_id", type=INT32(1), repetition=OPTIONAL(1))
        writeSchemaElement(footer, "flat_id", 1, -1, 1, -1);
        // Element 2: nested group (name=groupName, repetition=OPTIONAL(1), num_children=leafCount)
        writeSchemaElement(footer, groupName, -1, -1, 1, leafCount);
        // Elements 3..: unsupported primitive leaves (FIXED_LEN_BYTE_ARRAY(7), type_length=3)
        for (int i = 0; i < leafCount; i++) {
            writeSchemaElement(footer, "c" + i, 7, 3, 1, -1);
        }
        // Field 3: num_rows (I64 = 6) -> 0
        writeCompactFieldHeader(footer, 2, 3, 6);
        writeVarint(footer, 0);
        // Field 4: row_groups (LIST = 9 of STRUCT = 12, empty)
        writeCompactFieldHeader(footer, 3, 4, 9);
        footer.write(0x0C);
        // End of FileMetaData struct
        footer.write(0);

        final byte[] footerBytes = footer.toByteArray();
        final ByteBuffer lenBuf = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(footerBytes.length);
        try (FileOutputStream fos = new FileOutputStream(file)) {
            fos.write("PAR1".getBytes(StandardCharsets.US_ASCII));
            fos.write(footerBytes);
            fos.write(lenBuf.array());
            fos.write("PAR1".getBytes(StandardCharsets.US_ASCII));
        }
    }

    private static void writeSchemaElement(ByteArrayOutputStream out, String name, int type, int typeLength, int repetition, int numChildren) {
        int last = 0;
        if (type >= 0) {
            // Field 1: type (I32 = 5)
            writeCompactFieldHeader(out, last, 1, 5);
            writeCompactI32(out, type);
            last = 1;
        }
        if (typeLength >= 0) {
            // Field 2: type_length (I32 = 5)
            writeCompactFieldHeader(out, last, 2, 5);
            writeCompactI32(out, typeLength);
            last = 2;
        }
        if (repetition >= 0) {
            // Field 3: repetition_type (I32 = 5)
            writeCompactFieldHeader(out, last, 3, 5);
            writeCompactI32(out, repetition);
            last = 3;
        }
        // Field 4: name (BINARY = 8)
        writeCompactFieldHeader(out, last, 4, 8);
        writeCompactString(out, name);
        last = 4;
        if (numChildren >= 0) {
            // Field 5: num_children (I32 = 5)
            writeCompactFieldHeader(out, last, 5, 5);
            writeCompactI32(out, numChildren);
        }
        out.write(0); // STOP
    }

    private static void writeVarint(ByteArrayOutputStream out, long value) {
        long v = value;
        while ((v & ~0x7FL) != 0) {
            out.write((int) ((v & 0x7FL) | 0x80L));
            v >>>= 7;
        }
        out.write((int) v);
    }

    private static final class CountingReadFiles extends TestFilesFacadeImpl {
        private final ConcurrentHashMap<Long, String> fileOfFd = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<String, AtomicLong> readBytes = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<String, AtomicLong> readCalls = new ConcurrentHashMap<>();
        private final String tablePrefix;

        private CountingReadFiles(String tablePrefix) {
            this.tablePrefix = tablePrefix;
        }

        @Override
        public boolean close(long fd) {
            fileOfFd.remove(fd);
            return super.close(fd);
        }

        @Override
        public long openRO(LPSZ name) {
            return track(name, super.openRO(name));
        }

        @Override
        public long openRODirect(LPSZ name) {
            return track(name, super.openRODirect(name));
        }

        @Override
        public long openRONoCache(LPSZ name) {
            return track(name, super.openRONoCache(name));
        }

        @Override
        public long read(long fd, long buf, long size, long offset) {
            final long n = super.read(fd, buf, size, offset);
            final String fileName = fileOfFd.get(fd);
            if (fileName != null && n > 0) {
                readCalls.computeIfAbsent(fileName, k -> new AtomicLong()).incrementAndGet();
                readBytes.computeIfAbsent(fileName, k -> new AtomicLong()).addAndGet(n);
            }
            return n;
        }

        private long readBytes(String suffix) {
            long total = 0;
            for (var entry : readBytes.entrySet()) {
                if (entry.getKey().endsWith(suffix)) {
                    total += entry.getValue().get();
                }
            }
            return total;
        }

        private long readCalls(String suffix) {
            long total = 0;
            for (var entry : readCalls.entrySet()) {
                if (entry.getKey().endsWith(suffix)) {
                    total += entry.getValue().get();
                }
            }
            return total;
        }

        private void reset() {
            readCalls.clear();
            readBytes.clear();
        }

        private long track(LPSZ name, long fd) {
            if (fd > -1 && Utf8s.containsAscii(name, tablePrefix)) {
                fileOfFd.put(fd, Utf8s.stringFromUtf8Bytes(name));
            }
            return fd;
        }
    }
}
