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
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.read.FileTask;
import io.questdb.cairo.read.IoParquetFile;
import io.questdb.cairo.read.ScanReadMode;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetFileDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.BinarySequence;
import io.questdb.std.Chars;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import io.questdb.test.tools.TripAtCheckCircuitBreaker;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.Arrays;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Exhaustive tests for explicit {@code io} and {@code direct_io} read modes on {@code read_parquet()}
 * verifying zero-mmap execution, unprojected column skipping, late materialization, static & dynamic
 * pruning, dictionary filtering, {@code binary_as_string}, large footers, schema changes, fault
 * injection, memory limits, cancellation, and resumable {@code BatchOpen}.
 */
public class ReadParquetExplicitIoTest extends AbstractCairoTest {
    private static final String[] EXPLICIT_MODES = {"io", "direct_io"};

    @Override
    @Before
    public void setUp() {
        super.setUp();
        inputRoot = root;
    }

    @Override
    @After
    public void tearDown() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_READ_PARQUET_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
        super.tearDown();
    }

    @Test
    public void testAbandonWhilePendingOpenHandsOffAndSettlesCleanly() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE handoff_src AS (SELECT x::INT id, ('val_' || x)::VARCHAR v, ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts FROM long_sequence(500)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final String file = "handoff_target.parquet";
            exportTableToParquet("handoff_src", file, 250, 1024, ParquetCompression.COMPRESSION_UNCOMPRESSED);

            final CountDownLatch openEntered = new CountDownLatch(1);
            final CountDownLatch releaseOpen = new CountDownLatch(1);
            final AtomicBoolean gateOpen = new AtomicBoolean();
            final AtomicInteger handedOff = new AtomicInteger();
            final CountDownLatch settled = new CountDownLatch(1);

            final FilesFacade slowOpenFf = new TestFilesFacadeImpl() {
                private void maybeBlock(LPSZ name) {
                    if (gateOpen.get() && Utf8s.endsWithAscii(name, file)) {
                        openEntered.countDown();
                        try {
                            Assert.assertTrue("timed out waiting for releaseOpen", releaseOpen.await(10, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                }

                @Override
                public long openRODirect(LPSZ name) {
                    maybeBlock(name);
                    return super.openRODirect(name);
                }

                @Override
                public long openRONoCache(LPSZ name) {
                    maybeBlock(name);
                    return super.openRONoCache(name);
                }
            };

            final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                @Override
                public int getBatchReadWorkerCount() {
                    return 2;
                }

                @Override
                public ScanReadMode getBatchReadMode() {
                    return ScanReadMode.IO;
                }

                @Override
                public FilesFacade getFilesFacade() {
                    return slowOpenFf;
                }

                @Override
                public CharSequence getSqlCopyInputRoot() {
                    return root;
                }
            };
            try (
                    CairoEngine eng = new CairoEngine(cfg);
                    SqlCompiler compiler = eng.getSqlCompiler();
                    SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(eng, 2)
            ) {
                ctx.setQueryEngine(QueryEngine.BATCH);
                eng.getFileReadPool().setTaskReleaseObserver(new FileTask.ReleaseObserver() {
                    @Override
                    public void onHandOff(FileTask task) {
                        handedOff.incrementAndGet();
                    }

                    @Override
                    public void onSettled(FileTask task) {
                        settled.countDown();
                    }
                });
                final String sql = "SELECT count() c, sum(id) s FROM read_parquet('" + file + "')";
                try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                    gateOpen.set(true);
                    final AtomicBoolean sawPending = new AtomicBoolean();
                    final TaskWait.Sink sink = wait -> {
                        // Do not resume; caller will abandon cursor while async open is still blocked.
                        wait.close();
                    };
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        final TaskWait.Sink prevSink = TaskWait.enter(sink);
                        try {
                            cursor.hasNext();
                        } catch (QueryPendingException e) {
                            sawPending.set(true);
                        } finally {
                            TaskWait.enter(prevSink);
                            // Ensure worker is inside open before abandoning cursor
                            Assert.assertTrue("open task should enter worker", openEntered.await(10, TimeUnit.SECONDS));
                        }
                    }
                    Assert.assertTrue("expected QueryPendingException while async open ran", sawPending.get());
                    Assert.assertEquals("expected in-flight open task to be handed off", 1, handedOff.get());
                    releaseOpen.countDown();
                    Assert.assertTrue("handed-off open task must settle cleanly", settled.await(10, TimeUnit.SECONDS));

                    // Subsequent clean execution on the same factory succeeds
                    gateOpen.set(false);
                    final StringSink out = new StringSink();
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), out);
                    }
                    TestUtils.assertEquals("c\ts\n500\t125250\n", out);
                } finally {
                    releaseOpen.countDown();
                    eng.getFileReadPool().setTaskReleaseObserver(null);
                }
            }
        });
    }

    @Test
    public void testAllTypesAndValueClassesParity() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE all_types (
                        b BOOLEAN,
                        by BYTE,
                        sh SHORT,
                        ch CHAR,
                        i INT,
                        l LONG,
                        f FLOAT,
                        d DOUBLE,
                        dt DATE,
                        ts TIMESTAMP,
                        v VARCHAR,
                        s STRING,
                        sym SYMBOL,
                        u UUID,
                        ip IPv4,
                        dec DECIMAL(18, 4),
                        arr DOUBLE[],
                        all_null LONG
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

            execute("""
                    INSERT INTO all_types VALUES
                    (true, 1, -32767, 'A', -2147483647, -9223372036854775807L, -1.5f, -0.0d, '1969-12-31T23:59:59.000Z', '2024-01-01T00:00:00.000000Z', 'short', 'str_1', 'symA', '11111111-2222-3333-4444-555555555555', '10.0.0.1', 12345.6789m, ARRAY[1.0, 2.5, null], null),
                    (false, 0, 0, 'Z', 0, 0L, 0.0f, 0.0d, '1970-01-01T00:00:00.000Z', '2024-01-01T00:01:00.000000Z', '', '', 'symB', null, '255.255.255.255', -0.0001m, ARRAY[], null),
                    (true, -128, 32767, '9', 2147483647, 9223372036854775807L, 3.4028235E38f, 1.7976931348623157E308d, '2099-02-28T12:34:56.789Z', '2024-01-01T00:02:00.000000Z', 'non_inlined_zero_copy_utf8_🚀_日本語_payload_value_0003', 'long_string_payload_value_0003', 'symA', 'ffffffff-ffff-ffff-ffff-ffffffffffff', '0.0.0.0', 99999999999999.9999m, ARRAY[-1.25, 3.75], null),
                    (false, 127, 42, ' ', null, null, null, null, null, '2024-01-01T00:03:00.000000Z', null, null, null, null, null, null, null, null),
                    (true, -1, -1, 'x', -1, -1L, 'Infinity'::FLOAT, '-Infinity'::DOUBLE, '2024-02-29T00:00:00.000Z', '2024-01-01T00:04:00.000000Z', 'another_non_inlined_varchar_value_for_zero_copy_pinning', 'str_5', 'symC', '00000000-0000-0000-0000-000000000001', '192.168.1.42', 0.0000m, ARRAY[0.0], null)""");

            final String file = "all_types_uncompressed.parquet";
            exportTableToParquet("all_types", file, 2, 256, ParquetCompression.COMPRESSION_UNCOMPRESSED);
            final String compressedFile = "all_types_zstd.parquet";
            exportTableToParquet("all_types", compressedFile, 2, 256, ParquetCompression.COMPRESSION_ZSTD);

            final String expectedFiltered = """
                    i\tl\tv\tsym\tdec\tarr\tall_null
                    -2147483647\t-9223372036854775807\tshort\tsymA\t12345.6789\t[1.0,2.5,null]\tnull
                    0\t0\t\tsymB\t-0.0001\t[]\tnull
                    2147483647\t9223372036854775807\tnon_inlined_zero_copy_utf8_🚀_日本語_payload_value_0003\tsymA\t99999999999999.9999\t[-1.25,3.75]\tnull
                    -1\t-1\tanother_non_inlined_varchar_value_for_zero_copy_pinning\tsymC\t0.0000\t[0.0]\tnull
                    """;
            final String expectedByV = """
                    v\tc
                    \t1
                    \t1
                    another_non_inlined_varchar_value_for_zero_copy_pinning\t1
                    non_inlined_zero_copy_utf8_🚀_日本語_payload_value_0003\t1
                    short\t1
                    """;
            final String expectedBySym = """
                    sym\tc\tsi
                    \t1\tnull
                    symA\t2\t0
                    symB\t1\t0
                    symC\t1\t-1
                    """;
            final String nativeAllRows = runBatchInMode("mmap", "SELECT * FROM all_types ORDER BY ts");
            Assert.assertEquals(6, nativeAllRows.lines().count());

            for (String pq : new String[]{file, compressedFile}) {
                assertAllModesMatchExpected("SELECT * FROM read_parquet('" + pq + "') ORDER BY ts", nativeAllRows);
                assertAllModesMatchExpected(
                        "SELECT i, l, v, sym, dec, arr, all_null FROM read_parquet('" + pq + "') WHERE i IS NOT NULL ORDER BY ts",
                        expectedFiltered
                );
                assertAllModesMatchExpected(
                        "SELECT v, count() c FROM read_parquet('" + pq + "') GROUP BY v ORDER BY v",
                        expectedByV
                );
                assertAllModesMatchExpected(
                        "SELECT sym, count() c, sum(i) si FROM read_parquet('" + pq + "') GROUP BY sym ORDER BY sym",
                        expectedBySym
                );
            }
        });
    }

    @Test
    public void testBinaryAsStringParity() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE bin_tbl (id INT, bcol BINARY, tag VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final long baseTs = 1_704_067_200_000_000L;
            try (TableWriter writer = newOffPoolWriter("bin_tbl")) {
                for (int i = 1; i <= 2_500; i++) {
                    final TableWriter.Row row = writer.newRow(baseTs + i * 1_000_000L);
                    row.putInt(0, i);
                    if (i % 19 == 0) {
                        // leave null
                    } else if (i % 17 == 0) {
                        row.putBin(1, new ByteArrayBinarySequence(new byte[0]));
                    } else if (i % 13 == 0) {
                        row.putBin(1, new ByteArrayBinarySequence(("utf8_🚀_日本語_13_" + i).getBytes(StandardCharsets.UTF_8)));
                    } else {
                        row.putBin(1, new ByteArrayBinarySequence(("payload_str_" + (i % 11) + "_long_zero_copy_slice_" + i).getBytes(StandardCharsets.UTF_8)));
                    }
                    row.putVarchar(2, new Utf8String("tag_" + (i % 7)));
                    row.append();
                }
                writer.commit();
            }

            final String file = "bin_as_string.parquet";
            exportTableToParquet("bin_tbl", file, 500, 1024, ParquetCompression.COMPRESSION_ZSTD);

            final StringSink expectedGt2000 = new StringSink();
            expectedGt2000.put("id\tbcol\n");
            for (int i = 2_001; i <= 2_500; i++) {
                expectedGt2000.put(i).put('\t');
                final String s = binaryTestString(i);
                if (s != null) {
                    expectedGt2000.put(s);
                }
                expectedGt2000.put('\n');
            }

            byte[] minBytes = null;
            byte[] maxBytes = null;
            String minStr = null;
            String maxStr = null;
            for (int i = 500; i < 1_500; i++) {
                final String s = binaryTestString(i);
                if (s == null) {
                    continue;
                }
                final byte[] b = s.getBytes(StandardCharsets.UTF_8);
                if (minBytes == null || Arrays.compareUnsigned(b, minBytes) < 0) {
                    minBytes = b;
                    minStr = s;
                }
                if (maxBytes == null || Arrays.compareUnsigned(b, maxBytes) > 0) {
                    maxBytes = b;
                    maxStr = s;
                }
            }
            final String expectedRangeAgg = "c\tmn\tmx\n1000\t" + minStr + '\t' + maxStr + '\n';

            final StringSink expectedRawBin = new StringSink();
            expectedRawBin.put("id\tbcol\n");
            for (int i = 1; i < 25; i++) {
                expectedRawBin.put(i).put('\t');
                final String s = binaryTestString(i);
                if (s != null) {
                    Chars.toSink(new ByteArrayBinarySequence(s.getBytes(StandardCharsets.UTF_8)), expectedRawBin);
                }
                expectedRawBin.put('\n');
            }

            final StringSink expectedLike13 = new StringSink();
            expectedLike13.put("id\tl\n");
            for (int i = 1; i <= 2_500; i++) {
                final String s = binaryTestString(i);
                if (s != null && matchesLikePercentUnderscore13UnderscorePercent(s)) {
                    expectedLike13.put(i).put('\t').put(s.codePointCount(0, s.length())).put('\n');
                }
            }

            assertAllModesMatchExpected(
                    "SELECT id, bcol FROM read_parquet('" + file + "', true) WHERE id > 2_000 ORDER BY id",
                    expectedGt2000.toString()
            );
            assertAllModesMatchExpected(
                    "SELECT count() c, min(bcol) mn, max(bcol) mx FROM read_parquet('" + file + "', true) WHERE id >= 500 AND id < 1_500",
                    expectedRangeAgg
            );
            assertAllModesMatchExpected(
                    "SELECT id, bcol FROM read_parquet('" + file + "', false) WHERE id < 25 ORDER BY id",
                    expectedRawBin.toString()
            );
            assertAllModesMatchExpected(
                    "SELECT id, length(bcol) l FROM read_parquet('" + file + "', true) WHERE bcol LIKE '%_13_%' ORDER BY id",
                    expectedLike13.toString()
            );
        });
    }

    @Test
    public void testClickBenchShapesAndContextsParity() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE cb_src AS (
                        SELECT
                            x::INT id,
                            (x % 23)::INT grp,
                            ('cat_' || (x % 11))::VARCHAR cat,
                            ('long_non_inlined_url_value_for_zero_copy_borrow_' || (x % 37) || '_row_' || x)::VARCHAR url,
                            (x * 1.25)::DOUBLE val,
                            ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(6_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

            final String file = "clickbench_shapes.parquet";
            exportTableToParquet("cb_src", file, 750, 2048, ParquetCompression.COMPRESSION_SNAPPY);

            final String srcToken = "read_parquet('" + file + "')";
            final String[] nativeParityQueries = {
                    // Narrow projection
                    "SELECT count() c, sum(id) s, min(val) mn, max(val) mx FROM " + srcToken,
                    // GROUP BY dictionary column (LAYOUT_DICT)
                    "SELECT cat, count() c, sum(val) sv FROM " + srcToken + " GROUP BY cat ORDER BY c DESC, cat",
                    // Late materialization + ORDER BY + LIMIT
                    "SELECT id, cat, url FROM " + srcToken + " WHERE grp = 7 AND id > 1_000 ORDER BY id DESC LIMIT 25",
                    // LIMIT lo, hi and negative LIMIT
                    "SELECT id, cat FROM " + srcToken + " ORDER BY id LIMIT 10, 20",
                    "SELECT id, cat FROM " + srcToken + " ORDER BY id LIMIT -15",
                    // CTE + Subquery
                    "WITH q AS (SELECT id, cat, val FROM " + srcToken + " WHERE id <= 3_000) SELECT cat, count() c, sum(val) s FROM q GROUP BY cat ORDER BY cat",
                    // Window function
                    "SELECT id, cat, row_number() OVER (PARTITION BY cat ORDER BY id) rn FROM " + srcToken + " WHERE id <= 100 ORDER BY id",
                    // Set operations
                    "SELECT id FROM " + srcToken + " WHERE id <= 50 UNION ALL SELECT id FROM " + srcToken + " WHERE id >= 5_980 ORDER BY id",
                    "SELECT id FROM " + srcToken + " WHERE id <= 100 INTERSECT SELECT id FROM " + srcToken + " WHERE id >= 90 AND id <= 120 ORDER BY id",
                    "SELECT id FROM " + srcToken + " WHERE id <= 20 EXCEPT SELECT id FROM " + srcToken + " WHERE id <= 15 ORDER BY id",
                    // SAMPLE BY
                    "SELECT ts, count() c, sum(id) s FROM " + srcToken + " SAMPLE BY 10m ORDER BY ts",
            };

            for (String sql : nativeParityQueries) {
                final String nativeExpected = runBatchInMode("mmap", sql.replace(srcToken, "cb_src"));
                assertAllModesMatchExpected(sql, nativeExpected);
            }

            // Explicit independently computed assertions on representative shapes
            assertAllModesMatchExpected(
                    "SELECT count() c, sum(id) s, min(val) mn, max(val) mx FROM " + srcToken,
                    "c\ts\tmn\tmx\n6000\t18003000\t1.25\t7500.0\n"
            );
            assertAllModesMatchExpected(
                    "SELECT id FROM " + srcToken + " WHERE id <= 20 EXCEPT SELECT id FROM " + srcToken + " WHERE id <= 15 ORDER BY id",
                    "id\n16\n17\n18\n19\n20\n"
            );

            // Hints override: verify against Java-computed category counts
            final long[] catCounts = new long[11];
            for (int x = 1; x <= 6_000; x++) {
                catCounts[x % 11]++;
            }
            final String[] sortedCats = new String[11];
            for (int i = 0; i < 11; i++) {
                sortedCats[i] = "cat_" + i;
            }
            Arrays.sort(sortedCats);
            final StringSink expectedCats = new StringSink();
            expectedCats.put("cat\tc\n");
            for (String cat : sortedCats) {
                final int idx = Integer.parseInt(cat.substring(4));
                expectedCats.put(cat).put('\t').put(catCounts[idx]).put('\n');
            }
            for (String hint : new String[]{"io", "direct_io", "mmap"}) {
                assertAllModesMatchExpected(
                        "SELECT /*+ read_mode(" + hint + ") */ cat, count() c FROM " + srcToken + " GROUP BY cat ORDER BY cat",
                        expectedCats.toString()
                );
            }

            // Page frame consumer downgrade: verify all batch modes agree cleanly
            final String touchSql = "SELECT touch(SELECT id FROM " + srcToken + ")";
            final String touchMmap = runBatchInMode("mmap", touchSql);
            TestUtils.assertContains(touchMmap, "\"data_pages\":");
            assertAllModesMatchExpected(touchSql, touchMmap);

            // Also verify ReadParquetRecordCursorFactory (parallel_read_parquet=false) in batch explicit modes.
            final long[] catGt500Count = new long[11];
            final long[] catGt500Sum = new long[11];
            for (int x = 501; x <= 6_000; x++) {
                final int idx = x % 11;
                catGt500Count[idx]++;
                catGt500Sum[idx] += x;
            }
            final StringSink expectedGt500 = new StringSink();
            expectedGt500.put("cat\tc\ts\n");
            for (String cat : sortedCats) {
                final int idx = Integer.parseInt(cat.substring(4));
                expectedGt500.put(cat).put('\t').put(catGt500Count[idx]).put('\t').put(catGt500Sum[idx]).put('\n');
            }
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_READ_PARQUET_ENABLED, "false");
            try {
                final String serialPqSql = "SELECT cat, count() c, sum(id) s FROM " + srcToken + " WHERE id > 500 GROUP BY cat ORDER BY cat";
                for (String mode : EXPLICIT_MODES) {
                    TestUtils.assertEquals(mode, expectedGt500.toString(), runBatchInMode(mode, serialPqSql));
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_PARALLEL_READ_PARQUET_ENABLED, "true");
            }

            // Bind variables: id in [1_000, 2_000] -> 1001 rows, sum = 1001 * 3000 / 2 = 1501500
            final String expectedBind = "c\ts\n1001\t1501500\n";
            for (String mode : EXPLICIT_MODES) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                final String bindSql = "SELECT count() c, sum(id) s FROM " + srcToken + " WHERE id >= $1 AND id <= $2";
                final StringSink actual = new StringSink();
                final QueryEngine prev = sqlExecutionContext.getQueryEngine();
                try {
                    sqlExecutionContext.getBindVariableService().clear();
                    sqlExecutionContext.getBindVariableService().setInt(0, 1_000);
                    sqlExecutionContext.getBindVariableService().setInt(1, 2_000);
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    printSql(bindSql, actual);
                    TestUtils.assertEquals(mode, expectedBind, actual);
                } finally {
                    sqlExecutionContext.setQueryEngine(prev);
                    sqlExecutionContext.getBindVariableService().clear();
                }
            }
        });
    }

    @Test
    public void testCorruptAndHostileFilesFailCleanlyWithoutLeaks() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE good_src AS (SELECT x::INT id, ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            exportTableToParquet("good_src", "good.parquet", 50, 1024, ParquetCompression.COMPRESSION_UNCOMPRESSED);

            // 1. Too small (< 12 bytes)
            Files.write(java.nio.file.Path.of(root, "too_small.parquet"), new byte[]{1, 2, 3, 4, 5});

            // 2. Bad trailing magic
            final byte[] badMagic = new byte[64];
            System.arraycopy("PAR1".getBytes(StandardCharsets.US_ASCII), 0, badMagic, 0, 4);
            System.arraycopy("NOPE".getBytes(StandardCharsets.US_ASCII), 0, badMagic, 60, 4);
            Files.write(java.nio.file.Path.of(root, "bad_magic.parquet"), badMagic);

            // 3. Zero footer length
            final byte[] zeroFooter = new byte[64];
            System.arraycopy("PAR1".getBytes(StandardCharsets.US_ASCII), 0, zeroFooter, 0, 4);
            ByteBuffer.wrap(zeroFooter, 56, 4).order(ByteOrder.LITTLE_ENDIAN).putInt(0);
            System.arraycopy("PAR1".getBytes(StandardCharsets.US_ASCII), 0, zeroFooter, 60, 4);
            Files.write(java.nio.file.Path.of(root, "zero_footer.parquet"), zeroFooter);

            // 4. Footer length larger than file size - 12
            final byte[] hugeFooter = new byte[64];
            System.arraycopy("PAR1".getBytes(StandardCharsets.US_ASCII), 0, hugeFooter, 0, 4);
            ByteBuffer.wrap(hugeFooter, 56, 4).order(ByteOrder.LITTLE_ENDIAN).putInt(1000);
            System.arraycopy("PAR1".getBytes(StandardCharsets.US_ASCII), 0, hugeFooter, 60, 4);
            Files.write(java.nio.file.Path.of(root, "huge_footer.parquet"), hugeFooter);

            // 5. Hostile > 128 MiB unsigned footer length (0x7FFF_FFFF)
            final byte[] hostileFooter = new byte[64];
            System.arraycopy("PAR1".getBytes(StandardCharsets.US_ASCII), 0, hostileFooter, 0, 4);
            ByteBuffer.wrap(hostileFooter, 56, 4).order(ByteOrder.LITTLE_ENDIAN).putInt(0x7FFF_FFFF);
            System.arraycopy("PAR1".getBytes(StandardCharsets.US_ASCII), 0, hostileFooter, 60, 4);
            Files.write(java.nio.file.Path.of(root, "hostile_footer.parquet"), hostileFooter);

            // 6. Corrupt Thrift footer bytes
            final byte[] corruptThrift = new byte[64];
            System.arraycopy("PAR1".getBytes(StandardCharsets.US_ASCII), 0, corruptThrift, 0, 4);
            for (int i = 40; i < 56; i++) {
                corruptThrift[i] = (byte) 0xFF;
            }
            ByteBuffer.wrap(corruptThrift, 56, 4).order(ByteOrder.LITTLE_ENDIAN).putInt(16);
            System.arraycopy("PAR1".getBytes(StandardCharsets.US_ASCII), 0, corruptThrift, 60, 4);
            Files.write(java.nio.file.Path.of(root, "corrupt_thrift.parquet"), corruptThrift);

            final String[] badFiles = {
                    "nonexistent.parquet",
                    "too_small.parquet",
                    "bad_magic.parquet",
                    "zero_footer.parquet",
                    "huge_footer.parquet",
                    "hostile_footer.parquet",
                    "corrupt_thrift.parquet",
            };

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String mode : EXPLICIT_MODES) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                    for (String bad : badFiles) {
                        try {
                            printSql("SELECT * FROM read_parquet('" + bad + "')", new StringSink());
                            Assert.fail("expected error for " + bad + " in mode " + mode);
                        } catch (SqlException | CairoException expected) {
                            // Expected failure; verify no leak and engine remains healthy.
                        }
                    }
                    // Verify healthy query still succeeds after every error.
                    final StringSink sink = new StringSink();
                    printSql("SELECT count() c, sum(id) s FROM read_parquet('good.parquet')", sink);
                    TestUtils.assertEquals("c\ts\n100\t5050\n", sink);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testHostileFooterExceeding128MiBCapAndOfFooterGuards() throws Exception {
        assertMemoryLeak(() -> {
            final String file = "synthetic_huge_footer.parquet";
            Files.write(java.nio.file.Path.of(root, file), new byte[64]);

            final AtomicLong fakeFileSize = new AtomicLong();
            final AtomicInteger fakeFooterLen = new AtomicInteger();
            final AtomicInteger readCalls = new AtomicInteger();
            final Set<Long> targetFds = ConcurrentHashMap.newKeySet();

            final FilesFacade hostileFf = new TestFilesFacadeImpl() {
                private boolean isTarget(LPSZ name) {
                    return Utf8s.endsWithAscii(name, file);
                }

                @Override
                public boolean close(long fd) {
                    targetFds.remove(fd);
                    return super.close(fd);
                }

                @Override
                public long length(long fd) {
                    if (targetFds.contains(fd)) {
                        return fakeFileSize.get();
                    }
                    return super.length(fd);
                }

                @Override
                public long openRODirect(LPSZ name) {
                    final long fd = super.openRODirect(name);
                    if (fd >= 0 && isTarget(name)) {
                        targetFds.add(fd);
                    }
                    return fd;
                }

                @Override
                public long openRONoCache(LPSZ name) {
                    final long fd = super.openRONoCache(name);
                    if (fd >= 0 && isTarget(name)) {
                        targetFds.add(fd);
                    }
                    return fd;
                }

                @Override
                public long read(long fd, long buf, long len, long offset) {
                    if (targetFds.contains(fd)) {
                        readCalls.incrementAndGet();
                        final long size = fakeFileSize.get();
                        final long avail = Math.min(len, Math.max(0L, size - offset));
                        if (avail >= 8 && offset + avail == size) {
                            final long trailer = avail - 8;
                            Unsafe.getUnsafe().putInt(buf + trailer, fakeFooterLen.get());
                            Unsafe.getUnsafe().putInt(buf + trailer + 4, 'P' | ('A' << 8) | ('R' << 16) | ('1' << 24));
                        }
                        return avail;
                    }
                    return super.read(fd, buf, len, offset);
                }
            };

            final long[][] cases = {
                    // (128 MiB + 1 byte) inside a 129 MiB virtual file: passes fileSize - 12 check, hits 128 MiB cap.
                    {(128L << 20) + (1L << 20), (128 << 20) + 1},
                    // Unsigned 0x8000_0000 (2 GiB) inside a 3 GiB virtual file: verifies unsigned length & 128 MiB cap.
                    {3L << 30, 0x8000_0000},
            };

            try (Path p = new Path().of(root).concat(file)) {
                for (long[] tc : cases) {
                    fakeFileSize.set(tc[0]);
                    fakeFooterLen.set((int) tc[1]);
                    for (boolean isDirect : new boolean[]{false, true}) {
                        readCalls.set(0);
                        try (ParquetFileDecoder dec = new ParquetFileDecoder()) {
                            IoParquetFile.readFooterOnly(hostileFf, p.$(), isDirect, dec);
                            Assert.fail("expected hostile footer rejection for len=" + Integer.toUnsignedLong((int) tc[1]));
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "invalid parquet footer length");
                        }
                        // Rejected on the initial tail read before attempting any second pread or huge malloc.
                        Assert.assertEquals("hostile footer must fail on initial tail read", 1, readCalls.get());
                    }
                }
            }

            // Direct ParquetFileDecoder.ofFooter boundary guards (must hold identically under -ea and -da).
            final long buf = Unsafe.malloc(64, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
            try (ParquetFileDecoder dec = new ParquetFileDecoder()) {
                final long[][] badArgs = {
                        {0L, 16L, 64L},
                        {buf, 0L, 64L},
                        {buf, -1L, 64L},
                        {buf, (128L << 20) + 1L, 256L << 20},
                        {buf, 16L, 0L},
                        {buf, 16L, -8L},
                };
                for (long[] args : badArgs) {
                    try {
                        dec.ofFooter(args[0], args[1], args[2], MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                        Assert.fail("expected CairoException for ofFooter(" + args[0] + ", " + args[1] + ", " + args[2] + ")");
                    } catch (CairoException expected) {
                        // expected
                    }
                }
            } finally {
                Unsafe.free(buf, 64, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
            }
        });
    }

    @Test
    public void testEmptySingleRowMultiRowGroupPrefetchAndRepeatedExecution() throws Exception {
        assertMemoryLeak(() -> {
            // Single-row file
            execute("CREATE TABLE one_row AS (SELECT 42::INT id, 'only_one_row_non_inlined_value'::VARCHAR v, '2024-01-01T00:00:00.000000Z'::TIMESTAMP ts) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            exportTableToParquet("one_row", "one_row.parquet", 10, 1024, ParquetCompression.COMPRESSION_UNCOMPRESSED);

            // Empty Parquet files: both 0-row-group file and file with an empty row group
            copyResourceToRoot("/sqllogictest/data/parquet-testing/partial_field_ids_empty.parquet", "empty_no_rg.parquet");
            copyResourceToRoot("/parquet-unordered/empty_row_group.parquet", "empty_rg.parquet");

            // Multi-row-group file (12 row groups) to exercise cross-RG async read-ahead prefetch
            execute("""
                    CREATE TABLE multi_rg AS (
                        SELECT
                            x::INT id,
                            ('rg_payload_non_inlined_string_value_' || x)::VARCHAR v,
                            ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(12_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            exportTableToParquet("multi_rg", "multi_rg.parquet", 1_000, 2048, ParquetCompression.COMPRESSION_ZSTD);

            final StringSink expectedMultiTop20 = new StringSink();
            expectedMultiTop20.put("id\tv\n");
            for (int i = 1; i <= 20; i++) {
                expectedMultiTop20.put(i).put("\trg_payload_non_inlined_string_value_").put(i).put('\n');
            }

            assertAllModesMatchExpected("SELECT count() c, sum(id) s FROM read_parquet('one_row.parquet')", "c\ts\n1\t42\n");
            assertAllModesMatchExpected(
                    "SELECT id, v FROM read_parquet('one_row.parquet') ORDER BY id LIMIT 20",
                    "id\tv\n42\tonly_one_row_non_inlined_value\n"
            );
            assertAllModesMatchExpected("SELECT count() c, sum(id) s FROM read_parquet('multi_rg.parquet')", "c\ts\n12000\t72006000\n");
            assertAllModesMatchExpected(
                    "SELECT id, v FROM read_parquet('multi_rg.parquet') ORDER BY id LIMIT 20",
                    expectedMultiTop20.toString()
            );
            // 0-row-group empty file
            final String emptyNoRgSelectAll = "SELECT * FROM read_parquet('empty_no_rg.parquet')";
            final String emptyNoRgHeader = runBatchInMode("mmap", emptyNoRgSelectAll);
            Assert.assertEquals("expected header-only output for empty_no_rg.parquet", 1, emptyNoRgHeader.lines().count());
            assertAllModesMatchExpected(emptyNoRgSelectAll, emptyNoRgHeader);
            assertAllModesMatchExpected("SELECT count() c FROM read_parquet('empty_no_rg.parquet')", "c\n0\n");

            // File containing an empty row group alongside non-empty row groups (4 rows total)
            final String emptyRgSelectAll = "SELECT * FROM read_parquet('empty_rg.parquet')";
            final String emptyRgExpected = runBatchInMode("mmap", emptyRgSelectAll);
            Assert.assertEquals("expected header + 4 rows for empty_rg.parquet", 5, emptyRgExpected.lines().count());
            assertAllModesMatchExpected(emptyRgSelectAll, emptyRgExpected);
            assertAllModesMatchExpected("SELECT count() c FROM read_parquet('empty_rg.parquet')", "c\n4\n");
            assertAllModesMatchExpected(
                    "SELECT ts FROM read_parquet('empty_rg.parquet') ORDER BY ts",
                    """
                            ts
                            2024-01-01T00:00:00.000000Z
                            2024-01-02T00:00:00.000000Z
                            2024-01-03T00:00:00.000000Z
                            2024-01-04T00:00:00.000000Z
                            """
            );

            // Repeated execution of the SAME compiled factory (plan cache reuse) in io and direct_io
            final String expectedRepeated = "c\ts\tmn\tmx\n10000\t70005000\trg_payload_non_inlined_string_value_10000\trg_payload_non_inlined_string_value_9999\n";
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String mode : EXPLICIT_MODES) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                    final String sql = "SELECT count() c, sum(id) s, min(v) mn, max(v) mx FROM read_parquet('multi_rg.parquet') WHERE id > 2_000";
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int run = 0; run < 3; run++) {
                            final StringSink actual = new StringSink();
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                CursorPrinter.println(cursor, factory.getMetadata(), actual);
                            }
                            TestUtils.assertEquals("run " + run + " in mode " + mode, expectedRepeated, actual);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testFilesFacadeFaultInjection() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE fault_src AS (
                        SELECT
                            x::INT id,
                            ('fault_payload_non_inlined_' || x)::VARCHAR v,
                            ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(2_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            final String file = "fault_target.parquet";
            exportTableToParquet("fault_src", file, 500, 1024, ParquetCompression.COMPRESSION_UNCOMPRESSED);

            final AtomicBoolean failOpen = new AtomicBoolean();
            final AtomicInteger failReadAtCall = new AtomicInteger(-1);
            final AtomicInteger shortReadAtCall = new AtomicInteger(-1);
            final AtomicInteger readCounter = new AtomicInteger();

            final FilesFacade faultFf = new TestFilesFacadeImpl() {
                private boolean isTarget(LPSZ name) {
                    return Utf8s.endsWithAscii(name, file);
                }

                @Override
                public long openRODirect(LPSZ name) {
                    if (isTarget(name) && failOpen.get()) {
                        return -1;
                    }
                    return super.openRODirect(name);
                }

                @Override
                public long openRONoCache(LPSZ name) {
                    if (isTarget(name) && failOpen.get()) {
                        return -1;
                    }
                    return super.openRONoCache(name);
                }

                @Override
                public long read(long fd, long buf, long len, long offset) {
                    final int call = readCounter.incrementAndGet();
                    if (call == failReadAtCall.get()) {
                        return -1;
                    }
                    if (call == shortReadAtCall.get()) {
                        return Math.min(4, len);
                    }
                    return super.read(fd, buf, len, offset);
                }
            };

            for (String mode : EXPLICIT_MODES) {
                final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                    @Override
                    public ScanReadMode getBatchReadMode() {
                        return ScanReadMode.of(mode);
                    }

                    @Override
                    public FilesFacade getFilesFacade() {
                        return faultFf;
                    }

                    @Override
                    public CharSequence getSqlCopyInputRoot() {
                        return root;
                    }
                };
                try (
                        CairoEngine eng = new CairoEngine(cfg);
                        SqlCompiler compiler = eng.getSqlCompiler();
                        SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(eng, 2)
                ) {
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    final String sql = "SELECT count() c, sum(id) s FROM read_parquet('" + file + "') WHERE v IS NOT NULL";

                    // Compile once cleanly so execution-time faults hit IoParquetScan directly.
                    failOpen.set(false);
                    failReadAtCall.set(-1);
                    shortReadAtCall.set(-1);
                    try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                        // 1. Open failure
                        failOpen.set(true);
                        assertFailsExecution(factory, ctx, "open failure in " + mode);
                        failOpen.set(false);

                        // 2. Footer read failure (1st pread)
                        readCounter.set(0);
                        failReadAtCall.set(1);
                        assertFailsExecution(factory, ctx, "footer read failure in " + mode);
                        failReadAtCall.set(-1);

                        // 3. Footer short read (1st pread)
                        readCounter.set(0);
                        shortReadAtCall.set(1);
                        assertFailsExecution(factory, ctx, "footer short read in " + mode);
                        shortReadAtCall.set(-1);

                        // 4. Data chunk read failure (2nd pread)
                        readCounter.set(0);
                        failReadAtCall.set(2);
                        assertFailsExecution(factory, ctx, "chunk read failure in " + mode);
                        failReadAtCall.set(-1);

                        // 5. Data chunk short read (2nd pread)
                        readCounter.set(0);
                        shortReadAtCall.set(2);
                        assertFailsExecution(factory, ctx, "chunk short read in " + mode);
                        shortReadAtCall.set(-1);

                        // 6. Clean execution still succeeds on the same factory after all faults!
                        final StringSink sink = new StringSink();
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            CursorPrinter.println(cursor, factory.getMetadata(), sink);
                        }
                        TestUtils.assertEquals("c\ts\n2000\t2001000\n", sink);
                    }
                }
            }
        });
    }

    @Test
    public void testLargeFooterOver64KiB() throws Exception {
        assertMemoryLeak(() -> {
            // Create a table with 25 columns and 100 small row groups so Thrift footer > 64 KiB
            // (forces the 2nd aligned pread path in IoParquetFile.readFooterFromFd).
            final StringBuilder ddl = new StringBuilder("CREATE TABLE wide_footer (");
            for (int c = 0; c < 25; c++) {
                ddl.append("col_with_descriptive_name_").append(c).append(" LONG, ");
            }
            ddl.append("ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute(ddl.toString());

            final StringBuilder ins = new StringBuilder("INSERT INTO wide_footer SELECT ");
            for (int c = 0; c < 25; c++) {
                ins.append("x + ").append(c).append(", ");
            }
            ins.append("('2024-01-01'::TIMESTAMP + x * 1_000L)::TIMESTAMP FROM long_sequence(2_500)");
            execute(ins.toString());

            final String file = "large_footer.parquet";
            // 2500 rows / 25 rows per RG = 100 RGs * 25 columns = 2500 ColumnChunk metadata entries (> 120 KiB footer)
            exportTableToParquet("wide_footer", file, 25, 1024, ParquetCompression.COMPRESSION_UNCOMPRESSED);

            final byte[] raw = Files.readAllBytes(java.nio.file.Path.of(root, file));
            final int footerLen = ByteBuffer.wrap(raw, raw.length - 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
            Assert.assertTrue("expected footer > 64 KiB to exercise 2nd pread, got " + footerLen, footerLen > (64 << 10));

            assertAllModesMatchExpected(
                    "SELECT count() c, sum(col_with_descriptive_name_0) s0, sum(col_with_descriptive_name_24) s24 FROM read_parquet('" + file + "')",
                    "c\ts0\ts24\n2500\t3126250\t3186250\n"
            );
        });
    }

    @Test
    public void testMemoryLimitOomCancellationAndPendingInjection() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE mem_src AS (
                        SELECT
                            x::INT id,
                            ('memory_limit_test_payload_string_0123456789_' || x)::VARCHAR v1,
                            ('second_payload_column_abcdef0123456789_' || x)::VARCHAR v2,
                            ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(8_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            final String file = "mem_limit.parquet";
            exportTableToParquet("mem_src", file, 1_000, 2048, ParquetCompression.COMPRESSION_ZSTD);

            final String sql = "SELECT count() c, sum(id) s, min(v1) m1, max(v2) m2 FROM read_parquet('" + file + "')";
            final String expected = "c\ts\tm1\tm2\n8000\t32004000\tmemory_limit_test_payload_string_0123456789_1\tsecond_payload_column_abcdef0123456789_999\n";
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();

            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                for (String mode : EXPLICIT_MODES) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);

                    // 1. Tight memory limit that triggers windowed decoding & backpressure yet succeeds cleanly
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L << 20);
                    final StringSink actual = new StringSink();
                    printSql(sql, actual);
                    TestUtils.assertEquals("tight memory limit in " + mode, expected, actual);

                    // 2. Ultra-tight memory limit that triggers OOM cleanly with zero native leaks
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16L << 10);
                    try {
                        printSql("SELECT id, v1, v2 FROM read_parquet('" + file + "') ORDER BY v1", new StringSink());
                        Assert.fail("expected OOM in mode " + mode);
                    } catch (CairoException e) {
                        Assert.assertTrue("expected OOM exception, got: " + e.getMessage(), e.isOutOfMemory());
                    }
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);

                    // 3. Mid-query cancellation via circuit breaker
                    final TripAtCheckCircuitBreaker breaker = new TripAtCheckCircuitBreaker(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER, 2);
                    try (SqlExecutionContextImpl cancelCtx = new SqlExecutionContextImpl(engine, 2)) {
                        cancelCtx.with(breaker);
                        cancelCtx.setQueryEngine(QueryEngine.BATCH);
                        try (
                                SqlCompiler compiler = engine.getSqlCompiler();
                                RecordCursorFactory factory = compiler.compile(sql, cancelCtx).getRecordCursorFactory();
                                RecordCursor cursor = factory.getCursor(cancelCtx)
                        ) {
                            while (cursor.hasNext()) {
                                // consume until tripped
                            }
                            Assert.fail("expected cancellation in mode " + mode);
                        } catch (CairoException e) {
                            Assert.assertTrue("expected cancellation/interrupted, got: " + e.getMessage(),
                                    e.isInterruption() || e.isCancellation());
                        }
                    }

                    // 4. Resumable BatchOpen & explicit read PendingInjection (inject mid-open failure & pending suspend)
                    final AtomicInteger injected = new AtomicInteger();
                    engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
                        if (stage == BatchTestHooks.OPEN_STEP && injected.incrementAndGet() == 1) {
                            sink.accept(new TaskWait() {
                                private volatile int reason = FiberWaitCoordinator.REASON_NONE;

                                @Override
                                public void arm(Runnable wake) {
                                    reason = FiberWaitCoordinator.REASON_PROGRESS;
                                    wake.run();
                                }

                                @Override
                                public void close() {
                                }

                                @Override
                                public int getReason() {
                                    return reason;
                                }
                            });
                            throw QueryPendingException.INSTANCE;
                        }
                    });
                    try {
                        final StringSink pendingActual = new StringSink();
                        printSql(sql, pendingActual);
                        TestUtils.assertEquals("pending injection in " + mode, expected, pendingActual);
                        Assert.assertTrue("expected OPEN_STEP pending injection to fire", injected.get() >= 1);
                    } finally {
                        engine.getBatchTestHooks().setPendingInjection(null);
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testRowGroupPruningStaticAndDynamicJoinRuntimeFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE fact_src AS (
                        SELECT
                            x::INT k,
                            (x * 10)::LONG v,
                            ('padding_column_data_for_size_measurement_0123456789_abcdefghijklmnopqrstuvwxyz_' || x)::VARCHAR pad,
                            ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(40_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            final String file = "prune_fact.parquet";
            exportTableToParquet("fact_src", file, 2_000, 4096, ParquetCompression.COMPRESSION_UNCOMPRESSED);

            execute("""
                    CREATE TABLE dim_filter AS (
                        SELECT (39_500 + x)::INT k, ('d_' || x)::VARCHAR label FROM long_sequence(10)
                    )""");

            final int padPrefixLen = "padding_column_data_for_size_measurement_0123456789_abcdefghijklmnopqrstuvwxyz_".length();
            long fullPadLen = 0;
            for (int x = 1; x <= 40_000; x++) {
                fullPadLen += padPrefixLen + Integer.toString(x).length();
            }
            final String expectedFull = "c\ts\tlp\n40000\t8000200000\t" + fullPadLen + '\n';

            long prunedSum = 0;
            long prunedPadLen = 0;
            for (int x = 39_501; x <= 40_000; x++) {
                prunedSum += x * 10L;
                prunedPadLen += padPrefixLen + Integer.toString(x).length();
            }
            final String expectedStaticPruned = "c\ts\tlp\n500\t" + prunedSum + '\t' + prunedPadLen + '\n';

            final StringSink expectedJoin = new StringSink();
            expectedJoin.put("k\tv\tlp\tlabel\n");
            for (int i = 1; i <= 10; i++) {
                final int k = 39_500 + i;
                expectedJoin.put(k).put('\t').put(k * 10L).put('\t')
                        .put(padPrefixLen + Integer.toString(k).length())
                        .put("\td_").put(i).put('\n');
            }

            for (String mode : EXPLICIT_MODES) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);

                final PlanAnalysis fullEv = runAndVerifyWithMetrics(
                        "SELECT count() c, sum(v) s, sum(length(pad)) lp FROM read_parquet('" + file + "')",
                        expectedFull
                );
                // Static min/max pushdown skips 19 of 20 row groups
                final PlanAnalysis staticPrunedEv = runAndVerifyWithMetrics(
                        "SELECT count() c, sum(v) s, sum(length(pad)) lp FROM read_parquet('" + file + "') WHERE k > 39_500",
                        expectedStaticPruned
                );
                Assert.assertTrue(
                        "static RG pruning must reduce READ_BYTES in " + mode
                                + " [pruned=" + staticPrunedEv.getMetric(PlanAnalysis.Metric.READ_BYTES)
                                + ", full=" + fullEv.getMetric(PlanAnalysis.Metric.READ_BYTES) + ']',
                        staticPrunedEv.getMetric(PlanAnalysis.Metric.READ_BYTES)
                                < fullEv.getMetric(PlanAnalysis.Metric.READ_BYTES) / 4
                );

                // Dynamic Level-2 runtime filter from hash join prunes 19 of 20 row groups
                final String joinSql = "SELECT /*+ leading(p d) runtime_filter */ p.k, p.v, length(p.pad) lp, d.label FROM read_parquet('" + file + "') p JOIN dim_filter d ON p.k = d.k ORDER BY p.k";
                final PlanAnalysis joinEv = runAndVerifyWithMetrics(joinSql, expectedJoin.toString());
                Assert.assertTrue(
                        "dynamic join RF must prune row groups in " + mode
                                + " [joinRead=" + joinEv.getMetric(PlanAnalysis.Metric.READ_BYTES)
                                + ", full=" + fullEv.getMetric(PlanAnalysis.Metric.READ_BYTES) + ']',
                        joinEv.getMetric(PlanAnalysis.Metric.READ_BYTES)
                                < fullEv.getMetric(PlanAnalysis.Metric.READ_BYTES) / 4
                );
            }
        });
    }

    @Test
    public void testSchemaChangeThrowsTableReferenceOutOfDateAndRecovers() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sch_v1 AS (SELECT x::INT a, ('s_' || x)::VARCHAR b, ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts FROM long_sequence(200)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE sch_v2 AS (SELECT x::DOUBLE a, ('s_' || x)::VARCHAR b, ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts FROM long_sequence(200)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            exportTableToParquet("sch_v1", "sch_v1.parquet", 100, 1024, ParquetCompression.COMPRESSION_UNCOMPRESSED);
            exportTableToParquet("sch_v2", "sch_v2.parquet", 100, 1024, ParquetCompression.COMPRESSION_UNCOMPRESSED);

            final java.nio.file.Path v1 = java.nio.file.Path.of(root, "sch_v1.parquet");
            final java.nio.file.Path v2 = java.nio.file.Path.of(root, "sch_v2.parquet");
            final java.nio.file.Path live = java.nio.file.Path.of(root, "sch_live.parquet");

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String mode : EXPLICIT_MODES) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                    Files.copy(v1, live, StandardCopyOption.REPLACE_EXISTING);
                    final String sql = "SELECT count() c, sum(a) s FROM read_parquet('sch_live.parquet')";
                    try (RecordCursorFactory factory = select(sql)) {
                        final StringSink sink = new StringSink();
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            CursorPrinter.println(cursor, factory.getMetadata(), sink);
                        }
                        TestUtils.assertEquals("c\ts\n200\t20100\n", sink);

                        // Replace external file with incompatible schema (INT -> DOUBLE)
                        Files.copy(v2, live, StandardCopyOption.REPLACE_EXISTING);
                        try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                            ignored.hasNext();
                            Assert.fail("expected TableReferenceOutOfDateException in mode " + mode);
                        } catch (TableReferenceOutOfDateException expected) {
                            // expected
                        }
                    }
                    // Recompile succeeds cleanly against new schema
                    final StringSink recovered = new StringSink();
                    printSql(sql, recovered);
                    TestUtils.assertEquals("c\ts\n200\t20100.0\n", recovered);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testZeroMmapAndUnprojectedColumnsNotRead() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE io_metrics_src AS (
                        SELECT
                            x::INT id,
                            ('dict_cat_' || (x % 8))::SYMBOL cat,
                            ('wide_payload_column_chunk_0123456789_abcdefghijklmnopqrstuvwxyz_ABCDEFGHIJKLMNOPQRSTUVWXYZ_' || x)::VARCHAR big_payload,
                            ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(10_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            final String file = "io_metrics.parquet";
            exportTableToParquet("io_metrics_src", file, 1_000, 4096, ParquetCompression.COMPRESSION_UNCOMPRESSED);

            final AtomicInteger mmapCalls = new AtomicInteger();
            final AtomicInteger openDirectCalls = new AtomicInteger();
            final AtomicInteger openNoCacheCalls = new AtomicInteger();
            final AtomicInteger directAlignedReadCalls = new AtomicInteger();
            final AtomicBoolean enforceDirectAlignment = new AtomicBoolean();
            final AtomicReference<AssertionError> alignmentFailure = new AtomicReference<>();
            final Set<Long> directTargetFds = ConcurrentHashMap.newKeySet();

            final FilesFacade countingFf = new TestFilesFacadeImpl() {
                private boolean isTarget(LPSZ name) {
                    return Utf8s.endsWithAscii(name, file);
                }

                @Override
                public boolean close(long fd) {
                    directTargetFds.remove(fd);
                    return super.close(fd);
                }

                @Override
                public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                    if (memoryTag == MemoryTag.MMAP_PARQUET_PARTITION_DECODER) {
                        mmapCalls.incrementAndGet();
                    }
                    return super.mmap(fd, len, offset, flags, memoryTag);
                }

                @Override
                public long openRODirect(LPSZ name) {
                    final long fd = super.openRODirect(name);
                    if (isTarget(name)) {
                        openDirectCalls.incrementAndGet();
                        if (fd >= 0) {
                            directTargetFds.add(fd);
                        }
                    }
                    return fd;
                }

                @Override
                public long openRONoCache(LPSZ name) {
                    if (isTarget(name)) {
                        openNoCacheCalls.incrementAndGet();
                    }
                    return super.openRONoCache(name);
                }

                @Override
                public long read(long fd, long buf, long len, long offset) {
                    if (enforceDirectAlignment.get() && directTargetFds.contains(fd)) {
                        directAlignedReadCalls.incrementAndGet();
                        if ((buf & 4095L) != 0 || (len & 4095L) != 0 || (offset & 4095L) != 0) {
                            alignmentFailure.compareAndSet(
                                    null,
                                    new AssertionError("unaligned direct_io pread [buf=0x" + Long.toHexString(buf)
                                            + ", len=" + len + ", offset=" + offset + ']')
                            );
                        }
                    }
                    return super.read(fd, buf, len, offset);
                }
            };

            for (String mode : EXPLICIT_MODES) {
                mmapCalls.set(0);
                openDirectCalls.set(0);
                openNoCacheCalls.set(0);
                directAlignedReadCalls.set(0);
                alignmentFailure.set(null);
                enforceDirectAlignment.set("direct_io".equals(mode));

                final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                    @Override
                    public ScanReadMode getBatchReadMode() {
                        return ScanReadMode.of(mode);
                    }

                    @Override
                    public FilesFacade getFilesFacade() {
                        return countingFf;
                    }

                    @Override
                    public CharSequence getSqlCopyInputRoot() {
                        return root;
                    }
                };
                try (
                        CairoEngine eng = new CairoEngine(cfg);
                        SqlCompiler compiler = eng.getSqlCompiler();
                        SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(eng, 2)
                ) {
                    ctx.setQueryEngine(QueryEngine.BATCH);

                    // 1. EXPLAIN shows explicit read mode and late materialization ("read after filter")
                    final StringSink explainSink = new StringSink();
                    TestUtils.printSql(compiler, ctx,
                            "EXPLAIN SELECT id, big_payload FROM read_parquet('" + file + "') WHERE id % 500 = 0",
                            explainSink);
                    final String explainText = explainSink.toString();
                    Assert.assertTrue("EXPLAIN must show read: " + mode + "\n" + explainText,
                            explainText.contains("read: " + mode));
                    Assert.assertTrue("EXPLAIN must show late materialization\n" + explainText,
                            explainText.contains("read after filter"));

                    // 2. Wide scan vs narrow projection proves unprojected big_payload is NOT read
                    final PlanAnalysis wideEv = runWithMetrics(compiler, ctx,
                            "SELECT count() c, sum(length(big_payload)) s FROM read_parquet('" + file + "')");
                    final PlanAnalysis narrowEv = runWithMetrics(compiler, ctx,
                            "SELECT count() c, sum(id) s FROM read_parquet('" + file + "')");
                    Assert.assertTrue("expected wide READ_BYTES > 0", wideEv.getMetric(PlanAnalysis.Metric.READ_BYTES) > 0);
                    Assert.assertTrue("expected narrow READ_BYTES > 0", narrowEv.getMetric(PlanAnalysis.Metric.READ_BYTES) > 0);
                    Assert.assertTrue(
                            "narrow projection must not read unprojected big_payload in " + mode
                                    + " [narrow=" + narrowEv.getMetric(PlanAnalysis.Metric.READ_BYTES)
                                    + ", wide=" + wideEv.getMetric(PlanAnalysis.Metric.READ_BYTES) + ']',
                            narrowEv.getMetric(PlanAnalysis.Metric.READ_BYTES)
                                    < wideEv.getMetric(PlanAnalysis.Metric.READ_BYTES) / 3
                    );

                    // 3. Brief LIMIT 5 reads far less than full wide scan
                    final PlanAnalysis limitEv = runWithMetrics(compiler, ctx,
                            "SELECT id, big_payload FROM read_parquet('" + file + "') LIMIT 5");
                    Assert.assertTrue(
                            "brief LIMIT 5 must avoid reading whole file in " + mode
                                    + " [limit=" + limitEv.getMetric(PlanAnalysis.Metric.READ_BYTES)
                                    + ", wide=" + wideEv.getMetric(PlanAnalysis.Metric.READ_BYTES) + ']',
                            limitEv.getMetric(PlanAnalysis.Metric.READ_BYTES)
                                    < wideEv.getMetric(PlanAnalysis.Metric.READ_BYTES) / 2
                    );

                    // 4. Dictionary filter over FileExtents drops non-matching rows
                    // Value lies inside [dict_cat_0, dict_cat_7] so min/max RG stats keep the RGs and
                    // ParquetDictionaryFilter_applyFile decides them from the RLE dictionary page alone.
                    final PlanAnalysis dictEv = runWithMetrics(compiler, ctx,
                            "SELECT count() c FROM read_parquet('" + file + "') WHERE cat = 'dict_cat_3_missing'");
                    Assert.assertTrue("expected dictionary decided morsels > 0 in " + mode,
                            dictEv.getMetric(PlanAnalysis.Metric.DICTIONARY_DECIDED_MORSELS) > 0);
                    Assert.assertEquals("expected dictionary filter to drop all 10_000 rows in " + mode,
                            10_000L, dictEv.getMetric(PlanAnalysis.Metric.DICTIONARY_DROPPED_ROWS));

                    // 5. ZERO mmap calls across all compile + execute operations!
                    Assert.assertEquals("explicit " + mode + " must never mmap parquet files", 0, mmapCalls.get());
                    if ("direct_io".equals(mode)) {
                        Assert.assertTrue("direct_io must open parquet files with openRODirect", openDirectCalls.get() > 0);
                        Assert.assertTrue("direct_io must execute aligned pread calls", directAlignedReadCalls.get() > 0);
                        if (alignmentFailure.get() != null) {
                            throw alignmentFailure.get();
                        }
                    } else {
                        Assert.assertTrue("io must open parquet files with openRONoCache", openNoCacheCalls.get() > 0);
                    }
                }
            }
        });
    }

    private void assertAllModesMatchExpected(String sql, String expected) throws Exception {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        try {
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            for (String mode : new String[]{"mmap", "io", "direct_io"}) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                final StringSink actual = new StringSink();
                printSql(sql, actual);
                TestUtils.assertEquals("mode=" + mode + ", sql=" + sql, expected, actual);
            }
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private String runBatchInMode(String mode, String sql) throws Exception {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        final String prevMode = configuration.getBatchReadMode().getName();
        try {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final StringSink out = new StringSink();
            printSql(sql, out);
            return out.toString();
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, prevMode);
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private static boolean matchesLikePercentUnderscore13UnderscorePercent(String s) {
        int idx = s.indexOf("13", 1);
        return idx >= 1 && idx + 2 < s.length();
    }

    private static String binaryTestString(int i) {
        if (i % 19 == 0) {
            return null;
        }
        if (i % 17 == 0) {
            return "";
        }
        if (i % 13 == 0) {
            return "utf8_🚀_日本語_13_" + i;
        }
        return "payload_str_" + (i % 11) + "_long_zero_copy_slice_" + i;
    }

    private static void assertFailsExecution(RecordCursorFactory factory, SqlExecutionContext ctx, String label) {
        try (RecordCursor cursor = factory.getCursor(ctx)) {
            while (cursor.hasNext()) {
                // drain
            }
            Assert.fail("expected failure for: " + label);
        } catch (CairoException | SqlException expected) {
            // expected
        }
    }

    private static void copyResourceToRoot(String resourcePath, String targetFileName) throws Exception {
        final java.net.URL url = ReadParquetExplicitIoTest.class.getResource(resourcePath);
        Assert.assertNotNull("missing test resource: " + resourcePath, url);
        Files.copy(java.nio.file.Path.of(url.toURI()), java.nio.file.Path.of(root, targetFileName), StandardCopyOption.REPLACE_EXISTING);
    }

    private void exportTableToParquet(
            String tableName,
            String fileName,
            long rowGroupSize,
            long dataPageSize,
            int compression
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
                    true,
                    false,
                    rowGroupSize,
                    dataPageSize,
                    ParquetVersion.PARQUET_VERSION_V1,
                    0.0
            );
        }
    }

    private static final class ByteArrayBinarySequence implements BinarySequence {
        private final byte[] bytes;

        private ByteArrayBinarySequence(byte[] bytes) {
            this.bytes = bytes;
        }

        @Override
        public byte byteAt(long index) {
            return bytes[(int) index];
        }

        @Override
        public long length() {
            return bytes.length;
        }
    }

    private PlanAnalysis runAndVerifyWithMetrics(String sql, String expected) throws Exception {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (
                BatchMetrics metrics = BatchMetrics.open();
                RecordCursorFactory factory = select(sql);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
            return metrics.metrics();
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private static PlanAnalysis runWithMetrics(SqlCompiler compiler, SqlExecutionContext ctx, String sql) throws Exception {
        try (
                BatchMetrics metrics = BatchMetrics.open();
                RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(ctx)
        ) {
            while (cursor.hasNext()) {
                // drain
            }
            return metrics.metrics();
        }
    }
}
