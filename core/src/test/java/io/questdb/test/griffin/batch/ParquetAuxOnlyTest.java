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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.read.ScanReadMode;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.ParquetColumnResolver;
import io.questdb.cairo.sql.ParquetFrameBuffers;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetDecodeProgress;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.nio.charset.StandardCharsets;

/**
 * Verifies Parquet {@code auxOnly} VARCHAR decoding (including {@code LZ4_decompress_safe_partial},
 * ZSTD streaming prefix decompression, and zero-copy {@code UNCOMPRESSED} prefix on
 * {@code DELTA_LENGTH_BYTE_ARRAY} pages) across {@code mmap}, {@code io}, and {@code direct_io}
 * modes for both native {@code FORMAT PARQUET} tables and {@code read_parquet()} files.
 */
public class ParquetAuxOnlyTest extends AbstractCairoTest {
    private static final ScanReadMode[] ALL_MODES = {ScanReadMode.MMAP, ScanReadMode.IO, ScanReadMode.DIRECT_IO};

    @Before
    @Override
    public void setUp() {
        super.setUp();
        inputRoot = root;
    }

    @After
    @Override
    public void tearDown() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, ScanReadMode.MMAP.getName());
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 1_048_576);
        super.tearDown();
    }

    @Test
    public void testParquetTableAuxOnlyAllReadModesAndMixedPartitions() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 65_536);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                engine.execute(
                        """
                                CREATE TABLE pq_aux_tbl (
                                    ts TIMESTAMP,
                                    counter_id INT,
                                    url VARCHAR,
                                    utf8_col VARCHAR
                                ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                                """,
                        context
                );
                // Mix NULL, empty '', short (<=9B), long (>200B), and multi-byte UTF-8 (2B/3B/4B) values.
                engine.execute(
                        """
                                INSERT INTO pq_aux_tbl
                                SELECT
                                    ('2024-01-01'::TIMESTAMP + ((x - 1) / 4_000) * 86_400_000_000L + ((x - 1) % 4_000) * 1_000_000L)::TIMESTAMP,
                                    (x % 50)::INT,
                                    CASE (x % 12)::INT
                                        WHEN 0 THEN NULL
                                        WHEN 1 THEN ''
                                        WHEN 2 THEN 'abc'
                                        WHEN 3 THEN '123456789'
                                        WHEN 4 THEN '1234567890'
                                        WHEN 5 THEN 'ééé'
                                        WHEN 6 THEN '😀😀'
                                        ELSE concat('https://example.org/item/', x::VARCHAR, '/', lpad(x::VARCHAR, 300, 'x'))
                                    END,
                                    CASE (x % 6)::INT
                                        WHEN 0 THEN NULL
                                        WHEN 1 THEN ''
                                        WHEN 2 THEN 'ascii_only_text'
                                        WHEN 3 THEN 'café_naïve'
                                        WHEN 4 THEN '日本語テスト'
                                        ELSE concat('🚀🎉_', lpad(x::VARCHAR, 128, 'u'))
                                    END
                                FROM long_sequence(12_000)
                                """,
                        context
                );
                // Convert first two partitions to Parquet, leave third native (tests mixed Native+Parquet),
                // then ADD COLUMN to exercise column_top > 0 on Parquet partitions.
                engine.execute("ALTER TABLE pq_aux_tbl CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'", context);
                engine.execute("ALTER TABLE pq_aux_tbl ADD COLUMN extra VARCHAR", context);
                engine.execute(
                        """
                                INSERT INTO pq_aux_tbl
                                SELECT
                                    ('2024-01-04'::TIMESTAMP + (x - 1) * 1_000_000L)::TIMESTAMP,
                                    (x % 50)::INT,
                                    CASE WHEN x % 7 = 0 THEN '' WHEN x % 11 = 0 THEN NULL ELSE lpad(x::VARCHAR, 400, 'p') END,
                                    CASE WHEN x % 5 = 0 THEN 'héllo🌍' ELSE lpad(x::VARCHAR, 64, 'a') END,
                                    CASE WHEN x % 9 = 0 THEN NULL WHEN x % 9 = 1 THEN '' ELSE lpad(x::VARCHAR, 256, 'e') END
                                FROM long_sequence(4_000)
                                """,
                        context
                );
                engine.execute("ALTER TABLE pq_aux_tbl CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-04'", context);

                final String[][] queryExpectations = buildPqAuxTableExpectations();

                for (ScanReadMode mode : ALL_MODES) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode.getName());
                    for (String[] qe : queryExpectations) {
                        assertBatchMatchesExpected(compiler, context, qe[0], qe[1]);
                    }

                    // Tight memory limit (2 MiB) forces windowed DecodeProgress sharing of partial pages.
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L << 20);
                    try {
                        assertBatchMatchesExpected(compiler, context, queryExpectations[7][0], queryExpectations[7][1]);
                        assertBatchMatchesExpected(compiler, context, queryExpectations[11][0], queryExpectations[11][1]);
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, ScanReadMode.MMAP.getName());
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testReadParquetAuxOnlyAllCodecsAndPartialDecompressionSavings() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                // High-cardinality ~512B strings -> DELTA_LENGTH_BYTE_ARRAY pages of ~1 MiB uncompressed each!
                engine.execute(
                        """
                                CREATE TABLE pq_big_strings AS (
                                    SELECT
                                        (x % 32)::INT counter_id,
                                        CASE WHEN x % 50 = 0 THEN NULL
                                             WHEN x % 50 = 1 THEN ''
                                             WHEN x % 50 = 2 THEN 'ééé_🚀'
                                             ELSE concat('https://big-payload.example.com/row/', x::VARCHAR, '/', lpad((x * 131)::VARCHAR, 480, 'a'))
                                        END::VARCHAR url,
                                        ('2024-01-01'::TIMESTAMP + (x - 1) * 1_000L)::TIMESTAMP ts
                                    FROM long_sequence(8_000)
                                )
                                """,
                        context
                );

                final int[] codecs = {
                        ParquetCompression.COMPRESSION_UNCOMPRESSED,
                        ParquetCompression.COMPRESSION_LZ4_RAW,
                        ParquetCompression.COMPRESSION_ZSTD,
                        ParquetCompression.COMPRESSION_SNAPPY
                };
                final String[] codecNames = {"uncompressed", "lz4_raw", "zstd", "snappy"};
                final int[] versions = {ParquetVersion.PARQUET_VERSION_V1, ParquetVersion.PARQUET_VERSION_V2};

                final String[] bigStringsExpected = buildBigStringsExpectations();

                for (int c = 0; c < codecs.length; c++) {
                    for (int ver : versions) {
                        final String file = "aux_only_" + codecNames[c] + "_v" + ver + ".parquet";
                        // 4_000 rows per RG, 1 MiB data page size -> ~1-2 MiB DELTA_LENGTH_BYTE_ARRAY pages.
                        exportParquet(engine, "pq_big_strings", file, 4_000, 1_048_576, codecs[c], ver);

                        final String q27Sql = "SELECT counter_id, avg(length_bytes(url)) AS avg_len, count(url) AS non_null, count() AS c "
                                + "FROM read_parquet('" + file + "', true) WHERE url <> '' GROUP BY counter_id ORDER BY counter_id";
                        final String filteredSql = "SELECT sum(length_bytes(url)), count() "
                                + "FROM read_parquet('" + file + "', true) WHERE counter_id = 5 AND url IS NOT NULL";
                        final String nonAsciiLenSql = "SELECT sum(length(url)), sum(length_bytes(url)) "
                                + "FROM read_parquet('" + file + "', true)";
                        final String literalEqSql = "SELECT count() FROM read_parquet('" + file + "', true) WHERE url = 'ééé_🚀'";

                        for (ScanReadMode mode : ALL_MODES) {
                            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode.getName());
                            assertBatchMatchesExpected(compiler, context, filteredSql, bigStringsExpected[1]);
                            assertBatchMatchesExpected(compiler, context, nonAsciiLenSql, bigStringsExpected[2]);
                            assertBatchMatchesExpected(compiler, context, literalEqSql, bigStringsExpected[3]);

                            // Snapshot partial-decompression counters around Q27 aux-only execution.
                            final long decompBefore = ParquetPartitionDecoder.getPartialDecompressedBytes();
                            final long skippedBefore = ParquetPartitionDecoder.getPartialSkippedBytes();
                            assertBatchMatchesExpected(compiler, context, q27Sql, bigStringsExpected[0]);
                            final long decompDelta = ParquetPartitionDecoder.getPartialDecompressedBytes() - decompBefore;
                            final long skippedDelta = ParquetPartitionDecoder.getPartialSkippedBytes() - skippedBefore;

                            if (codecs[c] == ParquetCompression.COMPRESSION_LZ4_RAW
                                    || codecs[c] == ParquetCompression.COMPRESSION_ZSTD) {
                                final long total = decompDelta + skippedDelta;
                                Assert.assertTrue(
                                        file + " (" + mode + "): expected partial decompression to engage [decomp="
                                                + decompDelta + ", skipped=" + skippedDelta + "]",
                                        decompDelta > 0 && skippedDelta > 0
                                );
                                // Over 90% of uncompressed string payload bytes must be skipped!
                                Assert.assertTrue(
                                        file + " (" + mode + "): expected < 10% of uncompressed page decompressed [decomp="
                                                + decompDelta + ", total=" + total + "]",
                                        decompDelta * 10L < total
                                );
                            }
                        }
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, ScanReadMode.MMAP.getName());
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testParquetAuxOnlyTightMemoryLimitZeroLeak() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                engine.execute(
                        """
                                CREATE TABLE pq_aux_oom AS (
                                    SELECT
                                        (x % 16)::INT k,
                                        CASE WHEN x % 20 = 0 THEN NULL WHEN x % 20 = 1 THEN '' ELSE lpad(x::VARCHAR, 512, 'z') END::VARCHAR url,
                                        ('2024-01-01'::TIMESTAMP + (x - 1) * 1_000L)::TIMESTAMP ts
                                    FROM long_sequence(8_000)
                                )
                                """,
                        context
                );
                final String file = "aux_only_oom.parquet";
                exportParquet(engine, "pq_aux_oom", file, 4_000, 262_144, ParquetCompression.COMPRESSION_LZ4_RAW, ParquetVersion.PARQUET_VERSION_V2);

                final String sql = "SELECT k, sum(length_bytes(url)), count(url) FROM read_parquet('" + file + "', true) "
                        + "WHERE url <> '' GROUP BY k ORDER BY k";
                final String expectedOut = buildPqAuxOomExpected();

                for (ScanReadMode mode : ALL_MODES) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode.getName());
                    for (long limitBytes : new long[]{32 * 1024L, 128 * 1024L, 512 * 1024L, 2 * 1024 * 1024L}) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limitBytes);
                        final SqlExecutionContext tightCtx = TestUtils.createSqlExecutionCtx(engine, 4);
                        tightCtx.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = compiler.compile(sql, tightCtx).getRecordCursorFactory()) {
                            final StringSink out = new StringSink();
                            try (RecordCursor cursor = factory.getCursor(tightCtx)) {
                                printCursor(cursor, factory.getMetadata(), out);
                            }
                            Assert.assertEquals(mode + " limit=" + limitBytes, expectedOut, out.toString());
                        } catch (CairoException e) {
                            Assert.assertTrue("expected OOM, got: " + e.getMessage(), e.isOutOfMemory() || e.getMessage().contains("memory"));
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                        assertZeroTrackedMemory(tightCtx);
                        Assert.assertTrue(engine.getFileReadPool().awaitIdle(10_000));
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, ScanReadMode.MMAP.getName());
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testParquetColumnResolverSubsetAliasedAuxOnly() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 2_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 2 * 1024 * 1024);
        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE pq_alias_src AS (
                                SELECT
                                    x::INT id,
                                    concat('alias_payload_', x::VARCHAR, '_', lpad(x::VARCHAR, 400, 'a'))::VARCHAR url,
                                    ('2024-01-01'::TIMESTAMP + (x - 1) * 1_000L)::TIMESTAMP ts
                                FROM long_sequence(2_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                            """
            );
            // Insert a newer partition so 2024-01-01 is inactive and converts to Parquet.
            execute("INSERT INTO pq_alias_src VALUES (9999, 'tail', '2024-01-02T00:00:00.000000Z')");
            execute("ALTER TABLE pq_alias_src CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");

            // Query columns q1 and q2 both alias parquet column 1 (url): q1 is aux-only, q2 needs full text.
            final ColumnMapping mapping = new ColumnMapping();
            mapping.addColumn(0, 0, 0);
            mapping.addColumn(1, 1, 1);
            mapping.addColumn(2, 1, 1);
            final IntList types = new IntList();
            types.add(ColumnType.INT);
            types.add(ColumnType.VARCHAR);
            types.add(ColumnType.VARCHAR);

            final IntHashSet subsetQ1 = new IntHashSet();
            subsetQ1.add(1);
            final IntHashSet subsetQ2 = new IntHashSet();
            subsetQ2.add(2);
            final IntHashSet auxOnlyQ1 = new IntHashSet();
            auxOnlyQ1.add(1);
            final IntHashSet auxOnlyQ1Q2 = new IntHashSet();
            auxOnlyQ1Q2.add(1);
            auxOnlyQ1Q2.add(2);
            final IntHashSet projWithoutQ2 = new IntHashSet();
            projWithoutQ2.add(0);
            projWithoutQ2.add(1);

            try (
                    TableReader reader = engine.getReader("pq_alias_src");
                    ParquetColumnResolver resolver = new ParquetColumnResolver(configuration);
                    ParquetFrameBuffers buffers = new ParquetFrameBuffers(resolver);
                    ParquetDecodeProgress progress = new ParquetDecodeProgress()
            ) {
                final ParquetPartitionDecoder decoder = reader.getAndInitParquetPartitionDecoder(0);
                Assert.assertNotNull(decoder);
                buffers.reopen(null);

                // 1. Subset openParquet({q1}) with q2 outside the subset but projected and NOT aux-only:
                //    must disable aux-only on the shared parquet slot so q1 + subsequent q2 decode full text.
                progress.begin(false);
                resolver.of(mapping, types, null, false);
                resolver.setAuxOnlyColumns(auxOnlyQ1);
                resolver.openParquet(decoder, subsetQ1);
                buffers.decode(0, 0, 800, 0, progress, false);
                Assert.assertFalse("shared slot aliased by non-aux-only q2 must decode full text", buffers.isAuxOnly(1));

                resolver.openParquet(decoder, subsetQ2);
                buffers.decode(0, 800, 1_600, 0, progress, false);
                Assert.assertFalse("q2 must decode full text", buffers.isAuxOnly(2));
                final long q2Aux = buffers.getAuxPageAddresses().get(2);
                Assert.assertNotEquals(0L, q2Aux);
                final int row800Header = Unsafe.getUnsafe().getInt(q2Aux);
                final long row800Ptr = Unsafe.getUnsafe().getLong(q2Aux + 8);
                Assert.assertEquals(0, row800Header & 4);
                Assert.assertNotEquals("full text pointer must be non-zero for row 800", 0L, row800Ptr);

                // 2. When q2 is excluded from projection, q1 can safely decode aux-only.
                progress.begin(false);
                resolver.of(mapping, types, projWithoutQ2, false);
                resolver.setAuxOnlyColumns(auxOnlyQ1);
                resolver.openParquet(decoder, subsetQ1);
                buffers.decode(0, 0, 800, 0, progress, false);
                Assert.assertTrue("unprojected alias q2 must not block aux-only for q1", buffers.isAuxOnly(1));

                // 3. When both q1 and q2 are aux-only, subset openParquet({q1}) stays aux-only.
                progress.begin(false);
                resolver.of(mapping, types, null, false);
                resolver.setAuxOnlyColumns(auxOnlyQ1Q2);
                resolver.openParquet(decoder, subsetQ1);
                buffers.decode(0, 0, 800, 0, progress, false);
                Assert.assertTrue("when all aliases are aux-only, shared slot stays aux-only", buffers.isAuxOnly(1));
            }
        });
    }

    private static void assertBatchMatchesExpected(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected
    ) throws SqlException {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            for (int run = 0; run < 2; run++) {
                final StringSink batchOut = new StringSink();
                try (RecordCursor cursor = factory.getCursor(context)) {
                    printCursor(cursor, factory.getMetadata(), batchOut);
                    Assert.assertEquals(sql + " run=" + run, expected, batchOut.toString());
                    cursor.toTop();
                    final StringSink toTopOut = new StringSink();
                    printCursor(cursor, factory.getMetadata(), toTopOut);
                    Assert.assertEquals(sql + " toTop run=" + run, expected, toTopOut.toString());
                }
                assertZeroTrackedMemory(context);
            }
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static String[] buildBigStringsExpectations() {
        final long[] grpSumBytes = new long[32];
        final long[] grpNonNull = new long[32];
        final long[] grpCount = new long[32];
        long filtSumBytes = 0;
        long filtCount = 0;
        long allSumChars = 0;
        long allSumBytes = 0;
        long litEqCount = 0;

        for (int x = 1; x <= 8_000; x++) {
            final int counterId = x % 32;
            final String url;
            if (x % 50 == 0) {
                url = null;
            } else if (x % 50 == 1) {
                url = "";
            } else if (x % 50 == 2) {
                url = "ééé_🚀";
            } else {
                url = "https://big-payload.example.com/row/" + x + "/" + lpad(Long.toString(x * 131L), 480, 'a');
            }
            final int lenBytes = utf8ByteLen(url);
            final int lenChars = codePointLen(url);

            allSumChars += lenChars;
            allSumBytes += lenBytes;
            if ("ééé_🚀".equals(url)) {
                litEqCount++;
            }
            if (counterId == 5 && url != null) {
                filtSumBytes += lenBytes;
                filtCount++;
            }
            if (url == null || !url.isEmpty()) {
                grpSumBytes[counterId] += lenBytes;
                if (url != null) {
                    grpNonNull[counterId]++;
                }
                grpCount[counterId]++;
            }
        }

        final StringSink q27 = new StringSink();
        q27.put("counter_id\tavg_len\tnon_null\tc\n");
        for (int cid = 0; cid < 32; cid++) {
            q27.put(cid).put('\t').put((double) grpSumBytes[cid] / (double) grpCount[cid])
                    .put('\t').put(grpNonNull[cid]).put('\t').put(grpCount[cid]).put('\n');
        }
        final String filtered = "sum\tcount\n" + filtSumBytes + "\t" + filtCount + "\n";
        final String nonAsciiLen = "sum\tsum1\n" + allSumChars + "\t" + allSumBytes + "\n";
        final String literalEq = "count\n" + litEqCount + "\n";
        return new String[]{q27.toString(), filtered, nonAsciiLen, literalEq};
    }

    private static String buildPqAuxOomExpected() {
        final long[] sumBytes = new long[16];
        final long[] nonNullCount = new long[16];
        for (int x = 1; x <= 8_000; x++) {
            if (x % 20 == 1) {
                continue; // url == ''
            }
            final int k = x % 16;
            if (x % 20 == 0) {
                sumBytes[k] += -1; // length_bytes(NULL) == -1
            } else {
                sumBytes[k] += 512;
                nonNullCount[k]++;
            }
        }
        final StringSink out = new StringSink();
        out.put("k\tsum\tcount\n");
        for (int k = 0; k < 16; k++) {
            out.put(k).put('\t').put(sumBytes[k]).put('\t').put(nonNullCount[k]).put('\n');
        }
        return out.toString();
    }

    private static String[][] buildPqAuxTableExpectations() {
        long urlNullCnt = 0;
        long urlNotNullCnt = 0;
        long urlEmptyCnt = 0;
        long urlNotEmptyCnt = 0;
        long urlInEmptyOrNullCnt = 0;
        long extraNotNullCnt = 0;
        long totalRows = 0;
        long sumUrlBytes = 0;
        long sumExtraBytes = 0;
        final long[] grpSumUrlBytes = new long[50];
        final long[] grpCount = new long[50];
        long cid7SumUrlBytes = 0;
        long cid7ExtraNotNull = 0;
        long len10SumCid = 0;
        long len10SumUrlBytes = 0;
        long len10UrlNotNull = 0;
        long sumUtf8Chars = 0;
        long sumUtf8Bytes = 0;
        long sumUrlChars = 0;
        long urlEqAbcCnt = 0;
        long urlIn3Cnt = 0;
        long utf8EqCafeCnt = 0;
        long selfAliasSumUrlBytes = 0;
        long selfAliasCount = 0;

        // First 12_000 rows (days 1..3), extra is NULL.
        for (int x = 1; x <= 12_000; x++) {
            final int cid = x % 50;
            final String url = switch (x % 12) {
                case 0 -> null;
                case 1 -> "";
                case 2 -> "abc";
                case 3 -> "123456789";
                case 4 -> "1234567890";
                case 5 -> "ééé";
                case 6 -> "😀😀";
                default -> "https://example.org/item/" + x + "/" + lpad(Integer.toString(x), 300, 'x');
            };
            final String utf8 = switch (x % 6) {
                case 0 -> null;
                case 1 -> "";
                case 2 -> "ascii_only_text";
                case 3 -> "café_naïve";
                case 4 -> "日本語テスト";
                default -> "🚀🎉_" + lpad(Integer.toString(x), 128, 'u');
            };
            final int urlBytes = utf8ByteLen(url);
            final int urlChars = codePointLen(url);
            final int utf8Bytes = utf8ByteLen(utf8);
            final int utf8Chars = codePointLen(utf8);
            final int extraBytes = -1;

            totalRows++;
            if (url == null) {
                urlNullCnt++;
            } else {
                urlNotNullCnt++;
            }
            if ("".equals(url)) {
                urlEmptyCnt++;
            } else {
                urlNotEmptyCnt++;
                grpSumUrlBytes[cid] += urlBytes;
                grpCount[cid]++;
                if (cid == 7) {
                    cid7SumUrlBytes += urlBytes;
                }
            }
            if (url == null || url.isEmpty()) {
                urlInEmptyOrNullCnt++;
            }
            sumUrlBytes += urlBytes;
            sumUrlChars += urlChars;
            sumExtraBytes += extraBytes;
            if (urlBytes == 10) {
                len10SumCid += cid;
                len10SumUrlBytes += urlBytes;
                if (url != null) {
                    len10UrlNotNull++;
                }
            }
            sumUtf8Chars += utf8Chars;
            sumUtf8Bytes += utf8Bytes;
            if ("abc".equals(url)) {
                urlEqAbcCnt++;
            }
            if ("".equals(url) || "abc".equals(url) || "ééé".equals(url)) {
                urlIn3Cnt++;
            }
            if ("café_naïve".equals(utf8)) {
                utf8EqCafeCnt++;
            }
            if ("abc".equals(url) || !"".equals(url)) {
                selfAliasSumUrlBytes += urlBytes;
                selfAliasCount++;
            }
        }

        // Next 4_000 rows (day 4).
        final StringSink top25 = new StringSink();
        top25.put("counter_id\tulen\n");
        int top25Count = 0;
        for (int x = 4_000; x >= 1 && top25Count < 25; x--) {
            if (x % 7 == 0) {
                continue; // url == ''
            }
            final int ulen = (x % 11 == 0) ? -1 : 400;
            top25.put(x % 50).put('\t').put(ulen).put('\n');
            top25Count++;
        }

        for (int x = 1; x <= 4_000; x++) {
            final int cid = x % 50;
            final String url;
            if (x % 7 == 0) {
                url = "";
            } else if (x % 11 == 0) {
                url = null;
            } else {
                url = lpad(Integer.toString(x), 400, 'p');
            }
            final String utf8 = (x % 5 == 0) ? "héllo🌍" : lpad(Integer.toString(x), 64, 'a');
            final String extra;
            if (x % 9 == 0) {
                extra = null;
            } else if (x % 9 == 1) {
                extra = "";
            } else {
                extra = lpad(Integer.toString(x), 256, 'e');
            }

            final int urlBytes = utf8ByteLen(url);
            final int urlChars = codePointLen(url);
            final int utf8Bytes = utf8ByteLen(utf8);
            final int utf8Chars = codePointLen(utf8);
            final int extraBytes = utf8ByteLen(extra);

            totalRows++;
            if (url == null) {
                urlNullCnt++;
            } else {
                urlNotNullCnt++;
            }
            if (extra != null) {
                extraNotNullCnt++;
            }
            if ("".equals(url)) {
                urlEmptyCnt++;
            } else {
                urlNotEmptyCnt++;
                grpSumUrlBytes[cid] += urlBytes;
                grpCount[cid]++;
                if (cid == 7) {
                    cid7SumUrlBytes += urlBytes;
                    if (extra != null) {
                        cid7ExtraNotNull++;
                    }
                }
            }
            if (url == null || url.isEmpty()) {
                urlInEmptyOrNullCnt++;
            }
            sumUrlBytes += urlBytes;
            sumUrlChars += urlChars;
            sumExtraBytes += extraBytes;
            if (urlBytes == 10) {
                len10SumCid += cid;
                len10SumUrlBytes += urlBytes;
                if (url != null) {
                    len10UrlNotNull++;
                }
            }
            sumUtf8Chars += utf8Chars;
            sumUtf8Bytes += utf8Bytes;
            if ("abc".equals(url)) {
                urlEqAbcCnt++;
            }
            if ("".equals(url) || "abc".equals(url) || "ééé".equals(url)) {
                urlIn3Cnt++;
            }
            if ("café_naïve".equals(utf8)) {
                utf8EqCafeCnt++;
            }
            if ("abc".equals(url) || !"".equals(url)) {
                selfAliasSumUrlBytes += urlBytes;
                selfAliasCount++;
            }
        }

        final StringSink grpOut = new StringSink();
        grpOut.put("counter_id\tavg_len\tc\n");
        for (int cid = 0; cid < 50; cid++) {
            grpOut.put(cid).put('\t').put((double) grpSumUrlBytes[cid] / (double) grpCount[cid])
                    .put('\t').put(grpCount[cid]).put('\n');
        }

        return new String[][]{
                // Pure aux-only predicates & aggregates
                {"SELECT count() FROM pq_aux_tbl WHERE url IS NULL", "count\n" + urlNullCnt + "\n"},
                {"SELECT count() FROM pq_aux_tbl WHERE url IS NOT NULL", "count\n" + urlNotNullCnt + "\n"},
                {"SELECT count() FROM pq_aux_tbl WHERE url = ''", "count\n" + urlEmptyCnt + "\n"},
                {"SELECT count() FROM pq_aux_tbl WHERE url <> ''", "count\n" + urlNotEmptyCnt + "\n"},
                {"SELECT count() FROM pq_aux_tbl WHERE url IN ('', NULL)", "count\n" + urlInEmptyOrNullCnt + "\n"},
                {"SELECT count(url), count(extra), count() FROM pq_aux_tbl", "count\tcount1\tcount2\n" + urlNotNullCnt + "\t" + extraNotNullCnt + "\t" + totalRows + "\n"},
                {"SELECT sum(length_bytes(url)), sum(length_bytes(extra)), count() FROM pq_aux_tbl", "sum\tsum1\tcount\n" + sumUrlBytes + "\t" + sumExtraBytes + "\t" + totalRows + "\n"},
                {"SELECT counter_id, avg(length_bytes(url)) AS avg_len, count() AS c FROM pq_aux_tbl WHERE url <> '' GROUP BY counter_id ORDER BY counter_id", grpOut.toString()},
                // Filtered row-group decode + aux-only VARCHAR
                {"SELECT sum(length_bytes(url)), count(extra) FROM pq_aux_tbl WHERE counter_id = 7 AND url <> ''", "sum\tcount\n" + cid7SumUrlBytes + "\t" + cid7ExtraNotNull + "\n"},
                {"SELECT counter_id, length_bytes(url) AS ulen FROM pq_aux_tbl WHERE url <> '' ORDER BY ts DESC LIMIT 25", top25.toString()},
                // Sparse filter on aux-only VARCHAR (exercises BatchVariableColumnCopy LAYOUT_VARCHAR_SLICE -> LAYOUT_VARCHAR)
                {"SELECT sum(counter_id), sum(length_bytes(url)), count(url) FROM pq_aux_tbl WHERE length_bytes(url) = 10", "sum\tsum1\tcount\n" + len10SumCid + "\t" + len10SumUrlBytes + "\t" + len10UrlNotNull + "\n"},
                // Non-aux-only operations MUST NOT falsely use aux-only (exact char count & literal equality)
                {"SELECT sum(length(utf8_col)), sum(length_bytes(utf8_col)) FROM pq_aux_tbl", "sum\tsum1\n" + sumUtf8Chars + "\t" + sumUtf8Bytes + "\n"},
                {"SELECT sum(length(url)), sum(length_bytes(url)) FROM pq_aux_tbl", "sum\tsum1\n" + sumUrlChars + "\t" + sumUrlBytes + "\n"},
                {"SELECT count() FROM pq_aux_tbl WHERE url = 'abc'", "count\n" + urlEqAbcCnt + "\n"},
                {"SELECT count() FROM pq_aux_tbl WHERE url IN ('', 'abc', 'ééé')", "count\n" + urlIn3Cnt + "\n"},
                {"SELECT count() FROM pq_aux_tbl WHERE utf8_col = 'café_naïve'", "count\n" + utf8EqCafeCnt + "\n"},
                // Self-aliased projection (same column both aux-only and full text)
                {"SELECT sum(length_bytes(url)), count() FROM pq_aux_tbl WHERE url = 'abc' OR url <> ''", "sum\tcount\n" + selfAliasSumUrlBytes + "\t" + selfAliasCount + "\n"},
        };
    }

    private static int codePointLen(String s) {
        return s == null ? -1 : s.codePointCount(0, s.length());
    }

    private static String lpad(String value, int targetLen, char padChar) {
        if (value.length() >= targetLen) {
            return value.substring(0, targetLen);
        }
        final StringBuilder sb = new StringBuilder(targetLen);
        for (int i = value.length(); i < targetLen; i++) {
            sb.append(padChar);
        }
        sb.append(value);
        return sb.toString();
    }

    private static int utf8ByteLen(String s) {
        return s == null ? -1 : s.getBytes(StandardCharsets.UTF_8).length;
    }

    private static void assertZeroTrackedMemory(SqlExecutionContext context) {
        final MemoryTracker tracker = context.getMemoryTracker();
        if (tracker != null) {
            Assert.assertEquals("leaked query tracked memory", 0L, tracker.getUsed());
        }
    }

    private static void exportParquet(
            CairoEngine engine,
            String tableName,
            String fileName,
            long rowGroupSize,
            long dataPageSize,
            int compression,
            int parquetVersion
    ) {
        final int level = compression == ParquetCompression.COMPRESSION_ZSTD ? 1 : 0;
        try (
                Path outPath = new Path().of(root).concat(fileName);
                TableReader reader = engine.getReader(tableName);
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
                    parquetVersion,
                    0.0
            );
        }
    }

    private static void printCursor(RecordCursor cursor, RecordMetadata meta, StringSink out) {
        CursorPrinter.println(meta, out);
        final Record record = cursor.getRecord();
        while (cursor.hasNext()) {
            TestUtils.println(record, meta, out);
        }
    }
}
