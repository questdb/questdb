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

import io.questdb.PropServerConfiguration;
import io.questdb.PropertyKey;
import io.questdb.ServerConfigurationException;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.DurableEpochManifest;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.O3PartitionJob;
import io.questdb.cairo.O3PartitionPurgeJob;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.lv.LiveViewState;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.InsertMethod;
import io.questdb.cairo.sql.InsertOperation;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerConfiguration;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.wal.DefaultWalListener;
import io.questdb.cairo.wal.WalListener;
import io.questdb.cutlass.text.CopyImportRequestJob;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.RecordToRowCopier;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.ParquetPartitionSink;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetEncoding;
import io.questdb.std.BitSet;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.LimitedMemoryTracker;
import io.questdb.test.tools.ParquetTestUtils;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.io.FileOutputStream;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.nio.charset.StandardCharsets;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * End-to-end integration tests for {@link ParquetPartitionSink}:
 * CTAS and bulk INSERT INTO {@code FORMAT PARQUET WAL} tables, sorted and out-of-order multi-day
 * partitions, all supported column types, per-column Parquet encodings and bloom filters,
 * non-overlapping fast path and mid-stream overlap fallback, InsertMethod close-without-commit
 * rollback, post-ingest DML/DDL and full engine restart, circuit-breaker cancellation and tight
 * MemoryTracker OOM rollback, and {@code COPY ... FROM} into {@code FORMAT PARQUET WAL} tables.
 */
public class ParquetDirectSinkTest extends AbstractCairoTest {

    @After
    public void resetDirectSinkFlags() {
        ParquetPartitionSink.setAfterStageBeforePublishHookForTesting(null);
        TableWriter.setAfterDirectParquetCommitBeforePostDepViewCheckHookForTesting(null);
        TableWriter.setBeforeDirectParquetCommitTxWriterHookForTesting(null);
        CairoEngine.setAfterCreateLiveViewBaseReadBeforeRegisterHookForTesting(null);
        ParquetPartitionSink.setEnabledForTesting(true);
        ParquetPartitionSink.setMinInsertRowsForTesting(ParquetPartitionSink.DEFAULT_MIN_INSERT_ROWS);
    }

    @Test
    public void testAdaptiveDeltaAndByteStreamSplitDirectSink() throws Exception {
        assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "lz4_raw");
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_BYTE_STREAM_SPLIT_ENABLED, "true");
            execute("""
                    CREATE TABLE ds_adapt_src AS (
                        SELECT
                            (1_000_000L + x * 11L) AS id,
                            cast(100.0 + x * 0.0025 as DOUBLE) AS smooth_dbl,
                            cast(50.0 + x * 0.01 as FLOAT) AS smooth_flt,
                            rnd_double(0) * 1e12 AS rand_dbl,
                            cast(100.0 + x * 0.0025 as DOUBLE) AS explicit_plain_dbl,
                            rnd_double(0) * 1e6 AS explicit_bss_dbl,
                            timestamp_sequence('2024-08-01T00:00:00.000000Z', 1_000_000L) AS ts
                        FROM long_sequence(2_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

            execute("""
                    CREATE TABLE ds_adapt_ref (
                        id LONG,
                        smooth_dbl DOUBLE,
                        smooth_flt FLOAT,
                        rand_dbl DOUBLE,
                        explicit_plain_dbl DOUBLE PARQUET(PLAIN),
                        explicit_bss_dbl DOUBLE PARQUET(BYTE_STREAM_SPLIT),
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET""");
            execute("""
                    CREATE TABLE ds_adapt_direct (
                        id LONG,
                        smooth_dbl DOUBLE,
                        smooth_flt FLOAT,
                        rand_dbl DOUBLE,
                        explicit_plain_dbl DOUBLE PARQUET(PLAIN),
                        explicit_bss_dbl DOUBLE PARQUET(BYTE_STREAM_SPLIT),
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET""");

            TestUtils.assertEquals(
                    dumpBatchQuery("SELECT \"column\", type FROM table_columns('ds_adapt_direct')"),
                    dumpBatchQuery("SELECT \"column\", type FROM table_columns('ds_adapt_src')")
            );

            executeWithDirectSinkDisabled("INSERT INTO ds_adapt_ref SELECT * FROM ds_adapt_src");
            drainWalQueue();
            executeWithEngine(QueryEngine.BATCH, "INSERT INTO ds_adapt_direct SELECT * FROM ds_adapt_src");

            assertZeroWalTransactions("ds_adapt_direct");
            assertAllPartitionsParquet("ds_adapt_direct", 1);
            assertTableParity("ds_adapt_ref", "ds_adapt_direct");
            TestUtils.assertEquals(
                    "c\tmin_id\tmax_id\tsum_id\tmax_dbl\n2000\t1000011\t1022000\t2022011000\t105.0\n",
                    dumpBatchQuery("SELECT count() c, min(id) min_id, max(id) max_id, sum(id) sum_id, max(smooth_dbl) max_dbl FROM ds_adapt_direct")
            );

            final TableToken token = engine.verifyTableName("ds_adapt_direct");
            final java.nio.file.Path tableDir = java.nio.file.Path.of(root.toString(), token.getDirName());
            final java.nio.file.Path pqFile;
            try (java.util.stream.Stream<java.nio.file.Path> walk = java.nio.file.Files.walk(tableDir)) {
                pqFile = walk.filter(p -> p.getFileName().toString().equals("data.parquet"))
                        .findFirst()
                        .orElseThrow();
            }
            final FilesFacade ff = engine.getConfiguration().getFilesFacade();
            ParquetTestUtils.assertColumnsUseEncoding(pqFile.toString(), ff, ParquetEncoding.ENCODING_DELTA_BINARY_PACKED, 0, 6);
            ParquetTestUtils.assertColumnsUseEncoding(pqFile.toString(), ff, ParquetEncoding.ENCODING_BYTE_STREAM_SPLIT, 1, 2, 5);
            ParquetTestUtils.assertColumnsUseEncoding(pqFile.toString(), ff, ParquetEncoding.ENCODING_PLAIN, 3, 4);
        });
    }

    @Test
    public void testCancellationAndMemoryTrackerOomRollback() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE oom_src AS (
                        SELECT
                            x AS id,
                            'payload_' || lpad(x::VARCHAR, 240, 'x') AS vc,
                            timestamp_sequence('2024-03-01T00:00:00.000000Z', 1_000_000L) AS ts
                        FROM long_sequence(25_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

            // 1. Circuit-breaker cancellation mid-CTAS must drop the table cleanly and leave zero staging dirs.
            final AtomicInteger checks = new AtomicInteger(0);
            final SqlExecutionCircuitBreakerConfiguration cbConfig = new DefaultSqlExecutionCircuitBreakerConfiguration();
            final NetworkSqlExecutionCircuitBreaker cancelBreaker = new NetworkSqlExecutionCircuitBreaker(engine, cbConfig) {
                @Override
                public boolean isThreadSafe() {
                    return true;
                }

                @Override
                public void statefulThrowExceptionIfTripped() {
                    if (checks.incrementAndGet() >= 2) {
                        throw CairoException.queryCancelled();
                    }
                    super.statefulThrowExceptionIfTripped();
                }

                @Override
                protected boolean testConnection(long fd) {
                    return false;
                }
            };

            final SqlExecutionContextImpl cancelCtx = new SqlExecutionContextImpl(engine, 1) {
                @Override
                public @org.jetbrains.annotations.NotNull io.questdb.cairo.sql.SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return cancelBreaker;
                }
            };
            cancelCtx.with(AllowAllSecurityContext.INSTANCE, null, null, 1, cancelBreaker);
            cancelCtx.setQueryEngine(QueryEngine.BATCH);
            try {
                try {
                    engine.execute(
                            "CREATE TABLE ctas_cancelled AS (SELECT * FROM oom_src) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET",
                            cancelCtx
                    );
                    Assert.fail("expected cancellation exception");
                } catch (CairoException e) {
                    Assert.assertTrue("expected interruption/cancellation: " + e.getMessage(),
                            e.isInterruption() || e.isCancellation());
                }
            } finally {
                cancelCtx.close();
                cancelBreaker.close();
            }
            Assert.assertNull("cancelled CTAS table must be dropped", engine.getTableTokenIfExists("ctas_cancelled"));
            assertNoStagingDirsUnderDbRoot();

            // 1b. Cancellation inside nativeEncodeAll (JNI checkIfTripped() polling): let ingest & pre-checks pass, trip inside nativeEncodeAll!
            final AtomicBoolean tripOnNativeCheck = new AtomicBoolean(false);
            final AtomicBoolean nativeCheckCalled = new AtomicBoolean(false);
            final NetworkSqlExecutionCircuitBreaker encodeCancelBreaker = new NetworkSqlExecutionCircuitBreaker(engine, cbConfig) {
                @Override
                public boolean checkIfTripped() {
                    if (tripOnNativeCheck.get()) {
                        nativeCheckCalled.set(true);
                        return true;
                    }
                    return super.checkIfTripped();
                }

                @Override
                public boolean isThreadSafe() {
                    return true;
                }

                @Override
                public void statefulThrowExceptionIfTripped() {
                    if (nativeCheckCalled.get()) {
                        throw CairoException.queryCancelled();
                    }
                    super.statefulThrowExceptionIfTripped();
                }

                @Override
                protected boolean testConnection(long fd) {
                    return false;
                }
            };
            final SqlExecutionContextImpl encodeCancelCtx = new SqlExecutionContextImpl(engine, 1) {
                @Override
                public @org.jetbrains.annotations.NotNull io.questdb.cairo.sql.SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return encodeCancelBreaker;
                }
            };
            encodeCancelCtx.with(AllowAllSecurityContext.INSTANCE, null, null, 1, encodeCancelBreaker);
            encodeCancelCtx.setQueryEngine(QueryEngine.BATCH);
            try {
                execute("CREATE TABLE enc_cancel_dst (id LONG, vc STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                ParquetPartitionSink.setMinInsertRowsForTesting(1);
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    final CompiledQuery cq = compiler.compile(
                            "INSERT INTO enc_cancel_dst SELECT * FROM oom_src WHERE id <= 2_000",
                            encodeCancelCtx
                    );
                    try (InsertOperation op = cq.popInsertOperation();
                         InsertMethod method = op.createMethod(encodeCancelCtx)) {
                        Assert.assertEquals(2_000L, method.execute(encodeCancelCtx));
                        // Now arm checkIfTripped() ONLY after execute() succeeded so nativeEncodeAll itself catches cancellation!
                        tripOnNativeCheck.set(true);
                        try {
                            method.commit();
                            Assert.fail("expected cancellation inside nativeEncodeAll");
                        } catch (CairoException e) {
                            Assert.assertTrue("expected interruption/cancellation: " + e.getMessage(),
                                    e.isInterruption() || e.isCancellation());
                        }
                    }
                }
            } finally {
                encodeCancelCtx.close();
                encodeCancelBreaker.close();
            }
            Assert.assertTrue("nativeEncodeAll must have polled circuitBreaker.checkIfTripped()", nativeCheckCalled.get());
            assertQuery("SELECT count() FROM enc_cancel_dst").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
            assertNoStagingDirsUnderDbRoot();

            // 2. Tight per-query MemoryTracker limit must trip cleanly on Rust QdbAllocator with zero leaks.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256 * 1024L);
            try {
                try {
                    executeWithEngine(
                            QueryEngine.BATCH,
                            "CREATE TABLE ctas_oom AS (SELECT * FROM oom_src) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET"
                    );
                    Assert.fail("expected per-query memory limit error");
                } catch (CairoException e) {
                    Assert.assertTrue("expected OOM exception: " + e.getMessage(), e.isOutOfMemory());
                }
                Assert.assertNull("OOM CTAS table must be dropped", engine.getTableTokenIfExists("ctas_oom"));
                assertNoStagingDirsUnderDbRoot();
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
            }

            // 3. Engine and subsequent direct CTAS still work cleanly after cancellation and OOM.
            executeWithEngine(
                    QueryEngine.BATCH,
                    "CREATE TABLE ctas_after_err AS (SELECT * FROM oom_src WHERE id <= 500) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET"
            );
            assertQuery("SELECT count() FROM ctas_after_err").noLeakCheck().noRandomAccess().expectSize().returns("count\n500\n");
            assertAllPartitionsParquet("ctas_after_err", 1);
            assertNoWalSegments("ctas_after_err");
            assertNoStagingDirsUnderDbRoot();
        });
    }

    @Test
    public void testCopyCsvIntoFormatParquetTable() throws Exception {
        final String oldInputRoot = inputRoot;
        final String oldInputWorkRoot = inputWorkRoot;
        final File dir = temp.newFolder("pq_copy_" + System.nanoTime());
        final File workDir = temp.newFolder("pq_copy_work_" + System.nanoTime());
        inputRoot = dir.getAbsolutePath();
        inputWorkRoot = workDir.getAbsolutePath();
        try {
            assertMemoryLeak(() -> {
                final StringBuilder csv = new StringBuilder();
                csv.append("id,val,sym,vc,ts\n");
                for (int d = 0; d < 4; d++) {
                    for (int i = 0; i < 60; i++) {
                        final int id = d * 100 + i;
                        final String sym = (i % 5 == 0) ? "" : "sym_" + (i % 7);
                        final String vc = (i % 4 == 0) ? "" : "payload_text_" + id;
                        csv.append(id).append(',')
                                .append(id * 1.5).append(',')
                                .append(sym).append(',')
                                .append(vc).append(',')
                                .append("2024-06-0").append(d + 1)
                                .append("T00:").append(String.format("%02d", i)).append(":00.000000Z\n");
                    }
                }
                final File csvFile = new File(dir, "pq_import.csv");
                try (FileOutputStream fos = new FileOutputStream(csvFile)) {
                    fos.write(csv.toString().getBytes(StandardCharsets.UTF_8));
                }

                execute("""
                        CREATE TABLE copy_pq (
                            id INT,
                            val DOUBLE,
                            sym SYMBOL,
                            vc VARCHAR,
                            ts TIMESTAMP
                        ) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET""");

                try (CopyImportRequestJob copyJob = new CopyImportRequestJob(engine, 1)) {
                    try (RecordCursorFactory factory = select("COPY copy_pq FROM 'pq_import.csv' WITH HEADER true");
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            // consume import id row
                        }
                    }
                    copyJob.drain(0);
                }

                assertQuery("SELECT count(), min(id), max(id) FROM copy_pq")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\tmin\tmax\n240\t0\t359\n");
                assertAllPartitionsParquet("copy_pq", 4);
                assertWalTableHealthy("copy_pq", 0, 0);

                // Verify NULL and non-NULL symbol/varchar round-trip.
                // Per day i = 0..59: i % 5 == 0 -> NULL (12/day * 4 = 48).
                // i % 7 == 3 && i % 5 != 0 -> {3, 17, 24, 31, 38, 52, 59} (7/day * 4 = 28).
                assertQuery("SELECT count() FROM copy_pq WHERE sym IS NULL")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n48\n");
                assertQuery("SELECT count() FROM copy_pq WHERE sym = 'sym_3'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n28\n");
            });
        } finally {
            inputRoot = oldInputRoot;
            inputWorkRoot = oldInputWorkRoot;
        }
    }

    @Test
    public void testCtasAndInsertPerColumnParquetEncodingAndBloomFilters() throws Exception {
        assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            execute("""
                    CREATE TABLE enc_src AS (
                        SELECT
                            x::INT AS id,
                            CASE x % 10 WHEN 0 THEN NULL ELSE 'tag_' || (x % 15) END::SYMBOL AS sym,
                            CASE x % 7 WHEN 0 THEN NULL ELSE 'vc_encoded_' || x END::VARCHAR AS vc,
                            (x * 1.25)::DOUBLE AS price,
                            timestamp_sequence('2024-05-01T00:00:00.000000Z', 3_600_000_000L) AS ts
                        FROM long_sequence(120)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

            execute("""
                    CREATE TABLE enc_ref (
                        id INT PARQUET(DELTA_BINARY_PACKED, LZ4_RAW),
                        sym SYMBOL PARQUET(RLE_DICTIONARY, BLOOM_FILTER),
                        vc VARCHAR PARQUET(DELTA_LENGTH_BYTE_ARRAY, ZSTD(3)),
                        price DOUBLE,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET""");
            execute("""
                    CREATE TABLE enc_direct (
                        id INT PARQUET(DELTA_BINARY_PACKED, LZ4_RAW),
                        sym SYMBOL PARQUET(RLE_DICTIONARY, BLOOM_FILTER),
                        vc VARCHAR PARQUET(DELTA_LENGTH_BYTE_ARRAY, ZSTD(3)),
                        price DOUBLE,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET""");

            executeWithDirectSinkDisabled("INSERT INTO enc_ref SELECT * FROM enc_src");
            drainWalQueue();
            executeWithEngine(QueryEngine.BATCH, "INSERT INTO enc_direct SELECT * FROM enc_src");

            assertZeroWalTransactions("enc_direct");
            assertAllPartitionsParquet("enc_direct", 5);
            assertWalTableHealthy("enc_direct", 0, 0);
            assertTableParity("enc_ref", "enc_direct");

            // Query using bloom-filter column predicate.
            final String filterSql = "SELECT id, sym, vc, price, ts FROM enc_direct WHERE sym = 'tag_7' ORDER BY ts";
            TestUtils.assertEquals(
                    dumpBatchQuery(filterSql.replace("enc_direct", "enc_ref")),
                    dumpBatchQuery(filterSql)
            );
            // x in 1..120 with x % 15 == 7 -> {7, 22, 37, 52, 67, 82, 97, 112}: 8 rows, sum(id)=476; x=7 and x=112 have x % 7 == 0 (vc NULL) -> 6 non-null vc.
            TestUtils.assertEquals(
                    "c\ts\tvc_cnt\n8\t476\t6\n",
                    dumpBatchQuery("SELECT count() c, sum(id) s, count(vc) vc_cnt FROM enc_direct WHERE sym = 'tag_7'")
            );
        });
    }

    @Test
    public void testCtasPartitionGranularitiesAndTimestampScaling() throws Exception {
        assertMemoryLeak(() -> {
            // 1. WEEK across 1970-01-01 (Thursday -> Monday 1969-12-29) and MONTH across 2024 leap year Feb 28/29.
            execute("""
                    CREATE TABLE cal_src AS (
                        SELECT 1 AS id, '1970-01-01T12:00:00.000000Z'::TIMESTAMP AS ts
                        UNION ALL
                        SELECT 2 AS id, '1970-01-05T00:00:00.000000Z'::TIMESTAMP AS ts
                        UNION ALL
                        SELECT 3 AS id, '2024-02-28T23:59:59.000000Z'::TIMESTAMP AS ts
                        UNION ALL
                        SELECT 4 AS id, '2024-02-29T12:00:00.000000Z'::TIMESTAMP AS ts
                        UNION ALL
                        SELECT 5 AS id, '2024-03-01T00:00:00.000000Z'::TIMESTAMP AS ts
                        UNION ALL
                        SELECT 6 AS id, '2025-01-01T00:00:00.000000Z'::TIMESTAMP AS ts
                    )""");

            final ObjList<String> granularities = new ObjList<>(4);
            granularities.add("HOUR");
            granularities.add("WEEK");
            granularities.add("MONTH");
            granularities.add("YEAR");
            final String expectedCalRows = """
                    id\tts
                    1\t1970-01-01T12:00:00.000000Z
                    2\t1970-01-05T00:00:00.000000Z
                    3\t2024-02-28T23:59:59.000000Z
                    4\t2024-02-29T12:00:00.000000Z
                    5\t2024-03-01T00:00:00.000000Z
                    6\t2025-01-01T00:00:00.000000Z
                    """;
            for (int g = 0, gn = granularities.size(); g < gn; g++) {
                final String gran = granularities.getQuick(g);
                final String refName = "gran_ref_" + gran.toLowerCase();
                final String dirName = "gran_dir_" + gran.toLowerCase();
                executeWithDirectSinkDisabled(
                        "CREATE TABLE " + refName + " AS (SELECT * FROM cal_src ORDER BY id DESC) TIMESTAMP(ts) PARTITION BY " + gran + " WAL FORMAT PARQUET"
                );
                drainWalQueue();
                executeWithEngine(
                        QueryEngine.BATCH,
                        "CREATE TABLE " + dirName + " AS (SELECT * FROM cal_src ORDER BY id DESC) TIMESTAMP(ts) PARTITION BY " + gran + " WAL FORMAT PARQUET"
                );
                assertNoWalSegments(dirName);
                assertWalTableHealthy(dirName, 0, 0);
                assertTableParity(refName, dirName);
                TestUtils.assertEquals(expectedCalRows, dumpBatchQuery("SELECT id, ts FROM " + dirName + " ORDER BY ts, id"));
                TestUtils.assertEquals(
                        dumpBatchQuery("SELECT name, numRows, isParquet FROM table_partitions('" + refName + "') ORDER BY name"),
                        dumpBatchQuery("SELECT name, numRows, isParquet FROM table_partitions('" + dirName + "') ORDER BY name")
                );
            }

            // 2. TIMESTAMP_NS designated timestamp + micro->nano and nano->micro unit scaling!
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            execute("""
                    CREATE TABLE ns_src AS (
                        SELECT
                            x AS id,
                            ('ns_' || x)::VARCHAR AS tag,
                            timestamp_sequence('2024-06-01T00:00:00.000000Z', 43_200_000_000L)::TIMESTAMP_NS AS ts_ns,
                            timestamp_sequence('2024-06-01T00:00:00.000000Z', 43_200_000_000L) AS ts_us
                        FROM long_sequence(20)
                    )""");

            executeWithDirectSinkDisabled(
                    "CREATE TABLE ns_ref AS (SELECT id, tag, ts_ns FROM ns_src ORDER BY id DESC) TIMESTAMP(ts_ns) PARTITION BY DAY WAL FORMAT PARQUET"
            );
            drainWalQueue();
            executeWithEngine(
                    QueryEngine.BATCH,
                    "CREATE TABLE ns_dir AS (SELECT id, tag, ts_ns FROM ns_src ORDER BY id DESC) TIMESTAMP(ts_ns) PARTITION BY DAY WAL FORMAT PARQUET"
            );
            assertNoWalSegments("ns_dir");
            assertAllPartitionsParquet("ns_dir", 10);
            assertTableParity("ns_ref", "ns_dir", "ts_ns");
            TestUtils.assertEquals(
                    "c\tlo\thi\tmin_ts\tmax_ts\n20\t1\t20\t2024-06-01T00:00:00.000000000Z\t2024-06-10T12:00:00.000000000Z\n",
                    dumpBatchQuery("SELECT count() c, min(id) lo, max(id) hi, min(ts_ns) min_ts, max(ts_ns) max_ts FROM ns_dir")
            );

            // Micro -> Nano scaling into FORMAT PARQUET WAL table
            execute("CREATE TABLE scale_to_ns_ref (id LONG, tag VARCHAR, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            execute("CREATE TABLE scale_to_ns_dir (id LONG, tag VARCHAR, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            executeWithDirectSinkDisabled("INSERT INTO scale_to_ns_ref SELECT id, tag, ts_us FROM ns_src");
            drainWalQueue();
            executeWithEngine(QueryEngine.BATCH, "INSERT INTO scale_to_ns_dir SELECT id, tag, ts_us FROM ns_src");
            assertZeroWalTransactions("scale_to_ns_dir");
            assertAllPartitionsParquet("scale_to_ns_dir", 10);
            assertTableParity("scale_to_ns_ref", "scale_to_ns_dir");
            TestUtils.assertEquals(
                    "c\tlo\thi\tmin_ts\tmax_ts\n20\t1\t20\t2024-06-01T00:00:00.000000000Z\t2024-06-10T12:00:00.000000000Z\n",
                    dumpBatchQuery("SELECT count() c, min(id) lo, max(id) hi, min(ts) min_ts, max(ts) max_ts FROM scale_to_ns_dir")
            );

            // Nano -> Micro scaling into FORMAT PARQUET WAL table
            execute("CREATE TABLE scale_to_us_ref (id LONG, tag VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            execute("CREATE TABLE scale_to_us_dir (id LONG, tag VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            executeWithDirectSinkDisabled("INSERT INTO scale_to_us_ref SELECT id, tag, ts_ns FROM ns_src");
            drainWalQueue();
            executeWithEngine(QueryEngine.BATCH, "INSERT INTO scale_to_us_dir SELECT id, tag, ts_ns FROM ns_src");
            assertZeroWalTransactions("scale_to_us_dir");
            assertAllPartitionsParquet("scale_to_us_dir", 10);
            assertTableParity("scale_to_us_ref", "scale_to_us_dir");
            TestUtils.assertEquals(
                    "c\tlo\thi\tmin_ts\tmax_ts\n20\t1\t20\t2024-06-01T00:00:00.000000Z\t2024-06-10T12:00:00.000000Z\n",
                    dumpBatchQuery("SELECT count() c, min(id) lo, max(id) hi, min(ts) min_ts, max(ts) max_ts FROM scale_to_us_dir")
            );
        });
    }

    @Test
    public void testCtasSortedAndUnsortedAllTypesMultiPartition() throws Exception {
        assertMemoryLeak(() -> {
            createRichSourceTable("rich_src", 360);

            // 1. Sorted input (15 day partitions, zero-sort fast path!).
            executeWithDirectSinkDisabled(
                    "CREATE TABLE pq_sorted_ref AS (SELECT * FROM rich_src) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET"
            );
            drainWalQueue();
            executeWithEngine(
                    QueryEngine.BATCH,
                    "CREATE TABLE pq_sorted_dir AS (SELECT * FROM rich_src) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET"
            );

            assertNoWalSegments("pq_sorted_dir");
            assertWalTableHealthy("pq_sorted_dir", 0, 0);
            assertAllPartitionsParquet("pq_sorted_dir", 15);
            assertTableParity("pq_sorted_ref", "pq_sorted_dir");
            TestUtils.assertEquals(
                    "c\ts\tc_int\tc_sym\tc_var\n360\t64980\t288\t288\t288\n",
                    dumpBatchQuery("SELECT count() c, sum(id) s, count(v_int) c_int, count(s_sym) c_sym, count(s_var) c_var FROM pq_sorted_dir")
            );

            // 2. Out-of-order input (LSD radix sort + interleaved multi-partition scatter!).
            executeWithDirectSinkDisabled(
                    "CREATE TABLE pq_unsorted_ref AS (SELECT * FROM rich_src ORDER BY (id * 37) % 360) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET"
            );
            drainWalQueue();
            executeWithEngine(
                    QueryEngine.BATCH,
                    "CREATE TABLE pq_unsorted_dir AS (SELECT * FROM rich_src ORDER BY (id * 37) % 360) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET"
            );

            assertNoWalSegments("pq_unsorted_dir");
            assertWalTableHealthy("pq_unsorted_dir", 0, 0);
            assertAllPartitionsParquet("pq_unsorted_dir", 15);
            assertTableParity("pq_unsorted_ref", "pq_unsorted_dir");
            // Unsorted input must produce identical sorted rows as sorted input.
            assertTableParity("pq_sorted_dir", "pq_unsorted_dir");

            // 3. Direct CTAS reading FROM a Parquet table (exercises LAYOUT_VARCHAR_SLICE / LAYOUT_DICT!).
            executeWithEngine(
                    QueryEngine.BATCH,
                    "CREATE TABLE pq_from_pq AS (SELECT * FROM pq_sorted_dir) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET"
            );
            assertNoWalSegments("pq_from_pq");
            assertAllPartitionsParquet("pq_from_pq", 15);
            assertTableParity("pq_sorted_dir", "pq_from_pq");
        });
    }

    @Test
    public void testInsertIntoFastPathOverlapFallbackAndOmittedColumns() throws Exception {
        assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            createRichSourceTable("ins_src", 120); // 5 days: 2024-01-01 .. 2024-01-05

            execute("CREATE TABLE ins_ref AS (SELECT * FROM ins_src WHERE 1 = 0) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            execute("CREATE TABLE ins_dir AS (SELECT * FROM ins_src WHERE 1 = 0) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");

            // 1. First bulk INSERT into empty table (days 1-2): direct Parquet fast path, 0 WAL txns!
            executeWithDirectSinkDisabled("INSERT INTO ins_ref SELECT * FROM ins_src WHERE ts < '2024-01-03T00:00:00.000000Z'");
            drainWalQueue();
            executeWithEngine(QueryEngine.BATCH, "INSERT INTO ins_dir SELECT * FROM ins_src WHERE ts < '2024-01-03T00:00:00.000000Z'");
            assertZeroWalTransactions("ins_dir");
            assertAllPartitionsParquet("ins_dir", 2);
            assertTableParity("ins_ref", "ins_dir");

            // 2. Second bulk INSERT into non-overlapping future days (days 4-5): still direct Parquet fast path, 0 WAL!
            executeWithDirectSinkDisabled("INSERT INTO ins_ref SELECT * FROM ins_src WHERE ts >= '2024-01-04T00:00:00.000000Z'");
            drainWalQueue();
            executeWithEngine(QueryEngine.BATCH, "INSERT INTO ins_dir SELECT * FROM ins_src WHERE ts >= '2024-01-04T00:00:00.000000Z'");
            assertZeroWalTransactions("ins_dir");
            assertAllPartitionsParquet("ins_dir", 4);
            assertTableParity("ins_ref", "ins_dir");

            // 3. Mid-stream overlap fallback: batch 0 has fresh day 3 (2024-01-03), later rows overlap day 1 (2024-01-01)!
            // Create a large enough source (> 1 batch = 65_536 rows) so batch 0 buffers day 6 and batch 1 hits overlap on day 1!
            execute("""
                    CREATE TABLE mid_src AS (
                        SELECT
                            x AS id,
                            'm_' || (x % 5) AS sym_s,
                            CASE WHEN x <= 70_000
                                THEN ('2024-01-10T00:00:00.000000Z'::TIMESTAMP::LONG + x * 1_000L)::TIMESTAMP
                                ELSE ('2024-01-01T12:00:00.000000Z'::TIMESTAMP::LONG + (x - 70_000) * 1_000L)::TIMESTAMP
                            END AS ts
                        FROM long_sequence(72_000)
                    )""");
            execute("CREATE TABLE mid_ref (id LONG, sym_s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            execute("CREATE TABLE mid_dir (id LONG, sym_s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            // Seed day 1 in both
            execute("INSERT INTO mid_ref VALUES (0, 'seed', '2024-01-01T00:00:00.000000Z')");
            execute("INSERT INTO mid_dir VALUES (0, 'seed', '2024-01-01T00:00:00.000000Z')");
            drainWalQueue();

            executeWithDirectSinkDisabled("INSERT INTO mid_ref SELECT id, sym_s::SYMBOL, ts FROM mid_src");
            executeWithEngine(QueryEngine.BATCH, "INSERT INTO mid_dir SELECT id, sym_s::SYMBOL, ts FROM mid_src");
            drainWalQueue();
            assertQuery("SELECT count(), min(id), max(id) FROM mid_dir")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\tmin\tmax\n72001\t0\t72000\n");
            // id=0 + 1..72_000 -> sum = 72_000*72_001/2 = 2_592_036_000; 6 distinct symbols ('seed', 'm_0'..'m_4').
            final String midExpected = "count\tsum\tcount_distinct\n72001\t2592036000\t6\n";
            TestUtils.assertEquals(midExpected, dumpBatchQuery("SELECT count(), sum(id), count_distinct(sym_s) FROM mid_ref"));
            TestUtils.assertEquals(midExpected, dumpBatchQuery("SELECT count(), sum(id), count_distinct(sym_s) FROM mid_dir"));

            // 4. Omitted target columns (SYMBOL, VARCHAR, DECIMAL, BINARY omitted -> must be NULL with symbol null flag!).
            execute("""
                    CREATE TABLE omit_ref (
                        id LONG,
                        omitted_sym SYMBOL,
                        omitted_vc VARCHAR,
                        omitted_dec DECIMAL(12, 2),
                        omitted_bin BINARY,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET""");
            execute("""
                    CREATE TABLE omit_dir (
                        id LONG,
                        omitted_sym SYMBOL,
                        omitted_vc VARCHAR,
                        omitted_dec DECIMAL(12, 2),
                        omitted_bin BINARY,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET""");
            executeWithDirectSinkDisabled("INSERT INTO omit_ref (id, ts) SELECT id, ts FROM ins_src");
            drainWalQueue();
            executeWithEngine(QueryEngine.BATCH, "INSERT INTO omit_dir (id, ts) SELECT id, ts FROM ins_src");
            assertZeroWalTransactions("omit_dir");
            assertAllPartitionsParquet("omit_dir", 5);
            assertTableParity("omit_ref", "omit_dir");
            TestUtils.assertEquals(
                    "c\tc_sym\tc_vc\tc_dec\tc_bin\n120\t0\t0\t0\t0\n",
                    dumpBatchQuery("SELECT count() c, count(omitted_sym) c_sym, count(omitted_vc) c_vc, count(omitted_dec) c_dec, sum(CASE WHEN omitted_bin IS NOT NULL THEN 1 ELSE 0 END) c_bin FROM omit_dir")
            );

            // 5. Dedup and indexed-symbol FORMAT PARQUET WAL tables cleanly fall back to WAL without error.
            execute("CREATE TABLE dedup_pq (id LONG, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET DEDUP UPSERT KEYS(ts, k)");
            executeWithEngine(QueryEngine.BATCH, "INSERT INTO dedup_pq SELECT x, (x % 5)::INT, timestamp_sequence('2024-02-01', 1_000_000L) FROM long_sequence(50)");
            drainWalQueue();
            assertQuery("SELECT count() FROM dedup_pq").noLeakCheck().noRandomAccess().expectSize().returns("count\n50\n");

            execute("CREATE TABLE idx_pq (id LONG, s SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            executeWithEngine(QueryEngine.BATCH, "INSERT INTO idx_pq SELECT x, ('s_' || (x % 4))::SYMBOL, timestamp_sequence('2024-02-01', 1_000_000L) FROM long_sequence(50)");
            drainWalQueue();
            // x = 1..50, x % 4 == 2 -> 2, 6, 10, ..., 50 (13 rows).
            assertQuery("SELECT count() FROM idx_pq WHERE s = 's_2'").noLeakCheck().noRandomAccess().expectSize().returns("count\n13\n");
        });
    }

    @Test
    public void testInsertMethodCloseWithoutCommitAndRollback() throws Exception {
        assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            execute("""
                    CREATE TABLE stage_src AS (
                        SELECT
                            x AS id,
                            ('sym_' || (x % 5))::SYMBOL AS sym,
                            'cast_' || (x % 5) AS s_raw,
                            timestamp_sequence('2024-08-01T00:00:00.000000Z', 3_600_000_000L) AS ts
                        FROM long_sequence(100)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("CREATE TABLE stage_dst (id LONG, s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");

            // 1. Direct Parquet staged path: execute() stages 100 rows, close() without commit() publishes 0 rows.
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile("INSERT INTO stage_dst SELECT id, sym, ts FROM stage_src", sqlExecutionContext);
                try (InsertOperation op = cq.popInsertOperation();
                     InsertMethod method = op.createMethod(sqlExecutionContext)) {
                    final long stagedRows = method.execute(sqlExecutionContext);
                    Assert.assertEquals(100L, stagedRows);
                    // Close WITHOUT calling method.commit() -> zero rows must be published!
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }

            assertQuery("SELECT count() FROM stage_dst").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
            assertQuery("SELECT count() FROM table_partitions('stage_dst')").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
            assertZeroWalTransactions("stage_dst");
            assertNoStagingDirsUnderDbRoot();

            // 2. Batch-0 unsupported layout fallback (computed s_raw::SYMBOL cast) must keep all 100 rows, never dropping batch 0.
            executeWithEngine(QueryEngine.BATCH, "INSERT INTO stage_dst SELECT id, s_raw::SYMBOL, ts FROM stage_src");
            drainWalQueue();
            assertQuery("SELECT count(), min(id), max(id) FROM stage_dst")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\tmin\tmax\n100\t1\t100\n");
        });
    }

    @Test
    public void testPostDirectIngestLifecycleAndFullEngineRestart() throws Exception {
        assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            createRichSourceTable("life_src", 120); // 5 days: 2024-01-01 .. 2024-01-05

            executeWithDirectSinkDisabled(
                    "CREATE TABLE life_ref AS (SELECT * FROM life_src) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET"
            );
            drainWalQueue();
            executeWithEngine(
                    QueryEngine.BATCH,
                    "CREATE TABLE life_dir AS (SELECT * FROM life_src) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET"
            );
            assertNoWalSegments("life_dir");
            assertAllPartitionsParquet("life_dir", 5);

            // 1. Follow-up in-order WAL INSERT (day 6) + O3 WAL INSERT into direct-Parquet partition (day 2).
            final String inOrderInsert = """
                    INSERT INTO %s (id, b, v_byte, v_short, v_char, v_int, v_long, v_flt, v_dbl, v_date, v_ts_ns, s_sym, s_var, s_str, v_uuid, v_ipv4, v_l256, v_geo, d8, d16, d32, d64, d128, d256, ts)
                    VALUES (9001, true, 7, 14, 'Q', 777, 7777, 1.5, 2.5, '2024-01-06'::DATE, '2024-01-06T01:00:00.000000000Z'::TIMESTAMP_NS, 'brand_new_sym', 'fresh_vc', 'fresh_str', '11111111-2222-3333-4444-555555555559', '10.1.2.3', '0x0a', 'sp052w92', 1.2m, 12.34m, 123.456m, 1234.5678m, 12345.67890m, 123456.789012m, '2024-01-06T01:00:00.000000Z')""";
            final String o3Insert = """
                    INSERT INTO %s (id, b, v_byte, v_short, v_char, v_int, v_long, v_flt, v_dbl, v_date, v_ts_ns, s_sym, s_var, s_str, v_uuid, v_ipv4, v_l256, v_geo, d8, d16, d32, d64, d128, d256, ts)
                    VALUES (9002, false, 9, 18, 'Z', 888, 8888, 3.5, 4.5, '2024-01-02'::DATE, '2024-01-02T00:30:00.000000000Z'::TIMESTAMP_NS, 'o3_new_sym', 'o3_vc', 'o3_str', '11111111-2222-3333-4444-555555555558', '10.1.2.4', '0x0b', 'sp052w92', 2.3m, 23.45m, 234.567m, 2345.6789m, 23456.78901m, 234567.890123m, '2024-01-02T00:30:00.000000Z')""";
            execute(String.format(inOrderInsert, "life_ref"));
            execute(String.format(o3Insert, "life_ref"));
            execute(String.format(inOrderInsert, "life_dir"));
            execute(String.format(o3Insert, "life_dir"));
            drainWalQueue();
            assertTableParity("life_ref", "life_dir");
            assertWalTableHealthy("life_dir", 2, 2);

            // 2. ALTER TABLE ADD COLUMN, DROP COLUMN, DROP PARTITION, CONVERT PARTITION TO NATIVE.
            final ObjList<String> lifeTables = new ObjList<>(2);
            lifeTables.add("life_ref");
            lifeTables.add("life_dir");
            for (int t = 0, tn = lifeTables.size(); t < tn; t++) {
                final String tbl = lifeTables.getQuick(t);
                execute("ALTER TABLE " + tbl + " ADD COLUMN extra_vc VARCHAR");
                execute("INSERT INTO " + tbl + " (id, extra_vc, ts) VALUES (9003, 'after_add', '2024-01-07T00:00:00.000000Z')");
                execute("ALTER TABLE " + tbl + " DROP COLUMN v_int");
                execute("ALTER TABLE " + tbl + " DROP PARTITION LIST '2024-01-01'");
                execute("ALTER TABLE " + tbl + " CONVERT PARTITION TO NATIVE LIST '2024-01-03'");
            }
            drainWalQueue();
            assertTableParity("life_ref", "life_dir");

            final String expectedBeforeRestart = dumpBatchQuery("SELECT * FROM life_dir ORDER BY ts, id");

            // 3. Full engine restart & reopen against the exact same root directory!
            engine.releaseAllWriters();
            engine.releaseAllWalWriters();
            engine.releaseAllReaders();
            engine.releaseInactive();
            try (CairoEngine reopened = new CairoEngine(configuration);
                 SqlExecutionContextImpl reopenCtx = new SqlExecutionContextImpl(reopened, 1)) {
                reopenCtx.with(AllowAllSecurityContext.INSTANCE);
                reopenCtx.setQueryEngine(QueryEngine.BATCH);
                TestUtils.assertEquals(expectedBeforeRestart, dumpQuery(reopened, reopenCtx, "SELECT * FROM life_dir ORDER BY ts, id"));
                // 120 + 3 inserted - 24 dropped (day 1) = 99 rows; min(id)=25, max(id)=9003, 1 non-null extra_vc.
                TestUtils.assertEquals(
                        "c\tlo\thi\tec\n99\t25\t9003\t1\n",
                        dumpQuery(reopened, reopenCtx, "SELECT count() c, min(id) lo, max(id) hi, count(extra_vc) ec FROM life_dir")
                );

                // Verify wal_tables() reports healthy non-suspended state with matching txns.
                final String walState = dumpQuery(reopened, reopenCtx, "SELECT suspended, bufferedTxnSize, (sequencerTxn = writerTxn) AS synced FROM wal_tables() WHERE name = 'life_dir'");
                TestUtils.assertEquals("suspended\tbufferedTxnSize\tsynced\nfalse\t0\ttrue\n", walState);
            }

            // 4. TRUNCATE TABLE on life_dir (which has a dropped column -> clean WAL fallback) works seamlessly.
            execute("TRUNCATE TABLE life_dir");
            drainWalQueue();
            assertQuery("SELECT count() FROM life_dir").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");

            executeWithEngine(QueryEngine.BATCH, "INSERT INTO life_dir (id, s_sym, s_var, ts) SELECT id, s_sym, s_var, ts FROM life_src WHERE id <= 48");
            drainWalQueue();
            assertAllPartitionsParquet("life_dir", 2);
            assertQuery("SELECT count() FROM life_dir").noLeakCheck().noRandomAccess().expectSize().returns("count\n48\n");

            // 5. TRUNCATE TABLE on a table without dropped columns takes the direct Parquet fast path again immediately.
            executeWithEngine(
                    QueryEngine.BATCH,
                    "CREATE TABLE trunc_direct AS (SELECT id, s_sym, s_var, ts FROM life_src WHERE id <= 48) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET"
            );
            assertAllPartitionsParquet("trunc_direct", 2);
            execute("TRUNCATE TABLE trunc_direct");
            drainWalQueue();
            assertQuery("SELECT count() FROM trunc_direct").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
            executeWithEngine(QueryEngine.BATCH, "INSERT INTO trunc_direct SELECT id, s_sym, s_var, ts FROM life_src WHERE id <= 48");
            // Committed directly with zero additional WAL txn (seqTxn stays at 1 from TRUNCATE).
            assertAllPartitionsParquet("trunc_direct", 2);
            assertWalTableHealthy("trunc_direct", 1, 1);
            assertQuery("SELECT count() FROM trunc_direct").noLeakCheck().noRandomAccess().expectSize().returns("count\n48\n");
        });
    }

    /**
     * CRITICAL-1 & CRITICAL-2: When a concurrent WAL commit races between {@code nativeEncodeAll}
     * and {@code publishStagedPartitions}, the sequencer write-lock gate declines direct publish,
     * cleans up staging, and drains 100% of intact buffered rows (with un-remapped original local
     * symbol IDs!) into {@code WalWriter} with zero data loss.
     */
    @Test
    public void testPostEncodeFallbackRaceZeroDataLossAndSymbolIntegrity() throws Exception {
        assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            execute("""
                    CREATE TABLE race_src AS (
                        SELECT
                            x AS id,
                            CASE x % 4 WHEN 0 THEN NULL WHEN 1 THEN 'pre_a' WHEN 2 THEN 'new_x' ELSE 'new_y' END::SYMBOL AS sym,
                            CASE x % 3 WHEN 0 THEN NULL ELSE 'vc_' || x END::VARCHAR AS vc,
                            CASE x % 3 WHEN 0 THEN NULL ELSE 'str_' || x END::STRING AS s,
                            timestamp_sequence('2024-07-02T00:00:00.000000Z', 3_600_000_000L) AS ts
                        FROM long_sequence(72)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

            execute("CREATE TABLE race_ref (id LONG, sym SYMBOL, vc VARCHAR, s STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            execute("CREATE TABLE race_dir (id LONG, sym SYMBOL, vc VARCHAR, s STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");

            // Seed day 1 with existing symbols so local-to-global remap is non-identity.
            execute("INSERT INTO race_ref VALUES (-1, 'pre_b', 'seed_vc', 'seed_s', '2024-07-01T00:00:00.000000Z'), (-2, 'pre_a', 'seed_vc2', 'seed_s2', '2024-07-01T01:00:00.000000Z')");
            execute("INSERT INTO race_dir VALUES (-1, 'pre_b', 'seed_vc', 'seed_s', '2024-07-01T00:00:00.000000Z'), (-2, 'pre_a', 'seed_vc2', 'seed_s2', '2024-07-01T01:00:00.000000Z')");
            drainWalQueue();

            // Inject a concurrent WAL commit AFTER nativeEncodeAll finishes and BEFORE publishStagedPartitions!
            final AtomicBoolean fired = new AtomicBoolean(false);
            ParquetPartitionSink.setAfterStageBeforePublishHookForTesting(() -> {
                if (fired.compareAndSet(false, true)) {
                    try {
                        execute("INSERT INTO race_dir VALUES (-3, 'concurrent_sym', 'conc_vc', 'conc_s', '2024-07-01T02:00:00.000000Z')");
                    } catch (SqlException e) {
                        throw new RuntimeException(e);
                    }
                }
            });
            try {
                executeWithEngine(QueryEngine.BATCH, "INSERT INTO race_dir SELECT * FROM race_src");
            } finally {
                ParquetPartitionSink.setAfterStageBeforePublishHookForTesting(null);
            }
            Assert.assertTrue("post-encode race hook must have fired", fired.get());
            drainWalQueue();

            // Apply the exact same transactions to reference table.
            execute("INSERT INTO race_ref VALUES (-3, 'concurrent_sym', 'conc_vc', 'conc_s', '2024-07-01T02:00:00.000000Z')");
            executeWithDirectSinkDisabled("INSERT INTO race_ref SELECT * FROM race_src");
            drainWalQueue();

            assertTableParity("race_ref", "race_dir");
            // Seeded (-1,-2,-3 -> sum -6) + 1..72 (sum 2628) = 75 rows, sum 2622, 5 distinct non-null symbols.
            TestUtils.assertEquals(
                    "c\ts\tsyms\n75\t2622\t5\n",
                    dumpBatchQuery("SELECT count() c, sum(id) s, count_distinct(sym) syms FROM race_dir")
            );
            assertQuery("SELECT count() FROM race_dir").noLeakCheck().noRandomAccess().expectSize().returns("count\n75\n");
            assertWalTableHealthy("race_dir", 3, 3);
            assertNoStagingDirsUnderDbRoot();
        });
    }

    /**
     * CRITICAL-2: Custom {@link WalListener} (HA replication / WAL shipping / PITR) disables direct
     * WAL bypass so every transaction reaches the listener; existing and concurrently created
     * materialized views never miss rows.
     */
    @Test
    public void testCustomWalListenerReplicationGateAndMatViewGate() throws Exception {
        assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            execute("""
                    CREATE TABLE rep_src AS (
                        SELECT
                            x AS id,
                            ('s_' || (x % 4))::SYMBOL AS sym,
                            timestamp_sequence('2024-08-01T00:00:00.000000Z', 3_600_000_000L) AS ts
                        FROM long_sequence(48)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

            // 1. Custom WalListener installed on engine -> direct bypass must decline and emit WAL txns.
            final AtomicInteger dataTxnsSeen = new AtomicInteger(0);
            final WalListener prevListener = engine.getWalListener();
            engine.setWalListener(new DefaultWalListener() {
                @Override
                public void dataTxnCommitted(TableToken tableToken, long txn, long timestamp, int walId, int segmentId, int segmentTxn) {
                    if (tableToken.getTableName().startsWith("rep_")) {
                        dataTxnsSeen.incrementAndGet();
                    }
                }
            });
            try {
                executeWithEngine(
                        QueryEngine.BATCH,
                        "CREATE TABLE rep_ctas AS (SELECT * FROM rep_src) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET"
                );
                execute("CREATE TABLE rep_ins (id LONG, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                executeWithEngine(QueryEngine.BATCH, "INSERT INTO rep_ins SELECT * FROM rep_src");
                drainWalQueue();
            } finally {
                engine.setWalListener(prevListener);
            }
            Assert.assertEquals("custom WalListener must receive both CTAS and INSERT WAL transactions", 2, dataTxnsSeen.get());
            assertWalTableHealthy("rep_ctas", 1, 1);
            assertWalTableHealthy("rep_ins", 1, 1);
            assertQuery("SELECT count() FROM rep_ctas").noLeakCheck().noRandomAccess().expectSize().returns("count\n48\n");
            assertQuery("SELECT count() FROM rep_ins").noLeakCheck().noRandomAccess().expectSize().returns("count\n48\n");

            // 2. Concurrent CREATE MATERIALIZED VIEW fired between nativeEncodeAll and publishStagedPartitions!
            execute("CREATE TABLE mv_base (id LONG, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            final AtomicBoolean mvCreated = new AtomicBoolean(false);
            ParquetPartitionSink.setAfterStageBeforePublishHookForTesting(() -> {
                if (mvCreated.compareAndSet(false, true)) {
                    try {
                        execute("CREATE MATERIALIZED VIEW mv_race AS (SELECT ts, count() AS cnt FROM mv_base SAMPLE BY 1d) PARTITION BY DAY");
                    } catch (SqlException e) {
                        throw new RuntimeException(e);
                    }
                }
            });
            try {
                executeWithEngine(QueryEngine.BATCH, "INSERT INTO mv_base SELECT * FROM rep_src");
            } finally {
                ParquetPartitionSink.setAfterStageBeforePublishHookForTesting(null);
            }
            Assert.assertTrue("MV race hook must have fired", mvCreated.get());
            drainWalQueue();
            drainMatViewQueue(engine);
            drainWalQueue();

            // MV must see ALL 48 rows (2 days x 24 rows), never frozen at 0!
            assertQuery("SELECT sum(cnt) FROM mv_race")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("sum\n48\n");
            assertNoStagingDirsUnderDbRoot();
        });
    }

    /**
     * CRITICAL-3: Abandoned {@code .pq_direct_*} directories left behind by a hard crash (including
     * oversized garbage {@code _pm}) are purged on {@link TableWriter} open and never corrupt a
     * subsequent direct commit's fresh {@code _pm}.
     */
    @Test
    public void testCrashRecoveryStaleStagingDirCleanupAndFreshPm() throws Exception {
        assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            execute("CREATE TABLE crash_pq (id LONG, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            engine.releaseAllWriters();

            // Plant abandoned staging dirs with oversized garbage _pm files inside the table folder.
            final TableToken token = engine.verifyTableName("crash_pq");
            final File tableDir = new File(root.toString(), token.getDirName());
            final File staleDir1 = new File(tableDir, ".pq_direct_1/p0");
            final File staleDir2 = new File(tableDir, ".pq_direct_0_999999_99/p0");
            Assert.assertTrue(staleDir1.mkdirs());
            Assert.assertTrue(staleDir2.mkdirs());
            final byte[] garbage = new byte[64 * 1024];
            for (int i = 0; i < garbage.length; i++) {
                garbage[i] = (byte) (i ^ 0x5A);
            }
            try (FileOutputStream fos1 = new FileOutputStream(new File(staleDir1, "_pm"));
                 FileOutputStream fos2 = new FileOutputStream(new File(staleDir2, "_pm"))) {
                fos1.write(garbage);
                fos2.write(garbage);
            }
            Assert.assertTrue(new File(tableDir, ".pq_direct_1").exists());
            Assert.assertTrue(new File(tableDir, ".pq_direct_0_999999_99").exists());

            // Seed source table so batch engine reads columnar ResultBatch directly.
            execute("""
                    CREATE TABLE crash_src AS (
                        SELECT x AS id, ('row_' || x)::VARCHAR AS vc, timestamp_sequence('2024-09-01T00:00:00.000000Z', 3_600_000_000L) AS ts
                        FROM long_sequence(48)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

            // Fresh direct INSERT opens TableWriter -> purges stale .pq_direct_* and writes fresh _pm via openRWFresh.
            executeWithEngine(QueryEngine.BATCH, "INSERT INTO crash_pq SELECT * FROM crash_src");
            assertZeroWalTransactions("crash_pq");
            assertAllPartitionsParquet("crash_pq", 2);
            assertNoStagingDirsUnderDbRoot();
            Assert.assertFalse(new File(tableDir, ".pq_direct_1").exists());
            Assert.assertFalse(new File(tableDir, ".pq_direct_0_999999_99").exists());

            // Restart and read on the freshly reopened engine to verify _pm integrity.
            engine.releaseAllWriters();
            engine.releaseAllReaders();
            try (CairoEngine reopened = new CairoEngine(configuration);
                 SqlExecutionContextImpl reopenCtx = new SqlExecutionContextImpl(reopened, 1)) {
                reopenCtx.with(AllowAllSecurityContext.INSTANCE);
                reopenCtx.setQueryEngine(QueryEngine.BATCH);
                TestUtils.assertEquals("count\tmin\tmax\n48\t1\t48\n", dumpQuery(reopened, reopenCtx, "SELECT count(), min(id), max(id) FROM crash_pq"));
            }
        });
    }

    /**
     * CRITICAL-4: Concurrent {@code ALTER TABLE ADD COLUMN} (including {@code SYMBOL}) or
     * {@code RENAME TABLE} between {@link InsertMethod#execute} and {@link InsertMethod#commit}
     * throws {@link TableReferenceOutOfDateException} with zero partial commits and zero staging leaks.
     */
    @Test
    public void testAlterAddColumnAndRenameBetweenExecuteAndCommit() throws Exception {
        assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            execute("""
                    CREATE TABLE ddl_src AS (
                        SELECT x AS id, timestamp_sequence('2024-10-01T00:00:00.000000Z', 3_600_000_000L) AS ts
                        FROM long_sequence(24)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

            // 1. ALTER TABLE ADD COLUMN (SYMBOL) BEFORE drainWalQueue (only sequencer structureVersion bumped)
            execute("CREATE TABLE ddl_alter_unapplied (id LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile("INSERT INTO ddl_alter_unapplied SELECT * FROM ddl_src", sqlExecutionContext);
                try (InsertOperation op = cq.popInsertOperation();
                     InsertMethod method = op.createMethod(sqlExecutionContext)) {
                    Assert.assertEquals(24L, method.execute(sqlExecutionContext));
                    execute("ALTER TABLE ddl_alter_unapplied ADD COLUMN extra_sym SYMBOL");
                    try {
                        method.commit();
                        Assert.fail("expected TableReferenceOutOfDateException after unapplied ALTER TABLE ADD COLUMN");
                    } catch (TableReferenceOutOfDateException expected) {
                        // expected
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
            drainWalQueue();
            assertQuery("SELECT count() FROM ddl_alter_unapplied").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
            assertNoStagingDirsUnderDbRoot();

            // 2. ALTER TABLE ADD COLUMN (SYMBOL) AFTER drainWalQueue (both sequencer and TableWriter metadataVersion bumped)
            execute("CREATE TABLE ddl_alter_applied (id LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile("INSERT INTO ddl_alter_applied SELECT * FROM ddl_src", sqlExecutionContext);
                try (InsertOperation op = cq.popInsertOperation();
                     InsertMethod method = op.createMethod(sqlExecutionContext)) {
                    Assert.assertEquals(24L, method.execute(sqlExecutionContext));
                    execute("ALTER TABLE ddl_alter_applied ADD COLUMN extra_sym SYMBOL");
                    drainWalQueue();
                    try {
                        method.commit();
                        Assert.fail("expected TableReferenceOutOfDateException after applied ALTER TABLE ADD COLUMN");
                    } catch (TableReferenceOutOfDateException expected) {
                        // expected
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
            assertQuery("SELECT count() FROM ddl_alter_applied").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
            assertNoStagingDirsUnderDbRoot();

            // 3. RENAME TABLE between execute() and commit()
            execute("CREATE TABLE ddl_rename_old (id LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile("INSERT INTO ddl_rename_old SELECT * FROM ddl_src", sqlExecutionContext);
                try (InsertOperation op = cq.popInsertOperation();
                     InsertMethod method = op.createMethod(sqlExecutionContext)) {
                    Assert.assertEquals(24L, method.execute(sqlExecutionContext));
                    execute("RENAME TABLE ddl_rename_old TO ddl_rename_new");
                    drainWalQueue();
                    try {
                        method.commit();
                        Assert.fail("expected TableReferenceOutOfDateException after RENAME TABLE");
                    } catch (TableReferenceOutOfDateException expected) {
                        // expected
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
            assertQuery("SELECT count() FROM ddl_rename_new").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
            assertNoStagingDirsUnderDbRoot();
        });
    }

    /**
     * CRITICAL-5, HIGH-2 & LOW-1: TTL tables cleanly route through WAL; split-partition overlap
     * (when lower half was dropped leaving a mid-day split partition) is detected and falls back to
     * WAL; and {@code 5|15|30 MINUTES} partition granularities work on direct Parquet CTAS.
     */
    @Test
    public void testTtlTableSplitPartitionOverlapAndMinuteGranularities() throws Exception {
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 10);
        assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);

            // 1. HIGH-2: TTL table must NOT bypass WAL (ApplyWal2TableJob enforces TTL).
            execute("CREATE TABLE ttl_pq (id LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY TTL 2 DAYS WAL FORMAT PARQUET");
            executeWithEngine(
                    QueryEngine.BATCH,
                    "INSERT INTO ttl_pq SELECT x, timestamp_sequence('2024-01-01T00:00:00.000000Z', 43_200_000_000L) FROM long_sequence(10)"
            );
            drainWalQueue();
            assertWalTableHealthy("ttl_pq", 1, 1);
            // 10 rows spanning 5 days with TTL 2 DAYS -> oldest days evicted by WAL apply!
            assertQuery("SELECT count() < 10 FROM ttl_pq").noLeakCheck().noRandomAccess().expectSize().returns("column\ntrue\n");

            // 2. CRITICAL-5: Split-partition overlap when lower half of 2024-04-01 was dropped leaving ONLY a mid-day split!
            execute("CREATE TABLE split_pq (id LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            execute("INSERT INTO split_pq SELECT x, timestamp_sequence('2024-04-01T00:00:00.000000Z', 60_000_000L) FROM long_sequence(600)");
            drainWalQueue();
            // Convert partition to NATIVE and O3-insert near the upper 10% so 2024-04-01 splits into 2024-04-01 and 2024-04-01T090000-000001.
            execute("ALTER TABLE split_pq CONVERT PARTITION TO NATIVE LIST '2024-04-01'");
            drainWalQueue();
            execute("INSERT INTO split_pq VALUES (-1, '2024-04-01T09:00:00.000001Z')");
            drainWalQueue();
            final String partsBeforeDrop = dumpBatchQuery("SELECT name FROM table_partitions('split_pq') ORDER BY name");
            Assert.assertTrue("expected split partition in table_partitions: " + partsBeforeDrop, partsBeforeDrop.contains("2024-04-01T09"));

            // Remove ONLY the lower half [00:00 .. 09:00:00.000001) via WAL replace-range, leaving ONLY the mid-day split!
            try (WalWriter ww = engine.getWalWriter(engine.verifyTableName("split_pq"))) {
                ww.commitWithParams(
                        MicrosTimestampDriver.floor("2024-04-01T00:00:00.000000Z"),
                        MicrosTimestampDriver.floor("2024-04-01T09:00:00.000001Z"),
                        WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE
                );
            }
            drainWalQueue();

            final String partsAfterAttach = dumpBatchQuery("SELECT name FROM table_partitions('split_pq') ORDER BY name");
            Assert.assertTrue("expected only mid-day split partition to exist: " + partsAfterAttach, partsAfterAttach.contains("2024-04-01T09"));
            Assert.assertFalse("lower half 2024-04-01 must have been dropped: " + partsAfterAttach, partsAfterAttach.contains("\n2024-04-01\n"));
            final String remainingBefore = dumpBatchQuery("SELECT count() FROM split_pq");
            final long beforeCount = Long.parseLong(remainingBefore.split("\n")[1].trim());
            Assert.assertTrue("split upper half must hold rows", beforeCount > 0);

            // Create source table on day 2024-04-01T01:00:00Z so batch engine streams ResultBatch into direct sink.
            execute("""
                    CREATE TABLE split_in_src AS (
                        SELECT 10000 + x AS id, timestamp_sequence('2024-04-01T01:00:00.000000Z', 60_000_000L) AS ts
                        FROM long_sequence(20)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

            // Now bulk-insert rows at 2024-04-01T01:00:00Z (same logical DAY as remaining mid-day split!).
            // Must detect split-partition overlap (via floored partition timestamps + getLogicalPartitionFirstIndex)
            // and fall back cleanly to WAL instead of colliding with the mid-day split!
            executeWithEngine(QueryEngine.BATCH, "INSERT INTO split_pq SELECT * FROM split_in_src");
            drainWalQueue();
            assertQuery("SELECT count() FROM split_pq")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n" + (beforeCount + 20) + "\n");
            assertQuery("SELECT count() FROM split_pq WHERE id > 10000")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n20\n");

            // 3. 5, 15, and 30 MINUTES partition granularities via direct Parquet CTAS.
            execute("""
                    CREATE TABLE min_src AS (
                        SELECT x AS id, 'm_' || x AS tag, timestamp_sequence('2024-05-01T00:00:00.000000Z', 60_000_000L) AS ts
                        FROM long_sequence(90)
                    )""");
            final ObjList<String> minGrans = new ObjList<>(3);
            minGrans.add("5 MINUTES");
            minGrans.add("15 MINUTES");
            minGrans.add("30 MINUTES");
            final int[] expectedMinParts = {18, 6, 3};
            for (int g = 0; g < minGrans.size(); g++) {
                final String gran = minGrans.getQuick(g);
                final String suffix = gran.replace(" ", "_").toLowerCase();
                final String refTbl = "min_ref_" + suffix;
                final String dirTbl = "min_dir_" + suffix;
                executeWithDirectSinkDisabled(
                        "CREATE TABLE " + refTbl + " AS (SELECT * FROM min_src ORDER BY id DESC) TIMESTAMP(ts) PARTITION BY " + gran + " WAL FORMAT PARQUET"
                );
                drainWalQueue();
                executeWithEngine(
                        QueryEngine.BATCH,
                        "CREATE TABLE " + dirTbl + " AS (SELECT * FROM min_src ORDER BY id DESC) TIMESTAMP(ts) PARTITION BY " + gran + " WAL FORMAT PARQUET"
                );
                assertNoWalSegments(dirTbl);
                assertWalTableHealthy(dirTbl, 0, 0);
                assertAllPartitionsParquet(dirTbl, expectedMinParts[g]);
                assertTableParity(refTbl, dirTbl);
                TestUtils.assertEquals(
                        "c\tlo\thi\n90\t1\t90\n",
                        dumpBatchQuery("SELECT count() c, min(id) lo, max(id) hi FROM " + dirTbl)
                );
                TestUtils.assertEquals(
                        dumpBatchQuery("SELECT name, numRows, isParquet FROM table_partitions('" + refTbl + "') ORDER BY name"),
                        dumpBatchQuery("SELECT name, numRows, isParquet FROM table_partitions('" + dirTbl + "') ORDER BY name")
                );
            }
        });
    }

    /**
     * HIGH-1 & MEDIUM-3: Verifies direct Parquet commit under {@link CommitMode#SYNC},
     * {@link CommitMode#ADAPTIVE}, and {@link CommitMode#ASYNC} across engine restarts, tests
     * {@link TestFilesFacadeImpl} fault injection rollback on {@code rename} failure, and verifies
     * explicit runtime validation in {@link TableWriter#commitDirectParquetPartitions} (works under {@code -da}).
     */
    @Test
    public void testCommitModesSyncAdaptiveAsyncAndFaultInjectionRollback() throws Exception {
        // 1. Test SYNC, ADAPTIVE, and ASYNC durability + cold engine restart recovery.
        final int[] modes = {CommitMode.SYNC, CommitMode.ADAPTIVE, CommitMode.ASYNC};
        for (int mode : modes) {
            final String modeStr = CommitMode.toString(mode);
            final File modeRoot = temp.newFolder("pq_dur_" + modeStr.toLowerCase() + "_" + System.nanoTime());
            final DefaultTestCairoConfiguration modeCfg = new DefaultTestCairoConfiguration(modeRoot.getAbsolutePath()) {
                @Override
                public int getCommitMode() {
                    return mode;
                }
            };
            TestUtils.assertMemoryLeak(() -> {
                ParquetPartitionSink.setMinInsertRowsForTesting(1);
                final String srcTbl = "dur_src_" + modeStr.toLowerCase();
                final String tbl = "dur_" + modeStr.toLowerCase();
                final String before;
                try (CairoEngine firstEngine = new CairoEngine(modeCfg);
                     SqlExecutionContextImpl firstCtx = new SqlExecutionContextImpl(firstEngine, 1)) {
                    firstCtx.with(AllowAllSecurityContext.INSTANCE);
                    firstEngine.execute(
                            "CREATE TABLE " + srcTbl + " AS (SELECT x AS id, ('s_' || (x % 5))::SYMBOL AS sym, ('v_' || x)::VARCHAR AS vc, timestamp_sequence('2024-11-01T00:00:00.000000Z', 3_600_000_000L) AS ts FROM long_sequence(72)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                            firstCtx
                    );
                    firstCtx.setQueryEngine(QueryEngine.BATCH);
                    firstEngine.execute(
                            "CREATE TABLE " + tbl + " AS (SELECT * FROM " + srcTbl + ") TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET",
                            firstCtx
                    );
                    final TableToken tok = firstEngine.verifyTableName(tbl);
                    try (Path walPath = new Path().of(modeCfg.getDbRoot()).concat(tok).concat("wal1")) {
                        Assert.assertFalse("expected 0 WAL segments for " + tbl, modeCfg.getFilesFacade().exists(walPath.$()));
                    }
                    TestUtils.assertEquals(
                            "total\tpq\n3\t3\n",
                            dumpQuery(firstEngine, firstCtx, "SELECT count() AS total, sum(CASE WHEN isParquet THEN 1 ELSE 0 END) AS pq FROM table_partitions('" + tbl + "')")
                    );
                    before = dumpQuery(firstEngine, firstCtx, "SELECT * FROM " + tbl + " ORDER BY ts, id");
                }

                // Cold restart a fresh CairoEngine against the exact same root directory!
                try (CairoEngine reopened = new CairoEngine(modeCfg);
                     SqlExecutionContextImpl reopenCtx = new SqlExecutionContextImpl(reopened, 1)) {
                    reopenCtx.with(AllowAllSecurityContext.INSTANCE);
                    reopenCtx.setQueryEngine(QueryEngine.BATCH);
                    TestUtils.assertEquals(before, dumpQuery(reopened, reopenCtx, "SELECT * FROM " + tbl + " ORDER BY ts, id"));
                    TestUtils.assertEquals(
                            "suspended\tbufferedTxnSize\nfalse\t0\n",
                            dumpQuery(reopened, reopenCtx, "SELECT suspended, bufferedTxnSize FROM wal_tables() WHERE name = '" + tbl + "'")
                    );
                }
            });
        }

        // 2. Fault injection: fail rename on the 2nd partition move -> 1st moved partition is rolled back cleanly!
        final AtomicInteger renameHits = new AtomicInteger(0);
        final FilesFacade failSecondRenameFf = new TestFilesFacadeImpl() {
            @Override
            public int rename(LPSZ from, LPSZ to) {
                if (Utf8s.containsAscii(from, ".pq_direct_") && renameHits.incrementAndGet() == 2) {
                    return Files.FILES_RENAME_ERR_OTHER;
                }
                return super.rename(from, to);
            }
        };
        assertMemoryLeak(failSecondRenameFf, () -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            execute("""
                    CREATE TABLE fi_src AS (
                        SELECT x AS id, ('s_' || (x % 3))::SYMBOL AS sym, timestamp_sequence('2024-12-01T00:00:00.000000Z', 43_200_000_000L) AS ts
                        FROM long_sequence(6)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("CREATE TABLE fi_pq (id LONG, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            try {
                executeWithEngine(QueryEngine.BATCH, "INSERT INTO fi_pq SELECT * FROM fi_src");
                Assert.fail("expected rename failure");
            } catch (CairoException expected) {
                Assert.assertTrue(expected.getMessage().contains("could not move staged direct parquet partition"));
            }
            Assert.assertEquals(2, renameHits.get());
            assertQuery("SELECT count() FROM fi_pq").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
            assertQuery("SELECT count() FROM table_partitions('fi_pq')").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
            assertNoStagingDirsUnderDbRoot();

            // Table must remain completely usable after rollback!
            renameHits.set(100);
            executeWithEngine(QueryEngine.BATCH, "INSERT INTO fi_pq SELECT * FROM fi_src");
            assertAllPartitionsParquet("fi_pq", 3);
            assertZeroWalTransactions("fi_pq");
            assertQuery("SELECT count() FROM fi_pq").noLeakCheck().noRandomAccess().expectSize().returns("count\n6\n");
        });

        // 2b. Fault injection: fail fsync under SYNC during staging durability sync -> zero rows published, zero staging dirs left.
        final File fsyncRoot = temp.newFolder("pq_fsync_fi_" + System.nanoTime());
        final AtomicBoolean failFsync = new AtomicBoolean(false);
        final FilesFacade failFsyncFf = new TestFilesFacadeImpl() {
            @Override
            public void fsyncAndClose(long fd) {
                if (failFsync.get()) {
                    close(fd);
                    throw CairoException.critical(5).put("injected fsync failure");
                }
                super.fsyncAndClose(fd);
            }
        };
        final DefaultTestCairoConfiguration fsyncCfg = new DefaultTestCairoConfiguration(fsyncRoot.getAbsolutePath()) {
            @Override
            public int getCommitMode() {
                return CommitMode.SYNC;
            }

            @Override
            public FilesFacade getFilesFacade() {
                return failFsyncFf;
            }
        };
        TestUtils.assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            try (CairoEngine fiEngine = new CairoEngine(fsyncCfg);
                 SqlExecutionContextImpl fiCtx = new SqlExecutionContextImpl(fiEngine, 1)) {
                fiCtx.with(AllowAllSecurityContext.INSTANCE);
                fiEngine.execute(
                        "CREATE TABLE fs_src AS (SELECT x AS id, timestamp_sequence('2024-12-01T00:00:00.000000Z', 43_200_000_000L) AS ts FROM long_sequence(6)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                        fiCtx
                );
                fiEngine.execute("CREATE TABLE fs_pq (id LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET", fiCtx);
                fiCtx.setQueryEngine(QueryEngine.BATCH);
                failFsync.set(true);
                try {
                    fiEngine.execute("INSERT INTO fs_pq SELECT * FROM fs_src", fiCtx);
                    Assert.fail("expected fsync failure under SYNC commit mode");
                } catch (CairoException expected) {
                    // expected
                } finally {
                    failFsync.set(false);
                }
                TestUtils.assertEquals("count\n0\n", dumpQuery(fiEngine, fiCtx, "SELECT count() FROM fs_pq"));
                final TableToken fsTok = fiEngine.verifyTableName("fs_pq");
                final File[] entries = new File(fsyncRoot, fsTok.getDirName()).listFiles();
                if (entries != null) {
                    for (File e : entries) {
                        Assert.assertFalse("orphan staging dir after fsync error: " + e.getName(), e.getName().startsWith(".pq_direct_"));
                    }
                }
            }
        });

        // 3. MEDIUM-3: Explicit runtime validation in commitDirectParquetPartitions (works under both -ea and -da!).
        assertMemoryLeak(() -> {
            execute("CREATE TABLE val_pq (id LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            final TableToken token = engine.verifyTableName("val_pq");
            try (TableWriter writer = engine.getWriter(token, "validation test");
                 Path dummyRoot = new Path().of(configuration.getDbRoot()).concat(token)) {
                final BitSet nullFlags = new BitSet();
                final LongList badSize = new LongList();
                badSize.add(0L);
                try {
                    writer.commitDirectParquetPartitions(dummyRoot, badSize, nullFlags, 0, 0, 0, "val_pq", null, null, false);
                    Assert.fail("expected bad size rejection");
                } catch (CairoException expected) {
                    Assert.assertTrue(expected.getMessage().contains("invalid direct parquet partition metadata size"));
                }

                final LongList badBounds = new LongList();
                badBounds.add(86_400_000_000L);
                badBounds.add(1L);
                badBounds.add(86_400_000_000L + 100);
                badBounds.add(86_400_000_000L + 50); // minTs > maxTs!
                badBounds.add(128L);
                try {
                    writer.commitDirectParquetPartitions(dummyRoot, badBounds, nullFlags, 0, 0, 0, "val_pq", null, null, false);
                    Assert.fail("expected minTs > maxTs rejection");
                } catch (CairoException expected) {
                    Assert.assertTrue(expected.getMessage().contains("invalid direct parquet partition metadata"));
                }

                final LongList dupPart = new LongList();
                for (int i = 0; i < 2; i++) {
                    dupPart.add(86_400_000_000L);
                    dupPart.add(1L);
                    dupPart.add(86_400_000_000L);
                    dupPart.add(86_400_000_000L + 10);
                    dupPart.add(128L);
                }
                try {
                    writer.commitDirectParquetPartitions(dummyRoot, dupPart, nullFlags, 0, 0, 0, "val_pq", null, null, false);
                    Assert.fail("expected duplicate partition timestamp rejection");
                } catch (CairoException expected) {
                    Assert.assertTrue(expected.getMessage().contains("duplicate direct parquet partition timestamp"));
                }

                // Negative partTs must be rejected at runtime (both -ea and -da).
                final LongList negPart = new LongList();
                negPart.add(-86_400_000_000L);
                negPart.add(1L);
                negPart.add(-86_400_000_000L);
                negPart.add(-86_400_000_000L + 10);
                negPart.add(128L);
                try {
                    writer.commitDirectParquetPartitions(dummyRoot, negPart, nullFlags, 0, 0, 0, "val_pq", null, null, false);
                    Assert.fail("expected negative partTs rejection");
                } catch (CairoException expected) {
                    Assert.assertTrue(expected.getMessage().contains("invalid direct parquet partition metadata"));
                }

                // Negative partTs (even with non-negative minTs on PARTITION BY DAY) must be rejected.
                final LongList negPartOnly = new LongList();
                negPartOnly.add(-86_400_000_000L);
                negPartOnly.add(1L);
                negPartOnly.add(0L);
                negPartOnly.add(10L);
                negPartOnly.add(128L);
                try {
                    writer.commitDirectParquetPartitions(dummyRoot, negPartOnly, nullFlags, 0, 0, 0, "val_pq", null, null, false);
                    Assert.fail("expected negative partTs with day floor mismatch rejection");
                } catch (CairoException expected) {
                    Assert.assertTrue(expected.getMessage().contains("invalid direct parquet partition metadata"));
                }

                // Unaligned partTs (not equal to partition floor) must be rejected.
                final LongList unalignedPart = new LongList();
                unalignedPart.add(86_400_000_000L + 1_000L);
                unalignedPart.add(1L);
                unalignedPart.add(86_400_000_000L + 1_000L);
                unalignedPart.add(86_400_000_000L + 2_000L);
                unalignedPart.add(128L);
                try {
                    writer.commitDirectParquetPartitions(dummyRoot, unalignedPart, nullFlags, 0, 0, 0, "val_pq", null, null, false);
                    Assert.fail("expected unaligned partTs rejection");
                } catch (CairoException expected) {
                    Assert.assertTrue(expected.getMessage().contains("invalid direct parquet partition metadata"));
                }

                // maxTs >= nextPartTs (spilling out of partition period) must be rejected.
                final LongList overflowMaxTs = new LongList();
                overflowMaxTs.add(86_400_000_000L);
                overflowMaxTs.add(1L);
                overflowMaxTs.add(86_400_000_000L);
                overflowMaxTs.add(2L * 86_400_000_000L);
                overflowMaxTs.add(128L);
                try {
                    writer.commitDirectParquetPartitions(dummyRoot, overflowMaxTs, nullFlags, 0, 0, 0, "val_pq", null, null, false);
                    Assert.fail("expected maxTs >= nextPartTs rejection");
                } catch (CairoException expected) {
                    Assert.assertTrue(expected.getMessage().contains("invalid direct parquet partition metadata"));
                }

                // pqFileSize <= 0 must be rejected.
                final LongList badFileSize = new LongList();
                badFileSize.add(86_400_000_000L);
                badFileSize.add(1L);
                badFileSize.add(86_400_000_000L);
                badFileSize.add(86_400_000_000L + 10);
                badFileSize.add(0L);
                try {
                    writer.commitDirectParquetPartitions(dummyRoot, badFileSize, nullFlags, 0, 0, 0, "val_pq", null, null, false);
                    Assert.fail("expected pqFileSize <= 0 rejection");
                } catch (CairoException expected) {
                    Assert.assertTrue(expected.getMessage().contains("invalid direct parquet partition metadata"));
                }
            }
        });

        // 4. MEDIUM-2: Pre-commit rename rollback under CommitMode.ADAPTIVE must not leak durableEpochCompletionRequired.
        final File adaptiveFiRoot = temp.newFolder("pq_adaptive_fi_" + System.nanoTime());
        final AtomicInteger adaptiveRenameHits = new AtomicInteger(0);
        final FilesFacade adaptiveFailRenameFf = new TestFilesFacadeImpl() {
            @Override
            public int rename(LPSZ from, LPSZ to) {
                if (Utf8s.containsAscii(from, ".pq_direct_") && adaptiveRenameHits.incrementAndGet() == 2) {
                    return Files.FILES_RENAME_ERR_OTHER;
                }
                return super.rename(from, to);
            }
        };
        final DefaultTestCairoConfiguration adaptiveFiCfg = new DefaultTestCairoConfiguration(adaptiveFiRoot.getAbsolutePath()) {
            @Override
            public int getCommitMode() {
                return CommitMode.ADAPTIVE;
            }

            @Override
            public FilesFacade getFilesFacade() {
                return adaptiveFailRenameFf;
            }
        };
        TestUtils.assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            try (CairoEngine adEngine = new CairoEngine(adaptiveFiCfg);
                 SqlExecutionContextImpl adCtx = new SqlExecutionContextImpl(adEngine, 1)) {
                adCtx.with(AllowAllSecurityContext.INSTANCE);
                adEngine.execute(
                        "CREATE TABLE ad_src AS (SELECT x AS id, timestamp_sequence('2024-12-01T00:00:00.000000Z', 43_200_000_000L) AS ts FROM long_sequence(6)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                        adCtx
                );
                adEngine.execute("CREATE TABLE ad_pq (id LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET", adCtx);
                final TableToken adTok = adEngine.verifyTableName("ad_pq");
                Assert.assertFalse(adEngine.getTableSequencerAPI().getTxnTracker(adTok).isDurableEpochCompletionRequired());
                adCtx.setQueryEngine(QueryEngine.BATCH);
                try {
                    adEngine.execute("INSERT INTO ad_pq SELECT * FROM ad_src", adCtx);
                    Assert.fail("expected ADAPTIVE rename failure");
                } catch (CairoException expected) {
                    Assert.assertTrue(expected.getMessage().contains("could not move staged direct parquet partition"));
                }
                Assert.assertEquals(2, adaptiveRenameHits.get());
                Assert.assertFalse(
                        "pre-commit rollback must restore durableEpochCompletionRequired to false",
                        adEngine.getTableSequencerAPI().getTxnTracker(adTok).isDurableEpochCompletionRequired()
                );
            }
        });
    }

    /**
     * LOW-1 Dimension 5: Non-empty target table SYMBOL dictionary merge ({@code LocalKeyIsGlobal}
     * alignment across pre-existing + new + empty + NULL symbols) with restart and follow-up O3 WAL insert.
     */
    @Test
    public void testNonEmptyTableSymbolMergeLocalKeyIsGlobal() throws Exception {
        assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            execute("CREATE TABLE sym_ref (id LONG, s1 SYMBOL, s2 SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            execute("CREATE TABLE sym_dir (id LONG, s1 SYMBOL, s2 SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");

            // Seed day 1 with pre-existing symbols in reverse order vs incoming batch.
            final String seedSql = """
                    INSERT INTO %s VALUES
                        (1, 'alpha', 'x1', '2024-03-01T01:00:00.000000Z'),
                        (2, 'beta', NULL, '2024-03-01T02:00:00.000000Z'),
                        (3, 'gamma', 'x2', '2024-03-01T03:00:00.000000Z')""";
            execute(String.format(seedSql, "sym_ref"));
            execute(String.format(seedSql, "sym_dir"));
            drainWalQueue();

            // Incoming source on days 2-3 mixes pre-existing ('gamma', 'alpha'), brand-new ('delta', 'epsilon', ''), and NULL!
            execute("""
                    CREATE TABLE sym_in AS (
                        SELECT
                            100 + x AS id,
                            CASE x % 6
                                WHEN 0 THEN NULL
                                WHEN 1 THEN 'delta'
                                WHEN 2 THEN 'gamma'
                                WHEN 3 THEN 'epsilon'
                                WHEN 4 THEN 'alpha'
                                ELSE ''
                            END::SYMBOL AS s1,
                            CASE x % 4
                                WHEN 0 THEN 'x2'
                                WHEN 1 THEN 'x3_new'
                                WHEN 2 THEN NULL
                                ELSE 'x1'
                            END::SYMBOL AS s2,
                            timestamp_sequence('2024-03-02T00:00:00.000000Z', 3_600_000_000L) AS ts
                        FROM long_sequence(48)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

            executeWithDirectSinkDisabled("INSERT INTO sym_ref SELECT * FROM sym_in");
            drainWalQueue();
            executeWithEngine(QueryEngine.BATCH, "INSERT INTO sym_dir SELECT * FROM sym_in");
            // Committed directly with zero additional WAL txn (seqTxn stays at 1 from seed)!
            assertWalTableHealthy("sym_dir", 1, 1);
            assertAllPartitionsParquet("sym_dir", 3);
            assertTableParity("sym_ref", "sym_dir");
            // 3 seeded + 48 incoming = 51 rows; s1 has 8 NULLs (43 non-null, 6 distinct including ''); s2 has 1+12 NULLs (38 non-null, 3 distinct).
            TestUtils.assertEquals(
                    "c\tc1\tc2\td1\td2\n51\t43\t38\t6\t3\n",
                    dumpBatchQuery("SELECT count() c, count(s1) c1, count(s2) c2, count_distinct(s1) d1, count_distinct(s2) d2 FROM sym_dir")
            );

            // Follow-up O3 WAL insert referencing both pre-existing and newly merged direct symbols + restart!
            execute("INSERT INTO sym_ref VALUES (999, 'delta', 'x3_new', '2024-03-02T12:30:00.000000Z')");
            execute("INSERT INTO sym_dir VALUES (999, 'delta', 'x3_new', '2024-03-02T12:30:00.000000Z')");
            drainWalQueue();
            assertTableParity("sym_ref", "sym_dir");
            TestUtils.assertEquals(
                    "c\tc1\tc2\n52\t44\t39\n",
                    dumpBatchQuery("SELECT count() c, count(s1) c1, count(s2) c2 FROM sym_dir")
            );
        });
    }

    /**
     * HIGH-3, HIGH-4 & LOW-1 Dimensions 6-7: Filtered ({@code index_ptr != 0}), reverse-scanned
     * ({@code identity_step == -1}), constant ({@code identity_step == 0}) ColumnViews, empty vs
     * NULL BINARY, negative/NULL timestamps hitting clean fallback, {@code INSERT BATCH ... O3MAXLAG},
     * {@link InsertMethod#popWriter()} draining staged rows, and repeated prepared statement execution.
     */
    @Test
    public void testFilteredReverseConstantEdgeCasesPopWriterAndRepeatedPrepared() throws Exception {
        assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            createRichSourceTable("edge_src", 120);

            // 1. Filtered (index_ptr != 0) + constant (identity_step == 0) + reverse-scanned (ORDER BY ts DESC) views.
            final String complexSelect = """
                    SELECT
                        id,
                        'const_vc'::VARCHAR AS c_vc,
                        42::INT AS c_int,
                        s_sym,
                        s_var,
                        s_str,
                        CASE WHEN id % 3 = 0 THEN NULL WHEN id % 3 = 1 THEN from_base64('') ELSE v_bin END AS v_bin,
                        v_uuid,
                        v_l256,
                        d64,
                        d128,
                        d256,
                        ts
                    FROM edge_src
                    WHERE id % 2 = 1
                    ORDER BY ts DESC""";
            executeWithDirectSinkDisabled(
                    "CREATE TABLE edge_ref AS (" + complexSelect + ") TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET"
            );
            drainWalQueue();
            executeWithEngine(
                    QueryEngine.BATCH,
                    "CREATE TABLE edge_dir AS (" + complexSelect + ") TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET"
            );
            assertNoWalSegments("edge_dir");
            assertAllPartitionsParquet("edge_dir", 5);
            assertTableParity("edge_ref", "edge_dir");
            // Odd ids in 1..120 -> 60 rows, min=1, max=119, sum=60^2=3600, sum(42)=2520.
            TestUtils.assertEquals(
                    "c\tlo\thi\ts\tsc\n60\t1\t119\t3600\t2520\n",
                    dumpBatchQuery("SELECT count() c, min(id) lo, max(id) hi, sum(id) s, sum(c_int) sc FROM edge_dir")
            );

            // 1b. Filtered native VARCHAR with aux-only predicate (`s_var IS NOT NULL` / `length(s_var) > 0`).
            executeWithDirectSinkDisabled(
                    "CREATE TABLE aux_vc_ref AS (SELECT id, s_var, ts FROM edge_src WHERE s_var IS NOT NULL AND length(s_var) > 0) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET"
            );
            drainWalQueue();
            executeWithEngine(
                    QueryEngine.BATCH,
                    "CREATE TABLE aux_vc_dir AS (SELECT id, s_var, ts FROM edge_src WHERE s_var IS NOT NULL AND length(s_var) > 0) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET"
            );
            drainWalQueue();
            assertTableParity("aux_vc_ref", "aux_vc_dir");
            // 120 rows minus x%5==0 (NULL, 24) and x%5==1 ('', 24) = 72 rows.
            TestUtils.assertEquals("c\n72\n", dumpBatchQuery("SELECT count() c FROM aux_vc_dir"));

            // 2. Negative (pre-1970) and NULL designated timestamps hit clean fallback and throw QuestDB's canonical error.
            execute("""
                    CREATE TABLE neg_src AS (
                        SELECT 1 AS id, '1969-12-31T23:00:00.000000Z'::TIMESTAMP AS ts
                        UNION ALL
                        SELECT 2 AS id, '2024-01-01T00:00:00.000000Z'::TIMESTAMP AS ts
                    )""");
            try {
                executeWithEngine(
                        QueryEngine.BATCH,
                        "CREATE TABLE neg_pq AS (SELECT * FROM neg_src) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET"
                );
                Assert.fail("expected negative designated timestamp error");
            } catch (CairoException expected) {
                Assert.assertTrue("unexpected error: " + expected.getMessage(), expected.getMessage().contains("before 1970-01-01"));
            }
            Assert.assertNull(engine.getTableTokenIfExists("neg_pq"));

            execute("""
                    CREATE TABLE null_ts_src AS (
                        SELECT 1 AS id, '2024-01-01T00:00:00.000000Z'::TIMESTAMP AS ts
                        UNION ALL
                        SELECT 2 AS id, NULL::TIMESTAMP AS ts
                    )""");
            try {
                executeWithEngine(
                        QueryEngine.BATCH,
                        "CREATE TABLE null_ts_pq AS (SELECT * FROM null_ts_src) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET"
                );
                Assert.fail("expected null designated timestamp error");
            } catch (CairoException expected) {
                Assert.assertTrue("unexpected error: " + expected.getMessage(), expected.getMessage().contains("cannot be NULL"));
            }
            Assert.assertNull(engine.getTableTokenIfExists("null_ts_pq"));
            assertNoStagingDirsUnderDbRoot();

            // 3. INSERT BATCH ... O3MAXLAG ... honors batchSize/o3MaxLag cleanly on fallback.
            execute("CREATE TABLE batch_pq (id LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            execute("INSERT INTO batch_pq VALUES (0, '2024-01-01T00:00:00.000000Z')");
            drainWalQueue();
            executeWithEngine(
                    QueryEngine.BATCH,
                    "INSERT BATCH 25 O3MAXLAG 1000000us INTO batch_pq SELECT id, ts FROM edge_src"
            );
            drainWalQueue();
            assertQuery("SELECT count(), min(id), max(id) FROM batch_pq")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\tmin\tmax\n121\t0\t120\n");

            // 4. HIGH-4: InsertMethod.popWriter() MUST drain staged direct Parquet rows before returning writer!
            execute("CREATE TABLE pop_pq (id LONG, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile("INSERT INTO pop_pq SELECT id, s_sym, ts FROM edge_src WHERE id <= 30", sqlExecutionContext);
                try (InsertOperation op = cq.popInsertOperation();
                     InsertMethod method = op.createMethod(sqlExecutionContext)) {
                    Assert.assertEquals(30L, method.execute(sqlExecutionContext));
                    try (TableWriterAPI popped = method.popWriter()) {
                        Assert.assertNotNull(popped);
                        popped.commit();
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
            drainWalQueue();
            assertQuery("SELECT count(), min(id), max(id) FROM pop_pq")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\tmin\tmax\n30\t1\t30\n");

            // 5. Repeated prepared InsertOperation execution with bind variables (PGWire-style reuse).
            execute("CREATE TABLE prep_pq (id LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            final BindVariableServiceImpl bvs = new BindVariableServiceImpl(configuration);
            try (SqlExecutionContextImpl prepCtx = new SqlExecutionContextImpl(engine, 1);
                 SqlCompiler compiler = engine.getSqlCompiler()) {
                prepCtx.with(AllowAllSecurityContext.INSTANCE, bvs, null);
                prepCtx.setQueryEngine(QueryEngine.BATCH);
                bvs.setLong(0, 1L);
                bvs.setLong(1, 24L);
                final CompiledQuery cq = compiler.compile("INSERT INTO prep_pq SELECT id, ts FROM edge_src WHERE id >= $1 AND id <= $2", prepCtx);
                try (InsertOperation op = cq.popInsertOperation()) {
                    // Execution 1: Day 1 (ids 1..24) -> direct Parquet fast path
                    try (InsertMethod m1 = op.createMethod(prepCtx)) {
                        Assert.assertEquals(24L, m1.execute(prepCtx));
                        m1.commit();
                    }
                    // Execution 2: Day 2 (ids 25..48) -> direct Parquet fast path again on same compiled InsertOperation!
                    bvs.setLong(0, 25L);
                    bvs.setLong(1, 48L);
                    try (InsertMethod m2 = op.createMethod(prepCtx)) {
                        Assert.assertEquals(24L, m2.execute(prepCtx));
                        m2.commit();
                    }
                }
            }
            assertZeroWalTransactions("prep_pq");
            assertAllPartitionsParquet("prep_pq", 2);
            assertQuery("SELECT count(), min(id), max(id) FROM prep_pq")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\tmin\tmax\n48\t1\t48\n");
        });
    }

    /**
     * HIGH-5: {@code COPY ... FROM} into {@code FORMAT PARQUET WAL} with all-inlined {@code VARCHAR}
     * (no {@code .d} file), {@code STRING}, {@code DECIMAL}, and {@code TIMESTAMP_NS}; plus failure
     * cleanup during Parquet conversion leaving zero {@code .attachable} dirs in the table folder.
     */
    @Test
    public void testCopyCsvAllTypesAllInlinedVarcharAndFailureCleanup() throws Exception {
        final String oldInputRoot = inputRoot;
        final String oldInputWorkRoot = inputWorkRoot;
        final File dir = temp.newFolder("pq_copy_edge_" + System.nanoTime());
        final File workDir = temp.newFolder("pq_copy_edge_work_" + System.nanoTime());
        inputRoot = dir.getAbsolutePath();
        inputWorkRoot = workDir.getAbsolutePath();
        try {
            // 1. All-inlined VARCHAR (<= 9 bytes -> .d absent/empty!), STRING, DECIMAL, TIMESTAMP_NS.
            assertMemoryLeak(() -> {
                final StringBuilder csv = new StringBuilder();
                csv.append("id,short_vc,s_str,dec_v,ts\n");
                for (int d = 0; d < 2; d++) {
                    for (int i = 0; i < 20; i++) {
                        final int id = d * 100 + i;
                        csv.append(id).append(',')
                                .append("v").append(i).append(',') // <= 3 bytes: 100% inlined in .i!
                                .append("str_").append(id).append(',')
                                .append(id).append(".25,")
                                .append("2024-06-0").append(d + 1)
                                .append("T00:").append(String.format("%02d", i)).append(":00.000000000Z\n");
                    }
                }
                final File csvFile = new File(dir, "inlined_types.csv");
                try (FileOutputStream fos = new FileOutputStream(csvFile)) {
                    fos.write(csv.toString().getBytes(StandardCharsets.UTF_8));
                }

                execute("""
                        CREATE TABLE copy_inlined (
                            id INT,
                            short_vc VARCHAR,
                            s_str STRING,
                            dec_v DECIMAL(10, 2),
                            ts TIMESTAMP_NS
                        ) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET""");

                try (CopyImportRequestJob copyJob = new CopyImportRequestJob(engine, 1)) {
                    try (RecordCursorFactory factory = select("COPY copy_inlined FROM 'inlined_types.csv' WITH HEADER true");
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            // consume import id row
                        }
                    }
                    copyJob.drain(0);
                }

                assertAllPartitionsParquet("copy_inlined", 2);
                assertQuery("SELECT count() FROM copy_inlined WHERE short_vc IS NOT NULL")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n40\n");
                assertQuery("SELECT short_vc, s_str, dec_v FROM copy_inlined WHERE id = 105")
                        .noLeakCheck()
                        .returns("short_vc\ts_str\tdec_v\nv5\tstr_105\t105.25\n");
            });

            // 2. Failure during convertStagedPartitionsToParquet (before movePartitions!) leaves ZERO .attachable dirs in table dir!
            final AtomicBoolean failPmOpen = new AtomicBoolean(true);
            final FilesFacade failPmFf = new TestFilesFacadeImpl() {
                @Override
                public long openRW(LPSZ name, int opts) {
                    if (failPmOpen.get() && Utf8s.endsWithAscii(name, "_pm")) {
                        return -1L;
                    }
                    return super.openRW(name, opts);
                }
            };
            assertMemoryLeak(failPmFf, () -> {
                execute("""
                        CREATE TABLE copy_fail_clean (
                            id INT,
                            short_vc VARCHAR,
                            s_str STRING,
                            dec_v DECIMAL(10, 2),
                            ts TIMESTAMP_NS
                        ) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET""");

                try (CopyImportRequestJob copyJob = new CopyImportRequestJob(engine, 1)) {
                    try (RecordCursorFactory factory = select("COPY copy_fail_clean FROM 'inlined_types.csv' WITH HEADER true");
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            // consume import id row
                        }
                    }
                    copyJob.drain(0);
                }

                // Table must have 0 rows and ZERO orphan .attachable directories!
                assertQuery("SELECT count() FROM copy_fail_clean").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
                final TableToken token = engine.verifyTableName("copy_fail_clean");
                final File tableDir = new File(root.toString(), token.getDirName());
                final File[] entries = tableDir.listFiles();
                if (entries != null) {
                    for (File entry : entries) {
                        Assert.assertFalse(
                                "orphan .attachable directory left after Parquet conversion failure: " + entry.getName(),
                                entry.getName().endsWith(configuration.getAttachPartitionSuffix())
                        );
                    }
                }
            });
        } finally {
            inputRoot = oldInputRoot;
            inputWorkRoot = oldInputWorkRoot;
        }
    }

    /**
     * CRITICAL-1: Verifies {@code CREATE LIVE VIEW} over direct-to-Parquet tables at {@code seqTxn == 0}:
     * (1) sequential Live View created after direct CTAS seeds 100% of pre-existing rows and processes
     * subsequent WAL inserts incrementally,
     * (2) sequential Live View created after direct bulk {@code INSERT} seeds 100% of pre-existing rows,
     * (3) an existing Live View forces WAL fallback (no direct bypass), and
     * (4) a concurrent {@code CREATE LIVE VIEW} landing in the post-commit {@code postDepViews} window
     * is cleanly invalidated instead of silently missing direct-committed rows.
     */
    @Test
    public void testLiveViewSequentialExistingAndPostCommitRace() throws Exception {
        assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            execute("""
                    CREATE TABLE lv_src AS (
                        SELECT
                            x AS id,
                            ('s_' || (x % 4))::SYMBOL AS sym,
                            timestamp_sequence('2024-08-01T00:00:00.000000Z', 3_600_000_000L) AS ts
                        FROM long_sequence(48)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

            try (LiveViewRefreshJob lvJob = new LiveViewRefreshJob(0, engine, 1)) {
                // 1. Sequential CREATE LIVE VIEW after direct-to-Parquet CTAS (seqTxn == 0, 48 rows on disk).
                executeWithEngine(
                        QueryEngine.BATCH,
                        "CREATE TABLE lv_ctas AS (SELECT * FROM lv_src) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET"
                );
                assertZeroWalTransactions("lv_ctas");
                assertAllPartitionsParquet("lv_ctas", 2);

                execute("""
                        CREATE LIVE VIEW lv_after_ctas FLUSH EVERY 100ms START FROM BEGINNING AS
                        SELECT ts, sym, id, sum(id) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS s
                        FROM lv_ctas""");
                final LiveViewInstance ctasLv = engine.getLiveViewRegistry().getViewInstance("lv_after_ctas");
                Assert.assertNotNull(ctasLv);
                Assert.assertEquals(LiveViewState.SEED_STATE_SEEDING, ctasLv.getStateReader().getSeedState());
                Assert.assertEquals(0L, ctasLv.getStateReader().getSeedTargetSeqTxn());

                driveLiveViewToQuiescence(lvJob, "lv_after_ctas");
                Assert.assertFalse("lv_after_ctas must stay valid after seeding", ctasLv.isInvalid());
                Assert.assertEquals(LiveViewState.SEED_STATE_ACTIVE, ctasLv.getStateReader().getSeedState());

                final String expectedCtas = dumpBatchQuery(
                        "SELECT ts, sym, id, sum(id) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS s FROM lv_ctas ORDER BY ts, sym"
                );
                TestUtils.assertEquals(
                        expectedCtas,
                        dumpBatchQuery("SELECT ts, sym, id, s FROM lv_after_ctas ORDER BY ts, sym")
                );
                // s_0 last 4 ids before WAL insert: 36 + 40 + 44 + 48 = 168.0.
                TestUtils.assertEquals("s\n168.0\n", dumpBatchQuery("SELECT s FROM lv_after_ctas WHERE id = 48"));
                assertQuery("SELECT count() FROM lv_after_ctas").noLeakCheck().noRandomAccess().expectSize().returns("count\n48\n");

                // Subsequent WAL INSERT on lv_ctas must apply incrementally without duplicating seeded rows!
                execute("INSERT INTO lv_ctas VALUES (99, 's_1', '2024-08-03T00:00:00.000000Z')");
                drainWalQueue();
                driveLiveViewToQuiescence(lvJob, "lv_after_ctas");
                Assert.assertFalse("lv_after_ctas must stay valid after incremental WAL insert", ctasLv.isInvalid());
                final String expectedCtasAfterWal = dumpBatchQuery(
                        "SELECT ts, sym, id, sum(id) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS s FROM lv_ctas ORDER BY ts, sym"
                );
                TestUtils.assertEquals(
                        expectedCtasAfterWal,
                        dumpBatchQuery("SELECT ts, sym, id, s FROM lv_after_ctas ORDER BY ts, sym")
                );
                // s_1 window ending at id=99: 37 + 41 + 45 + 99 = 222.0.
                TestUtils.assertEquals("s\n222.0\n", dumpBatchQuery("SELECT s FROM lv_after_ctas WHERE id = 99"));
                assertQuery("SELECT count() FROM lv_after_ctas").noLeakCheck().noRandomAccess().expectSize().returns("count\n49\n");

                // 2. Sequential CREATE LIVE VIEW after direct-to-Parquet bulk INSERT (seqTxn == 0, 48 rows).
                execute("CREATE TABLE lv_ins (id LONG, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                executeWithEngine(QueryEngine.BATCH, "INSERT INTO lv_ins SELECT * FROM lv_src");
                assertZeroWalTransactions("lv_ins");
                assertAllPartitionsParquet("lv_ins", 2);

                execute("""
                        CREATE LIVE VIEW lv_after_ins FLUSH EVERY 100ms START FROM BEGINNING AS
                        SELECT ts, sym, id, sum(id) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS s
                        FROM lv_ins""");
                final LiveViewInstance insLv = engine.getLiveViewRegistry().getViewInstance("lv_after_ins");
                Assert.assertNotNull(insLv);
                Assert.assertEquals(LiveViewState.SEED_STATE_SEEDING, insLv.getStateReader().getSeedState());
                driveLiveViewToQuiescence(lvJob, "lv_after_ins");
                Assert.assertFalse(insLv.isInvalid());
                assertQuery("SELECT count() FROM lv_after_ins").noLeakCheck().noRandomAccess().expectSize().returns("count\n48\n");

                // 3. Existing Live View on base table forces WAL fallback (never bypasses WAL).
                execute("CREATE TABLE lv_exist_base (id LONG, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                execute("""
                        CREATE LIVE VIEW lv_exist FLUSH EVERY 100ms START FROM BEGINNING AS
                        SELECT ts, sym, id, sum(id) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS s
                        FROM lv_exist_base""");
                executeWithEngine(QueryEngine.BATCH, "INSERT INTO lv_exist_base SELECT * FROM lv_src");
                drainWalQueue();
                assertWalTableHealthy("lv_exist_base", 1, 1);
                driveLiveViewToQuiescence(lvJob, "lv_exist");
                final LiveViewInstance existLv = engine.getLiveViewRegistry().getViewInstance("lv_exist");
                Assert.assertNotNull(existLv);
                Assert.assertFalse("existing live view must stay valid via WAL fallback", existLv.isInvalid());
                assertQuery("SELECT count() FROM lv_exist").noLeakCheck().noRandomAccess().expectSize().returns("count\n48\n");

                // 4. Concurrent CREATE LIVE VIEW firing inside TableWriter's post-commit postDepViews window
                //    must be cleanly invalidated instead of silently missing the direct-committed rows.
                execute("CREATE TABLE lv_post_base (id LONG, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                final AtomicBoolean lvRaceFired = new AtomicBoolean(false);
                TableWriter.setAfterDirectParquetCommitBeforePostDepViewCheckHookForTesting(() -> {
                    if (lvRaceFired.compareAndSet(false, true)) {
                        try {
                            execute("""
                                    CREATE LIVE VIEW lv_post_race FLUSH EVERY 100ms START FROM BEGINNING AS
                                    SELECT ts, sym, id, sum(id) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS s
                                    FROM lv_post_base""");
                        } catch (SqlException e) {
                            throw new RuntimeException(e);
                        }
                    }
                });
                try {
                    executeWithEngine(QueryEngine.BATCH, "INSERT INTO lv_post_base SELECT * FROM lv_src");
                } finally {
                    TableWriter.setAfterDirectParquetCommitBeforePostDepViewCheckHookForTesting(null);
                }
                Assert.assertTrue("post-commit live view race hook must have fired", lvRaceFired.get());
                final LiveViewInstance postRaceLv = engine.getLiveViewRegistry().getViewInstance("lv_post_race");
                Assert.assertNotNull(postRaceLv);
                Assert.assertTrue("live view racing post-commit window must be invalidated", postRaceLv.isInvalid());
                Assert.assertEquals("direct parquet partition commit", postRaceLv.getInvalidationReason().toString());

                // 5. CRITICAL-1 Dekker interleaving: createLiveView() opens baseReader AFTER pre-commit
                //    recordPartitionAttach() and BEFORE commitTxWriter() (observing size == 0), then
                //    waits until commitTxWriter() + recordPartitionAttachCommitted() + empty postDepViews
                //    all finish before calling dependentViewGraph.addLiveView(). createLiveView()'s own
                //    post-addLiveView Dekker check on partitionAttachCommittedVersion must invalidate it!
                execute("CREATE TABLE lv_dekker_base (id LONG, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                final CountDownLatch writerAtPreCommit = new CountDownLatch(1);
                final CountDownLatch lvBaseReadDone = new CountDownLatch(1);
                final CountDownLatch writerFullyDone = new CountDownLatch(1);
                final AtomicReference<Throwable> lvThreadError = new AtomicReference<>();

                TableWriter.setBeforeDirectParquetCommitTxWriterHookForTesting(() -> {
                    writerAtPreCommit.countDown();
                    try {
                        if (!lvBaseReadDone.await(30, TimeUnit.SECONDS)) {
                            throw new AssertionError("timed out waiting for createLiveView baseReader check");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException(e);
                    }
                });
                CairoEngine.setAfterCreateLiveViewBaseReadBeforeRegisterHookForTesting(() -> {
                    lvBaseReadDone.countDown();
                    try {
                        if (!writerFullyDone.await(30, TimeUnit.SECONDS)) {
                            throw new AssertionError("timed out waiting for direct commit to finish");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException(e);
                    }
                });

                final Thread lvCreateThread = new Thread(() -> {
                    try (SqlExecutionContextImpl lvCtx = new SqlExecutionContextImpl(engine, 1)) {
                        lvCtx.with(AllowAllSecurityContext.INSTANCE);
                        if (!writerAtPreCommit.await(30, TimeUnit.SECONDS)) {
                            throw new AssertionError("timed out waiting for writer pre-commit hook");
                        }
                        engine.execute("""
                                CREATE LIVE VIEW lv_dekker FLUSH EVERY 100ms START FROM BEGINNING AS
                                SELECT ts, sym, id, sum(id) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS s
                                FROM lv_dekker_base""", lvCtx);
                    } catch (Throwable t) {
                        lvThreadError.set(t);
                        lvBaseReadDone.countDown();
                    } finally {
                        Path.clearThreadLocals();
                    }
                }, "lv-dekker-race-thread");

                lvCreateThread.start();
                try {
                    executeWithEngine(QueryEngine.BATCH, "INSERT INTO lv_dekker_base SELECT * FROM lv_src");
                } finally {
                    writerFullyDone.countDown();
                    TableWriter.setBeforeDirectParquetCommitTxWriterHookForTesting(null);
                    CairoEngine.setAfterCreateLiveViewBaseReadBeforeRegisterHookForTesting(null);
                    lvCreateThread.join(30_000L);
                }
                Assert.assertFalse("createLiveView thread must have exited", lvCreateThread.isAlive());
                if (lvThreadError.get() != null) {
                    throw new AssertionError("createLiveView thread failed", lvThreadError.get());
                }
                assertZeroWalTransactions("lv_dekker_base");
                assertAllPartitionsParquet("lv_dekker_base", 2);
                assertQuery("SELECT count() FROM lv_dekker_base").noLeakCheck().noRandomAccess().expectSize().returns("count\n48\n");

                final LiveViewInstance dekkerLv = engine.getLiveViewRegistry().getViewInstance("lv_dekker");
                Assert.assertNotNull("lv_dekker must be registered", dekkerLv);
                Assert.assertTrue(
                        "createLiveView Dekker check must invalidate view that missed commitTxWriter() and postDepViews",
                        dekkerLv.isInvalid()
                );
                Assert.assertEquals("direct parquet partition commit", dekkerLv.getInvalidationReason().toString());
            }
            assertNoStagingDirsUnderDbRoot();
        });
    }

    /**
     * HIGH-2: Non-retainable {@link LimitedMemoryTracker} (whose {@link MemoryTracker#tryRetain()}
     * returns {@code false}) must NEVER be dropped to {@code null}:
     * (1) CTAS enforces its tight byte ceiling directly (throwing OOM with zero leaks), and
     * (2) bulk {@code INSERT} declines async direct staging and routes through WAL cleanly.
     */
    @Test
    public void testNonRetainableMemoryTrackerLimitEnforced() throws Exception {
        assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            execute("""
                    CREATE TABLE nrt_src AS (
                        SELECT
                            x AS id,
                            'payload_' || lpad(x::VARCHAR, 240, 'x') AS vc,
                            timestamp_sequence('2024-03-01T00:00:00.000000Z', 1_000_000L) AS ts
                        FROM long_sequence(12_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

            // 1. Tight non-retainable LimitedMemoryTracker on CTAS must enforce the limit (not bypass it!).
            try (LimitedMemoryTracker tightTracker = new LimitedMemoryTracker(64 * 1024L);
                 SqlExecutionContextImpl tightCtx = new SqlExecutionContextImpl(engine, 1) {
                     @Override
                     public MemoryTracker getMemoryTracker() {
                         return tightTracker;
                     }
                 }) {
                Assert.assertFalse("LimitedMemoryTracker must be non-retainable", tightTracker.tryRetain());
                tightCtx.with(AllowAllSecurityContext.INSTANCE);
                tightCtx.setQueryEngine(QueryEngine.BATCH);
                try {
                    engine.execute(
                            "CREATE TABLE nrt_ctas AS (SELECT * FROM nrt_src) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET",
                            tightCtx
                    );
                    Assert.fail("expected non-retainable LimitedMemoryTracker OOM on CTAS");
                } catch (CairoException expected) {
                    Assert.assertTrue("expected memory limit error: " + expected.getMessage(),
                            expected.isOutOfMemory() || expected.getMessage().toLowerCase().contains("memory"));
                }
                Assert.assertNull("failed CTAS table must be cleaned up", engine.getTableTokenIfExists("nrt_ctas"));
            }
            assertNoStagingDirsUnderDbRoot();

            // 2. Non-retainable LimitedMemoryTracker on bulk INSERT must decline async direct staging
            //    and commit cleanly via WAL (never bypassing tracker!).
            execute("CREATE TABLE nrt_ins (id LONG, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            try (LimitedMemoryTracker genTracker = new LimitedMemoryTracker(64 * 1024 * 1024L);
                 SqlExecutionContextImpl insCtx = new SqlExecutionContextImpl(engine, 1) {
                     @Override
                     public MemoryTracker getMemoryTracker() {
                         return genTracker;
                     }
                 }) {
                Assert.assertFalse(genTracker.tryRetain());
                insCtx.with(AllowAllSecurityContext.INSTANCE);
                insCtx.setQueryEngine(QueryEngine.BATCH);
                engine.execute("INSERT INTO nrt_ins SELECT * FROM nrt_src", insCtx);
            }
            drainWalQueue();
            assertWalTableHealthy("nrt_ins", 1, 1);
            assertQuery("SELECT count() FROM nrt_ins").noLeakCheck().noRandomAccess().expectSize().returns("count\n12000\n");
            assertNoStagingDirsUnderDbRoot();
        });
    }

    /**
     * HIGH-1 & HIGH-4:
     * (1) Tripping the circuit breaker INSIDE {@code drainToWriter()} during CTAS fallback
     * ({@code drainAndFinishCreateTableFallback}) must close {@code StagedDirectInsert} in
     * {@code finally} with zero native memory leaks and clean tracker release.
     * (2) Flipping HA read-only mode before CTAS direct publish or before an {@code INSERT BATCH}
     * fallback intermediate commit ({@code ic()}) must throw {@link CairoException#readOnlyAccess()}
     * with zero rows published.
     */
    @Test
    public void testCtasFallbackDrainExceptionZeroLeaksAndHaReadOnlyFence() throws Exception {
        // 1. HIGH-1: Trip cancellation inside drainToWriter during CTAS fallback under assertMemoryLeak().
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE fb_leak_src AS (
                        SELECT
                            x AS id,
                            'val_' || x AS vc,
                            timestamp_sequence('2024-06-01T00:00:00.000000Z', 3_600_000_000L) AS ts
                        FROM long_sequence(48)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

            final AtomicBoolean tripDuringDrain = new AtomicBoolean(false);
            final AtomicBoolean hookFired = new AtomicBoolean(false);
            final SqlExecutionCircuitBreakerConfiguration cbConfig = new DefaultSqlExecutionCircuitBreakerConfiguration();
            final NetworkSqlExecutionCircuitBreaker drainCancelBreaker = new NetworkSqlExecutionCircuitBreaker(engine, cbConfig) {
                @Override
                public boolean isThreadSafe() {
                    return true;
                }

                @Override
                public void statefulThrowExceptionIfTripped() {
                    if (tripDuringDrain.get()) {
                        throw CairoException.queryCancelled();
                    }
                    super.statefulThrowExceptionIfTripped();
                }

                @Override
                protected boolean testConnection(long fd) {
                    return false;
                }
            };

            // Hold no writer during staging; inside afterStageBeforePublishHook, inject a concurrent WAL
            // commit so publishStagedPartitions() returns -1 and enters drainAndFinishCreateTableFallback,
            // AND arm tripDuringDrain so drainToWriter() throws immediately on row 0!
            ParquetPartitionSink.setAfterStageBeforePublishHookForTesting(() -> {
                if (hookFired.compareAndSet(false, true)) {
                    try {
                        execute("INSERT INTO fb_leak_ctas VALUES (999, 'race', '2024-06-05T00:00:00.000000Z')");
                    } catch (SqlException e) {
                        throw new RuntimeException(e);
                    }
                    tripDuringDrain.set(true);
                }
            });

            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1) {
                @Override
                public @org.jetbrains.annotations.NotNull io.questdb.cairo.sql.SqlExecutionCircuitBreaker getCircuitBreaker() {
                    return drainCancelBreaker;
                }
            }) {
                ctx.with(AllowAllSecurityContext.INSTANCE, null, null, 1, drainCancelBreaker);
                ctx.setQueryEngine(QueryEngine.BATCH);
                try {
                    engine.execute(
                            "CREATE TABLE fb_leak_ctas AS (SELECT * FROM fb_leak_src) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET",
                            ctx
                    );
                    Assert.fail("expected cancellation inside CTAS fallback drainToWriter");
                } catch (CairoException expected) {
                    Assert.assertTrue("expected cancellation: " + expected.getMessage(),
                            expected.isCancellation() || expected.isInterruption());
                }
            } finally {
                ParquetPartitionSink.setAfterStageBeforePublishHookForTesting(null);
                drainCancelBreaker.close();
            }
            Assert.assertTrue("afterStageBeforePublishHook must have fired", hookFired.get());
            Assert.assertNull("failed CTAS table must be dropped", engine.getTableTokenIfExists("fb_leak_ctas"));
            assertNoStagingDirsUnderDbRoot();
        });

        // 2. HIGH-4: HA read-only demote before CTAS direct publish and before INSERT BATCH fallback ic()
        //    must refuse with CairoException.readOnlyAccess() and publish 0 rows.
        final File roRoot = temp.newFolder("pq_ha_ro_" + System.nanoTime());
        final DefaultTestCairoConfiguration roCfg = new DefaultTestCairoConfiguration(roRoot.getAbsolutePath());
        final AtomicBoolean isReadOnly = new AtomicBoolean(false);
        final AtomicInteger readOnlyArmAfterChecks = new AtomicInteger(-1);
        final AtomicBoolean icReadOnlyTriggered = new AtomicBoolean(false);
        TestUtils.assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            try (CairoEngine roEngine = new CairoEngine(roCfg) {
                @Override
                public boolean isReadOnlyMode() {
                    if (isReadOnly.get()) {
                        return true;
                    }
                    final int rem = readOnlyArmAfterChecks.get();
                    if (rem >= 0) {
                        if (readOnlyArmAfterChecks.decrementAndGet() < 0) {
                            icReadOnlyTriggered.set(true);
                            return true;
                        }
                    }
                    return false;
                }
            };
                 SqlExecutionContextImpl roCtx = new SqlExecutionContextImpl(roEngine, 1)) {
                roCtx.with(AllowAllSecurityContext.INSTANCE);
                roEngine.execute(
                        "CREATE TABLE ro_src AS (SELECT x AS id, timestamp_sequence('2024-07-01T00:00:00.000000Z', 3_600_000_000L) AS ts FROM long_sequence(48)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                        roCtx
                );

                // 2a. Flip read-only right after staging (before CTAS direct publish).
                ParquetPartitionSink.setAfterStageBeforePublishHookForTesting(() -> isReadOnly.set(true));
                roCtx.setQueryEngine(QueryEngine.BATCH);
                try {
                    roEngine.execute(
                            "CREATE TABLE ro_ctas AS (SELECT * FROM ro_src) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET",
                            roCtx
                    );
                    Assert.fail("expected read-only refusal on CTAS direct publish");
                } catch (CairoException expected) {
                    Assert.assertTrue("expected read-only error: " + expected.getMessage(),
                            expected.getMessage().toLowerCase().contains("read-only")
                                    || expected.getMessage().toLowerCase().contains("readonly")
                                    || expected.getMessage().toLowerCase().contains("read only"));
                } finally {
                    ParquetPartitionSink.setAfterStageBeforePublishHookForTesting(null);
                    isReadOnly.set(false);
                }

                // 2b. Flip read-only specifically on the intermediate ic() call INSIDE drainToWriter() during
                //     INSERT BATCH fallback: let commit()'s pre-publish and pre-drain checks pass so
                //     publishStagedPartitions() returns -1 and drainToWriter() enters commitIntermediateFenced!
                roEngine.execute("CREATE TABLE ro_batch (id LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET", roCtx);
                roCtx.setQueryEngine(QueryEngine.BATCH);
                final AtomicBoolean flipBeforeIc = new AtomicBoolean(false);
                ParquetPartitionSink.setAfterStageBeforePublishHookForTesting(() -> {
                    if (flipBeforeIc.compareAndSet(false, true)) {
                        try {
                            roEngine.execute("INSERT INTO ro_batch VALUES (0, '2024-07-05T00:00:00.000000Z')", roCtx);
                        } catch (SqlException e) {
                            throw new RuntimeException(e);
                        }
                        // Allow the 2 checks in InsertSelectMethodImpl.commit() (pre-publish & pre-drain),
                        // then flip read-only on check #3 inside StagedDirectInsert.drainToWriter() -> ic()!
                        readOnlyArmAfterChecks.set(2);
                    }
                });
                try {
                    roEngine.execute("INSERT BATCH 10 INTO ro_batch SELECT * FROM ro_src", roCtx);
                    Assert.fail("expected read-only refusal on INSERT BATCH fallback ic()");
                } catch (CairoException expected) {
                    Assert.assertTrue("expected read-only error: " + expected.getMessage(),
                            expected.getMessage().toLowerCase().contains("read-only")
                                    || expected.getMessage().toLowerCase().contains("readonly")
                                    || expected.getMessage().toLowerCase().contains("read only"));
                } finally {
                    ParquetPartitionSink.setAfterStageBeforePublishHookForTesting(null);
                    readOnlyArmAfterChecks.set(-1);
                    isReadOnly.set(false);
                }
                Assert.assertTrue("read-only fence inside drainToWriter ic() must have fired", icReadOnlyTriggered.get());
            }
        });
    }

    /**
     * HIGH-3 & MEDIUM-1:
     * (1) A {@link WalWriter} holding pre-existing uncommitted rows ({@code getUncommittedRowCount() != 0})
     * causes {@link ParquetPartitionSink#tryStageInsertAsSelect} to decline cleanly ({@code -1}).
     * (2) A concurrent {@code CREATE MATERIALIZED VIEW} firing inside {@link TableWriter}'s actual
     * post-commit {@code postDepViews} window queues a refresh range instead of invalidating the MV,
     * so the MV stays {@code valid} and materializes 100% of rows!
     */
    @Test
    public void testUncommittedWalWriterDeclinesAndPostCommitMatViewRefreshRange() throws Exception {
        assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            execute("""
                    CREATE TABLE mv_post_src AS (
                        SELECT
                            x AS id,
                            ('s_' || (x % 4))::SYMBOL AS sym,
                            timestamp_sequence('2024-08-01T00:00:00.000000Z', 3_600_000_000L) AS ts
                        FROM long_sequence(48)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

            // 1. MEDIUM-1: WalWriter with prior uncommitted rows must decline tryStageInsertAsSelect (-1).
            execute("CREATE TABLE uncom_pq (id LONG, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            final TableToken uncomTok = engine.verifyTableName("uncom_pq");
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (TableWriterAPI walWriter = engine.getTableWriterAPI(uncomTok, "uncommitted test");
                 RecordCursorFactory srcFactory = select("SELECT * FROM mv_post_src");
                 RecordCursor srcCursor = srcFactory.getCursor(sqlExecutionContext)) {
                final TableWriter.Row r = walWriter.newRow(MicrosTimestampDriver.floor("2024-08-05T00:00:00.000000Z"));
                r.putLong(0, 777L);
                r.putSym(1, "pre_row");
                r.append();
                Assert.assertEquals(1L, walWriter.getUncommittedRowCount());

                final ObjList<ParquetPartitionSink.StagedDirectInsert> outStaged = new ObjList<>(1);
                final RecordToRowCopier noopCopier = (ctx, src, dst) -> {
                };
                final long res = ParquetPartitionSink.tryStageInsertAsSelect(
                        engine,
                        sqlExecutionContext,
                        uncomTok,
                        walWriter,
                        srcFactory.getMetadata(),
                        null,
                        srcCursor,
                        noopCopier,
                        2,
                        -1L,
                        -1L,
                        outStaged
                );
                Assert.assertEquals("WalWriter with uncommitted rows must decline direct staging", -1L, res);
                Assert.assertEquals(0, outStaged.size());
                walWriter.commit();
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
            drainWalQueue();
            assertQuery("SELECT id, sym FROM uncom_pq").noLeakCheck().expectSize().returns("id\tsym\n777\tpre_row\n");

            // 2. HIGH-3 & MEDIUM-1: Exercise the exact post-commit race where a concurrent thread creates
            //    a materialized view AND completes its initial empty build (refresh_base_table_txn == 0,
            //    count == 0) AFTER isEligibleForDirectParquetCommit() passed and BEFORE commitTxWriter()
            //    publishes _txn. Without postDepViews' enqueueAddRefreshRange(), the MV stays stuck at
            //    0 rows forever because base seqTxn remains 0; with it, the MV stays VALID and converges to 48!
            execute("CREATE TABLE mv_post_base (id LONG, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            final AtomicBoolean mvPreCommitFired = new AtomicBoolean(false);
            final AtomicReference<Throwable> mvThreadErr = new AtomicReference<>();
            TableWriter.setBeforeDirectParquetCommitTxWriterHookForTesting(() -> {
                if (mvPreCommitFired.compareAndSet(false, true)) {
                    // Run on a separate thread (matching a real concurrent client + MV/WAL worker)
                    // so this thread's sequencer write-lock ownership assertion is not tripped by
                    // ApplyWal2TableJob acquiring mv_post_race's TableWriter.
                    final Thread mvWorker = new Thread(() -> {
                        try (SqlExecutionContextImpl mvCtx = new SqlExecutionContextImpl(engine, 1)) {
                            mvCtx.with(AllowAllSecurityContext.INSTANCE);
                            engine.execute(
                                    "CREATE MATERIALIZED VIEW mv_post_race AS (SELECT ts, count() AS cnt FROM mv_post_base SAMPLE BY 1d) PARTITION BY DAY",
                                    mvCtx
                            );
                            drainMatViewQueue(engine);
                            drainWalQueue();
                            drainMatViewQueue(engine);
                            drainWalQueue();
                            TestUtils.assertEquals(
                                    "count\n0\n",
                                    dumpQuery(engine, mvCtx, "SELECT count() FROM mv_post_race")
                            );
                            TestUtils.assertEquals(
                                    "view_status\trefresh_base_table_txn\nvalid\t0\n",
                                    dumpQuery(
                                            engine,
                                            mvCtx,
                                            "SELECT view_status, refresh_base_table_txn FROM materialized_views() WHERE view_name = 'mv_post_race'"
                                    )
                            );
                        } catch (Throwable t) {
                            mvThreadErr.set(t);
                        } finally {
                            Path.clearThreadLocals();
                            Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                        }
                    }, "mv-pre-commit-race-thread");
                    mvWorker.start();
                    try {
                        mvWorker.join(30_000L);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException(e);
                    }
                    Assert.assertFalse("concurrent MV setup thread must finish", mvWorker.isAlive());
                    if (mvThreadErr.get() != null) {
                        throw new AssertionError("concurrent MV setup thread failed", mvThreadErr.get());
                    }
                }
            });
            try {
                executeWithEngine(QueryEngine.BATCH, "INSERT INTO mv_post_base SELECT * FROM mv_post_src");
            } finally {
                TableWriter.setBeforeDirectParquetCommitTxWriterHookForTesting(null);
            }
            Assert.assertTrue("pre-commitTxWriter MV race hook must have fired", mvPreCommitFired.get());
            assertZeroWalTransactions("mv_post_base");
            assertAllPartitionsParquet("mv_post_base", 2);

            drainMatViewQueue(engine);
            drainWalQueue();
            drainMatViewQueue(engine);
            drainWalQueue();

            assertQuery("SELECT view_status, invalidation_reason FROM materialized_views() WHERE view_name = 'mv_post_race'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("view_status\tinvalidation_reason\nvalid\t\n");
            assertQuery("SELECT sum(cnt) FROM mv_post_race")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("sum\n48\n");
            assertNoStagingDirsUnderDbRoot();
        });
    }

    private void driveLiveViewToQuiescence(LiveViewRefreshJob job, String viewName) {
        driveLiveViewToQuiescence(engine, job, viewName);
    }

    private void driveLiveViewToQuiescence(CairoEngine targetEngine, LiveViewRefreshJob job, String viewName) {
        if (currentMicros < 0L) {
            setCurrentMicros(targetEngine.getConfiguration().getMicrosecondClock().getTicks());
        }
        for (int pass = 0; pass < 256; pass++) {
            setCurrentMicros(currentMicros + 250_000L);
            drainWalQueue(targetEngine);
            boolean progressed = false;
            for (int j = 0; j < 64 && job.run(); j++) {
                progressed = true;
            }
            drainWalQueue(targetEngine);
            final LiveViewInstance inst = targetEngine.getLiveViewRegistry().getViewInstance(viewName);
            if (!progressed && (inst == null || inst.getStateReader().getSeedState() != LiveViewState.SEED_STATE_SEEDING)) {
                return;
            }
        }
        Assert.fail("live view '" + viewName + "' did not converge within 256 passes");
    }

    private void assertAllPartitionsParquet(String tableName, int expectedPartitionCount) throws SqlException {
        final String dump = dumpBatchQuery(
                "SELECT count() AS total, sum(CASE WHEN isParquet THEN 1 ELSE 0 END) AS pq FROM table_partitions('" + tableName + "')"
        );
        TestUtils.assertEquals("total\tpq\n" + expectedPartitionCount + "\t" + expectedPartitionCount + "\n", dump);
    }

    private void assertNoStagingDirsUnderDbRoot() {
        final File dbRoot = new File(root.toString());
        final File[] tableDirs = dbRoot.listFiles();
        if (tableDirs == null) {
            return;
        }
        for (File tableDir : tableDirs) {
            if (!tableDir.isDirectory()) {
                continue;
            }
            final File[] children = tableDir.listFiles();
            if (children == null) {
                continue;
            }
            for (File child : children) {
                Assert.assertFalse(
                        "orphan staging directory left behind: " + child.getAbsolutePath(),
                        child.getName().startsWith(".pq_direct_")
                );
            }
        }
    }

    private void assertNoWalSegments(String tableName) {
        final TableToken token = engine.verifyTableName(tableName);
        final FilesFacade ff = configuration.getFilesFacade();
        try (Path walPath = new Path()) {
            walPath.of(configuration.getDbRoot()).concat(token).concat("wal1");
            Assert.assertFalse(
                    "expected zero WAL segments for direct Parquet table " + tableName + ", found: " + walPath,
                    ff.exists(walPath.$())
            );
        }
    }

    private void assertTableParity(String expectedTable, String actualTable) throws SqlException {
        assertTableParity(expectedTable, actualTable, "ts");
    }

    private void assertTableParity(String expectedTable, String actualTable, String tsCol) throws SqlException {
        final String expectedSql = "SELECT * FROM " + expectedTable + " ORDER BY " + tsCol + ", id";
        final String actualSql = "SELECT * FROM " + actualTable + " ORDER BY " + tsCol + ", id";
        final String expected = dumpBatchQuery(expectedSql);
        TestUtils.assertEquals("BATCH read mismatch for " + actualTable, expected, dumpBatchQuery(actualSql));
    }

    private void assertWalTableHealthy(String tableName, long expectedSeqTxn, long expectedWriterTxn) throws SqlException {
        final String dump = dumpBatchQuery(
                "SELECT suspended, sequencerTxn, writerTxn, bufferedTxnSize FROM wal_tables() WHERE name = '" + tableName + "'"
        );
        TestUtils.assertEquals(
                "suspended\tsequencerTxn\twriterTxn\tbufferedTxnSize\nfalse\t" + expectedSeqTxn + "\t" + expectedWriterTxn + "\t0\n",
                dump
        );
    }

    private void assertZeroWalTransactions(String tableName) throws SqlException {
        assertWalTableHealthy(tableName, 0, 0);
        final String txns = dumpBatchQuery("SELECT count() FROM wal_transactions('" + tableName + "')");
        TestUtils.assertEquals("count\n0\n", txns);
    }

    private void createRichSourceTable(String name, int rows) throws SqlException {
        execute(String.format("""
                CREATE TABLE %s AS (
                    SELECT
                        x AS id,
                        (x %% 2 = 0) AS b,
                        (x %% 100)::BYTE AS v_byte,
                        (x * 3)::SHORT AS v_short,
                        CASE x %% 5 WHEN 0 THEN NULL WHEN 1 THEN 'A' ELSE 'z' END::CHAR AS v_char,
                        CASE x %% 5 WHEN 0 THEN NULL ELSE (x * 7)::INT END AS v_int,
                        CASE x %% 5 WHEN 0 THEN NULL ELSE x * 11 END AS v_long,
                        CASE x %% 6 WHEN 0 THEN NULL WHEN 1 THEN NaN::FLOAT ELSE (x * 0.5)::FLOAT END AS v_flt,
                        CASE x %% 6 WHEN 0 THEN NULL WHEN 1 THEN -0.0 ELSE x * 0.25 END AS v_dbl,
                        CASE x %% 5 WHEN 0 THEN NULL ELSE (x * 86_400_000L)::DATE END AS v_date,
                        CASE x %% 5 WHEN 0 THEN NULL ELSE timestamp_sequence('2024-01-01', 1_000L) END::TIMESTAMP_NS AS v_ts_ns,
                        CASE x %% 5 WHEN 0 THEN NULL ELSE 'sym_' || (x %% 12) END::SYMBOL AS s_sym,
                        CASE x %% 5 WHEN 0 THEN NULL WHEN 1 THEN '' WHEN 2 THEN 'hi' ELSE 'long_utf8_\\u017elu\\u0165_payload_' || x END::VARCHAR AS s_var,
                        CASE x %% 5 WHEN 0 THEN NULL ELSE 'str_val_' || x END::STRING AS s_str,
                        CASE x %% 5 WHEN 0 THEN NULL ELSE rnd_bin(1, 16, 0) END AS v_bin,
                        CASE x %% 5 WHEN 0 THEN NULL ELSE ('11111111-2222-3333-4444-55555555555' || (x %% 9))::UUID END AS v_uuid,
                        CASE x %% 5 WHEN 0 THEN NULL ELSE ('10.0.0.' || (x %% 250))::IPV4 END AS v_ipv4,
                        ('0x0' || (x %% 9))::LONG256 AS v_l256,
                        'sp052w92'::GEOHASH(8c) AS v_geo,
                        CASE x %% 5 WHEN 0 THEN NULL ELSE (x %% 9)::DECIMAL(2, 1) END AS d8,
                        (x %% 90)::DECIMAL(4, 2) AS d16,
                        x::DECIMAL(9, 3) AS d32,
                        CASE x %% 5 WHEN 0 THEN NULL ELSE (x * 11)::DECIMAL(18, 4) END AS d64,
                        (x * 13)::DECIMAL(30, 5) AS d128,
                        (x * 17)::DECIMAL(60, 6) AS d256,
                        timestamp_sequence('2024-01-01T00:00:00.000000Z', 3_600_000_000L) AS ts
                    FROM long_sequence(%d)
                ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", name, rows));
    }

    private String dumpBatchQuery(String sql) throws SqlException {
        return dumpQuery(QueryEngine.BATCH, sql);
    }

    private String dumpQuery(QueryEngine engineMode, String sql) throws SqlException {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(engineMode);
        try {
            return dumpQuery(engine, sqlExecutionContext, sql);
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private static String dumpQuery(CairoEngine targetEngine, SqlExecutionContext ctx, String sql) throws SqlException {
        final StringSink sink = new StringSink();
        try (SqlCompiler compiler = targetEngine.getSqlCompiler()) {
            final CompiledQuery cq = compiler.compile(sql, ctx);
            try (RecordCursorFactory factory = cq.getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(ctx)) {
                CursorPrinter.println(cursor, factory.getMetadata(), sink);
            }
        }
        return sink.toString();
    }

    /**
     * P1-41: Streaming direct Parquet sink stays bounded under an 8 MiB per-query memory limit for:
     * (a) ordered multi-day CTAS and INSERT (~22 MiB raw -> direct Parquet, seqTxn == 0),
     * (b) ordered single-day multi-row-group INSERT (~22 MiB raw -> direct Parquet, seqTxn == 0),
     * (c) out-of-order load exceeding the memory cap -> clean WAL drain fallback with zero OOM,
     * (d) ordered-then-OOO mid-stream fallback ({@code APPEND_STREAM_OOO}) across rich column types
     * (SYMBOL, VARCHAR, STRING, BINARY, DECIMAL, NULLs) -> drains streamed Parquet + RAM buffers,
     * (e) late publish decline after streaming (concurrent WAL commit) -> drains streamed Parquet +
     * buffers cleanly into WAL without losing any row.
     */
    @Test
    public void testStreamingDirectSinkUnder8MbMemoryLimitP141() throws Exception {
        final long limit8Mb = 8L * 1024L * 1024L;
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit8Mb);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 20_000);
        try {
            assertMemoryLeak(() -> {
                ParquetPartitionSink.setMinInsertRowsForTesting(1);

                // (a) Ordered multi-day (~22 MiB raw across 10 days > 8 MiB limit): CTAS and INSERT both commit directly.
                execute("""
                        CREATE TABLE p141_multi_src AS (
                            SELECT
                                x AS id,
                                ('sym_' || (x % 64))::SYMBOL AS s_sym,
                                ('payload_' || lpad(x::VARCHAR, 128, 'a'))::VARCHAR AS vc,
                                (x * 0.5) AS val,
                                timestamp_sequence('2024-01-01T00:00:00.000000Z', 5_760_000L) AS ts
                            FROM long_sequence(150_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

                executeWithEngine(
                        QueryEngine.BATCH,
                        "CREATE TABLE p141_multi_ctas AS (SELECT * FROM p141_multi_src) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET"
                );
                assertWalTableHealthy("p141_multi_ctas", 0, 0);
                assertNoStagingDirsUnderDbRoot();
                assertQuery("SELECT count(), min(id), max(id), count_distinct(s_sym) FROM p141_multi_ctas")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\tmin\tmax\tcount_distinct\n150000\t1\t150000\t64\n");

                execute("CREATE TABLE p141_multi_ins (id LONG, s_sym SYMBOL, vc VARCHAR, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                executeWithEngine(QueryEngine.BATCH, "INSERT INTO p141_multi_ins SELECT * FROM p141_multi_src");
                assertWalTableHealthy("p141_multi_ins", 0, 0);
                assertNoStagingDirsUnderDbRoot();
                assertQuery("SELECT count(), min(id), max(id), count_distinct(s_sym) FROM p141_multi_ins")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\tmin\tmax\tcount_distinct\n150000\t1\t150000\t64\n");

                // (b) Ordered single-day multi-row-group (~22 MiB raw > 8 MiB limit): streams row groups directly.
                execute("""
                        CREATE TABLE p141_single_src AS (
                            SELECT
                                x AS id,
                                ('k_' || (x % 32))::SYMBOL AS s_sym,
                                ('single_' || lpad(x::VARCHAR, 128, 'b'))::VARCHAR AS vc,
                                timestamp_sequence('2024-02-01T00:00:00.000000Z', 100_000L) AS ts
                            FROM long_sequence(150_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
                execute("CREATE TABLE p141_single_ins (id LONG, s_sym SYMBOL, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                executeWithEngine(QueryEngine.BATCH, "INSERT INTO p141_single_ins SELECT * FROM p141_single_src");
                assertWalTableHealthy("p141_single_ins", 0, 0);
                assertNoStagingDirsUnderDbRoot();
                assertQuery("SELECT count(), min(id), max(id), count_distinct(s_sym) FROM p141_single_ins")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\tmin\tmax\tcount_distinct\n150000\t1\t150000\t32\n");

                // (c) Out-of-order load exceeding 8 MiB cap: cleanly drains to WAL with zero OOM.
                execute("""
                        CREATE TABLE p141_ooo_src AS (
                            SELECT
                                x AS id,
                                ('o_' || (x % 16))::SYMBOL AS s_sym,
                                ('ooo_' || lpad(x::VARCHAR, 128, 'c'))::VARCHAR AS vc,
                                ('2024-03-01T00:00:00.000000Z'::TIMESTAMP + ((100_000 - x) * 100_000L)) AS ts
                            FROM long_sequence(100_000)
                        )""");
                execute("CREATE TABLE p141_ooo_ins (id LONG, s_sym SYMBOL, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                executeWithEngine(QueryEngine.BATCH, "INSERT INTO p141_ooo_ins SELECT * FROM p141_ooo_src");
                drainWalQueue();
                assertNoStagingDirsUnderDbRoot();
                assertQuery("SELECT count(), min(id), max(id), count_distinct(s_sym) FROM p141_ooo_ins")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\tmin\tmax\tcount_distinct\n100000\t1\t100000\t16\n");

                // (d) Ordered-then-OOO mid-stream fallback (APPEND_STREAM_OOO) across rich column types:
                //     first 40_000 rows span 2024-04-01..02 (~6 MiB -> streams p0 to disk),
                //     then tail rows jump back to 2024-04-01 (triggers APPEND_STREAM_OOO and drains
                //     both streamed Parquet files and remaining buffers via ParquetPartitionDecoder).
                execute("""
                        CREATE TABLE p141_rich_src AS (
                            SELECT
                                x AS id,
                                CASE WHEN x % 7 = 0 THEN NULL ELSE 'sym_' || (x % 10) END::SYMBOL AS s_sym,
                                CASE WHEN x % 5 = 0 THEN NULL ELSE 'vc_' || lpad(x::VARCHAR, 140, 'v') END::VARCHAR AS s_var,
                                CASE WHEN x % 6 = 0 THEN NULL ELSE 'str_' || x END::STRING AS s_str,
                                CASE WHEN x % 8 = 0 THEN NULL ELSE rnd_bin(4, 16, 0) END AS v_bin,
                                CASE WHEN x % 9 = 0 THEN NULL ELSE (x * 3)::DECIMAL(18, 4) END AS d64,
                                CASE
                                    WHEN x <= 25_000 THEN ('2024-04-01T00:00:00.000000Z'::TIMESTAMP + x * 1_000_000L)
                                    WHEN x <= 50_000 THEN ('2024-04-02T00:00:00.000000Z'::TIMESTAMP + (x - 25_000) * 1_000_000L)
                                    ELSE ('2024-04-01T20:00:00.000000Z'::TIMESTAMP + (x - 50_000) * 1_000_000L)
                                END AS ts
                            FROM long_sequence(52_000)
                        )""");
                execute("""
                        CREATE TABLE p141_rich_dst (
                            id LONG,
                            s_sym SYMBOL,
                            s_var VARCHAR,
                            s_str STRING,
                            v_bin BINARY,
                            d64 DECIMAL(18, 4),
                            ts TIMESTAMP
                        ) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET""");
                executeWithEngine(QueryEngine.BATCH, "INSERT INTO p141_rich_dst SELECT * FROM p141_rich_src");
                drainWalQueue();
                assertNoStagingDirsUnderDbRoot();
                Assert.assertEquals(
                        dumpQuery(QueryEngine.BATCH, "SELECT count(), sum(id), count_distinct(s_sym), count(s_sym), count(s_var), count(s_str), sum(CASE WHEN v_bin IS NOT NULL THEN length(v_bin) ELSE 0 END), count(d64) FROM p141_rich_src"),
                        dumpQuery(QueryEngine.BATCH, "SELECT count(), sum(id), count_distinct(s_sym), count(s_sym), count(s_var), count(s_str), sum(CASE WHEN v_bin IS NOT NULL THEN length(v_bin) ELSE 0 END), count(d64) FROM p141_rich_dst")
                );

                // (e) Late publish decline AFTER streaming (concurrent WAL commit fires right before publish):
                //     streamed Parquet partitions drain cleanly into WAL alongside the concurrent WAL row.
                execute("CREATE TABLE p141_decline_dst (id LONG, s_sym SYMBOL, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                final AtomicBoolean firedDecline = new AtomicBoolean(false);
                ParquetPartitionSink.setAfterStageBeforePublishHookForTesting(() -> {
                    if (firedDecline.compareAndSet(false, true)) {
                        final TableToken tok = engine.verifyTableName("p141_decline_dst");
                        try (WalWriter ww = engine.getWalWriter(tok)) {
                            final TableWriter.Row row = ww.newRow(MicrosTimestampDriver.floor("2024-05-01T00:00:00.000000Z"));
                            row.putLong(0, 999_999L);
                            row.putSym(1, "concurrent_sym");
                            row.putVarchar(2, new Utf8String("concurrent_vc"));
                            row.append();
                            ww.commit();
                        }
                    }
                });
                try {
                    executeWithEngine(
                            QueryEngine.BATCH,
                            "INSERT INTO p141_decline_dst SELECT id, s_sym, vc, ts FROM p141_single_src WHERE id <= 60_000"
                    );
                } finally {
                    ParquetPartitionSink.setAfterStageBeforePublishHookForTesting(null);
                }
                Assert.assertTrue("afterStageBeforePublish hook must have fired", firedDecline.get());
                drainWalQueue();
                assertNoStagingDirsUnderDbRoot();
                assertQuery("SELECT count(), max(id), count_distinct(s_sym) FROM p141_decline_dst")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\tmax\tcount_distinct\n60001\t999999\t33\n");
            });
        } finally {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
        }
    }

    /**
     * P1-42: Direct Parquet commit pre-scales symbol map capacities BEFORE inserting symbols and
     * BEFORE acquiring the sequencer write lock, so a 200k-distinct-symbol bulk insert into a
     * default-capacity (256) symbol column scales capacity to {@code >= 262_144} and stays fast
     * on subsequent direct inserts.
     */
    @Test
    public void testLargeSymbolCapacityPreScalingAndRepeatedDirectCommitsP142() throws Exception {
        assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            execute("""
                    CREATE TABLE p142_src1 AS (
                        SELECT
                            x AS id,
                            ('sym_' || x)::SYMBOL AS s,
                            timestamp_sequence('2024-06-01T00:00:00.000000Z', 100_000L) AS ts
                        FROM long_sequence(200_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("CREATE TABLE p142_sym (id LONG, s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");

            executeWithEngine(QueryEngine.BATCH, "INSERT INTO p142_sym SELECT * FROM p142_src1");
            assertWalTableHealthy("p142_sym", 0, 0);
            assertNoStagingDirsUnderDbRoot();

            final TableToken tok = engine.verifyTableName("p142_sym");
            try (TableWriter writer = getWriter(tok)) {
                final int capacity = writer.getSymbolMapWriter(1).getSymbolCapacity();
                Assert.assertTrue(
                        "expected pre-scaled symbol capacity >= 262_144, got " + capacity,
                        capacity >= 262_144
                );
            }
            try (TableReader reader = getReader(tok)) {
                Assert.assertEquals(200_000, reader.getSymbolMapReader(1).getSymbolCount());
            }

            // Second direct Parquet insert on the next day: mixes existing + 10_000 brand-new symbols.
            // Also verifies direct commit still works after changeSymbolCapacity bumped writer metadataVersion.
            execute("""
                    CREATE TABLE p142_src2 AS (
                        SELECT
                            x AS id,
                            ('sym_' || (CASE WHEN x <= 10_000 THEN x ELSE 200_000 + x END))::SYMBOL AS s,
                            timestamp_sequence('2024-06-02T00:00:00.000000Z', 100_000L) AS ts
                        FROM long_sequence(20_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            executeWithEngine(QueryEngine.BATCH, "INSERT INTO p142_sym SELECT * FROM p142_src2");
            assertWalTableHealthy("p142_sym", 0, 0);
            assertQuery("SELECT count(), count_distinct(s) FROM p142_sym")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\tcount_distinct\n220000\t210000\n");
        });
    }

    /**
     * P1-44: Under {@link CommitMode#ADAPTIVE}, a non-fatal savepoint failure in
     * {@code completeDurableEpochAfter("direct parquet sink")} AFTER {@code _txn} is published
     * must NOT return a retryable error to clients (which would cause double-insertion); rows
     * stay committed once, {@link SeqTxnTracker#isDurableEpochOwed()} stays {@code true}, and
     * subsequent writes complete the savepoint cleanly.
     */
    @Test
    public void testAdaptivePostPublishDurableEpochFailureNoDuplicateInsertP144() throws Exception {
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
        setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_INTERVAL, -1);
        final AtomicBoolean failEpochOnce = new AtomicBoolean(false);
        final AtomicInteger epochFailuresInjected = new AtomicInteger(0);
        final FilesFacade epochFailFf = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (failEpochOnce.get() && Utf8s.containsAscii(name, DurableEpochManifest.FILE_NAME)) {
                    epochFailuresInjected.incrementAndGet();
                    return -1L;
                }
                return super.openRW(name, opts);
            }
        };
        try {
            assertMemoryLeak(epochFailFf, () -> {
                ParquetPartitionSink.setMinInsertRowsForTesting(1);
                execute("CREATE TABLE p144_adapt (id LONG, s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                execute("""
                        CREATE TABLE p144_src AS (
                            SELECT
                                x AS id,
                                ('k_' || (x % 5))::SYMBOL AS s,
                                timestamp_sequence('2024-07-01T00:00:00.000000Z', 1_000_000L) AS ts
                            FROM long_sequence(500)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

                // Arm post-publish durable epoch failure right before publish.
                ParquetPartitionSink.setAfterStageBeforePublishHookForTesting(() -> failEpochOnce.set(true));
                try {
                    // Must succeed without throwing a retryable error!
                    executeWithEngine(QueryEngine.BATCH, "INSERT INTO p144_adapt SELECT * FROM p144_src");
                } finally {
                    ParquetPartitionSink.setAfterStageBeforePublishHookForTesting(null);
                    failEpochOnce.set(false);
                }

                Assert.assertTrue("expected durable epoch savepoint failure to be injected", epochFailuresInjected.get() > 0);
                final TableToken tok = engine.verifyTableName("p144_adapt");
                final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(tok);
                Assert.assertTrue("durableEpochOwed must remain armed for follow-up savepoint", tracker.isDurableEpochOwed());

                // Exact 500 rows committed once, zero staging dirs left.
                assertNoStagingDirsUnderDbRoot();
                assertQuery("SELECT count(), min(id), max(id) FROM p144_adapt")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\tmin\tmax\n500\t1\t500\n");

                // Subsequent direct insert completes the owed durable epoch cleanly.
                execute("""
                        CREATE TABLE p144_src2 AS (
                            SELECT
                                x + 500 AS id,
                                ('k_' || (x % 5))::SYMBOL AS s,
                                timestamp_sequence('2024-07-02T00:00:00.000000Z', 1_000_000L) AS ts
                            FROM long_sequence(100)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
                executeWithEngine(QueryEngine.BATCH, "INSERT INTO p144_adapt SELECT * FROM p144_src2");
                Assert.assertFalse("follow-up direct commit must clear durableEpochOwed", tracker.isDurableEpochOwed());
                assertQuery("SELECT count() FROM p144_adapt").noLeakCheck().noRandomAccess().expectSize().returns("count\n600\n");
            });
        } finally {
            setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
            setProperty(PropertyKey.CAIRO_ADAPTIVE_EPOCH_INTERVAL, 1000);
        }
    }

    /**
     * M3, M4, M5, and Low fixes:
     * (1) M3: Direct Parquet encoding across 400 partitions opens zero upfront {@code _pm} FDs in Java.
     * (2) M4: All 4 direct Parquet lock reasons are whitelisted in {@link TableUtils#isUnsolicitedTableLock}.
     * (3) M5: {@code cairo.sql.direct.parquet.sink.enabled} and {@code cairo.sql.direct.parquet.sink.min.insert.rows}
     * are honored by {@link PropServerConfiguration} (and invalid values rejected).
     * (4) Low: {@link O3PartitionPurgeJob} ignores active {@code .pq_direct_*} staging directories cleanly.
     */
    @Test
    public void testMetaFdLazyCreateLockReasonsConfigAndPurgeJobM3M4M5() throws Exception {
        // M4: Lock reasons must NOT be classified as unsolicited.
        Assert.assertFalse(TableUtils.isUnsolicitedTableLock(TableUtils.DIRECT_PARQUET_CTAS_LOCK_REASON));
        Assert.assertFalse(TableUtils.isUnsolicitedTableLock(TableUtils.DIRECT_PARQUET_INSERT_CHECK_LOCK_REASON));
        Assert.assertFalse(TableUtils.isUnsolicitedTableLock(TableUtils.DIRECT_PARQUET_SNAPSHOT_LOCK_REASON));
        Assert.assertFalse(TableUtils.isUnsolicitedTableLock(TableUtils.DIRECT_PARQUET_COMMIT_LOCK_REASON));

        // M5: PropServerConfiguration validates cairo.sql.direct.parquet.sink.min.insert.rows >= 1.
        final File cfgRoot = temp.newFolder("m5_cfg_root_" + System.nanoTime());
        final File confDir = new File(cfgRoot, "conf");
        Assert.assertTrue(confDir.mkdirs());
        TestUtils.writeStringToFile(new File(confDir, "mime.types"), "text/plain txt\n");
        final Properties badProps = new Properties();
        badProps.setProperty(PropertyKey.CAIRO_SQL_DIRECT_PARQUET_SINK_MIN_INSERT_ROWS.getPropertyPath(), "0");
        try {
            new PropServerConfiguration(cfgRoot.getAbsolutePath(), badProps, null, LOG, new io.questdb.BuildInformationHolder());
            Assert.fail("expected ServerConfigurationException for min.insert.rows=0");
        } catch (ServerConfigurationException expected) {
            TestUtils.assertContains(expected.getMessage(), "min insert rows must be >= 1");
        }

        // M3: 400-partition direct Parquet insert opens zero _pm files via Java FilesFacade.
        final AtomicInteger javaMetaOpens = new AtomicInteger(0);
        final FilesFacade spyMetaFf = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.containsAscii(name, TableUtils.DIRECT_PARQUET_STAGING_PREFIX)
                        && Utf8s.endsWithAscii(name, TableUtils.PARQUET_METADATA_FILE_NAME)) {
                    javaMetaOpens.incrementAndGet();
                }
                return super.openRW(name, opts);
            }
        };
        assertMemoryLeak(spyMetaFf, () -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            execute("""
                    CREATE TABLE m3_src AS (
                        SELECT
                            x AS id,
                            timestamp_sequence('2023-01-01T00:00:00.000000Z', 86_400_000_000L) AS ts
                        FROM long_sequence(400)
                    )""");
            execute("CREATE TABLE m3_many (id LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            executeWithEngine(QueryEngine.BATCH, "INSERT INTO m3_many SELECT * FROM m3_src");
            assertWalTableHealthy("m3_many", 0, 0);
            Assert.assertEquals("Java must open zero _pm FDs upfront when Rust creates _pm per thread", 0, javaMetaOpens.get());
            assertQuery("SELECT count(), min(id), max(id) FROM m3_many")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\tmin\tmax\n400\t1\t400\n");

            // Low: Active .pq_direct_* staging dir inside table dir is ignored cleanly by O3PartitionPurgeJob.
            final TableToken tok = engine.verifyTableName("m3_many");
            final String activeStagingName = TableUtils.DIRECT_PARQUET_STAGING_PREFIX + "test_active_purge";
            final File activeStagingDir = new File(new File(configuration.getDbRoot(), tok.getDirName()), activeStagingName);
            Assert.assertTrue(activeStagingDir.mkdirs());
            TableUtils.registerDirectParquetStagingDir(activeStagingName);
            try (O3PartitionPurgeJob purgeJob = new O3PartitionPurgeJob(engine, 1)) {
                purgeJob.drain(0);
                Assert.assertTrue("active .pq_direct_ dir must not be deleted by O3PartitionPurgeJob", activeStagingDir.exists());
            } finally {
                TableUtils.unregisterDirectParquetStagingDir(activeStagingName);
                Assert.assertTrue(activeStagingDir.delete());
            }
        });

        // M5: Runtime config toggles (enabled=false and custom min.insert.rows=500) work end-to-end.
        setProperty(PropertyKey.CAIRO_SQL_DIRECT_PARQUET_SINK_ENABLED, "false");
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE m5_off (id LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                executeWithEngine(
                        QueryEngine.BATCH,
                        "INSERT INTO m5_off SELECT x, timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L) FROM long_sequence(100)"
                );
                drainWalQueue();
                assertWalTableHealthy("m5_off", 1, 1);
            });
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_DIRECT_PARQUET_SINK_ENABLED, "true");
        }

        setProperty(PropertyKey.CAIRO_SQL_DIRECT_PARQUET_SINK_MIN_INSERT_ROWS, 500L);
        try {
            assertMemoryLeak(() -> {
                ParquetPartitionSink.setMinInsertRowsForTesting(ParquetPartitionSink.DEFAULT_MIN_INSERT_ROWS);
                execute("""
                        CREATE TABLE m5_src AS (
                            SELECT
                                x AS id,
                                timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L) AS ts
                            FROM long_sequence(600)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
                execute("CREATE TABLE m5_thr_small (id LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                executeWithEngine(
                        QueryEngine.BATCH,
                        "INSERT INTO m5_thr_small SELECT * FROM m5_src WHERE id <= 100"
                );
                drainWalQueue();
                assertWalTableHealthy("m5_thr_small", 1, 1);

                execute("CREATE TABLE m5_thr_big (id LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                executeWithEngine(
                        QueryEngine.BATCH,
                        "INSERT INTO m5_thr_big SELECT * FROM m5_src"
                );
                assertWalTableHealthy("m5_thr_big", 0, 0);
                assertQuery("SELECT count() FROM m5_thr_big").noLeakCheck().noRandomAccess().expectSize().returns("count\n600\n");
            });
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_DIRECT_PARQUET_SINK_MIN_INSERT_ROWS, ParquetPartitionSink.DEFAULT_MIN_INSERT_ROWS);
        }
    }

    /**
     * Unsorted {@code CREATE TABLE ... WAL FORMAT PARQUET AS SELECT} and
     * {@code INSERT INTO ... SELECT} exceeding memory budget enter Mode 3 (bounded-memory LZ4
     * sorted-run spill + streaming K-way merge) instead of falling back to WAL, AND still drain
     * losslessly if a later batch hits {@code APPEND_OVERLAP} or concurrent publish declines.
     */
    @Test
    public void testUnsortedCtasAndInsertSelectMode3SpillAndFallback() throws Exception {
        assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            ParquetPartitionSink.setSpillThresholdBytesForTesting(128L * 1024L);
            try {
                // Unsorted source: 12,000 rows interleaved in reverse order across 4 days.
                execute("""
                        CREATE TABLE m3_unsorted_src AS (
                            SELECT
                                x AS id,
                                dateadd('d', -(x % 4)::INT, '2024-06-10T00:00:00.000000Z'::TIMESTAMP)
                                    + ((12_000 - x) / 3) * 1_000L AS ts,
                                CASE WHEN x % 17 = 0 THEN NULL ELSE concat('sym_', (x % 83)::STRING) END::SYMBOL AS sym,
                                CASE
                                    WHEN x % 19 = 0 THEN NULL
                                    WHEN x % 3 = 0 THEN concat('in_', x)
                                    ELSE concat('out_of_line_payload_utf8_é_', x, '_padding_block')
                                END::VARCHAR AS vc,
                                CASE WHEN x % 23 = 0 THEN NULL ELSE concat('s_', x) END::STRING AS str_col,
                                (x * 1.5)::DOUBLE AS dval
                            FROM long_sequence(12_000)
                        )""");

                // Reference via standard WAL path (direct sink disabled).
                execute("CREATE TABLE m3_ref (id LONG, ts TIMESTAMP, sym SYMBOL, vc VARCHAR, str_col STRING, dval DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                executeWithDirectSinkDisabled("INSERT INTO m3_ref SELECT * FROM m3_unsorted_src");
                drainWalQueue();

                // 1. Unsorted CTAS exceeding 128 KiB spill budget stays on direct Parquet (seqTxn == 0)!
                final long spillsBeforeCtas = ParquetPartitionSink.getSpilledSinkCountForTesting();
                executeWithEngine(
                        QueryEngine.BATCH,
                        "CREATE TABLE m3_ctas AS (SELECT * FROM m3_unsorted_src) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET"
                );
                Assert.assertTrue(
                        "expected unsorted CTAS to exercise Mode-3 spill",
                        ParquetPartitionSink.getSpilledSinkCountForTesting() > spillsBeforeCtas
                );
                assertWalTableHealthy("m3_ctas", 0, 0);
                assertNoStagingDirsUnderDbRoot();

                // 2. Unsorted INSERT INTO ... SELECT exceeding 128 KiB stays on direct Parquet (seqTxn == 0)!
                final long spillsBeforeIns = ParquetPartitionSink.getSpilledSinkCountForTesting();
                execute("CREATE TABLE m3_ins (id LONG, ts TIMESTAMP, sym SYMBOL, vc VARCHAR, str_col STRING, dval DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                executeWithEngine(QueryEngine.BATCH, "INSERT INTO m3_ins SELECT * FROM m3_unsorted_src");
                Assert.assertTrue(
                        "expected unsorted INSERT SELECT to exercise Mode-3 spill",
                        ParquetPartitionSink.getSpilledSinkCountForTesting() > spillsBeforeIns
                );
                assertWalTableHealthy("m3_ins", 0, 0);
                assertNoStagingDirsUnderDbRoot();

                // 3. Mid-stream APPEND_OVERLAP AFTER Mode-3 spill drains every spilled + remaining row to WAL cleanly!
                execute("CREATE TABLE m3_ov_src AS ("
                        + "SELECT * FROM m3_unsorted_src "
                        + "UNION ALL "
                        + "SELECT 90_000L + x AS id, timestamp_sequence('2024-06-20T00:00:00.000000Z', 1_000L) AS ts, "
                        + "'late_sym'::SYMBOL AS sym, 'late_vc'::VARCHAR AS vc, 'late_str'::STRING AS str_col, 42.0 AS dval "
                        + "FROM long_sequence(200))");
                execute("CREATE TABLE m3_fb_ov (id LONG, ts TIMESTAMP, sym SYMBOL, vc VARCHAR, str_col STRING, dval DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                execute("INSERT INTO m3_fb_ov VALUES (999_999L, '2024-06-20T00:00:00.000000Z', 'pre_sym', 'pre_vc', 'pre_str', 1.0)");
                drainWalQueue();
                final long spillsBeforeOv = ParquetPartitionSink.getSpilledSinkCountForTesting();
                executeWithEngine(QueryEngine.BATCH, "INSERT INTO m3_fb_ov SELECT * FROM m3_ov_src");
                drainWalQueue();
                Assert.assertTrue(
                        "expected overlap fallback test to spill before hitting late overlap partition",
                        ParquetPartitionSink.getSpilledSinkCountForTesting() > spillsBeforeOv
                );
                assertNoStagingDirsUnderDbRoot();
                assertQuery("SELECT count(), sum(id), count_distinct(sym) FROM m3_fb_ov")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\tsum\tcount_distinct\n12201\t91026099\t85\n");

                // 4. Post-encode publish decline AFTER Mode-3 spill drains staged Parquet cleanly to WAL!
                execute("CREATE TABLE m3_fb_pub (id LONG, ts TIMESTAMP, sym SYMBOL, vc VARCHAR, str_col STRING, dval DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                final AtomicBoolean injectedConcurrent = new AtomicBoolean(false);
                ParquetPartitionSink.setAfterStageBeforePublishHookForTesting(() -> {
                    if (injectedConcurrent.compareAndSet(false, true)) {
                        final TableToken tok = engine.verifyTableName("m3_fb_pub");
                        try (TableWriterAPI ww = engine.getWalWriter(tok)) {
                            final TableWriter.Row row = ww.newRow(1_718_841_600_000_000L); // 2024-06-20
                            row.putLong(0, 888_888L);
                            row.putSym(2, "concurrent_sym");
                            row.putVarchar(3, new Utf8String("concurrent_vc"));
                            row.putStr(4, "concurrent_str");
                            row.putDouble(5, 99.5);
                            row.append();
                            ww.commit();
                        }
                    }
                });
                try {
                    executeWithEngine(QueryEngine.BATCH, "INSERT INTO m3_fb_pub SELECT * FROM m3_unsorted_src");
                } finally {
                    ParquetPartitionSink.setAfterStageBeforePublishHookForTesting(null);
                }
                drainWalQueue();
                Assert.assertTrue("hook must have fired after Mode-3 staging", injectedConcurrent.get());
                assertNoStagingDirsUnderDbRoot();
                assertQuery("SELECT count(), min(id), max(id) FROM m3_fb_pub")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\tmin\tmax\n12001\t1\t888888\n");

                // Exact parity check across m3_ref, m3_ctas, and m3_ins plus independent per-day verification.
                final String checkAgg = "SELECT timestamp_floor('d', ts) AS d, count(), sum(id), round(sum(dval), 2), count_distinct(sym), count_distinct(vc), count_distinct(str_col) FROM %s GROUP BY d ORDER BY d";
                final String expectedAgg = dumpBatchQuery(String.format(checkAgg, "m3_ref"));
                Assert.assertEquals(expectedAgg, dumpBatchQuery(String.format(checkAgg, "m3_ctas")));
                Assert.assertEquals(expectedAgg, dumpBatchQuery(String.format(checkAgg, "m3_ins")));
                TestUtils.assertEquals(
                        """
                                d\tc\ts
                                2024-06-07T00:00:00.000000Z\t3000\t18003000
                                2024-06-08T00:00:00.000000Z\t3000\t18000000
                                2024-06-09T00:00:00.000000Z\t3000\t17997000
                                2024-06-10T00:00:00.000000Z\t3000\t18006000
                                """,
                        dumpBatchQuery("SELECT timestamp_floor('d', ts) AS d, count() c, sum(id) s FROM m3_ctas GROUP BY d ORDER BY d")
                );
            } finally {
                ParquetPartitionSink.setAfterStageBeforePublishHookForTesting(null);
                ParquetPartitionSink.setSpillThresholdBytesForTesting(-1L);
                ParquetPartitionSink.setMinInsertRowsForTesting(ParquetPartitionSink.DEFAULT_MIN_INSERT_ROWS);
            }
        });
    }

    /**
     * Mode-3 spill under persistent upstream MemoryTracker occupancy (>= 50% of limit) must
     * consolidate spill runs using remaining headroom rather than micro-spilling every batch.
     */
    @Test
    public void testMode3SpillUnderPersistentUpstreamMemoryPressure() throws Exception {
        assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            try {
                // 20,000 unsorted rows across 3 days with ~240B VARCHAR payloads (~5.5 MiB raw).
                execute("""
                        CREATE TABLE m3_press_src AS (
                            SELECT
                                x AS id,
                                dateadd('d', -(x % 3)::INT, '2024-07-10T00:00:00.000000Z'::TIMESTAMP)
                                    + ((20_000 - x) / 2) * 1_000L AS ts,
                                'payload_' || lpad(x::VARCHAR, 240, 'p') AS vc
                            FROM long_sequence(20_000)
                        )""");
                execute("CREATE TABLE m3_press_ref (id LONG, ts TIMESTAMP, vc VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                executeWithDirectSinkDisabled("INSERT INTO m3_press_ref SELECT * FROM m3_press_src");
                drainWalQueue();

                // Simulate upstream GROUP BY / JOIN holding 10 MiB out of a 16 MiB query memory limit
                // (leaving 6 MiB <= limit/2 persistently available across every appended batch).
                final long limitBytes = 16L * 1024L * 1024L;
                final long upstreamHeldBytes = 10L * 1024L * 1024L;
                final long sinksBefore = ParquetPartitionSink.getSpilledSinkCountForTesting();
                final long runsBefore = ParquetPartitionSink.getSpilledRunCountForTesting();
                try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(limitBytes);
                     SqlExecutionContextImpl pressCtx = new SqlExecutionContextImpl(engine, 1) {
                         @Override
                         public MemoryTracker getMemoryTracker() {
                             return tracker;
                         }
                     }) {
                    pressCtx.with(AllowAllSecurityContext.INSTANCE);
                    pressCtx.setQueryEngine(QueryEngine.BATCH);
                    Unsafe.reserveMem(upstreamHeldBytes, MemoryTag.NATIVE_DEFAULT, tracker);
                    try {
                        engine.execute(
                                "CREATE TABLE m3_press_dst AS (SELECT * FROM m3_press_src) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET",
                                pressCtx
                        );
                    } finally {
                        Unsafe.releaseMem(upstreamHeldBytes, tracker);
                    }
                }

                final long spilledSinks = ParquetPartitionSink.getSpilledSinkCountForTesting() - sinksBefore;
                final long spilledRuns = ParquetPartitionSink.getSpilledRunCountForTesting() - runsBefore;
                Assert.assertEquals("expected Mode-3 spill under upstream memory pressure", 1L, spilledSinks);
                Assert.assertTrue(
                        "expected consolidated spill runs (1..6), got " + spilledRuns,
                        spilledRuns >= 1L && spilledRuns <= 6L
                );
                assertWalTableHealthy("m3_press_dst", 0, 0);
                assertNoStagingDirsUnderDbRoot();

                final String checkSql = "SELECT timestamp_floor('d', ts) AS d, count(), sum(id), min(vc), max(vc) FROM %s GROUP BY d ORDER BY d";
                Assert.assertEquals(
                        dumpBatchQuery(String.format(checkSql, "m3_press_ref")),
                        dumpBatchQuery(String.format(checkSql, "m3_press_dst"))
                );
                TestUtils.assertEquals(
                        """
                                d\tc\ts
                                2024-07-08T00:00:00.000000Z\t6667\t66676667
                                2024-07-09T00:00:00.000000Z\t6667\t66670000
                                2024-07-10T00:00:00.000000Z\t6666\t66663333
                                """,
                        dumpBatchQuery("SELECT timestamp_floor('d', ts) AS d, count() c, sum(id) s FROM m3_press_dst GROUP BY d ORDER BY d")
                );
            } finally {
                ParquetPartitionSink.setSpillThresholdBytesForTesting(-1L);
                ParquetPartitionSink.setMinInsertRowsForTesting(ParquetPartitionSink.DEFAULT_MIN_INSERT_ROWS);
            }
        });
    }

    @Test
    public void testDirectSinkAutoCompressionDefaultAndOverrides() throws Exception {
        assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            try {
                // Default codec is now AUTO; also enable min_compression_ratio=1.2 to exercise Page-0 short-circuit.
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_MIN_COMPRESSION_RATIO, "1.2");
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_BYTE_STREAM_SPLIT_ENABLED, "true");
                Assert.assertEquals(
                        ParquetCompression.COMPRESSION_AUTO,
                        configuration.getPartitionEncoderParquetCompressionCodec()
                );

                execute("""
                        CREATE TABLE ds_auto_src AS (
                            SELECT
                                (1_000_000L + x * 11L) AS id,
                                ('https://direct-auto.example.com/events/2026/' || (x % 29) || '/payload_' || x || '?source=olap_bench_long_url')::VARCHAR AS url,
                                ('s' || (x % 16))::VARCHAR AS small_vc,
                                cast(100.0 + x * 0.0025 as DOUBLE) AS smooth_dbl,
                                cast(50.0 + x * 0.01 as FLOAT) AS smooth_flt,
                                rnd_long(-9_000_000_000_000_000L, 9_000_000_000_000_000L, 0) AS rand_long,
                                cast(100.0 + x * 0.0025 as DOUBLE) AS ovr_uncomp_dbl,
                                timestamp_sequence('2024-08-01T00:00:00.000000Z', 1_000_000L) AS ts
                            FROM long_sequence(5_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

                final String dstDdl = """
                        CREATE TABLE %s (
                            id LONG,
                            url VARCHAR,
                            small_vc VARCHAR,
                            smooth_dbl DOUBLE,
                            smooth_flt FLOAT,
                            rand_long LONG,
                            ovr_uncomp_dbl DOUBLE PARQUET(default, UNCOMPRESSED),
                            ts TIMESTAMP
                        ) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET""";

                execute(String.format(dstDdl, "ds_auto_ref"));
                execute(String.format(dstDdl, "ds_auto_direct"));
                execute(String.format(dstDdl, "ds_lz4_direct"));

                executeWithDirectSinkDisabled("INSERT INTO ds_auto_ref SELECT * FROM ds_auto_src");
                drainWalQueue();
                executeWithEngine(QueryEngine.BATCH, "INSERT INTO ds_auto_direct SELECT * FROM ds_auto_src");

                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "lz4_raw");
                executeWithEngine(QueryEngine.BATCH, "INSERT INTO ds_lz4_direct SELECT * FROM ds_auto_src");

                assertZeroWalTransactions("ds_auto_direct");
                assertAllPartitionsParquet("ds_auto_direct", 1);
                assertTableParity("ds_auto_ref", "ds_auto_direct");
                assertTableParity("ds_auto_ref", "ds_lz4_direct");
                TestUtils.assertEquals(
                        "c\tmin_id\tmax_id\td_small\n5000\t1000011\t1055000\t16\n",
                        dumpBatchQuery("SELECT count() c, min(id) min_id, max(id) max_id, count_distinct(small_vc) d_small FROM ds_auto_direct")
                );

                final java.nio.file.Path autoPq = findFirstParquetFile("ds_auto_direct");
                final java.nio.file.Path lz4Pq = findFirstParquetFile("ds_lz4_direct");
                final long autoBytes = java.nio.file.Files.size(autoPq);
                final long lz4Bytes = java.nio.file.Files.size(lz4Pq);
                Assert.assertTrue(
                        "Direct sink AUTO (" + autoBytes + "B) must beat explicit LZ4_RAW (" + lz4Bytes + "B) on wide VARCHAR",
                        autoBytes < lz4Bytes
                );

                final FilesFacade ff = engine.getConfiguration().getFilesFacade();
                ParquetTestUtils.assertColumnsUseEncoding(autoPq.toString(), ff, ParquetEncoding.ENCODING_DELTA_BINARY_PACKED, 0, 7);
                ParquetTestUtils.assertColumnsUseEncoding(autoPq.toString(), ff, ParquetEncoding.ENCODING_BYTE_STREAM_SPLIT, 3, 4);
                ParquetTestUtils.assertColumnsUseEncoding(autoPq.toString(), ff, ParquetEncoding.ENCODING_PLAIN, 5, 6);
            } finally {
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_BYTE_STREAM_SPLIT_ENABLED, "false");
                ParquetPartitionSink.setMinInsertRowsForTesting(ParquetPartitionSink.DEFAULT_MIN_INSERT_ROWS);
            }
        });
    }

    /**
     * P1-85: Direct Parquet sink skips adaptive BYTE_STREAM_SPLIT by default for rollback
     * compatibility while honoring explicit {@code PARQUET(BYTE_STREAM_SPLIT)} column hints,
     * and enables adaptive BSS when {@code cairo.partition.encoder.parquet.byte.stream.split.enabled=true}.
     */
    @Test
    public void testDirectSinkByteStreamSplitDisabledByDefaultAndExplicitOverride() throws Exception {
        assertMemoryLeak(() -> {
            Assert.assertFalse(
                    "BYTE_STREAM_SPLIT must default to disabled",
                    configuration.isPartitionEncoderParquetByteStreamSplitEnabled()
            );
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            try {
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "lz4_raw");
                execute("""
                        CREATE TABLE ds_bss_src AS (
                            SELECT
                                x AS id,
                                cast(100.0 + x * 0.0025 as DOUBLE) AS smooth_dbl,
                                cast(50.0 + x * 0.01 as FLOAT) AS smooth_flt,
                                rnd_double(0) * 1e6 AS explicit_bss_dbl,
                                cast(rnd_float(0) * 1e4 as FLOAT) AS explicit_bss_flt,
                                timestamp_sequence('2024-08-01T00:00:00.000000Z', 1_000_000L) AS ts
                            FROM long_sequence(2_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

                final String dstDdl = """
                        CREATE TABLE %s (
                            id LONG,
                            smooth_dbl DOUBLE,
                            smooth_flt FLOAT,
                            explicit_bss_dbl DOUBLE PARQUET(BYTE_STREAM_SPLIT),
                            explicit_bss_flt FLOAT PARQUET(BYTE_STREAM_SPLIT),
                            ts TIMESTAMP
                        ) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET""";
                execute(String.format(dstDdl, "ds_bss_default"));
                execute(String.format(dstDdl, "ds_bss_enabled"));
                TestUtils.assertEquals(
                        dumpBatchQuery("SELECT \"column\", type FROM table_columns('ds_bss_default')"),
                        dumpBatchQuery("SELECT \"column\", type FROM table_columns('ds_bss_src')")
                );

                // Default (false): smooth_dbl(1), smooth_flt(2) use PLAIN; explicit(3, 4) use BYTE_STREAM_SPLIT.
                executeWithEngine(QueryEngine.BATCH, "INSERT INTO ds_bss_default SELECT * FROM ds_bss_src");
                assertZeroWalTransactions("ds_bss_default");
                assertAllPartitionsParquet("ds_bss_default", 1);

                final FilesFacade ff = engine.getConfiguration().getFilesFacade();
                final java.nio.file.Path defaultPq = findFirstParquetFile("ds_bss_default");
                ParquetTestUtils.assertColumnsUseEncoding(defaultPq.toString(), ff, ParquetEncoding.ENCODING_PLAIN, 1, 2);
                ParquetTestUtils.assertColumnsUseEncoding(defaultPq.toString(), ff, ParquetEncoding.ENCODING_BYTE_STREAM_SPLIT, 3, 4);

                // Enabled (true): all four FLOAT/DOUBLE columns use BYTE_STREAM_SPLIT.
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_BYTE_STREAM_SPLIT_ENABLED, "true");
                executeWithEngine(QueryEngine.BATCH, "INSERT INTO ds_bss_enabled SELECT * FROM ds_bss_src");
                assertZeroWalTransactions("ds_bss_enabled");
                assertAllPartitionsParquet("ds_bss_enabled", 1);

                final java.nio.file.Path enabledPq = findFirstParquetFile("ds_bss_enabled");
                ParquetTestUtils.assertColumnsUseEncoding(enabledPq.toString(), ff, ParquetEncoding.ENCODING_BYTE_STREAM_SPLIT, 1, 2, 3, 4);

                assertTableParity("ds_bss_default", "ds_bss_enabled");
                assertNoStagingDirsUnderDbRoot();
            } finally {
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_BYTE_STREAM_SPLIT_ENABLED, "false");
                ParquetPartitionSink.setMinInsertRowsForTesting(ParquetPartitionSink.DEFAULT_MIN_INSERT_ROWS);
            }
        });
    }

    /**
     * P1-68: Direct Parquet sink must not bypass WAL when a materialized view depends on the
     * target table by stable {@code baseTableId}, even while the base table is temporarily renamed
     * ({@code RENAME TABLE t TO t2; INSERT INTO t2 SELECT ...; RENAME TABLE t2 TO t; REFRESH MATERIALIZED VIEW v RESUME}).
     */
    @Test
    public void testDirectSinkMatViewRefreshAcrossBaseTableRename() throws Exception {
        assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            try {
                // Materialize source tables with exact matching schema so INSERT INTO ... SELECT *
                // qualifies for direct Parquet commit whenever the target has no dependent views.
                execute("""
                        CREATE TABLE mv_ren_src1 AS (
                            SELECT
                                x AS id,
                                ('S_' || (x % 8))::SYMBOL AS sym,
                                (x * 1.5)::DOUBLE AS v,
                                timestamp_sequence('2024-08-01T00:00:00.000000Z', 1_000_000L) AS ts
                            FROM long_sequence(1_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
                execute("""
                        CREATE TABLE mv_ren_src2 AS (
                            SELECT
                                1_000 + x AS id,
                                ('S_' || (x % 8))::SYMBOL AS sym,
                                (x * 2.0)::DOUBLE AS v,
                                timestamp_sequence('2024-08-02T00:00:00.000000Z', 1_000_000L) AS ts
                            FROM long_sequence(2_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

                execute("""
                        CREATE TABLE mv_ren_t (
                            id LONG,
                            sym SYMBOL,
                            v DOUBLE,
                            ts TIMESTAMP
                        ) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET""");
                executeWithDirectSinkDisabled("INSERT INTO mv_ren_t SELECT * FROM mv_ren_src1");
                drainWalQueue();

                execute("""
                        CREATE MATERIALIZED VIEW mv_ren_imm AS (
                            SELECT ts, count() AS cnt, sum(v) AS sv
                            FROM mv_ren_t
                            SAMPLE BY 1d
                        ) PARTITION BY DAY""");
                execute("""
                        CREATE MATERIALIZED VIEW mv_ren_man WITH BASE mv_ren_t REFRESH MANUAL AS (
                            SELECT ts, count() AS cnt, sum(v) AS sv
                            FROM mv_ren_t
                            SAMPLE BY 1d
                        ) PARTITION BY DAY""");
                drainMatViewQueue(engine);
                drainWalQueue();
                drainMatViewQueue(engine);
                drainWalQueue();

                assertQuery("SELECT view_status, invalidation_reason FROM materialized_views() WHERE view_name = 'mv_ren_imm'")
                        .noLeakCheck().noRandomAccess().returns("view_status\tinvalidation_reason\nvalid\t\n");
                assertQuery("SELECT sum(cnt) FROM mv_ren_imm")
                        .noLeakCheck().noRandomAccess().expectSize().returns("sum\n1000\n");
                assertQuery("SELECT sum(cnt) FROM mv_ren_man")
                        .noLeakCheck().noRandomAccess().expectSize().returns("sum\n1000\n");

                // Rename away -> drain MV invalidation -> INSERT on a brand new day (would otherwise
                // qualify for direct Parquet commit if checked by current table name only!) ->
                // rename back -> REFRESH MATERIALIZED VIEW ... RESUME.
                execute("RENAME TABLE mv_ren_t TO mv_ren_t2");
                drainWalQueue();
                drainMatViewQueue(engine);
                drainWalQueue();

                executeWithEngine(QueryEngine.BATCH, "INSERT INTO mv_ren_t2 SELECT * FROM mv_ren_src2");
                drainWalQueue();

                execute("RENAME TABLE mv_ren_t2 TO mv_ren_t");
                drainWalQueue();

                execute("REFRESH MATERIALIZED VIEW mv_ren_imm RESUME");
                execute("REFRESH MATERIALIZED VIEW mv_ren_man RESUME");
                drainMatViewQueue(engine);
                drainWalQueue();
                execute("REFRESH MATERIALIZED VIEW mv_ren_man INCREMENTAL");
                drainMatViewQueue(engine);
                drainWalQueue();
                drainMatViewQueue(engine);
                drainWalQueue();

                assertQuery("SELECT view_status, invalidation_reason FROM materialized_views() WHERE view_name = 'mv_ren_imm'")
                        .noLeakCheck().noRandomAccess().returns("view_status\tinvalidation_reason\nvalid\t\n");
                assertQuery("SELECT view_status, invalidation_reason FROM materialized_views() WHERE view_name = 'mv_ren_man'")
                        .noLeakCheck().noRandomAccess().returns("view_status\tinvalidation_reason\nvalid\t\n");

                final String expectedByDay = """
                        ts\tcnt\tsv
                        2024-08-01T00:00:00.000000Z\t1000\t750750.0
                        2024-08-02T00:00:00.000000Z\t2000\t4002000.0
                        """;
                TestUtils.assertEquals(expectedByDay, dumpBatchQuery("SELECT ts, cnt, sv FROM mv_ren_imm ORDER BY ts"));
                TestUtils.assertEquals(expectedByDay, dumpBatchQuery("SELECT ts, cnt, sv FROM mv_ren_man ORDER BY ts"));
                assertQuery("SELECT count(), sum(cnt), sum(sv) FROM mv_ren_imm")
                        .noLeakCheck().noRandomAccess().expectSize().returns("count\tsum\tsum1\n2\t3000\t4752750.0\n");
                assertQuery("SELECT count(), sum(cnt), sum(sv) FROM mv_ren_man")
                        .noLeakCheck().noRandomAccess().expectSize().returns("count\tsum\tsum1\n2\t3000\t4752750.0\n");

                // An unrelated table with no dependent views running the exact same INSERT must still
                // use direct Parquet commit (0 WAL txns).
                execute("""
                        CREATE TABLE mv_ren_unrelated (
                            id LONG,
                            sym SYMBOL,
                            v DOUBLE,
                            ts TIMESTAMP
                        ) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET""");
                executeWithEngine(QueryEngine.BATCH, "INSERT INTO mv_ren_unrelated SELECT * FROM mv_ren_src2");
                assertZeroWalTransactions("mv_ren_unrelated");
                assertAllPartitionsParquet("mv_ren_unrelated", 1);
                assertNoStagingDirsUnderDbRoot();
            } finally {
                ParquetPartitionSink.setMinInsertRowsForTesting(ParquetPartitionSink.DEFAULT_MIN_INSERT_ROWS);
            }
        });
    }

    /**
     * P1-69: Direct Parquet sink must skip unreferenced SYMBOL columns and resolve only distinct
     * symbols encountered in the load via read-only {@code SymbolMapReaderImpl.keyOf()}, avoiding
     * full existing symbol table materialization on high-cardinality tables.
     */
    @Test
    public void testDirectSinkLoadOnlySymbolLookupLargeExistingTable() throws Exception {
        assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            try {
                // Materialize source tables so SYMBOL columns carry static symbol tables required by direct sink.
                execute("""
                        CREATE TABLE sym_seed_src AS (
                            SELECT
                                x AS id,
                                ('used_sym_' || x)::SYMBOL AS sym_used,
                                ('omit_sym_' || x)::SYMBOL AS sym_omitted,
                                timestamp_sequence('2024-05-01T00:00:00.000000Z', 100L) AS ts
                            FROM long_sequence(100_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
                execute("""
                        CREATE TABLE sym_b1_src AS (
                            SELECT
                                100_000 + x AS id,
                                ('used_sym_' || (1 + (x % 500)))::SYMBOL AS sym_used,
                                timestamp_sequence('2024-05-02T00:00:00.000000Z', 1_000L) AS ts
                            FROM long_sequence(2_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
                execute("""
                        CREATE TABLE sym_b2_src AS (
                            SELECT
                                200_000 + x AS id,
                                CASE
                                    WHEN x % 10 = 0 THEN NULL
                                    WHEN x % 3 = 0 THEN 'brand_new_sym_' || (x % 40)
                                    ELSE 'used_sym_' || (1 + (x % 500))
                                END::SYMBOL AS sym_used,
                                timestamp_sequence('2024-05-03T00:00:00.000000Z', 1_000L) AS ts
                            FROM long_sequence(2_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
                execute("""
                        CREATE TABLE sym_b3_src AS (
                            SELECT
                                300_000 + x AS id,
                                CASE
                                    WHEN x % 11 = 0 THEN NULL
                                    WHEN x % 4 = 0 THEN 'spilled_new_sym_' || (x % 30)
                                    ELSE 'used_sym_' || (1 + (x % 300))
                                END::SYMBOL AS sym_used,
                                dateadd('d', (x % 2)::INT, '2024-05-04T00:00:00.000000Z'::TIMESTAMP) + ((2_000 - x) * 1_000L) AS ts
                            FROM long_sequence(2_000)
                        )""");

                final String ddl = """
                        CREATE TABLE %s (
                            id LONG,
                            sym_used SYMBOL CAPACITY 131072,
                            sym_omitted SYMBOL CAPACITY 131072,
                            ts TIMESTAMP
                        ) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET""";
                execute(String.format(ddl, "sym_large_dst"));
                execute(String.format(ddl, "sym_large_ref"));

                // Seed 100,000 distinct symbols in both sym_used and sym_omitted on 2024-05-01.
                executeWithDirectSinkDisabled("INSERT INTO sym_large_ref SELECT * FROM sym_seed_src");
                drainWalQueue();
                executeWithEngine(QueryEngine.BATCH, "INSERT INTO sym_large_dst SELECT * FROM sym_seed_src");
                assertZeroWalTransactions("sym_large_dst");

                // 1. Existing-symbols-only direct INSERT omitting sym_omitted (zero-copy mmap symbol table path).
                executeWithDirectSinkDisabled("INSERT INTO sym_large_ref (id, sym_used, ts) SELECT * FROM sym_b1_src");
                drainWalQueue();

                final ThreadMXBean rawTmx = ManagementFactory.getThreadMXBean();
                final com.sun.management.ThreadMXBean allocTmx =
                        (rawTmx instanceof com.sun.management.ThreadMXBean t && t.isThreadAllocatedMemorySupported()) ? t : null;
                final long allocBefore = allocTmx != null ? allocTmx.getCurrentThreadAllocatedBytes() : -1L;
                executeWithEngine(QueryEngine.BATCH, "INSERT INTO sym_large_dst (id, sym_used, ts) SELECT * FROM sym_b1_src");
                final long allocDelta = allocTmx != null ? allocTmx.getCurrentThreadAllocatedBytes() - allocBefore : -1L;
                if (allocDelta >= 0L) {
                    // Materializing 200,000 existing symbols into Java Strings + CharSequenceIntHashMap
                    // allocates >25 MiB; load-only mmap lookup stays well below 12 MiB.
                    Assert.assertTrue(
                            "expected bounded load-only Java heap allocation (< 12 MiB), got " + allocDelta + " bytes",
                            allocDelta < 12L * 1024L * 1024L
                    );
                }

                // 2. Mix of existing + brand-new symbols + NULLs (load-only owned projected symbol table path).
                executeWithDirectSinkDisabled("INSERT INTO sym_large_ref (id, sym_used, ts) SELECT * FROM sym_b2_src");
                drainWalQueue();
                executeWithEngine(QueryEngine.BATCH, "INSERT INTO sym_large_dst (id, sym_used, ts) SELECT * FROM sym_b2_src");

                // 3. Unsorted spilled Mode-3 direct INSERT omitting sym_omitted with existing + new symbols + NULLs.
                executeWithDirectSinkDisabled("INSERT INTO sym_large_ref (id, sym_used, ts) SELECT * FROM sym_b3_src");
                drainWalQueue();
                ParquetPartitionSink.setSpillThresholdBytesForTesting(64L * 1024L);
                try {
                    executeWithEngine(QueryEngine.BATCH, "INSERT INTO sym_large_dst (id, sym_used, ts) SELECT * FROM sym_b3_src");
                } finally {
                    ParquetPartitionSink.setSpillThresholdBytesForTesting(-1L);
                }

                // All 4 loads committed directly with zero WAL transactions and zero leaked pooled TableReaders!
                assertZeroWalTransactions("sym_large_dst");
                assertAllPartitionsParquet("sym_large_dst", 5);
                assertNoStagingDirsUnderDbRoot();
                Assert.assertEquals("pooled TableReader must be released after direct commit", 0, engine.getBusyReaderCount());

                // 4. Fallback drainToWriter path after staging with pooled symbol TableReader must also release the reader.
                final AtomicBoolean injectedConcurrent = new AtomicBoolean(false);
                ParquetPartitionSink.setAfterStageBeforePublishHookForTesting(() -> {
                    if (injectedConcurrent.compareAndSet(false, true)) {
                        final TableToken tok = engine.verifyTableName("sym_large_dst");
                        try (TableWriterAPI ww = engine.getWalWriter(tok)) {
                            final TableWriter.Row row = ww.newRow(1_715_299_200_000_000L); // 2024-05-10
                            row.putLong(0, 999_999L);
                            row.putSym(1, "used_sym_1");
                            row.append();
                            ww.commit();
                        }
                    }
                });
                try {
                    executeWithEngine(
                            QueryEngine.BATCH,
                            "INSERT INTO sym_large_dst (id, sym_used, ts) SELECT id + 400_000, sym_used, dateadd('d', 7, ts) FROM sym_b1_src"
                    );
                } finally {
                    ParquetPartitionSink.setAfterStageBeforePublishHookForTesting(null);
                }
                drainWalQueue();
                Assert.assertTrue("fallback hook must have fired", injectedConcurrent.get());
                Assert.assertEquals("pooled TableReader must be released after fallback drain", 0, engine.getBusyReaderCount());
                assertNoStagingDirsUnderDbRoot();

                // Verify exact aggregate parity across days 1..5 and omitted column stays NULL on days 2..5.
                final String aggSql = """
                        SELECT
                            timestamp_floor('d', ts) AS d,
                            count() AS c,
                            count(sym_used) AS c_used,
                            count_distinct(sym_used) AS cd_used,
                            count(sym_omitted) AS c_omit,
                            count_distinct(sym_omitted) AS cd_omit
                        FROM %s
                        WHERE ts < '2024-05-06'
                        GROUP BY d
                        ORDER BY d""";
                Assert.assertEquals(
                        dumpBatchQuery(String.format(aggSql, "sym_large_ref")),
                        dumpBatchQuery(String.format(aggSql, "sym_large_dst"))
                );
                // Row-level parity on the 3 incremental days (6,000 rows).
                final String detailSql = "SELECT id, sym_used, sym_omitted, ts FROM %s WHERE ts >= '2024-05-02' AND ts < '2024-05-06' ORDER BY ts, id";
                Assert.assertEquals(
                        dumpBatchQuery(String.format(detailSql, "sym_large_ref")),
                        dumpBatchQuery(String.format(detailSql, "sym_large_dst"))
                );
                assertQuery("SELECT count() FROM sym_large_dst WHERE ts >= '2024-05-09'")
                        .noLeakCheck().noRandomAccess().expectSize().returns("count\n2001\n");
            } finally {
                ParquetPartitionSink.setSpillThresholdBytesForTesting(-1L);
                ParquetPartitionSink.setMinInsertRowsForTesting(ParquetPartitionSink.DEFAULT_MIN_INSERT_ROWS);
            }
        });
    }

    /**
     * P1-70: Tight {@code cairo.query.memory.limit.bytes} (16-32 MiB) on random-order multi-day
     * direct Parquet loads (both narrow/long-VARCHAR and wide multi-column tables) must spill cleanly
     * without exceeding the query memory tracker limit and commit directly with exact WAL parity.
     */
    @Test
    public void testDirectSinkTightQueryMemoryLimitRandomOrderWideAndLongText() throws Exception {
        assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(1);
            try {
                // Case A: Random-order 30,000 rows across 4 days (~10 MiB raw VARCHAR) under 16 MiB real query limit.
                execute("""
                        CREATE TABLE tight_narrow_src AS (
                            SELECT
                                x AS id,
                                dateadd('d', (rnd_int(0, 3, 0))::INT, '2024-08-01T00:00:00.000000Z'::TIMESTAMP)
                                    + rnd_long(0, 86_000_000_000L, 0) AS ts,
                                ('S_' || (x % 32))::SYMBOL AS sym,
                                ('payload_' || lpad(x::VARCHAR, 280, 'v'))::VARCHAR AS vc
                            FROM long_sequence(30_000)
                        )""");
                execute("CREATE TABLE tight_narrow_ref (id LONG, ts TIMESTAMP, sym SYMBOL, vc VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                execute("CREATE TABLE tight_narrow_dst (id LONG, ts TIMESTAMP, sym SYMBOL, vc VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                executeWithDirectSinkDisabled("INSERT INTO tight_narrow_ref SELECT * FROM tight_narrow_src");
                drainWalQueue();

                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16L * 1024L * 1024L);
                try {
                    executeWithEngine(QueryEngine.BATCH, "INSERT INTO tight_narrow_dst SELECT * FROM tight_narrow_src");
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                }

                assertZeroWalTransactions("tight_narrow_dst");
                assertAllPartitionsParquet("tight_narrow_dst", 4);
                final String narrowCheck = "SELECT timestamp_floor('d', ts) AS d, count(), sum(id), count_distinct(sym), min(vc), max(vc) FROM %s GROUP BY d ORDER BY d";
                Assert.assertEquals(
                        dumpBatchQuery(String.format(narrowCheck, "tight_narrow_ref")),
                        dumpBatchQuery(String.format(narrowCheck, "tight_narrow_dst"))
                );

                // Case B: Random-order wide 32-column table with 600B VARCHARs under 32 MiB real query limit.
                final StringBuilder srcCols = new StringBuilder();
                final StringBuilder dstCols = new StringBuilder();
                srcCols.append("x AS id, ");
                srcCols.append("dateadd('d', (rnd_int(0, 2, 0))::INT, '2024-09-01T00:00:00.000000Z'::TIMESTAMP) + rnd_long(0, 86_000_000_000L, 0) AS ts, ");
                srcCols.append("('W_' || (x % 24))::SYMBOL AS sym, ");
                srcCols.append("('a_' || lpad(x::VARCHAR, 580, 'a'))::VARCHAR AS vc1, ");
                srcCols.append("('b_' || lpad(x::VARCHAR, 580, 'b'))::VARCHAR AS vc2");
                dstCols.append("id LONG, ts TIMESTAMP, sym SYMBOL, vc1 VARCHAR, vc2 VARCHAR");
                for (int i = 0; i < 27; i++) {
                    if (i % 3 == 0) {
                        srcCols.append(", (x + ").append(i).append(") AS l").append(i);
                        dstCols.append(", l").append(i).append(" LONG");
                    } else if (i % 3 == 1) {
                        srcCols.append(", (x * 0.125 + ").append(i).append(") AS d").append(i);
                        dstCols.append(", d").append(i).append(" DOUBLE");
                    } else {
                        srcCols.append(", ((x + ").append(i).append(") % 1000)::INT AS i").append(i);
                        dstCols.append(", i").append(i).append(" INT");
                    }
                }
                execute("CREATE TABLE tight_wide_src AS (SELECT " + srcCols + " FROM long_sequence(10_000))");
                execute("CREATE TABLE tight_wide_ref (" + dstCols + ") TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                execute("CREATE TABLE tight_wide_dst (" + dstCols + ") TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
                executeWithDirectSinkDisabled("INSERT INTO tight_wide_ref SELECT * FROM tight_wide_src");
                drainWalQueue();

                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 32L * 1024L * 1024L);
                try {
                    executeWithEngine(QueryEngine.BATCH, "INSERT INTO tight_wide_dst SELECT * FROM tight_wide_src");
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                }

                assertZeroWalTransactions("tight_wide_dst");
                assertAllPartitionsParquet("tight_wide_dst", 3);
                final String wideCheck = "SELECT timestamp_floor('d', ts) AS d, count(), sum(id), sum(l0), round(sum(d1), 2), sum(i2), min(vc1), max(vc2) FROM %s GROUP BY d ORDER BY d";
                Assert.assertEquals(
                        dumpBatchQuery(String.format(wideCheck, "tight_wide_ref")),
                        dumpBatchQuery(String.format(wideCheck, "tight_wide_dst"))
                );
                assertNoStagingDirsUnderDbRoot();
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                ParquetPartitionSink.setMinInsertRowsForTesting(ParquetPartitionSink.DEFAULT_MIN_INSERT_ROWS);
            }
        });
    }

    /**
     * P1-70 & P1-72: Verify dynamic hard memory cap scales above the legacy 128 MiB cap when RAM
     * allows, clamps under tight query memory limits, and disables RAM spill pool under tight limits.
     */
    @Test
    public void testDirectSinkDynamicHardMemCapAndRamSpillBudget() {
        final long mib = 1024L * 1024L;
        final long gib = 1024L * mib;
        try {
            // Sub-1MiB limit returns Long.MAX_VALUE so tiny-limit OOM enforcement tests hit MemoryTracker directly.
            Assert.assertEquals(Long.MAX_VALUE, ParquetPartitionSink.resolveHardMemCapBytesForTesting(512L * 1024L));
            // Tight 32 MiB limit clamps hard cap to 1/4 = 8 MiB.
            Assert.assertEquals(8L * mib, ParquetPartitionSink.resolveHardMemCapBytesForTesting(32L * mib));
            // 2 MiB limit clamps to 2 MiB / 4 = 512 KiB (MIN_STREAM_FLUSH_BYTES floor).
            Assert.assertEquals(512L * 1024L, ParquetPartitionSink.resolveHardMemCapBytesForTesting(2L * mib));
            // 1 MiB limit also clamps to floor of 512 KiB.
            Assert.assertEquals(512L * 1024L, ParquetPartitionSink.resolveHardMemCapBytesForTesting(mib));

            // Unlimited / large limit scales dynamically within [128 MiB, 2 GiB].
            final long unlimitedCap = ParquetPartitionSink.resolveHardMemCapBytesForTesting(0L);
            Assert.assertTrue(
                    "unlimited hard cap must be within [128 MiB, 2 GiB], got " + unlimitedCap,
                    unlimitedCap >= 128L * mib && unlimitedCap <= 2L * gib
            );
            final long largeLimitCap = ParquetPartitionSink.resolveHardMemCapBytesForTesting(16L * gib);
            Assert.assertEquals(unlimitedCap, largeLimitCap);

            // Explicit test override still wins over dynamic cap.
            ParquetPartitionSink.setSpillThresholdBytesForTesting(256L * 1024L);
            Assert.assertEquals(256L * 1024L, ParquetPartitionSink.resolveHardMemCapBytesForTesting(0L));
            Assert.assertEquals(256L * 1024L, ParquetPartitionSink.resolveHardMemCapBytesForTesting(32L * mib));
            ParquetPartitionSink.setSpillThresholdBytesForTesting(-1L);

            // P1-70 RAM spill pool budget: disabled (0) under tight (< 128 MiB) query memory limits,
            // bounded to <= (limit - 2 * rawSpillBudget) / 4 under moderate limits, and overflow-safe at Long.MAX_VALUE.
            Assert.assertEquals(0L, ParquetPartitionSink.resolveRamSpillBudgetBytesForTesting(4L * mib, 16L * mib));
            Assert.assertEquals(0L, ParquetPartitionSink.resolveRamSpillBudgetBytesForTesting(4L * mib, 64L * mib));
            final long modRamBudget = ParquetPartitionSink.resolveRamSpillBudgetBytesForTesting(16L * mib, 256L * mib);
            Assert.assertTrue(
                    "moderate-limit RAM spill budget must be in [0, 56 MiB], got " + modRamBudget,
                    modRamBudget >= 0L && modRamBudget <= 56L * mib
            );
            final long maxLimitRamBudget = ParquetPartitionSink.resolveRamSpillBudgetBytesForTesting(16L * mib, Long.MAX_VALUE);
            Assert.assertTrue(
                    "Long.MAX_VALUE query limit must not overflow RAM spill budget, got " + maxLimitRamBudget,
                    maxLimitRamBudget >= 0L
            );
            Assert.assertEquals(
                    "rawSpillBudgetBytes >= remaining/2 must not overflow and must return 0",
                    0L,
                    ParquetPartitionSink.resolveRamSpillBudgetBytesForTesting((Long.MAX_VALUE >>> 1) + 1L, Long.MAX_VALUE)
            );
            final long maxHardCap = ParquetPartitionSink.resolveHardMemCapBytesForTesting(Long.MAX_VALUE);
            Assert.assertTrue(
                    "Long.MAX_VALUE query limit must yield valid hard mem cap, got " + maxHardCap,
                    maxHardCap >= 128L * mib && maxHardCap <= 2L * gib
            );
        } finally {
            ParquetPartitionSink.setSpillThresholdBytesForTesting(-1L);
        }
    }

    @Test
    public void testDirectCommitDeclinedWhenLiveOrMatViewRefreshDisabled() throws Exception {
        assertMemoryLeak(() -> {
            ParquetPartitionSink.setMinInsertRowsForTesting(8L);
            // 1. Live view exists on a Parquet WAL table; while live view refresh is disabled
            //    (live.view.refresh.worker.count=0), bulk INSERT must go through WAL instead of
            //    direct Parquet commit so the view sees all rows upon re-enable.
            final CharSequence lvRoot = temp.newFolder("lv_refresh_disabled").getAbsolutePath();
            final CairoConfiguration enabledLvCfg = new DefaultTestCairoConfiguration(lvRoot) {
                @Override
                public MicrosecondClock getMicrosecondClock() {
                    return testMicrosClock;
                }
            };
            try (CairoEngine e1 = new CairoEngine(enabledLvCfg);
                 SqlExecutionContextImpl ctx1 = new SqlExecutionContextImpl(e1, 1)) {
                e1.load();
                e1.buildViewGraphs();
                ctx1.with(AllowAllSecurityContext.INSTANCE, null, null, -1, null);
                ctx1.setQueryEngine(QueryEngine.BATCH);
                e1.execute("CREATE TABLE t_lv_off (id INT, sym SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL", ctx1);
                e1.execute("INSERT INTO t_lv_off VALUES (1, 'a', 10, '2024-01-01T00:00:00Z')", ctx1);
                drainWalQueue(e1);
                e1.execute("""
                        CREATE LIVE VIEW lv_off FLUSH EVERY 100ms START FROM BEGINNING AS
                        SELECT ts, sym, v, sum(v) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS sv
                        FROM t_lv_off
                        """, ctx1);
                try (LiveViewRefreshJob lvJob = new LiveViewRefreshJob(0, e1, 1)) {
                    driveLiveViewToQuiescence(e1, lvJob, "lv_off");
                }
                assertQuery("SELECT count() cnt, sum(v) sv FROM lv_off")
                        .withEngine(e1)
                        .withContext(ctx1)
                        .noLeakCheck()
                        .noRandomAccess()
                        .sizeMayVary()
                        .returns("cnt\tsv\n1\t10\n");
            }

            // Restart with live view refresh disabled (live.view.refresh.worker.count=0):
            // LiveViewRegistry is NOT loaded, yet TableNameRegistry knows an active LIVE_VIEW exists.
            final CairoConfiguration disabledLvCfg = new DefaultTestCairoConfiguration(lvRoot) {
                @Override
                public int getLiveViewRefreshWorkerCount() {
                    return 0;
                }

                @Override
                public MicrosecondClock getMicrosecondClock() {
                    return testMicrosClock;
                }
            };
            try (CairoEngine e2 = new CairoEngine(disabledLvCfg);
                 SqlExecutionContextImpl ctx2 = new SqlExecutionContextImpl(e2, 1)) {
                e2.load();
                e2.buildViewGraphs();
                ctx2.with(AllowAllSecurityContext.INSTANCE, null, null, -1, null);
                ctx2.setQueryEngine(QueryEngine.BATCH);
                Assert.assertTrue("expected engine to detect unmonitored live view", e2.hasUnmonitoredViews());
                e2.execute("""
                        INSERT INTO t_lv_off
                        SELECT (x + 1)::INT, 'a'::SYMBOL, 10L, timestamp_sequence('2024-01-02T00:00:00Z', 60_000_000L)
                        FROM long_sequence(20)
                        """, ctx2);
                drainWalQueue(e2);
                final TableToken baseTok = e2.verifyTableName("t_lv_off");
                // Must have gone through WAL (seqTxn >= 2), not bypassed via direct Parquet commit.
                Assert.assertTrue("expected WAL seqTxn to advance when live view refresh is disabled",
                        e2.getTableSequencerAPI().getTxnTracker(baseTok).getSeqTxn() >= 2L);
            }

            // Restart with live view refresh re-enabled and verify the live view catches up to all 21 rows.
            try (CairoEngine e3 = new CairoEngine(enabledLvCfg);
                 SqlExecutionContextImpl ctx3 = new SqlExecutionContextImpl(e3, 1)) {
                e3.load();
                e3.buildViewGraphs();
                ctx3.with(AllowAllSecurityContext.INSTANCE, null, null, -1, null);
                ctx3.setQueryEngine(QueryEngine.BATCH);
                try (LiveViewRefreshJob lvJob = new LiveViewRefreshJob(0, e3, 1)) {
                    driveLiveViewToQuiescence(e3, lvJob, "lv_off");
                }
                assertQuery("SELECT count() cnt, sum(v) sv FROM lv_off")
                        .withEngine(e3)
                        .withContext(ctx3)
                        .noLeakCheck()
                        .noRandomAccess()
                        .sizeMayVary()
                        .returns("cnt\tsv\n21\t210\n");
            }

            // 2. Materialized view exists on a Parquet WAL table; while cairo.mat.view.enabled=false,
            //    bulk INSERT must decline direct Parquet commit so WAL txn advances for later refresh.
            final CharSequence mvRoot = temp.newFolder("mv_refresh_disabled").getAbsolutePath();
            final CairoConfiguration enabledMvCfg = new DefaultTestCairoConfiguration(mvRoot);
            try (CairoEngine e1 = new CairoEngine(enabledMvCfg);
                 SqlExecutionContextImpl ctx1 = new SqlExecutionContextImpl(e1, 1)) {
                e1.load();
                e1.buildViewGraphs();
                ctx1.with(AllowAllSecurityContext.INSTANCE, null, null, -1, null);
                ctx1.setQueryEngine(QueryEngine.BATCH);
                e1.execute("CREATE TABLE t_mv_off (id INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL", ctx1);
                e1.execute("INSERT INTO t_mv_off VALUES (1, 5, '2024-02-01T00:00:00Z')", ctx1);
                drainWalAndMatViewQueues(e1);
                e1.execute("CREATE MATERIALIZED VIEW mv_off AS (SELECT ts, count() AS cnt, sum(v) AS sv FROM t_mv_off SAMPLE BY 1d) PARTITION BY DAY", ctx1);
                drainWalAndMatViewQueues(e1);
                assertQuery("SELECT sum(cnt) c, sum(sv) s FROM mv_off")
                        .withEngine(e1)
                        .withContext(ctx1)
                        .noLeakCheck()
                        .noRandomAccess()
                        .sizeMayVary()
                        .returns("c\ts\n1\t5\n");
            }

            final CairoConfiguration disabledMvCfg = new DefaultTestCairoConfiguration(mvRoot) {
                @Override
                public boolean isMatViewEnabled() {
                    return false;
                }
            };
            try (CairoEngine e2 = new CairoEngine(disabledMvCfg);
                 SqlExecutionContextImpl ctx2 = new SqlExecutionContextImpl(e2, 1)) {
                e2.load();
                e2.buildViewGraphs();
                ctx2.with(AllowAllSecurityContext.INSTANCE, null, null, -1, null);
                ctx2.setQueryEngine(QueryEngine.BATCH);
                Assert.assertTrue("expected engine to detect unmonitored mat view", e2.hasUnmonitoredViews());
                e2.execute("""
                        INSERT INTO t_mv_off
                        SELECT (x + 1)::INT, 5L, timestamp_sequence('2024-02-02T00:00:00Z', 60_000_000L)
                        FROM long_sequence(20)
                        """, ctx2);
                drainWalQueue(e2);
                final TableToken mvBaseTok = e2.verifyTableName("t_mv_off");
                Assert.assertTrue("expected WAL seqTxn to advance when mat view is disabled",
                        e2.getTableSequencerAPI().getTxnTracker(mvBaseTok).getSeqTxn() >= 2L);
            }

            try (CairoEngine e3 = new CairoEngine(enabledMvCfg);
                 SqlExecutionContextImpl ctx3 = new SqlExecutionContextImpl(e3, 1)) {
                e3.load();
                e3.buildViewGraphs();
                ctx3.with(AllowAllSecurityContext.INSTANCE, null, null, -1, null);
                ctx3.setQueryEngine(QueryEngine.BATCH);
                e3.execute("REFRESH MATERIALIZED VIEW mv_off INCREMENTAL", ctx3);
                drainWalAndMatViewQueues(e3);
                assertQuery("SELECT sum(cnt) c, sum(sv) s FROM mv_off")
                        .withEngine(e3)
                        .withContext(ctx3)
                        .noLeakCheck()
                        .noRandomAccess()
                        .sizeMayVary()
                        .returns("c\ts\n21\t105\n");
            }
        });
    }

    @Test
    public void testConcurrentUnorderedDirectParquetLoadsShareRssBudget() throws Exception {
        assertMemoryLeak(() -> {
            final int loaders = 4;
            final int rowsPerLoad = 40_000;
            final int extraCols = 24;
            final StringBuilder ddlCols = new StringBuilder("id LONG");
            final StringBuilder selectCols = new StringBuilder("x id");
            for (int c = 0; c < extraCols; c++) {
                ddlCols.append(", c").append(c).append(" LONG");
                selectCols.append(", x % ").append(3 + c).append(" c").append(c);
            }
            for (int i = 0; i < loaders; i++) {
                execute("CREATE TABLE t_conc_pq_" + i + " (" + ddlCols + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY FORMAT PARQUET WAL");
            }

            final long prevRssLimit = Unsafe.getRssMemLimit();
            final long baseRss = Unsafe.getRssMemUsed();
            // Tight process RSS budget (96 MiB above baseline) shared by 4 simultaneous unordered loads
            // (~8 MiB raw per load * 4 = ~32 MiB raw plus vector growth, sort, and Parquet encode buffers).
            Unsafe.setRssMemLimit(baseRss + (96L << 20));
            try {
                final CyclicBarrier barrier = new CyclicBarrier(loaders);
                final AtomicReference<Throwable> failure = new AtomicReference<>();
                final Thread[] threads = new Thread[loaders];
                for (int i = 0; i < loaders; i++) {
                    final int idx = i;
                    threads[i] = new Thread(() -> {
                        try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)) {
                            ctx.with(AllowAllSecurityContext.INSTANCE, null, null, -1, null);
                            ctx.setQueryEngine(QueryEngine.BATCH);
                            barrier.await();
                            engine.execute(
                                    "INSERT INTO t_conc_pq_" + idx + " SELECT " + selectCols
                                            + ", ('2024-01-01'::TIMESTAMP::LONG + (x * 7919 % " + rowsPerLoad + ") * "
                                            + (10L * 86_400_000_000L / rowsPerLoad) + ")::TIMESTAMP ts "
                                            + "FROM long_sequence(" + rowsPerLoad + ")",
                                    ctx
                            );
                        } catch (Throwable t) {
                            failure.compareAndSet(null, t);
                        } finally {
                            Path.clearThreadLocals();
                        }
                    });
                    threads[i].start();
                }
                for (Thread t : threads) {
                    t.join();
                }
                if (failure.get() != null) {
                    throw new AssertionError("concurrent direct parquet load failed", failure.get());
                }
            } finally {
                Unsafe.setRssMemLimit(prevRssLimit);
            }

            drainWalQueue();
            final long expectedSumId = (long) rowsPerLoad * (rowsPerLoad + 1L) / 2L;
            final long stepUs = 10L * 86_400_000_000L / rowsPerLoad;
            final long expectedMinTs = MicrosTimestampDriver.floor("2024-01-01");
            final long expectedMaxTs = expectedMinTs + (rowsPerLoad - 1L) * stepUs;
            for (int i = 0; i < loaders; i++) {
                assertQuery("SELECT count() c, sum(id) s, min(ts)::LONG lo, max(ts)::LONG hi FROM t_conc_pq_" + i)
                        .noLeakCheck()
                        .noRandomAccess()
                        .sizeMayVary()
                        .returns("c\ts\tlo\thi\n" + rowsPerLoad + "\t" + expectedSumId + "\t" + expectedMinTs + "\t" + expectedMaxTs + "\n");
            }
            assertNoStagingDirsUnderDbRoot();
        });
    }

    private java.nio.file.Path findFirstParquetFile(String tableName) throws Exception {
        final TableToken token = engine.verifyTableName(tableName);
        final java.nio.file.Path tableDir = java.nio.file.Path.of(root.toString(), token.getDirName());
        try (java.util.stream.Stream<java.nio.file.Path> walk = java.nio.file.Files.walk(tableDir)) {
            return walk.filter(p -> p.getFileName().toString().equals("data.parquet"))
                    .findFirst()
                    .orElseThrow();
        }
    }

    private void executeWithDirectSinkDisabled(String sql) throws SqlException {
        final boolean prevEnabled = ParquetPartitionSink.isEnabled();
        ParquetPartitionSink.setEnabledForTesting(false);
        try {
            executeWithEngine(QueryEngine.BATCH, sql);
        } finally {
            ParquetPartitionSink.setEnabledForTesting(prevEnabled);
        }
    }

    private void executeWithEngine(QueryEngine engineMode, String sql) throws SqlException {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(engineMode);
        try {
            execute(sql);
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }
}
