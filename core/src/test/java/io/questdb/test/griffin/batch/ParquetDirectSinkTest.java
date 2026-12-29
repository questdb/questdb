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
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.InsertMethod;
import io.questdb.cairo.sql.InsertOperation;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerConfiguration;
import io.questdb.cutlass.text.CopyImportRequestJob;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.ParquetPartitionSink;
import io.questdb.std.FilesFacade;
import io.questdb.std.ObjList;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.io.FileOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;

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
        ParquetPartitionSink.setEnabledForTesting(true);
        ParquetPartitionSink.setMinInsertRowsForTesting(ParquetPartitionSink.DEFAULT_MIN_INSERT_ROWS);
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

            executeWithEngine(QueryEngine.LEGACY, "INSERT INTO enc_ref SELECT * FROM enc_src");
            drainWalQueue();
            executeWithEngine(QueryEngine.BATCH, "INSERT INTO enc_direct SELECT * FROM enc_src");

            assertZeroWalTransactions("enc_direct");
            assertAllPartitionsParquet("enc_direct", 5);
            assertWalTableHealthy("enc_direct", 0, 0);
            assertTableParityBothEngines("enc_ref", "enc_direct");

            // Query using bloom-filter column predicate.
            final String filterSql = "SELECT id, sym, vc, price, ts FROM enc_direct WHERE sym = 'tag_7' ORDER BY ts";
            TestUtils.assertEquals(
                    dumpQuery(QueryEngine.LEGACY, filterSql.replace("enc_direct", "enc_ref")),
                    dumpQuery(QueryEngine.BATCH, filterSql)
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
            for (int g = 0, gn = granularities.size(); g < gn; g++) {
                final String gran = granularities.getQuick(g);
                final String refName = "gran_ref_" + gran.toLowerCase();
                final String dirName = "gran_dir_" + gran.toLowerCase();
                executeWithEngine(
                        QueryEngine.LEGACY,
                        "CREATE TABLE " + refName + " AS (SELECT * FROM cal_src ORDER BY id DESC) TIMESTAMP(ts) PARTITION BY " + gran + " WAL FORMAT PARQUET"
                );
                drainWalQueue();
                executeWithEngine(
                        QueryEngine.BATCH,
                        "CREATE TABLE " + dirName + " AS (SELECT * FROM cal_src ORDER BY id DESC) TIMESTAMP(ts) PARTITION BY " + gran + " WAL FORMAT PARQUET"
                );
                assertNoWalSegments(dirName);
                assertWalTableHealthy(dirName, 0, 0);
                assertTableParityBothEngines(refName, dirName);
                TestUtils.assertEquals(
                        dumpQuery(QueryEngine.LEGACY, "SELECT name, numRows, isParquet FROM table_partitions('" + refName + "') ORDER BY name"),
                        dumpQuery(QueryEngine.LEGACY, "SELECT name, numRows, isParquet FROM table_partitions('" + dirName + "') ORDER BY name")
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

            executeWithEngine(
                    QueryEngine.LEGACY,
                    "CREATE TABLE ns_ref AS (SELECT id, tag, ts_ns FROM ns_src ORDER BY id DESC) TIMESTAMP(ts_ns) PARTITION BY DAY WAL FORMAT PARQUET"
            );
            drainWalQueue();
            executeWithEngine(
                    QueryEngine.BATCH,
                    "CREATE TABLE ns_dir AS (SELECT id, tag, ts_ns FROM ns_src ORDER BY id DESC) TIMESTAMP(ts_ns) PARTITION BY DAY WAL FORMAT PARQUET"
            );
            assertNoWalSegments("ns_dir");
            assertAllPartitionsParquet("ns_dir", 10);
            assertTableParityBothEngines("ns_ref", "ns_dir", "ts_ns");

            // Micro -> Nano scaling into FORMAT PARQUET WAL table
            execute("CREATE TABLE scale_to_ns_ref (id LONG, tag VARCHAR, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            execute("CREATE TABLE scale_to_ns_dir (id LONG, tag VARCHAR, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            executeWithEngine(QueryEngine.LEGACY, "INSERT INTO scale_to_ns_ref SELECT id, tag, ts_us FROM ns_src");
            drainWalQueue();
            executeWithEngine(QueryEngine.BATCH, "INSERT INTO scale_to_ns_dir SELECT id, tag, ts_us FROM ns_src");
            assertZeroWalTransactions("scale_to_ns_dir");
            assertAllPartitionsParquet("scale_to_ns_dir", 10);
            assertTableParityBothEngines("scale_to_ns_ref", "scale_to_ns_dir");

            // Nano -> Micro scaling into FORMAT PARQUET WAL table
            execute("CREATE TABLE scale_to_us_ref (id LONG, tag VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            execute("CREATE TABLE scale_to_us_dir (id LONG, tag VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET");
            executeWithEngine(QueryEngine.LEGACY, "INSERT INTO scale_to_us_ref SELECT id, tag, ts_ns FROM ns_src");
            drainWalQueue();
            executeWithEngine(QueryEngine.BATCH, "INSERT INTO scale_to_us_dir SELECT id, tag, ts_ns FROM ns_src");
            assertZeroWalTransactions("scale_to_us_dir");
            assertAllPartitionsParquet("scale_to_us_dir", 10);
            assertTableParityBothEngines("scale_to_us_ref", "scale_to_us_dir");
        });
    }

    @Test
    public void testCtasSortedAndUnsortedAllTypesMultiPartition() throws Exception {
        assertMemoryLeak(() -> {
            createRichSourceTable("rich_src", 360);

            // 1. Sorted input (15 day partitions, zero-sort fast path!).
            executeWithEngine(
                    QueryEngine.LEGACY,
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
            assertTableParityBothEngines("pq_sorted_ref", "pq_sorted_dir");

            // 2. Out-of-order input (LSD radix sort + interleaved multi-partition scatter!).
            executeWithEngine(
                    QueryEngine.LEGACY,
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
            assertTableParityBothEngines("pq_unsorted_ref", "pq_unsorted_dir");
            // Unsorted input must produce identical sorted rows as sorted input.
            assertTableParityBothEngines("pq_sorted_dir", "pq_unsorted_dir");

            // 3. Direct CTAS reading FROM a Parquet table (exercises LAYOUT_VARCHAR_SLICE / LAYOUT_DICT!).
            executeWithEngine(
                    QueryEngine.BATCH,
                    "CREATE TABLE pq_from_pq AS (SELECT * FROM pq_sorted_dir) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET"
            );
            assertNoWalSegments("pq_from_pq");
            assertAllPartitionsParquet("pq_from_pq", 15);
            assertTableParityBothEngines("pq_sorted_dir", "pq_from_pq");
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
            executeWithEngine(QueryEngine.LEGACY, "INSERT INTO ins_ref SELECT * FROM ins_src WHERE ts < '2024-01-03T00:00:00.000000Z'");
            drainWalQueue();
            executeWithEngine(QueryEngine.BATCH, "INSERT INTO ins_dir SELECT * FROM ins_src WHERE ts < '2024-01-03T00:00:00.000000Z'");
            assertZeroWalTransactions("ins_dir");
            assertAllPartitionsParquet("ins_dir", 2);
            assertTableParityBothEngines("ins_ref", "ins_dir");

            // 2. Second bulk INSERT into non-overlapping future days (days 4-5): still direct Parquet fast path, 0 WAL!
            executeWithEngine(QueryEngine.LEGACY, "INSERT INTO ins_ref SELECT * FROM ins_src WHERE ts >= '2024-01-04T00:00:00.000000Z'");
            drainWalQueue();
            executeWithEngine(QueryEngine.BATCH, "INSERT INTO ins_dir SELECT * FROM ins_src WHERE ts >= '2024-01-04T00:00:00.000000Z'");
            assertZeroWalTransactions("ins_dir");
            assertAllPartitionsParquet("ins_dir", 4);
            assertTableParityBothEngines("ins_ref", "ins_dir");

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

            executeWithEngine(QueryEngine.LEGACY, "INSERT INTO mid_ref SELECT id, sym_s::SYMBOL, ts FROM mid_src");
            executeWithEngine(QueryEngine.BATCH, "INSERT INTO mid_dir SELECT id, sym_s::SYMBOL, ts FROM mid_src");
            drainWalQueue();
            assertQuery("SELECT count(), min(id), max(id) FROM mid_dir")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\tmin\tmax\n72001\t0\t72000\n");
            TestUtils.assertEquals(
                    dumpQuery(QueryEngine.LEGACY, "SELECT count(), sum(id), count_distinct(sym_s) FROM mid_ref"),
                    dumpQuery(QueryEngine.BATCH, "SELECT count(), sum(id), count_distinct(sym_s) FROM mid_dir")
            );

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
            executeWithEngine(QueryEngine.LEGACY, "INSERT INTO omit_ref (id, ts) SELECT id, ts FROM ins_src");
            drainWalQueue();
            executeWithEngine(QueryEngine.BATCH, "INSERT INTO omit_dir (id, ts) SELECT id, ts FROM ins_src");
            assertZeroWalTransactions("omit_dir");
            assertAllPartitionsParquet("omit_dir", 5);
            assertTableParityBothEngines("omit_ref", "omit_dir");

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

            executeWithEngine(
                    QueryEngine.LEGACY,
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
            assertTableParityBothEngines("life_ref", "life_dir");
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
            assertTableParityBothEngines("life_ref", "life_dir");

            final String expectedBeforeRestart = dumpQuery(QueryEngine.LEGACY, "SELECT * FROM life_dir ORDER BY ts, id");

            // 3. Full engine restart & reopen against the exact same root directory!
            engine.releaseAllWriters();
            engine.releaseAllWalWriters();
            engine.releaseAllReaders();
            engine.releaseInactive();
            try (CairoEngine reopened = new CairoEngine(configuration);
                 SqlExecutionContextImpl reopenCtx = new SqlExecutionContextImpl(reopened, 1)) {
                reopenCtx.with(AllowAllSecurityContext.INSTANCE);
                // Read under both LEGACY and BATCH on the freshly reopened engine.
                reopenCtx.setQueryEngine(QueryEngine.LEGACY);
                TestUtils.assertEquals(expectedBeforeRestart, dumpQuery(reopened, reopenCtx, "SELECT * FROM life_dir ORDER BY ts, id"));
                reopenCtx.setQueryEngine(QueryEngine.BATCH);
                TestUtils.assertEquals(expectedBeforeRestart, dumpQuery(reopened, reopenCtx, "SELECT * FROM life_dir ORDER BY ts, id"));

                // Verify wal_tables() reports healthy non-suspended state with matching txns.
                reopenCtx.setQueryEngine(QueryEngine.LEGACY);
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

    private void assertAllPartitionsParquet(String tableName, int expectedPartitionCount) throws SqlException {
        final String dump = dumpQuery(
                QueryEngine.LEGACY,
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

    private void assertTableParityBothEngines(String expectedTable, String actualTable) throws SqlException {
        assertTableParityBothEngines(expectedTable, actualTable, "ts");
    }

    private void assertTableParityBothEngines(String expectedTable, String actualTable, String tsCol) throws SqlException {
        final String expectedSql = "SELECT * FROM " + expectedTable + " ORDER BY " + tsCol + ", id";
        final String actualSql = "SELECT * FROM " + actualTable + " ORDER BY " + tsCol + ", id";
        final String expected = dumpQuery(QueryEngine.LEGACY, expectedSql);
        TestUtils.assertEquals("LEGACY read mismatch for " + actualTable, expected, dumpQuery(QueryEngine.LEGACY, actualSql));
        TestUtils.assertEquals("BATCH read mismatch for " + actualTable, expected, dumpQuery(QueryEngine.BATCH, actualSql));
    }

    private void assertWalTableHealthy(String tableName, long expectedSeqTxn, long expectedWriterTxn) throws SqlException {
        final String dump = dumpQuery(
                QueryEngine.LEGACY,
                "SELECT suspended, sequencerTxn, writerTxn, bufferedTxnSize FROM wal_tables() WHERE name = '" + tableName + "'"
        );
        TestUtils.assertEquals(
                "suspended\tsequencerTxn\twriterTxn\tbufferedTxnSize\nfalse\t" + expectedSeqTxn + "\t" + expectedWriterTxn + "\t0\n",
                dump
        );
    }

    private void assertZeroWalTransactions(String tableName) throws SqlException {
        assertWalTableHealthy(tableName, 0, 0);
        final String txns = dumpQuery(
                QueryEngine.LEGACY,
                "SELECT count() FROM wal_transactions('" + tableName + "')"
        );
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
