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

import io.questdb.BuildInformationHolder;
import io.questdb.DefaultServerConfiguration;
import io.questdb.Metrics;
import io.questdb.PropServerConfiguration;
import io.questdb.PropertyKey;
import io.questdb.ServerConfigurationException;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.test.griffin.CustomisableRunnable;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.util.Properties;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Exhaustive integration tests covering:
 * <ul>
 *     <li>Multi-partition {@code FORMAT PARQUET} {@code mmap} fast open/snapshot/decoder reuse
 *     across 1, 10, and 120 partitions, boundary shapes, and all invalidation paths (O3 rewrite,
 *     convert to/from parquet, truncate, drop partition, schema alter, indexed symbols, and
 *     concurrent readers).</li>
 *     <li>Multi-page {@code VARCHAR_SLICE} contiguous SIMD buffer scanning ({@code LIKE},
 *     {@code NOT LIKE}, {@code ILIKE}, multi-contains {@code OR}, and regex prefilters) across
 *     {@code DELTA_LENGTH_BYTE_ARRAY}, {@code PLAIN}, {@code RLE_DICTIONARY}, compressed and
 *     uncompressed borrowed {@code mmap} pages.</li>
 *     <li>Adaptive default varlen page sizing ({@code cairo.partition.encoder.parquet.data.page.size=0})
 *     in {@link PropServerConfiguration} vs strict explicit positive overrides.</li>
 *     <li>Per-driver warm {@code SharedPage} buffer pooling under tight memory limits with zero leaks.</li>
 * </ul>
 */
public class ParquetMmapAndAdaptivePageTest extends AbstractBatchEngineTest {

    @Test
    public void testConcurrentMultiPartitionMmapReadersAndReload() throws Exception {
        runParallelWal(4, (engine, compiler, context) -> {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 250);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 4_096);

            engine.execute("""
                    CREATE TABLE conc_pq (
                        ts TIMESTAMP,
                        k INT,
                        v LONG,
                        url VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET
                    """, context);

            final long baseTs = 1_704_067_200_000_000L; // 2024-01-01
            final Utf8StringSink sink = new Utf8StringSink();
            try (WalWriter w = engine.getWalWriter(engine.verifyTableName("conc_pq"))) {
                for (int d = 0; d < 24; d++) {
                    final long dayTs = baseTs + d * 86_400_000_000L;
                    for (int i = 0; i < 100; i++) {
                        TableWriter.Row row = w.newRow(dayTs + i * 1_000_000L);
                        row.putInt(1, (d + i) % 7);
                        row.putLong(2, d * 1_000L + i);
                        sink.clear();
                        sink.put("https://host");
                        sink.put(d);
                        sink.put(i % 5 == 0 ? ".example.com/google/item/" : ".example.com/plain/item/");
                        sink.put(i);
                        row.putVarchar(3, sink);
                        row.append();
                    }
                    w.commit();
                }
            }
            drainWalQueue(engine);

            final String likeSql = "SELECT count(), sum(v) FROM conc_pq WHERE url LIKE '%google%'";
            final String groupSql = "SELECT k, count() c FROM conc_pq WHERE k IN (1, 3, 5) GROUP BY k ORDER BY k";
            final String expectedLike = executeToString(compiler, context, likeSql, QueryEngine.LEGACY);
            final String expectedGroup = executeToString(compiler, context, groupSql, QueryEngine.LEGACY);

            final int readerCount = 4;
            final CyclicBarrier barrier = new CyclicBarrier(readerCount);
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final ObjList<Thread> threads = new ObjList<>(readerCount);

            for (int t = 0; t < readerCount; t++) {
                final int tid = t;
                final Thread th = new Thread(() -> {
                    final StringSink actual = new StringSink();
                    try (SqlExecutionContextImpl rCtx = TestUtils.createSqlExecutionCtx(engine, 2);
                         SqlCompiler rComp = engine.getSqlCompiler()) {
                        rCtx.setQueryEngine(QueryEngine.BATCH);
                        barrier.await();
                        for (int iter = 0; iter < 6; iter++) {
                            final boolean isLike = (tid + iter) % 2 == 0;
                            final String sql = isLike ? likeSql : groupSql;
                            final String expected = isLike ? expectedLike : expectedGroup;
                            try (RecordCursorFactory f = rComp.compile(sql, rCtx).getRecordCursorFactory()) {
                                printCursor(f, rCtx, actual);
                            }
                            TestUtils.assertEquals(sql + " [tid=" + tid + ", iter=" + iter + ']', expected, actual);
                        }
                    } catch (Throwable e) {
                        failure.compareAndSet(null, e);
                    }
                });
                threads.add(th);
                th.start();
            }
            for (int t = 0; t < readerCount; t++) {
                threads.getQuick(t).join();
            }
            if (failure.get() != null) {
                throw new AssertionError("Concurrent reader failed", failure.get());
            }

            // O3 rewrite into an existing partition and verify fresh reload across concurrent readers.
            try (WalWriter w = engine.getWalWriter(engine.verifyTableName("conc_pq"))) {
                final long dayTs = baseTs + 5 * 86_400_000_000L;
                for (int i = 0; i < 20; i++) {
                    TableWriter.Row row = w.newRow(dayTs + i * 500_000L + 500);
                    row.putInt(1, 3);
                    row.putLong(2, 99_000L + i);
                    sink.clear();
                    sink.put("https://o3.example.com/google/rewritten/").put(i);
                    row.putVarchar(3, sink);
                    row.append();
                }
                w.commit();
            }
            drainWalQueue(engine);

            assertMatchesLegacy(compiler, context, "SELECT count(), sum(v) FROM conc_pq WHERE url LIKE '%google%'");
            assertMatchesLegacy(compiler, context, "SELECT k, count() c FROM conc_pq GROUP BY k ORDER BY k");
        });
    }

    @Test
    public void testMultiPageVarcharSliceSimdPredicatesAcrossEncodingsAndCodecs() throws Exception {
        runParallelWal(4, (engine, compiler, context) -> {
            // Force tiny 4 KiB pages so every 256-row SIMD chunk crosses multiple backing pages.
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 2_000);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 4_096);

            final String[] codecs = {"lz4_raw", "zstd", "uncompressed"};
            for (String codec : codecs) {
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, codec);
                final String tbl = "vp_" + codec;
                engine.execute("CREATE TABLE " + tbl + " (" +
                        "ts TIMESTAMP, " +
                        "id INT, " +
                        "v_dlba VARCHAR PARQUET(DELTA_LENGTH_BYTE_ARRAY), " +
                        "v_default VARCHAR, " +
                        "v_dict VARCHAR PARQUET(RLE_DICTIONARY), " +
                        "s_plain STRING PARQUET(PLAIN)" +
                        ") TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET", context);

                final long baseTs = 1_704_067_200_000_000L;
                final Utf8StringSink s = new Utf8StringSink();
                final Utf8StringSink dictSink = new Utf8StringSink();
                try (WalWriter w = engine.getWalWriter(engine.verifyTableName(tbl))) {
                    for (int d = 0; d < 2; d++) {
                        final long dayTs = baseTs + d * 86_400_000_000L;
                        for (int i = 0; i < 2_500; i++) {
                            TableWriter.Row row = w.newRow(dayTs + i * 10_000L);
                            row.putInt(1, i);
                            if (i % 29 == 0) {
                                // NULL across all four string/varchar encodings
                            } else if (i % 31 == 0) {
                                row.putVarchar(2, Utf8String.EMPTY);
                                row.putVarchar(3, Utf8String.EMPTY);
                                row.putVarchar(4, Utf8String.EMPTY);
                                row.putStr(5, "");
                            } else {
                                s.clear();
                                switch (i % 9) {
                                    case 0 ->
                                            s.put("https://search.google.com/alpha/").put(i).put("/end_payload_padding_xyz");
                                    case 1 ->
                                            s.put("https://SEARCH.GOOGLE.COM/BETA/").put(i).put("/UPPER_CASE_PAYLOAD_XYZ");
                                    case 2 ->
                                            s.put("https://news.yandex.ru/article/").put(i).put("/multi_needle_test_xyz");
                                    case 3 -> s.put("order_987654_seq_").put(i).put("_class_run_payload_abcdef");
                                    case 4 -> s.put("café_google_🚀_utf8_").put(i).put("_multi_byte_payload");
                                    case 5 -> s.put("pre_match_middle_").put(i).put("_suf_regex_test_payload");
                                    default ->
                                            s.put("https://plain.example.org/p/").put(i).put("/ordinary_content_padding");
                                }
                                row.putVarchar(2, s);
                                row.putVarchar(3, s);
                                dictSink.clear();
                                if (i % 5 == 0) {
                                    dictSink.put("dict_google_entry");
                                } else if (i % 5 == 1) {
                                    dictSink.put("DICT_GOOGLE_UPPER");
                                } else {
                                    dictSink.put("dict_plain_").put(i % 13);
                                }
                                row.putVarchar(4, dictSink);
                                row.putStr(5, s.toString());
                            }
                            row.append();
                        }
                        w.commit();
                    }
                }
                drainWalQueue(engine);

                for (String mode : new String[]{"mmap", "io"}) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                    for (String col : new String[]{"v_dlba", "v_default", "v_dict", "s_plain"}) {
                        // LIKE '%substr%'
                        assertMatchesLegacy(compiler, context,
                                "SELECT count(), sum(id) FROM " + tbl + " WHERE " + col + " LIKE '%google%'");
                        // NOT LIKE '%substr%' (NULL handling!)
                        assertMatchesLegacy(compiler, context,
                                "SELECT count(), sum(id) FROM " + tbl + " WHERE " + col + " NOT LIKE '%google%'");
                        // ILIKE '%SUBSTR%' (case-folding + non-ASCII)
                        assertMatchesLegacy(compiler, context,
                                "SELECT count(), sum(id) FROM " + tbl + " WHERE " + col + " ILIKE '%GOOGLE%'");
                        // Multi-contains OR chain (Teddy multi-needle SIMD)
                        assertMatchesLegacy(compiler, context,
                                "SELECT count(), sum(id) FROM " + tbl + " WHERE " + col + " LIKE '%google%' OR " + col + " LIKE '%yandex%'");
                        // Regex multi-literal alternation
                        assertMatchesLegacy(compiler, context,
                                "SELECT count(), sum(id) FROM " + tbl + " WHERE " + col + " ~ 'google|yandex'");
                        // Regex class-run prefilter [0-9]{6}
                        assertMatchesLegacy(compiler, context,
                                "SELECT count(), sum(id) FROM " + tbl + " WHERE " + col + " ~ '[0-9]{6}'");
                        // Regex single literal + wildcard
                        assertMatchesLegacy(compiler, context,
                                "SELECT count(), sum(id) FROM " + tbl + " WHERE " + col + " ~ 'pre_match.*suf_regex'");
                        // Filtered subset (Sel::Rows dense & sparse) + ORDER BY + LIMIT
                        assertMatchesLegacy(compiler, context,
                                "SELECT id, " + col + " FROM " + tbl + " WHERE id % 2 = 0 AND " + col + " LIKE '%google%' ORDER BY id DESC LIMIT 15");
                        // CTE + UNION context
                        assertMatchesLegacy(compiler, context,
                                "WITH hits AS (SELECT id FROM " + tbl + " WHERE " + col + " LIKE '%google%') " +
                                        "SELECT count() FROM (SELECT id FROM hits UNION ALL SELECT id FROM " + tbl + " WHERE " + col + " LIKE '%yandex%')");
                    }
                }
            }
        });
    }

    @Test
    public void testMultiPartitionMmapWarmReuseAndBoundaryShapes() throws Exception {
        runParallelWal(4, (engine, compiler, context) -> {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 500);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 0);

            // 120 partitions including single-row, all-NULL, and normal partitions.
            engine.execute("""
                    CREATE TABLE mp120 (
                        ts TIMESTAMP,
                        grp INT,
                        val LONG,
                        all_null_v VARCHAR,
                        url VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET
                    """, context);

            final long baseTs = 1_704_067_200_000_000L;
            final Utf8StringSink urlSink = new Utf8StringSink();
            try (WalWriter w = engine.getWalWriter(engine.verifyTableName("mp120"))) {
                for (int d = 0; d < 120; d++) {
                    final long dayTs = baseTs + d * 86_400_000_000L;
                    final int rowsInDay = d == 0 ? 1 : (d % 17 == 0 ? 3 : 40);
                    for (int i = 0; i < rowsInDay; i++) {
                        TableWriter.Row row = w.newRow(dayTs + i * 1_000_000L);
                        row.putInt(1, (d + i) % 11);
                        row.putLong(2, d * 100L + i);
                        // col 3 (all_null_v) intentionally left NULL in every row
                        if (i % 4 != 0) {
                            urlSink.clear();
                            urlSink.put(i % 3 == 0 ? "https://google.com/p/" : "https://site.org/p/").put(d).put('/').put(i);
                            row.putVarchar(4, urlSink);
                        }
                        row.append();
                    }
                    w.commit();
                }
            }
            drainWalQueue(engine);

            // Add a column after all 120 partitions exist (tests columnTop handling on cached Parquet partitions).
            engine.execute("ALTER TABLE mp120 ADD COLUMN added_col LONG", context);
            try (WalWriter w = engine.getWalWriter(engine.verifyTableName("mp120"))) {
                TableWriter.Row row = w.newRow(baseTs + 120L * 86_400_000_000L);
                row.putInt(1, 5);
                row.putLong(2, 999_999L);
                urlSink.clear();
                urlSink.put("https://google.com/tail");
                row.putVarchar(4, urlSink);
                row.putLong(5, 42L);
                row.append();
                w.commit();
            }
            drainWalQueue(engine);

            for (String mode : new String[]{"mmap", "io", "direct_io"}) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                // Execute each query twice in a row to cover both cold open and warm cached reuse.
                for (int pass = 0; pass < 2; pass++) {
                    assertMatchesLegacy(compiler, context, "SELECT count(), sum(val), sum(added_col) FROM mp120");
                    assertMatchesLegacy(compiler, context, "SELECT grp, count() c, min(url), max(url) FROM mp120 GROUP BY grp ORDER BY grp");
                    assertMatchesLegacy(compiler, context, "SELECT count() FROM mp120 WHERE all_null_v IS NULL");
                    assertMatchesLegacy(compiler, context, "SELECT count() FROM mp120 WHERE all_null_v IS NOT NULL");
                    assertMatchesLegacy(compiler, context, "SELECT count() FROM mp120 WHERE url LIKE '%google%'");
                    assertMatchesLegacy(compiler, context, "SELECT ts, grp, val, added_col FROM mp120 ORDER BY ts DESC LIMIT 25");
                    assertMatchesLegacy(compiler, context, "SELECT ts, grp, val FROM mp120 WHERE grp = 5 ORDER BY ts ASC LIMIT -10");
                }
            }
        });
    }

    @Test
    public void testPartitionReloadO3ConvertTruncateDropAlterAndIndexedSymbol() throws Exception {
        runParallelWal(2, (engine, compiler, context) -> {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 0);

            // Include an indexed SYMBOL column to exercise TableReader.resetAllColumnsOpenFlag's
            // hasIndexedColumns() branch alongside cached Parquet partition state.
            engine.execute("""
                    CREATE TABLE inv_pq (
                        ts TIMESTAMP,
                        sym SYMBOL CAPACITY 32 INDEX,
                        k INT,
                        txt VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET
                    """, context);

            engine.execute("""
                    INSERT INTO inv_pq VALUES
                        ('2024-05-01T01:00:00.000000Z', 'alpha', 1, 'https://google.com/1'),
                        ('2024-05-01T02:00:00.000000Z', 'beta',  2, 'https://example.org/2'),
                        ('2024-05-02T01:00:00.000000Z', 'alpha', 3, 'https://google.com/3'),
                        ('2024-05-03T01:00:00.000000Z', 'gamma', 4, 'https://example.org/4')
                    """, context);
            drainWalQueue(engine);

            // Warm reader & snapshot cache across 2 runs.
            for (int i = 0; i < 2; i++) {
                assertMatchesLegacy(compiler, context, "SELECT sym, count(), sum(k) FROM inv_pq GROUP BY sym ORDER BY sym");
                assertMatchesLegacy(compiler, context, "SELECT count() FROM inv_pq WHERE sym = 'alpha' AND txt LIKE '%google%'");
            }

            // 1. O3 commit into existing Parquet partition 2024-05-01 (rewrites data.parquet + _pm).
            engine.execute("""
                    INSERT INTO inv_pq VALUES
                        ('2024-05-01T01:30:00.000000Z', 'alpha', 10, 'https://google.com/o3')
                    """, context);
            drainWalQueue(engine);
            assertMatchesLegacy(compiler, context, "SELECT ts, sym, k, txt FROM inv_pq ORDER BY ts");

            // 2. Convert a Parquet partition TO NATIVE and back TO PARQUET (mixed native + parquet!).
            engine.execute("ALTER TABLE inv_pq CONVERT PARTITION TO NATIVE LIST '2024-05-02'", context);
            drainWalQueue(engine);
            assertMatchesLegacy(compiler, context, "SELECT ts, sym, k, txt FROM inv_pq ORDER BY ts");
            assertMatchesLegacy(compiler, context, "SELECT count() FROM inv_pq WHERE txt LIKE '%google%'");

            engine.execute("ALTER TABLE inv_pq CONVERT PARTITION TO PARQUET LIST '2024-05-02'", context);
            drainWalQueue(engine);
            assertMatchesLegacy(compiler, context, "SELECT ts, sym, k, txt FROM inv_pq ORDER BY ts");

            // 3. ALTER TABLE ADD COLUMN, ALTER COLUMN TYPE, DROP COLUMN.
            engine.execute("ALTER TABLE inv_pq ADD COLUMN extra INT", context);
            engine.execute("INSERT INTO inv_pq VALUES ('2024-05-04T01:00:00.000000Z', 'delta', 5, 'https://google.com/5', 77)", context);
            drainWalQueue(engine);
            assertMatchesLegacy(compiler, context, "SELECT ts, sym, k, extra FROM inv_pq ORDER BY ts");

            engine.execute("ALTER TABLE inv_pq ALTER COLUMN k TYPE LONG", context);
            drainWalQueue(engine);
            assertMatchesLegacy(compiler, context, "SELECT ts, k, extra FROM inv_pq ORDER BY ts");

            engine.execute("ALTER TABLE inv_pq DROP COLUMN extra", context);
            drainWalQueue(engine);
            assertMatchesLegacy(compiler, context, "SELECT ts, sym, k, txt FROM inv_pq ORDER BY ts");

            // 4. DROP PARTITION.
            engine.execute("ALTER TABLE inv_pq DROP PARTITION LIST '2024-05-01'", context);
            drainWalQueue(engine);
            assertMatchesLegacy(compiler, context, "SELECT ts, sym, k, txt FROM inv_pq ORDER BY ts");

            // 5. TRUNCATE TABLE and repopulate.
            engine.execute("TRUNCATE TABLE inv_pq", context);
            drainWalQueue(engine);
            assertMatchesLegacy(compiler, context, "SELECT count() FROM inv_pq");

            engine.execute("INSERT INTO inv_pq VALUES ('2024-06-01T00:00:00.000000Z', 'post', 99, 'https://google.com/post')", context);
            drainWalQueue(engine);
            assertMatchesLegacy(compiler, context, "SELECT ts, sym, k, txt FROM inv_pq ORDER BY ts");
        });
    }

    @Test
    public void testPropServerConfigurationAdaptiveDefaultPageSizeAndExplicitOverride() throws Exception {
        // 1. Verify PropServerConfiguration defaults cairo.partition.encoder.parquet.data.page.size to 0 (auto).
        final File confRoot = temp.newFolder();
        TestUtils.copyMimeTypes(confRoot.getAbsolutePath());
        final Properties defaultProps = new Properties();
        final PropServerConfiguration defaultCfg = new PropServerConfiguration(confRoot.getAbsolutePath(), defaultProps, null, LOG, new BuildInformationHolder());
        Assert.assertEquals(0, defaultCfg.getCairoConfiguration().getPartitionEncoderParquetDataPageSize());
        Assert.assertEquals(0, new DefaultServerConfiguration(confRoot.getAbsolutePath()).getCairoConfiguration().getPartitionEncoderParquetDataPageSize());

        // 2. Verify explicit positive config value is strictly preserved.
        final Properties explicitProps = new Properties();
        explicitProps.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE.getPropertyPath(), "65536");
        final PropServerConfiguration explicitCfg = new PropServerConfiguration(confRoot.getAbsolutePath(), explicitProps, null, LOG, new BuildInformationHolder());
        Assert.assertEquals(65_536, explicitCfg.getCairoConfiguration().getPartitionEncoderParquetDataPageSize());

        // 2b. Verify negative values are rejected cleanly with ServerConfigurationException.
        for (String negValue : new String[]{"-1", "-4096"}) {
            final Properties negProps = new Properties();
            negProps.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE.getPropertyPath(), negValue);
            try {
                new PropServerConfiguration(confRoot.getAbsolutePath(), negProps, null, LOG, new BuildInformationHolder());
                Assert.fail("expected ServerConfigurationException for negative data page size: " + negValue);
            } catch (ServerConfigurationException e) {
                TestUtils.assertContains(e.getMessage(), PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE.getPropertyPath());
                TestUtils.assertContains(e.getMessage(), "data page size must be >= 0");
            }
        }

        // 3. End-to-end FORMAT PARQUET WAL table: default (0) activates 256 KiB varlen & ARRAY pages
        // while keeping fixed-width LONG at 1 MiB, whereas explicit 1 MiB produces ~4x fewer varlen/array pages.
        runParallelWal(2, (engine, compiler, context) -> {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 50_000);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "lz4_raw");

            // Auto default (0)
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 0);
            engine.execute("""
                    CREATE TABLE auto_ps (
                        ts TIMESTAMP,
                        id LONG,
                        url VARCHAR,
                        arr DOUBLE[]
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET
                    """, context);
            engine.execute("""
                    INSERT INTO auto_ps
                    SELECT
                        ('2024-03-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP,
                        x,
                        rpad('https://auto.example.com/item/' || x::VARCHAR || '/payload', 100, 'a'),
                        ARRAY[x::DOUBLE, (x + 1)::DOUBLE, (x + 2)::DOUBLE, (x + 3)::DOUBLE]
                    FROM long_sequence(50_000)
                    """, context);
            drainWalQueue(engine);

            // Explicit 1 MiB override
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 1_048_576);
            engine.execute("""
                    CREATE TABLE explicit_1m_ps (
                        ts TIMESTAMP,
                        id LONG,
                        url VARCHAR,
                        arr DOUBLE[]
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET
                    """, context);
            engine.execute("""
                    INSERT INTO explicit_1m_ps
                    SELECT
                        ('2024-03-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP,
                        x,
                        rpad('https://auto.example.com/item/' || x::VARCHAR || '/payload', 100, 'a'),
                        ARRAY[x::DOUBLE, (x + 1)::DOUBLE, (x + 2)::DOUBLE, (x + 3)::DOUBLE]
                    FROM long_sequence(50_000)
                    """, context);
            drainWalQueue(engine);

            final PlanAnalysis autoUrl = assertMatchesLegacyWithMetrics(compiler, context,
                    "SELECT count() FROM auto_ps WHERE url LIKE '%item/42/%'");
            final PlanAnalysis explicitUrl = assertMatchesLegacyWithMetrics(compiler, context,
                    "SELECT count() FROM explicit_1m_ps WHERE url LIKE '%item/42/%'");
            final long autoUrlPages = autoUrl.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
            final long explicitUrlPages = explicitUrl.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
            Assert.assertTrue(
                    "expected adaptive default (0 -> 256 KiB) to emit ~4x more varlen pages than explicit 1 MiB [auto="
                            + autoUrlPages + ", explicit1m=" + explicitUrlPages + ']',
                    autoUrlPages >= 16 && explicitUrlPages <= 8 && autoUrlPages >= explicitUrlPages * 2
            );

            // ARRAY column (1D DOUBLE[], 50_000 rows): rows_per_group_page uses varlen_max_page_size / 8
            // = 32_768 rows/page under adaptive default (0 -> 256 KiB -> ceil(50_000 / 32_768) = 2 pages)
            // vs 131_072 rows/page under explicit 1 MiB (1 page).
            final PlanAnalysis autoArr = assertMatchesLegacyWithMetrics(compiler, context,
                    "SELECT count(), sum(array_sum(arr)) FROM auto_ps");
            final PlanAnalysis explicitArr = assertMatchesLegacyWithMetrics(compiler, context,
                    "SELECT count(), sum(array_sum(arr)) FROM explicit_1m_ps");
            Assert.assertEquals(2L, autoArr.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
            Assert.assertEquals(1L, explicitArr.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));

            // Fixed-width LONG column (50K * 8B = 400 KiB < 1 MiB) stays a single page under default 0!
            final PlanAnalysis autoFixed = assertMatchesLegacyWithMetrics(compiler, context,
                    "SELECT sum(id) FROM auto_ps");
            Assert.assertEquals(1L, autoFixed.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
        });
    }

    @Test
    public void testSharedPagePoolUnderTightMemoryLimitRecoversCleanly() throws Exception {
        // Use 4 workers so multi-driver bounded execution exercises SharedPagePool's budget()==0
        // policy under query_limit without cross-driver spare hoarding or spurious OOM.
        runParallelWal(4, (engine, compiler, context) -> {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 2_000);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 16_384);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "lz4_raw");

            engine.execute("""
                    CREATE TABLE mem_pool_pq (
                        ts TIMESTAMP,
                        id INT,
                        url VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET
                    """, context);
            engine.execute("""
                    INSERT INTO mem_pool_pq
                    SELECT
                        ('2024-07-01'::TIMESTAMP + (x / 2000) * 86_400_000_000L + (x % 2000) * 10_000L)::TIMESTAMP,
                        x::INT,
                        rpad('https://mem.example.com/google/' || x::VARCHAR || '/', 120, 'm')
                    FROM long_sequence(16_000)
                    """, context);
            drainWalQueue(engine);

            final String sql = "SELECT count(), sum(id) FROM mem_pool_pq WHERE url LIKE '%google%'";
            final String expected = executeToString(compiler, context, sql, QueryEngine.LEGACY);

            // 1. Multi-driver execution under a tight-but-viable per-query memory limit (2 MiB across 4 workers)
            // MUST succeed with exact legacy output and zero spurious OOM or leaked bytes.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L * 1024 * 1024);
            try {
                final String actual = executeToString(compiler, context, sql, QueryEngine.BATCH);
                TestUtils.assertEquals("4-worker bounded 2 MiB query must match legacy exactly", expected, actual);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }

            // 2. Truly impossible per-query memory limit (4 KiB) MUST fail with a clean memory-limit
            // CairoException, leaving zero leaked bytes and the table completely usable afterward.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4 * 1024L);
            final QueryEngine prev = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory f = compiler.compile(sql, context).getRecordCursorFactory()) {
                boolean threwOom = false;
                try (RecordCursor cur = f.getCursor(context)) {
                    while (cur.hasNext()) {
                        // drain
                    }
                } catch (CairoException e) {
                    Assert.assertTrue("expected memory limit error, got: " + e.getMessage(),
                            e.isOutOfMemory() || (e.getMessage() != null && e.getMessage().contains("memory limit")));
                    threwOom = true;
                }
                Assert.assertTrue("expected OOM under 4 KiB query memory limit", threwOom);
            } finally {
                context.setQueryEngine(prev);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }

            // 3. Subsequent unbounded query must still succeed and match legacy bit-for-bit.
            assertMatchesLegacy(compiler, context, sql);
        });
    }

    @Test
    public void testWarmMultiPartitionIntervalFiltersAndFewRgIntraRgSlicing() throws Exception {
        runParallelWal(4, (engine, compiler, context) -> {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 2_000);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 8_192);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "lz4_raw");

            // 1. Multi-partition warm FORMAT PARQUET table (10 days) queried repeatedly with narrow and
            // cross-partition timestamp interval filters (exercises TableScan.canClaimOpenLocalFrame interval guard).
            engine.execute("""
                    CREATE TABLE iv_pq (
                        ts TIMESTAMP,
                        k INT,
                        url VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET
                    """, context);
            engine.execute("""
                    INSERT INTO iv_pq
                    SELECT
                        ('2024-08-01'::TIMESTAMP + (x / 1000) * 86_400_000_000L + (x % 1000) * 60_000_000L)::TIMESTAMP,
                        (x % 17)::INT,
                        CASE WHEN x % 4 = 0 THEN 'https://google.com/iv/' || x::VARCHAR ELSE 'https://other.org/' || x::VARCHAR END
                    FROM long_sequence(10_000)
                    """, context);
            drainWalQueue(engine);

            // Warm all partitions first, then run warm interval-filtered queries twice each (fwd + bwd).
            assertMatchesLegacy(compiler, context, "SELECT count(), sum(k) FROM iv_pq");
            for (int pass = 0; pass < 2; pass++) {
                assertMatchesLegacy(compiler, context,
                        "SELECT count(), sum(k) FROM iv_pq WHERE ts BETWEEN '2024-08-02T02:00:00Z' AND '2024-08-05T04:00:00Z'");
                assertMatchesLegacy(compiler, context,
                        "SELECT count(), sum(k) FROM iv_pq WHERE ts BETWEEN '2024-08-03T01:00:00Z' AND '2024-08-03T05:00:00Z' AND url LIKE '%google%'");
                assertMatchesLegacy(compiler, context,
                        "SELECT ts, k, url FROM iv_pq WHERE ts >= '2024-08-04T00:00:00Z' AND ts < '2024-08-07T00:00:00Z' ORDER BY ts DESC LIMIT 20");
            }

            // 2. Single-partition few-RG table (2 RGs < 4 * 2 = 8) where unfiltered intra-RG slicing can activate;
            // verify warm repeated scans produce exact legacy results without holding MorselScheduler lock.
            engine.execute("""
                    CREATE TABLE few_rg_pq (
                        ts TIMESTAMP,
                        id INT,
                        url VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL FORMAT PARQUET
                    """, context);
            engine.execute("""
                    INSERT INTO few_rg_pq
                    SELECT
                        ('2024-09-01'::TIMESTAMP + x * 10_000L)::TIMESTAMP,
                        x::INT,
                        rpad('https://slice.example.com/' || (CASE WHEN x % 5 = 0 THEN 'google/' ELSE 'other/' END) || x::VARCHAR, 96, 's')
                    FROM long_sequence(4_000)
                    """, context);
            drainWalQueue(engine);

            for (int pass = 0; pass < 2; pass++) {
                assertMatchesLegacy(compiler, context, "SELECT count(), sum(id) FROM few_rg_pq WHERE url LIKE '%google%'");
                assertMatchesLegacy(compiler, context, "SELECT id, url FROM few_rg_pq ORDER BY ts DESC LIMIT 15");
            }
        });
    }

    private static String executeToString(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            QueryEngine engineMode
    ) throws Exception {
        final StringSink out = new StringSink();
        final QueryEngine prev = context.getQueryEngine();
        try {
            context.setQueryEngine(engineMode);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                printCursor(factory, context, out);
            }
            return out.toString();
        } finally {
            context.setQueryEngine(prev);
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
                // Re-execute compiled factory to verify clean renew() state.
                printCursor(factory, context, batchOut2);
            }
            TestUtils.assertEquals(sql + " (run 1)", legacyOut, batchOut1);
            TestUtils.assertEquals(sql + " (run 2)", legacyOut, batchOut2);
            return metrics;
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private void runParallelWal(int workers, CustomisableRunnable runnable) throws Exception {
        final String isolatedRoot = temp.newFolder().getAbsolutePath();
        final CairoConfiguration isolatedConfig = new CairoConfigurationWrapper(configuration) {
            @Override
            public String getDbRoot() {
                return isolatedRoot;
            }

            @Override
            public CharSequence getSqlCopyInputRoot() {
                return isolatedRoot;
            }
        };
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("pq-mmap-wal", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(
                    pool,
                    (engine, compiler, context) -> {
                        engine.getBatchTestHooks().setSmallDataShared(true);
                        withQueryEngine(QueryEngine.LEGACY, context, () -> runnable.run(engine, compiler, context));
                    },
                    isolatedConfig,
                    LOG
            );
        });
    }

    private static void printCursor(RecordCursorFactory factory, SqlExecutionContext context, StringSink sink) throws Exception {
        sink.clear();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(factory.getMetadata(), sink);
            while (cursor.hasNext()) {
                CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink);
            }
        }
    }
}
