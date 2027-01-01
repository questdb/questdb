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
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.test.griffin.CustomisableRunnable;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;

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
            final String expectedLike = "count\tsum\n480\t5542800\n";
            final String expectedGroup = """
                    k\tc
                    1\t344
                    3\t343
                    5\t342
                    """;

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

            assertBatchResult(compiler, context, "SELECT count(), sum(v) FROM conc_pq WHERE url LIKE '%google%'", "count\tsum\n500\t7522990\n");
            assertBatchResult(
                    compiler,
                    context,
                    "SELECT k, count() c FROM conc_pq GROUP BY k ORDER BY k",
                    """
                            k\tc
                            0\t343
                            1\t344
                            2\t344
                            3\t363
                            4\t342
                            5\t342
                            6\t342
                            """
            );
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

                final String[] plainExpected = computeVarcharPredicateExpectations(false);
                final String[] dictExpected = computeVarcharPredicateExpectations(true);

                for (String mode : new String[]{"mmap", "io"}) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                    for (String col : new String[]{"v_dlba", "v_default", "v_dict", "s_plain"}) {
                        final String[] exp = "v_dict".equals(col) ? dictExpected : plainExpected;
                        // LIKE '%substr%'
                        assertBatchResult(compiler, context,
                                "SELECT count(), sum(id) FROM " + tbl + " WHERE " + col + " LIKE '%google%'", exp[0]);
                        // NOT LIKE '%substr%' (NULL handling!)
                        assertBatchResult(compiler, context,
                                "SELECT count(), sum(id) FROM " + tbl + " WHERE " + col + " NOT LIKE '%google%'", exp[1]);
                        // ILIKE '%SUBSTR%' (case-folding + non-ASCII)
                        assertBatchResult(compiler, context,
                                "SELECT count(), sum(id) FROM " + tbl + " WHERE " + col + " ILIKE '%GOOGLE%'", exp[2]);
                        // Multi-contains OR chain (Teddy multi-needle SIMD)
                        assertBatchResult(compiler, context,
                                "SELECT count(), sum(id) FROM " + tbl + " WHERE " + col + " LIKE '%google%' OR " + col + " LIKE '%yandex%'", exp[3]);
                        // Regex multi-literal alternation
                        assertBatchResult(compiler, context,
                                "SELECT count(), sum(id) FROM " + tbl + " WHERE " + col + " ~ 'google|yandex'", exp[4]);
                        // Regex class-run prefilter [0-9]{6}
                        assertBatchResult(compiler, context,
                                "SELECT count(), sum(id) FROM " + tbl + " WHERE " + col + " ~ '[0-9]{6}'", exp[5]);
                        // Regex single literal + wildcard
                        assertBatchResult(compiler, context,
                                "SELECT count(), sum(id) FROM " + tbl + " WHERE " + col + " ~ 'pre_match.*suf_regex'", exp[6]);
                        // Filtered subset (Sel::Rows dense & sparse) + ORDER BY + LIMIT
                        assertBatchResult(compiler, context,
                                "SELECT id, " + col + " FROM " + tbl + " WHERE id % 2 = 0 AND " + col + " LIKE '%google%' ORDER BY id DESC LIMIT 15",
                                "id\t" + col + '\n' + exp[7]);
                        // CTE + UNION context
                        assertBatchResult(compiler, context,
                                "WITH hits AS (SELECT id FROM " + tbl + " WHERE " + col + " LIKE '%google%') " +
                                        "SELECT count() FROM (SELECT id FROM hits UNION ALL SELECT id FROM " + tbl + " WHERE " + col + " LIKE '%yandex%')",
                                exp[8]);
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

            final long totalCount;
            long sumVal = 0;
            long sumAdded = 42L;
            long googleCount = 0;
            final long[] grpCounts = new long[11];
            final String[] grpMinUrl = new String[11];
            final String[] grpMaxUrl = new String[11];
            final List<long[]> allRows = new ArrayList<>();
            final List<long[]> grp5Rows = new ArrayList<>();
            for (int d = 0; d < 120; d++) {
                final long dayTs = baseTs + d * 86_400_000_000L;
                final int rowsInDay = d == 0 ? 1 : (d % 17 == 0 ? 3 : 40);
                for (int i = 0; i < rowsInDay; i++) {
                    final long ts = dayTs + i * 1_000_000L;
                    final int grp = (d + i) % 11;
                    final long val = d * 100L + i;
                    sumVal += val;
                    grpCounts[grp]++;
                    if (i % 4 != 0) {
                        final String u = (i % 3 == 0 ? "https://google.com/p/" : "https://site.org/p/") + d + '/' + i;
                        if (u.contains("google")) {
                            googleCount++;
                        }
                        if (grpMinUrl[grp] == null || u.compareTo(grpMinUrl[grp]) < 0) {
                            grpMinUrl[grp] = u;
                        }
                        if (grpMaxUrl[grp] == null || u.compareTo(grpMaxUrl[grp]) > 0) {
                            grpMaxUrl[grp] = u;
                        }
                    }
                    allRows.add(new long[]{ts, grp, val, Long.MIN_VALUE});
                    if (grp == 5) {
                        grp5Rows.add(new long[]{ts, grp, val});
                    }
                }
            }
            {
                final long ts = baseTs + 120L * 86_400_000_000L;
                sumVal += 999_999L;
                grpCounts[5]++;
                googleCount++;
                final String u = "https://google.com/tail";
                if (grpMinUrl[5] == null || u.compareTo(grpMinUrl[5]) < 0) {
                    grpMinUrl[5] = u;
                }
                if (grpMaxUrl[5] == null || u.compareTo(grpMaxUrl[5]) > 0) {
                    grpMaxUrl[5] = u;
                }
                allRows.add(new long[]{ts, 5, 999_999L, 42L});
                grp5Rows.add(new long[]{ts, 5, 999_999L});
            }
            totalCount = allRows.size();

            final String expectedTotals = "count\tsum\tsum1\n" + totalCount + '\t' + sumVal + '\t' + sumAdded + '\n';
            final StringSink expectedGrp = new StringSink();
            expectedGrp.put("grp\tc\tmin\tmax\n");
            for (int g = 0; g < 11; g++) {
                expectedGrp.put(g).put('\t').put(grpCounts[g]).put('\t').put(grpMinUrl[g]).put('\t').put(grpMaxUrl[g]).put('\n');
            }
            final String expectedAllNull = "count\n" + totalCount + '\n';
            final String expectedNotNull = "count\n0\n";
            final String expectedGoogle = "count\n" + googleCount + '\n';
            final StringSink expectedDesc25 = new StringSink();
            expectedDesc25.put("ts\tgrp\tval\tadded_col\n");
            for (int i = allRows.size() - 1; i >= allRows.size() - 25; i--) {
                final long[] r = allRows.get(i);
                MicrosFormatUtils.appendDateTimeUSec(expectedDesc25, r[0]);
                expectedDesc25.put('\t').put(r[1]).put('\t').put(r[2]).put('\t').put(r[3]).put('\n');
            }
            final StringSink expectedGrp5Last10 = new StringSink();
            expectedGrp5Last10.put("ts\tgrp\tval\n");
            for (int i = grp5Rows.size() - 10; i < grp5Rows.size(); i++) {
                final long[] r = grp5Rows.get(i);
                MicrosFormatUtils.appendDateTimeUSec(expectedGrp5Last10, r[0]);
                expectedGrp5Last10.put('\t').put(r[1]).put('\t').put(r[2]).put('\n');
            }

            for (String mode : new String[]{"mmap", "io", "direct_io"}) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                // Execute each query twice in a row to cover both cold open and warm cached reuse.
                for (int pass = 0; pass < 2; pass++) {
                    assertBatchResult(compiler, context, "SELECT count(), sum(val), sum(added_col) FROM mp120", expectedTotals);
                    assertBatchResult(compiler, context, "SELECT grp, count() c, min(url), max(url) FROM mp120 GROUP BY grp ORDER BY grp", expectedGrp);
                    assertBatchResult(compiler, context, "SELECT count() FROM mp120 WHERE all_null_v IS NULL", expectedAllNull);
                    assertBatchResult(compiler, context, "SELECT count() FROM mp120 WHERE all_null_v IS NOT NULL", expectedNotNull);
                    assertBatchResult(compiler, context, "SELECT count() FROM mp120 WHERE url LIKE '%google%'", expectedGoogle);
                    assertBatchResult(compiler, context, "SELECT ts, grp, val, added_col FROM mp120 ORDER BY ts DESC LIMIT 25", expectedDesc25);
                    assertBatchResult(compiler, context, "SELECT ts, grp, val FROM mp120 WHERE grp = 5 ORDER BY ts ASC LIMIT -10", expectedGrp5Last10);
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
                assertBatchResult(
                        compiler,
                        context,
                        "SELECT sym, count(), sum(k) FROM inv_pq GROUP BY sym ORDER BY sym",
                        """
                                sym\tcount\tsum
                                alpha\t2\t4
                                beta\t1\t2
                                gamma\t1\t4
                                """
                );
                assertBatchResult(
                        compiler,
                        context,
                        "SELECT count() FROM inv_pq WHERE sym = 'alpha' AND txt LIKE '%google%'",
                        "count\n2\n"
                );
            }

            // 1. O3 commit into existing Parquet partition 2024-05-01 (rewrites data.parquet + _pm).
            engine.execute("""
                    INSERT INTO inv_pq VALUES
                        ('2024-05-01T01:30:00.000000Z', 'alpha', 10, 'https://google.com/o3')
                    """, context);
            drainWalQueue(engine);
            final String expectedAfterO3 = """
                    ts\tsym\tk\ttxt
                    2024-05-01T01:00:00.000000Z\talpha\t1\thttps://google.com/1
                    2024-05-01T01:30:00.000000Z\talpha\t10\thttps://google.com/o3
                    2024-05-01T02:00:00.000000Z\tbeta\t2\thttps://example.org/2
                    2024-05-02T01:00:00.000000Z\talpha\t3\thttps://google.com/3
                    2024-05-03T01:00:00.000000Z\tgamma\t4\thttps://example.org/4
                    """;
            assertBatchResult(compiler, context, "SELECT ts, sym, k, txt FROM inv_pq ORDER BY ts", expectedAfterO3);

            // 2. Convert a Parquet partition TO NATIVE and back TO PARQUET (mixed native + parquet!).
            engine.execute("ALTER TABLE inv_pq CONVERT PARTITION TO NATIVE LIST '2024-05-02'", context);
            drainWalQueue(engine);
            assertBatchResult(compiler, context, "SELECT ts, sym, k, txt FROM inv_pq ORDER BY ts", expectedAfterO3);
            assertBatchResult(compiler, context, "SELECT count() FROM inv_pq WHERE txt LIKE '%google%'", "count\n3\n");

            engine.execute("ALTER TABLE inv_pq CONVERT PARTITION TO PARQUET LIST '2024-05-02'", context);
            drainWalQueue(engine);
            assertBatchResult(compiler, context, "SELECT ts, sym, k, txt FROM inv_pq ORDER BY ts", expectedAfterO3);

            // 3. ALTER TABLE ADD COLUMN, ALTER COLUMN TYPE, DROP COLUMN.
            engine.execute("ALTER TABLE inv_pq ADD COLUMN extra INT", context);
            engine.execute("INSERT INTO inv_pq VALUES ('2024-05-04T01:00:00.000000Z', 'delta', 5, 'https://google.com/5', 77)", context);
            drainWalQueue(engine);
            assertBatchResult(
                    compiler,
                    context,
                    "SELECT ts, sym, k, extra FROM inv_pq ORDER BY ts",
                    """
                            ts\tsym\tk\textra
                            2024-05-01T01:00:00.000000Z\talpha\t1\tnull
                            2024-05-01T01:30:00.000000Z\talpha\t10\tnull
                            2024-05-01T02:00:00.000000Z\tbeta\t2\tnull
                            2024-05-02T01:00:00.000000Z\talpha\t3\tnull
                            2024-05-03T01:00:00.000000Z\tgamma\t4\tnull
                            2024-05-04T01:00:00.000000Z\tdelta\t5\t77
                            """
            );

            engine.execute("ALTER TABLE inv_pq ALTER COLUMN k TYPE LONG", context);
            drainWalQueue(engine);
            assertBatchResult(
                    compiler,
                    context,
                    "SELECT ts, k, extra FROM inv_pq ORDER BY ts",
                    """
                            ts\tk\textra
                            2024-05-01T01:00:00.000000Z\t1\tnull
                            2024-05-01T01:30:00.000000Z\t10\tnull
                            2024-05-01T02:00:00.000000Z\t2\tnull
                            2024-05-02T01:00:00.000000Z\t3\tnull
                            2024-05-03T01:00:00.000000Z\t4\tnull
                            2024-05-04T01:00:00.000000Z\t5\t77
                            """
            );

            engine.execute("ALTER TABLE inv_pq DROP COLUMN extra", context);
            drainWalQueue(engine);
            assertBatchResult(
                    compiler,
                    context,
                    "SELECT ts, sym, k, txt FROM inv_pq ORDER BY ts",
                    expectedAfterO3 + "2024-05-04T01:00:00.000000Z\tdelta\t5\thttps://google.com/5\n"
            );

            // 4. DROP PARTITION.
            engine.execute("ALTER TABLE inv_pq DROP PARTITION LIST '2024-05-01'", context);
            drainWalQueue(engine);
            assertBatchResult(
                    compiler,
                    context,
                    "SELECT ts, sym, k, txt FROM inv_pq ORDER BY ts",
                    """
                            ts\tsym\tk\ttxt
                            2024-05-02T01:00:00.000000Z\talpha\t3\thttps://google.com/3
                            2024-05-03T01:00:00.000000Z\tgamma\t4\thttps://example.org/4
                            2024-05-04T01:00:00.000000Z\tdelta\t5\thttps://google.com/5
                            """
            );

            // 5. TRUNCATE TABLE and repopulate.
            engine.execute("TRUNCATE TABLE inv_pq", context);
            drainWalQueue(engine);
            assertBatchResult(compiler, context, "SELECT count() FROM inv_pq", "count\n0\n");

            engine.execute("INSERT INTO inv_pq VALUES ('2024-06-01T00:00:00.000000Z', 'post', 99, 'https://google.com/post')", context);
            drainWalQueue(engine);
            assertBatchResult(
                    compiler,
                    context,
                    "SELECT ts, sym, k, txt FROM inv_pq ORDER BY ts",
                    """
                            ts\tsym\tk\ttxt
                            2024-06-01T00:00:00.000000Z\tpost\t99\thttps://google.com/post
                            """
            );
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

        // 3. End-to-end FORMAT PARQUET WAL table: default (0) activates 256 KiB varlen/ARRAY pages
        // and 32_768-row (~256 KiB for LONG) primitive pages, whereas explicit 1 MiB keeps fixed-width
        // and ARRAY in a single page and produces ~4x fewer varlen pages.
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

            final PlanAnalysis autoUrl = assertBatchResultWithMetrics(compiler, context,
                    "SELECT count() FROM auto_ps WHERE url LIKE '%item/42/%'", "count\n1\n");
            final PlanAnalysis explicitUrl = assertBatchResultWithMetrics(compiler, context,
                    "SELECT count() FROM explicit_1m_ps WHERE url LIKE '%item/42/%'", "count\n1\n");
            final long autoUrlPages = autoUrl.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES)
                    + autoUrl.getMetric(PlanAnalysis.Metric.DICTIONARY_PAGES);
            final long explicitUrlPages = explicitUrl.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES)
                    + explicitUrl.getMetric(PlanAnalysis.Metric.DICTIONARY_PAGES);
            Assert.assertTrue(
                    "expected adaptive default (0 -> 256 KiB) to emit ~4x more varlen pages than explicit 1 MiB [auto="
                            + autoUrlPages + ", explicit1m=" + explicitUrlPages + ']',
                    autoUrlPages >= 16 && explicitUrlPages <= 8 && autoUrlPages >= explicitUrlPages * 2
            );

            // ARRAY column (1D DOUBLE[], 50_000 rows): rows_per_group_page uses varlen_max_page_size / 8
            // = 32_768 rows/page under adaptive default (0 -> 256 KiB -> ceil(50_000 / 32_768) = 2 pages)
            // vs 131_072 rows/page under explicit 1 MiB (1 page).
            final PlanAnalysis autoArr = assertBatchResultWithMetrics(compiler, context,
                    "SELECT count(), sum(array_sum(arr)) FROM auto_ps", "count\tsum\n50000\t5.0004E9\n");
            final PlanAnalysis explicitArr = assertBatchResultWithMetrics(compiler, context,
                    "SELECT count(), sum(array_sum(arr)) FROM explicit_1m_ps", "count\tsum\n50000\t5.0004E9\n");
            Assert.assertEquals(2L, autoArr.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
            Assert.assertEquals(1L, explicitArr.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));

            // Fixed-width LONG column (50_000 rows): default 0 splits at DEFAULT_PRIMITIVE_PAGE_ROWS = 32_768
            // (ceil(50_000 / 32_768) = 2 pages), whereas explicit 1 MiB keeps all 50_000 * 8B = 400 KiB in 1 page.
            final PlanAnalysis autoFixed = assertBatchResultWithMetrics(compiler, context,
                    "SELECT sum(id) FROM auto_ps", "sum\n1250025000\n");
            final PlanAnalysis explicitFixed = assertBatchResultWithMetrics(compiler, context,
                    "SELECT sum(id) FROM explicit_1m_ps", "sum\n1250025000\n");
            Assert.assertEquals(2L, autoFixed.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
            Assert.assertEquals(1L, explicitFixed.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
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
            final String expected = "count\tsum\n16000\t128008000\n";

            // 1. Multi-driver execution under a tight-but-viable per-query memory limit (2 MiB across 4 workers)
            // MUST succeed with exact expected output and zero spurious OOM or leaked bytes.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L * 1024 * 1024);
            try {
                final String actual = executeBatchToString(compiler, context, sql);
                TestUtils.assertEquals("4-worker bounded 2 MiB query must match expected output", expected, actual);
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

            // 3. Subsequent unbounded query must still succeed and match expected output bit-for-bit.
            assertBatchResult(compiler, context, sql, expected);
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

            final StringSink expectedIvDesc = new StringSink();
            expectedIvDesc.put("ts\tk\turl\n");
            final long augBase = MicrosFormatUtils.parseTimestamp("2024-08-01T00:00:00.000000Z");
            for (int x = 5_999; x >= 5_980; x--) {
                final long ts = augBase + (x / 1_000L) * 86_400_000_000L + (x % 1_000L) * 60_000_000L;
                MicrosFormatUtils.appendDateTimeUSec(expectedIvDesc, ts);
                expectedIvDesc.put('\t').put(x % 17).put('\t')
                        .put(x % 4 == 0 ? "https://google.com/iv/" : "https://other.org/").put(x).put('\n');
            }

            // Warm all partitions first, then run warm interval-filtered queries twice each (fwd + bwd).
            assertBatchResult(compiler, context, "SELECT count(), sum(k) FROM iv_pq", "count\tsum\n10000\t79978\n");
            for (int pass = 0; pass < 2; pass++) {
                assertBatchResult(compiler, context,
                        "SELECT count(), sum(k) FROM iv_pq WHERE ts BETWEEN '2024-08-02T02:00:00Z' AND '2024-08-05T04:00:00Z'",
                        "count\tsum\n3121\t24947\n");
                assertBatchResult(compiler, context,
                        "SELECT count(), sum(k) FROM iv_pq WHERE ts BETWEEN '2024-08-03T01:00:00Z' AND '2024-08-03T05:00:00Z' AND url LIKE '%google%'",
                        "count\tsum\n61\t482\n");
                assertBatchResult(compiler, context,
                        "SELECT ts, k, url FROM iv_pq WHERE ts >= '2024-08-04T00:00:00Z' AND ts < '2024-08-07T00:00:00Z' ORDER BY ts DESC LIMIT 20",
                        expectedIvDesc);
            }

            // 2. Single-partition few-RG table (2 RGs < 4 * 2 = 8) where unfiltered intra-RG slicing can activate;
            // verify warm repeated scans produce exact expected results without holding MorselScheduler lock.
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

            final StringSink expectedFewDesc = new StringSink();
            expectedFewDesc.put("id\turl\n");
            for (int x = 4_000; x > 4_000 - 15; x--) {
                final String base = "https://slice.example.com/" + (x % 5 == 0 ? "google/" : "other/") + x;
                expectedFewDesc.put(x).put('\t').put(base);
                for (int p = base.length(); p < 96; p++) {
                    expectedFewDesc.put('s');
                }
                expectedFewDesc.put('\n');
            }
            for (int pass = 0; pass < 2; pass++) {
                assertBatchResult(compiler, context, "SELECT count(), sum(id) FROM few_rg_pq WHERE url LIKE '%google%'", "count\tsum\n800\t1602000\n");
                assertBatchResult(compiler, context, "SELECT id, url FROM few_rg_pq ORDER BY ts DESC LIMIT 15", expectedFewDesc);
            }
        });
    }

    private static String[] computeVarcharPredicateExpectations(boolean isDict) {
        final Pattern reAlt = Pattern.compile("google|yandex");
        final Pattern reDigits6 = Pattern.compile("[0-9]{6}");
        final Pattern rePreSuf = Pattern.compile("pre_match.*suf_regex");
        long[] cnt = new long[7];
        long[] sum = new long[7];
        long yandexOnlyCnt = 0;
        final List<String> top15Lines = new ArrayList<>(15);
        for (int i = 2_499; i >= 0; i--) {
            final String val;
            if (i % 29 == 0) {
                val = null;
            } else if (i % 31 == 0) {
                val = "";
            } else if (isDict) {
                if (i % 5 == 0) {
                    val = "dict_google_entry";
                } else if (i % 5 == 1) {
                    val = "DICT_GOOGLE_UPPER";
                } else {
                    val = "dict_plain_" + (i % 13);
                }
            } else {
                val = switch (i % 9) {
                    case 0 -> "https://search.google.com/alpha/" + i + "/end_payload_padding_xyz";
                    case 1 -> "https://SEARCH.GOOGLE.COM/BETA/" + i + "/UPPER_CASE_PAYLOAD_XYZ";
                    case 2 -> "https://news.yandex.ru/article/" + i + "/multi_needle_test_xyz";
                    case 3 -> "order_987654_seq_" + i + "_class_run_payload_abcdef";
                    case 4 -> "café_google_🚀_utf8_" + i + "_multi_byte_payload";
                    case 5 -> "pre_match_middle_" + i + "_suf_regex_test_payload";
                    default -> "https://plain.example.org/p/" + i + "/ordinary_content_padding";
                };
            }
            if (val != null) {
                final boolean hasGoogle = val.contains("google");
                final boolean hasYandex = val.contains("yandex");
                // 2 identical days (d = 0 and d = 1)
                if (hasGoogle) {
                    cnt[0] += 2;
                    sum[0] += 2L * i;
                    if (i % 2 == 0) {
                        for (int d = 0; d < 2 && top15Lines.size() < 15; d++) {
                            top15Lines.add(i + "\t" + val + '\n');
                        }
                    }
                } else {
                    cnt[1] += 2;
                    sum[1] += 2L * i;
                }
                if (val.toLowerCase(Locale.ROOT).contains("google")) {
                    cnt[2] += 2;
                    sum[2] += 2L * i;
                }
                if (hasGoogle || hasYandex) {
                    cnt[3] += 2;
                    sum[3] += 2L * i;
                }
                if (reAlt.matcher(val).find()) {
                    cnt[4] += 2;
                    sum[4] += 2L * i;
                }
                if (reDigits6.matcher(val).find()) {
                    cnt[5] += 2;
                    sum[5] += 2L * i;
                }
                if (rePreSuf.matcher(val).find()) {
                    cnt[6] += 2;
                    sum[6] += 2L * i;
                }
                if (hasYandex) {
                    yandexOnlyCnt += 2;
                }
            } else {
                // QuestDB evaluates NULL NOT LIKE '%google%' as true.
                cnt[1] += 2;
                sum[1] += 2L * i;
            }
        }
        final String[] out = new String[9];
        for (int q = 0; q < 7; q++) {
            out[q] = "count\tsum\n" + cnt[q] + '\t' + (cnt[q] == 0 ? "null" : sum[q]) + '\n';
        }
        final StringBuilder top15 = new StringBuilder();
        for (String line : top15Lines) {
            top15.append(line);
        }
        out[7] = top15.toString();
        out[8] = "count\n" + (cnt[0] + yandexOnlyCnt) + '\n';
        return out;
    }

    private static String executeBatchToString(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws Exception {
        final StringSink out = new StringSink();
        final QueryEngine prev = context.getQueryEngine();
        try {
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                printCursor(factory, context, out);
            }
            return out.toString();
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static void assertBatchResult(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            CharSequence expected
    ) throws Exception {
        assertBatchResultWithMetrics(compiler, context, sql, expected);
    }

    private static PlanAnalysis assertBatchResultWithMetrics(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            CharSequence expected
    ) throws Exception {
        final StringSink batchOut1 = new StringSink();
        final StringSink batchOut2 = new StringSink();
        final QueryEngine prev = context.getQueryEngine();
        try {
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
            TestUtils.assertEquals(sql + " (run 1)", expected, batchOut1);
            TestUtils.assertEquals(sql + " (run 2)", expected, batchOut2);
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
                        withQueryEngine(QueryEngine.BATCH, context, () -> runnable.run(engine, compiler, context));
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
