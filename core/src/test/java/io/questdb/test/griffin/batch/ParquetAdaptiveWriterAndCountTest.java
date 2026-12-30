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
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.engine.table.parquet.ParquetEncoding;
import io.questdb.griffin.engine.table.parquet.ParquetFileDecoder;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.ParquetTestUtils;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.stream.Stream;

import static io.questdb.cairo.TableUtils.PARQUET_PARTITION_NAME;

/**
 * End-to-end integration tests for:
 * <ul>
 *     <li>Whole-row-group adaptive {@code RLE_DICTIONARY} selection on {@code DEFAULT}-encoded columns
 *     and strict obedience to explicit {@code PARQUET(...)} overrides.</li>
 *     <li>Byte-accurate {@code ByteArray} page sizing (256 KiB default varlen target) and multi-page
 *     {@code RLE_DICTIONARY} {@code ColumnIndex}/{@code OffsetIndex} pruning.</li>
 *     <li>Non-resting unconsumed dictionary filters and zero-decode {@code COUNT(*)} execution on
 *     high-selectivity ClickBench-style predicates across multiple row groups.</li>
 * </ul>
 */
public class ParquetAdaptiveWriterAndCountTest extends AbstractBatchEngineTest {

    @Override
    @Before
    public void setUp() {
        super.setUp();
        inputRoot = root;
    }

    @Test
    public void testAdaptiveDeltaAndByteStreamSplitAcrossReadModesVersionsAndPaths() throws Exception {
        for (int pqVersion : new int[]{1, 2}) {
            for (String readMode : new String[]{"mmap", "io", "direct_io"}) {
                runParallel(2, (engine, compiler, context) -> {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, readMode);
                    setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_VERSION, pqVersion);
                    setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 2_000);
                    setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 4_096);
                    setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "lz4_raw");

                    final String tbl = "adapt_dbss_v" + pqVersion + "_" + readMode;
                    engine.execute("CREATE TABLE " + tbl + " ("
                            + "ts TIMESTAMP, "
                            + "mono_id LONG, "
                            + "mono_int INT, "
                            + "rand_long LONG, "
                            + "smooth_dbl DOUBLE, "
                            + "smooth_flt FLOAT, "
                            + "rand_dbl DOUBLE, "
                            + "uncomp_dbl DOUBLE PARQUET(default, UNCOMPRESSED), "
                            + "ovr_plain_id LONG PARQUET(PLAIN), "
                            + "ovr_plain_dbl DOUBLE PARQUET(PLAIN), "
                            + "ovr_bss_rand_dbl DOUBLE PARQUET(BYTE_STREAM_SPLIT), "
                            + "all_null_long LONG, "
                            + "all_null_dbl DOUBLE, "
                            + "pre_epoch_ts TIMESTAMP"
                            + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);

                    engine.execute("INSERT INTO " + tbl + " "
                            + "SELECT "
                            + "  ('2024-07-01'::TIMESTAMP + (x - 1) * 500_000L)::TIMESTAMP, "
                            + "  CASE WHEN x % 13 = 0 THEN NULL ELSE 1_000_000L + x * 7L END, "
                            + "  CASE WHEN x % 2 = 0 THEN NULL ELSE (-5_000 + x * 3)::INT END, "
                            + "  rnd_long(-9_000_000_000_000_000L, 9_000_000_000_000_000L, 0), "
                            + "  CASE WHEN x = 1 THEN -0.0 WHEN x = 2 THEN 0.0 WHEN x % 11 = 0 THEN NULL ELSE 1000.0 + x * 0.00125 END, "
                            + "  CASE WHEN x = 1 THEN -0.0::FLOAT WHEN x % 9 = 0 THEN NULL ELSE (50.0 + x * 0.01)::FLOAT END, "
                            + "  rnd_double(0) * 1e12 - 5e11, "
                            + "  1000.0 + x * 0.00125, "
                            + "  1_000_000L + x * 7L, "
                            + "  1000.0 + x * 0.00125, "
                            + "  rnd_double(0) * 1e9, "
                            + "  NULL::LONG, "
                            + "  NULL::DOUBLE, "
                            + "  ('1969-12-31T23:50:00.000000Z'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP "
                            + "FROM long_sequence(6_000)", context);
                    engine.execute("INSERT INTO " + tbl + " VALUES ('2024-07-02T00:00:00.000000Z', 1, 1, 1, 1.0, 1.0, 1.0, 1.0, 1, 1.0, 1.0, NULL, NULL, '1970-01-01T00:00:00.000000Z')", context);
                    engine.execute("ALTER TABLE " + tbl + " CONVERT PARTITION TO PARQUET LIST '2024-07-01'", context);

                    final String pqPath = findParquetFile(engine, tbl).toString();
                    final FilesFacade ff = engine.getConfiguration().getFilesFacade();

                    // Verify adaptive DELTA_BINARY_PACKED on ts(0), mono_id(1), mono_int(2), pre_epoch_ts(13).
                    ParquetTestUtils.assertColumnsUseEncoding(pqPath, ff, ParquetEncoding.ENCODING_DELTA_BINARY_PACKED, 0, 1, 2, 13);
                    // Verify adaptive BYTE_STREAM_SPLIT on smooth_dbl(4), smooth_flt(5) + explicit override ovr_bss_rand_dbl(10).
                    ParquetTestUtils.assertColumnsUseEncoding(pqPath, ff, ParquetEncoding.ENCODING_BYTE_STREAM_SPLIT, 4, 5, 10);
                    // Verify PLAIN on random cols (3, 6), per-column UNCOMPRESSED (7), explicit PLAIN overrides (8, 9), all-NULL (11, 12).
                    ParquetTestUtils.assertColumnsUseEncoding(pqPath, ff, ParquetEncoding.ENCODING_PLAIN, 3, 6, 7, 8, 9, 11, 12);

                    // Full scan + aggregates + NULL counts.
                    assertMatchesLegacyWithMetrics(
                            compiler, context,
                            "SELECT count(), count(mono_id), sum(mono_id), count(mono_int), sum(mono_int), "
                                    + "sum(rand_long), count(smooth_dbl), round(sum(smooth_dbl), 4), "
                                    + "count(smooth_flt), round(sum(smooth_flt), 2), count(rand_dbl), "
                                    + "count(uncomp_dbl), sum(ovr_plain_id), count(ovr_plain_dbl), "
                                    + "count(ovr_bss_rand_dbl), count(all_null_long), count(all_null_dbl), "
                                    + "min(pre_epoch_ts), max(pre_epoch_ts) "
                                    + "FROM " + tbl + " WHERE ts IN '2024-07-01'"
                    );

                    // ScanPrefilter + selective filter over DELTA_BINARY_PACKED & BYTE_STREAM_SPLIT.
                    assertMatchesLegacyWithMetrics(
                            compiler, context,
                            "SELECT count(), sum(mono_id), round(sum(smooth_dbl), 4), round(sum(smooth_flt), 2) "
                                    + "FROM " + tbl + " WHERE ts IN '2024-07-01' AND mono_int > 5000 AND smooth_dbl < 1005.0"
                    );

                    // Top-K late materialization (DecodeWindows) pulling BSS & Delta columns on surviving rows.
                    assertMatchesLegacyWithMetrics(
                            compiler, context,
                            "SELECT ts, mono_id, smooth_dbl, smooth_flt, pre_epoch_ts "
                                    + "FROM " + tbl + " WHERE ts IN '2024-07-01' AND mono_id IS NOT NULL "
                                    + "ORDER BY rand_dbl DESC LIMIT 15"
                    );

                    // Sliced row group boundaries (mid-RG0 through mid-RG2).
                    assertMatchesLegacyWithMetrics(
                            compiler, context,
                            "SELECT count(), sum(mono_int), round(sum(smooth_dbl), 4) "
                                    + "FROM " + tbl
                                    + " WHERE ts BETWEEN '2024-07-01T00:10:00.000000Z' AND '2024-07-01T00:40:00.000000Z'"
                    );

                    // Column-type conversion on DELTA_BINARY_PACKED (INT -> FLOAT, LONG -> DOUBLE) & BYTE_STREAM_SPLIT (FLOAT -> DOUBLE).
                    engine.execute("ALTER TABLE " + tbl + " ALTER COLUMN mono_int TYPE FLOAT", context);
                    engine.execute("ALTER TABLE " + tbl + " ALTER COLUMN mono_id TYPE DOUBLE", context);
                    engine.execute("ALTER TABLE " + tbl + " ALTER COLUMN smooth_flt TYPE DOUBLE", context);
                    assertMatchesLegacyWithMetrics(
                            compiler, context,
                            "SELECT count(mono_int), round(sum(mono_int), 1), count(mono_id), round(sum(mono_id), 1), "
                                    + "count(smooth_flt), round(sum(smooth_flt), 2) "
                                    + "FROM " + tbl + " WHERE ts IN '2024-07-01'"
                    );
                });
            }
        }
    }

    @Test
    public void testAdaptiveDictionaryEncodingsPageSizingAndExplicitOverrides() throws Exception {
        runParallel(2, (engine, compiler, context) -> {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
            // 0 leaves data_page_size unset (None in Rust), exercising the 256 KiB default varlen target.
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 0);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "lz4_raw");

            engine.execute("""
                    CREATE TABLE adaptive_mix (
                        ts TIMESTAMP,
                        adv_engine_id BYTE,
                        is_refresh BYTE,
                        event_date SHORT,
                        region_id INT,
                        counter_id INT,
                        tenant_id LONG,
                        search_phrase VARCHAR,
                        tag STRING,
                        watch_id LONG,
                        url VARCHAR,
                        skewed_id INT,
                        wide_byte BYTE,
                        forced_plain_int INT PARQUET(PLAIN),
                        forced_dlba_vc VARCHAR PARQUET(DELTA_LENGTH_BYTE_ARRAY),
                        forced_dict_int INT PARQUET(RLE_DICTIONARY),
                        sym SYMBOL,
                        flag BOOLEAN
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", context);

            engine.execute("""
                    INSERT INTO adaptive_mix
                    SELECT
                        ('2024-03-01'::TIMESTAMP + x * 500_000L)::TIMESTAMP,
                        CASE WHEN x % 12 = 0 THEN 0::BYTE ELSE ((x % 14) + 1)::BYTE END,
                        CASE WHEN x % 20 = 0 THEN 1::BYTE ELSE 0::BYTE END,
                        (15_887 + (x % 15))::SHORT,
                        (x % 250)::INT,
                        (x % 500)::INT,
                        (x % 64),
                        CASE WHEN x % 10 = 0 THEN NULL WHEN x % 10 = 1 THEN '' ELSE 'phrase_ü_' || (x % 500) END,
                        CASE WHEN x % 7 = 0 THEN NULL ELSE 'tag_' || (x % 32) END,
                        x * 2_654_435_761L,
                        rpad('https://news.example.com/articles/' || x::VARCHAR || '/detail?utm_source=bench', 95, 'x'),
                        CASE WHEN x <= 10_000 THEN 42::INT ELSE x::INT END,
                        ((x % 200) - 100)::BYTE,
                        (x % 2)::INT,
                        CASE WHEN x % 2 = 0 THEN 'alpha' ELSE 'beta' END,
                        (x % 4_000)::INT,
                        'S' || (x % 16),
                        (x % 3 = 0)
                    FROM long_sequence(100_000)""", context);
            engine.execute("INSERT INTO adaptive_mix VALUES ('2024-03-02T00:00:00.000000Z', 0, 0, 15887, 0, 0, 0, 'tail', 'tail', 0, 'https://tail', 0, 0, 0, 'alpha', 0, 'S0', false)", context);
            engine.execute("ALTER TABLE adaptive_mix CONVERT PARTITION TO PARQUET LIST '2024-03-01'", context);

            final String pqPath = findParquetFile(engine, "adaptive_mix").toString();
            final FilesFacade ff = engine.getConfiguration().getFilesFacade();

            // Column indexes:
            // 0:ts, 1:adv_engine_id, 2:is_refresh, 3:event_date, 4:region_id, 5:counter_id, 6:tenant_id,
            // 7:search_phrase, 8:tag, 9:watch_id, 10:url, 11:skewed_id, 12:wide_byte,
            // 13:forced_plain_int, 14:forced_dlba_vc, 15:forced_dict_int, 16:sym, 17:flag
            //
            // Adaptive RLE_DICTIONARY activates on low-card DEFAULT columns (including wide_byte,
            // since Parquet stores BYTE as 4-byte INT32) + explicit RLE_DICTIONARY + SYMBOL:
            ParquetTestUtils.assertColumnsUseDictionaryEncoding(pqPath, ff, 1, 2, 3, 4, 5, 6, 7, 8, 12, 15, 16);

            // High-card / skewed / explicit PLAIN / explicit DLBA / designated ts / BOOLEAN stay non-dict:
            ParquetTestUtils.assertColumnsDoNotUseDictionaryEncoding(pqPath, ff, 0, 9, 10, 11, 13, 14, 17);
            // Designated ts, constant-stride watch_id, and mostly-monotonic skewed_id adaptively select DELTA_BINARY_PACKED:
            ParquetTestUtils.assertColumnsUseEncoding(pqPath, ff, ParquetEncoding.ENCODING_DELTA_BINARY_PACKED, 0, 9, 11);
            // Explicit PLAIN stays PLAIN:
            ParquetTestUtils.assertColumnsUseEncoding(pqPath, ff, ParquetEncoding.ENCODING_PLAIN, 13);
            ParquetTestUtils.assertColumnsUseEncoding(pqPath, ff, ParquetEncoding.ENCODING_DELTA_LENGTH_BYTE_ARRAY, 10, 14);

            // Verify exact BATCH vs LEGACY round-trip across all columns.
            assertMatchesLegacyWithMetrics(
                    compiler,
                    context,
                    "SELECT count(), sum(adv_engine_id), sum(is_refresh), sum(event_date), sum(region_id), "
                            + "sum(counter_id), sum(tenant_id), count(search_phrase), count(tag), "
                            + "sum(watch_id), max(length(url)), sum(skewed_id), sum(wide_byte), "
                            + "sum(forced_plain_int), count(forced_dlba_vc), sum(forced_dict_int), count(sym) "
                            + "FROM adaptive_mix WHERE ts IN '2024-03-01'"
            );

            // Byte-accurate 256 KiB varlen page sizing on 100K x 95B URL emits ~35 pages (~2,700 rows/page).
            // Scanning url alone decompresses >= 30 pages; Top-K single-row fetch skips almost all of them.
            final PlanAnalysis fullUrlEv = assertMatchesLegacyWithMetrics(
                    compiler,
                    context,
                    "SELECT max(length(url)) FROM adaptive_mix WHERE ts IN '2024-03-01'"
            );
            final long fullUrlPages = fullUrlEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
            Assert.assertTrue("expected byte-accurate multi-page url column (>= 30 pages), got " + fullUrlPages,
                    fullUrlPages >= 30);

            // Multi-page RLE_DICTIONARY (100K rows / 20K rows per dict data page = 5 pages):
            // scanning a dict column without dictionary filter decompresses multiple data pages.
            final PlanAnalysis fullDictEv = assertMatchesLegacyWithMetrics(
                    compiler,
                    context,
                    "SELECT sum(region_id) FROM adaptive_mix WHERE ts IN '2024-03-01'"
            );
            Assert.assertTrue("expected multi-page RLE_DICTIONARY data pages (>= 5), got "
                            + fullDictEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES),
                    fullDictEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES) >= 5);

            // Q23-style Top-K late fetch on 100K-row byte-accurate URL column skips almost all URL pages.
            final PlanAnalysis topKUrlEv = assertMatchesLegacyWithMetrics(
                    compiler,
                    context,
                    "SELECT ts, adv_engine_id, region_id, url FROM adaptive_mix "
                            + "WHERE ts IN '2024-03-01' AND region_id = 123 AND counter_id = 123 "
                            + "ORDER BY watch_id DESC LIMIT 5"
            );
            Assert.assertTrue("expected Top-K late fetch to decompress far fewer pages than full URL scan [topK="
                            + topKUrlEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES) + ", fullUrl=" + fullUrlPages + ']',
                    topKUrlEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES) < fullUrlPages);

            // Explicit data_page_size = 1 MiB is strictly respected on varlen ByteArray columns (~10 pages on 9.5 MiB URL).
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 1_048_576);
            engine.execute("CREATE TABLE explicit_1m_url AS ("
                    + "SELECT ('2024-03-01'::TIMESTAMP + x * 500_000L)::TIMESTAMP ts, "
                    + "rpad('https://news.example.com/articles/' || x::VARCHAR || '/detail?utm_source=bench', 95, 'x') url "
                    + "FROM long_sequence(100_000)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("INSERT INTO explicit_1m_url VALUES ('2024-03-02T00:00:00.000000Z', 'tail')", context);
            engine.execute("ALTER TABLE explicit_1m_url CONVERT PARTITION TO PARQUET LIST '2024-03-01'", context);
            final PlanAnalysis explicit1mEv = assertMatchesLegacyWithMetrics(
                    compiler,
                    context,
                    "SELECT max(length(url)) FROM explicit_1m_url WHERE ts IN '2024-03-01'"
            );
            final long explicit1mPages = explicit1mEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
            Assert.assertTrue("expected explicit 1 MiB varlen page size to emit 9..13 pages on 9.5 MiB URL, got " + explicit1mPages,
                    explicit1mPages >= 9 && explicit1mPages <= 13);
        });
    }

    @Test
    public void testUnconsumedHighSelectivityDictFilterNeverRestsAndDirectCountZeroDecode() throws Exception {
        for (String readMode : new String[]{"mmap", "io"}) {
            for (int workers : new int[]{1, 4}) {
                runParallel(workers, (engine, compiler, context) -> {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, readMode);
                    // 8 row groups x 15,000 rows = 120,000 rows: enough RGs that WORTHWHILE=4 resting would
                    // have put high-selectivity filters to sleep across trailing RGs if resting were not suppressed.
                    setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 15_000);
                    setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 0);
                    setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "lz4_raw");

                    final String tbl = "hits_" + readMode + "_" + workers;
                    engine.execute("CREATE TABLE " + tbl + " ("
                            + "ts TIMESTAMP, "
                            + "adv_engine_id BYTE, "
                            + "is_refresh BYTE, "
                            + "region_id INT, "
                            + "counter_id INT, "
                            + "search_phrase VARCHAR, "
                            + "url VARCHAR"
                            + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);

                    engine.execute("INSERT INTO " + tbl + " "
                            + "SELECT ('2024-04-01'::TIMESTAMP + x * 500_000L)::TIMESTAMP, "
                            // 92% non-zero (AdvEngineID <> 0 drops only ~8% — below WORTHWHILE=4 threshold!)
                            + "  CASE WHEN x % 13 = 0 THEN 0::BYTE ELSE ((x % 14) + 1)::BYTE END, "
                            // 95% zero (IsRefresh = 0 drops only 5%!)
                            + "  CASE WHEN x % 20 = 0 THEN 1::BYTE ELSE 0::BYTE END, "
                            + "  (x % 250)::INT, "
                            + "  (x % 500)::INT, "
                            // 75% non-empty, 10% empty string, 15% NULL
                            + "  CASE WHEN x % 20 IN (0, 1, 2) THEN NULL WHEN x % 10 = 3 THEN '' ELSE 'kw_' || (x % 400) END, "
                            + "  rpad('https://clickbench.example.org/p/' || x::VARCHAR, 95, 'a') "
                            + "FROM long_sequence(120_000)", context);
                    engine.execute("INSERT INTO " + tbl + " VALUES ('2024-04-02T00:00:00.000000Z', 0, 0, 0, 0, '', 'tail')", context);
                    engine.execute("ALTER TABLE " + tbl + " CONVERT PARTITION TO PARQUET LIST '2024-04-01'", context);

                    final Path pqFile = findParquetFile(engine, tbl);
                    final FilesFacade ff = engine.getConfiguration().getFilesFacade();
                    ParquetTestUtils.assertColumnsUseDictionaryEncoding(pqFile.toString(), ff, 1, 2, 3, 4, 5);
                    ParquetTestUtils.assertColumnsDoNotUseDictionaryEncoding(pqFile.toString(), ff, 0, 6);

                    final String relPath = Path.of(root).relativize(pqFile).toString().replace('\\', '/');
                    final String[] sources = {
                            tbl + " WHERE ts IN '2024-04-01' AND ",
                            "read_parquet('" + relPath + "') WHERE "
                    };
                    final String[] countPredicates = {
                            // Q01-like high-selectivity single-column unconsumed filters (92%, 95%, 75%)
                            "adv_engine_id <> 0",
                            "is_refresh = 0",
                            "search_phrase <> ''",
                            // Multi-conjunct unconsumed filters (high-selectivity + selective with left = 1_410 > search_phrase dict size 301)
                            "adv_engine_id <> 0 AND is_refresh = 0",
                            "adv_engine_id <> 0 AND region_id = 229",
                            "is_refresh = 0 AND search_phrase <> '' AND region_id < 25",
                            // Edge cases: dictionary-decided empty intersection (inside RG min/max),
                            // all-matching result, NULL checks.
                            "is_refresh = 1 AND region_id = 1",
                            "is_refresh >= 0",
                            "search_phrase IS NULL",
                            "search_phrase IS NOT NULL"
                    };

                    for (String src : sources) {
                        // Out-of-range empty predicate: row-group min/max prunes all RGs (0 pages, 0 morsels).
                        final PlanAnalysis rgPrunedEv = assertMatchesLegacyWithMetrics(
                                compiler, context, "SELECT COUNT(*) FROM " + src + "adv_engine_id = 99"
                        );
                        Assert.assertEquals(0, rgPrunedEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
                        Assert.assertEquals(0, rgPrunedEv.getMetric(PlanAnalysis.Metric.DICTIONARY_LISTED_MORSELS));

                        for (String pred : countPredicates) {
                            final String sql = "SELECT COUNT(*) FROM " + src + pred;
                            final PlanAnalysis metrics = assertMatchesLegacyWithMetrics(compiler, context, sql);
                            Assert.assertEquals(
                                    "decided dict COUNT(*) must decompress 0 data pages [" + readMode + ", w=" + workers + "]: " + sql,
                                    0,
                                    metrics.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES)
                            );
                            Assert.assertTrue(
                                    "expected dictionary-decided morsels > 0 [" + readMode + ", w=" + workers + "]: " + sql,
                                    metrics.getMetric(PlanAnalysis.Metric.DICTIONARY_DECIDED_MORSELS) > 0
                            );
                            Assert.assertEquals(
                                    "unconsumed decided dict COUNT(*) must not build row lists [" + readMode + ", w=" + workers + "]: " + sql,
                                    0,
                                    metrics.getMetric(PlanAnalysis.Metric.DICTIONARY_LISTED_MORSELS)
                            );
                        }

                        // When static fixed-first predicate ordering shrinks surviving rows per RG below search_phrase's
                        // dictionary cardinality (120 < 301), DictionaryFilter's cost guard (dict.num_values > left)
                        // intentionally hands search_phrase to packed decode while preserving exact COUNT(*) parity.
                        final PlanAnalysis costGuardedEv = assertMatchesLegacyWithMetrics(
                                compiler,
                                context,
                                "SELECT COUNT(*) FROM " + src + "is_refresh = 0 AND search_phrase <> '' AND region_id IN (10, 20, 229)"
                        );
                        Assert.assertEquals(
                                "cost-guarded search_phrase must not decide morsels [" + readMode + ", w=" + workers + "]",
                                0,
                                costGuardedEv.getMetric(PlanAnalysis.Metric.DICTIONARY_DECIDED_MORSELS)
                        );
                        Assert.assertTrue(
                                "expected packed-row listing after fixed-column dict filtering [" + readMode + ", w=" + workers + "]",
                                costGuardedEv.getMetric(PlanAnalysis.Metric.DICTIONARY_LISTED_MORSELS) > 0
                        );

                        // Q36/Q41-style GROUP BY on adaptively dictionary-encoded columns with unconsumed filter.
                        final PlanAnalysis groupByFixedEv = assertMatchesLegacyWithMetrics(
                                compiler,
                                context,
                                "SELECT region_id, COUNT(*) n FROM " + src + "adv_engine_id <> 0 GROUP BY region_id ORDER BY n DESC, region_id LIMIT 10"
                        );
                        Assert.assertTrue(
                                "expected dictionary pages used on GROUP BY with unconsumed filter [" + readMode + "]",
                                groupByFixedEv.getMetric(PlanAnalysis.Metric.DICTIONARY_PAGES) > 0
                        );

                        final PlanAnalysis groupByVarlenEv = assertMatchesLegacyWithMetrics(
                                compiler,
                                context,
                                "SELECT search_phrase, COUNT(*) n FROM " + src + "search_phrase <> '' GROUP BY search_phrase ORDER BY n DESC, search_phrase LIMIT 10"
                        );
                        Assert.assertTrue(
                                "expected dictionary pages used on varlen GROUP BY [" + readMode + "]",
                                groupByVarlenEv.getMetric(PlanAnalysis.Metric.DICTIONARY_PAGES) > 0
                        );
                    }
                });
            }
        }
    }

    @Test
    public void testDecidedCountIntervalClippedLimitProjectionAndMixedPlainDictRuntimeFilter() throws Exception {
        for (String readMode : new String[]{"mmap", "io"}) {
            for (int workers : new int[]{1, 4}) {
                runParallel(workers, (engine, compiler, context) -> {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, readMode);
                    setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 10_000);
                    setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 0);
                    setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "lz4_raw");

                    // 40,000 rows in 4 row groups of 10,000 rows (1s spacing = 40,000 seconds).
                    final String tbl = "decided_edge_" + readMode + "_" + workers;
                    engine.execute("CREATE TABLE " + tbl + " ("
                            + "ts TIMESTAMP, "
                            + "adv_engine_id BYTE, "
                            + "is_refresh BYTE, "
                            + "region_id INT"
                            + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
                    engine.execute("INSERT INTO " + tbl + " "
                            + "SELECT ('2024-05-01'::TIMESTAMP + (x - 1) * 1_000_000L)::TIMESTAMP, "
                            + "  CASE WHEN x % 11 = 0 THEN 0::BYTE ELSE ((x % 14) + 1)::BYTE END, "
                            + "  CASE WHEN x % 20 = 0 THEN 1::BYTE ELSE 0::BYTE END, "
                            + "  (x % 200)::INT "
                            + "FROM long_sequence(40_000)", context);
                    engine.execute("INSERT INTO " + tbl + " VALUES ('2024-05-02T00:00:00.000000Z', 0, 0, 0)", context);
                    engine.execute("ALTER TABLE " + tbl + " CONVERT PARTITION TO PARQUET LIST '2024-05-01'", context);

                    // (a) Interval-clipped / sliced boundary row groups: starts mid-RG0 (row 3_456) and ends
                    //     mid-RG3 (row 36_789), verifying isDecidedCount honors partial RG slices cleanly.
                    final String clippedSql = "SELECT COUNT(*) FROM " + tbl
                            + " WHERE ts BETWEEN '2024-05-01T00:57:36.000000Z' AND '2024-05-01T10:13:09.000000Z'"
                            + " AND adv_engine_id <> 0";
                    final PlanAnalysis clippedEv = assertMatchesLegacyWithMetrics(compiler, context, clippedSql);
                    Assert.assertEquals("interval-clipped decided dict COUNT(*) must decompress 0 data pages",
                            0, clippedEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
                    Assert.assertTrue("expected dictionary-decided morsels > 0 on interval-clipped COUNT(*)",
                            clippedEv.getMetric(PlanAnalysis.Metric.DICTIONARY_DECIDED_MORSELS) > 0);
                    Assert.assertEquals("interval-clipped decided dict COUNT(*) must not build row lists",
                            0, clippedEv.getMetric(PlanAnalysis.Metric.DICTIONARY_LISTED_MORSELS));

                    // (b) Zero-column non-aggregate constant projection + LIMIT (narrowed batchRows):
                    for (int limit : new int[]{10, 2_500}) {
                        final String limitSql = "SELECT 1 FROM " + tbl
                                + " WHERE ts IN '2024-05-01' AND adv_engine_id <> 0 LIMIT " + limit;
                        final PlanAnalysis limitEv = assertMatchesLegacyWithMetrics(compiler, context, limitSql);
                        Assert.assertEquals("decided dict SELECT 1 LIMIT " + limit + " must decompress 0 data pages",
                                0, limitEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
                        Assert.assertTrue("expected dictionary-decided morsels > 0 on SELECT 1 LIMIT " + limit,
                                limitEv.getMetric(PlanAnalysis.Metric.DICTIONARY_DECIDED_MORSELS) > 0);
                        Assert.assertEquals("decided dict SELECT 1 LIMIT " + limit + " must not build row lists",
                                0, limitEv.getMetric(PlanAnalysis.Metric.DICTIONARY_LISTED_MORSELS));
                    }

                    // (c) Mixed RLE_DICTIONARY + PLAIN row groups with DynamicFilterOperator (hash join runtime
                    //     filter) + COUNT(*): 16 row groups of 4,000 rows so even with 4 workers and async IO
                    //     prefetch each driver claims multiple RGs after DynamicFilterOperator attaches dictionaries.
                    //     Even RGs encode k as RLE_DICTIONARY; odd RGs encode k as PLAIN.
                    setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4_000);
                    final String probe = "mix_probe_" + readMode + "_" + workers;
                    final String build = "mix_build_" + readMode + "_" + workers;
                    engine.execute("CREATE TABLE " + probe + " ("
                            + "ts TIMESTAMP, "
                            + "k INT, "
                            + "payload VARCHAR"
                            + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
                    engine.execute("INSERT INTO " + probe + " "
                            + "SELECT ('2024-06-01'::TIMESTAMP + (x - 1) * 1_000_000L)::TIMESTAMP, "
                            + "  CASE WHEN (((x - 1) / 4_000) % 2) = 0 THEN (x % 64)::INT ELSE (100_000 + x)::INT END, "
                            + "  rpad('p_' || x::VARCHAR, 64, 'x') "
                            + "FROM long_sequence(64_000)", context);
                    engine.execute("INSERT INTO " + probe + " VALUES ('2024-06-02T00:00:00.000000Z', -1, 'tail')", context);
                    engine.execute("ALTER TABLE " + probe + " CONVERT PARTITION TO PARQUET LIST '2024-06-01'", context);

                    engine.execute("CREATE TABLE " + build + " AS ("
                            + "SELECT CASE WHEN x <= 8 THEN (x * 4)::INT ELSE (104_000 + x * 200)::INT END k "
                            + "FROM long_sequence(24))", context);

                    // Verify mixed encoding in the same partition: even RGs use RLE_DICTIONARY, odd RGs use PLAIN.
                    final Path mixPq = findParquetFile(engine, probe);
                    final FilesFacade mixFf = engine.getConfiguration().getFilesFacade();
                    assertRowGroupDictEncoding(
                            mixPq.toString(), mixFf, 1,
                            true, false, true, false, true, false, true, false,
                            true, false, true, false, true, false, true, false
                    );

                    // Runtime-filter hash join over mixed RLE_DICTIONARY + PLAIN row groups (both COUNT(*) and with payload).
                    final String rfJoinCountSql = "SELECT /*+ leading(p b) runtime_filter */ COUNT(*) cnt "
                            + "FROM " + probe + " p JOIN " + build + " b ON p.k = b.k "
                            + "WHERE p.ts IN '2024-06-01'";
                    assertMatchesLegacyWithMetrics(compiler, context, rfJoinCountSql);

                    final String rfJoinPayloadSql = "SELECT /*+ leading(p b) runtime_filter */ COUNT(*) cnt, MAX(length(p.payload)) max_len "
                            + "FROM " + probe + " p JOIN " + build + " b ON p.k = b.k "
                            + "WHERE p.ts IN '2024-06-01'";
                    final PlanAnalysis rfJoinPayloadEv = assertMatchesLegacyWithMetrics(compiler, context, rfJoinPayloadSql);
                    Assert.assertTrue("expected dictionary-dropped rows > 0 on mixed PLAIN+DICT runtime-filter join",
                            rfJoinPayloadEv.getMetric(PlanAnalysis.Metric.DICTIONARY_DROPPED_ROWS) > 0);
                    Assert.assertTrue("expected dictionary-decided morsels > 0 on mixed PLAIN+DICT runtime-filter join",
                            rfJoinPayloadEv.getMetric(PlanAnalysis.Metric.DICTIONARY_DECIDED_MORSELS) > 0);

                    // Mixed RLE_DICTIONARY (even RGs) + PLAIN (odd RGs) with WHERE predicate + COUNT(*):
                    // alternates between isDecidedCount (dict RGs) and PLAIN late-filter sampling (PLAIN RGs).
                    final String mixedWhereSql = "SELECT COUNT(*) cnt FROM " + probe
                            + " WHERE ts IN '2024-06-01' AND k IN (4, 8, 12, 105_000, 121_000, 137_000, 153_000)";
                    final PlanAnalysis mixedWhereEv = assertMatchesLegacyWithMetrics(compiler, context, mixedWhereSql);
                    Assert.assertTrue("expected dictionary-decided morsels > 0 on mixed PLAIN+DICT COUNT(*)",
                            mixedWhereEv.getMetric(PlanAnalysis.Metric.DICTIONARY_DECIDED_MORSELS) > 0);
                    Assert.assertEquals("mixed PLAIN+DICT COUNT(*) must not build row lists on dict RGs",
                            0, mixedWhereEv.getMetric(PlanAnalysis.Metric.DICTIONARY_LISTED_MORSELS));
                });
            }
        }
    }

    @Test
    public void testAdaptiveTextDictUrlsRunsAndSmallInts() throws Exception {
        assertMemoryLeak(() -> {
            final String pad80 = "https://example.com/analytics/clickbench/path/segment/alpha/beta/gamma/url_";
            final String pad560 = pad80.repeat(7);
            execute("CREATE TABLE p150_m2_src AS ("
                    + "SELECT "
                    + "  timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L) ts, "
                    + "  ('" + pad80 + "' || (x % 700))::VARCHAR url700, "
                    + "  ('" + pad560 + "' || (x % 1200))::VARCHAR text600, "
                    + "  ('" + pad80 + "' || ((x - 1) / 60))::VARCHAR run60, "
                    + "  rnd_int(-100, 100, 0)::BYTE b_col, "
                    + "  rnd_short(0, 1000) s_col, "
                    + "  ('" + pad80 + "' || x)::VARCHAR uniq_url "
                    + "FROM long_sequence(50_000)"
                    + ") TIMESTAMP(ts) PARTITION BY YEAR");
            execute("INSERT INTO p150_m2_src VALUES ('2025-01-01T00:00:00.000000Z', 'tail', 'tail', 'tail', 0, 0, 'tail')");
            execute("ALTER TABLE p150_m2_src CONVERT PARTITION TO PARQUET LIST '2024'");

            final Path parquetFile = findParquetFile(engine, "p150_m2_src");
            // col 1 = url700, col 2 = text600, col 3 = run60, col 4 = b_col, col 5 = s_col, col 6 = uniq_url
            assertRowGroupDictEncoding(parquetFile.toString(), configuration.getFilesFacade(), 1, true);
            assertRowGroupDictEncoding(parquetFile.toString(), configuration.getFilesFacade(), 2, true);
            assertRowGroupDictEncoding(parquetFile.toString(), configuration.getFilesFacade(), 3, true);
            assertRowGroupDictEncoding(parquetFile.toString(), configuration.getFilesFacade(), 4, true);
            assertRowGroupDictEncoding(parquetFile.toString(), configuration.getFilesFacade(), 5, true);
            assertRowGroupDictEncoding(parquetFile.toString(), configuration.getFilesFacade(), 6, false);

            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                assertMatchesLegacyWithMetrics(compiler, sqlExecutionContext,
                        "SELECT count(), max(length(url700)), sum(b_col), sum(s_col) FROM p150_m2_src WHERE url700 LIKE '%99%'");
                assertMatchesLegacyWithMetrics(compiler, sqlExecutionContext,
                        "SELECT count() FROM p150_m2_src WHERE run60 LIKE '%42%'");
                assertMatchesLegacyWithMetrics(compiler, sqlExecutionContext,
                        "SELECT count() FROM p150_m2_src WHERE text600 LIKE '%1199%'");
            }
        });
    }

    private static void assertRowGroupDictEncoding(String parquetFilePath, FilesFacade ff, int colIdx, boolean... expectedDict) {
        long fd = -1;
        long addr = 0;
        long fileSize = 0;
        try (io.questdb.std.str.Path path = new io.questdb.std.str.Path(); ParquetFileDecoder decoder = new ParquetFileDecoder()) {
            path.of(parquetFilePath).$();
            fd = TableUtils.openRO(ff, path.$(), LOG);
            fileSize = ff.length(fd);
            addr = TableUtils.mapRO(ff, fd, fileSize, MemoryTag.MMAP_PARQUET_PARTITION_DECODER);
            decoder.of(addr, fileSize, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
            Assert.assertEquals("row group count", expectedDict.length, decoder.metadata().getRowGroupCount());
            for (int rg = 0; rg < expectedDict.length; rg++) {
                Assert.assertEquals(
                        "RG " + rg + " col " + colIdx + " RLE_DICTIONARY",
                        expectedDict[rg],
                        decoder.rowGroupColumnHasEncoding(rg, colIdx, ParquetEncoding.ENCODING_RLE_DICTIONARY)
                );
            }
        } finally {
            if (addr != 0) {
                ff.munmap(addr, fileSize, MemoryTag.MMAP_PARQUET_PARTITION_DECODER);
            }
            if (fd != -1) {
                ff.close(fd);
            }
        }
    }

    @Test
    public void testAutoAdaptiveCompressionAndHighEntropyShortCircuit() throws Exception {
        for (int pqVersion : new int[]{1, 2}) {
            runParallel(2, (engine, compiler, context) -> {
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_VERSION, pqVersion);
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 10_000);
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 0);
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_MIN_COMPRESSION_RATIO, "1.2");
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "auto");

                final String autoTbl = "auto_comp_v" + pqVersion;
                final String lz4Tbl = "lz4_comp_v" + pqVersion;
                final String ddlTemplate = """
                        CREATE TABLE %s (
                            ts TIMESTAMP,
                            url VARCHAR,
                            small_vc VARCHAR,
                            sym SYMBOL,
                            smooth_dbl DOUBLE,
                            smooth_flt FLOAT,
                            rand_long LONG,
                            ovr_lz4_url VARCHAR PARQUET(default, LZ4_RAW),
                            ovr_uncomp_dbl DOUBLE PARQUET(default, UNCOMPRESSED)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""";

                engine.execute(String.format(ddlTemplate, autoTbl), context);
                engine.execute(String.format(ddlTemplate, lz4Tbl), context);

                final String insertTemplate = """
                        INSERT INTO %s
                        SELECT
                            ('2024-09-01'::TIMESTAMP + (x - 1) * 500_000L)::TIMESTAMP,
                            CASE WHEN x % 19 = 0 THEN NULL
                                 ELSE 'https://news.example.com/articles/2026/' || (x % 37) || '/item_' || x || '?utm_source=bench&ref=olap_wide_payload'
                            END,
                            'k' || (x % 16),
                            'SYM_' || (x % 32),
                            1000.0 + x * 0.00125,
                            (50.0 + x * 0.01)::FLOAT,
                            rnd_long(-9_000_000_000_000_000L, 9_000_000_000_000_000L, 0),
                            'https://news.example.com/articles/2026/' || (x % 37) || '/item_' || x || '?utm_source=bench&ref=olap_wide_payload',
                            1000.0 + x * 0.00125
                        FROM long_sequence(10_000)""";

                engine.execute(insertTemplate.replace("%s", autoTbl), context);
                engine.execute("INSERT INTO " + autoTbl + " VALUES ('2024-09-02T00:00:00.000000Z', 'tail', 'k0', 'SYM_0', 1.0, 1.0, 1, 'tail', 1.0)", context);
                engine.execute("ALTER TABLE " + autoTbl + " CONVERT PARTITION TO PARQUET LIST '2024-09-01'", context);

                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "lz4_raw");
                engine.execute(insertTemplate.replace("%s", lz4Tbl), context);
                engine.execute("INSERT INTO " + lz4Tbl + " VALUES ('2024-09-02T00:00:00.000000Z', 'tail', 'k0', 'SYM_0', 1.0, 1.0, 1, 'tail', 1.0)", context);
                engine.execute("ALTER TABLE " + lz4Tbl + " CONVERT PARTITION TO PARQUET LIST '2024-09-01'", context);

                final Path autoPath = findParquetFile(engine, autoTbl);
                final Path lz4Path = findParquetFile(engine, lz4Tbl);
                final FilesFacade ff = engine.getConfiguration().getFilesFacade();

                // AUTO uses ZSTD(1) on wide VARCHAR `url`, producing a meaningfully smaller file than LZ4_RAW.
                final long autoSize = Files.size(autoPath);
                final long lz4Size = Files.size(lz4Path);
                Assert.assertTrue(
                        "AUTO parquet (" + autoSize + "B) must be smaller than LZ4_RAW (" + lz4Size + "B) on wide VARCHAR (v" + pqVersion + ")",
                        autoSize < lz4Size
                );

                // BYTE_STREAM_SPLIT must still activate on smooth floats/doubles under AUTO,
                // while per-column UNCOMPRESSED override keeps PLAIN.
                ParquetTestUtils.assertColumnsUseEncoding(autoPath.toString(), ff, ParquetEncoding.ENCODING_BYTE_STREAM_SPLIT, 4, 5);
                ParquetTestUtils.assertColumnsUseEncoding(autoPath.toString(), ff, ParquetEncoding.ENCODING_PLAIN, 6, 8);
                ParquetTestUtils.assertColumnsUseEncoding(autoPath.toString(), ff, ParquetEncoding.ENCODING_DELTA_BINARY_PACKED, 0);

                // Full scan, filtered scan, and Top-K parity between BATCH and LEGACY engines.
                assertMatchesLegacyWithMetrics(
                        compiler, context,
                        "SELECT count(), count(url), min(url), max(url), count(small_vc), " +
                                "round(sum(smooth_dbl), 4), round(sum(smooth_flt::DOUBLE), 2), min(smooth_flt), max(smooth_flt), sum(rand_long), " +
                                "count(ovr_lz4_url), round(sum(ovr_uncomp_dbl), 4) " +
                                "FROM " + autoTbl + " WHERE ts IN '2024-09-01'"
                );
                assertMatchesLegacyWithMetrics(
                        compiler, context,
                        "SELECT ts, url, sym, smooth_dbl FROM " + autoTbl +
                                " WHERE ts IN '2024-09-01' AND sym = 'SYM_7' AND url IS NOT NULL ORDER BY smooth_dbl DESC LIMIT 10"
                );
            });
        }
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

    private static Path findParquetFile(CairoEngine engine, String tableName) throws Exception {
        final TableToken token = engine.verifyTableName(tableName);
        final Path tableDir = Path.of(root, token.getDirName());
        try (Stream<Path> walk = Files.walk(tableDir)) {
            return walk.filter(p -> p.getFileName().toString().equals(PARQUET_PARTITION_NAME))
                    .findFirst()
                    .orElseThrow();
        }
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
