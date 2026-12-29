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
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.engine.table.parquet.ParquetEncoding;
import io.questdb.std.FilesFacade;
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
            // Adaptive RLE_DICTIONARY activates on low-card DEFAULT columns + explicit RLE_DICTIONARY + SYMBOL:
            ParquetTestUtils.assertColumnsUseDictionaryEncoding(pqPath, ff, 1, 2, 3, 4, 5, 6, 7, 8, 15, 16);

            // High-card / skewed / >16-val BYTE / explicit PLAIN / explicit DLBA / designated ts / BOOLEAN stay non-dict:
            ParquetTestUtils.assertColumnsDoNotUseDictionaryEncoding(pqPath, ff, 0, 9, 10, 11, 12, 13, 14, 17);
            ParquetTestUtils.assertColumnsUseEncoding(pqPath, ff, ParquetEncoding.ENCODING_DELTA_BINARY_PACKED, 0);
            ParquetTestUtils.assertColumnsUseEncoding(pqPath, ff, ParquetEncoding.ENCODING_PLAIN, 9, 11, 12, 13);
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
                            // Multi-conjunct unconsumed filters (high-selectivity + selective)
                            "adv_engine_id <> 0 AND is_refresh = 0",
                            "adv_engine_id <> 0 AND region_id = 229",
                            "is_refresh = 0 AND search_phrase <> '' AND region_id IN (10, 20, 229)",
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
