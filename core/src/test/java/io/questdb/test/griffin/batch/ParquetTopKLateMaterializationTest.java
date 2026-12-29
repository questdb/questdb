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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.engine.table.ParquetRowGroupFilter;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * Verifies Parquet Top-K late materialization, partial column retention across computed projections,
 * metadata-only IS NULL / IS NOT NULL dictionary filter proofs, dynamic Top-K Bar row-group pruning,
 * and brief-scan mmap lookahead suppression across direct read_parquet() files and native Parquet partitions.
 */
public class ParquetTopKLateMaterializationTest extends AbstractBatchEngineTest {

    private static String createWideTableSql(String name, int rows, boolean isMonotonicTime) {
        final StringBuilder sb = new StringBuilder();
        sb.append("CREATE TABLE ").append(name).append(" AS (SELECT ");
        if (isMonotonicTime) {
            // Broadly ascending EventTime across row groups (ClickBench hits.parquet distribution)
            // with per-row jitter so rows are not strictly presorted.
            sb.append("(1_372_636_800L + (x / 100) * 1000L + ((x * 37L) % 97L)) EventTime, ");
        } else {
            // Shuffled EventTime across all row groups so Top-K bar cannot skip trailing row groups.
            sb.append("(((x * 2_654_435_761L) % 1_000_000_000L) + 1_372_636_800L) EventTime, ");
        }
        sb.append("(15_887 + (x % 15))::SHORT EventDate, ");
        sb.append("CASE WHEN x % 50 = 0 THEN 'https://www.google.com/search?q=' || x::VARCHAR ")
                .append("ELSE 'https://example.org/page/' || x::VARCHAR END::VARCHAR URL, ");
        sb.append("CASE WHEN x % 5 = 0 THEN NULL WHEN x % 10 = 1 THEN '' ")
                .append("ELSE 'phrase_' || (x % 1000)::VARCHAR END::VARCHAR SearchPhrase");
        for (int i = 0; i < 26; i++) {
            if (i % 2 == 0) {
                sb.append(", rpad('payload_").append(i).append("_' || x::VARCHAR, 200, 'x')::VARCHAR p").append(i);
            } else {
                sb.append(", (x + ").append(i).append(") p").append(i);
            }
        }
        sb.append(" FROM long_sequence(").append(rows).append("))");
        return sb.toString();
    }

    private static String cteSql(String fileName, String tail) {
        final StringBuilder sb = new StringBuilder();
        sb.append("WITH hits AS (SELECT EventTime::TIMESTAMP EventTime, EventDate::DATE EventDate, URL, SearchPhrase");
        for (int i = 0; i < 26; i++) {
            sb.append(", p").append(i);
        }
        sb.append(" FROM read_parquet('").append(fileName).append("', true)) ").append(tail);
        return sb.toString();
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
                // Execute the same compiled factory a second time to verify renew() and pruner reset.
                printCursor(factory, context, batchOut2);
            }
            TestUtils.assertEquals(sql + " (run 1)", legacyOut, batchOut1);
            TestUtils.assertEquals(sql + " (run 2)", legacyOut, batchOut2);
            return metrics;
        } finally {
            context.setQueryEngine(prev);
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

    private static void assertMatchesLegacy(SqlCompiler compiler, SqlExecutionContext context, String sql) throws Exception {
        assertMatchesLegacyWithMetrics(compiler, context, sql);
    }

    @Test
    public void testQ23DirectAndCteLateMaterializationAndBarPruning() throws Exception {
        for (int workers : new int[]{1, 4}) {
            runParallel(workers, (engine, compiler, context) -> {
                final String shufTbl = "hits_shuffled_" + workers;
                final String shufFile = shufTbl + ".parquet";
                final String monoTbl = "hits_mono_" + workers;
                final String monoFile = monoTbl + ".parquet";
                engine.execute(createWideTableSql(shufTbl, 32_000, false), context);
                writeCompressedParquet(engine, shufTbl, shufFile, 4_000, 16_384);

                engine.execute(createWideTableSql(monoTbl, 48_000, true), context);
                writeCompressedParquet(engine, monoTbl, monoFile, 4_000, 16_384);

                // 1. Shuffled file: isolate late materialization + two-phase late filter + single-row fetch.
                final String directShuffled = "SELECT * FROM read_parquet('" + shufFile + "', true) "
                        + "WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10";
                final PlanAnalysis directMetrics = assertMatchesLegacyWithMetrics(compiler, context, directShuffled);
                Assert.assertTrue(
                        "expected two-phase late filter windows on direct Q23 (workers=" + workers + ")",
                        directMetrics.getMetric(PlanAnalysis.Metric.LATE_WINDOWS) > 0
                );
                Assert.assertTrue(
                        "expected late fetch decodes on direct Q23 (workers=" + workers + ")",
                        directMetrics.getMetric(PlanAnalysis.Metric.FETCH_DECODES) > 0
                );
                // Full scan of 30 cols x 8 RGs decompresses > 5,000 pages (at 16 KiB byte-accurate varlen pages);
                // late materialization scans only URL (64 pages) + EventTime (16 pages) + late fetch (< 120 pages).
                Assert.assertTrue(
                        "direct Q23 decompressed far too many pages: " + directMetrics.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES),
                        directMetrics.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES) < 120
                );

                // 2. CTE with cast(EventTime::TIMESTAMP, EventDate::DATE) on shuffled 30-col file:
                //    partial column retention keeps the 28 pass-through columns out of the scan.
                final String cteShuffled = cteSql(
                        shufFile,
                        "SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10"
                );
                final PlanAnalysis cteMetrics = assertMatchesLegacyWithMetrics(compiler, context, cteShuffled);
                Assert.assertTrue(
                        "expected late fetch decodes on CTE Q23 (workers=" + workers + ")",
                        cteMetrics.getMetric(PlanAnalysis.Metric.FETCH_DECODES) > 0
                );
                Assert.assertTrue(
                        "expected two-phase late filter windows on CTE Q23 (workers=" + workers + ")",
                        cteMetrics.getMetric(PlanAnalysis.Metric.LATE_WINDOWS) > 0
                );
                Assert.assertTrue(
                        "CTE Q23 decompressed too many pages (partial retention regression): "
                                + cteMetrics.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES),
                        cteMetrics.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES) < 120
                );

                // 3. Monotonic EventTime file: Top-K Bar skips trailing row groups on both direct and CTE Q23.
                final String directMono = "SELECT * FROM read_parquet('" + monoFile + "', true) "
                        + "WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10";
                final int skippedBeforeDirect = ParquetRowGroupFilter.getRowGroupsSkipped();
                assertMatchesLegacyWithMetrics(compiler, context, directMono);
                final int skippedAfterDirect = ParquetRowGroupFilter.getRowGroupsSkipped();
                Assert.assertTrue(
                        "expected Top-K Bar row-group pruning on direct Q23 (workers=" + workers
                                + ", delta=" + (skippedAfterDirect - skippedBeforeDirect) + ")",
                        skippedAfterDirect > skippedBeforeDirect
                );

                final String cteMono = cteSql(
                        monoFile,
                        "SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10"
                );
                final int skippedBeforeCte = ParquetRowGroupFilter.getRowGroupsSkipped();
                assertMatchesLegacyWithMetrics(compiler, context, cteMono);
                final int skippedAfterCte = ParquetRowGroupFilter.getRowGroupsSkipped();
                Assert.assertTrue(
                        "expected Top-K Bar row-group pruning through EventTime::TIMESTAMP cast on CTE Q23 (workers="
                                + workers + ", delta=" + (skippedAfterCte - skippedBeforeCte) + ")",
                        skippedAfterCte > skippedBeforeCte
                );

                // 4. Explicit io mode (IoParquetScan): Top-K Bar also skips trailing row groups without disk reads.
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
                try {
                    final int skippedBeforeIo = ParquetRowGroupFilter.getRowGroupsSkipped();
                    assertMatchesLegacyWithMetrics(compiler, context, directMono);
                    assertMatchesLegacyWithMetrics(compiler, context, cteMono);
                    final int skippedAfterIo = ParquetRowGroupFilter.getRowGroupsSkipped();
                    Assert.assertTrue(
                            "expected Top-K Bar row-group pruning in explicit io mode (workers="
                                    + workers + ", delta=" + (skippedAfterIo - skippedBeforeIo) + ")",
                            skippedAfterIo > skippedBeforeIo
                    );
                } finally {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                }

                // Verify EXPLAIN renders Top K cleanly.
                final QueryEngine prev = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory explainFactory = compiler.compile("EXPLAIN " + cteMono, context).getRecordCursorFactory()) {
                    final StringSink explain = new StringSink();
                    printCursor(explainFactory, context, explain);
                    TestUtils.assertContains(explain.toString(), "Top K");
                } finally {
                    context.setQueryEngine(prev);
                }
            });
        }
    }

    @Test
    public void testQ24AndQ26MetadataOnlyIsNotNullAndBarPruning() throws Exception {
        for (int workers : new int[]{1, 4}) {
            runParallel(workers, (engine, compiler, context) -> {
                final String nnTbl = "q24_nonnull_" + workers;
                final String nnFile = nnTbl + ".parquet";
                final String mixTbl = "q24_mixed_" + workers;
                final String mixFile = mixTbl + ".parquet";
                // Non-null high-cardinality SearchPhrase file (PLAIN encoded, 12 RGs x 4_000 rows).
                engine.execute(
                        "CREATE TABLE " + nnTbl + " AS ("
                                + "SELECT (1_372_636_800L + (x / 100) * 1000L + ((x * 13L) % 31L)) EventTime, "
                                + "CASE WHEN x % 7 = 0 THEN '' ELSE 'search_term_' || x::VARCHAR END::VARCHAR SearchPhrase, "
                                + "rpad('pad_' || x::VARCHAR, 120, 'z')::VARCHAR extra "
                                + "FROM long_sequence(48_000))",
                        context
                );
                writeCompressedParquet(engine, nnTbl, nnFile, 4_000, 16_384);

                // Mixed-null + all-null RG file: RG 0 all non-null, RG 1 half NULL, RG 2 all NULL, RG 3 non-null.
                engine.execute(
                        "CREATE TABLE " + mixTbl + " AS ("
                                + "SELECT (100_000L - (x / 50) * 100L + (x % 17)) EventTime, "
                                + "CASE "
                                + "  WHEN x <= 4000 THEN 'nonnull_' || x::VARCHAR "
                                + "  WHEN x <= 8000 THEN CASE WHEN x % 2 = 0 THEN NULL ELSE 'half_' || x::VARCHAR END "
                                + "  WHEN x <= 12_000 THEN NULL "
                                + "  ELSE CASE WHEN x % 5 = 0 THEN '' ELSE 'tail_' || x::VARCHAR END "
                                + "END::VARCHAR SearchPhrase "
                                + "FROM long_sequence(16_000))",
                        context
                );
                writeCompressedParquet(engine, mixTbl, mixFile, 4_000, 16_384);

                // Q24 on zero-null file: metadata-only IS NOT NULL proof (0 dict pages) + Top-K Bar skips RGs.
                final String q24 = "SELECT SearchPhrase FROM read_parquet('" + nnFile + "', true) "
                        + "WHERE SearchPhrase IS NOT NULL ORDER BY EventTime LIMIT 10";
                final int skippedBeforeQ24 = ParquetRowGroupFilter.getRowGroupsSkipped();
                final PlanAnalysis q24Metrics = assertMatchesLegacyWithMetrics(compiler, context, q24);
                final int skippedAfterQ24 = ParquetRowGroupFilter.getRowGroupsSkipped();
                Assert.assertTrue(
                        "expected metadata-only dictionary decision on Q24 (workers=" + workers + ")",
                        q24Metrics.getMetric(PlanAnalysis.Metric.DICTIONARY_DECIDED_MORSELS) > 0
                );
                Assert.assertEquals(
                        "metadata-only IS NOT NULL must not decompress any dictionary pages",
                        0L,
                        q24Metrics.getMetric(PlanAnalysis.Metric.DICTIONARY_PAGES)
                );
                Assert.assertTrue(
                        "expected Top-K Bar row-group pruning on Q24 (workers=" + workers + ")",
                        skippedAfterQ24 > skippedBeforeQ24
                );

                // Q26 (multi-key Variable sort: EventTime, SearchPhrase) on zero-null file.
                final String q26 = "SELECT SearchPhrase FROM read_parquet('" + nnFile + "', true) "
                        + "WHERE SearchPhrase IS NOT NULL ORDER BY EventTime, SearchPhrase LIMIT 10";
                final int skippedBeforeQ26 = ParquetRowGroupFilter.getRowGroupsSkipped();
                final PlanAnalysis q26Metrics = assertMatchesLegacyWithMetrics(compiler, context, q26);
                final int skippedAfterQ26 = ParquetRowGroupFilter.getRowGroupsSkipped();
                Assert.assertTrue(
                        "expected metadata-only dictionary decision on Q26 (workers=" + workers + ")",
                        q26Metrics.getMetric(PlanAnalysis.Metric.DICTIONARY_DECIDED_MORSELS) > 0
                );
                Assert.assertEquals(
                        "metadata-only IS NOT NULL must not decompress any dictionary pages on Q26",
                        0L,
                        q26Metrics.getMetric(PlanAnalysis.Metric.DICTIONARY_PAGES)
                );
                Assert.assertTrue(
                        "expected Top-K Bar row-group pruning on Q26 (workers=" + workers + ")",
                        skippedAfterQ26 > skippedBeforeQ26
                );

                // NOT (SearchPhrase IS NULL) and IS NULL on zero-null & mixed-null files.
                assertMatchesLegacy(compiler, context,
                        "SELECT SearchPhrase FROM read_parquet('" + nnFile + "', true) "
                                + "WHERE NOT (SearchPhrase IS NULL) ORDER BY EventTime LIMIT 10");
                assertMatchesLegacy(compiler, context,
                        "SELECT SearchPhrase FROM read_parquet('" + nnFile + "', true) "
                                + "WHERE SearchPhrase IS NULL ORDER BY EventTime LIMIT 10");
                assertMatchesLegacy(compiler, context,
                        "SELECT SearchPhrase FROM read_parquet('" + mixFile + "', true) "
                                + "WHERE SearchPhrase IS NOT NULL ORDER BY EventTime LIMIT 10");
                assertMatchesLegacy(compiler, context,
                        "SELECT SearchPhrase FROM read_parquet('" + mixFile + "', true) "
                                + "WHERE SearchPhrase IS NOT NULL ORDER BY EventTime, SearchPhrase LIMIT 10");
                assertMatchesLegacy(compiler, context,
                        "SELECT EventTime, SearchPhrase FROM read_parquet('" + mixFile + "', true) "
                                + "WHERE SearchPhrase IS NULL ORDER BY EventTime LIMIT 10");
            });
        }
    }

    @Test
    public void testTopKAllOrderingsNullsLimitsTiesTypesAndNativePartitions() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            // Multi-type Parquet file with NULLs, ties across every row group, and wide payloads.
            engine.execute(
                    "CREATE TABLE all_types AS ("
                            + "SELECT "
                            + "CASE WHEN x % 25 = 0 THEN NULL ELSE ((x / 500) * 10 + (x % 3))::LONG END k_long, "
                            + "CASE WHEN x % 30 = 0 THEN NULL ELSE ((x / 500) * 10 + (x % 3))::INT END k_int, "
                            + "((x / 500) * 2 + (x % 2))::SHORT k_short, "
                            + "((x / 2000) + (x % 2))::BYTE k_byte, "
                            + "CASE WHEN x % 20 = 0 THEN NULL ELSE (167_772_160 + (x / 500) * 10 + (x % 3))::INT::IPv4 END k_ipv4, "
                            + "CASE WHEN x % 25 = 0 THEN NULL ELSE (1_000_000L + (x / 500) * 10_000L + (x % 3))::TIMESTAMP END k_ts, "
                            + "CASE WHEN x % 25 = 0 THEN NULL ELSE (1_000_000L + (x / 500) * 10_000L + (x % 3))::DATE END k_date, "
                            + "CASE WHEN x % 4 = 0 THEN 'a_' || (x % 5)::VARCHAR ELSE 'b_' || (x % 7)::VARCHAR END::VARCHAR tag, "
                            + "rpad('wide_' || x::VARCHAR, 100, 'w')::VARCHAR payload "
                            + "FROM long_sequence(20_000))",
                    context
            );
            writeCompressedParquet(engine, "all_types", "all_types.parquet", 2_000, 16_384);

            // File where ties equal to the Top-K bar appear in every row group (must never lose a tie).
            engine.execute(
                    "CREATE TABLE ties_src AS ("
                            + "SELECT "
                            + "CASE WHEN x % 400 = 0 THEN 42L ELSE (1000L + x) END k1, "
                            + "(20_000L - x) k2, "
                            + "rpad('tie_payload_' || x::VARCHAR, 80, 't')::VARCHAR payload "
                            + "FROM long_sequence(16_000))",
                    context
            );
            writeCompressedParquet(engine, "ties_src", "ties.parquet", 2_000, 16_384);

            // Single-row and small (< LIMIT) Parquet files.
            engine.execute(
                    "CREATE TABLE one_row_src AS ("
                            + "SELECT 1L EventTime, 'https://google.com/1'::VARCHAR URL, 'p_1'::VARCHAR payload "
                            + "FROM long_sequence(1))",
                    context
            );
            writeCompressedParquet(engine, "one_row_src", "one_row.parquet", 1_000, 16_384);

            engine.execute(
                    "CREATE TABLE tiny_src AS ("
                            + "SELECT x::LONG EventTime, 'https://google.com/' || x::VARCHAR URL, 'p_' || x::VARCHAR payload "
                            + "FROM long_sequence(4))",
                    context
            );
            writeCompressedParquet(engine, "tiny_src", "tiny.parquet", 1_000, 16_384);

            // All 4 NULLS FIRST/LAST x ASC/DESC + positive/negative/offset LIMIT combinations.
            final String[] queries = {
                    "SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_long ASC NULLS FIRST, payload LIMIT 10",
                    "SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_long ASC NULLS LAST, payload LIMIT 10",
                    "SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_long DESC NULLS FIRST, payload LIMIT 10",
                    "SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_long DESC NULLS LAST, payload LIMIT 10",
                    "SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_long ASC NULLS FIRST, payload LIMIT -10",
                    "SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_long ASC NULLS LAST, payload LIMIT -10",
                    "SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_long DESC NULLS FIRST, payload LIMIT -10",
                    "SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_long DESC NULLS LAST, payload LIMIT -10",
                    "SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_long ASC, payload LIMIT 5, 15",
                    "SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_long DESC, payload LIMIT -15, -5",
                    "SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_long LIMIT 0",
                    // All 7 prunable scalar types
                    "SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_int ASC NULLS LAST, payload LIMIT 10",
                    "SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_int DESC NULLS FIRST, payload LIMIT 10",
                    "SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_short ASC, payload LIMIT 10",
                    "SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_short DESC, payload LIMIT 10",
                    "SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_byte ASC, payload LIMIT 10",
                    "SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_byte DESC, payload LIMIT 10",
                    "SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_ipv4 ASC NULLS LAST, payload LIMIT 10",
                    "SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_ipv4 DESC NULLS FIRST, payload LIMIT 10",
                    "SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_ts ASC NULLS LAST, payload LIMIT 10",
                    "SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_date DESC NULLS LAST, payload LIMIT 10",
                    // Multi-key fixed + variable ties across all RGs
                    "SELECT * FROM read_parquet('ties.parquet', true) ORDER BY k1 ASC, k2 ASC LIMIT 10",
                    "SELECT * FROM read_parquet('ties.parquet', true) ORDER BY k1 ASC, payload ASC LIMIT 10",
                    "SELECT * FROM read_parquet('ties.parquet', false) ORDER BY k1 ASC, k2 ASC LIMIT 10",
                    // 0-match, single-row, and < LIMIT files
                    "SELECT * FROM read_parquet('tiny.parquet', true) WHERE URL LIKE '%nonexistent%' ORDER BY EventTime LIMIT 10",
                    "SELECT * FROM read_parquet('one_row.parquet', true) WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10",
                    "SELECT * FROM read_parquet('tiny.parquet', true) WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10",
            };
            for (String q : queries) {
                assertMatchesLegacy(compiler, context, q);
            }

            // Native table converted to 17 daily Parquet partitions (exercises ParquetPartitionDecoder + _pm sidecar).
            engine.execute(
                    "CREATE TABLE native_pq ("
                            + "ts TIMESTAMP, "
                            + "event_time LONG, "
                            + "url VARCHAR, "
                            + "p0 VARCHAR, "
                            + "p1 LONG"
                            + ") TIMESTAMP(ts) PARTITION BY DAY",
                    context
            );
            engine.execute(
                    "INSERT INTO native_pq "
                            + "SELECT timestamp_sequence('2024-01-01T00:00:00', 60_000_000L), "
                            + "(1000L + (x / 100) * 500L + (x % 23)), "
                            + "CASE WHEN x % 40 = 0 THEN 'https://google.com/' || x::VARCHAR ELSE 'https://other.org/' || x::VARCHAR END, "
                            + "rpad('native_payload_' || x::VARCHAR, 120, 'n'), "
                            + "x "
                            + "FROM long_sequence(24_000)",
                    context
            );
            engine.execute("ALTER TABLE native_pq CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);

            final String nativeSql = "SELECT * FROM native_pq WHERE url LIKE '%google%' ORDER BY event_time LIMIT 10";
            final int skippedBeforeNative = ParquetRowGroupFilter.getRowGroupsSkipped();
            assertMatchesLegacyWithMetrics(compiler, context, nativeSql);
            final int skippedAfterNative = ParquetRowGroupFilter.getRowGroupsSkipped();
            Assert.assertTrue(
                    "expected Top-K Bar row-group pruning on native Parquet partitions (delta="
                            + (skippedAfterNative - skippedBeforeNative) + ")",
                    skippedAfterNative > skippedBeforeNative
            );

            // Column added after Parquet conversion (missing from _pm -> must not prune wrongly).
            engine.execute("ALTER TABLE native_pq ADD COLUMN added_col LONG", context);
            assertMatchesLegacy(
                    compiler,
                    context,
                    "SELECT * FROM native_pq ORDER BY added_col ASC NULLS FIRST, event_time LIMIT 10"
            );
        });
    }

    @Test
    public void testTopKBarDoesNotSuppressFallibleFilterOrProjectionErrors() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            // RG 0..3 have small EventTime (1..12_000) and g = 0; RG 4 has huge EventTime (900_000+)
            // and g = 1 on row 15_000, which overflows DECIMAL(4,0) and must throw.
            engine.execute(
                    "CREATE TABLE fallible_src AS ("
                            + "SELECT "
                            + "CASE WHEN x <= 12_000 THEN x ELSE 900_000L + x END EventTime, "
                            + "CASE WHEN x = 15_000 THEN 1 ELSE 0 END::INT g, "
                            + "rpad('v_' || x::VARCHAR, 64, 'v')::VARCHAR payload "
                            + "FROM long_sequence(16_000))",
                    context
            );
            writeCompressedParquet(engine, "fallible_src", "fallible.parquet", 3_000, 16_384);

            final String[] failingQueries = {
                    // Fallible WHERE predicate: must fail on row 15_000 even though EventTime >> Bar.
                    "SELECT EventTime, payload FROM read_parquet('fallible.parquet', true) "
                            + "WHERE (g * 100_000)::DECIMAL(4,0) >= 0::DECIMAL(4,0) ORDER BY EventTime LIMIT 10",
                    // Fallible CTE projection consumed by WHERE before ORDER BY: must fail on row 15_000.
                    "WITH cte AS (SELECT EventTime, (g * 100_000)::DECIMAL(4,0) parsed, payload "
                            + "FROM read_parquet('fallible.parquet', true)) "
                            + "SELECT EventTime, payload FROM cte WHERE parsed >= 0::DECIMAL(4,0) ORDER BY EventTime LIMIT 10",
            };
            final QueryEngine prev = context.getQueryEngine();
            try {
                for (String sql : failingQueries) {
                    boolean isLegacyFailed = false;
                    context.setQueryEngine(QueryEngine.LEGACY);
                    try (RecordCursorFactory f = compiler.compile(sql, context).getRecordCursorFactory()) {
                        printCursor(f, context, new StringSink());
                    } catch (CairoException | ImplicitCastException e) {
                        isLegacyFailed = true;
                    }
                    Assert.assertTrue("expected LEGACY to fail on: " + sql, isLegacyFailed);

                    boolean isBatchFailed = false;
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory f = compiler.compile(sql, context).getRecordCursorFactory()) {
                        printCursor(f, context, new StringSink());
                    } catch (CairoException | ImplicitCastException e) {
                        isBatchFailed = true;
                    }
                    Assert.assertTrue("BATCH Top-K Bar pruning must not suppress error on: " + sql, isBatchFailed);
                }
            } finally {
                context.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testBriefSmallLimitLookaheadSingleRgAndBackwardScan() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            // Multi-RG file (> 1 MiB) to exercise mmap prefetch + brief-scan lookahead=0 path.
            engine.execute(createWideTableSql("brief_src", 24_000, true), context);
            writeCompressedParquet(engine, "brief_src", "brief.parquet", 3_000, 16_384);

            // Single-RG file.
            engine.execute(createWideTableSql("single_rg_src", 1_000, true), context);
            writeCompressedParquet(engine, "single_rg_src", "single_rg.parquet", 10_000, 16_384);

            assertMatchesLegacy(compiler, context, "SELECT * FROM read_parquet('brief.parquet', true) LIMIT 5");
            assertMatchesLegacy(compiler, context, "SELECT * FROM read_parquet('brief.parquet', true) WHERE URL LIKE '%google%' LIMIT 5");
            assertMatchesLegacy(compiler, context, "SELECT COUNT(*) FROM read_parquet('brief.parquet', true) WHERE URL LIKE '%google%'");
            assertMatchesLegacy(compiler, context, "SELECT * FROM read_parquet('single_rg.parquet', true) WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 5");

            // Native Parquet table backward scan with small LIMIT.
            engine.execute(
                    "CREATE TABLE bwd_pq ("
                            + "ts TIMESTAMP, "
                            + "url VARCHAR, "
                            + "p0 VARCHAR"
                            + ") TIMESTAMP(ts) PARTITION BY DAY",
                    context
            );
            engine.execute(
                    "INSERT INTO bwd_pq "
                            + "SELECT timestamp_sequence('2024-02-01T00:00:00', 10_000_000L), "
                            + "CASE WHEN x % 20 = 0 THEN 'https://google.com/' || x::VARCHAR ELSE 'https://other.org/' || x::VARCHAR END, "
                            + "rpad('bwd_' || x::VARCHAR, 128, 'b') "
                            + "FROM long_sequence(16_000)",
                    context
            );
            engine.execute("ALTER TABLE bwd_pq CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            assertMatchesLegacy(compiler, context, "SELECT * FROM bwd_pq ORDER BY ts DESC LIMIT 5");
            assertMatchesLegacy(compiler, context, "SELECT * FROM bwd_pq WHERE url LIKE '%google%' ORDER BY ts DESC LIMIT 10");
        });
    }

    @Test
    public void testCancellationAndOomZeroLeak() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(createWideTableSql("oom_src", 24_000, false), context);
            writeCompressedParquet(engine, "oom_src", "oom.parquet", 3_000, 16_384);

            final String cteSql = cteSql(
                    "oom.parquet",
                    "SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10"
            );

            final QueryEngine prev = context.getQueryEngine();
            final SqlExecutionCircuitBreaker prevBreaker = context.getCircuitBreaker();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                // 1. Mid-execution circuit breaker cancellation must abort cleanly with zero leak.
                final AtomicBooleanCircuitBreaker cb = new AtomicBooleanCircuitBreaker(engine);
                ((SqlExecutionContextImpl) context).with(cb);
                try (RecordCursorFactory f = compiler.compile(cteSql, context).getRecordCursorFactory();
                     RecordCursor c = f.getCursor(context)) {
                    cb.cancel();
                    while (c.hasNext()) {
                        // unreachable
                    }
                    Assert.fail("expected query cancellation");
                } catch (CairoException e) {
                    Assert.assertTrue("expected interruption exception, got: " + e.getMessage(), e.isInterruption());
                } finally {
                    cb.reset();
                    ((SqlExecutionContextImpl) context).with(prevBreaker);
                }

                // 2. Tight query memory limits must fail cleanly with zero leak and leave context tracker null.
                try (RecordCursorFactory f = compiler.compile(cteSql, context).getRecordCursorFactory()) {
                    for (long limit : new long[]{4_096, 65_536}) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                        boolean isOomThrown = false;
                        try (RecordCursor c = f.getCursor(context)) {
                            while (c.hasNext()) {
                                // drive execution under tight limit
                            }
                        } catch (CairoException e) {
                            Assert.assertTrue("expected OOM exception, got: " + e.getMessage(), e.isOutOfMemory());
                            isOomThrown = true;
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                        Assert.assertTrue("expected OOM exception under tight memory limit=" + limit, isOomThrown);
                        Assert.assertNull("memory tracker must be released after query", context.getMemoryTracker());
                    }
                }

                // 3. After cancellation and OOM, normal execution still produces exact LEGACY output.
                assertMatchesLegacy(compiler, context, cteSql);
            } finally {
                ((SqlExecutionContextImpl) context).with(prevBreaker);
                context.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testCoercedLossyAndScalingCastsDoNotPruneRowGroups() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            // Two row groups (3_000 rows each):
            //   RG 0: k in [100..3_099], ts in [2_000_000_000..2_002_999_000] us (DATE in [2_000_000..2_002_999] ms)
            //   RG 1: k in [4_294_967_296..4_294_970_295] (k::INT wraps to [0..2_999] < RG 0!),
            //         ts in [1_000_000_000..1_002_999_000] us (DATE in [1_000_000..1_002_999] ms < RG 0,
            //         while raw ts min = 1_000_000_000 >> RG 0 DATE bar = 2_000_004!)
            // Top-K must NEVER treat lossy or scaling casts coerced back to 64-bit types as bit-identical
            // order keys, or RG 1 would be falsely pruned.
            engine.execute(
                    "CREATE TABLE coerced_src AS ("
                            + "SELECT "
                            + "CASE WHEN x <= 3_000 THEN 99L + x ELSE 4_294_967_295L + (x - 3_000) END k, "
                            + "(CASE WHEN x <= 3_000 THEN 2_000_000_000L + (x - 1) * 1_000L "
                            + "ELSE 1_000_000_000L + (x - 3_001) * 1_000L END)::TIMESTAMP ts, "
                            + "rpad('row_' || x::VARCHAR, 64, 'p')::VARCHAR p0 "
                            + "FROM long_sequence(6_000))",
                    context
            );
            writeCompressedParquet(engine, "coerced_src", "coerced.parquet", 3_000, 16_384);

            // 1. Lossy LONG -> INT cast coerced back to LONG via CTE and via UNION ALL.
            int skippedBefore = ParquetRowGroupFilter.getRowGroupsSkipped();
            assertMatchesLegacyWithMetrics(
                    compiler,
                    context,
                    "WITH s AS (SELECT k::INT c, p0 FROM read_parquet('coerced.parquet', true)) "
                            + "SELECT c::LONG c, p0 FROM s ORDER BY c LIMIT 5"
            );
            Assert.assertEquals("lossy cast CTE must not prune row groups", skippedBefore, ParquetRowGroupFilter.getRowGroupsSkipped());

            skippedBefore = ParquetRowGroupFilter.getRowGroupsSkipped();
            assertMatchesLegacyWithMetrics(
                    compiler,
                    context,
                    "SELECT * FROM ("
                            + "SELECT k::INT c, p0 FROM read_parquet('coerced.parquet', true) "
                            + "UNION ALL "
                            + "SELECT 10_000_000_000L c, 'sentinel'::VARCHAR p0 FROM long_sequence(1)"
                            + ") ORDER BY c LIMIT 5"
            );
            Assert.assertEquals("lossy cast UNION ALL must not prune row groups", skippedBefore, ParquetRowGroupFilter.getRowGroupsSkipped());

            // 2. Scaling TIMESTAMP -> DATE cast coerced back to LONG via CTE and via UNION ALL.
            skippedBefore = ParquetRowGroupFilter.getRowGroupsSkipped();
            assertMatchesLegacyWithMetrics(
                    compiler,
                    context,
                    "WITH s AS (SELECT ts::DATE c, p0 FROM read_parquet('coerced.parquet', true)) "
                            + "SELECT c::LONG c, p0 FROM s ORDER BY c LIMIT 5"
            );
            Assert.assertEquals("scaling cast CTE must not prune row groups", skippedBefore, ParquetRowGroupFilter.getRowGroupsSkipped());

            skippedBefore = ParquetRowGroupFilter.getRowGroupsSkipped();
            assertMatchesLegacyWithMetrics(
                    compiler,
                    context,
                    "SELECT * FROM ("
                            + "SELECT ts::DATE c, p0 FROM read_parquet('coerced.parquet', true) "
                            + "UNION ALL "
                            + "SELECT 10_000_000_000_000L::TIMESTAMP c, 'sentinel'::VARCHAR p0 FROM long_sequence(1)"
                            + ") ORDER BY c LIMIT 5"
            );
            Assert.assertEquals("scaling cast UNION ALL (TIMESTAMP) must not prune row groups", skippedBefore, ParquetRowGroupFilter.getRowGroupsSkipped());

            // 3. Direct chained casts (LONG -> INT -> LONG and TIMESTAMP -> DATE -> LONG).
            skippedBefore = ParquetRowGroupFilter.getRowGroupsSkipped();
            assertMatchesLegacyWithMetrics(
                    compiler,
                    context,
                    "SELECT k::INT::LONG c, p0 FROM read_parquet('coerced.parquet', true) ORDER BY c LIMIT 5"
            );
            Assert.assertEquals("chained lossy cast must not prune row groups", skippedBefore, ParquetRowGroupFilter.getRowGroupsSkipped());

            skippedBefore = ParquetRowGroupFilter.getRowGroupsSkipped();
            assertMatchesLegacyWithMetrics(
                    compiler,
                    context,
                    "SELECT ts::DATE::LONG c, p0 FROM read_parquet('coerced.parquet', true) ORDER BY c LIMIT 5"
            );
            Assert.assertEquals("chained scaling cast must not prune row groups", skippedBefore, ParquetRowGroupFilter.getRowGroupsSkipped());

            // 4. Multi-stage projection referencing an earlier lossy/scaling cast alias.
            skippedBefore = ParquetRowGroupFilter.getRowGroupsSkipped();
            assertMatchesLegacyWithMetrics(
                    compiler,
                    context,
                    "SELECT k::INT a, a::LONG c, p0 FROM read_parquet('coerced.parquet', true) ORDER BY c LIMIT 5"
            );
            Assert.assertEquals("multi-stage lossy cast must not prune row groups", skippedBefore, ParquetRowGroupFilter.getRowGroupsSkipped());

            skippedBefore = ParquetRowGroupFilter.getRowGroupsSkipped();
            assertMatchesLegacyWithMetrics(
                    compiler,
                    context,
                    "SELECT ts::DATE a, a::LONG c, p0 FROM read_parquet('coerced.parquet', true) ORDER BY c LIMIT 5"
            );
            Assert.assertEquals("multi-stage scaling cast must not prune row groups", skippedBefore, ParquetRowGroupFilter.getRowGroupsSkipped());
        });
    }
}
