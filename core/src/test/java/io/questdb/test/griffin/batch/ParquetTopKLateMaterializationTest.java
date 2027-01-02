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
import io.questdb.std.Numbers;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.datetime.millitime.DateFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;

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
                // Execute the same compiled factory a second time to verify renew() and pruner reset.
                printCursor(factory, context, batchOut2);
            }
            TestUtils.assertEquals(sql + " (run 1)", expected, batchOut1);
            TestUtils.assertEquals(sql + " (run 2)", expected, batchOut2);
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

    private static void assertBatchResult(SqlCompiler compiler, SqlExecutionContext context, String sql, CharSequence expected) throws Exception {
        assertBatchResultWithMetrics(compiler, context, sql, expected);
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
                final String expectedDirectShuffled = expectedWideGoogleTopK(32_000, false, false, 10);
                final PlanAnalysis directMetrics = assertBatchResultWithMetrics(compiler, context, directShuffled, expectedDirectShuffled);
                Assert.assertTrue(
                        "expected two-phase late filter or page-level dict prefilter on direct Q23 (workers=" + workers + ")",
                        directMetrics.getMetric(PlanAnalysis.Metric.LATE_WINDOWS) > 0
                                || directMetrics.getMetric(PlanAnalysis.Metric.DICTIONARY_DECIDED_MORSELS) > 0
                );
                Assert.assertTrue(
                        "expected late fetch decodes on direct Q23 (workers=" + workers + ")",
                        directMetrics.getMetric(PlanAnalysis.Metric.FETCH_DECODES) > 0
                );
                // Full scan of 30 cols x 8 RGs decompresses > 5,000 pages (at 16 KiB byte-accurate varlen pages);
                // late materialization scans only URL + EventTime + late fetch (< 120 pages).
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
                final String expectedCteShuffled = expectedWideGoogleTopK(32_000, false, true, 10);
                final PlanAnalysis cteMetrics = assertBatchResultWithMetrics(compiler, context, cteShuffled, expectedCteShuffled);
                Assert.assertTrue(
                        "expected late fetch decodes on CTE Q23 (workers=" + workers + ")",
                        cteMetrics.getMetric(PlanAnalysis.Metric.FETCH_DECODES) > 0
                );
                Assert.assertTrue(
                        "expected two-phase late filter or page-level dict prefilter on CTE Q23 (workers=" + workers + ")",
                        cteMetrics.getMetric(PlanAnalysis.Metric.LATE_WINDOWS) > 0
                                || cteMetrics.getMetric(PlanAnalysis.Metric.DICTIONARY_DECIDED_MORSELS) > 0
                );
                Assert.assertTrue(
                        "CTE Q23 decompressed too many pages (partial retention regression): "
                                + cteMetrics.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES),
                        cteMetrics.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES) < 120
                );

                // 3. Monotonic EventTime file: Top-K Bar skips trailing row groups on both direct and CTE Q23.
                final String directMono = "SELECT * FROM read_parquet('" + monoFile + "', true) "
                        + "WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10";
                final String expectedDirectMono = expectedWideGoogleTopK(48_000, true, false, 10);
                final int skippedBeforeDirect = ParquetRowGroupFilter.getRowGroupsSkipped();
                assertBatchResultWithMetrics(compiler, context, directMono, expectedDirectMono);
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
                final String expectedCteMono = expectedWideGoogleTopK(48_000, true, true, 10);
                final int skippedBeforeCte = ParquetRowGroupFilter.getRowGroupsSkipped();
                assertBatchResultWithMetrics(compiler, context, cteMono, expectedCteMono);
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
                    assertBatchResultWithMetrics(compiler, context, directMono, expectedDirectMono);
                    assertBatchResultWithMetrics(compiler, context, cteMono, expectedCteMono);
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

                final String expectedQ24 = expectedQ24NonNull(false);
                final String expectedQ26 = expectedQ24NonNull(true);

                // Q24 on zero-null file: metadata-only IS NOT NULL proof (0 dict pages) + Top-K Bar skips RGs.
                final String q24 = "SELECT SearchPhrase FROM read_parquet('" + nnFile + "', true) "
                        + "WHERE SearchPhrase IS NOT NULL ORDER BY EventTime LIMIT 10";
                final int skippedBeforeQ24 = ParquetRowGroupFilter.getRowGroupsSkipped();
                final PlanAnalysis q24Metrics = assertBatchResultWithMetrics(compiler, context, q24, expectedQ24);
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
                final PlanAnalysis q26Metrics = assertBatchResultWithMetrics(compiler, context, q26, expectedQ26);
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
                assertBatchResult(compiler, context,
                        "SELECT SearchPhrase FROM read_parquet('" + nnFile + "', true) "
                                + "WHERE NOT (SearchPhrase IS NULL) ORDER BY EventTime LIMIT 10",
                        expectedQ24);
                assertBatchResult(compiler, context,
                        "SELECT SearchPhrase FROM read_parquet('" + nnFile + "', true) "
                                + "WHERE SearchPhrase IS NULL ORDER BY EventTime LIMIT 10",
                        "SearchPhrase\n");
                assertBatchResult(compiler, context,
                        "SELECT SearchPhrase FROM read_parquet('" + mixFile + "', true) "
                                + "WHERE SearchPhrase IS NOT NULL ORDER BY EventTime LIMIT 10",
                        expectedQ24Mixed(false, false));
                assertBatchResult(compiler, context,
                        "SELECT SearchPhrase FROM read_parquet('" + mixFile + "', true) "
                                + "WHERE SearchPhrase IS NOT NULL ORDER BY EventTime, SearchPhrase LIMIT 10",
                        expectedQ24Mixed(true, false));
                assertBatchResult(compiler, context,
                        "SELECT EventTime, SearchPhrase FROM read_parquet('" + mixFile + "', true) "
                                + "WHERE SearchPhrase IS NULL ORDER BY EventTime LIMIT 10",
                        expectedQ24Mixed(false, true));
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
            final int nAll = 20_000;
            final String expectedTiesByK2 = expectedTies(false);
            final String expectedTiesByPayload = expectedTies(true);
            final String[][] queryCases = {
                    {"SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_long ASC NULLS FIRST, payload LIMIT 10", expectedAllTypes("k_long", false, true, 0, 10)},
                    {"SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_long ASC NULLS LAST, payload LIMIT 10", expectedAllTypes("k_long", false, false, 0, 10)},
                    {"SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_long DESC NULLS FIRST, payload LIMIT 10", expectedAllTypes("k_long", true, true, 0, 10)},
                    {"SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_long DESC NULLS LAST, payload LIMIT 10", expectedAllTypes("k_long", true, false, 0, 10)},
                    {"SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_long ASC NULLS FIRST, payload LIMIT -10", expectedAllTypes("k_long", false, true, nAll - 10, nAll)},
                    {"SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_long ASC NULLS LAST, payload LIMIT -10", expectedAllTypes("k_long", false, false, nAll - 10, nAll)},
                    {"SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_long DESC NULLS FIRST, payload LIMIT -10", expectedAllTypes("k_long", true, true, nAll - 10, nAll)},
                    {"SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_long DESC NULLS LAST, payload LIMIT -10", expectedAllTypes("k_long", true, false, nAll - 10, nAll)},
                    {"SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_long ASC, payload LIMIT 5, 15", expectedAllTypes("k_long", false, true, 5, 15)},
                    {"SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_long DESC, payload LIMIT -15, -5", expectedAllTypes("k_long", true, false, nAll - 15, nAll - 5)},
                    {"SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_long LIMIT 0", "k_long\tk_int\tk_short\tk_byte\tk_ipv4\tk_ts\tk_date\ttag\tpayload\n"},
                    // All 7 prunable scalar types
                    {"SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_int ASC NULLS LAST, payload LIMIT 10", expectedAllTypes("k_int", false, false, 0, 10)},
                    {"SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_int DESC NULLS FIRST, payload LIMIT 10", expectedAllTypes("k_int", true, true, 0, 10)},
                    {"SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_short ASC, payload LIMIT 10", expectedAllTypes("k_short", false, true, 0, 10)},
                    {"SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_short DESC, payload LIMIT 10", expectedAllTypes("k_short", true, false, 0, 10)},
                    {"SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_byte ASC, payload LIMIT 10", expectedAllTypes("k_byte", false, true, 0, 10)},
                    {"SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_byte DESC, payload LIMIT 10", expectedAllTypes("k_byte", true, false, 0, 10)},
                    {"SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_ipv4 ASC NULLS LAST, payload LIMIT 10", expectedAllTypes("k_ipv4", false, false, 0, 10)},
                    {"SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_ipv4 DESC NULLS FIRST, payload LIMIT 10", expectedAllTypes("k_ipv4", true, true, 0, 10)},
                    {"SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_ts ASC NULLS LAST, payload LIMIT 10", expectedAllTypes("k_ts", false, false, 0, 10)},
                    {"SELECT * FROM read_parquet('all_types.parquet', true) ORDER BY k_date DESC NULLS LAST, payload LIMIT 10", expectedAllTypes("k_date", true, false, 0, 10)},
                    // Multi-key fixed + variable ties across all RGs
                    {"SELECT * FROM read_parquet('ties.parquet', true) ORDER BY k1 ASC, k2 ASC LIMIT 10", expectedTiesByK2},
                    {"SELECT * FROM read_parquet('ties.parquet', true) ORDER BY k1 ASC, payload ASC LIMIT 10", expectedTiesByPayload},
                    {"SELECT * FROM read_parquet('ties.parquet', false) ORDER BY k1 ASC, k2 ASC LIMIT 10", expectedTiesByK2},
                    // 0-match, single-row, and < LIMIT files
                    {"SELECT * FROM read_parquet('tiny.parquet', true) WHERE URL LIKE '%nonexistent%' ORDER BY EventTime LIMIT 10", "EventTime\tURL\tpayload\n"},
                    {"SELECT * FROM read_parquet('one_row.parquet', true) WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10", "EventTime\tURL\tpayload\n1\thttps://google.com/1\tp_1\n"},
                    {"SELECT * FROM read_parquet('tiny.parquet', true) WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10",
                            """
                                    EventTime\tURL\tpayload
                                    1\thttps://google.com/1\tp_1
                                    2\thttps://google.com/2\tp_2
                                    3\thttps://google.com/3\tp_3
                                    4\thttps://google.com/4\tp_4
                                    """},
            };
            for (String[] qc : queryCases) {
                assertBatchResult(compiler, context, qc[0], qc[1]);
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
            assertBatchResultWithMetrics(compiler, context, nativeSql, expectedNativePq(true, false));
            final int skippedAfterNative = ParquetRowGroupFilter.getRowGroupsSkipped();
            Assert.assertTrue(
                    "expected Top-K Bar row-group pruning on native Parquet partitions (delta="
                            + (skippedAfterNative - skippedBeforeNative) + ")",
                    skippedAfterNative > skippedBeforeNative
            );

            // Column added after Parquet conversion (missing from _pm -> must not prune wrongly).
            engine.execute("ALTER TABLE native_pq ADD COLUMN added_col LONG", context);
            assertBatchResult(
                    compiler,
                    context,
                    "SELECT * FROM native_pq ORDER BY added_col ASC NULLS FIRST, event_time LIMIT 10",
                    expectedNativePq(false, true)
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
                context.setQueryEngine(QueryEngine.BATCH);
                for (String sql : failingQueries) {
                    boolean isBatchFailed = false;
                    try (RecordCursorFactory f = compiler.compile(sql, context).getRecordCursorFactory()) {
                        printCursor(f, context, new StringSink());
                    } catch (CairoException | ImplicitCastException e) {
                        TestUtils.assertContains(e.getMessage(), "DECIMAL(4,0)");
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

            assertBatchResult(compiler, context, "SELECT * FROM read_parquet('brief.parquet', true) LIMIT 5",
                    expectedWideFirstN(1, 1, 5, true));
            assertBatchResult(compiler, context, "SELECT * FROM read_parquet('brief.parquet', true) WHERE URL LIKE '%google%' LIMIT 5",
                    expectedWideFirstN(50, 50, 5, true));
            assertBatchResult(compiler, context, "SELECT COUNT(*) FROM read_parquet('brief.parquet', true) WHERE URL LIKE '%google%'",
                    "count\n480\n");
            assertBatchResult(compiler, context, "SELECT * FROM read_parquet('single_rg.parquet', true) WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 5",
                    expectedWideGoogleTopK(1_000, true, false, 5));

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
            assertBatchResult(compiler, context, "SELECT * FROM bwd_pq ORDER BY ts DESC LIMIT 5",
                    expectedBwdPq(false, 5));
            assertBatchResult(compiler, context, "SELECT * FROM bwd_pq WHERE url LIKE '%google%' ORDER BY ts DESC LIMIT 10",
                    expectedBwdPq(true, 10));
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

                // 3. After cancellation and OOM, normal execution still produces exact expected output.
                assertBatchResult(compiler, context, cteSql, expectedWideGoogleTopK(24_000, false, true, 10));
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

            final String expectedLossyC = expectedCoerced(false, false, false, false);
            final String expectedScalingLongC = expectedCoerced(true, false, false, false);
            final String expectedScalingTsC = expectedCoerced(true, true, false, false);
            final String expectedLossyMulti = expectedCoerced(false, false, true, false);
            final String expectedScalingMulti = expectedCoerced(true, false, true, true);

            // 1. Lossy LONG -> INT cast coerced back to LONG via CTE and via UNION ALL.
            int skippedBefore = ParquetRowGroupFilter.getRowGroupsSkipped();
            assertBatchResultWithMetrics(
                    compiler,
                    context,
                    "WITH s AS (SELECT k::INT c, p0 FROM read_parquet('coerced.parquet', true)) "
                            + "SELECT c::LONG c, p0 FROM s ORDER BY c LIMIT 5",
                    expectedLossyC
            );
            Assert.assertEquals("lossy cast CTE must not prune row groups", skippedBefore, ParquetRowGroupFilter.getRowGroupsSkipped());

            skippedBefore = ParquetRowGroupFilter.getRowGroupsSkipped();
            assertBatchResultWithMetrics(
                    compiler,
                    context,
                    "SELECT * FROM ("
                            + "SELECT k::INT c, p0 FROM read_parquet('coerced.parquet', true) "
                            + "UNION ALL "
                            + "SELECT 10_000_000_000L c, 'sentinel'::VARCHAR p0 FROM long_sequence(1)"
                            + ") ORDER BY c LIMIT 5",
                    expectedLossyC
            );
            Assert.assertEquals("lossy cast UNION ALL must not prune row groups", skippedBefore, ParquetRowGroupFilter.getRowGroupsSkipped());

            // 2. Scaling TIMESTAMP -> DATE cast coerced back to LONG via CTE and via UNION ALL.
            skippedBefore = ParquetRowGroupFilter.getRowGroupsSkipped();
            assertBatchResultWithMetrics(
                    compiler,
                    context,
                    "WITH s AS (SELECT ts::DATE c, p0 FROM read_parquet('coerced.parquet', true)) "
                            + "SELECT c::LONG c, p0 FROM s ORDER BY c LIMIT 5",
                    expectedScalingLongC
            );
            Assert.assertEquals("scaling cast CTE must not prune row groups", skippedBefore, ParquetRowGroupFilter.getRowGroupsSkipped());

            skippedBefore = ParquetRowGroupFilter.getRowGroupsSkipped();
            assertBatchResultWithMetrics(
                    compiler,
                    context,
                    "SELECT * FROM ("
                            + "SELECT ts::DATE c, p0 FROM read_parquet('coerced.parquet', true) "
                            + "UNION ALL "
                            + "SELECT 10_000_000_000_000L::TIMESTAMP c, 'sentinel'::VARCHAR p0 FROM long_sequence(1)"
                            + ") ORDER BY c LIMIT 5",
                    expectedScalingTsC
            );
            Assert.assertEquals("scaling cast UNION ALL (TIMESTAMP) must not prune row groups", skippedBefore, ParquetRowGroupFilter.getRowGroupsSkipped());

            // 3. Direct chained casts (LONG -> INT -> LONG and TIMESTAMP -> DATE -> LONG).
            skippedBefore = ParquetRowGroupFilter.getRowGroupsSkipped();
            assertBatchResultWithMetrics(
                    compiler,
                    context,
                    "SELECT k::INT::LONG c, p0 FROM read_parquet('coerced.parquet', true) ORDER BY c LIMIT 5",
                    expectedLossyC
            );
            Assert.assertEquals("chained lossy cast must not prune row groups", skippedBefore, ParquetRowGroupFilter.getRowGroupsSkipped());

            skippedBefore = ParquetRowGroupFilter.getRowGroupsSkipped();
            assertBatchResultWithMetrics(
                    compiler,
                    context,
                    "SELECT ts::DATE::LONG c, p0 FROM read_parquet('coerced.parquet', true) ORDER BY c LIMIT 5",
                    expectedScalingLongC
            );
            Assert.assertEquals("chained scaling cast must not prune row groups", skippedBefore, ParquetRowGroupFilter.getRowGroupsSkipped());

            // 4. Multi-stage projection referencing an earlier lossy/scaling cast alias.
            skippedBefore = ParquetRowGroupFilter.getRowGroupsSkipped();
            assertBatchResultWithMetrics(
                    compiler,
                    context,
                    "SELECT k::INT a, a::LONG c, p0 FROM read_parquet('coerced.parquet', true) ORDER BY c LIMIT 5",
                    expectedLossyMulti
            );
            Assert.assertEquals("multi-stage lossy cast must not prune row groups", skippedBefore, ParquetRowGroupFilter.getRowGroupsSkipped());

            skippedBefore = ParquetRowGroupFilter.getRowGroupsSkipped();
            assertBatchResultWithMetrics(
                    compiler,
                    context,
                    "SELECT ts::DATE a, a::LONG c, p0 FROM read_parquet('coerced.parquet', true) ORDER BY c LIMIT 5",
                    expectedScalingMulti
            );
            Assert.assertEquals("multi-stage scaling cast must not prune row groups", skippedBefore, ParquetRowGroupFilter.getRowGroupsSkipped());
        });
    }

    private static void appendRpad(StringSink sink, String s, int len, char fill) {
        sink.put(s);
        for (int i = s.length(); i < len; i++) {
            sink.put(fill);
        }
    }

    private static String rpadString(String s, int len, char fill) {
        final StringSink sink = new StringSink(len);
        appendRpad(sink, s, len, fill);
        return sink.toString();
    }

    private static void appendWideHeader(StringSink sink) {
        sink.put("EventTime\tEventDate\tURL\tSearchPhrase");
        for (int i = 0; i < 26; i++) {
            sink.put("\tp").put(i);
        }
        sink.put('\n');
    }

    private static void appendWideRow(StringSink sink, long x, boolean isMonotonic, boolean isCte) {
        final long eventTime = isMonotonic
                ? (1_372_636_800L + (x / 100) * 1000L + ((x * 37L) % 97L))
                : (((x * 2_654_435_761L) % 1_000_000_000L) + 1_372_636_800L);
        final short eventDate = (short) (15_887 + (x % 15));
        if (isCte) {
            MicrosFormatUtils.appendDateTimeUSec(sink, eventTime);
            sink.put('\t');
            DateFormatUtils.appendDateTime(sink, eventDate);
        } else {
            sink.put(eventTime).put('\t').put(eventDate);
        }
        sink.put('\t');
        if (x % 50 == 0) {
            sink.put("https://www.google.com/search?q=").put(x);
        } else {
            sink.put("https://example.org/page/").put(x);
        }
        sink.put('\t');
        if (x % 5 == 0) {
            // NULL
        } else if (x % 10 == 1) {
            // empty string
        } else {
            sink.put("phrase_").put(x % 1000);
        }
        for (int i = 0; i < 26; i++) {
            sink.put('\t');
            if (i % 2 == 0) {
                appendRpad(sink, "payload_" + i + "_" + x, 200, 'x');
            } else {
                sink.put(x + i);
            }
        }
        sink.put('\n');
    }

    private static String expectedWideFirstN(int firstX, int step, int count, boolean isMonotonic) {
        final StringSink sink = new StringSink();
        appendWideHeader(sink);
        for (int i = 0; i < count; i++) {
            appendWideRow(sink, firstX + (long) i * step, isMonotonic, false);
        }
        return sink.toString();
    }

    private static String expectedWideGoogleTopK(int rows, boolean isMonotonic, boolean isCte, int limit) {
        final List<long[]> matched = new ArrayList<>();
        for (long x = 50; x <= rows; x += 50) {
            final long et = isMonotonic
                    ? (1_372_636_800L + (x / 100) * 1000L + ((x * 37L) % 97L))
                    : (((x * 2_654_435_761L) % 1_000_000_000L) + 1_372_636_800L);
            matched.add(new long[]{et, x});
        }
        matched.sort((a, b) -> {
            final int c = Long.compare(a[0], b[0]);
            return c != 0 ? c : Long.compare(a[1], b[1]);
        });
        final StringSink sink = new StringSink();
        appendWideHeader(sink);
        for (int i = 0, n = Math.min(limit, matched.size()); i < n; i++) {
            appendWideRow(sink, matched.get(i)[1], isMonotonic, isCte);
        }
        return sink.toString();
    }

    private static String expectedQ24NonNull(boolean includeSearchPhraseSort) {
        // Minimum EventTime values come exclusively from x in 1..99 (x / 100 == 0).
        final Integer[] xs = new Integer[99];
        for (int i = 0; i < 99; i++) {
            xs[i] = i + 1;
        }
        Arrays.sort(xs, (a, b) -> {
            final long ta = 1_372_636_800L + ((a * 13L) % 31L);
            final long tb = 1_372_636_800L + ((b * 13L) % 31L);
            int c = Long.compare(ta, tb);
            if (c != 0) {
                return c;
            }
            if (includeSearchPhraseSort) {
                final String sa = a % 7 == 0 ? "" : "search_term_" + a;
                final String sb = b % 7 == 0 ? "" : "search_term_" + b;
                c = sa.compareTo(sb);
                if (c != 0) {
                    return c;
                }
            }
            return Integer.compare(a, b);
        });
        final StringSink sink = new StringSink();
        sink.put("SearchPhrase\n");
        for (int i = 0; i < 10; i++) {
            final int x = xs[i];
            if (x % 7 != 0) {
                sink.put("search_term_").put(x);
            }
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedQ24Mixed(boolean includeSearchPhraseSort, boolean isNullQuery) {
        final List<Integer> matched = new ArrayList<>();
        for (int x = 1; x <= 16_000; x++) {
            final boolean isNull = (x > 4000 && x <= 8000 && x % 2 == 0) || (x > 8000 && x <= 12_000);
            if (isNull == isNullQuery) {
                matched.add(x);
            }
        }
        matched.sort((a, b) -> {
            final long ta = 100_000L - (a / 50) * 100L + (a % 17);
            final long tb = 100_000L - (b / 50) * 100L + (b % 17);
            int c = Long.compare(ta, tb);
            if (c != 0) {
                return c;
            }
            if (includeSearchPhraseSort) {
                c = mixedSearchPhrase(a).compareTo(mixedSearchPhrase(b));
                if (c != 0) {
                    return c;
                }
            }
            return Integer.compare(a, b);
        });
        final StringSink sink = new StringSink();
        sink.put(isNullQuery ? "EventTime\tSearchPhrase\n" : "SearchPhrase\n");
        for (int i = 0; i < 10; i++) {
            final int x = matched.get(i);
            if (isNullQuery) {
                final long et = 100_000L - (x / 50) * 100L + (x % 17);
                sink.put(et).put("\t\n");
            } else {
                sink.put(mixedSearchPhrase(x)).put('\n');
            }
        }
        return sink.toString();
    }

    private static String mixedSearchPhrase(int x) {
        if (x <= 4000) {
            return "nonnull_" + x;
        }
        if (x <= 8000) {
            return "half_" + x;
        }
        return x % 5 == 0 ? "" : "tail_" + x;
    }

    private static String expectedAllTypes(String keyCol, boolean isDesc, boolean isNullsFirst, int lo, int hi) {
        final int n = 20_000;
        final Integer[] xs = new Integer[n];
        final String[] payloads = new String[n + 1];
        for (int x = 1; x <= n; x++) {
            xs[x - 1] = x;
            payloads[x] = rpadString("wide_" + x, 100, 'w');
        }
        Arrays.sort(xs, (a, b) -> {
            final int c = compareAllTypesKey(keyCol, a, b, isDesc, isNullsFirst);
            return c != 0 ? c : payloads[a].compareTo(payloads[b]);
        });
        final StringSink sink = new StringSink();
        sink.put("k_long\tk_int\tk_short\tk_byte\tk_ipv4\tk_ts\tk_date\ttag\tpayload\n");
        for (int i = lo; i < hi; i++) {
            final int x = xs[i];
            final long kLong = x % 25 == 0 ? Numbers.LONG_NULL : (x / 500) * 10L + (x % 3);
            final int kInt = x % 30 == 0 ? Numbers.INT_NULL : (x / 500) * 10 + (x % 3);
            final short kShort = (short) ((x / 500) * 2 + (x % 2));
            final byte kByte = (byte) ((x / 2000) + (x % 2));
            final int kIpv4 = x % 20 == 0 ? Numbers.IPv4_NULL : 167_772_160 + (x / 500) * 10 + (x % 3);
            final long kTs = x % 25 == 0 ? Numbers.LONG_NULL : 1_000_000L + (x / 500) * 10_000L + (x % 3);
            final long kDate = x % 25 == 0 ? Numbers.LONG_NULL : 1_000_000L + (x / 500) * 10_000L + (x % 3);
            sink.put(kLong).put('\t').put(kInt).put('\t').put(kShort).put('\t').put(kByte).put('\t');
            if (kIpv4 != Numbers.IPv4_NULL) {
                Numbers.intToIPv4Sink(sink, kIpv4);
            }
            sink.put('\t');
            MicrosFormatUtils.appendDateTimeUSec(sink, kTs);
            sink.put('\t');
            DateFormatUtils.appendDateTime(sink, kDate);
            sink.put('\t').put(x % 4 == 0 ? "a_" + (x % 5) : "b_" + (x % 7)).put('\t').put(payloads[x]).put('\n');
        }
        return sink.toString();
    }

    private static int compareAllTypesKey(String keyCol, int a, int b, boolean isDesc, boolean isNullsFirst) {
        final boolean aNull;
        final boolean bNull;
        final int cmp;
        switch (keyCol) {
            case "k_long" -> {
                aNull = a % 25 == 0;
                bNull = b % 25 == 0;
                cmp = Long.compare((a / 500) * 10L + (a % 3), (b / 500) * 10L + (b % 3));
            }
            case "k_int" -> {
                aNull = a % 30 == 0;
                bNull = b % 30 == 0;
                cmp = Integer.compare((a / 500) * 10 + (a % 3), (b / 500) * 10 + (b % 3));
            }
            case "k_short" -> {
                aNull = false;
                bNull = false;
                cmp = Short.compare((short) ((a / 500) * 2 + (a % 2)), (short) ((b / 500) * 2 + (b % 2)));
            }
            case "k_byte" -> {
                aNull = false;
                bNull = false;
                cmp = Byte.compare((byte) ((a / 2000) + (a % 2)), (byte) ((b / 2000) + (b % 2)));
            }
            case "k_ipv4" -> {
                aNull = a % 20 == 0;
                bNull = b % 20 == 0;
                cmp = Integer.compareUnsigned(167_772_160 + (a / 500) * 10 + (a % 3), 167_772_160 + (b / 500) * 10 + (b % 3));
            }
            case "k_ts", "k_date" -> {
                aNull = a % 25 == 0;
                bNull = b % 25 == 0;
                cmp = Long.compare(1_000_000L + (a / 500) * 10_000L + (a % 3), 1_000_000L + (b / 500) * 10_000L + (b % 3));
            }
            default -> throw new IllegalArgumentException(keyCol);
        }
        if (aNull || bNull) {
            if (aNull && bNull) {
                return 0;
            }
            return aNull ? (isNullsFirst ? -1 : 1) : (isNullsFirst ? 1 : -1);
        }
        return isDesc ? -cmp : cmp;
    }

    private static String expectedTies(boolean sortByPayload) {
        final List<Integer> tieXs = new ArrayList<>();
        for (int x = 400; x <= 16_000; x += 400) {
            tieXs.add(x);
        }
        if (sortByPayload) {
            tieXs.sort(Comparator.comparing(x -> rpadString("tie_payload_" + x, 80, 't')));
        } else {
            tieXs.sort(Comparator.comparingLong(x -> 20_000L - x));
        }
        final StringSink sink = new StringSink();
        sink.put("k1\tk2\tpayload\n");
        for (int i = 0; i < 10; i++) {
            final int x = tieXs.get(i);
            sink.put(42L).put('\t').put(20_000L - x).put('\t');
            appendRpad(sink, "tie_payload_" + x, 80, 't');
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedNativePq(boolean onlyGoogle, boolean hasAddedCol) throws Exception {
        final long baseTs = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
        final List<Integer> xs = new ArrayList<>();
        if (onlyGoogle) {
            for (int x = 40; x <= 24_000; x += 40) {
                xs.add(x);
            }
        } else {
            // Top 10 event_time values are all within x in 1..99 (x / 100 == 0).
            for (int x = 1; x <= 99; x++) {
                xs.add(x);
            }
        }
        xs.sort((a, b) -> {
            final long ea = 1000L + (a / 100) * 500L + (a % 23);
            final long eb = 1000L + (b / 100) * 500L + (b % 23);
            final int c = Long.compare(ea, eb);
            return c != 0 ? c : Integer.compare(a, b);
        });
        final StringSink sink = new StringSink();
        sink.put(hasAddedCol ? "ts\tevent_time\turl\tp0\tp1\tadded_col\n" : "ts\tevent_time\turl\tp0\tp1\n");
        for (int i = 0; i < 10; i++) {
            final int x = xs.get(i);
            MicrosFormatUtils.appendDateTimeUSec(sink, baseTs + (x - 1L) * 60_000_000L);
            sink.put('\t').put(1000L + (x / 100) * 500L + (x % 23)).put('\t')
                    .put(x % 40 == 0 ? "https://google.com/" : "https://other.org/").put(x).put('\t');
            appendRpad(sink, "native_payload_" + x, 120, 'n');
            sink.put('\t').put(x);
            if (hasAddedCol) {
                sink.put("\tnull");
            }
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedBwdPq(boolean onlyGoogle, int limit) throws Exception {
        final long baseTs = MicrosFormatUtils.parseTimestamp("2024-02-01T00:00:00.000000Z");
        final StringSink sink = new StringSink();
        sink.put("ts\turl\tp0\n");
        int emitted = 0;
        for (int x = 16_000; x >= 1 && emitted < limit; x--) {
            if (onlyGoogle && x % 20 != 0) {
                continue;
            }
            MicrosFormatUtils.appendDateTimeUSec(sink, baseTs + (x - 1L) * 10_000_000L);
            sink.put('\t').put(x % 20 == 0 ? "https://google.com/" : "https://other.org/").put(x).put('\t');
            appendRpad(sink, "bwd_" + x, 128, 'b');
            sink.put('\n');
            emitted++;
        }
        return sink.toString();
    }

    private static String expectedCoerced(boolean isScaling, boolean isTimestampC, boolean hasAliasA, boolean isDateA) {
        final StringSink sink = new StringSink();
        sink.put(hasAliasA ? "a\tc\tp0\n" : "c\tp0\n");
        for (int i = 0; i < 5; i++) {
            final int x = 3_001 + i;
            if (hasAliasA) {
                if (isDateA) {
                    DateFormatUtils.appendDateTime(sink, 1_000_000L + i);
                } else {
                    sink.put(i);
                }
                sink.put('\t');
            }
            if (isTimestampC) {
                MicrosFormatUtils.appendDateTimeUSec(sink, 1_000_000_000L + i * 1_000L);
            } else {
                sink.put(isScaling ? 1_000_000L + i : (long) i);
            }
            sink.put('\t');
            appendRpad(sink, "row_" + x, 64, 'p');
            sink.put('\n');
        }
        return sink.toString();
    }
}
