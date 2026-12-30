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
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.ParquetColumnResolver;
import io.questdb.cairo.sql.ParquetFrameBuffers;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.scan.AbstractTableScan;
import io.questdb.griffin.engine.table.ParquetRowGroupFilter;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * Verifies Top-K dynamic {@code bar} row-level Phase-1 prefiltering on both {@code read_parquet()} and native
 * {@code FORMAT PARQUET} tables across {@code mmap}, {@code io}, and {@code direct_io} read modes, proving skipped
 * wide-column page reads/decompressions when row-group min/max pruning skips 0 row groups, plus exhaustive SQL parity
 * across all orderings, NULL placements, scalar types, special floating-point values, ties, {@code toTop()}, OOM, and
 * cancellation.
 */
public class ParquetTopKBarPrefilterTest extends AbstractBatchEngineTest {

    private static void writeSnappyParquet(CairoEngine engine, String table, String file, int rowGroupSize, int dataPageSize) throws Exception {
        if (inputRoot == null) {
            inputRoot = temp.newFolder().getAbsolutePath();
        }
        try (Path path = new Path(); PartitionDescriptor descriptor = new PartitionDescriptor(); TableReader reader = engine.getReader(table)) {
            PartitionEncoder.populateFromTableReader(reader, descriptor, 0);
            PartitionEncoder.encodeWithOptions(
                    descriptor,
                    path.of(inputRoot).concat(file),
                    ParquetCompression.WRITER_COMPRESSION_SNAPPY,
                    true,
                    false,
                    rowGroupSize,
                    dataPageSize,
                    ParquetVersion.PARQUET_VERSION_V2,
                    0.0
            );
        }
    }

    private static PlanAnalysis assertMatchesLegacyWithToTopAndReuse(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws Exception {
        final StringSink legacyOut = new StringSink();
        final StringSink batchOut1 = new StringSink();
        final StringSink batchOutToTop = new StringSink();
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
                try (BatchMetrics batchMetrics = BatchMetrics.open();
                     RecordCursor cursor = factory.getCursor(context)) {
                    printOpenedCursor(factory, cursor, batchOut1);
                    metrics = batchMetrics.metrics();
                    // Verify cursor.toTop() resets the Top-K bar cleanly and produces identical rows.
                    cursor.toTop();
                    printOpenedCursor(factory, cursor, batchOutToTop);
                }
                // Verify cached compiled factory re-execution resets the Top-K bar cleanly.
                printCursor(factory, context, batchOut2);
            }
            TestUtils.assertEquals(sql + " (run 1)", legacyOut, batchOut1);
            TestUtils.assertEquals(sql + " (toTop)", legacyOut, batchOutToTop);
            TestUtils.assertEquals(sql + " (run 2)", legacyOut, batchOut2);
            return metrics;
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static void printCursor(RecordCursorFactory factory, SqlExecutionContext context, StringSink sink) throws Exception {
        try (RecordCursor cursor = factory.getCursor(context)) {
            printOpenedCursor(factory, cursor, sink);
        }
    }

    private static void printOpenedCursor(RecordCursorFactory factory, RecordCursor cursor, StringSink sink) {
        sink.clear();
        CursorPrinter.println(factory.getMetadata(), sink);
        while (cursor.hasNext()) {
            CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink);
        }
    }

    @Test
    public void testOverlappingEventTimeRowLevelBarPrefilterSkipsUrlPagesAndBytes() throws Exception {
        for (int workers : new int[]{1, 4}) {
            runParallel(workers, (engine, compiler, context) -> {
                // 12 RGs x 4_000 rows = 48_000 rows.
                // RG 0 has EventTime in [1..4_000] and 80 google URLs -> immediately tightens bar to ~500!
                // RG 1..11 EACH have 1 single sentinel row with EventTime = 100 (non-google URL) and 3_999 rows
                // with EventTime in [500_000..1_000_000]!
                // Consequently EVERY RG has min(EventTime) = 100 <= bar, so RG-level min/max pruning skips 0 RGs,
                // while row-level Phase-1 bar prefiltering drops > 99.9% of rows BEFORE reading/decompressing URL!
                final String srcTbl = "overlap_src_" + workers;
                final String pqFile = srcTbl + ".parquet";
                engine.execute(
                        "CREATE TABLE " + srcTbl + " AS ("
                                + "SELECT "
                                + "CASE "
                                + "  WHEN x <= 4_000 THEN x::LONG "
                                + "  WHEN (x - 1) % 4_000 = 0 THEN 100L "
                                + "  ELSE (500_000L + x) "
                                + "END EventTime, "
                                + "CASE "
                                + "  WHEN (x <= 4_000 AND x % 50 = 0) OR (x > 4_000 AND (x - 1) % 4_000 != 0 AND x % 100 = 0) "
                                + "    THEN rpad('https://www.google.com/search?q=' || x::VARCHAR, 180, 'g') "
                                + "  ELSE rpad('https://example.org/article/' || x::VARCHAR, 180, 'u') "
                                + "END::VARCHAR URL, "
                                + "rpad('payload_' || x::VARCHAR, 160, 'p')::VARCHAR payload "
                                + "FROM long_sequence(48_000))",
                        context
                );
                writeSnappyParquet(engine, srcTbl, pqFile, 4_000, 16_384);

                final String directSql = "SELECT * FROM read_parquet('" + pqFile + "', true) "
                        + "WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10";
                final String cteSql = "WITH h AS (SELECT EventTime::TIMESTAMP EventTime, URL, payload "
                        + "FROM read_parquet('" + pqFile + "', true)) "
                        + "SELECT * FROM h WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10";

                final String prevMode = configuration.getBatchReadMode().getName();
                for (String readMode : new String[]{"mmap", "io"}) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, readMode);
                    try {
                        // Baseline: full URL scan count without Top-K bar prefiltering.
                        final PlanAnalysis baselineMetrics = assertMatchesLegacyWithToTopAndReuse(
                                compiler,
                                context,
                                "SELECT COUNT(*) FROM read_parquet('" + pqFile + "', true) WHERE URL LIKE '%google%'"
                        );
                        final long baselineUrlPages = baselineMetrics.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
                        Assert.assertTrue("expected baseline URL scan to decompress >= 400 pages, got " + baselineUrlPages, baselineUrlPages >= 400);

                        // Direct Q23-style query on overlapping RGs.
                        final int skippedBefore = ParquetRowGroupFilter.getRowGroupsSkipped();
                        final PlanAnalysis directMetrics = assertMatchesLegacyWithToTopAndReuse(compiler, context, directSql);
                        final int skippedAfter = ParquetRowGroupFilter.getRowGroupsSkipped();
                        Assert.assertEquals(
                                "overlapping RGs must skip 0 row groups at RG-level (mode=" + readMode + ", workers=" + workers + ")",
                                skippedBefore,
                                skippedAfter
                        );
                        final long directPages = directMetrics.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
                        Assert.assertTrue(
                                "row-level Top-K bar prefilter must skip most URL pages (mode=" + readMode
                                        + ", workers=" + workers + ", directPages=" + directPages + ", baselineUrlPages=" + baselineUrlPages + ")",
                                directPages * 2 < baselineUrlPages
                        );
                        Assert.assertTrue(
                                "expected LATE_WINDOWS > 0 (mode=" + readMode + ")",
                                directMetrics.getMetric(PlanAnalysis.Metric.LATE_WINDOWS) > 0
                        );
                        if ("io".equals(readMode)) {
                            final long baselineBytes = baselineMetrics.getMetric(PlanAnalysis.Metric.READ_BYTES);
                            final long directBytes = directMetrics.getMetric(PlanAnalysis.Metric.READ_BYTES);
                            Assert.assertTrue(
                                    "explicit-IO Top-K bar prefilter must read far fewer bytes than full URL scan (direct="
                                            + directBytes + ", baseline=" + baselineBytes + ")",
                                    directBytes * 2 < baselineBytes
                            );
                        }

                        // CTE with bit-preserving LONG -> TIMESTAMP cast must also prefilter URL pages.
                        final PlanAnalysis cteMetrics = assertMatchesLegacyWithToTopAndReuse(compiler, context, cteSql);
                        final long ctePages = cteMetrics.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
                        Assert.assertTrue(
                                "CTE Top-K bar prefilter must skip most URL pages (mode=" + readMode
                                        + ", ctePages=" + ctePages + ", baselineUrlPages=" + baselineUrlPages + ")",
                                ctePages * 2 < baselineUrlPages
                        );
                    } finally {
                        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, prevMode);
                    }
                }

                // Native FORMAT PARQUET partitioned table in mmap, io, and direct_io modes.
                // 12 RGs x 4_000 rows in one inactive YEAR partition (>= 128 KiB compressed/RG so explicit-IO
                // OffsetIndex activates) + 1 trailing row in 2025 so 2024 converts cleanly to Parquet.
                final String nativeTbl = "native_overlap_" + workers;
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4_000);
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 16_384);
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "snappy");
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_MIN_COMPRESSION_RATIO, "0.0");
                try {
                    engine.execute(
                            "CREATE TABLE " + nativeTbl + " ("
                                    + "ts TIMESTAMP, "
                                    + "event_time LONG, "
                                    + "url VARCHAR, "
                                    + "payload VARCHAR"
                                    + ") TIMESTAMP(ts) PARTITION BY YEAR",
                            context
                    );
                    engine.execute(
                            "INSERT INTO " + nativeTbl + " "
                                    + "SELECT timestamp_sequence('2024-01-01T00:00:00', 1_000_000L), "
                                    + "CASE WHEN x <= 4_000 THEN x::LONG WHEN (x - 1) % 4_000 = 0 THEN 50L ELSE (500_000L + x) END, "
                                    + "CASE WHEN (x <= 4_000 AND x % 50 = 0) OR (x > 4_000 AND (x - 1) % 4_000 != 0 AND x % 100 = 0) "
                                    + "     THEN 'https://google.com/q=' || ((x * 2_654_435_761L) % 999_999_937L)::VARCHAR || '/' || rpad(x::VARCHAR, 160, 'g') "
                                    + "     ELSE 'https://other.org/a/' || ((x * 2_654_435_761L) % 999_999_937L)::VARCHAR || '/' || rpad(x::VARCHAR, 160, 'o') END, "
                                    + "'native_p_' || ((x * 4_294_967_291L) % 999_999_929L)::VARCHAR || '_' || rpad(x::VARCHAR, 140, 'n') "
                                    + "FROM long_sequence(48_000)",
                            context
                    );
                    engine.execute(
                            "INSERT INTO " + nativeTbl + " VALUES ('2025-01-01T00:00:00', 999_999L, 'https://tail.org/end', 'tail')",
                            context
                    );
                    engine.execute("ALTER TABLE " + nativeTbl + " CONVERT PARTITION TO PARQUET WHERE ts < '2025-01-01'", context);
                } finally {
                    setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
                    setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 1_048_576);
                    setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "lz4_raw");
                    setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_MIN_COMPRESSION_RATIO, "1.2");
                }

                final String nativeSql = "SELECT * FROM " + nativeTbl
                        + " WHERE url LIKE '%google%' ORDER BY event_time LIMIT 10";
                for (String readMode : new String[]{"mmap", "io", "direct_io"}) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, readMode);
                    try {
                        final PlanAnalysis baseNative = assertMatchesLegacyWithToTopAndReuse(
                                compiler,
                                context,
                                "SELECT COUNT(*), MAX(ts), MAX(event_time), MAX(payload) FROM " + nativeTbl + " WHERE url LIKE '%google%'"
                        );
                        final long baseNativePages = baseNative.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
                        Assert.assertTrue("expected multi-page native baseline >= 200, got " + baseNativePages, baseNativePages >= 200);

                        final int nativeSkippedBefore = ParquetRowGroupFilter.getRowGroupsSkipped();
                        final PlanAnalysis topKNative = assertMatchesLegacyWithToTopAndReuse(compiler, context, nativeSql);
                        final int nativeSkippedAfter = ParquetRowGroupFilter.getRowGroupsSkipped();
                        Assert.assertEquals(
                                "overlapping native FORMAT PARQUET RGs must skip 0 row groups at RG-level (mode=" + readMode + ")",
                                nativeSkippedBefore,
                                nativeSkippedAfter
                        );
                        Assert.assertTrue(
                                "native FORMAT PARQUET (" + readMode + ") Top-K bar prefilter must skip most URL pages (topK="
                                        + topKNative.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES)
                                        + ", baseline=" + baseNativePages + ")",
                                topKNative.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES) * 2 < baseNativePages
                        );
                        if (!"mmap".equals(readMode)) {
                            final long baseNativeBytes = baseNative.getMetric(PlanAnalysis.Metric.READ_BYTES);
                            final long topKNativeBytes = topKNative.getMetric(PlanAnalysis.Metric.READ_BYTES);
                            Assert.assertTrue(
                                    "native FORMAT PARQUET (" + readMode + ") Top-K bar prefilter must cut READ_BYTES sharply (topK="
                                            + topKNativeBytes + ", baseline=" + baseNativeBytes + ")",
                                    topKNativeBytes * 2 < baseNativeBytes
                            );
                        }
                    } finally {
                        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, prevMode);
                    }
                }
            });
        }
    }

    @Test
    public void testTopKBarPrefilterAllTypesSpecialValuesOrdersNullsTiesConstantAndMultiConjunct() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            // Overlapping multi-RG Snappy file exercising all 9 scalar types, negative pre-1970 timestamps,
            // TIMESTAMP_NS, INT/LONG MIN+1/MAX/NULL, FLOAT/DOUBLE NaN/-0.0/+0.0/+Inf/-Inf, ties, constant key,
            // all-NULL key, and multi-conjunct filters.
            engine.execute(
                    "CREATE TABLE edge_types AS ("
                            + "SELECT "
                            + "CASE "
                            + "  WHEN x % 30 = 0 THEN NULL "
                            + "  WHEN x = 1 THEN -9_223_372_036_854_775_807L "
                            + "  WHEN x = 2 THEN 9_223_372_036_854_775_807L "
                            + "  WHEN (x - 1) % 2_000 = 0 THEN -500_000L "
                            + "  ELSE ((x / 200) * 100L + (x % 7) - 50_000L) "
                            + "END k_long, "
                            + "CASE "
                            + "  WHEN x % 35 = 0 THEN NULL "
                            + "  WHEN x = 1 THEN -2_147_483_647 "
                            + "  WHEN x = 2 THEN 2_147_483_647 "
                            + "  WHEN (x - 1) % 2_000 = 0 THEN -1000 "
                            + "  ELSE ((x / 200) * 10 + (x % 5))::INT "
                            + "END k_int, "
                            + "CASE WHEN (x - 1) % 2_000 = 0 THEN (-32000)::SHORT ELSE (((x / 300) % 200) - 100)::SHORT END k_short, "
                            + "CASE WHEN (x - 1) % 2_000 = 0 THEN (-120)::BYTE ELSE (((x / 500) % 80) - 40)::BYTE END k_byte, "
                            + "CASE "
                            + "  WHEN x % 25 = 0 THEN NULL "
                            + "  WHEN x % 19 = 0 THEN '255.255.255.254'::IPv4 "
                            + "  WHEN x % 17 = 0 THEN '200.1.2.3'::IPv4 "
                            + "  WHEN x % 13 = 0 THEN '128.0.0.1'::IPv4 "
                            + "  WHEN x % 11 = 0 THEN '127.255.255.255'::IPv4 "
                            + "  WHEN (x - 1) % 2_000 = 0 THEN '10.0.0.1'::IPv4 "
                            + "  ELSE (167_772_160 + (x / 100) * 10 + (x % 3))::INT::IPv4 "
                            + "END k_ipv4, "
                            + "CASE "
                            + "  WHEN x % 30 = 0 THEN NULL "
                            + "  WHEN (x - 1) % 2_000 = 0 THEN (-86_400_000_000L)::TIMESTAMP "
                            + "  ELSE ((-3_600_000_000L + (x / 100) * 1_000_000L + (x % 5)))::TIMESTAMP "
                            + "END k_ts, "
                            + "CASE "
                            + "  WHEN x % 30 = 0 THEN NULL "
                            + "  WHEN (x - 1) % 2_000 = 0 THEN (-86_400_000_000_000L)::TIMESTAMP_NS "
                            + "  ELSE ((-3_600_000_000_000L + (x / 100) * 1_000_000_000L + (x % 5)))::TIMESTAMP_NS "
                            + "END k_ts_ns, "
                            + "CASE WHEN x % 30 = 0 THEN NULL WHEN (x - 1) % 2_000 = 0 THEN (-100_000L)::DATE ELSE ((x / 100) * 1_000L)::DATE END k_date, "
                            + "CASE "
                            + "  WHEN x % 40 = 0 THEN NULL::DOUBLE "
                            + "  WHEN x % 41 = 0 THEN (1.0 / 0.0) "
                            + "  WHEN x % 42 = 0 THEN (-1.0 / 0.0) "
                            + "  WHEN x % 43 = 0 THEN (-0.0) "
                            + "  WHEN x % 44 = 0 THEN (0.0) "
                            + "  WHEN (x - 1) % 2_000 = 0 THEN -9999.5 "
                            + "  ELSE ((x / 150) * 1.25 - 25.0) "
                            + "END k_double, "
                            + "CASE "
                            + "  WHEN x % 40 = 0 THEN NULL::FLOAT "
                            + "  WHEN x % 41 = 0 THEN (1.0 / 0.0)::FLOAT "
                            + "  WHEN x % 42 = 0 THEN (-1.0 / 0.0)::FLOAT "
                            + "  WHEN x % 43 = 0 THEN (-0.0)::FLOAT "
                            + "  WHEN x % 44 = 0 THEN (0.0)::FLOAT "
                            + "  WHEN (x - 1) % 2_000 = 0 THEN (-9999.5)::FLOAT "
                            + "  ELSE ((x / 150) * 1.25 - 25.0)::FLOAT "
                            + "END k_float, "
                            + "CASE WHEN x % 500 = 0 THEN 77L ELSE (10_000L + x) END k_tie, "
                            + "(20_000L - x) k_tie2, "
                            + "42L k_const, "
                            + "NULL::LONG k_all_null, "
                            + "CASE WHEN x % 7 = 0 THEN 'B' ELSE 'A' END::SYMBOL dict_tag, "
                            + "'A'::SYMBOL dict_all_a, "
                            + "'nonnull_phrase_' || (x % 100)::VARCHAR SearchPhrase, "
                            + "CASE WHEN x % 20 = 0 THEN rpad('https://google.com/p/' || x::VARCHAR, 120, 'g') ELSE rpad('https://other.net/' || x::VARCHAR, 120, 'o') END::VARCHAR URL, "
                            + "rpad('pay_' || x::VARCHAR, 100, 'p')::VARCHAR payload "
                            + "FROM long_sequence(16_000))",
                    context
            );
            writeSnappyParquet(engine, "edge_types", "edge_types.parquet", 2_000, 16_384);

            final String[] queries = {
                    // DOUBLE & FLOAT with NaN, +/-Infinity, -0.0, +0.0 across all 4 orders x +/-LIMIT + WHERE
                    "SELECT k_double, URL, payload FROM read_parquet('edge_types.parquet', true) WHERE URL LIKE '%google%' ORDER BY k_double ASC NULLS FIRST, payload LIMIT 10",
                    "SELECT k_double, URL, payload FROM read_parquet('edge_types.parquet', true) WHERE URL LIKE '%google%' ORDER BY k_double ASC NULLS LAST, payload LIMIT 10",
                    "SELECT k_double, URL, payload FROM read_parquet('edge_types.parquet', true) WHERE URL LIKE '%google%' ORDER BY k_double DESC NULLS FIRST, payload LIMIT 10",
                    "SELECT k_double, URL, payload FROM read_parquet('edge_types.parquet', true) WHERE URL LIKE '%google%' ORDER BY k_double DESC NULLS LAST, payload LIMIT 10",
                    "SELECT k_double, URL, payload FROM read_parquet('edge_types.parquet', true) WHERE URL LIKE '%google%' ORDER BY k_double ASC NULLS LAST, payload LIMIT -10",
                    "SELECT k_double, URL, payload FROM read_parquet('edge_types.parquet', true) WHERE URL LIKE '%google%' ORDER BY k_double DESC NULLS FIRST, payload LIMIT -10",
                    "SELECT k_float, URL, payload FROM read_parquet('edge_types.parquet', true) WHERE URL LIKE '%google%' ORDER BY k_float ASC NULLS LAST, payload LIMIT 10",
                    "SELECT k_float, URL, payload FROM read_parquet('edge_types.parquet', true) WHERE URL LIKE '%google%' ORDER BY k_float DESC NULLS LAST, payload LIMIT 10",
                    // Unfiltered DOUBLE / LONG Top-K (lateFilter == null path!)
                    "SELECT k_double, URL, payload FROM read_parquet('edge_types.parquet', true) ORDER BY k_double ASC NULLS LAST, payload LIMIT 10",
                    "SELECT k_long, URL, payload FROM read_parquet('edge_types.parquet', true) ORDER BY k_long DESC NULLS FIRST, payload LIMIT 10",
                    // Pre-1970 TIMESTAMP, TIMESTAMP_NS, DATE, INT, SHORT, BYTE, IPv4 + WHERE
                    "SELECT k_ts, URL, payload FROM read_parquet('edge_types.parquet', true) WHERE URL LIKE '%google%' ORDER BY k_ts ASC NULLS LAST, payload LIMIT 10",
                    "SELECT k_ts_ns, URL, payload FROM read_parquet('edge_types.parquet', true) WHERE URL LIKE '%google%' ORDER BY k_ts_ns ASC NULLS LAST, payload LIMIT 10",
                    "SELECT k_ts_ns, URL, payload FROM read_parquet('edge_types.parquet', true) WHERE URL LIKE '%google%' ORDER BY k_ts_ns DESC NULLS FIRST, payload LIMIT 5, 15",
                    "SELECT k_date, URL, payload FROM read_parquet('edge_types.parquet', true) WHERE URL LIKE '%google%' ORDER BY k_date DESC NULLS LAST, payload LIMIT 10",
                    "SELECT k_int, URL, payload FROM read_parquet('edge_types.parquet', true) WHERE URL LIKE '%google%' ORDER BY k_int ASC NULLS LAST, payload LIMIT 10",
                    "SELECT k_short, URL, payload FROM read_parquet('edge_types.parquet', true) WHERE URL LIKE '%google%' ORDER BY k_short ASC, payload LIMIT 10",
                    "SELECT k_byte, URL, payload FROM read_parquet('edge_types.parquet', true) WHERE URL LIKE '%google%' ORDER BY k_byte DESC, payload LIMIT 10",
                    "SELECT k_ipv4, URL, payload FROM read_parquet('edge_types.parquet', true) WHERE URL LIKE '%google%' ORDER BY k_ipv4 ASC NULLS LAST, payload LIMIT 10",
                    "SELECT k_ipv4, URL, payload FROM read_parquet('edge_types.parquet', true) WHERE URL LIKE '%google%' ORDER BY k_ipv4 DESC NULLS FIRST, payload LIMIT 10",
                    "SELECT k_ipv4, URL, payload FROM read_parquet('edge_types.parquet', true) WHERE URL LIKE '%google%' ORDER BY k_ipv4 DESC NULLS LAST, payload LIMIT 10",
                    // Ties on primary key with secondary key across every RG (inclusive <=/>= check!)
                    "SELECT k_tie, k_tie2, URL, payload FROM read_parquet('edge_types.parquet', true) WHERE URL LIKE '%google%' ORDER BY k_tie ASC, k_tie2 ASC LIMIT 10",
                    "SELECT k_tie, k_tie2, URL, payload FROM read_parquet('edge_types.parquet', true) WHERE URL LIKE '%google%' ORDER BY k_tie ASC, k_tie2 DESC LIMIT 10",
                    // Constant key (zero-seesaw dense backoff) & All-NULL key
                    "SELECT k_const, k_tie2, URL FROM read_parquet('edge_types.parquet', true) WHERE URL LIKE '%google%' ORDER BY k_const ASC, k_tie2 ASC LIMIT 10",
                    "SELECT k_all_null, k_tie2, URL FROM read_parquet('edge_types.parquet', true) WHERE URL LIKE '%google%' ORDER BY k_all_null ASC NULLS FIRST, k_tie2 ASC LIMIT 10",
                    "SELECT k_all_null, k_tie2, URL FROM read_parquet('edge_types.parquet', true) WHERE URL LIKE '%google%' ORDER BY k_all_null ASC NULLS LAST, k_tie2 ASC LIMIT 10",
                    // LIMIT 0, OFFSET, negative OFFSET
                    "SELECT k_long, URL FROM read_parquet('edge_types.parquet', true) WHERE URL LIKE '%google%' ORDER BY k_long LIMIT 0",
                    "SELECT k_long, URL FROM read_parquet('edge_types.parquet', true) WHERE URL LIKE '%google%' ORDER BY k_long ASC NULLS LAST, payload LIMIT 5, 15",
                    "SELECT k_long, URL FROM read_parquet('edge_types.parquet', true) WHERE URL LIKE '%google%' ORDER BY k_long DESC NULLS LAST, payload LIMIT -15, -5",
                    // Multi-conjunct: metadata-decided IS NOT NULL + LIKE + ORDER BY
                    "SELECT k_long, SearchPhrase, URL, payload FROM read_parquet('edge_types.parquet', true) WHERE SearchPhrase IS NOT NULL AND URL LIKE '%google%' ORDER BY k_long ASC NULLS LAST, payload LIMIT 10",
                    // Decided non-listed dictionary filter (85% selectivity -> hasDroppedRows && !isListed) + ORDER BY LIMIT
                    "SELECT k_long, dict_tag, URL, payload FROM read_parquet('edge_types.parquet', true) WHERE dict_tag = 'A' ORDER BY k_long ASC NULLS LAST, payload LIMIT 10",
                    // Dictionary filter passing 100% of rows (!hasDroppedRows) + late LIKE filter + ORDER BY LIMIT
                    "SELECT k_long, dict_all_a, URL, payload FROM read_parquet('edge_types.parquet', true) WHERE dict_all_a = 'A' AND URL LIKE '%google%' ORDER BY k_long ASC NULLS LAST, payload LIMIT 10",
            };

            final String prevMode = configuration.getBatchReadMode().getName();
            for (String readMode : new String[]{"mmap", "io"}) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, readMode);
                try {
                    for (String q : queries) {
                        assertMatchesLegacyWithToTopAndReuse(compiler, context, q);
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, prevMode);
                }
            }
        });
    }

    @Test
    public void testTopKBarPrefilterNativeAddedColumnOomAndCancellation() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(
                    "CREATE TABLE native_oom ("
                            + "ts TIMESTAMP, "
                            + "event_time LONG, "
                            + "url VARCHAR, "
                            + "payload VARCHAR"
                            + ") TIMESTAMP(ts) PARTITION BY DAY",
                    context
            );
            engine.execute(
                    "INSERT INTO native_oom "
                            + "SELECT timestamp_sequence('2024-04-01T00:00:00', 45_000_000L), "
                            + "CASE WHEN x <= 2_000 THEN x::LONG WHEN (x - 1) % 1_920 = 0 THEN 10L ELSE (200_000L + x) END, "
                            + "CASE WHEN x % 30 = 0 THEN rpad('https://google.com/' || x::VARCHAR, 140, 'g') ELSE rpad('https://other.org/' || x::VARCHAR, 140, 'o') END, "
                            + "rpad('p_' || x::VARCHAR, 120, 'p') "
                            + "FROM long_sequence(16_000)",
                    context
            );
            engine.execute(
                    "INSERT INTO native_oom VALUES ('2024-05-01T00:00:00', 999_999L, 'https://tail.org/end', 'tail')",
                    context
            );
            engine.execute("ALTER TABLE native_oom CONVERT PARTITION TO PARQUET WHERE ts < '2024-05-01'", context);
            // Add DOUBLE column after Parquet conversion (absent in existing Parquet partitions).
            engine.execute("ALTER TABLE native_oom ADD COLUMN added_dbl DOUBLE", context);

            final String prevMode = configuration.getBatchReadMode().getName();
            for (String readMode : new String[]{"mmap", "io"}) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, readMode);
                try {
                    assertMatchesLegacyWithToTopAndReuse(
                            compiler,
                            context,
                            "SELECT ts, added_dbl, event_time, url FROM native_oom WHERE url LIKE '%google%' ORDER BY added_dbl ASC NULLS FIRST, event_time ASC LIMIT 10"
                    );
                    assertMatchesLegacyWithToTopAndReuse(
                            compiler,
                            context,
                            "SELECT ts, added_dbl, event_time, url FROM native_oom WHERE url LIKE '%google%' ORDER BY added_dbl ASC NULLS LAST, event_time ASC LIMIT 10"
                    );
                } finally {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, prevMode);
                }
            }

            // OOM and cancellation in io mode must leak zero native memory and leave table healthy.
            final String sql = "SELECT * FROM native_oom WHERE url LIKE '%google%' ORDER BY event_time LIMIT 10";
            final QueryEngine prev = context.getQueryEngine();
            final SqlExecutionCircuitBreaker prevBreaker = context.getCircuitBreaker();
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                final AtomicBooleanCircuitBreaker cb = new AtomicBooleanCircuitBreaker(engine);
                ((SqlExecutionContextImpl) context).with(cb);
                try (RecordCursorFactory f = compiler.compile(sql, context).getRecordCursorFactory();
                     RecordCursor c = f.getCursor(context)) {
                    cb.cancel();
                    while (c.hasNext()) {
                        // cancelled
                    }
                    Assert.fail("expected cancellation");
                } catch (CairoException e) {
                    Assert.assertTrue("expected interruption, got: " + e.getMessage(), e.isInterruption());
                } finally {
                    cb.reset();
                    ((SqlExecutionContextImpl) context).with(prevBreaker);
                }

                try (RecordCursorFactory f = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (long limit : new long[]{4_096, 65_536}) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                        boolean isOom = false;
                        try (RecordCursor c = f.getCursor(context)) {
                            while (c.hasNext()) {
                                // drive execution
                            }
                        } catch (CairoException e) {
                            Assert.assertTrue("expected OOM, got: " + e.getMessage(), e.isOutOfMemory());
                            isOom = true;
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                        Assert.assertTrue("expected OOM under limit=" + limit, isOom);
                        Assert.assertNull("memory tracker must be cleared", context.getMemoryTracker());
                    }
                }
                assertMatchesLegacyWithToTopAndReuse(compiler, context, sql);
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, prevMode);
                ((SqlExecutionContextImpl) context).with(prevBreaker);
                context.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testNonWindowedMmapPrefilterRowOffsetGreaterThanZero() throws Exception {
        for (int workers : new int[]{1, 4}) {
            runParallel(workers, (engine, compiler, context) -> {
                // 12 RGs x 4_000 rows = 48_000 rows in a single inactive Parquet partition.
                // Under mmap with queryMemoryLimitBytes = 0, RangeSelection runs non-windowed (DECODE_WINDOWS == 0).
                // On a backward scan with LIMIT 42_500 (or LIMIT -42_500 via tailCursor), RGs 11..2 (40_000 rows)
                // tighten the Top-K bar to event_time <= 290, and RG 1 (rows 4_000..7_999) is claimed with
                // row = 1_500 > 0, rowHi = 4_000. Its 3 winners at RG-local rows 1_550, 1_650, 1_750 carry unique
                // URLs/payloads distinct from 3_050, 3_150, 3_250 (+1_500) so any offset mismatch fails immediately.
                final String tbl = "nonwin_row_gt_zero_" + workers;
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4_000);
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 16_384);
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "snappy");
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_MIN_COMPRESSION_RATIO, "0.0");
                try {
                    engine.execute(
                            "CREATE TABLE " + tbl + " ("
                                    + "ts TIMESTAMP, "
                                    + "event_time LONG, "
                                    + "url VARCHAR, "
                                    + "payload VARCHAR"
                                    + ") TIMESTAMP(ts) PARTITION BY YEAR",
                            context
                    );
                    engine.execute(
                            "INSERT INTO " + tbl + " "
                                    + "SELECT timestamp_sequence('2024-01-01T00:00:00', 1_000_000L), "
                                    + "CASE "
                                    + "  WHEN x = 6_051 THEN 10L "
                                    + "  WHEN x = 6_151 THEN 20L "
                                    + "  WHEN x = 6_251 THEN 30L "
                                    + "  WHEN x <= 4_000 AND x % 400 = 0 THEN (200L + x / 40) "
                                    + "  WHEN (x - 1) % 4_000 = 0 THEN 50L "
                                    + "  ELSE (500_000L + x) "
                                    + "END, "
                                    + "CASE "
                                    + "  WHEN x IN (6_051, 6_151, 6_251) "
                                    + "    THEN 'https://google.com/row_gt_zero_winner_' || x::VARCHAR || '/' || rpad(x::VARCHAR, 150, 'w') "
                                    + "  WHEN x <= 4_000 AND x % 400 = 0 "
                                    + "    THEN 'https://google.com/rg0_seed_' || x::VARCHAR || '/' || rpad(x::VARCHAR, 150, 'g') "
                                    + "  ELSE 'https://other.org/row_' || x::VARCHAR || '/' || rpad(x::VARCHAR, 150, 'o') "
                                    + "END, "
                                    + "'pay_' || x::VARCHAR || '_' || rpad(x::VARCHAR, 120, 'p') "
                                    + "FROM long_sequence(48_000)",
                            context
                    );
                    engine.execute(
                            "INSERT INTO " + tbl + " VALUES ('2025-01-01T00:00:00', 999_999L, 'https://tail.org/end', 'tail')",
                            context
                    );
                    engine.execute("ALTER TABLE " + tbl + " CONVERT PARTITION TO PARQUET WHERE ts < '2025-01-01'", context);
                } finally {
                    setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
                    setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 1_048_576);
                    setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "lz4_raw");
                    setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_MIN_COMPRESSION_RATIO, "1.2");
                }

                final String prevMode = configuration.getBatchReadMode().getName();
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                try {
                    // 1. Direct non-windowed mmap Top-K bar prefilter (drawsInTurns forces isWholeFrameRequired() so
                    //    isWindowedMorsel() == false -> DECODE_WINDOWS == 0 -> RangeSelection.tryOpenNonWindowedPrefilter()).
                    final String nonWinSql = "SELECT ts, event_time, url, payload, (rnd_int(0, 1, 0) * 0) r "
                            + "FROM " + tbl + " "
                            + "WHERE url LIKE '%google%' AND rnd_int(0, 1, 0) >= 0 "
                            + "ORDER BY event_time ASC, payload ASC LIMIT 10";
                    final PlanAnalysis nonWinMetrics = assertMatchesLegacyWithToTopAndReuse(compiler, context, nonWinSql);
                    Assert.assertEquals(
                            "expected non-windowed mmap execution (DECODE_WINDOWS == 0)",
                            0L,
                            nonWinMetrics.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS)
                    );

                    // 2. Non-windowed mmap Top-K bar prefilter with multi-interval timestamp filter so RG 0 tightens
                    //    the bar and the second interval starts mid-RG 1 (parquetRowGroupLo > 0).
                    final String intervalNonWinSql = "SELECT ts, event_time, url, payload, (rnd_int(0, 1, 0) * 0) r "
                            + "FROM " + tbl + " "
                            + "WHERE (ts < '2024-01-01T01:06:40' OR ts >= '2024-01-01T01:31:40') "
                            + "AND url LIKE '%google%' AND rnd_int(0, 1, 0) >= 0 "
                            + "ORDER BY event_time ASC, payload ASC LIMIT 10";
                    final PlanAnalysis intervalMetrics = assertMatchesLegacyWithToTopAndReuse(compiler, context, intervalNonWinSql);
                    Assert.assertEquals(
                            "expected non-windowed mmap execution on multi-interval scan (DECODE_WINDOWS == 0)",
                            0L,
                            intervalMetrics.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS)
                    );

                    // 3. Direct coordinate-space verification for tryOpenNonWindowedPrefilter() with BOTH
                    //    rgLo = 500 > 0 AND frame-relative slice row = 1_500 > 0:
                    //    ParquetMorselDecoder.decode(frame, prefilterCols, row, rowHi) decodes [rgLo+row, rgLo+rowHi)
                    //    with frameRowLo = row and binds rowGroupLo = rgLo (NOT rgLo + row), so populateIncludedColumns()
                    //    MUST receive frame-relative offsets (row + prefilterRows[i]) in prefilterKeptLongs.
                    if (workers == 1) {
                        final QueryEngine prevEngine = context.getQueryEngine();
                        context.setQueryEngine(QueryEngine.LEGACY);
                        try (
                                RecordCursorFactory f = compiler.compile("SELECT * FROM " + tbl + " WHERE ts < '2025-01-01'", context).getRecordCursorFactory();
                                PageFrameCursor pfc = f.getPageFrameCursor(context, PartitionFrameCursorFactory.ORDER_ASC);
                                ParquetColumnResolver resolver = new ParquetColumnResolver(configuration);
                                ParquetFrameBuffers buffers = new ParquetFrameBuffers(resolver);
                                DirectLongList keptLongs = new DirectLongList(4, MemoryTag.NATIVE_DEFAULT)
                        ) {
                            final PageFrame pf = pfc.next();
                            Assert.assertNotNull(pf);
                            final ParquetPartitionDecoder decoder = (ParquetPartitionDecoder) pf.getParquetDecoder();
                            Assert.assertNotNull(decoder);
                            final ColumnMapping mapping = pfc.getColumnMapping();
                            final IntList types = new IntList();
                            for (int c = 0; c < 4; c++) {
                                types.add(f.getMetadata().getColumnType(c));
                            }
                            final IntHashSet prefilterCols = new IntHashSet();
                            prefilterCols.add(1); // event_time
                            final IntHashSet payloadCols = new IntHashSet();
                            payloadCols.add(0); // ts
                            payloadCols.add(2); // url
                            payloadCols.add(3); // payload

                            final int rg = 1; // rows 4_000..7_999 (1-based x = 4_001..8_000)
                            final int rgLo = 500;
                            final int rgHi = 4_000;
                            final int row = 1_500; // frame-relative start -> RG-local row 2_000 (x = 6_001)
                            final int rowHi = 3_500; // frame-relative end -> RG-local row 4_000 (x = 8_000)

                            resolver.of(mapping, types, null, false);
                            buffers.reopen(null);
                            resolver.openParquet(decoder, prefilterCols);
                            buffers.decode(rg, rgLo + row, rgLo + rowHi, row, null, false);

                            // Winner rows in RG 1 are x = 6_051, 6_151, 6_251 -> RG-local 2_050, 2_150, 2_250
                            // -> prefilterRows = [50, 150, 250] -> frame-relative row + prefilterRows = [1_550, 1_650, 1_750].
                            final long keyAddr = buffers.getPageAddresses().get(1);
                            Assert.assertEquals(10L, Unsafe.getUnsafe().getLong(keyAddr + (1_550L << 3)));
                            Assert.assertEquals(20L, Unsafe.getUnsafe().getLong(keyAddr + (1_650L << 3)));
                            Assert.assertEquals(30L, Unsafe.getUnsafe().getLong(keyAddr + (1_750L << 3)));

                            keptLongs.add(row + 50L);
                            keptLongs.add(row + 150L);
                            keptLongs.add(row + 250L);
                            resolver.openParquet(decoder, payloadCols, true, false);
                            buffers.decodeRemainingColumns(prefilterCols, rg, rgLo, rgHi, keptLongs, false, false);

                            // Verify ts column (column 0, packed slots 0..2) decoded EXACT RG rows 2_050, 2_150, 2_250
                            // (global 0-based rows 6_050, 6_150, 6_250 from 2024-01-01T00:00:00 @ 1s step).
                            final long baseTs = io.questdb.std.datetime.microtime.MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
                            final long tsAddr = buffers.getPageAddresses().get(0);
                            Assert.assertEquals(baseTs + 6_050L * 1_000_000L, Unsafe.getUnsafe().getLong(tsAddr));
                            Assert.assertEquals(baseTs + 6_150L * 1_000_000L, Unsafe.getUnsafe().getLong(tsAddr + 8L));
                            Assert.assertEquals(baseTs + 6_250L * 1_000_000L, Unsafe.getUnsafe().getLong(tsAddr + 16L));
                        } finally {
                            context.setQueryEngine(prevEngine);
                        }
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, prevMode);
                }
            });
        }
    }

    @Test
    public void testTopKBarPrefilterAlterColumnTypeOnParquetPartition() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 2_000);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 16_384);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "snappy");
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_MIN_COMPRESSION_RATIO, "0.0");
            try {
                engine.execute(
                        "CREATE TABLE alter_type_pq ("
                                + "ts TIMESTAMP, "
                                + "k_int INT, "
                                + "k_ts TIMESTAMP, "
                                + "k_flt FLOAT, "
                                + "url VARCHAR, "
                                + "payload VARCHAR"
                                + ") TIMESTAMP(ts) PARTITION BY YEAR",
                        context
                );
                engine.execute(
                        "INSERT INTO alter_type_pq "
                                + "SELECT timestamp_sequence('2024-01-01T00:00:00', 1_000_000L), "
                                + "CASE WHEN x <= 2_000 THEN x::INT WHEN (x - 1) % 2_000 = 0 THEN 10 ELSE (200_000 + x)::INT END, "
                                + "CASE WHEN x <= 2_000 THEN (x * 1_000L)::TIMESTAMP WHEN (x - 1) % 2_000 = 0 THEN (1_000L)::TIMESTAMP ELSE ((500_000L + x) * 1_000L)::TIMESTAMP END, "
                                + "CASE WHEN x <= 2_000 THEN (x * 0.5)::FLOAT WHEN (x - 1) % 2_000 = 0 THEN 1.0::FLOAT ELSE (200000.0 + x)::FLOAT END, "
                                + "CASE WHEN x % 40 = 0 THEN rpad('https://google.com/alt/' || x::VARCHAR, 150, 'g') ELSE rpad('https://other.org/alt/' || x::VARCHAR, 150, 'o') END, "
                                + "rpad('alt_pay_' || x::VARCHAR, 120, 'p') "
                                + "FROM long_sequence(16_000)",
                        context
                );
                engine.execute(
                        "INSERT INTO alter_type_pq VALUES ('2025-01-01T00:00:00', 999_999, '2025-01-01T00:00:00', 999999.0::FLOAT, 'https://tail.org/end', 'tail')",
                        context
                );
                engine.execute("ALTER TABLE alter_type_pq CONVERT PARTITION TO PARQUET WHERE ts < '2025-01-01'", context);
                // Widen key columns after Parquet conversion so Parquet source types differ from table schema types.
                engine.execute("ALTER TABLE alter_type_pq ALTER COLUMN k_int TYPE LONG", context);
                engine.execute("ALTER TABLE alter_type_pq ALTER COLUMN k_ts TYPE TIMESTAMP_NS", context);
                engine.execute("ALTER TABLE alter_type_pq ALTER COLUMN k_flt TYPE DOUBLE", context);
                engine.execute(
                        "INSERT INTO alter_type_pq VALUES ('2025-01-02T00:00:00', 5L, '1970-01-01T00:00:00.000500000Z', 0.25, 'https://google.com/native_2025', 'native_winner')",
                        context
                );
            } finally {
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 1_048_576);
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "lz4_raw");
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_MIN_COMPRESSION_RATIO, "1.2");
            }

            final String prevMode = configuration.getBatchReadMode().getName();
            for (String readMode : new String[]{"mmap", "io"}) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, readMode);
                try {
                    assertMatchesLegacyWithToTopAndReuse(
                            compiler,
                            context,
                            "SELECT ts, k_int, url, payload FROM alter_type_pq WHERE url LIKE '%google%' ORDER BY k_int ASC NULLS LAST, payload ASC LIMIT 10"
                    );
                    assertMatchesLegacyWithToTopAndReuse(
                            compiler,
                            context,
                            "SELECT ts, k_ts, url, payload FROM alter_type_pq WHERE url LIKE '%google%' ORDER BY k_ts ASC NULLS LAST, payload ASC LIMIT 10"
                    );
                    assertMatchesLegacyWithToTopAndReuse(
                            compiler,
                            context,
                            "SELECT ts, k_flt, url, payload FROM alter_type_pq WHERE url LIKE '%google%' ORDER BY k_flt DESC NULLS FIRST, payload ASC LIMIT 10"
                    );
                } finally {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, prevMode);
                }
            }
        });
    }

    @Test
    public void testZeroSeesawTwoFixedWidthColumnsRetainsAsyncPrefetch() throws Exception {
        final int prevReadWorkers = configuration.getBatchReadWorkerCount();
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
        try {
            runParallel(4, (engine, compiler, context) -> {
                // 16 overlapping RGs with only fixed-width columns projected in a 2-column Top-K query:
                // RangeSelection skips 2-phase bar prefiltering (LATE_WINDOWS == 0), and BOTH IoParquetScan
                // and IoTableScan must keep async row-group read-ahead prefetch active (zero seesaw).
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 2_000);
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 16_384);
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "snappy");
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_MIN_COMPRESSION_RATIO, "0.0");
                try {
                    engine.execute(
                            "CREATE TABLE fixed_two_col_pq ("
                                    + "event_time LONG, "
                                    + "id INT"
                                    + ")",
                            context
                    );
                    engine.execute(
                            "INSERT INTO fixed_two_col_pq "
                                    + "SELECT CASE WHEN (x - 1) % 2_000 = 0 THEN 10L ELSE (x % 500)::LONG + 100L END, "
                                    + "x::INT "
                                    + "FROM long_sequence(32_000)",
                            context
                    );
                    writeSnappyParquet(engine, "fixed_two_col_pq", "fixed_two_col.parquet", 2_000, 16_384);
                    engine.execute(
                            "CREATE TABLE fixed_two_col ("
                                    + "ts TIMESTAMP, "
                                    + "event_time LONG, "
                                    + "id INT, "
                                    + "extra VARCHAR"
                                    + ") TIMESTAMP(ts) PARTITION BY YEAR",
                            context
                    );
                    engine.execute(
                            "INSERT INTO fixed_two_col "
                                    + "SELECT timestamp_sequence('2024-01-01T00:00:00', 1_000_000L), "
                                    + "CASE WHEN (x - 1) % 2_000 = 0 THEN 10L ELSE (x % 500)::LONG + 100L END, "
                                    + "x::INT, "
                                    + "'unused_' || x::VARCHAR "
                                    + "FROM long_sequence(32_000)",
                            context
                    );
                    engine.execute(
                            "INSERT INTO fixed_two_col VALUES ('2025-01-01T00:00:00', 999_999L, 999_999, 'tail')",
                            context
                    );
                    engine.execute("ALTER TABLE fixed_two_col CONVERT PARTITION TO PARQUET WHERE ts < '2025-01-01'", context);
                } finally {
                    setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
                    setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 1_048_576);
                    setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "lz4_raw");
                    setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_MIN_COMPRESSION_RATIO, "1.2");
                }

                final String prevMode = configuration.getBatchReadMode().getName();
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
                try {
                    // 1. IoParquetScan (read_parquet) with 2 fixed-width columns (computed secondary projection keeps
                    //    retainer == null while wiring topKOrderBy onto event_time -> exercises copyPrefetchColumns()).
                    AbstractTableScan.resetGlobalIoRowGroupPrefetches();
                    final PlanAnalysis pqMetrics = assertMatchesLegacyWithToTopAndReuse(
                            compiler,
                            context,
                            "SELECT event_time, id + 1 AS id1 FROM read_parquet('fixed_two_col.parquet', true) ORDER BY event_time ASC, id1 ASC LIMIT 10"
                    );
                    Assert.assertEquals(
                            "2-fixed-width-column Top-K must stay single-phase (LATE_WINDOWS == 0)",
                            0L,
                            pqMetrics.getMetric(PlanAnalysis.Metric.LATE_WINDOWS)
                    );
                    Assert.assertTrue(
                            "IoParquetScan must keep async row-group read-ahead enabled on 2 fixed-width columns",
                            AbstractTableScan.getGlobalIoRowGroupPrefetches() > 0
                    );

                    // 2. IoTableScan (native FORMAT PARQUET in io mode) with 2 fixed-width columns.
                    AbstractTableScan.resetGlobalIoRowGroupPrefetches();
                    final PlanAnalysis tblMetrics = assertMatchesLegacyWithToTopAndReuse(
                            compiler,
                            context,
                            "SELECT event_time, id FROM fixed_two_col ORDER BY event_time ASC, id ASC LIMIT 10"
                    );
                    Assert.assertEquals(
                            "native 2-fixed-width-column Top-K must stay single-phase (LATE_WINDOWS == 0)",
                            0L,
                            tblMetrics.getMetric(PlanAnalysis.Metric.LATE_WINDOWS)
                    );
                    Assert.assertTrue(
                            "IoTableScan must keep async row-group read-ahead enabled on 2 fixed-width columns",
                            AbstractTableScan.getGlobalIoRowGroupPrefetches() > 0
                    );
                } finally {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, prevMode);
                }
            });
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, prevReadWorkers);
        }
    }
}
