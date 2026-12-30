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
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.plan.BatchExplain;
import io.questdb.griffin.batch.plan.BatchJsonExplain;
import io.questdb.griffin.batch.plan.BatchPlannerTestHooks;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.LongList;
import io.questdb.std.ObjList;
import io.questdb.std.PerQueryMemoryTrackerProvider;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Verifies the four batch EXPLAIN / EXPLAIN ANALYZE upgrades:
 * <ol>
 *   <li>Adaptive ASCII {@code us}/{@code ms}/{@code s} time formatting plus {@code CPU Time} and {@code Wall Time}.</li>
 *   <li>{@code Peak Mem} and scan {@code Read Mode} / {@code Bytes Read} / {@code Skipped} with zero non-ANALYZE overhead.</li>
 *   <li>Compact {@code Seg} column on parallel multi-segment plans, omitted on single-thread / single-segment plans.</li>
 *   <li>Enriched, RFC-8259 valid JSON for {@code EXPLAIN (FORMAT JSON)} and {@code EXPLAIN (ANALYZE, FORMAT JSON)},
 *       leaving {@code LEGACY} untouched.</li>
 * </ol>
 */
public class BatchExplainUpgradesTest extends AbstractCairoTest {

    @Test
    public void testAdaptiveBytesFormattingBoundaries() {
        final Object[][] cases = {
                {-1L, ""},
                {Long.MIN_VALUE, ""},
                {0L, "0 B"},
                {1L, "1 B"},
                {512L, "512 B"},
                {1_023L, "1023 B"},
                {1_024L, "1.0 KiB"},
                {1_536L, "1.5 KiB"},
                {10_240L, "10.0 KiB"},
                // Exact rounding carry-over threshold at 1023.9 KiB vs 1.0 MiB:
                // (972 * 10 + 512) >>> 10 == 9 -> 1,023.9 KiB; (973 * 10 + 512) >>> 10 == 10 -> 1.0 MiB
                {1_023L * 1_024L + 972L, "1,023.9 KiB"},
                {1_023L * 1_024L + 973L, "1.0 MiB"},
                // 1024 * 1024 - 1 promotes cleanly to 1.0 MiB instead of 1024.0 KiB
                {(1L << 20) - 1L, "1.0 MiB"},
                {1L << 20, "1.0 MiB"},
                {1_572_864L, "1.5 MiB"},
                {(1L << 30) - 1L, "1.0 GiB"},
                {1L << 30, "1.0 GiB"},
                {1L << 40, "1.0 TiB"},
                {1L << 50, "1.0 PiB"},
                {1L << 60, "1.0 EiB"},
                {(1L << 60) + (1L << 59), "1.5 EiB"},
                {(1L << 60) + ((1L << 60) - 1L), "2.0 EiB"},
                {Long.MAX_VALUE, "8.0 EiB"},
        };
        final StringSink sink = new StringSink();
        for (Object[] c : cases) {
            final long bytes = (Long) c[0];
            final String expected = (String) c[1];
            sink.clear();
            BatchExplain.formatBytes(bytes, sink);
            final String actual = sink.toString();
            Assert.assertEquals("bytes=" + bytes, expected, actual);
            assertStrictlyAscii(actual);
        }
    }

    @Test
    public void testAdaptiveTimeFormattingBoundaries() {
        final Object[][] cases = {
                {-1L, ""},
                {Long.MIN_VALUE, ""},
                {0L, "0.0 us"},
                {1L, "0.0 us"},
                {49L, "0.0 us"},
                {50L, "0.1 us"},
                {500L, "0.5 us"},
                {12_345L, "12.3 us"},
                {999_949L, "999.9 us"},
                // Boundary promotion to ms (never 1000.0 us)
                {999_950L, "1.0 ms"},
                {1_000_000L, "1.0 ms"},
                {1_500_000L, "1.5 ms"},
                {42_149_999L, "42.1 ms"},
                {999_949_999L, "999.9 ms"},
                // Boundary promotion to s (never 1000.0 ms)
                {999_950_000L, "1.00 s"},
                {1_000_000_000L, "1.00 s"},
                {2_500_000_000L, "2.50 s"},
                {1_234_567_890_123L, "1,234.57 s"},
                {Long.MAX_VALUE, "9,223,372,036.85 s"},
        };
        final StringSink sink = new StringSink();
        for (Object[] c : cases) {
            final long nanos = (Long) c[0];
            final String expected = (String) c[1];
            sink.clear();
            BatchExplain.formatTime(nanos, sink);
            final String actual = sink.toString();
            Assert.assertEquals("nanos=" + nanos, expected, actual);
            Assert.assertEquals("timeWidth(" + nanos + ")", actual.length(), BatchExplain.timeWidth(nanos));
            assertStrictlyAscii(actual);
            Assert.assertFalse("must not contain non-ASCII micro sign", actual.contains("\u00b5"));
        }
    }

    @Test
    public void testCpuTimeAndWallTimeSummaryParallelAndSingleThread() throws Exception {
        runOnWorkers(4, (compiler, context) -> {
            context.getCairoEngine().execute("""
                    CREATE TABLE t AS (
                        SELECT (x % 50)::INT k, x v, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(40_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);

            // Parallel multi-segment plan
            final String parallelText = explainText(compiler, context, "EXPLAIN ANALYZE SELECT k, sum(v) FROM t GROUP BY k");
            assertStrictlyAsciiExceptBoxChars(parallelText);
            TestUtils.assertContains(parallelText, "CPU Time: ");
            TestUtils.assertContains(parallelText, ", Wall Time: ");
            TestUtils.assertContains(parallelText, ", Peak Mem: ");
            TestUtils.assertContains(parallelText, "| Seg |");

            final String parallelJson = explainJson(compiler, context, "EXPLAIN (ANALYZE, FORMAT JSON) SELECT k, sum(v) FROM t GROUP BY k");
            final Map<String, Object> top = parseTopJsonObject(parallelJson);
            final long cpuNs = getLong(top, "cpuTimeNs");
            final long wallNs = getLong(top, "wallTimeNs");
            final long peakMem = getLong(top, "peakMemoryBytes");
            Assert.assertTrue("cpuTimeNs must be >= 0", cpuNs >= 0);
            Assert.assertTrue("wallTimeNs must be >= 0", wallNs >= 0);
            Assert.assertTrue("peakMemoryBytes must be >= 0", peakMem >= 0);
            Assert.assertEquals(formatTime(cpuNs), top.get("cpuTime"));
            Assert.assertEquals(formatTime(wallNs), top.get("wallTime"));
            Assert.assertEquals(formatBytes(peakMem), top.get("peakMemory"));

            @SuppressWarnings("unchecked")
            final Map<String, Object> planNode = (Map<String, Object>) top.get("Plan");
            Assert.assertEquals(cpuNs, sumTreeTimeNs(planNode));

            // Single-thread plan: CPU Time & Wall Time present, Seg omitted
            final String serialText = explainText(compiler, context, "EXPLAIN ANALYZE SELECT /*+ parallel(1) */ k, sum(v) FROM t GROUP BY k");
            TestUtils.assertContains(serialText, "CPU Time: ");
            TestUtils.assertContains(serialText, ", Wall Time: ");
            TestUtils.assertContains(serialText, ", Peak Mem: ");
            TestUtils.assertNotContains(serialText, "| Seg |");

            final String serialJson = explainJson(compiler, context, "EXPLAIN (ANALYZE, FORMAT JSON) SELECT /*+ parallel(1) */ k, sum(v) FROM t GROUP BY k");
            final Map<String, Object> serialTop = parseTopJsonObject(serialJson);
            @SuppressWarnings("unchecked")
            final Map<String, Object> serialRoot = (Map<String, Object>) serialTop.get("Plan");
            Assert.assertFalse("single-thread JSON must omit segment", serialRoot.containsKey("segment"));
            Assert.assertEquals(getLong(serialTop, "cpuTimeNs"), sumTreeTimeNs(serialRoot));
        });
    }

    @Test
    public void testExplainJsonStructureEscapingAndParserSyntax() throws Exception {
        runOnWorkers(4, (compiler, context) -> {
            context.getCairoEngine().execute("""
                    CREATE TABLE t AS (
                        SELECT (x % 5)::INT k, x v, ('val_' || (x % 3))::VARCHAR s, (x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(2_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            context.getCairoEngine().execute("""
                    CREATE TABLE d AS (
                        SELECT x::INT k, x * 10 n FROM long_sequence(5)
                    )""", context);

            // 1. Special characters requiring JSON escaping: quotes, backslashes, and tabs/newlines in predicates
            final String escapeSql = "SELECT k AS \"col\"\"1\", s FROM t WHERE s = 'a\"b\\c' OR s = 'line1\nline2\ttab'";
            final String escapeJson = explainJson(compiler, context, "EXPLAIN (FORMAT JSON) " + escapeSql);
            final Map<String, Object> escapeTop = parseTopJsonObject(escapeJson);
            @SuppressWarnings("unchecked")
            final Map<String, Object> escapeRoot = (Map<String, Object>) escapeTop.get("Plan");
            Assert.assertEquals("Ordered Gather", escapeRoot.get("Node Type"));
            Assert.assertEquals("S0", escapeRoot.get("segment"));
            // Verify JSON parsed cleanly and preserved quotes, backslashes, and control chars inside predicates
            final Map<String, Object> scanNode = findNodeByType(escapeRoot, "Table Scan");
            Assert.assertNotNull(scanNode);
            @SuppressWarnings("unchecked")
            final Map<String, Object> scanPreds = (Map<String, Object>) scanNode.get("predicates");
            Assert.assertNotNull(scanPreds);
            final String filter = (String) scanPreds.get("filter");
            TestUtils.assertContains(filter, "a\"b\\c");
            TestUtils.assertContains(filter, "line1\nline2\ttab");

            final String expectedMode = configuration.getBatchReadMode().getName();
            // 2. Multi-segment JOIN + GROUP BY under both EXPLAIN (ANALYZE, FORMAT JSON) and EXPLAIN (FORMAT JSON, ANALYZE)
            final String joinSql = "SELECT t.k, sum(t.v + d.n) total FROM t JOIN d ON t.k = d.k GROUP BY t.k";
            for (String prefix : new String[]{
                    "EXPLAIN (ANALYZE, FORMAT JSON) ",
                    "EXPLAIN (FORMAT JSON, ANALYZE) ",
                    "EXPLAIN ANALYZE (FORMAT JSON) "
            }) {
                final String json = explainJson(compiler, context, prefix + joinSql);
                final Map<String, Object> top = parseTopJsonObject(json);
                Assert.assertTrue(prefix, top.containsKey("cpuTimeNs"));
                Assert.assertTrue(prefix, top.containsKey("wallTimeNs"));
                Assert.assertTrue(prefix, top.containsKey("peakMemoryBytes"));
                @SuppressWarnings("unchecked")
                final Map<String, Object> root = (Map<String, Object>) top.get("Plan");
                Assert.assertEquals("S0", root.get("segment"));
                final Map<String, Object> hashJoin = findNodeByType(root, "Hash Join");
                Assert.assertNotNull(prefix, hashJoin);
                Assert.assertEquals("S1", hashJoin.get("segment"));
                final Map<String, Object> hashBuild = findNodeByType(root, "Hash Build");
                Assert.assertNotNull(prefix, hashBuild);
                Assert.assertEquals("S2", hashBuild.get("segment"));
                final Map<String, Object> scan = findNodeByType(hashJoin, "Table Scan");
                Assert.assertNotNull(prefix, scan);
                Assert.assertEquals(prefix, expectedMode, scan.get("readMode"));
                Assert.assertEquals(prefix, "native", scan.get("storageFormat"));
                Assert.assertTrue(prefix, getLong(scan, "bytesRead") > 0);
            }

            // 3. Multiple window definitions with duplicate detail keys produce a JSON array without duplicate keys
            final String winSql = "SELECT k, sum(v) OVER (PARTITION BY k ORDER BY ts) s1, avg(v) OVER (PARTITION BY k ORDER BY ts) s2 FROM t";
            final String winJson = explainJson(compiler, context, "EXPLAIN (FORMAT JSON) " + winSql);
            // Strict parser rejects duplicate keys; succeeding proves repeated detail keys were grouped cleanly
            final Map<String, Object> winTop = parseTopJsonObject(winJson);
            Assert.assertNotNull(winTop.get("Plan"));

            // 4. PostgreSQL-style EXPLAIN (ANALYZE), EXPLAIN (ANALYZE, FORMAT BASIC), EXPLAIN (ANALYZE, FORMAT ALL)
            final String pgAnalyzeText = explainText(compiler, context, "EXPLAIN (ANALYZE) SELECT count() FROM t");
            TestUtils.assertContains(pgAnalyzeText, "CPU Time: ");
            TestUtils.assertContains(pgAnalyzeText, "Wall Time: ");
            final String pgBasic = explainText(compiler, context, "EXPLAIN (ANALYZE, FORMAT BASIC) SELECT k, v FROM t WHERE v > 10");
            TestUtils.assertContains(pgBasic, "CPU Time: ");
            TestUtils.assertNotContains(pgBasic, "read mode:");
            final String pgAll = explainText(compiler, context, "EXPLAIN (ANALYZE, FORMAT ALL) SELECT k, v FROM t WHERE v > 10");
            TestUtils.assertContains(pgAll, "output: ");
            TestUtils.assertContains(pgAll, "read mode: " + expectedMode + " (native)");

            // 5. Parser error cases & positions
            assertCompileFails(compiler, context, "EXPLAIN (ANALYZE, ANALYZE) SELECT 1", 18, "duplicate explain option: analyze");
            assertCompileFails(compiler, context, "EXPLAIN ANALYZE (ANALYZE) SELECT 1", 17, "duplicate explain option: analyze");
            assertCompileFails(compiler, context, "EXPLAIN (FORMAT JSON, FORMAT TEXT) SELECT 1", 22, "duplicate explain option: format");
            assertCompileFails(compiler, context, "EXPLAIN (ANALYZE, UNKNOWN) SELECT 1", 18, "unexpected explain option found");
            assertCompileFails(compiler, context, "EXPLAIN (ANALYZE,) SELECT 1", 17, "unexpected explain option found");
            assertCompileFails(compiler, context, "EXPLAIN (ANALYZE) INSERT INTO d VALUES (9, 90)", 18,
                    "EXPLAIN ANALYZE runs the statement and supports SELECT queries only");

            // 6. Table named "analyze" with EXPLAIN (analyze) still works as implicit SELECT
            context.getCairoEngine().execute("CREATE TABLE \"analyze\" (a INT)", context);
            final String implicitTablePlan = explainText(compiler, context, "EXPLAIN (analyze)");
            TestUtils.assertContains(implicitTablePlan, "analyze");
            TestUtils.assertNotContains(implicitTablePlan, "Wall Time:");

            // 7. LEGACY engine rejects EXPLAIN (ANALYZE, FORMAT JSON) pointing at ANALYZE
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.LEGACY);
            try {
                assertCompileFails(compiler, context, "EXPLAIN (ANALYZE, FORMAT JSON) SELECT 1", 9,
                        "EXPLAIN ANALYZE needs the batch query engine [engine=LEGACY]");
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testLegacyExplainAndJsonUntouched() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::INT k, x v, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            final StringSink sink = new StringSink();
            printSql("EXPLAIN SELECT k, sum(v) FROM t WHERE k > 10 GROUP BY k", sink);
            final String legacyText = sink.toString();
            TestUtils.assertNotContains(legacyText, "| Seg |");
            TestUtils.assertNotContains(legacyText, "| Operation");
            TestUtils.assertContains(legacyText, "Group By");
            TestUtils.assertContains(legacyText, "PageFrame");

            sink.clear();
            printSql("EXPLAIN (FORMAT JSON) SELECT * FROM t WHERE k > 10", sink);
            final String legacyJson = sink.toString();
            TestUtils.assertContains(legacyJson, "\"Plan\": {");
            TestUtils.assertNotContains(legacyJson, "\"id\":");
            TestUtils.assertNotContains(legacyJson, "\"segment\":");
            TestUtils.assertNotContains(legacyJson, "\"cpuTimeNs\":");
            TestUtils.assertNotContains(legacyJson, "\"readMode\":");
        });
    }

    @Test
    public void testPeakMemoryTrackedAndZeroOverheadWithoutAnalyze() throws Exception {
        runOnWorkers(4, (compiler, context) -> {
            context.getCairoEngine().execute("""
                    CREATE TABLE t AS (
                        SELECT x k, x * 2 v, ('payload_' || x)::VARCHAR s, (x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(50_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);

            // Plain EXPLAIN must emit no runtime metrics
            final String plainText = explainText(compiler, context, "EXPLAIN SELECT k, sum(v) FROM t GROUP BY k");
            TestUtils.assertNotContains(plainText, "CPU Time:");
            TestUtils.assertNotContains(plainText, "Wall Time:");
            TestUtils.assertNotContains(plainText, "Peak Mem:");
            TestUtils.assertNotContains(plainText, "read mode:");
            TestUtils.assertNotContains(plainText, "bytes read:");
            TestUtils.assertNotContains(plainText, "skipped:");

            final String plainJson = explainJson(compiler, context, "EXPLAIN (FORMAT JSON) SELECT k, sum(v) FROM t GROUP BY k");
            final Map<String, Object> plainTop = parseTopJsonObject(plainJson);
            Assert.assertFalse(plainTop.containsKey("cpuTimeNs"));
            Assert.assertFalse(plainTop.containsKey("wallTimeNs"));
            Assert.assertFalse(plainTop.containsKey("peakMemoryBytes"));
            @SuppressWarnings("unchecked")
            final Map<String, Object> plainScan = findNodeByType((Map<String, Object>) plainTop.get("Plan"), "Table Scan");
            Assert.assertNotNull(plainScan);
            Assert.assertFalse(plainScan.containsKey("readMode"));
            Assert.assertFalse(plainScan.containsKey("bytesRead"));

            // Heavy GROUP BY with 50,000 distinct keys has substantial Peak Mem
            final String heavyJson = explainJson(compiler, context, "EXPLAIN (ANALYZE, FORMAT JSON) SELECT k, sum(v) FROM t GROUP BY k");
            final Map<String, Object> heavyTop = parseTopJsonObject(heavyJson);
            final long heavyPeak = getLong(heavyTop, "peakMemoryBytes");
            Assert.assertTrue("50k-key GROUP BY should measure significant peak memory, got " + heavyPeak, heavyPeak > 256 * 1024);

            // Tiny LIMIT 5 query uses far less peak memory than 50k-key GROUP BY
            final String lightJson = explainJson(compiler, context, "EXPLAIN (ANALYZE, FORMAT JSON) SELECT k FROM t LIMIT 5");
            final Map<String, Object> lightTop = parseTopJsonObject(lightJson);
            final long lightPeak = getLong(lightTop, "peakMemoryBytes");
            Assert.assertTrue("heavyPeak=" + heavyPeak + " should exceed lightPeak=" + lightPeak, heavyPeak > lightPeak);

            // Direct factory.getCursor(context) with NO attached MemoryTracker still tracks Peak Mem via fallback tracker
            final SqlExecutionContextImpl noTrackerCtx = new SqlExecutionContextImpl(context.getCairoEngine(), 4);
            noTrackerCtx.with(context.getSecurityContext(), null, null, -1, null);
            noTrackerCtx.setQueryEngine(QueryEngine.BATCH);
            Assert.assertNull(noTrackerCtx.getMemoryTracker());
            final String noTrackerJson = explainJson(compiler, noTrackerCtx, "EXPLAIN (ANALYZE, FORMAT JSON) SELECT k, sum(v) FROM t GROUP BY k");
            final Map<String, Object> noTrackerTop = parseTopJsonObject(noTrackerJson);
            Assert.assertTrue("fallback tracker must measure peak memory", getLong(noTrackerTop, "peakMemoryBytes") > 256 * 1024);

            // Normal SELECT still runs cleanly without analysis
            final String rows = rows(compiler, context, "SELECT count() FROM t");
            Assert.assertEquals("count\n50000\n", rows);
        });
    }

    @Test
    public void testScanReadModeMmapIoDirectIoAndBytesRead() throws Exception {
        for (String mode : new String[]{"mmap", "io", "direct_io"}) {
            final boolean isIo = !mode.equals("mmap");
            final boolean isDirect = mode.equals("direct_io");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
            try {
                runOnWorkers(4, (compiler, context) -> {
                    context.getCairoEngine().execute("""
                            CREATE TABLE nat AS (
                                SELECT x, ('s_' || x)::VARCHAR s, timestamp_sequence('2024-01-01', 3_600_000_000L) ts
                                FROM long_sequence(10_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY""", context);
                    context.getCairoEngine().execute("""
                            CREATE TABLE pq AS (
                                SELECT x, ('p_' || (x % 10))::VARCHAR s, timestamp_sequence('2024-01-01', 1_000_000L) ts
                                FROM long_sequence(10_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY""", context);
                    // Close the 2024-01-01 partition with a later sentinel row so CONVERT PARTITION TO PARQUET converts it.
                    context.getCairoEngine().execute("INSERT INTO pq VALUES (0, 'sentinel', '2024-01-05T00:00:00.000000Z')", context);
                    context.getCairoEngine().execute("ALTER TABLE pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-05'", context);

                    // 1. Native table scan (10,000 LONG rows = 80,000 bytes)
                    final String natText = explainText(compiler, context, "EXPLAIN ANALYZE SELECT sum(x) FROM nat");
                    TestUtils.assertContains(natText, "read mode: " + mode + " (native)\n");
                    TestUtils.assertContains(natText, "bytes read: ");
                    // Under ANALYZE, static "read: io" / "read: direct_io" must not duplicate "read mode:"
                    TestUtils.assertNotContains(natText, "read: io\n");
                    TestUtils.assertNotContains(natText, "read: direct_io\n");
                    final String natJson = explainJson(compiler, context, "EXPLAIN (ANALYZE, FORMAT JSON) SELECT sum(x) FROM nat");
                    final Map<String, Object> natScan = findNodeByType(planOf(parseTopJsonObject(natJson)), "Table Scan");
                    Assert.assertNotNull(mode, natScan);
                    Assert.assertEquals(mode, mode, natScan.get("readMode"));
                    Assert.assertEquals(mode, "native", natScan.get("storageFormat"));
                    final long natBytes = getLong(natScan, "bytesRead");
                    // In mmap, exact column bytes = 10_000 * 8 = 80_000; in io/direct_io, aligned reads are >= 80_000
                    if (!isIo) {
                        Assert.assertEquals(mode, 80_000L, natBytes);
                    } else {
                        Assert.assertTrue(mode + " bytes=" + natBytes, natBytes >= 80_000L);
                    }

                    // 2. Native table with var-size VARCHAR column
                    final String varJson = explainJson(compiler, context, "EXPLAIN (ANALYZE, FORMAT JSON) SELECT count(s) FROM nat");
                    final Map<String, Object> varScan = findNodeByType(planOf(parseTopJsonObject(varJson)), "Table Scan");
                    Assert.assertNotNull(mode, varScan);
                    Assert.assertTrue(mode + " varchar bytes must exceed fixed aux width", getLong(varScan, "bytesRead") >= 10_000L * 16L);

                    // 3. Pure Parquet partition scan (pruning the active native sentinel partition)
                    final String pqText = explainText(compiler, context, "EXPLAIN ANALYZE SELECT sum(x) FROM pq WHERE ts IN '2024-01-01'");
                    TestUtils.assertContains(pqText, "read mode: " + mode + " (parquet)\n");
                    TestUtils.assertContains(pqText, "bytes read: ");
                    final String pqJson = explainJson(compiler, context, "EXPLAIN (ANALYZE, FORMAT JSON) SELECT sum(x) FROM pq WHERE ts IN '2024-01-01'");
                    final Map<String, Object> pqScan = findNodeByType(planOf(parseTopJsonObject(pqJson)), "Interval Scan");
                    Assert.assertNotNull(mode, pqScan);
                    Assert.assertEquals(mode, mode, pqScan.get("readMode"));
                    Assert.assertEquals(mode, "parquet", pqScan.get("storageFormat"));
                    Assert.assertTrue(mode, getLong(pqScan, "bytesRead") > 0);

                    // 4. Mixed native + Parquet table (scanning both Parquet 2024-01-01 and native 2024-01-05)
                    final String mixedText = explainText(compiler, context, "EXPLAIN ANALYZE SELECT sum(x) FROM pq");
                    TestUtils.assertContains(mixedText, "read mode: " + mode + " (native, parquet)\n");
                    final String mixedJson = explainJson(compiler, context, "EXPLAIN (ANALYZE, FORMAT JSON) SELECT sum(x) FROM pq");
                    final Map<String, Object> mixedScan = findNodeByType(planOf(parseTopJsonObject(mixedJson)), "Table Scan");
                    Assert.assertNotNull(mode, mixedScan);
                    Assert.assertEquals(mode, "native, parquet", mixedScan.get("storageFormat"));

                    // 5. Metadata-only count() reads 0 bytes and reports no skipped items
                    final String countJson = explainJson(compiler, context, "EXPLAIN (ANALYZE, FORMAT JSON) SELECT count() FROM nat");
                    final Map<String, Object> countScan = findNodeByType(planOf(parseTopJsonObject(countJson)), "Table Scan");
                    Assert.assertNotNull(mode, countScan);
                    Assert.assertEquals(mode, mode, countScan.get("readMode"));
                    Assert.assertEquals(mode, 0L, getLong(countScan, "bytesRead"));
                    Assert.assertFalse(mode, countScan.containsKey("skippedPartitions"));
                    Assert.assertFalse(mode, countScan.containsKey("skippedRowGroups"));
                    Assert.assertFalse(mode, countScan.containsKey("dictionaryDroppedRows"));
                });
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
            }
        }
    }

    @Test
    public void testScanSkippedPartitionsRowGroupsAndDictionaryFilter() throws Exception {
        for (String mode : new String[]{"mmap", "io"}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_000);
            try {
                runOnWorkers(4, (compiler, context) -> {
                    // 1. Partition pruning: 5 daily partitions (2024-01-01 .. 2024-01-05)
                    context.getCairoEngine().execute("""
                            CREATE TABLE p5 AS (
                                SELECT x, timestamp_sequence('2024-01-01', 86_400_000_000L / 20) ts
                                FROM long_sequence(100)
                            ) TIMESTAMP(ts) PARTITION BY DAY""", context);
                    final String partText = explainText(compiler, context, "EXPLAIN ANALYZE SELECT sum(x) FROM p5 WHERE ts IN '2024-01-03'");
                    TestUtils.assertContains(partText, "skipped: 4 partitions\n");
                    final String partJson = explainJson(compiler, context, "EXPLAIN (ANALYZE, FORMAT JSON) SELECT sum(x) FROM p5 WHERE ts IN '2024-01-03'");
                    final Map<String, Object> partScan = findNodeByType(planOf(parseTopJsonObject(partJson)), "Interval Scan");
                    Assert.assertNotNull(mode, partScan);
                    Assert.assertEquals(mode, 4L, getLong(partScan, "skippedPartitions"));

                    // Singular grammar: 1 partition pruned
                    final String onePartText = explainText(compiler, context, "EXPLAIN ANALYZE SELECT sum(x) FROM p5 WHERE ts >= '2024-01-02'");
                    TestUtils.assertContains(onePartText, "skipped: 1 partition\n");

                    // Gap between partitions: partitions on Jan 1 and Jan 5, query Jan 3 -> 2 partitions pruned, 0 B read
                    context.getCairoEngine().execute("CREATE TABLE gapped (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
                    context.getCairoEngine().execute("INSERT INTO gapped VALUES (1, '2024-01-01T12:00:00.000000Z'), (2, '2024-01-05T12:00:00.000000Z')", context);
                    final String gapJson = explainJson(compiler, context, "EXPLAIN (ANALYZE, FORMAT JSON) SELECT sum(x) FROM gapped WHERE ts IN '2024-01-03'");
                    final Map<String, Object> gapScan = findNodeByType(planOf(parseTopJsonObject(gapJson)), "Interval Scan");
                    Assert.assertNotNull(mode, gapScan);
                    Assert.assertEquals(mode, 2L, getLong(gapScan, "skippedPartitions"));
                    Assert.assertEquals(mode, 0L, getLong(gapScan, "bytesRead"));

                    // 2. Parquet row group pruning: 5 row groups of 1,000 rows each sorted by id in closed 2024-01-01 partition
                    context.getCairoEngine().execute("""
                            CREATE TABLE pq_rg AS (
                                SELECT x id, x * 2 v, timestamp_sequence('2024-01-01', 1_000_000L) ts
                                FROM long_sequence(5_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY""", context);
                    context.getCairoEngine().execute("INSERT INTO pq_rg VALUES (0, 0, '2024-01-05T00:00:00.000000Z')", context);
                    context.getCairoEngine().execute("ALTER TABLE pq_rg CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-05'", context);

                    final String rgText = explainText(compiler, context, "EXPLAIN ANALYZE SELECT sum(v) FROM pq_rg WHERE ts IN '2024-01-01' AND id > 4_500");
                    TestUtils.assertContains(rgText, "skipped: 1 partition, 4 row groups\n");
                    final String rgJson = explainJson(compiler, context, "EXPLAIN (ANALYZE, FORMAT JSON) SELECT sum(v) FROM pq_rg WHERE ts IN '2024-01-01' AND id > 4_500");
                    final Map<String, Object> rgScan = findNodeByType(planOf(parseTopJsonObject(rgJson)), "Interval Scan");
                    Assert.assertNotNull(mode, rgScan);
                    Assert.assertEquals(mode, 1L, getLong(rgScan, "skippedPartitions"));
                    Assert.assertEquals(mode, 4L, getLong(rgScan, "skippedRowGroups"));

                    // Backward scan also tracks Parquet row group pruning
                    final String rgBwdJson = explainJson(compiler, context, "EXPLAIN (ANALYZE, FORMAT JSON) SELECT id, v FROM pq_rg WHERE ts IN '2024-01-01' AND id > 4_500 ORDER BY ts DESC");
                    final Map<String, Object> rgBwdScan = findNodeByType(planOf(parseTopJsonObject(rgBwdJson)), "Interval Scan");
                    Assert.assertNotNull(mode, rgBwdScan);
                    Assert.assertEquals(mode, 4L, getLong(rgBwdScan, "skippedRowGroups"));

                    // 3. Parquet dictionary filter drops rows when min/max cannot prune row groups
                    context.getCairoEngine().execute("""
                            CREATE TABLE pq_dict (
                                tag VARCHAR PARQUET(RLE_DICTIONARY),
                                v LONG,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""", context);
                    context.getCairoEngine().execute("""
                            INSERT INTO pq_dict
                            SELECT
                                CASE WHEN x % 500 = 0 THEN 'rare_hit' ELSE ('common_' || (x % 8)) END::VARCHAR,
                                x,
                                timestamp_sequence('2024-01-01', 1_000_000L)
                            FROM long_sequence(5_000)""", context);
                    context.getCairoEngine().execute("INSERT INTO pq_dict VALUES ('sentinel', 0, '2024-01-05T00:00:00.000000Z')", context);
                    context.getCairoEngine().execute("ALTER TABLE pq_dict CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-05'", context);

                    final String dictText = explainText(compiler, context, "EXPLAIN ANALYZE SELECT sum(v) FROM pq_dict WHERE ts IN '2024-01-01' AND tag = 'rare_hit'");
                    TestUtils.assertContains(dictText, "dictionary-filtered rows");
                    final String dictJson = explainJson(compiler, context, "EXPLAIN (ANALYZE, FORMAT JSON) SELECT sum(v) FROM pq_dict WHERE ts IN '2024-01-01' AND tag = 'rare_hit'");
                    final Map<String, Object> dictScan = findNodeByType(planOf(parseTopJsonObject(dictJson)), "Interval Scan");
                    Assert.assertNotNull(mode, dictScan);
                    final long dictDropped = getLong(dictScan, "dictionaryDroppedRows");
                    // 4,990 of 5,000 rows fail tag = 'rare_hit' and are dropped by dictionary evaluation
                    Assert.assertEquals(mode, 4_990L, dictDropped);
                });
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
            }
        }
    }

    @Test
    public void testSegColumnMultiSegmentVsSingleThreadAndSingleSegment() throws Exception {
        // 1. Multi-segment parallel plans show Seg column in both TEXT and JSON
        runOnWorkers(4, (compiler, context) -> {
            context.getCairoEngine().execute("CREATE TABLE t AS (SELECT (x % 10)::INT k, x v FROM long_sequence(10_000))", context);
            context.getCairoEngine().execute("CREATE TABLE d AS (SELECT x::INT k, x n FROM long_sequence(10))", context);

            final String unionSql = "SELECT k, count() FROM (SELECT k, v FROM t UNION ALL SELECT k, sum(v) FROM t GROUP BY k UNION ALL SELECT k, 1L FROM d) GROUP BY k";
            final String text = explainText(compiler, context, "EXPLAIN " + unionSql);
            TestUtils.assertContains(text, "| Id | Seg | Operation");
            // Row 8 resumes S1 after nested S2 box
            final ObjList<String> textSegs = extractTableSegments(text);
            final String json = explainJson(compiler, context, "EXPLAIN (FORMAT JSON) " + unionSql);
            final ObjList<String> jsonSegs = new ObjList<>();
            collectJsonSegments(planOf(parseTopJsonObject(json)), jsonSegs);
            Assert.assertEquals("TEXT and JSON segment counts must match", textSegs.size(), jsonSegs.size());
            for (int i = 0; i < textSegs.size(); i++) {
                Assert.assertEquals("node " + i + " segment mismatch", textSegs.getQuick(i), jsonSegs.getQuick(i));
            }
            Assert.assertEquals("S0", textSegs.getQuick(0));
            Assert.assertEquals("S1", textSegs.getQuick(1));
            Assert.assertEquals("S2", textSegs.getQuick(6));
            Assert.assertEquals("S1", textSegs.getQuick(8));

            // 2. Single-thread via /*+ parallel(1) */ omits Seg column and stays a single clean box
            final String serialSql = "SELECT /*+ parallel(1) */ t.k, sum(t.v + d.n) FROM t JOIN d ON t.k = d.k GROUP BY t.k";
            final String serialText = explainText(compiler, context, "EXPLAIN " + serialSql);
            TestUtils.assertNotContains(serialText, "| Seg |");
            Assert.assertEquals("single-thread plan must stay a single box (3 horizontal borders)", 3, countBorderLines(serialText));
            final String serialJson = explainJson(compiler, context, "EXPLAIN (FORMAT JSON) " + serialSql);
            assertNoSegmentKeys(planOf(parseTopJsonObject(serialJson)));
        });

        // 3. Single-thread via sharedQueryWorkerCount == 0 (no parallel workers) omits Seg column
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 AS (SELECT (x % 10)::INT k, x v FROM long_sequence(1_000))");
            execute("CREATE TABLE d0 AS (SELECT x::INT k, x n FROM long_sequence(10))");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                final StringSink sink = new StringSink();
                printSql("EXPLAIN SELECT t0.k, sum(t0.v + d0.n) FROM t0 JOIN d0 ON t0.k = d0.k GROUP BY t0.k", sink);
                final String text = sink.toString();
                TestUtils.assertNotContains(text, "| Seg |");
                Assert.assertEquals("0-worker plan must stay a single box", 3, countBorderLines(text));

                sink.clear();
                printSql("EXPLAIN (FORMAT JSON) SELECT t0.k, sum(t0.v + d0.n) FROM t0 JOIN d0 ON t0.k = d0.k GROUP BY t0.k", sink);
                final String json = sink.toString().substring("QUERY PLAN\n".length());
                assertNoSegmentKeys(planOf(parseTopJsonObject(json)));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });

        // 4. Single-segment parallel tree (segmentCount == 1) also omits Seg column and JSON segment
        final ExplainNode singleSegParallel = new ExplainNode("Table Scan").table("t").workers(5);
        final BatchExplain textRenderer = new BatchExplain(BatchExplain.LEVEL_TYPICAL);
        textRenderer.render(singleSegParallel, new ObjList<>());
        final StringSink rendered = new StringSink();
        for (int i = 1, n = textRenderer.getLineCount(); i <= n; i++) {
            rendered.put(textRenderer.getLine(i)).put('\n');
        }
        TestUtils.assertNotContains(rendered.toString(), "| Seg |");

        final BatchJsonExplain jsonRenderer = new BatchJsonExplain();
        jsonRenderer.render(singleSegParallel, new ObjList<>());
        assertNoSegmentKeys(planOf(parseTopJsonObject(jsonRenderer.getLine(1).toString())));
    }

    @Test
    public void testBatchJsonExplainEscapingEdgeCasesAndNotes() {
        final StringBuilder allControls = new StringBuilder();
        for (int ch = 0; ch < 0x20; ch++) {
            allControls.append((char) ch);
        }
        final String controlsStr = allControls.toString();
        // 4-byte UTF-8 encoded as UTF-16 surrogate pair (U+1F680 rocket)
        final String surrogateStr = "prefix-\uD83D\uDE80-suffix";

        final ExplainNode root = new ExplainNode("Filter")
                .table("t")
                .workers(4)
                .detail("controls", controlsStr)
                .detail("surrogate", surrogateStr)
                .detail("empty", "")
                .detail("nullable", null)
                .detail("mixed", "first")
                .detail("mixed", null)
                .predicate("filter", "a > 1")
                .predicate("filter", "b < 2")
                .predicate("filter", "c = '" + controlsStr + "'")
                .note("node note with \"quote\", \\slash, \b\f\r\n\t and \uD83D\uDE80");

        final ObjList<String> planNotes = new ObjList<>();
        planNotes.add("plan note 1");
        planNotes.add("plan note 2");
        final ObjList<String> statementNotes = new ObjList<>();
        statementNotes.add("statement note 1");
        statementNotes.add("");

        final BatchJsonExplain renderer = new BatchJsonExplain(statementNotes);
        renderer.render(root, planNotes);
        final String rawJson = renderer.getLine(1).toString();

        // Verify explicit RFC-8259 control escapes in the serialized JSON text
        TestUtils.assertContains(rawJson, "\\b");
        TestUtils.assertContains(rawJson, "\\f");
        TestUtils.assertContains(rawJson, "\\r");
        TestUtils.assertContains(rawJson, "\\n");
        TestUtils.assertContains(rawJson, "\\t");
        TestUtils.assertContains(rawJson, "\\u0000");
        TestUtils.assertContains(rawJson, "\\u0001");
        TestUtils.assertContains(rawJson, "\\u0007");
        TestUtils.assertContains(rawJson, "\\u000b");
        TestUtils.assertContains(rawJson, "\\u000e");
        TestUtils.assertContains(rawJson, "\\u001f");
        TestUtils.assertContains(rawJson, "\"nullable\": null");
        TestUtils.assertContains(rawJson, "\"mixed\": [\"first\", null]");

        // Strict RFC-8259 parse round-trips every character identically
        final Map<String, Object> top = parseTopJsonObject(rawJson);
        final Map<String, Object> plan = planOf(top);
        Assert.assertEquals("node note with \"quote\", \\slash, \b\f\r\n\t and \uD83D\uDE80", plan.get("note"));

        @SuppressWarnings("unchecked")
        final Map<String, Object> details = (Map<String, Object>) plan.get("details");
        Assert.assertNotNull(details);
        Assert.assertEquals(controlsStr, details.get("controls"));
        Assert.assertEquals(surrogateStr, details.get("surrogate"));
        Assert.assertEquals("", details.get("empty"));
        Assert.assertTrue(details.containsKey("nullable"));
        Assert.assertNull(details.get("nullable"));
        @SuppressWarnings("unchecked")
        final List<Object> mixed = (List<Object>) details.get("mixed");
        Assert.assertEquals(2, mixed.size());
        Assert.assertEquals("first", mixed.get(0));
        Assert.assertNull(mixed.get(1));

        @SuppressWarnings("unchecked")
        final Map<String, Object> preds = (Map<String, Object>) plan.get("predicates");
        Assert.assertNotNull(preds);
        @SuppressWarnings("unchecked")
        final List<Object> filters = (List<Object>) preds.get("filter");
        Assert.assertEquals(3, filters.size());
        Assert.assertEquals("a > 1", filters.get(0));
        Assert.assertEquals("b < 2", filters.get(1));
        Assert.assertEquals("c = '" + controlsStr + "'", filters.get(2));

        @SuppressWarnings("unchecked")
        final List<Object> notes = (List<Object>) top.get("notes");
        Assert.assertNotNull(notes);
        Assert.assertEquals(4, notes.size());
        Assert.assertEquals("plan note 1", notes.get(0));
        Assert.assertEquals("plan note 2", notes.get(1));
        Assert.assertEquals("statement note 1", notes.get(2));
        Assert.assertEquals("", notes.get(3));
    }

    @Test
    public void testExplainAnalyzeExecutionMetricsInJson() throws Exception {
        runOnWorkers(4, (compiler, context) -> {
            final CairoEngine engine = context.getCairoEngine();
            engine.execute("""
                    CREATE TABLE pq_m (
                        tag VARCHAR PARQUET(RLE_DICTIONARY),
                        k LONG,
                        v LONG,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("""
                    INSERT INTO pq_m
                    SELECT
                        CASE WHEN x % 250 = 0 THEN 'rare_hit' ELSE ('common_' || (x % 8)) END::VARCHAR,
                        x,
                        x * 3,
                        timestamp_sequence('2024-01-01', 1_000_000L)
                    FROM long_sequence(40_000)""", context);
            engine.execute("INSERT INTO pq_m VALUES ('sentinel', 0, 0, '2024-01-05T00:00:00.000000Z')", context);
            engine.execute("ALTER TABLE pq_m CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-05'", context);

            // Plain EXPLAIN (FORMAT JSON) must omit execution metrics
            final String plainJson = explainJson(compiler, context,
                    "EXPLAIN (FORMAT JSON) SELECT sum(v) FROM pq_m WHERE ts IN '2024-01-01' AND tag = 'rare_hit'");
            final Map<String, Object> plainTop = parseTopJsonObject(plainJson);
            Assert.assertFalse(plainTop.containsKey("activeDrivers"));
            Assert.assertFalse(plainTop.containsKey("morsels"));
            Assert.assertFalse(plainTop.containsKey("dictionaryPages"));
            Assert.assertFalse(plainTop.containsKey("decompressedPages"));

            // EXPLAIN (ANALYZE, FORMAT JSON) emits folded execution counters for parallel Parquet dictionary scan
            final String dictJson = explainJson(compiler, context,
                    "EXPLAIN (ANALYZE, FORMAT JSON) SELECT sum(v) FROM pq_m WHERE ts IN '2024-01-01' AND tag = 'rare_hit'");
            final Map<String, Object> dictTop = parseTopJsonObject(dictJson);
            Assert.assertTrue("activeDrivers must be > 0", getLong(dictTop, "activeDrivers") > 0);
            Assert.assertTrue("morsels must be > 0", getLong(dictTop, "morsels") > 0);
            Assert.assertTrue("dictionaryPages must be > 0", getLong(dictTop, "dictionaryPages") > 0);
            Assert.assertTrue("dictionaryDecidedMorsels must be > 0", getLong(dictTop, "dictionaryDecidedMorsels") > 0);
            Assert.assertTrue("dictionaryListedMorsels must be > 0", getLong(dictTop, "dictionaryListedMorsels") > 0);
            // Zero-valued metrics are omitted from JSON output
            Assert.assertFalse(dictTop.containsKey("firstObservationOpens"));

            // SAMPLE BY ALIGN TO FIRST OBSERVATION emits firstObservationOpens / firstObservationPeeks
            final String sampleJson = explainJson(compiler, context,
                    "EXPLAIN (ANALYZE, FORMAT JSON) SELECT ts, count() FROM pq_m SAMPLE BY 10m ALIGN TO FIRST OBSERVATION");
            final Map<String, Object> sampleTop = parseTopJsonObject(sampleJson);
            Assert.assertTrue("firstObservationOpens must be > 0", getLong(sampleTop, "firstObservationOpens") > 0);
            Assert.assertTrue("firstObservationPeeks must be > 0", getLong(sampleTop, "firstObservationPeeks") > 0);
        });
    }

    @Test
    public void testExplainAnalyzeExceptionPathNoMemoryTrackerLeak() throws Exception {
        for (int workers : new int[]{1, 4}) {
            runOnWorkers(workers, (compiler, context) -> {
                final CairoEngine engine = context.getCairoEngine();
                engine.execute("""
                        CREATE TABLE t_err AS (
                            SELECT x, x * 2 v, ('row_' || x)::VARCHAR s, (x * 1_000_000)::TIMESTAMP ts
                            FROM long_sequence(50_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY""", context);

                final PerQueryMemoryTrackerProvider provider = (PerQueryMemoryTrackerProvider) engine.getMemoryTrackerProvider();
                final AtomicInteger releasedCount = new AtomicInteger();
                final AtomicLong lastReleasedUsed = new AtomicLong(-1L);
                provider.setReleaseListener(tracker -> {
                    releasedCount.incrementAndGet();
                    lastReleasedUsed.set(tracker.getUsed());
                });
                try {
                    final SqlExecutionContextImpl noTrackerCtx = new SqlExecutionContextImpl(engine, workers);
                    noTrackerCtx.with(context.getSecurityContext(), null, null, -1, null);
                    noTrackerCtx.setQueryEngine(QueryEngine.BATCH);
                    Assert.assertNull(noTrackerCtx.getMemoryTracker());

                    // 1. Mid-query memory limit exceeded with ctx.getMemoryTracker() == null
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256 << 10);
                    try {
                        releasedCount.set(0);
                        lastReleasedUsed.set(-1L);
                        try {
                            explainText(compiler, noTrackerCtx, "EXPLAIN ANALYZE SELECT x, sum(v) FROM t_err GROUP BY x");
                            Assert.fail("expected memory limit exceeded for workers=" + workers);
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "memory limit exceeded");
                        }
                        Assert.assertEquals("owned tracker must be released once on OOM", 1, releasedCount.get());
                        Assert.assertEquals("released tracker must have 0 bytes used", 0L, lastReleasedUsed.get());
                        Assert.assertTrue("pooled tracker must be returned to pool", provider.getPooledCount() >= 1);
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }

                    // 2. Mid-query circuit breaker cancellation with ctx.getMemoryTracker() == null
                    final AtomicInteger breakerChecks = new AtomicInteger();
                    final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine) {
                        @Override
                        public boolean checkIfTripped() {
                            if (breakerChecks.incrementAndGet() > 3) {
                                cancel();
                            }
                            return super.checkIfTripped();
                        }

                        @Override
                        public void statefulThrowExceptionIfTripped() {
                            if (breakerChecks.incrementAndGet() > 3) {
                                cancel();
                            }
                            super.statefulThrowExceptionIfTripped();
                        }

                        @Override
                        public void statefulThrowExceptionIfTrippedNoThrottle() {
                            if (breakerChecks.incrementAndGet() > 3) {
                                cancel();
                            }
                            super.statefulThrowExceptionIfTrippedNoThrottle();
                        }
                    };
                    noTrackerCtx.with(context.getSecurityContext(), null, null, -1, breaker);
                    releasedCount.set(0);
                    lastReleasedUsed.set(-1L);
                    try {
                        explainText(compiler, noTrackerCtx, "EXPLAIN ANALYZE SELECT x, sum(v) FROM t_err GROUP BY x");
                        Assert.fail("expected circuit breaker cancel for workers=" + workers);
                    } catch (CairoException e) {
                        Assert.assertTrue("expected interruption/cancel error, got: " + e.getFlyweightMessage(),
                                e.isInterruption());
                    }
                    Assert.assertEquals("owned tracker must be released once on cancel", 1, releasedCount.get());
                    Assert.assertEquals("released tracker must have 0 bytes used on cancel", 0L, lastReleasedUsed.get());
                    Assert.assertTrue("pooled tracker must be returned after cancel", provider.getPooledCount() >= 1);

                    // 3. Mid-query row-level expression exception (decimal division by zero mid-scan)
                    noTrackerCtx.with(context.getSecurityContext(), null, null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                    releasedCount.set(0);
                    lastReleasedUsed.set(-1L);
                    try {
                        explainText(compiler, noTrackerCtx,
                                "EXPLAIN ANALYZE SELECT x FROM t_err WHERE (1::DECIMAL(18, 0) / CASE WHEN x = 25_000 THEN 0::DECIMAL(18, 0) ELSE 1::DECIMAL(18, 0) END) > 0");
                        Assert.fail("expected division by zero exception for workers=" + workers);
                    } catch (CairoException | io.questdb.std.NumericException e) {
                        TestUtils.assertContains(e.getMessage(), "Division by zero");
                    }
                    Assert.assertEquals("owned tracker must be released once on runtime error", 1, releasedCount.get());
                    Assert.assertEquals("released tracker must have 0 bytes used on runtime error", 0L, lastReleasedUsed.get());
                    Assert.assertTrue("pooled tracker must be returned after runtime error", provider.getPooledCount() >= 1);

                    // 4. Subsequent EXPLAIN ANALYZE on the same context succeeds cleanly and tracks Peak Mem
                    releasedCount.set(0);
                    lastReleasedUsed.set(-1L);
                    final String recoveredJson = explainJson(compiler, noTrackerCtx,
                            "EXPLAIN (ANALYZE, FORMAT JSON) SELECT x, sum(v) FROM t_err GROUP BY x");
                    final Map<String, Object> top = parseTopJsonObject(recoveredJson);
                    Assert.assertTrue("subsequent EXPLAIN ANALYZE must track peak memory",
                            getLong(top, "peakMemoryBytes") > 256 * 1024);
                    Assert.assertEquals(1, releasedCount.get());
                    Assert.assertEquals(0L, lastReleasedUsed.get());
                } finally {
                    provider.setReleaseListener(null);
                }
            });
        }
    }

    @Test
    public void testExplainOptionsParserCoverageAndExactPositions() throws Exception {
        runOnWorkers(4, (compiler, context) -> {
            context.getCairoEngine().execute("CREATE TABLE t_opt (a INT)", context);
            context.getCairoEngine().execute("INSERT INTO t_opt VALUES (1), (2)", context);

            // Exact error positions for rejected option lists
            assertCompileFails(compiler, context, "EXPLAIN ()", 9, "table name expected");
            assertCompileFails(compiler, context, "EXPLAIN (UNKNOWN) SELECT 1", 18,
                    "table and column names that are SQL keywords have to be enclosed in double quotes, such as \"SELECT\"");
            assertCompileFails(compiler, context, "EXPLAIN (FORMAT) SELECT 1", 15, "unexpected explain format found");
            assertCompileFails(compiler, context, "EXPLAIN (FORMAT XML) SELECT 1", 16, "unexpected explain format found");
            assertCompileFails(compiler, context, "EXPLAIN (ANALYZE FORMAT JSON) SELECT 1", 17, "unexpected explain option found");
            assertCompileFails(compiler, context, "EXPLAIN (ANALYZE", 16, "',' or ')' expected");

            // Both orderings of ANALYZE + FORMAT TEXT
            final String text1 = explainText(compiler, context, "EXPLAIN (ANALYZE, FORMAT TEXT) SELECT count() FROM t_opt");
            TestUtils.assertContains(text1, "CPU Time: ");
            TestUtils.assertContains(text1, ", Wall Time: ");

            final String text2 = explainText(compiler, context, "EXPLAIN (FORMAT TEXT, ANALYZE) SELECT count() FROM t_opt");
            TestUtils.assertContains(text2, "CPU Time: ");
            TestUtils.assertContains(text2, ", Wall Time: ");

            // Table named "analyze": plain SELECT vs EXPLAIN (ANALYZE) SELECT * FROM analyze vs implicit EXPLAIN (analyze)
            context.getCairoEngine().execute("CREATE TABLE \"analyze\" (a INT)", context);
            context.getCairoEngine().execute("INSERT INTO \"analyze\" VALUES (7), (8)", context);

            final String selectFromAnalyze = explainText(compiler, context, "EXPLAIN SELECT * FROM analyze");
            TestUtils.assertContains(selectFromAnalyze, "analyze");
            TestUtils.assertNotContains(selectFromAnalyze, "Wall Time:");

            final String analyzeSelectFromAnalyze = explainText(compiler, context, "EXPLAIN (ANALYZE) SELECT * FROM analyze");
            TestUtils.assertContains(analyzeSelectFromAnalyze, "analyze");
            TestUtils.assertContains(analyzeSelectFromAnalyze, "CPU Time: ");
            TestUtils.assertContains(analyzeSelectFromAnalyze, ", Wall Time: ");

            // Mixed case options
            final String mixedJson = explainJson(compiler, context, "ExPlAiN (aNaLyZe, FoRmAt JsOn) SELECT count() FROM t_opt");
            final Map<String, Object> mixedTop = parseTopJsonObject(mixedJson);
            Assert.assertTrue(mixedTop.containsKey("cpuTimeNs"));
            Assert.assertTrue(mixedTop.containsKey("wallTimeNs"));

            final String mixedText = explainText(compiler, context, "eXpLaIn (FoRmAt TeXt, AnAlYzE) SELECT count() FROM t_opt");
            TestUtils.assertContains(mixedText, "CPU Time: ");
            TestUtils.assertContains(mixedText, ", Wall Time: ");

            // SQL block and line comments between option tokens
            final String blockCommentJson = explainJson(compiler, context,
                    "EXPLAIN /* c1 */ ( /* c2 */ ANALYZE /* c3 */ , /* c4 */ FORMAT /* c5 */ JSON /* c6 */ ) /* c7 */ SELECT count() FROM t_opt");
            final Map<String, Object> blockTop = parseTopJsonObject(blockCommentJson);
            Assert.assertTrue(blockTop.containsKey("cpuTimeNs"));

            final String lineCommentText = explainText(compiler, context,
                    "EXPLAIN -- before paren\n (ANALYZE, -- after comma\n FORMAT TEXT) -- before select\n SELECT count() FROM t_opt");
            TestUtils.assertContains(lineCommentText, "CPU Time: ");
            TestUtils.assertContains(lineCommentText, ", Wall Time: ");
        });
    }

    @Test
    public void testScanPruningReadParquetIoRetainedMultiIntervalAndIndexedPaths() throws Exception {
        // 1. MorselScan.countPrunedPartitions() directly with unsorted overlapping intervals for > 64 and <= 64 partitions
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE p70 AS (
                        SELECT x, timestamp_sequence('2024-01-01', 86_400_000_000L) ts
                        FROM long_sequence(70)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("""
                    CREATE TABLE p10 AS (
                        SELECT x, timestamp_sequence('2024-01-01', 86_400_000_000L) ts
                        FROM long_sequence(10)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("CREATE TABLE unpart AS (SELECT x FROM long_sequence(10))");

            final long dayUs = 86_400_000_000L;
            final long baseTs = io.questdb.std.datetime.microtime.MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");

            try (TableReader r70 = engine.getReader("p70")) {
                Assert.assertEquals(70, r70.getPartitionCount());
                // Unsorted + overlapping intervals across > 64 partitions: days {68,69}, {0,1,2}, {30,31}, {1,2,3} => 8 distinct matched => 62 pruned
                final LongList unsorted70 = new LongList();
                unsorted70.add(baseTs + 68 * dayUs, baseTs + 69 * dayUs);
                unsorted70.add(baseTs, baseTs + 2 * dayUs);
                unsorted70.add(baseTs + 30 * dayUs, baseTs + 31 * dayUs);
                unsorted70.add(baseTs + dayUs, baseTs + 3 * dayUs);
                Assert.assertEquals(62L, BatchPlannerTestHooks.countPrunedPartitions(r70, unsorted70));
                Assert.assertEquals(70L, BatchPlannerTestHooks.countPrunedPartitions(r70, new LongList()));
                Assert.assertEquals(0L, BatchPlannerTestHooks.countPrunedPartitions(r70, null));
            }
            try (TableReader r10 = engine.getReader("p10")) {
                // Unsorted + overlapping intervals across <= 64 partitions: days {8,9}, {0,1}, {1,2} => 5 matched => 5 pruned
                final LongList unsorted10 = new LongList();
                unsorted10.add(baseTs + 8 * dayUs, baseTs + 9 * dayUs);
                unsorted10.add(baseTs, baseTs + dayUs);
                unsorted10.add(baseTs + dayUs, baseTs + 2 * dayUs);
                Assert.assertEquals(5L, BatchPlannerTestHooks.countPrunedPartitions(r10, unsorted10));
            }
            try (TableReader rUnpart = engine.getReader("unpart")) {
                final LongList one = new LongList();
                one.add(0L, 100L);
                Assert.assertEquals(0L, BatchPlannerTestHooks.countPrunedPartitions(rUnpart, one));
            }
        });

        // 2. read_parquet(...) with RG pruning + multi-key index scan over Parquet + early-stopped LATEST ON
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_000);
        try {
            runOnWorkers(4, (compiler, context) -> {
                final CairoEngine engine = context.getCairoEngine();
                // 2a. External read_parquet() with 5 row groups of 1,000 rows sorted by id
                engine.execute("CREATE TABLE ext_src AS (SELECT x id, x * 3 v FROM long_sequence(5_000))", context);
                writeParquetFile(engine, "ext_src", "rg_prune.parquet", 1_000);

                final String extText = explainText(compiler, context,
                        "EXPLAIN ANALYZE SELECT sum(v) FROM read_parquet('rg_prune.parquet') WHERE id > 4_500");
                // P0-16b: external read_parquet() always uses explicit pread I/O (never mmap) to stay safe against truncation.
                TestUtils.assertContains(extText, "read mode: io (parquet)\n");
                TestUtils.assertContains(extText, "skipped: 4 row groups\n");
                final String extJson = explainJson(compiler, context,
                        "EXPLAIN (ANALYZE, FORMAT JSON) SELECT sum(v) FROM read_parquet('rg_prune.parquet') WHERE id > 4_500");
                final Map<String, Object> extScan = findScanNode(planOf(parseTopJsonObject(extJson)));
                Assert.assertNotNull(extScan);
                Assert.assertEquals("io", extScan.get("readMode"));
                Assert.assertEquals("parquet", extScan.get("storageFormat"));
                Assert.assertTrue("read_parquet must report bytesRead > 0", getLong(extScan, "bytesRead") > 0);
                Assert.assertEquals(4L, getLong(extScan, "skippedRowGroups"));

                // 2b. Multi-key index scan over Parquet with pushdown filter (preserving skippedRowGroups across keys)
                engine.execute("""
                        CREATE TABLE pq_idx (
                            k SYMBOL INDEX,
                            id LONG,
                            v LONG,
                            ts TIMESTAMP
                        ) TIMESTAMP(ts) PARTITION BY DAY""", context);
                engine.execute("""
                        INSERT INTO pq_idx
                        SELECT
                            CASE
                                WHEN x % 250 = 0 THEN 'a'
                                WHEN x % 250 = 1 THEN 'b'
                                ELSE ('other_' || (x % 200))
                            END::SYMBOL,
                            x,
                            x * 2,
                            timestamp_sequence('2024-01-01', 1_000_000L)
                        FROM long_sequence(5_000)""", context);
                engine.execute("INSERT INTO pq_idx VALUES ('sentinel', 0, 0, '2024-01-05T00:00:00.000000Z')", context);
                engine.execute("ALTER TABLE pq_idx CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-05'", context);

                final String idxJson = explainJson(compiler, context,
                        "EXPLAIN (ANALYZE, FORMAT JSON) SELECT k, id, v FROM pq_idx WHERE ts IN '2024-01-01' AND k IN ('a', 'b') AND id > 4_500 ORDER BY k, ts");
                final Map<String, Object> idxScan = findNodeByType(planOf(parseTopJsonObject(idxJson)), "Index Scan");
                Assert.assertNotNull("expected Index Scan for multi-key ordered lookup", idxScan);
                Assert.assertEquals("mmap", idxScan.get("readMode"));
                Assert.assertEquals("parquet", idxScan.get("storageFormat"));
                Assert.assertTrue("multi-key Parquet index scan must report bytesRead > 0", getLong(idxScan, "bytesRead") > 0);
                // 2 keys ('a', 'b') * 4 pruned row groups per pass = 8 skipped row groups total
                Assert.assertEquals(8L, getLong(idxScan, "skippedRowGroups"));

                // 2c. Early-stopped LATEST ON index scan with > LATEST_UNIT_KEYS (1024) keys so claimLatest splits units
                engine.execute("""
                        CREATE TABLE latest_idx (
                            k SYMBOL INDEX,
                            v LONG,
                            ts TIMESTAMP
                        ) TIMESTAMP(ts) PARTITION BY DAY""", context);
                // Older day has 2,050 keys; newest day also has all 2,050 keys so LATEST ON finishes on newest partition
                engine.execute("""
                        INSERT INTO latest_idx
                        SELECT ('k' || (x % 2_050))::SYMBOL, x, timestamp_sequence('2024-01-01', 1_000_000L)
                        FROM long_sequence(4_100)""", context);
                engine.execute("""
                        INSERT INTO latest_idx
                        SELECT ('k' || (x % 2_050))::SYMBOL, x + 10_000, timestamp_sequence('2024-01-02', 1_000_000L)
                        FROM long_sequence(2_050)""", context);

                final String latestAllJson = explainJson(compiler, context,
                        "EXPLAIN (ANALYZE, FORMAT JSON) SELECT * FROM latest_idx LATEST ON ts PARTITION BY k");
                final Map<String, Object> latestAllScan = findScanNode(planOf(parseTopJsonObject(latestAllJson)));
                Assert.assertNotNull(latestAllScan);
                Assert.assertEquals("mmap", latestAllScan.get("readMode"));
                Assert.assertEquals("native", latestAllScan.get("storageFormat"));
                Assert.assertTrue("LATEST ON multi-unit scan must report bytesRead > 0", getLong(latestAllScan, "bytesRead") > 0);

                // Targeted LATEST ON subset early-stopping on the newest frame alone
                final String latestSubJson = explainJson(compiler, context,
                        "EXPLAIN (ANALYZE, FORMAT JSON) SELECT * FROM latest_idx WHERE k IN ('k0', 'k1') LATEST ON ts PARTITION BY k");
                final Map<String, Object> latestSubScan = findNodeByType(planOf(parseTopJsonObject(latestSubJson)), "Index Scan");
                Assert.assertNotNull(latestSubScan);
                Assert.assertTrue("early-stopped LATEST ON must report bytesRead > 0", getLong(latestSubScan, "bytesRead") > 0);
            });

            // 3. Multi-interval Parquet pruning parity (mmap vs io), all-RGs-pruned storageFormat,
            //    singular + combined 3-item skipped line, and IoRetainedRows / IoRowFetch in io mode
            for (String mode : new String[]{"mmap", "io"}) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                try {
                    runOnWorkers(4, (compiler, context) -> {
                        final CairoEngine engine = context.getCairoEngine();
                        // 5 row groups of 1,000 rows in closed Parquet partition 2024-01-01 (1s spacing):
                        // RG0: 00:00:00..00:16:39 (id 1..1000), ..., RG4: 01:06:40..01:23:19 (id 4001..5000)
                        engine.execute("""
                                CREATE TABLE pq_mi AS (
                                    SELECT x id, x * 2 v, rnd_str(128, 128, 0)::VARCHAR payload,
                                           timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L) ts
                                    FROM long_sequence(5_000)
                                ) TIMESTAMP(ts) PARTITION BY DAY""", context);
                        engine.execute("INSERT INTO pq_mi VALUES (0, 0, 'sentinel', '2024-01-05T00:00:00.000000Z')", context);
                        engine.execute("ALTER TABLE pq_mi CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-05'", context);

                        // 3a. Multi-interval in two separate row groups (RG0 and RG4) with pushdown id > 4_500:
                        //     RG0 pruned by pushdown, RG1..RG3 outside intervals (NOT counted), RG4 scanned => skippedRowGroups == 1
                        final String miDiffSql = "SELECT sum(v) FROM pq_mi WHERE "
                                + "(ts IN '2024-01-01T00:05' OR ts IN '2024-01-01T01:15') AND id > 4_500";
                        final String miDiffJson = explainJson(compiler, context, "EXPLAIN (ANALYZE, FORMAT JSON) " + miDiffSql);
                        final Map<String, Object> miDiffScan = findNodeByType(planOf(parseTopJsonObject(miDiffJson)), "Interval Scan");
                        Assert.assertNotNull(mode, miDiffScan);
                        Assert.assertEquals(mode + " multi-interval separate RGs must skip exactly 1 RG", 1L, getLong(miDiffScan, "skippedRowGroups"));

                        final String miDiffBwdSql = "SELECT id, v FROM pq_mi WHERE "
                                + "(ts IN '2024-01-01T00:05' OR ts IN '2024-01-01T01:15') AND id > 4_500 ORDER BY ts DESC";
                        final String miDiffBwdJson = explainJson(compiler, context, "EXPLAIN (ANALYZE, FORMAT JSON) " + miDiffBwdSql);
                        final Map<String, Object> miDiffBwdScan = findNodeByType(planOf(parseTopJsonObject(miDiffBwdJson)), "Interval Scan");
                        Assert.assertNotNull(mode, miDiffBwdScan);
                        Assert.assertEquals(mode + " backward multi-interval separate RGs must skip exactly 1 RG", 1L, getLong(miDiffBwdScan, "skippedRowGroups"));

                        // 3b. Multi-interval with TWO disjoint intervals inside the SAME pruned RG0:
                        //     RG0 must be counted ONCE (not twice!) in both mmap and io
                        final String miSameSql = "SELECT sum(v) FROM pq_mi WHERE "
                                + "(ts IN '2024-01-01T00:02' OR ts IN '2024-01-01T00:10') AND id > 4_500";
                        final String miSameJson = explainJson(compiler, context, "EXPLAIN (ANALYZE, FORMAT JSON) " + miSameSql);
                        final Map<String, Object> miSameScan = findNodeByType(planOf(parseTopJsonObject(miSameJson)), "Interval Scan");
                        Assert.assertNotNull(mode, miSameScan);
                        Assert.assertEquals(mode + " two intervals in same pruned RG must count 1", 1L, getLong(miSameScan, "skippedRowGroups"));
                        Assert.assertEquals(mode + " all-pruned RG must still report parquet format", "parquet", miSameScan.get("storageFormat"));
                        Assert.assertEquals(mode, 0L, getLong(miSameScan, "bytesRead"));

                        // 3c. All row groups pruned across entire partition still reports storageFormat == "parquet"
                        final String allPrunedText = explainText(compiler, context,
                                "EXPLAIN ANALYZE SELECT sum(v) FROM pq_mi WHERE ts IN '2024-01-01' AND id > 999_999");
                        TestUtils.assertContains(allPrunedText, "read mode: " + mode + " (parquet)\n");
                        TestUtils.assertContains(allPrunedText, "bytes read: 0 B\n");
                        TestUtils.assertContains(allPrunedText, "skipped: 1 partition, 5 row groups\n");
                        final String allPrunedJson = explainJson(compiler, context,
                                "EXPLAIN (ANALYZE, FORMAT JSON) SELECT sum(v) FROM pq_mi WHERE ts IN '2024-01-01' AND id > 999_999");
                        final Map<String, Object> allPrunedScan = findNodeByType(planOf(parseTopJsonObject(allPrunedJson)), "Interval Scan");
                        Assert.assertNotNull(mode, allPrunedScan);
                        Assert.assertEquals(mode, "parquet", allPrunedScan.get("storageFormat"));
                        Assert.assertEquals(mode, 0L, getLong(allPrunedScan, "bytesRead"));
                        Assert.assertEquals(mode, 1L, getLong(allPrunedScan, "skippedPartitions"));
                        Assert.assertEquals(mode, 5L, getLong(allPrunedScan, "skippedRowGroups"));

                        // 3d. IoRetainedRows / IoRowFetch / IoFetchedRowGroups via ORDER BY id DESC LIMIT 10 (late materialization)
                        final String topKJson = explainJson(compiler, context,
                                "EXPLAIN (ANALYZE, FORMAT JSON) SELECT id, v, payload FROM pq_mi WHERE ts IN '2024-01-01' ORDER BY id DESC LIMIT 10");
                        final Map<String, Object> topKPlan = planOf(parseTopJsonObject(topKJson));
                        Assert.assertNotNull(mode + " expected Top K node", findNodeByType(topKPlan, "Top K"));
                        final Map<String, Object> topKScan = findNodeByType(topKPlan, "Interval Scan");
                        Assert.assertNotNull(mode, topKScan);
                        Assert.assertEquals(mode, mode, topKScan.get("readMode"));
                        Assert.assertEquals(mode, "parquet", topKScan.get("storageFormat"));
                        final long topKWithLateBytes = getLong(topKScan, "bytesRead");
                        Assert.assertTrue(mode + " ORDER BY LIMIT late-fetch must report bytesRead > 0", topKWithLateBytes > 0);
                        if (mode.equals("io")) {
                            final String topKIdOnlyJson = explainJson(compiler, context,
                                    "EXPLAIN (ANALYZE, FORMAT JSON) SELECT id FROM pq_mi WHERE ts IN '2024-01-01' ORDER BY id DESC LIMIT 10");
                            final Map<String, Object> topKIdOnlyScan = findNodeByType(planOf(parseTopJsonObject(topKIdOnlyJson)), "Interval Scan");
                            Assert.assertNotNull(topKIdOnlyScan);
                            final long topKIdOnlyBytes = getLong(topKIdOnlyScan, "bytesRead");
                            Assert.assertTrue("io late-fetch must add retained row fetch bytes: withLate=" + topKWithLateBytes
                                    + ", idOnly=" + topKIdOnlyBytes, topKWithLateBytes > topKIdOnlyBytes);
                        }

                        // 3e. Singular "1 row group", "1 dictionary-filtered row", and all 3 skipped items combined
                        engine.execute("""
                                CREATE TABLE pq_combo (
                                    tag VARCHAR PARQUET(RLE_DICTIONARY),
                                    id LONG,
                                    v LONG,
                                    ts TIMESTAMP
                                ) TIMESTAMP(ts) PARTITION BY DAY""", context);
                        // 2 row groups of 1,000 rows in 2024-01-01: RG0 has id 1..1000, RG1 has id 1001..2000 with 1 'miss' row
                        engine.execute("""
                                INSERT INTO pq_combo
                                SELECT
                                    CASE WHEN x = 1_500 THEN 'miss' ELSE 'hit' END::VARCHAR,
                                    x,
                                    x * 2,
                                    timestamp_sequence('2024-01-01', 1_000_000L)
                                FROM long_sequence(2_000)""", context);
                        engine.execute("INSERT INTO pq_combo VALUES ('sentinel', 0, 0, '2024-01-05T00:00:00.000000Z')", context);
                        engine.execute("ALTER TABLE pq_combo CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-05'", context);

                        final String comboText = explainText(compiler, context,
                                "EXPLAIN ANALYZE SELECT sum(v) FROM pq_combo WHERE ts IN '2024-01-01' AND id > 1_000 AND tag = 'hit'");
                        TestUtils.assertContains(comboText, "skipped: 1 partition, 1 row group, 1 dictionary-filtered row\n");
                        final String comboJson = explainJson(compiler, context,
                                "EXPLAIN (ANALYZE, FORMAT JSON) SELECT sum(v) FROM pq_combo WHERE ts IN '2024-01-01' AND id > 1_000 AND tag = 'hit'");
                        final Map<String, Object> comboScan = findNodeByType(planOf(parseTopJsonObject(comboJson)), "Interval Scan");
                        Assert.assertNotNull(mode, comboScan);
                        Assert.assertEquals(mode, 1L, getLong(comboScan, "skippedPartitions"));
                        Assert.assertEquals(mode, 1L, getLong(comboScan, "skippedRowGroups"));
                        Assert.assertEquals(mode, 1L, getLong(comboScan, "dictionaryDroppedRows"));
                    });
                } finally {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                }
            }
        } finally {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
        }
    }

    @Test
    public void testSegColumnOperatorsAndTenPlusAlignment() throws Exception {
        // 1. Seg column on Sort, Window, CTE / SharedResult, and Sample By (TEXT & JSON parity + border alignment)
        runOnWorkers(4, (compiler, context) -> {
            context.getCairoEngine().execute("""
                    CREATE TABLE t_seg AS (
                        SELECT (x % 20)::INT k, x v, timestamp_sequence('2024-01-01', 60_000_000L) ts
                        FROM long_sequence(20_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);

            final String[] queries = {
                    // Sort
                    "SELECT k, v FROM t_seg ORDER BY v DESC",
                    // Window
                    "SELECT k, v, sum(v) OVER (PARTITION BY k ORDER BY ts) w FROM t_seg",
                    // CTE / SharedResult
                    "WITH c AS (SELECT k, sum(v) s FROM t_seg GROUP BY k) SELECT a.k, a.s + b.s FROM c a JOIN c b ON a.k = b.k",
                    // Sample By
                    "SELECT ts, sum(v) FROM t_seg SAMPLE BY 1h"
            };
            for (String sql : queries) {
                final String text = explainText(compiler, context, "EXPLAIN " + sql);
                TestUtils.assertContains(sql, text, "| Seg |");
                assertTableBorderAlignment(sql, text);
                final ObjList<String> textSegs = extractTableSegments(text);
                final String json = explainJson(compiler, context, "EXPLAIN (FORMAT JSON) " + sql);
                final ObjList<String> jsonSegs = new ObjList<>();
                collectJsonSegments(planOf(parseTopJsonObject(json)), jsonSegs);
                Assert.assertEquals(sql, textSegs.size(), jsonSegs.size());
                for (int i = 0; i < textSegs.size(); i++) {
                    Assert.assertEquals(sql + " node " + i, textSegs.getQuick(i), jsonSegs.getQuick(i));
                }
            }
        });

        // 2. >= 10 segments (S10, S11) and >= 100 segments (S100): exact Seg column width and alignment
        for (int childSegments : new int[]{11, 100}) {
            final ExplainNode root = new ExplainNode("Union All").workers(1);
            for (int i = 0; i < childSegments; i++) {
                final ExplainNode seg = new ExplainNode("Table Scan").table("t" + i).workers(4).startSegment();
                root.child(seg);
            }
            final BatchExplain textRenderer = new BatchExplain(BatchExplain.LEVEL_TYPICAL);
            textRenderer.render(root, new ObjList<>());
            final StringSink textSink = new StringSink();
            for (int i = 1, n = textRenderer.getLineCount(); i <= n; i++) {
                textSink.put(textRenderer.getLine(i)).put('\n');
            }
            final String text = textSink.toString();
            assertTableBorderAlignment("segments=" + (childSegments + 1), text);
            TestUtils.assertContains(text, " S10 ");
            TestUtils.assertContains(text, " S" + childSegments + " ");

            final BatchJsonExplain jsonRenderer = new BatchJsonExplain();
            jsonRenderer.render(root, new ObjList<>());
            final ObjList<String> textSegs = extractTableSegments(text);
            final ObjList<String> jsonSegs = new ObjList<>();
            collectJsonSegments(planOf(parseTopJsonObject(jsonRenderer.getLine(1).toString())), jsonSegs);
            Assert.assertEquals(childSegments + 1, textSegs.size());
            Assert.assertEquals(textSegs.size(), jsonSegs.size());
            for (int i = 0; i < textSegs.size(); i++) {
                Assert.assertEquals("S" + i, textSegs.getQuick(i));
                Assert.assertEquals("S" + i, jsonSegs.getQuick(i));
            }
        }
    }

    private static void assertCompileFails(SqlCompiler compiler, SqlExecutionContext context, String sql, int expectedPos, String expectedMessage) {
        try {
            compiler.compile(sql, context);
            Assert.fail("expected SqlException for: " + sql);
        } catch (SqlException e) {
            TestUtils.assertContains(sql, e.getFlyweightMessage(), expectedMessage);
            Assert.assertEquals(sql, expectedPos, e.getPosition());
        }
    }

    private static void assertNoSegmentKeys(Map<String, Object> node) {
        Assert.assertFalse("unexpected segment key on " + node.get("Node Type"), node.containsKey("segment"));
        @SuppressWarnings("unchecked")
        final List<Map<String, Object>> children = (List<Map<String, Object>>) node.get("Plans");
        if (children != null) {
            for (Map<String, Object> child : children) {
                assertNoSegmentKeys(child);
            }
        }
    }

    private static void assertStrictlyAscii(String s) {
        for (int i = 0; i < s.length(); i++) {
            final char c = s.charAt(i);
            Assert.assertTrue("non-ASCII char U+" + Integer.toHexString(c) + " in: " + s, c < 128);
        }
    }

    private static void assertStrictlyAsciiExceptBoxChars(String s) {
        for (int i = 0; i < s.length(); i++) {
            final char c = s.charAt(i);
            final boolean allowed = c < 128 || c == '│' || c == '├' || c == '└' || c == '─';
            Assert.assertTrue("unexpected non-ASCII char U+" + Integer.toHexString(c) + " in:\n" + s, allowed);
        }
    }

    private static void assertTableBorderAlignment(String label, String text) {
        int expectedWidth = -1;
        for (String line : text.split("\n")) {
            if (line.isEmpty()) {
                break;
            }
            if (expectedWidth < 0) {
                expectedWidth = line.length();
            } else {
                Assert.assertEquals(label + " misaligned table row:\n" + text, expectedWidth, line.length());
            }
        }
        Assert.assertTrue(label + " missing table", expectedWidth > 0);
    }

    private static void collectJsonSegments(Map<String, Object> node, ObjList<String> out) {
        final Object seg = node.get("segment");
        Assert.assertNotNull("missing segment on " + node.get("Node Type"), seg);
        out.add((String) seg);
        @SuppressWarnings("unchecked")
        final List<Map<String, Object>> children = (List<Map<String, Object>>) node.get("Plans");
        if (children != null) {
            for (Map<String, Object> child : children) {
                collectJsonSegments(child, out);
            }
        }
    }

    private static int countBorderLines(String text) {
        int count = 0;
        for (String line : text.split("\n")) {
            if (line.length() >= 3 && line.chars().allMatch(c -> c == '-')) {
                count++;
            }
        }
        return count;
    }

    private static String explainJson(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        final String full = rows(compiler, context, sql);
        Assert.assertTrue(full, full.startsWith("QUERY PLAN\n"));
        return full.substring("QUERY PLAN\n".length());
    }

    private static String explainText(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        final String full = rows(compiler, context, sql);
        Assert.assertTrue(full, full.startsWith("QUERY PLAN\n"));
        return full.substring("QUERY PLAN\n".length());
    }

    private static ObjList<String> extractTableSegments(String text) {
        final ObjList<String> segs = new ObjList<>();
        final Pattern p = Pattern.compile("^\\|[* ] *\\d+ \\| (S\\d+) +\\|");
        for (String line : text.split("\n")) {
            final Matcher m = p.matcher(line);
            if (m.find()) {
                segs.add(m.group(1));
            }
        }
        return segs;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> findNodeByType(Map<String, Object> node, String nodeType) {
        if (nodeType.equals(node.get("Node Type"))) {
            return node;
        }
        final List<Map<String, Object>> children = (List<Map<String, Object>>) node.get("Plans");
        if (children != null) {
            for (Map<String, Object> child : children) {
                final Map<String, Object> found = findNodeByType(child, nodeType);
                if (found != null) {
                    return found;
                }
            }
        }
        return null;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> findScanNode(Map<String, Object> node) {
        final Object type = node.get("Node Type");
        if (type instanceof String s && s.endsWith("Scan")) {
            return node;
        }
        final List<Map<String, Object>> children = (List<Map<String, Object>>) node.get("Plans");
        if (children != null) {
            for (Map<String, Object> child : children) {
                final Map<String, Object> found = findScanNode(child);
                if (found != null) {
                    return found;
                }
            }
        }
        return null;
    }

    private static void writeParquetFile(CairoEngine engine, String table, String file, int rowGroupSize) throws Exception {
        if (inputRoot == null) {
            inputRoot = temp.newFolder().getAbsolutePath();
        }
        try (Path path = new Path(); PartitionDescriptor descriptor = new PartitionDescriptor(); TableReader reader = engine.getReader(table)) {
            PartitionEncoder.populateFromTableReader(reader, descriptor, 0);
            PartitionEncoder.encodeWithOptions(descriptor, path.of(inputRoot).concat(file), ParquetCompression.COMPRESSION_UNCOMPRESSED,
                    true, false, rowGroupSize, 0, ParquetVersion.PARQUET_VERSION_V1, 0.0);
        }
    }

    private static String formatBytes(long bytes) {
        final StringSink sink = new StringSink();
        BatchExplain.formatBytes(bytes, sink);
        return sink.toString();
    }

    private static String formatTime(long nanos) {
        final StringSink sink = new StringSink();
        BatchExplain.formatTime(nanos, sink);
        return sink.toString();
    }

    private static long getLong(Map<String, Object> obj, String key) {
        final Object v = obj.get(key);
        Assert.assertTrue("expected Long for key '" + key + "', got " + v + " in " + obj, v instanceof Long);
        return (Long) v;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> parseTopJsonObject(String json) {
        final Object parsed = new StrictJsonParser(json).parse();
        Assert.assertTrue("top-level JSON must be an array", parsed instanceof List<?>);
        final List<?> list = (List<?>) parsed;
        Assert.assertEquals("top-level JSON array must have 1 element", 1, list.size());
        Assert.assertTrue("element 0 must be an object", list.get(0) instanceof Map<?, ?>);
        return (Map<String, Object>) list.get(0);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> planOf(Map<String, Object> top) {
        final Object plan = top.get("Plan");
        Assert.assertTrue("missing Plan object", plan instanceof Map<?, ?>);
        return (Map<String, Object>) plan;
    }

    private static String rows(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        final StringSink sink = new StringSink();
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        }
        return sink.toString();
    }

    @SuppressWarnings("unchecked")
    private static long sumTreeTimeNs(Map<String, Object> node) {
        long sum = node.containsKey("timeNs") ? getLong(node, "timeNs") : 0L;
        final List<Map<String, Object>> children = (List<Map<String, Object>>) node.get("Plans");
        if (children != null) {
            for (Map<String, Object> child : children) {
                sum += sumTreeTimeNs(child);
            }
        }
        return sum;
    }

    private void runOnWorkers(int workers, Check check) throws Exception {
        final TestWorkerPool pool = new TestWorkerPool(workers, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("DROP ALL TABLES", context);
            context.setQueryEngine(QueryEngine.BATCH);
            check.run(compiler, context);
        }, configuration, LOG));
    }

    private interface Check {
        void run(SqlCompiler compiler, SqlExecutionContext context) throws Exception;
    }

    /**
     * Strict RFC-8259 recursive-descent JSON parser for tests: rejects trailing commas, duplicate keys,
     * unescaped control characters, invalid escape sequences, and trailing content.
     */
    private static final class StrictJsonParser {
        private final String input;
        private int pos;

        private StrictJsonParser(String input) {
            this.input = input;
        }

        private Object parse() {
            skipWs();
            final Object value = parseValue();
            skipWs();
            if (pos != input.length()) {
                throw new AssertionError("trailing JSON content at " + pos + ": " + input.substring(pos));
            }
            return value;
        }

        private List<Object> parseArray() {
            expect('[');
            final List<Object> list = new ArrayList<>();
            skipWs();
            if (peek() == ']') {
                pos++;
                return list;
            }
            while (true) {
                skipWs();
                list.add(parseValue());
                skipWs();
                final char c = peek();
                if (c == ']') {
                    pos++;
                    return list;
                }
                if (c != ',') {
                    throw new AssertionError("expected ',' or ']' at " + pos + " in:\n" + input);
                }
                pos++;
            }
        }

        private Object parseNumber() {
            final int start = pos;
            if (peek() == '-') {
                pos++;
            }
            if (pos >= input.length() || !Character.isDigit(input.charAt(pos))) {
                throw new AssertionError("invalid number at " + start);
            }
            if (input.charAt(pos) == '0') {
                pos++;
            } else {
                while (pos < input.length() && Character.isDigit(input.charAt(pos))) {
                    pos++;
                }
            }
            boolean isFloat = false;
            if (pos < input.length() && input.charAt(pos) == '.') {
                isFloat = true;
                pos++;
                if (pos >= input.length() || !Character.isDigit(input.charAt(pos))) {
                    throw new AssertionError("invalid fractional number at " + start);
                }
                while (pos < input.length() && Character.isDigit(input.charAt(pos))) {
                    pos++;
                }
            }
            if (pos < input.length() && (input.charAt(pos) == 'e' || input.charAt(pos) == 'E')) {
                isFloat = true;
                pos++;
                if (pos < input.length() && (input.charAt(pos) == '+' || input.charAt(pos) == '-')) {
                    pos++;
                }
                if (pos >= input.length() || !Character.isDigit(input.charAt(pos))) {
                    throw new AssertionError("invalid exponent at " + start);
                }
                while (pos < input.length() && Character.isDigit(input.charAt(pos))) {
                    pos++;
                }
            }
            final String slice = input.substring(start, pos);
            if (isFloat) {
                return Double.parseDouble(slice);
            }
            return Long.parseLong(slice);
        }

        private Map<String, Object> parseObject() {
            expect('{');
            final Map<String, Object> map = new LinkedHashMap<>();
            skipWs();
            if (peek() == '}') {
                pos++;
                return map;
            }
            while (true) {
                skipWs();
                final String key = parseString();
                if (map.containsKey(key)) {
                    throw new AssertionError("duplicate JSON key '" + key + "' at " + pos + " in:\n" + input);
                }
                skipWs();
                expect(':');
                skipWs();
                map.put(key, parseValue());
                skipWs();
                final char c = peek();
                if (c == '}') {
                    pos++;
                    return map;
                }
                if (c != ',') {
                    throw new AssertionError("expected ',' or '}' at " + pos + " in:\n" + input);
                }
                pos++;
            }
        }

        private String parseString() {
            expect('"');
            final StringBuilder sb = new StringBuilder();
            while (pos < input.length()) {
                final char c = input.charAt(pos++);
                if (c == '"') {
                    return sb.toString();
                }
                if (c < 0x20) {
                    throw new AssertionError("unescaped control char U+" + Integer.toHexString(c) + " at " + (pos - 1));
                }
                if (c == '\\') {
                    if (pos >= input.length()) {
                        throw new AssertionError("unterminated escape at " + pos);
                    }
                    final char esc = input.charAt(pos++);
                    switch (esc) {
                        case '"', '\\', '/' -> sb.append(esc);
                        case 'b' -> sb.append('\b');
                        case 'f' -> sb.append('\f');
                        case 'n' -> sb.append('\n');
                        case 'r' -> sb.append('\r');
                        case 't' -> sb.append('\t');
                        case 'u' -> {
                            if (pos + 4 > input.length()) {
                                throw new AssertionError("truncated unicode escape at " + pos);
                            }
                            sb.append((char) Integer.parseInt(input.substring(pos, pos + 4), 16));
                            pos += 4;
                        }
                        default -> throw new AssertionError("invalid JSON escape \\" + esc + " at " + (pos - 1));
                    }
                } else {
                    sb.append(c);
                }
            }
            throw new AssertionError("unterminated string in:\n" + input);
        }

        private Object parseValue() {
            final char c = peek();
            return switch (c) {
                case '{' -> parseObject();
                case '[' -> parseArray();
                case '"' -> parseString();
                case 't' -> {
                    expectLiteral("true");
                    yield Boolean.TRUE;
                }
                case 'f' -> {
                    expectLiteral("false");
                    yield Boolean.FALSE;
                }
                case 'n' -> {
                    expectLiteral("null");
                    yield null;
                }
                default -> parseNumber();
            };
        }

        private void expect(char expected) {
            if (pos >= input.length() || input.charAt(pos) != expected) {
                throw new AssertionError("expected '" + expected + "' at " + pos + " in:\n" + input);
            }
            pos++;
        }

        private void expectLiteral(String lit) {
            if (!input.startsWith(lit, pos)) {
                throw new AssertionError("expected '" + lit + "' at " + pos + " in:\n" + input);
            }
            pos += lit.length();
        }

        private char peek() {
            if (pos >= input.length()) {
                throw new AssertionError("unexpected EOF in JSON:\n" + input);
            }
            return input.charAt(pos);
        }

        private void skipWs() {
            while (pos < input.length()) {
                final char c = input.charAt(pos);
                if (c == ' ' || c == '\t' || c == '\n' || c == '\r') {
                    pos++;
                } else {
                    break;
                }
            }
        }
    }
}
