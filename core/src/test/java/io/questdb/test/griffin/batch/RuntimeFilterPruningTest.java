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

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.std.Files;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * End-to-end 4-level dynamic runtime filter pruning, EXPLAIN / EXPLAIN ANALYZE / FORMAT JSON, single-thread zero
 * fiber launch, adaptive selectivity bypass, and lifecycle/fault verification across {@code mmap}, {@code io}, and
 * {@code direct_io}.
 */
@RunWith(Parameterized.class)
public class RuntimeFilterPruningTest extends AbstractCairoTest {
    private static final Pattern KEPT_ROWS_PATTERN = Pattern.compile("kept (\\d+)/(\\d+) rows");
    private static final Pattern PRUNED_PAGES_PATTERN = Pattern.compile("pruned pages (\\d+)/(\\d+)");
    private static final Pattern PRUNED_PARTITIONS_PATTERN = Pattern.compile("pruned partitions (\\d+)/(\\d+)");
    private static final Pattern PRUNED_ROW_GROUPS_PATTERN = Pattern.compile("pruned row groups (\\d+)/(\\d+)");

    private final boolean isDirect;
    private final String readMode;

    public RuntimeFilterPruningTest(String readMode, boolean isDirect) {
        this.readMode = readMode;
        this.isDirect = isDirect;
    }

    @Parameterized.Parameters(name = "mode={0},direct={1}")
    public static Collection<Object[]> data() {
        return Arrays.asList(new Object[][]{
                {"mmap", false},
                {"io", false},
                {"io", true},
        });
    }

    @Override
    @Before
    public void setUp() {
        super.setUp();
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, isDirect ? "direct_io" : readMode);
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 2_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 4_096);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "snappy");
    }

    @Override
    @After
    public void tearDown() throws Exception {
        engine.getBatchTestHooks().setRuntimeFilterAdaptiveBypass(false, 0, 0, null);
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
        super.tearDown();
    }

    @Test
    public void testAdaptiveSelectivityBypass() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 2_048);
        assertOnWorkers((engine, compiler, context, runtime) -> {
            engine.execute(
                    """
                            CREATE TABLE rf_ab_fact AS (
                                SELECT x id, (x % 100)::INT k, x v
                                FROM long_sequence(80_000)
                            )""",
                    context
            );
            // 98 of 100 keys match -> 98% pass rate triggers adaptive selectivity bypass
            engine.execute(
                    """
                            CREATE TABLE rf_ab_dim AS (
                                SELECT x did, (x % 98)::INT k
                                FROM long_sequence(98)
                            )""",
                    context
            );

            final String sql = "SELECT /*+ leading(f d) runtime_filter */ count(), sum(f.v) FROM rf_ab_fact f JOIN rf_ab_dim d ON f.k = d.k";
            final String ref = "SELECT count(), sum(f.v) FROM rf_ab_fact f JOIN rf_ab_dim d ON f.k = d.k";
            // rf_ab_fact has x=1..80_000 (800 complete mod-100 cycles); rf_ab_dim has k=0..97.
            // Excluded rows: x % 100 in {98, 99} -> 1_600 rows, sum = 64_077_600.
            // Remaining: 78_400 rows, sum = 80_000*80_001/2 - 64_077_600 = 3_135_962_400.
            final String expected = "count\tsum\n78400\t3135962400";
            TestUtils.assertEquals("baseline non-RF query", expected, batchRows(ref, compiler, context));

            final AtomicLong bypassedBatches = new AtomicLong();
            engine.getBatchTestHooks().setRuntimeFilterAdaptiveBypass(false, 2, 1_024, bypassedBatches::addAndGet);
            try {
                assertBatchMatchesWithToTop(sql, expected, compiler, context);
                Assert.assertTrue("expected adaptive bypass batches > 0, got " + bypassedBatches.get(), bypassedBatches.get() > 0);

                final String analyze = explain("EXPLAIN ANALYZE " + sql, QueryEngine.BATCH, compiler, context);
                TestUtils.assertContains(analyze, "bypassed ");
                TestUtils.assertContains(analyze, "batch");
            } finally {
                engine.getBatchTestHooks().setRuntimeFilterAdaptiveBypass(false, 0, 0, null);
            }

            // Disabled adaptive bypass must report 0 bypassed batches and exact same result
            final AtomicLong disabledBypassed = new AtomicLong();
            engine.getBatchTestHooks().setRuntimeFilterAdaptiveBypass(true, 2, 1_024, disabledBypassed::addAndGet);
            try {
                assertBatchMatchesWithToTop(sql, expected, compiler, context);
                Assert.assertEquals(0L, disabledBypassed.get());
            } finally {
                engine.getBatchTestHooks().setRuntimeFilterAdaptiveBypass(false, 0, 0, null);
            }
        });
    }

    @Test
    public void testExplainFormatsBasicTypicalAllJsonAndAnalyzeJson() throws Exception {
        assertOnWorkers((engine, compiler, context, runtime) -> {
            engine.execute(
                    """
                            CREATE TABLE rf_ex_fact AS (
                                SELECT x id, (x % 500)::INT k, timestamp_sequence('2024-01-01', 3_600_000_000L) ts
                                FROM long_sequence(2_400)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE rf_ex_dim AS (
                                SELECT x did, (x * 11 % 500)::INT k, timestamp_sequence('2024-01-05', 3_600_000_000L) ts
                                FROM long_sequence(10)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );

            final String leafSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did FROM rf_ex_fact f JOIN rf_ex_dim d ON f.ts = d.ts";
            final String level4Sql = "SELECT /*+ leading(p d) runtime_filter */ p.id, d.did"
                    + " FROM (SELECT id, k FROM rf_ex_fact ORDER BY id LIMIT 300) p"
                    + " JOIN rf_ex_dim d ON p.k = d.k";

            // 1. BASIC hides details, predicates, and '*' marker
            final String basic = explain("EXPLAIN (FORMAT BASIC) " + leafSql, QueryEngine.BATCH, compiler, context);
            TestUtils.assertNotContains(basic, "dynamic filter");
            TestUtils.assertNotContains(basic, "|*");

            // 2. TYPICAL shows dynamic filter build on Hash Build, dynamic filter predicate + '*' on Table Scan
            final String typical = explain("EXPLAIN " + leafSql, QueryEngine.BATCH, compiler, context);
            TestUtils.assertContains(typical, "dynamic filter build:");
            TestUtils.assertContains(typical, "dynamic filter:");
            TestUtils.assertContains(typical, "|*");
            assertStrictlyAscii(typical);

            // 3. ALL includes output columns plus dynamic filter metadata
            final String all = explain("EXPLAIN (FORMAT ALL) " + leafSql, QueryEngine.BATCH, compiler, context);
            TestUtils.assertContains(all, "dynamic filter build:");
            TestUtils.assertContains(all, "dynamic filter:");
            TestUtils.assertContains(all, "output:");
            assertStrictlyAscii(all);

            // 4. FORMAT JSON includes dynamic filter build & dynamic filter predicates
            final String json = explain("EXPLAIN (FORMAT JSON) " + leafSql, QueryEngine.BATCH, compiler, context);
            TestUtils.assertContains(json, "\"dynamic filter build\":");
            TestUtils.assertContains(json, "\"dynamic filter\":");
            assertStrictlyAscii(json);
            assertValidJsonBrackets(json);

            // 5. EXPLAIN ANALYZE & ANALYZE FORMAT JSON include build stats & consumer stats
            final String analyze = explain("EXPLAIN ANALYZE " + leafSql, QueryEngine.BATCH, compiler, context);
            TestUtils.assertContains(analyze, "dynamic filter build stats:");
            TestUtils.assertContains(analyze, "dynamic filter stats:");
            TestUtils.assertContains(analyze, "pruned partitions ");
            assertStrictlyAscii(analyze);

            final String analyzeJson = explain("EXPLAIN (ANALYZE, FORMAT JSON) " + leafSql, QueryEngine.BATCH, compiler, context);
            TestUtils.assertContains(analyzeJson, "\"dynamic filter build stats\":");
            TestUtils.assertContains(analyzeJson, "\"dynamic filter stats\":");
            assertStrictlyAscii(analyzeJson);
            assertValidJsonBrackets(analyzeJson);

            // 6. Level 4 Dynamic Filter node in text and JSON
            final String level4Json = explain("EXPLAIN (ANALYZE, FORMAT JSON) " + level4Sql, QueryEngine.BATCH, compiler, context);
            TestUtils.assertContains(level4Json, "\"Node Type\": \"Dynamic Filter\"");
            TestUtils.assertContains(level4Json, "\"dynamic filter stats\":");
            assertValidJsonBrackets(level4Json);
        });
    }

    @Test
    public void testLevel1PartitionPruningNativeAndParquetFwdBwdAndEmpty() throws Exception {
        for (boolean isWal : new boolean[]{false, true}) {
            final String walClause = isWal ? "WAL" : "BYPASS WAL";
            final String suffix = isWal ? "_wal" : "_nowal";
            final String factTbl = "rf_l1_fact" + suffix;
            final String dimTbl = "rf_l1_dim" + suffix;
            final String emptyTbl = "rf_l1_empty" + suffix;
            final String nsTbl = "rf_l1_ns" + suffix;
            assertOnWorkers((engine, compiler, context, runtime) -> {
                // 10 daily partitions (2024-01-01 .. 2024-01-10), 240 rows/day = 2,400 rows + 1 trailing row on 2024-01-12
                engine.execute(
                        "CREATE TABLE " + factTbl + " (id LONG, k INT, payload VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY " + walClause,
                        context
                );
                engine.execute(
                        "INSERT INTO " + factTbl + " "
                                + "SELECT x, (x % 500)::INT, ('p_' || x)::VARCHAR, "
                                + "timestamp_sequence('2024-01-01T00:00:00.000000Z', 360_000_000L) "
                                + "FROM long_sequence(2_400)",
                        context
                );
                engine.execute(
                        "INSERT INTO " + factTbl + " VALUES (99_999, 999, 'tail', '2024-01-12T00:00:00.000000Z')",
                        context
                );
                // Dimension selects timestamps strictly inside day 5 (2024-01-05)
                engine.execute(
                        "CREATE TABLE " + dimTbl + " (did LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY " + walClause,
                        context
                );
                engine.execute(
                        "INSERT INTO " + dimTbl + " "
                                + "SELECT x, timestamp_sequence('2024-01-05T00:00:00.000000Z', 360_000_000L) "
                                + "FROM long_sequence(10)",
                        context
                );
                engine.execute("CREATE TABLE " + emptyTbl + " (did LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY " + walClause, context);
                if (isWal) {
                    drainWalQueue(engine);
                }

                // Pass A: native partitions (fwd, bwd, empty build, parallel(1) and parallel(4))
                assertLevel1Queries(factTbl, dimTbl, emptyTbl, compiler, context);

                // Pass B: convert days 1..10 to Parquet and re-verify!
                engine.execute("ALTER TABLE " + factTbl + " CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-11T00:00:00.000000Z'", context);
                if (isWal) {
                    drainWalQueue(engine);
                }
                assertLevel1Queries(factTbl, dimTbl, emptyTbl, compiler, context);

                // Pass C: TIMESTAMP_NS designated timestamp + cross-precision TIMESTAMP build
                engine.execute(
                        "CREATE TABLE " + nsTbl + " (id LONG, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY " + walClause,
                        context
                );
                engine.execute(
                        "INSERT INTO " + nsTbl + " "
                                + "SELECT x, timestamp_sequence('2024-01-01T00:00:00.000000Z', 360_000_000L)::TIMESTAMP_NS "
                                + "FROM long_sequence(2_400)",
                        context
                );
                if (isWal) {
                    drainWalQueue(engine);
                }
                final String nsSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did FROM " + nsTbl + " f JOIN " + dimTbl + " d ON f.ts = d.ts";
                assertRowsBothParallelism(nsSql, stripRfHint(nsSql), compiler, context);
                TestUtils.assertEquals(expectedLevel1IdDid(), batchRows(nsSql, compiler, context));
                final String nsAnalyze = explain("EXPLAIN ANALYZE " + nsSql, QueryEngine.BATCH, compiler, context);
                assertPrunedRatioPositive(PRUNED_PARTITIONS_PATTERN, nsAnalyze, "TIMESTAMP_NS partition pruning");
            });
        }
    }

    @Test
    public void testLevel2ParquetPageIndexPruningIncludingConstantPages() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 2_048);
        assertOnWorkers((engine, compiler, context, runtime) -> {
            // 1 single large row group (~20,000 rows, small 2 KiB pages -> many pages per column):
            // - id / k_mono use explicit PLAIN so projected RG bytes stay above the 128 KiB PageIndex
            //   threshold and k_mono spans ~80 pages instead of collapsing into 1 DELTA_BINARY_PACKED page
            // - k_step has constant blocks of 500 identical values (500 * 0, 500 * 1000, ..., 500 * 39000);
            //   explicit PLAIN keeps ~80 multi-page constant blocks instead of collapsing into 1 RLE-dict page
            engine.execute(
                    """
                            CREATE TABLE rf_pi_fact (
                                id LONG PARQUET(PLAIN),
                                k_mono LONG PARQUET(PLAIN),
                                k_step LONG PARQUET(PLAIN),
                                payload VARCHAR,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute(
                    """
                            INSERT INTO rf_pi_fact
                            SELECT
                                x,
                                x,
                                ((x - 1) / 500) * 1_000,
                                ('payload_' || x)::VARCHAR,
                                timestamp_sequence('2024-01-01', 1_000_000L)
                            FROM long_sequence(20_000)""",
                    context
            );
            engine.execute(
                    "INSERT INTO rf_pi_fact VALUES (999_999, 999_999, 999_999, 'tail', '2024-01-02T00:00:00.000000Z')",
                    context
            );
            engine.execute("ALTER TABLE rf_pi_fact CONVERT PARTITION TO PARQUET LIST '2024-01-01'", context);

            // Dim A: narrow range on k_mono -> RG min/max [1, 20_000] cannot skip the single RG,
            // so Stream C PageIndex prunes ~95% of pages!
            engine.execute("CREATE TABLE rf_pi_dim_mono AS (SELECT x did, (10_000L + x) k FROM long_sequence(50))", context);
            final String monoSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did FROM rf_pi_fact f JOIN rf_pi_dim_mono d ON f.k_mono = d.k";
            assertRowsBothParallelism(monoSql, stripRfHint(monoSql), compiler, context);
            Assert.assertEquals(51L, batchRows(monoSql, compiler, context).lines().count());
            final String monoAnalyze = explain("EXPLAIN ANALYZE " + monoSql, QueryEngine.BATCH, compiler, context);
            assertPrunedRatioPositive(PRUNED_PAGES_PATTERN, monoAnalyze, "PageIndex range pruning");

            // Dim B: > 64 keys (80 keys) with wide [min=0, max=39_000] so RG min/max does NOT prune AND
            // exact_values is NOT used (> 64 keys), while constant-value pages in k_step hit ExactBitset/SplitBloom!
            engine.execute(
                    """
                            CREATE TABLE rf_pi_dim_const AS (
                                SELECT x did,
                                       CASE WHEN x = 1 THEN 0L
                                            WHEN x = 2 THEN 39_000L
                                            ELSE (500L + x)
                                       END k
                                FROM long_sequence(80)
                            )""",
                    context
            );
            final String constSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, f.payload, d.did FROM rf_pi_fact f JOIN rf_pi_dim_const d ON f.k_step = d.k";
            assertRowsBothParallelism(constSql, stripRfHint(constSql), compiler, context);
            // 500 rows for k_step=0 (x=1..500) + 500 rows for k_step=39_000 (x=19_501..20_000) + header = 1_001 lines.
            Assert.assertEquals(1_001L, batchRows(constSql, compiler, context).lines().count());
            final String constAnalyze = explain("EXPLAIN ANALYZE " + constSql, QueryEngine.BATCH, compiler, context);
            assertPrunedRatioPositive(PRUNED_PAGES_PATTERN, constAnalyze, "PageIndex constant-page Bloom/Bitset pruning");
        });
    }

    @Test
    public void testLevel2ParquetRleDictionaryPruning() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 2_048);
        assertOnWorkers((engine, compiler, context, runtime) -> {
            // 6 row groups of 4,000 rows each = 24,000 rows.
            // Low-cardinality SYMBOL and LONG columns encoded with RLE_DICTIONARY where each RG has disjoint keys:
            // RG 0..5 get symbols sym_rg0_0..sym_rg0_3 ... sym_rg5_0..sym_rg5_3 and longs 0..3, 100..103, ..., 500..503.
            engine.execute(
                    """
                            CREATE TABLE rf_dict_fact (
                                id LONG,
                                k_long LONG,
                                k_sym SYMBOL,
                                k_vc VARCHAR,
                                payload VARCHAR,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute(
                    """
                            INSERT INTO rf_dict_fact
                            SELECT
                                x,
                                (((x - 1) / 4_000) * 100 + (x % 4))::LONG,
                                ('sym_rg' || ((x - 1) / 4_000) || '_' || (x % 4))::SYMBOL,
                                ('vc_rg' || ((x - 1) / 4_000) || '_' || (x % 4))::VARCHAR,
                                ('payload_' || x)::VARCHAR,
                                timestamp_sequence('2024-01-01', 1_000_000L)
                            FROM long_sequence(24_000)""",
                    context
            );
            engine.execute(
                    "INSERT INTO rf_dict_fact VALUES (999_999, 999_999, 'sym_tail', 'vc_tail', 'tail', '2024-01-02T00:00:00.000000Z')",
                    context
            );
            engine.execute("ALTER TABLE rf_dict_fact CONVERT PARTITION TO PARQUET LIST '2024-01-01'", context);

            // Dimension picks values ONLY from RG 2 and RG 4 (and only 1 of 4 values inside each RG!),
            // so RG 0, 1, 3, 5 can be pruned and non-matching rows in RG 2/4 are dropped by RLE dictionary filter.
            engine.execute(
                    """
                            CREATE TABLE rf_dict_dim AS (
                                SELECT x did,
                                       CASE WHEN x = 1 THEN 201L ELSE 402L END k_long,
                                       CASE WHEN x = 1 THEN 'sym_rg2_1' ELSE 'sym_rg4_2' END::SYMBOL k_sym,
                                       CASE WHEN x = 1 THEN 'vc_rg2_1' ELSE 'vc_rg4_2' END::VARCHAR k_vc
                                FROM long_sequence(2)
                            )""",
                    context
            );

            for (String col : new String[]{"k_sym", "k_vc", "k_long"}) {
                final String rfSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, f.payload, d.did"
                        + " FROM rf_dict_fact f JOIN rf_dict_dim d ON f." + col + " = d." + col;
                final String baseSql = stripRfHint(rfSql);
                assertRowsBothParallelism(rfSql, baseSql, compiler, context);
                // RG 2 (1_000 rows matching x % 4 == 1) + RG 4 (1_000 rows matching x % 4 == 2) + header = 2_001 lines.
                Assert.assertEquals(2_001L, batchRows(rfSql, compiler, context).lines().count());

                final PlanAnalysis rfEvidence = runWithEvidence(rfSql, compiler, context);
                final PlanAnalysis baseEvidence = runWithEvidence(baseSql, compiler, context);
                final long rfDictDropped = rfEvidence.getMetric(PlanAnalysis.Metric.DICTIONARY_DROPPED_ROWS);
                final long rfDecomp = rfEvidence.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
                final long baseDecomp = baseEvidence.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
                Assert.assertTrue(
                        col + " expected dictionary pruning or reduced decompressed pages: rfDictDropped="
                                + rfDictDropped
                                + ", rfDecomp=" + rfDecomp
                                + ", baseDecomp=" + baseDecomp,
                        rfDictDropped > 0 || rfDecomp < baseDecomp
                );
            }
        });
    }

    @Test
    public void testLevel2ParquetRowGroupMinMaxInlineBloomAndAddColumn() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 2_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 4_096);
        assertOnWorkers((engine, compiler, context, runtime) -> {
            // 10 row groups of 2,000 rows = 20,000 rows in one Parquet partition:
            // - k_mono ascends 1..20_000 (RG min/max prunes 9/10 RGs)
            // - k_hash has wide min/max in every RG (0 and 1_000_000 in every RG!) PLUS unique per-RG hashed keys
            //   so ONLY Parquet Bloom filter (not min/max!) can prune non-matching RGs when dim has <= 64 keys!
            engine.execute(
                    """
                            CREATE TABLE rf_rg_fact (
                                id LONG,
                                k_mono LONG,
                                k_hash LONG PARQUET(BLOOM_FILTER),
                                payload VARCHAR,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute(
                    """
                            INSERT INTO rf_rg_fact
                            SELECT
                                x,
                                x,
                                CASE
                                    WHEN (x - 1) % 2_000 = 0 THEN 0L
                                    WHEN (x - 1) % 2_000 = 1 THEN 1_000_000L
                                    ELSE ((x - 1) / 2_000) * 100_000L + ((x * 2654435761L) % 50_000L)
                                END,
                                ('payload_' || x)::VARCHAR,
                                timestamp_sequence('2024-01-01', 1_000_000L)
                            FROM long_sequence(20_000)""",
                    context
            );
            engine.execute(
                    "INSERT INTO rf_rg_fact VALUES (999_999, 999_999, 999_999, 'tail', '2024-01-05T00:00:00.000000Z')",
                    context
            );
            engine.execute(
                    "ALTER TABLE rf_rg_fact CONVERT PARTITION TO PARQUET LIST '2024-01-01' WITH (bloom_filter_columns = 'k_hash')",
                    context
            );

            // Case A: Min/max RG pruning on k_mono (10 RGs total, only RG 5 matches)
            engine.execute("CREATE TABLE rf_rg_dim_mono AS (SELECT x did, (10_500L + x) k FROM long_sequence(20))", context);
            final String monoSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did FROM rf_rg_fact f JOIN rf_rg_dim_mono d ON f.k_mono = d.k";
            assertRowsBothParallelism(monoSql, stripRfHint(monoSql), compiler, context);
            Assert.assertEquals(21L, batchRows(monoSql, compiler, context).lines().count());
            final String monoAnalyze = explain("EXPLAIN ANALYZE " + monoSql, QueryEngine.BATCH, compiler, context);
            assertPrunedRatioPositive(PRUNED_ROW_GROUPS_PATTERN, monoAnalyze, "Parquet RG min/max pruning");

            // Case B: Inline Parquet Bloom filter RG pruning on k_hash (<= 64 keys -> OP_EQ hits Bloom filter!)
            engine.execute(
                    """
                            CREATE TABLE rf_rg_dim_bloom AS (
                                SELECT 1L did, k_hash k FROM rf_rg_fact WHERE id IN (6_010, 6_020, 6_030)
                            )""",
                    context
            );
            final String bloomSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did FROM rf_rg_fact f JOIN rf_rg_dim_bloom d ON f.k_hash = d.k";
            assertRowsBothParallelism(bloomSql, stripRfHint(bloomSql), compiler, context);
            TestUtils.assertEquals("id\tdid\n6010\t1\n6020\t1\n6030\t1", batchRows(bloomSql, compiler, context));
            final String bloomAnalyze = explain("EXPLAIN ANALYZE " + bloomSql, QueryEngine.BATCH, compiler, context);
            assertPrunedRatioPositive(PRUNED_ROW_GROUPS_PATTERN, bloomAnalyze, "Parquet inline Bloom RG pruning");

            // Case C: ADD COLUMN after Parquet partition exists (column top NULLs in partition 1, populated in partition 2)
            engine.execute("ALTER TABLE rf_rg_fact ADD COLUMN added_k INT", context);
            engine.execute(
                    """
                            INSERT INTO rf_rg_fact
                            SELECT
                                20_000 + x,
                                20_000 + x,
                                20_000 + x,
                                ('p2_' || x)::VARCHAR,
                                timestamp_sequence('2024-01-02', 1_000_000L),
                                (x % 50)::INT
                            FROM long_sequence(2_000)""",
                    context
            );
            engine.execute("ALTER TABLE rf_rg_fact CONVERT PARTITION TO PARQUET LIST '2024-01-02'", context);
            engine.execute("CREATE TABLE rf_rg_dim_added AS (SELECT x did, (x * 7 % 50)::INT k FROM long_sequence(4))", context);

            final String addedSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, f.added_k, d.did"
                    + " FROM rf_rg_fact f JOIN rf_rg_dim_added d ON f.added_k = d.k";
            assertRowsBothParallelism(addedSql, stripRfHint(addedSql), compiler, context);
            // 4 keys in {7, 14, 21, 28} x 40 matching rows in partition 2 + header = 161 lines.
            Assert.assertEquals(161L, batchRows(addedSql, compiler, context).lines().count());
        });
    }

    @Test
    public void testLevel3LateMaterializationReducesPayloadIo() throws Exception {
        assertOnWorkers((engine, compiler, context, runtime) -> {
            engine.execute(
                    """
                            CREATE TABLE rf_l3_fact AS (
                                SELECT
                                    x id,
                                    (x % 1_000)::INT k,
                                    ('payload_column_one_wide_text_' || x || '_padding_0123456789abcdef')::VARCHAR p1,
                                    ('payload_column_two_wide_text_' || x || '_padding_0123456789abcdef')::VARCHAR p2,
                                    ('payload_column_three_wide_text_' || x || '_padding_0123456789abcdef')::VARCHAR p3,
                                    timestamp_sequence('2024-01-01', 1_000_000L) ts
                                FROM long_sequence(20_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute(
                    "CREATE TABLE rf_l3_dim AS (SELECT x did, (x * 37 % 1_000)::INT k FROM long_sequence(5))",
                    context
            );

            // Selective join (0.5% match rate) over native and Parquet
            final String rfSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, f.p1, f.p2, f.p3, d.did"
                    + " FROM rf_l3_fact f JOIN rf_l3_dim d ON f.k = d.k";
            final String baseSql = stripRfHint(rfSql);
            assertRowsBothParallelism(rfSql, baseSql, compiler, context);

            // Convert to Parquet and assert late-materialization evidence (late windows > 0 and fewer read/decompressed pages)
            engine.execute(
                    "INSERT INTO rf_l3_fact VALUES (999_999, 999_999, 't1', 't2', 't3', '2024-01-02T00:00:00.000000Z')",
                    context
            );
            engine.execute("ALTER TABLE rf_l3_fact CONVERT PARTITION TO PARQUET LIST '2024-01-01'", context);
            assertRowsBothParallelism(rfSql, baseSql, compiler, context);

            final PlanAnalysis rfEvidence = runWithEvidence(rfSql, compiler, context);
            final PlanAnalysis baseEvidence = runWithEvidence(baseSql, compiler, context);
            final long rfLateWindows = rfEvidence.getMetric(PlanAnalysis.Metric.LATE_WINDOWS);
            final long rfRead = rfEvidence.getMetric(PlanAnalysis.Metric.READ_BYTES);
            final long baseRead = baseEvidence.getMetric(PlanAnalysis.Metric.READ_BYTES);
            final long rfDecomp = rfEvidence.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
            final long baseDecomp = baseEvidence.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
            Assert.assertTrue(
                    "expected lateWindows > 0 or reduced payload IO under " + readMode + " (direct=" + isDirect + "):"
                            + " lateWindows=" + rfLateWindows
                            + ", rfRead=" + rfRead
                            + ", baseRead=" + baseRead
                            + ", rfDecomp=" + rfDecomp
                            + ", baseDecomp=" + baseDecomp,
                    rfLateWindows > 0
                            || rfDecomp < baseDecomp
                            || (baseRead > 0 && rfRead < baseRead)
            );
        });
    }

    @Test
    public void testLifecycleBindVarsMutationsLimitCancelAndOomGracefulBypass() throws Exception {
        assertOnWorkers((engine, compiler, context, runtime) -> {
            engine.execute(
                    """
                            CREATE TABLE rf_lc_fact AS (
                                SELECT
                                    x id,
                                    (x % 200)::INT k,
                                    timestamp_sequence('2024-01-01', 3_600_000_000L) ts
                                FROM long_sequence(2_400)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE rf_lc_dim AS (
                                SELECT
                                    x did,
                                    (x % 200)::INT k,
                                    timestamp_sequence('2024-01-01', 3_600_000_000L) ts
                                FROM long_sequence(200)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );

            // 1. Pooled compiled factory reused across changing bind variables ($1) + toTop()
            final String bindSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did"
                    + " FROM rf_lc_fact f JOIN (SELECT * FROM rf_lc_dim WHERE k = $1) d ON f.k = d.k";
            final String bindRef = stripRfHint(bindSql);
            context.getBindVariableService().clear();
            context.getBindVariableService().setInt(0, 5);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(bindSql, context).getRecordCursorFactory()) {
                for (int keyVal : new int[]{5, 19, 999, 5, 42}) {
                    context.getBindVariableService().setInt(0, keyVal);
                    final String expected = expectedMod200Join(keyVal, keyVal);
                    TestUtils.assertEquals("bind=" + keyVal + " baseline", expected, batchRows(bindRef, compiler, context));
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        TestUtils.assertEquals("bind=" + keyVal + " pass 1", expected, sortedRows(cursor, factory));
                        cursor.toTop();
                        TestUtils.assertEquals("bind=" + keyVal + " toTop", expected, sortedRows(cursor, factory));
                    }
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }

            // 2. Early LIMIT cancellation leaves zero leaks and keeps subsequent queries healthy
            final String limitSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did"
                    + " FROM rf_lc_fact f JOIN rf_lc_dim d ON f.k = d.k LIMIT 5";
            final QueryEngine previousEngine2 = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(limitSql, context).getRecordCursorFactory()) {
                try (RecordCursor cursor = factory.getCursor(context)) {
                    int count = 0;
                    while (cursor.hasNext()) {
                        count++;
                    }
                    Assert.assertEquals(5, count);
                }
                // Partial read then abrupt close without draining
                try (RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                }
            } finally {
                context.setQueryEngine(previousEngine2);
            }

            // 3. TRUNCATE & ALTER TABLE ADD COLUMN between executions
            final String mutSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did FROM rf_lc_fact f JOIN (SELECT * FROM rf_lc_dim WHERE did <= 5) d ON f.k = d.k";
            assertRowsBothParallelism(mutSql, stripRfHint(mutSql), compiler, context);
            engine.execute("TRUNCATE TABLE rf_lc_dim", context);
            assertRowsBothParallelism(mutSql, stripRfHint(mutSql), compiler, context);
            engine.execute("ALTER TABLE rf_lc_dim ADD COLUMN extra INT", context);
            engine.execute("INSERT INTO rf_lc_dim VALUES (1, 7, '2024-01-02T00:00:00.000000Z', 99)", context);
            assertRowsBothParallelism(mutSql, stripRfHint(mutSql), compiler, context);

            // 4. Tight per-query MemoryTracker: either degrades RF gracefully to BYPASSED and returns exact results,
            //    or throws OOM cleanly with zero native memory leaks!
            final String oomSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did FROM rf_lc_fact f JOIN rf_lc_dim d ON f.k = d.k";
            final String oomExpected = expectedMod200Join(7, 1);
            TestUtils.assertEquals("oom baseline", oomExpected, batchRows(stripRfHint(oomSql), compiler, context));
            for (long limitBytes : new long[]{4_096L, 64_000L, 512_000L}) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limitBytes);
                final MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(
                        context.getSecurityContext(),
                        1L,
                        MemoryTrackerWorkload.QUERY
                );
                Assert.assertEquals(limitBytes, tracker.getLimit());
                try {
                    final SqlExecutionContextImpl oomCtx = new SqlExecutionContextImpl(engine, 1);
                    oomCtx.with(context.getSecurityContext(), context.getBindVariableService(), null);
                    oomCtx.setMemoryTracker(tracker);
                    oomCtx.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(oomSql, oomCtx).getRecordCursorFactory()) {
                        try (RecordCursor cursor = factory.getCursor(oomCtx)) {
                            TestUtils.assertEquals("oomLimit=" + limitBytes, oomExpected, sortedRows(cursor, factory));
                        }
                    } catch (CairoException e) {
                        Assert.assertTrue("unexpected non-OOM CairoException: " + e.getMessage(), e.isOutOfMemory());
                    }
                } finally {
                    Assert.assertEquals(0L, tracker.getUsed());
                    tracker.close();
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            }
        });
    }

    @Test
    public void testParallelOneZeroFiberLaunches() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 100_000);
        assertOnWorkers((engine, compiler, context, runtime) -> {
            engine.execute(
                    """
                            CREATE TABLE rf_st_fact AS (
                                SELECT x id, (x % 500)::INT k, x v, timestamp_sequence('2024-01-01', 360_000_000L) ts
                                FROM long_sequence(10_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE rf_st_dim AS (
                                SELECT x did, (x * 17 % 500)::INT k, timestamp_sequence('2024-01-05', 360_000_000L) ts
                                FROM long_sequence(10)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );

            final String[] parallelOneQueries = {
                    "SELECT /*+ parallel(1) leading(f d) runtime_filter */ f.id, d.did FROM rf_st_fact f JOIN rf_st_dim d ON f.k = d.k",
                    "SELECT /*+ parallel(1) leading(f d) runtime_filter */ f.id, d.did FROM rf_st_fact f JOIN rf_st_dim d ON f.ts = d.ts",
                    "SELECT /*+ parallel(1) runtime_filter */ f.id, d.did FROM rf_st_fact f JOIN rf_st_dim d ON f.k = d.k",
            };
            final long[] expectedLineCounts = {201L, 11L, 201L};
            for (int i = 0; i < parallelOneQueries.length; i++) {
                final String sql = parallelOneQueries[i];
                final String expected = batchRows(stripRfHint(sql), compiler, context);
                Assert.assertEquals("expected row count for " + sql, expectedLineCounts[i], expected.lines().count());
                if (i == 1) {
                    TestUtils.assertEquals(expectedLevel1IdDid(), expected);
                }
                final long before = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                assertBatchMatchesWithToTop(sql, expected, compiler, context);
                final long launches = runtime.getLaunchCount(LaunchResult.LAUNCHED) - before;
                Assert.assertEquals("expected 0 fiber launches for parallel(1) query: " + sql, 0L, launches);
            }
        });
    }

    @Test
    public void testAdaptiveRestingWithRleDictionaryAndLateMaterialization() throws Exception {
        assertOnWorkers((engine, compiler, context, runtime) -> {
            engine.execute(
                    """
                            CREATE TABLE rf_h2_fact AS (
                                SELECT
                                    x id,
                                    ('cat_' || (x % 4))::SYMBOL sym,
                                    (x % 20)::INT k,
                                    rpad('payload_' || x, 96, '.') pad,
                                    ('2024-01-01'::TIMESTAMP + (x * 1_000_000L))::TIMESTAMP ts
                                FROM long_sequence(24_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute("INSERT INTO rf_h2_fact VALUES (999_999, 'cat_0', 0, 'tail', '2024-01-02T00:00:00.000000Z')", context);
            // Keep k non-dictionary so the test exercises non-dict ADAPTIVE_RESTING alongside RLE-dict sym.
            engine.execute("ALTER TABLE rf_h2_fact ALTER COLUMN k SET PARQUET(PLAIN)", context);
            engine.execute("ALTER TABLE rf_h2_fact CONVERT PARTITION TO PARQUET LIST '2024-01-01'", context);

            // d1 matches 1 of 4 RLE-dict symbols (triggers isRangeWithDroppedRows() / dict drops).
            engine.execute("CREATE TABLE rf_h2_d1 AS (SELECT 'cat_2'::SYMBOL sym, 1::INT w1 FROM long_sequence(1))", context);
            // d2 matches all 20 k values (100% pass rate on k -> triggers ADAPTIVE_RESTING!).
            engine.execute("CREATE TABLE rf_h2_d2 AS (SELECT (x - 1)::INT k, x w2 FROM long_sequence(20))", context);

            final AtomicLong observedBypassed = new AtomicLong();
            engine.getBatchTestHooks().setRuntimeFilterAdaptiveBypass(false, 2, 2_048, observedBypassed::addAndGet);
            try {
                // Multi-RF on Parquet where sym is dict-filtered and k triggers ADAPTIVE_RESTING.
                final String mixedSql = "SELECT /*+ leading(f d1 d2) runtime_filter */ f.id, f.pad, d1.w1, d2.w2"
                        + " FROM rf_h2_fact f"
                        + " JOIN rf_h2_d1 d1 ON f.sym = d1.sym"
                        + " JOIN rf_h2_d2 d2 ON f.k = d2.k";
                assertRowsBothParallelism(mixedSql, stripRfHint(mixedSql), compiler, context);
                final String mixedAnalyze = explain("EXPLAIN ANALYZE " + mixedSql, QueryEngine.BATCH, compiler, context);
                TestUtils.assertContains(mixedAnalyze, "dynamic filter stats:");

                // Non-dict selective->pass-all sampling with LateFilterRows active while entering ADAPTIVE_RESTING.
                observedBypassed.set(0);
                final String lateRestSql = "SELECT /*+ leading(f d2) runtime_filter */ f.id, f.pad, d2.w2"
                        + " FROM rf_h2_fact f"
                        + " JOIN rf_h2_d2 d2 ON f.k = d2.k";
                assertRowsBothParallelism(lateRestSql, stripRfHint(lateRestSql), compiler, context);
                Assert.assertTrue("expected adaptive resting bypass during late materialization", observedBypassed.get() > 0);
            } finally {
                engine.getBatchTestHooks().setRuntimeFilterAdaptiveBypass(false, 0, 0, null);
            }
        });
    }

    @Test
    public void testExplainAnalyzeExactRowCountsAboveBatch16() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 2_048);
        assertOnWorkers((engine, compiler, context, runtime) -> {
            // 50,000 rows (> 32,768 sampling threshold) on native mmap/io scan with ~2% selectivity.
            engine.execute(
                    """
                            CREATE TABLE rf_h1_fact AS (
                                SELECT
                                    x id,
                                    (x % 500)::INT k,
                                    x v,
                                    ('2024-01-01'::TIMESTAMP + (x * 1_000L))::TIMESTAMP ts
                                FROM long_sequence(50_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE rf_h1_dim AS (
                                SELECT (x * 37 % 500)::INT k, x did
                                FROM long_sequence(10)
                            )""",
                    context
            );
            final String sql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did"
                    + " FROM rf_h1_fact f JOIN rf_h1_dim d ON f.k = d.k";
            assertRowsBothParallelism(sql, stripRfHint(sql), compiler, context);

            // Pass 1: default adaptive sampling (must NOT freeze kept/tested at batch 16 via NativeRun fusion!).
            final String analyzeDefault = explain("EXPLAIN ANALYZE " + sql, QueryEngine.BATCH, compiler, context);
            final Matcher mDefault = KEPT_ROWS_PATTERN.matcher(analyzeDefault);
            Assert.assertTrue("expected kept K/T rows in:\n" + analyzeDefault, mDefault.find());
            final long keptDefault = Long.parseLong(mDefault.group(1));
            final long testedDefault = Long.parseLong(mDefault.group(2));
            Assert.assertEquals("all 50_000 rows must be accounted in EXPLAIN ANALYZE:\n" + analyzeDefault, 50_000L, testedDefault);
            Assert.assertTrue("selective filter should keep ~1_000 rows, got " + keptDefault + "\n" + analyzeDefault,
                    keptDefault >= 1_000L && keptDefault < 5_000L);

            // Pass 2: adaptive bypass explicitly disabled -> same exact 50,000 tested rows.
            engine.getBatchTestHooks().setRuntimeFilterAdaptiveBypass(true, 0, 0, null);
            try {
                final String analyzeDisabled = explain("EXPLAIN ANALYZE " + sql, QueryEngine.BATCH, compiler, context);
                final Matcher mDisabled = KEPT_ROWS_PATTERN.matcher(analyzeDisabled);
                Assert.assertTrue("expected kept K/T rows in:\n" + analyzeDisabled, mDisabled.find());
                Assert.assertEquals("all 50_000 rows must be accounted with adaptive bypass off:\n" + analyzeDisabled,
                        50_000L, Long.parseLong(mDisabled.group(2)));
            } finally {
                engine.getBatchTestHooks().setRuntimeFilterAdaptiveBypass(false, 0, 0, null);
            }
        });
    }

    @Test
    public void testParquetOver64KeysWithNullAndSpecialTypes() throws Exception {
        assertOnWorkers((engine, compiler, context, runtime) -> {
            // > 64 distinct keys (80 keys) + NULL for GEOHASH (all 4 widths), LONG256, INTERVAL, BINARY, FLOAT, DOUBLE.
            final String[][] cases = {
                    {"GEOHASH(5b)", "CASE WHEN x % 31 = 0 THEN NULL ELSE (x % 30)::GEOHASH(5b) END",
                            "CASE WHEN x = 1 THEN NULL ELSE (x % 20)::GEOHASH(5b) END", "25"},
                    {"GEOHASH(12b)", "CASE WHEN x % 31 = 0 THEN NULL ELSE (x % 200)::GEOHASH(12b) END",
                            "CASE WHEN x = 1 THEN NULL ELSE (x % 90)::GEOHASH(12b) END", "80"},
                    {"GEOHASH(25b)", "CASE WHEN x % 31 = 0 THEN NULL ELSE (x % 200)::GEOHASH(25b) END",
                            "CASE WHEN x = 1 THEN NULL ELSE (x % 90)::GEOHASH(25b) END", "80"},
                    {"GEOHASH(50b)", "CASE WHEN x % 31 = 0 THEN NULL ELSE (x % 200)::GEOHASH(50b) END",
                            "CASE WHEN x = 1 THEN NULL ELSE (x % 90)::GEOHASH(50b) END", "80"},
                    {"LONG256", "CASE WHEN x % 31 = 0 THEN NULL ELSE to_long256(x % 200, 1, 2, 3) END",
                            "CASE WHEN x = 1 THEN NULL ELSE to_long256(x % 90, 1, 2, 3) END", "80"},
                    {"FLOAT", "CASE WHEN x % 29 = 0 THEN NULL WHEN x % 31 = 0 THEN -0.0::FLOAT WHEN x % 37 = 0 THEN 0.0::FLOAT WHEN x % 41 = 0 THEN (1.0 / 0.0)::FLOAT WHEN x % 43 = 0 THEN (-1.0 / 0.0)::FLOAT ELSE ((x % 200) * 0.5)::FLOAT END",
                            "CASE WHEN x = 1 THEN NULL WHEN x = 2 THEN -0.0::FLOAT WHEN x = 3 THEN 0.0::FLOAT WHEN x = 4 THEN (1.0 / 0.0)::FLOAT WHEN x = 5 THEN (-1.0 / 0.0)::FLOAT ELSE ((x % 90) * 0.5)::FLOAT END", "80"},
                    {"DOUBLE", "CASE WHEN x % 29 = 0 THEN NULL WHEN x % 31 = 0 THEN -0.0 WHEN x % 37 = 0 THEN 0.0 WHEN x % 41 = 0 THEN (1.0 / 0.0) WHEN x % 43 = 0 THEN (-1.0 / 0.0) ELSE ((x % 200) * 0.25) END",
                            "CASE WHEN x = 1 THEN NULL WHEN x = 2 THEN -0.0 WHEN x = 3 THEN 0.0 WHEN x = 4 THEN (1.0 / 0.0) WHEN x = 5 THEN (-1.0 / 0.0) ELSE ((x % 90) * 0.25) END", "80"},
            };
            for (int i = 0; i < cases.length; i++) {
                final String fTbl = "rf_c12_f_" + i;
                final String dTbl = "rf_c12_d_" + i;
                engine.execute(
                        "CREATE TABLE " + fTbl + " AS ("
                                + " SELECT x id, (" + cases[i][1] + ") k,"
                                + " ('2024-01-01'::TIMESTAMP + (x * 1_000_000L))::TIMESTAMP ts"
                                + " FROM long_sequence(2_000)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );
                engine.execute(
                        "INSERT INTO " + fTbl + " VALUES (99_999, NULL, '2024-01-02T00:00:00.000000Z')",
                        context
                );
                engine.execute("ALTER TABLE " + fTbl + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'", context);
                engine.execute(
                        "CREATE TABLE " + dTbl + " AS (SELECT x did, (" + cases[i][2] + ") k FROM long_sequence(" + cases[i][3] + "))",
                        context
                );
                final String sql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did"
                        + " FROM " + fTbl + " f JOIN " + dTbl + " d ON f.k = d.k";
                final String expected = batchRows(stripRfHint(sql), compiler, context);
                Assert.assertTrue("case " + i + " (" + cases[i][0] + ") must have matching rows",
                        expected.lines().count() > 1);
                assertRowsBothParallelism(sql, stripRfHint(sql), compiler, context);
            }

            // BINARY with > 64 distinct keys + NULL on Parquet partition (C1: must not emit bogus OP_IS_NULL).
            engine.execute(
                    """
                            CREATE TABLE rf_c1_bin_fact AS (
                                SELECT
                                    x id,
                                    CASE WHEN x % 31 = 0 THEN NULL ELSE rnd_bin(8, 8, 0) END k,
                                    ('2024-01-01'::TIMESTAMP + (x * 1_000_000L))::TIMESTAMP ts
                                FROM long_sequence(1_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute("INSERT INTO rf_c1_bin_fact VALUES (99_999, NULL, '2024-01-02T00:00:00.000000Z')", context);
            engine.execute("ALTER TABLE rf_c1_bin_fact CONVERT PARTITION TO PARQUET LIST '2024-01-01'", context);
            engine.execute(
                    """
                            CREATE TABLE rf_c1_bin_dim AS (
                                SELECT id did, k FROM rf_c1_bin_fact WHERE id <= 90
                            )""",
                    context
            );
            final String binSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did"
                    + " FROM rf_c1_bin_fact f JOIN rf_c1_bin_dim d ON f.k = d.k";
            final String binExpected = batchRows(stripRfHint(binSql), compiler, context);
            Assert.assertTrue("BINARY > 64 keys + NULL must return matches", binExpected.lines().count() > 64);
            assertRowsBothParallelism(binSql, stripRfHint(binSql), compiler, context);

            // INTERVAL joins (<= 64 keys AND > 64 keys + NULL) computed over Parquet source (C1 + C2).
            engine.execute(
                    """
                            CREATE TABLE rf_c2_iv_src AS (
                                SELECT
                                    x id,
                                    (x % 200) iv_lo,
                                    ('2024-01-01'::TIMESTAMP + (x * 1_000_000L))::TIMESTAMP ts
                                FROM long_sequence(1_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute("INSERT INTO rf_c2_iv_src VALUES (99_999, 0, '2024-01-02T00:00:00.000000Z')", context);
            engine.execute("ALTER TABLE rf_c2_iv_src CONVERT PARTITION TO PARQUET LIST '2024-01-01'", context);
            for (int dimCount : new int[]{12, 80}) {
                final String ivSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did"
                        + " FROM ("
                        + "   SELECT id, CASE WHEN id % 31 = 0 THEN NULL ELSE interval(iv_lo * 1_000L, iv_lo * 1_000L + 500L) END k"
                        + "   FROM rf_c2_iv_src"
                        + " ) f"
                        + " JOIN ("
                        + "   SELECT x did, CASE WHEN x = 1 THEN NULL ELSE interval((x % 90) * 1_000L, (x % 90) * 1_000L + 500L) END k"
                        + "   FROM long_sequence(" + dimCount + ")"
                        + " ) d ON f.k = d.k";
                final String ivExpected = batchRows(stripRfHint(ivSql), compiler, context);
                Assert.assertTrue("INTERVAL dimCount=" + dimCount + " must return matches", ivExpected.lines().count() > 1);
                assertRowsBothParallelism(ivSql, stripRfHint(ivSql), compiler, context);
            }

            // BOOLEAN / BYTE / SHORT with ALTER TABLE ADD COLUMN column tops on Parquet partition.
            engine.execute(
                    """
                            CREATE TABLE rf_c12_top AS (
                                SELECT x id, ('2024-01-01'::TIMESTAMP + (x * 1_000_000L))::TIMESTAMP ts
                                FROM long_sequence(1_500)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute("ALTER TABLE rf_c12_top ADD COLUMN b BOOLEAN", context);
            engine.execute("ALTER TABLE rf_c12_top ADD COLUMN by BYTE", context);
            engine.execute("ALTER TABLE rf_c12_top ADD COLUMN sh SHORT", context);
            engine.execute(
                    """
                            INSERT INTO rf_c12_top
                            SELECT
                                1_500 + x,
                                ('2024-01-01T01:00:00.000000Z'::TIMESTAMP + (x * 1_000_000L))::TIMESTAMP,
                                (x % 2 = 0),
                                ((x % 40) - 20)::BYTE,
                                ((x % 200) - 100)::SHORT
                            FROM long_sequence(1_500)""",
                    context
            );
            engine.execute("INSERT INTO rf_c12_top VALUES (99_999, '2024-01-02T00:00:00.000000Z', true, 1::BYTE, 1::SHORT)", context);
            engine.execute("ALTER TABLE rf_c12_top CONVERT PARTITION TO PARQUET LIST '2024-01-01'", context);

            engine.execute("CREATE TABLE rf_c12_top_d AS (SELECT x did, (x = 1) b, (x - 2)::BYTE by, (x - 2)::SHORT sh FROM long_sequence(5))", context);
            for (String col : new String[]{"b", "by", "sh"}) {
                final String topSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did"
                        + " FROM rf_c12_top f JOIN rf_c12_top_d d ON f." + col + " = d." + col;
                assertRowsBothParallelism(topSql, stripRfHint(topSql), compiler, context);
            }
        });
    }

    @Test
    public void testParquetSingleAndCompositeRuntimeFilterSameTable() throws Exception {
        assertOnWorkers((engine, compiler, context, runtime) -> {
            engine.execute(
                    """
                            CREATE TABLE rf_c3b_fact AS (
                                SELECT
                                    x id,
                                    ('sym_' || (x % 5))::SYMBOL sym,
                                    (x % 60)::INT k1,
                                    (x % 15)::INT k2,
                                    rpad('p_' || x, 64, '.') pad,
                                    ('2024-01-01'::TIMESTAMP + (x * 1_000_000L))::TIMESTAMP ts
                                FROM long_sequence(10_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute("INSERT INTO rf_c3b_fact VALUES (999_999, 'sym_0', 0, 0, 'tail', '2024-01-02T00:00:00.000000Z')", context);
            engine.execute("ALTER TABLE rf_c3b_fact CONVERT PARTITION TO PARQUET LIST '2024-01-01'", context);
            engine.execute("CREATE TABLE rf_c3b_d1 AS (SELECT 'sym_3'::SYMBOL sym, 10::INT w1 FROM long_sequence(1))", context);
            engine.execute("CREATE TABLE rf_c3b_d2 AS (SELECT (x * 3 % 60)::INT k1, (x * 3 % 15)::INT k2, x w2 FROM long_sequence(6))", context);

            // Single-key RLE-dict RF on sym PLUS composite-key RF on (k1, k2), with k1/k2/sym NOT in SELECT output.
            final String sql = "SELECT /*+ leading(f d1 d2) runtime_filter */ f.id, f.pad, d1.w1, d2.w2"
                    + " FROM rf_c3b_fact f"
                    + " JOIN rf_c3b_d1 d1 ON f.sym = d1.sym"
                    + " JOIN rf_c3b_d2 d2 ON f.k1 = d2.k1 AND f.k2 = d2.k2";
            assertRowsBothParallelism(sql, stripRfHint(sql), compiler, context);
            final String analyze = explain("EXPLAIN ANALYZE " + sql, QueryEngine.BATCH, compiler, context);
            TestUtils.assertContains(analyze, "rf#1");
            TestUtils.assertContains(analyze, "rf#2+rf#3");
        });
    }

    @Test
    public void testParquetStaticWhereOnUnprojectedColumnWithRuntimeFilter() throws Exception {
        assertOnWorkers((engine, compiler, context, runtime) -> {
            engine.execute(
                    """
                            CREATE TABLE rf_c3a_fact AS (
                                SELECT
                                    x id,
                                    ('sym_' || (x % 6))::SYMBOL sym,
                                    (x % 17)::INT filt,
                                    (x % 500)::INT k,
                                    rpad('val_' || x, 64, '.') pad,
                                    ('2024-01-01'::TIMESTAMP + (x * 1_000_000L))::TIMESTAMP ts
                                FROM long_sequence(12_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute("INSERT INTO rf_c3a_fact VALUES (999_999, 'sym_0', 0, 0, 'tail', '2024-01-02T00:00:00.000000Z')", context);
            engine.execute("ALTER TABLE rf_c3a_fact CONVERT PARTITION TO PARQUET LIST '2024-01-01'", context);
            engine.execute("CREATE TABLE rf_c3a_dim AS (SELECT 'sym_2'::SYMBOL sym, 42::INT w FROM long_sequence(1))", context);

            // Both sym (RF key, RLE-dict decided) AND filt (static WHERE) are unprojected in SELECT!
            final String sql = "SELECT /*+ leading(f d) runtime_filter */ f.id, f.pad, d.w"
                    + " FROM rf_c3a_fact f"
                    + " JOIN rf_c3a_dim d ON f.sym = d.sym"
                    + " WHERE f.filt = 5";
            assertRowsBothParallelism(sql, stripRfHint(sql), compiler, context);

            // Export multi-RG Parquet file for read_parquet() with static WHERE + dynamic RF RG pruning (C3a + M3).
            engine.execute(
                    """
                            CREATE TABLE rf_c3a_src AS (
                                SELECT
                                    x id,
                                    ('sym_' || (x % 6))::SYMBOL sym,
                                    (x % 17)::INT filt,
                                    x::INT k,
                                    rpad('rp_' || x, 64, '.') pad
                                FROM long_sequence(12_000)
                            )""",
                    context
            );
            engine.execute("CREATE TABLE rf_c3a_kdim AS (SELECT (10_000 + x)::INT k, x w FROM long_sequence(20))", context);
            final String pqName = "rf_c3a_export_" + readMode + "_" + isDirect + ".parquet";
            final String root = engine.getConfiguration().getSqlCopyInputRoot().toString();
            Assert.assertTrue(new java.io.File(root).isDirectory() || new java.io.File(root).mkdirs());
            try (
                    Path outPath = new Path().of(root).concat(pqName);
                    TableReader reader = engine.getReader("rf_c3a_src");
                    PartitionDescriptor desc = new PartitionDescriptor()
            ) {
                PartitionEncoder.populateFromTableReader(reader, desc, 0);
                PartitionEncoder.encodeWithOptions(
                        desc,
                        outPath,
                        0,
                        true,
                        false,
                        2_000,
                        4_096,
                        1,
                        0.0
                );
                Assert.assertTrue(Files.exists(outPath.$()));
            }
            // read_parquet() with unprojected static WHERE + RLE-dict RF.
            final String rpWhereSql = "SELECT /*+ leading(p d) runtime_filter */ p.id, p.pad, d.w"
                    + " FROM read_parquet('" + pqName + "') p"
                    + " JOIN rf_c3a_dim d ON p.sym = d.sym"
                    + " WHERE p.filt = 5";
            assertRowsBothParallelism(rpWhereSql, stripRfHint(rpWhereSql), compiler, context);

            // read_parquet() with selective monotonic k -> verifies real Level 2A dynamic RG pruning (M3)!
            final String rpPruneSql = "SELECT /*+ leading(p d) runtime_filter */ p.id, d.w"
                    + " FROM read_parquet('" + pqName + "') p"
                    + " JOIN rf_c3a_kdim d ON p.k = d.k";
            assertRowsBothParallelism(rpPruneSql, stripRfHint(rpPruneSql), compiler, context);
            final String rpAnalyze = explain("EXPLAIN ANALYZE " + rpPruneSql, QueryEngine.BATCH, compiler, context);
            assertPrunedRatioPositive(PRUNED_ROW_GROUPS_PATTERN, rpAnalyze, "read_parquet dynamic row-group pruning");
        });
    }

    @Test
    public void testParquetWithoutAndMixedPageIndexAnalyzeStats() throws Exception {
        assertOnWorkers((engine, compiler, context, runtime) -> {
            // 1. Table with ONLY a no-Page-Index Parquet partition (statistics disabled -> no ColumnIndex).
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_STATISTICS_ENABLED, "false");
            try {
                engine.execute(
                        """
                                CREATE TABLE rf_c4_nopi AS (
                                    SELECT
                                        x id,
                                        x::LONG k,
                                        rpad('nopi_' || x, 120, '.') pad,
                                        ('2024-01-01'::TIMESTAMP + (x * 1_000_000L))::TIMESTAMP ts
                                    FROM long_sequence(8_000)
                                ) TIMESTAMP(ts) PARTITION BY DAY""",
                        context
                );
                engine.execute("INSERT INTO rf_c4_nopi VALUES (99_999, 99_999, 'tail', '2024-01-02T00:00:00.000000Z')", context);
                engine.execute("ALTER TABLE rf_c4_nopi CONVERT PARTITION TO PARQUET LIST '2024-01-01'", context);
            } finally {
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_STATISTICS_ENABLED, "true");
            }

            // 2. Mixed table: partition 1 HAS Page Index (stats=true), partition 2 has NO Page Index (stats=false).
            engine.execute(
                    """
                            CREATE TABLE rf_c4_mixed (
                                id LONG,
                                k LONG,
                                pad VARCHAR,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute(
                    """
                            INSERT INTO rf_c4_mixed
                            SELECT x, x, rpad('p1_' || x, 120, '.'), ('2024-01-01'::TIMESTAMP + (x * 1_000_000L))::TIMESTAMP
                            FROM long_sequence(6_000)""",
                    context
            );
            engine.execute(
                    """
                            INSERT INTO rf_c4_mixed
                            SELECT 10_000 + x, 10_000 + x, rpad('p2_' || x, 120, '.'), ('2024-01-02'::TIMESTAMP + (x * 1_000_000L))::TIMESTAMP
                            FROM long_sequence(6_000)""",
                    context
            );
            engine.execute("INSERT INTO rf_c4_mixed VALUES (99_999, 99_999, 'tail', '2024-01-03T00:00:00.000000Z')", context);
            engine.execute("ALTER TABLE rf_c4_mixed CONVERT PARTITION TO PARQUET LIST '2024-01-01'", context);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_STATISTICS_ENABLED, "false");
            try {
                engine.execute("ALTER TABLE rf_c4_mixed CONVERT PARTITION TO PARQUET LIST '2024-01-02'", context);
            } finally {
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_STATISTICS_ENABLED, "true");
            }
            engine.execute(
                    """
                            CREATE TABLE rf_c4_dim AS (
                                SELECT
                                    x did,
                                    CASE WHEN x <= 5 THEN 2_500L + x ELSE 12_500L + x END k
                                FROM long_sequence(10)
                            )""",
                    context
            );

            // Pure no-Page-Index Parquet partition: exact results, zero bogus/stale pruned page numbers.
            final String nopiSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did"
                    + " FROM rf_c4_nopi f JOIN rf_c4_dim d ON f.k = d.k";
            assertRowsBothParallelism(nopiSql, stripRfHint(nopiSql), compiler, context);
            final String nopiAnalyze = explain("EXPLAIN ANALYZE " + nopiSql, QueryEngine.BATCH, compiler, context);
            Assert.assertFalse("no-Page-Index Parquet partition must report zero page pruning:\n" + nopiAnalyze,
                    nopiAnalyze.contains("pruned pages "));

            // Mixed partitions (forward & backward): exact results, sane bounded pruned pages P/T (no stale memory!).
            for (String order : new String[]{"", " ORDER BY ts DESC"}) {
                final String mixedSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did"
                        + " FROM (SELECT id, k, pad, ts FROM rf_c4_mixed" + order + ") f"
                        + " JOIN rf_c4_dim d ON f.k = d.k";
                assertRowsBothParallelism(mixedSql, stripRfHint(mixedSql), compiler, context);
                final String mixedAnalyze = explain("EXPLAIN ANALYZE " + mixedSql, QueryEngine.BATCH, compiler, context);
                final Matcher m = PRUNED_PAGES_PATTERN.matcher(mixedAnalyze);
                if (m.find()) {
                    final long pruned = Long.parseLong(m.group(1));
                    final long total = Long.parseLong(m.group(2));
                    Assert.assertTrue("sane page stats required, got " + pruned + "/" + total + "\n" + mixedAnalyze,
                            pruned >= 0 && pruned <= total && total <= 500);
                }
            }
        });
    }

    @Test
    public void testSmallerSideDynamicFlipCompositeAndParquetDropPartition() throws Exception {
        assertOnWorkers((engine, compiler, context, runtime) -> {
            // Part A (M4): BuildSide.SMALLER dynamic direction flip on SAME compiled factory with differing key-1 types (SYMBOL vs VARCHAR).
            engine.execute(
                    """
                            CREATE TABLE rf_m4_a AS (
                                SELECT
                                    x::INT id,
                                    (x % 400)::INT k1,
                                    ('tag_' || (x % 25))::SYMBOL k2,
                                    x v
                                FROM long_sequence(4_000)
                            )""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE rf_m4_b AS (
                                SELECT
                                    x::INT id,
                                    (x % 400)::INT k1,
                                    ('tag_' || (x % 25))::VARCHAR k2,
                                    x v
                                FROM long_sequence(500)
                            )""",
                    context
            );
            final String flipSql = "SELECT /*+ runtime_filter */ a.id, b.id bid"
                    + " FROM (SELECT id, k1, k2 FROM rf_m4_a WHERE id <= $1) a"
                    + " JOIN rf_m4_b b ON a.k1 = b.k1 AND a.k2 = b.k2";
            context.getBindVariableService().clear();
            context.getBindVariableService().setInt(0, 10);
            final String expectedSmall = batchRows(stripRfHint(flipSql), compiler, context);
            Assert.assertEquals(21L, expectedSmall.lines().count());
            context.getBindVariableService().setInt(0, 4_000);
            final String expectedLarge = batchRows(stripRfHint(flipSql), compiler, context);
            Assert.assertEquals(5_001L, expectedLarge.lines().count());

            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(flipSql, context).getRecordCursorFactory()) {
                // Run 1: a is smaller (10 vs 500) -> master built (key1 = SYMBOL).
                context.getBindVariableService().setInt(0, 10);
                try (RecordCursor cursor = factory.getCursor(context)) {
                    TestUtils.assertEquals("flip pass 1 (master built)", expectedSmall, sortedRows(cursor, factory));
                    cursor.toTop();
                    TestUtils.assertEquals("flip pass 1 toTop", expectedSmall, sortedRows(cursor, factory));
                }
                // Run 2: b is smaller (500 vs 4_000) -> slave built (key1 = VARCHAR) on SAME compiled factory!
                context.getBindVariableService().setInt(0, 4_000);
                try (RecordCursor cursor = factory.getCursor(context)) {
                    TestUtils.assertEquals("flip pass 2 (slave built)", expectedLarge, sortedRows(cursor, factory));
                    cursor.toTop();
                    TestUtils.assertEquals("flip pass 2 toTop", expectedLarge, sortedRows(cursor, factory));
                }
                // Run 3: flip BACK to master built (key1 = SYMBOL again!).
                context.getBindVariableService().setInt(0, 10);
                try (RecordCursor cursor = factory.getCursor(context)) {
                    TestUtils.assertEquals("flip pass 3 (master built again)", expectedSmall, sortedRows(cursor, factory));
                }
            } finally {
                context.setQueryEngine(previousEngine);
                context.getBindVariableService().clear();
            }

            // Part B (H5): Level 1 dynamic DynamicIntervalCursor on Parquet must detach cleanly so DROP PARTITION & TRUNCATE succeed!
            engine.execute(
                    """
                            CREATE TABLE rf_h5_pq AS (
                                SELECT
                                    x id,
                                    rpad('d_' || x, 48, '.') pad,
                                    ('2024-01-01'::TIMESTAMP + (x * 600_000_000L))::TIMESTAMP ts
                                FROM long_sequence(720)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute("ALTER TABLE rf_h5_pq CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02', '2024-01-03'", context);
            engine.execute(
                    """
                            CREATE TABLE rf_h5_dim AS (
                                SELECT x did, ('2024-01-03'::TIMESTAMP + (x * 600_000_000L))::TIMESTAMP ts
                                FROM long_sequence(5)
                            )""",
                    context
            );
            final String h5Sql = "SELECT /*+ leading(f d) runtime_filter */ f.id, f.pad, d.did"
                    + " FROM rf_h5_pq f JOIN rf_h5_dim d ON f.ts = d.ts";
            final StringBuilder h5ExpBuilder = new StringBuilder("id\tpad\tdid");
            for (int d = 1; d <= 5; d++) {
                final int id = 288 + d;
                final String prefix = "d_" + id;
                h5ExpBuilder.append('\n').append(id).append('\t')
                        .append(prefix).append(".".repeat(48 - prefix.length()))
                        .append('\t').append(d);
            }
            final String h5ExpectedBefore = h5ExpBuilder.toString();
            TestUtils.assertEquals("h5 baseline", h5ExpectedBefore, batchRows(stripRfHint(h5Sql), compiler, context));
            final QueryEngine previousEngine2 = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(h5Sql, context).getRecordCursorFactory()) {
                try (RecordCursor cursor = factory.getCursor(context)) {
                    TestUtils.assertEquals("before DROP PARTITION", h5ExpectedBefore, sortedRows(cursor, factory));
                }
                // Factory is STILL alive (pooled) after cursor.close() -> DynamicIntervalCursor.detach() must have released Parquet decoder!
                context.setQueryEngine(previousEngine2);
                engine.releaseInactive();
                engine.execute("ALTER TABLE rf_h5_pq DROP PARTITION LIST '2024-01-03'", context);

                // Re-execute SAME compiled factory after DROP PARTITION -> 0 rows and zero crash/leak!
                final String h5ExpectedAfterDrop = "id\tpad\tdid\n";
                TestUtils.assertEquals("after DROP PARTITION baseline", h5ExpectedAfterDrop, batchRows(stripRfHint(h5Sql), compiler, context));
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursor cursor = factory.getCursor(context)) {
                    TestUtils.assertEquals("after DROP PARTITION", h5ExpectedAfterDrop, sortedRows(cursor, factory));
                }
                context.setQueryEngine(previousEngine2);
                engine.releaseInactive();
                engine.execute("TRUNCATE TABLE rf_h5_pq", context);
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursor cursor = factory.getCursor(context)) {
                    TestUtils.assertEquals("after TRUNCATE", "id\tpad\tdid\n", sortedRows(cursor, factory));
                }
            } finally {
                context.setQueryEngine(previousEngine2);
            }
        });
    }

    @Test
    public void testStrictOomDegradationAcrossRfPaths() throws Exception {
        assertOnWorkers((engine, compiler, context, runtime) -> {
            engine.execute(
                    """
                            CREATE TABLE rf_oom_fact AS (
                                SELECT
                                    x id,
                                    (x % 4_000)::INT k,
                                    ('sym_' || (x % 8))::SYMBOL sym,
                                    rpad('p_' || x, 96, '.') pad,
                                    ('2024-01-01'::TIMESTAMP + (x * 1_000_000L))::TIMESTAMP ts
                                FROM long_sequence(6_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute("INSERT INTO rf_oom_fact VALUES (99_999, 99_999, 'sym_0', 'tail', '2024-01-02T00:00:00.000000Z')", context);
            engine.execute("ALTER TABLE rf_oom_fact CONVERT PARTITION TO PARQUET LIST '2024-01-01'", context);
            engine.execute(
                    """
                            CREATE TABLE rf_oom_dim AS (
                                SELECT x::INT k, ('sym_' || (x % 8))::SYMBOL sym, x did
                                FROM long_sequence(2_500)
                            )""",
                    context
            );

            final String nativeSql = "SELECT /*+ leading(f d) runtime_filter */ count()"
                    + " FROM (SELECT id, k FROM rf_oom_fact WHERE ts >= '2024-01-02') f"
                    + " JOIN rf_oom_dim d ON f.k = d.k";
            final String parquetSql = "SELECT /*+ leading(f d) runtime_filter */ count()"
                    + " FROM rf_oom_fact f"
                    + " JOIN rf_oom_dim d ON f.k = d.k";
            final String nativeExpected = "count\n0";
            final String parquetExpected = "count\n4500";
            TestUtils.assertEquals("native baseline", nativeExpected, batchRows(stripRfHint(nativeSql), compiler, context));
            TestUtils.assertEquals("parquet baseline", parquetExpected, batchRows(stripRfHint(parquetSql), compiler, context));

            // Sweep tight per-query MemoryTracker limits to hit OOM during RF open/attach/Bloom/Dict/PageIndex.
            // Every query must either succeed with exact baseline results (degrading RF to bypassed: oom)
            // or throw CairoException.isOutOfMemory(), with 0 leaked native bytes.
            boolean sawBypassedOomSuccess = false;
            final long[] budgets = {8_192L, 32_768L, 131_072L, 262_144L, 524_288L, 1_048_576L, 2_097_152L};
            for (long limit : budgets) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                for (int q = 0; q < 2; q++) {
                    final String sql = q == 0 ? nativeSql : parquetSql;
                    final String expected = q == 0 ? nativeExpected : parquetExpected;
                    final MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(
                            context.getSecurityContext(),
                            1L,
                            MemoryTrackerWorkload.QUERY
                    );
                    Assert.assertEquals(limit, tracker.getLimit());
                    try {
                        final SqlExecutionContextImpl limitedCtx = new SqlExecutionContextImpl(engine, 4);
                        limitedCtx.with(context.getSecurityContext(), context.getBindVariableService(), null);
                        limitedCtx.setMemoryTracker(tracker);
                        limitedCtx.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = compiler.compile(sql, limitedCtx).getRecordCursorFactory()) {
                            try (RecordCursor cursor = factory.getCursor(limitedCtx)) {
                                TestUtils.assertEquals("limit=" + limit + " q=" + q, expected, sortedRows(cursor, factory));
                            }
                        } catch (CairoException e) {
                            Assert.assertTrue("unexpected non-OOM error at limit=" + limit + ": " + e.getMessage(), e.isOutOfMemory());
                        }
                    } finally {
                        Assert.assertEquals("native memory leak at limit=" + limit, 0L, tracker.getUsed());
                        tracker.close();
                    }

                    // Check EXPLAIN ANALYZE on the same budget to observe graceful bypassed: oom success!
                    final MemoryTracker analyzeTracker = engine.getMemoryTrackerProvider().acquire(
                            context.getSecurityContext(),
                            2L,
                            MemoryTrackerWorkload.QUERY
                    );
                    Assert.assertEquals(limit, analyzeTracker.getLimit());
                    try {
                        final SqlExecutionContextImpl analyzeCtx = new SqlExecutionContextImpl(engine, 4);
                        analyzeCtx.with(context.getSecurityContext(), context.getBindVariableService(), null);
                        analyzeCtx.setMemoryTracker(analyzeTracker);
                        analyzeCtx.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = compiler.compile("EXPLAIN ANALYZE " + sql, analyzeCtx).getRecordCursorFactory()) {
                            final StringSink sink = new StringSink();
                            try (RecordCursor cursor = factory.getCursor(analyzeCtx)) {
                                CursorPrinter.println(cursor, factory.getMetadata(), sink);
                            }
                            if (sink.toString().contains("bypassed: oom")) {
                                sawBypassedOomSuccess = true;
                            }
                        } catch (CairoException e) {
                            Assert.assertTrue("unexpected non-OOM error in analyze at limit=" + limit + ": " + e.getMessage(), e.isOutOfMemory());
                        }
                    } finally {
                        Assert.assertEquals("native memory leak in analyze at limit=" + limit, 0L, analyzeTracker.getUsed());
                        analyzeTracker.close();
                    }
                }
            }
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            // Verify healthy follow-up queries run cleanly after OOM faults.
            assertRowsBothParallelism(parquetSql, stripRfHint(parquetSql), compiler, context);
            // Also verify direct OOM bypass on a 4-key sparse composite join where JoinBuild fits under a tight budget
            // that starves the 5 Bloom allocations (4 single + 1 composite = 5 x 512 KiB = 2.5 MiB).
            // Repeated sparse keys keep the hash table tiny while Bloom sizing uses build_rows (180_000), creating a
            // wide deterministic budget window where JoinBuild succeeds and composite RF Bloom OOMs to "bypassed: oom"!
            // One Bloom takes several times what the join does beside its rows.
            // Keep probe larger than build and filter build so the post-build cost check lets the Bloom attempt allocation.
            engine.execute(
                    """
                            CREATE TABLE rf_oom_bigprobe AS (
                                SELECT
                                    ((x % 200) * 1_000_003)::INT k1,
                                    ((x % 200) * 1_000_033)::INT k2,
                                    ((x % 200) * 1_000_037)::INT k3,
                                    ((x % 200) * 1_000_039)::INT k4
                                FROM long_sequence(220_000)
                            )""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE rf_oom_bigdim AS (
                                SELECT
                                    ((x % 200) * 1_000_003)::INT k1,
                                    ((x % 200) * 1_000_033)::INT k2,
                                    ((x % 200) * 1_000_037)::INT k3,
                                    ((x % 200) * 1_000_039)::INT k4
                                FROM long_sequence(180_000)
                            )""",
                    context
            );
            final String bigBloomSql = "SELECT /*+ leading(f d) runtime_filter */ count()"
                    + " FROM rf_oom_bigprobe f"
                    + " JOIN (SELECT k1, k2, k3, k4 FROM rf_oom_bigdim WHERE k1 >= 0) d"
                    + " ON f.k1 = d.k1 AND f.k2 = d.k2 AND f.k3 = d.k3 AND f.k4 = d.k4";
            final String bigNoRfSql = stripRfHint(bigBloomSql);
            // 200 distinct keys; probe has 1_100 rows/key, dim has 900 rows/key -> 200 * 1_100 * 900 = 198_000_000.
            final String bigExpected = "count\n198000000";
            TestUtils.assertEquals("big bloom baseline", bigExpected, batchRows(bigNoRfSql, compiler, context));

            // Binary search the tightest memory limit where EXPLAIN ANALYZE of the plain join succeeds.
            long hi = findPlainJoinMinLimit(bigNoRfSql, engine, compiler, context);
            sawBypassedOomSuccess |= sweepBigBloomBypassedOom(bigBloomSql, bigExpected, hi, engine, compiler, context);
            if (!sawBypassedOomSuccess && !"mmap".equals(readMode)) {
                // Explicit I/O read buffers on rf_oom_bigprobe inflate plain min above JoinBuild + 5 Blooms,
                // closing the [JoinBuild, JoinBuild + Blooms) OOM window under io/direct_io. Pin mmap to
                // bracket the exact Bloom OOM degradation window (while keeping the io/direct_io sweeps above).
                final String previousReadMode = configuration.getBatchReadMode().getName();
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                try {
                    hi = findPlainJoinMinLimit(bigNoRfSql, engine, compiler, context);
                    sawBypassedOomSuccess |= sweepBigBloomBypassedOom(bigBloomSql, bigExpected, hi, engine, compiler, context);
                } finally {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, previousReadMode);
                }
            }
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            Assert.assertTrue("expected at least one OOM budget to gracefully degrade RF to bypassed: oom and succeed (plain min=" + hi + ")",
                    sawBypassedOomSuccess);
        });
    }

    private long findPlainJoinMinLimit(
            String plainSql,
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext context
    ) throws Exception {
        long lo = 65_536L;
        long hi = 32_000_000L;
        while (hi - lo > 4_096L) {
            final long mid = (lo + hi) >>> 1;
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, mid);
            final MemoryTracker probeTracker = engine.getMemoryTrackerProvider().acquire(
                    context.getSecurityContext(),
                    3L,
                    MemoryTrackerWorkload.QUERY
            );
            Assert.assertEquals(mid, probeTracker.getLimit());
            boolean ok = false;
            try {
                final SqlExecutionContextImpl probeCtx = new SqlExecutionContextImpl(engine, 1);
                probeCtx.with(context.getSecurityContext(), context.getBindVariableService(), null);
                probeCtx.setMemoryTracker(probeTracker);
                probeCtx.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile("EXPLAIN ANALYZE " + plainSql, probeCtx).getRecordCursorFactory()) {
                    try (RecordCursor cursor = factory.getCursor(probeCtx)) {
                        while (cursor.hasNext()) {
                            // consume
                        }
                    }
                    ok = true;
                } catch (CairoException e) {
                    Assert.assertTrue(e.isOutOfMemory());
                }
            } finally {
                Assert.assertEquals(0L, probeTracker.getUsed());
                probeTracker.close();
            }
            if (ok) {
                hi = mid;
            } else {
                lo = mid;
            }
        }
        return hi;
    }

    private boolean sweepBigBloomBypassedOom(
            String bigBloomSql,
            String bigExpected,
            long plainMin,
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext context
    ) throws Exception {
        for (long offset = 0L; offset <= 1_572_864L; offset += 65_536L) {
            final long limit = plainMin + offset;
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
            final MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(
                    context.getSecurityContext(),
                    4L,
                    MemoryTrackerWorkload.QUERY
            );
            Assert.assertEquals(limit, tracker.getLimit());
            try {
                final SqlExecutionContextImpl limitedCtx = new SqlExecutionContextImpl(engine, 1);
                limitedCtx.with(context.getSecurityContext(), context.getBindVariableService(), null);
                limitedCtx.setMemoryTracker(tracker);
                limitedCtx.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile("EXPLAIN ANALYZE " + bigBloomSql, limitedCtx).getRecordCursorFactory()) {
                    final StringSink sink = new StringSink();
                    try (RecordCursor cursor = factory.getCursor(limitedCtx)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), sink);
                    }
                    if (sink.toString().contains("bypassed: oom")) {
                        // Re-run data query at the exact same limit to verify exact result match!
                        try (RecordCursorFactory df = compiler.compile(bigBloomSql, limitedCtx).getRecordCursorFactory()) {
                            try (RecordCursor dc = df.getCursor(limitedCtx)) {
                                TestUtils.assertEquals("exact result on bypassed: oom", bigExpected, sortedRows(dc, df));
                            }
                        }
                        return true;
                    }
                } catch (CairoException e) {
                    Assert.assertTrue(e.isOutOfMemory());
                }
            } finally {
                Assert.assertEquals(0L, tracker.getUsed());
                tracker.close();
            }
        }
        return false;
    }

    @Test
    public void testCrossBranchDictDirectExecWithRuntimeFilter() throws Exception {
        assertOnWorkers((engine, compiler, context, runtime) -> {
            engine.execute(
                    """
                            CREATE TABLE rf_dict_fact (
                                id INT,
                                k INT,
                                v VARCHAR PARQUET(RLE_DICTIONARY, SNAPPY),
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                            """,
                    context
            );
            engine.execute(
                    """
                            INSERT INTO rf_dict_fact
                            SELECT
                                x::INT id,
                                (x % 200)::INT k,
                                CASE
                                    WHEN x % 31 = 0 THEN NULL
                                    WHEN x % 17 = 0 THEN 'caf\u00e9_' || (x % 4)
                                    ELSE 'dict_bucket_' || (x % 64)
                                END::VARCHAR v,
                                timestamp_sequence('2024-06-01', 10_000_000L) ts
                            FROM long_sequence(12_000)
                            """,
                    context
            );
            engine.execute("ALTER TABLE rf_dict_fact CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            engine.execute(
                    """
                            CREATE TABLE rf_dict_dim AS (
                                SELECT
                                    (x * 13 % 200)::INT k,
                                    CASE WHEN x = 1 THEN 'caf\u00e9_1' ELSE 'dict_bucket_' || (x * 7 % 64) END::VARCHAR v,
                                    ('lbl_' || x)::VARCHAR label
                                FROM long_sequence(5)
                            )
                            """,
                    context
            );
            engine.execute("CREATE TABLE rf_dict_empty (k INT, v VARCHAR, label VARCHAR)", context);
            engine.execute("CREATE TABLE rf_dict_keys AS (SELECT (x * 5 - 1)::INT k FROM long_sequence(40))", context);
            engine.execute(
                    """
                            CREATE TABLE rf_dict_all AS (
                                SELECT
                                    ('dict_bucket_' || (x - 1))::VARCHAR v,
                                    ('all_' || x)::VARCHAR label
                                FROM long_sequence(64)
                            )
                            """,
                    context
            );

            // 1. GROUP BY v: RF pushes down to Parquet scan while v decodes directly as LAYOUT_DICT
            //    and flows through DynamicFilterOperator / Step::DynamicFilter into Partial Group By.
            final String groupSql = """
                    SELECT /*+ leading(g d) runtime_filter */ g.v, g.cnt, d.label
                    FROM (SELECT v, count() cnt FROM rf_dict_fact GROUP BY v) g
                    JOIN rf_dict_dim d ON g.v = d.v
                    """;
            assertRowsBothParallelism(groupSql, stripRfHint(groupSql), compiler, context);
            final PlanAnalysis groupEvidence = runWithEvidence(groupSql, compiler, context);
            Assert.assertTrue("LAYOUT_DICT must activate with runtime_filter on GROUP BY v",
                    groupEvidence.getMetric(PlanAnalysis.Metric.DICT_ENCODED_COLUMNS) > 0);
            final String groupAnalyze = explain("EXPLAIN ANALYZE " + groupSql, QueryEngine.BATCH, compiler, context);
            TestUtils.assertContains(groupAnalyze, "dynamic filter:");
            TestUtils.assertContains(groupAnalyze, "dynamic filter stats:");

            // 2. DISTINCT v: RF pushes down to Parquet scan while v decodes as LAYOUT_DICT.
            final String distinctSql = """
                    SELECT /*+ leading(g d) runtime_filter */ g.v, d.label
                    FROM (SELECT DISTINCT v FROM rf_dict_fact) g
                    JOIN rf_dict_dim d ON g.v = d.v
                    """;
            assertRowsBothParallelism(distinctSql, stripRfHint(distinctSql), compiler, context);
            final PlanAnalysis distinctEvidence = runWithEvidence(distinctSql, compiler, context);
            Assert.assertTrue("LAYOUT_DICT must activate with runtime_filter on DISTINCT v",
                    distinctEvidence.getMetric(PlanAnalysis.Metric.DICT_ENCODED_COLUMNS) > 0);

            // 3. COUNT(DISTINCT v): RF on grouping key k alongside LAYOUT_DICT v (exercising late columns + LAYOUT_DICT).
            //    The filter reads its windows late from the first one on. The 5 keys of rf_dict_dim keep every 40th row: the
            //    windows copy the strings of v out of their pages, unless they keep a row for each entry of its dictionary,
            //    as those of the 40 keys of rf_dict_keys do.
            final String countDistinctSql = """
                    SELECT /*+ leading(g d) runtime_filter */ g.k, g.dc, d.label
                    FROM (SELECT k, count(DISTINCT v) dc FROM rf_dict_fact GROUP BY k) g
                    JOIN rf_dict_dim d ON g.k = d.k
                    """;
            assertRowsBothParallelism(countDistinctSql, stripRfHint(countDistinctSql), compiler, context);
            Assert.assertTrue("late windows on COUNT(DISTINCT v) of few rows",
                    runWithEvidence(countDistinctSql, compiler, context).getMetric(PlanAnalysis.Metric.LATE_WINDOWS) > 0);
            final String countDistinctKeysSql = """
                    SELECT /*+ leading(g d) runtime_filter */ g.k, g.dc
                    FROM (SELECT k, count(DISTINCT v) dc FROM rf_dict_fact GROUP BY k) g
                    JOIN rf_dict_keys d ON g.k = d.k
                    """;
            assertRowsBothParallelism(countDistinctKeysSql, stripRfHint(countDistinctKeysSql), compiler, context);
            final PlanAnalysis cdEvidence = runWithEvidence(countDistinctKeysSql, compiler, context);
            Assert.assertTrue("late windows on COUNT(DISTINCT v)", cdEvidence.getMetric(PlanAnalysis.Metric.LATE_WINDOWS) > 0);
            // 8_640 rows of the Parquet partition in row groups of 2_000: v comes as codes from each of the 5, whether its
            // window is late or not
            Assert.assertEquals("LAYOUT_DICT must activate with runtime_filter on COUNT(DISTINCT v)",
                    5, cdEvidence.getMetric(PlanAnalysis.Metric.DICT_ENCODED_COLUMNS));

            // 4. Early LAYOUT_DICT RF column (v) with late payload column (id) -> exercises LateFilterRows over LAYOUT_DICT.
            final String latePayloadDictSql = """
                    SELECT /*+ leading(g d) runtime_filter */ g.v, g.cnt, g.sum_id, d.label
                    FROM (SELECT v, count() cnt, sum(id) sum_id FROM rf_dict_fact GROUP BY v) g
                    JOIN rf_dict_dim d ON g.v = d.v
                    """;
            engine.getBatchTestHooks().setDictionaryFiltersDeclined(true);
            try {
                assertRowsBothParallelism(latePayloadDictSql, stripRfHint(latePayloadDictSql), compiler, context);
                final PlanAnalysis lateEvidence = runWithEvidence(latePayloadDictSql, compiler, context);
                Assert.assertTrue("LAYOUT_DICT must activate with LateFilterRows + runtime_filter",
                        lateEvidence.getMetric(PlanAnalysis.Metric.DICT_ENCODED_COLUMNS) > 0);
                final String lateAnalyze = explain("EXPLAIN ANALYZE " + latePayloadDictSql, QueryEngine.BATCH, compiler, context);
                TestUtils.assertContains(lateAnalyze, "dynamic filter:");
                TestUtils.assertContains(lateAnalyze, "dynamic filter stats:");

                // 5. Disable adaptive bypass + decline Level 2B dict filter so DynamicFilterOperator.isApart() == false
                //    and Step::DynamicFilter actually fuses into NativeRun over LAYOUT_DICT!
                //    Include a 2nd native stage over v alone (WHERE length(v) > 0) so waitingRun == 2 and
                //    StageChain.beginWaitingRun genuinely builds a fused NativeRun with Step::DynamicFilter + Filter
                //    over LAYOUT_DICT (no late columns, even when RG size 2,000 < BATCH_ROW_COUNT 2,048).
                final String fusedNativeRunDictSql = """
                        SELECT /*+ leading(g d) runtime_filter */ g.v, g.cnt, d.label
                        FROM (SELECT v, count() cnt FROM rf_dict_fact WHERE length(v) > 0 GROUP BY v) g
                        JOIN rf_dict_dim d ON g.v = d.v
                        """;
                engine.getBatchTestHooks().setRuntimeFilterAdaptiveBypass(true, 0, 0, null);
                try {
                    assertRowsBothParallelism(groupSql, stripRfHint(groupSql), compiler, context);
                    assertRowsBothParallelism(distinctSql, stripRfHint(distinctSql), compiler, context);
                    assertRowsBothParallelism(countDistinctSql, stripRfHint(countDistinctSql), compiler, context);
                    assertRowsBothParallelism(fusedNativeRunDictSql, stripRfHint(fusedNativeRunDictSql), compiler, context);
                    Assert.assertTrue("fused NativeRun Step::DynamicFilter must preserve LAYOUT_DICT on GROUP BY v",
                            runWithEvidence(groupSql, compiler, context).getMetric(PlanAnalysis.Metric.DICT_ENCODED_COLUMNS) > 0);
                    Assert.assertTrue("fused NativeRun Step::DynamicFilter must preserve LAYOUT_DICT on DISTINCT v",
                            runWithEvidence(distinctSql, compiler, context).getMetric(PlanAnalysis.Metric.DICT_ENCODED_COLUMNS) > 0);
                    Assert.assertTrue("2-stage fused NativeRun (DynamicFilter + length(v) > 0) must preserve LAYOUT_DICT",
                            runWithEvidence(fusedNativeRunDictSql, compiler, context).getMetric(PlanAnalysis.Metric.DICT_ENCODED_COLUMNS) > 0);
                } finally {
                    engine.getBatchTestHooks().setRuntimeFilterAdaptiveBypass(false, 0, 0, null);
                }

                // 6. Adaptive BYPASSED batches over LAYOUT_DICT (high-selectivity dim matching all 64 dict buckets).
                final String allBucketsSql = """
                        SELECT /*+ leading(g d) runtime_filter */ g.v, g.cnt, d.label
                        FROM (SELECT v, count() cnt FROM rf_dict_fact GROUP BY v) g
                        JOIN rf_dict_all d ON g.v = d.v
                        """;
                final AtomicLong bypassedBatches = new AtomicLong();
                engine.getBatchTestHooks().setRuntimeFilterAdaptiveBypass(false, 1, 512, bypassedBatches::addAndGet);
                try {
                    assertRowsBothParallelism(allBucketsSql, stripRfHint(allBucketsSql), compiler, context);
                    Assert.assertTrue("expected adaptive bypass over LAYOUT_DICT, got " + bypassedBatches.get(),
                            bypassedBatches.get() > 0);
                    Assert.assertTrue("LAYOUT_DICT must stay active under adaptive bypass",
                            runWithEvidence(allBucketsSql, compiler, context).getMetric(PlanAnalysis.Metric.DICT_ENCODED_COLUMNS) > 0);
                    final String bypassAnalyze = explain("EXPLAIN ANALYZE " + allBucketsSql, QueryEngine.BATCH, compiler, context);
                    TestUtils.assertContains(bypassAnalyze, "bypassed ");
                } finally {
                    engine.getBatchTestHooks().setRuntimeFilterAdaptiveBypass(false, 0, 0, null);
                }
            } finally {
                engine.getBatchTestHooks().setDictionaryFiltersDeclined(false);
            }

            // 7. EMPTY RF state with LAYOUT_DICT (empty build side).
            final String emptyDictSql = """
                    SELECT /*+ leading(g d) runtime_filter */ g.v, g.cnt, d.label
                    FROM (SELECT v, count() cnt FROM rf_dict_fact GROUP BY v) g
                    JOIN rf_dict_empty d ON g.v = d.v
                    """;
            assertRowsBothParallelism(emptyDictSql, stripRfHint(emptyDictSql), compiler, context);
            final String emptyAnalyze = explain("EXPLAIN ANALYZE " + emptyDictSql, QueryEngine.BATCH, compiler, context);
            TestUtils.assertContains(emptyAnalyze, "empty");

            // 8. Cached-factory active -> bypassed RF reuse with two distinct MemoryTrackers (IoRowGroups Fix #1):
            //    Use a single large Parquet RG (20,000 rows, 2 KiB pages, > 1 MiB) so Level 2C PageIndex pruning
            //    genuinely activates in mmap, io, and direct_io on Run #1 (allocating rfPageFilters/Stubs/StatsBuf
            //    on tracker1). On Run #2, growing rf_reuse_dim flips build side (BYPASSED: smaller side) on tracker2
            //    while the recycled tracker1 canary has limit=1 byte -- any stale charge immediately OOMs!
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 2_048);
            engine.execute(
                    """
                            CREATE TABLE rf_reuse_fact (
                                id LONG,
                                k_mono LONG,
                                payload VARCHAR,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                            """,
                    context
            );
            engine.execute(
                    """
                            INSERT INTO rf_reuse_fact
                            SELECT
                                x,
                                x,
                                rpad('payload_' || x, 64, '.')::VARCHAR,
                                timestamp_sequence('2024-06-01', 1_000_000L)
                            FROM long_sequence(20_000)
                            """,
                    context
            );
            // Trailing partition so 2024-06-01 is non-last and converts to Parquet!
            engine.execute(
                    "INSERT INTO rf_reuse_fact VALUES (999_999, 999_999, 'tail', '2024-06-02T00:00:00.000000Z')",
                    context
            );
            engine.execute("ALTER TABLE rf_reuse_fact CONVERT PARTITION TO PARQUET LIST '2024-06-01'", context);
            engine.execute(
                    """
                            CREATE TABLE rf_reuse_dim AS (
                                SELECT (10_000L + x) k_mono, ('lbl_' || x)::VARCHAR label
                                FROM long_sequence(5)
                            )
                            """,
                    context
            );
            // Put rf_reuse_dim (5 rows) on master and rf_reuse_fact (20,001 rows + ts interval so isSlaveCounted=false)
            // on slave so BuildSideRule selects dynamic BuildSide.SMALLER ([conditional] rf#1a / rf#1b):
            // Run #1 builds rf_reuse_dim (5 <= FEW_ROWS & < 20,001) -> rf#1b ACTIVE on rf_reuse_fact (PageIndex pruning);
            // Run #2 grows rf_reuse_dim past FEW_ROWS (66,005) -> rf#1b BYPASSED: smaller side on the SAME factory!
            final String reuseSql = """
                    SELECT /*+ runtime_filter */ f.id, f.k_mono, f.payload, d.label
                    FROM rf_reuse_dim d
                    JOIN rf_reuse_fact f ON d.k_mono = f.k_mono
                    WHERE f.ts >= '2024-06-01T00:00:00'
                    ORDER BY f.id
                    """;
            final StringBuilder reuseExpBuilder = new StringBuilder("id\tk_mono\tpayload\tlabel");
            for (int d = 1; d <= 5; d++) {
                final int id = 10_000 + d;
                final String prefix = "payload_" + id;
                reuseExpBuilder.append('\n').append(id).append('\t').append(id).append('\t')
                        .append(prefix).append(".".repeat(64 - prefix.length()))
                        .append('\t').append("lbl_").append(d);
            }
            final String expectedRun1 = reuseExpBuilder.toString();
            TestUtils.assertEquals("reuse baseline run #1", expectedRun1, batchRows(stripRfHint(reuseSql), compiler, context));
            // Compile BOTH the query factory and an EXPLAIN ANALYZE factory BEFORE growing rf_reuse_dim so both
            // keep dynamic BuildSide.SMALLER ([conditional] rf#1a / rf#1b) across Run #1 (ACTIVE) -> Run #2 (BYPASSED)!
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(reuseSql, context).getRecordCursorFactory();
                 RecordCursorFactory explainFactory = compiler.compile("EXPLAIN ANALYZE " + reuseSql, context).getRecordCursorFactory()) {
                final String analyzeRun1 = printCursor(explainFactory, context);
                TestUtils.assertContains(analyzeRun1, "dynamic filter: rf#1b:");
                assertPrunedRatioPositive(PRUNED_PAGES_PATTERN, analyzeRun1, "cached-factory run #1 PageIndex pruning");

                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L << 20);
                final MemoryTracker tracker1 = engine.getMemoryTrackerProvider().acquire(
                        context.getSecurityContext(), 101L, MemoryTrackerWorkload.QUERY
                );
                Assert.assertEquals(64L << 20, tracker1.getLimit());
                final SqlExecutionContextImpl ctx1 = new SqlExecutionContextImpl(engine, 4);
                ctx1.with(context.getSecurityContext(), null, null, -1, null);
                ctx1.setQueryEngine(QueryEngine.BATCH);
                ctx1.setMemoryTracker(tracker1);
                try (RecordCursor c1 = factory.getCursor(ctx1)) {
                    TestUtils.assertEquals("cached factory active RF run #1", expectedRun1, sortedRows(c1, factory));
                } finally {
                    ctx1.setMemoryTracker(null);
                }
                Assert.assertEquals("tracker1 must release all bytes after run #1", 0L, tracker1.getUsed());
                tracker1.close();

                // Re-acquire the exact pooled tracker1 instance with a 1-byte limit as a stale-charge canary.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1L);
                final io.questdb.std.ObjList<MemoryTracker> heldCanaries = new io.questdb.std.ObjList<>();
                MemoryTracker tracker1Canary = null;
                for (int attempt = 0; attempt < 32; attempt++) {
                    final MemoryTracker candidate = engine.getMemoryTrackerProvider().acquire(
                            context.getSecurityContext(), 102L + attempt, MemoryTrackerWorkload.QUERY
                    );
                    if (candidate == tracker1) {
                        tracker1Canary = candidate;
                        break;
                    }
                    heldCanaries.add(candidate);
                }
                for (int i = 0, n = heldCanaries.size(); i < n; i++) {
                    heldCanaries.getQuick(i).close();
                }
                Assert.assertSame("expected pooled tracker1 reuse for stale-charge canary", tracker1, tracker1Canary);
                Assert.assertEquals(1L, tracker1Canary.getLimit());
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L << 20);
                final MemoryTracker tracker2 = engine.getMemoryTrackerProvider().acquire(
                        context.getSecurityContext(), 150L, MemoryTrackerWorkload.QUERY
                );
                Assert.assertNotSame("tracker2 must be distinct from tracker1Canary", tracker1Canary, tracker2);
                Assert.assertEquals(64L << 20, tracker2.getLimit());
                try {
                    // Grow rf_reuse_dim past JoinSides.FEW_ROWS (65,536) so the ALREADY-COMPILED factories flip build
                    // side and transition rf#1b from ACTIVE -> BYPASSED: smaller side across mmap, io, and direct_io!
                    context.setQueryEngine(previousEngine);
                    engine.execute(
                            "INSERT INTO rf_reuse_dim SELECT (100_000L + x) k_mono, ('pad_' || x)::VARCHAR label FROM long_sequence(66_000)",
                            context
                    );
                    final String expectedRun2 = expectedRun1;
                    TestUtils.assertEquals("reuse baseline run #2", expectedRun2, batchRows(stripRfHint(reuseSql), compiler, context));
                    context.setQueryEngine(QueryEngine.BATCH);
                    final String analyzeRun2 = printCursor(explainFactory, context);
                    TestUtils.assertContains(analyzeRun2, "rf#1b: bypassed: smaller side");

                    final SqlExecutionContextImpl ctx2 = new SqlExecutionContextImpl(engine, 4);
                    ctx2.with(context.getSecurityContext(), null, null, -1, null);
                    ctx2.setQueryEngine(QueryEngine.BATCH);
                    ctx2.setMemoryTracker(tracker2);
                    try (RecordCursor c2 = factory.getCursor(ctx2)) {
                        TestUtils.assertEquals("cached factory bypassed RF run #2", expectedRun2, sortedRows(c2, factory));
                        Assert.assertEquals("stale tracker1Canary must have 0 used bytes while run #2 cursor is open",
                                0L, tracker1Canary.getUsed());
                    } finally {
                        ctx2.setMemoryTracker(null);
                    }
                    Assert.assertEquals("stale tracker1Canary must have 0 used bytes after run #2", 0L, tracker1Canary.getUsed());
                    Assert.assertEquals("tracker2 must release all bytes after run #2", 0L, tracker2.getUsed());
                } finally {
                    tracker2.close();
                    tracker1Canary.close();
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testCrossBranchAdaptiveAsofSpliceAndParallelMergeWithRuntimeFilter() throws Exception {
        assertOnWorkers((engine, compiler, context, runtime) -> {
            engine.execute(
                    """
                            CREATE TABLE rf_ts_l AS (
                                SELECT x::INT id, (x % 40)::INT k, (x * 3)::LONG val,
                                       rpad('lpad_' || x, 64, '.')::VARCHAR lpad,
                                       timestamp_sequence('2024-07-01', 1_000_000L) ts
                                FROM long_sequence(4_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """,
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE rf_ts_r AS (
                                SELECT x::INT rid, (x % 40)::INT k, (x * 5)::LONG rval,
                                       rpad('rpad_' || x, 256, '.')::VARCHAR rpad,
                                       timestamp_sequence('2024-07-01', 1_000_000L) ts
                                FROM long_sequence(4_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """,
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE rf_ts_dim AS (
                                SELECT (x * 7 % 40)::INT k, ('d_' || x)::VARCHAR tag
                                FROM long_sequence(4)
                            )
                            """,
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE rf_ts_dim_dbl AS (
                                SELECT (x * 7 % 40)::DOUBLE k, ('dd_' || x)::VARCHAR tag
                                FROM long_sequence(4)
                            )
                            """,
                    context
            );

            // 1. AdaptiveAsofSource (Item 3A) + outer RF:
            //    - Unlimited / generous budget runs primary parallel Ordered Build (no fallback note).
            //    - Tight MemoryTracker limit (768 KiB -> budget = 384 KiB < 4,000 * 172B right build) ACTUALLY enters
            //      AdaptiveAsofSource fallback (BatchAsofSweep) with outer RF attached while leaving headroom for direct_io!
            final String asofOuterRf = """
                    SELECT /*+ leading(a d) runtime_filter */ a.id, a.k, a.rval, length(a.rpad) rlen, d.tag
                    FROM (
                        SELECT l.id, l.k, r.rval, r.rpad, l.ts
                        FROM (SELECT id, k, ts FROM rf_ts_l LIMIT 3_000) l
                        ASOF JOIN (SELECT ts, abs(k) k, rval, rpad FROM rf_ts_r WHERE rid <= 3_500) r ON (k)
                    ) a
                    JOIN rf_ts_dim d ON a.k = d.k
                    """;
            final String expectedAsofOuter = batchRows(stripRfHint(asofOuterRf), compiler, context);
            // 3_000 rows in l, 4 matching keys out of 40 -> 300 rows + header = 301 lines.
            Assert.assertEquals(301L, expectedAsofOuter.lines().count());
            assertRowsBothParallelism(asofOuterRf, stripRfHint(asofOuterRf), compiler, context);
            final String asofPrimaryAnalyze = explain("EXPLAIN ANALYZE " + asofOuterRf, QueryEngine.BATCH, compiler, context);
            TestUtils.assertContains(asofPrimaryAnalyze, "Asof Join");
            TestUtils.assertContains(asofPrimaryAnalyze, "dynamic filter");
            TestUtils.assertNotContains(asofPrimaryAnalyze, "streamed on one driver under memory limit");

            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 768L << 10);
            final MemoryTracker asofTightTracker = engine.getMemoryTrackerProvider().acquire(
                    context.getSecurityContext(), 201L, MemoryTrackerWorkload.QUERY
            );
            Assert.assertEquals(768L << 10, asofTightTracker.getLimit());
            try {
                final SqlExecutionContextImpl limitedCtx = new SqlExecutionContextImpl(engine, 4);
                limitedCtx.with(context.getSecurityContext(), null, null, -1, null);
                limitedCtx.setMemoryTracker(asofTightTracker);
                assertBatchMatchesWithToTop(asofOuterRf, expectedAsofOuter, compiler, limitedCtx);
                final String asofFallbackAnalyze = explain("EXPLAIN ANALYZE " + asofOuterRf, QueryEngine.BATCH, compiler, limitedCtx);
                TestUtils.assertContains(asofFallbackAnalyze, "execution: streamed on one driver under memory limit");
                TestUtils.assertContains(asofFallbackAnalyze, "dynamic filter");
                limitedCtx.setMemoryTracker(null);
            } finally {
                asofTightTracker.close();
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }

            // 2. Subquery ASOF with inner RF producer inside left subquery
            final String asofInnerRf = """
                    SELECT l.id, l.k, r.rval
                    FROM (
                        SELECT /*+ leading(f d) runtime_filter */ f.id, f.k, f.ts
                        FROM rf_ts_l f JOIN rf_ts_dim d ON f.k = d.k
                    ) l
                    ASOF JOIN (SELECT ts, k, rval FROM rf_ts_r LIMIT 3_500) r ON (k)
                    """;
            assertRowsBothParallelism(asofInnerRf, stripRfHint(asofInnerRf), compiler, context);
            final String asofInnerExplain = explain("EXPLAIN " + asofInnerRf, QueryEngine.BATCH, compiler, context);
            TestUtils.assertContains(asofInnerExplain, "Asof Join");
            TestUtils.assertContains(asofInnerExplain, "dynamic filter");

            // 3a. Outer Level-4 RF above SpliceInput with SpliceBuild left side (computed val + 1 forces leftBuild).
            final String spliceLeftBuildOuterRf = """
                    SELECT /*+ leading(s d) runtime_filter */ s.k, s.val, s.rval, d.tag
                    FROM (
                        SELECT l.k, l.val, r.rval
                        FROM (SELECT ts, k, val + 1 AS val, lpad FROM rf_ts_l) l
                        SPLICE JOIN (SELECT ts, k, rval FROM rf_ts_r) r ON (k)
                    ) s
                    JOIN rf_ts_dim d ON s.k = d.k
                    """;
            final String expectedSpliceLeftBuild = batchRows(stripRfHint(spliceLeftBuildOuterRf), compiler, context);
            Assert.assertEquals(401L, expectedSpliceLeftBuild.lines().count());
            assertRowsBothParallelism(spliceLeftBuildOuterRf, stripRfHint(spliceLeftBuildOuterRf), compiler, context);
            final String spliceLeftExplain = explain("EXPLAIN " + spliceLeftBuildOuterRf, QueryEngine.BATCH, compiler, context);
            TestUtils.assertContains(spliceLeftExplain, "Splice Join");
            TestUtils.assertContains(spliceLeftExplain, "Splice Build");
            TestUtils.assertContains(spliceLeftExplain, "Dynamic Filter");

            // 3b. Outer Level-4 RF above SpliceInput with SpliceBuild right side (computed rval + 1 forces rightBuild).
            final String spliceRightBuildOuterRf = """
                    SELECT /*+ leading(s d) runtime_filter */ s.k, s.val, s.rval, d.tag
                    FROM (
                        SELECT r.k, l.val, r.rval
                        FROM (SELECT ts, k, val FROM rf_ts_l) l
                        SPLICE JOIN (SELECT ts, k, rval + 1 AS rval, rpad FROM rf_ts_r) r ON (k)
                    ) s
                    JOIN rf_ts_dim d ON s.k = d.k
                    """;
            final String expectedSpliceRightBuild = batchRows(stripRfHint(spliceRightBuildOuterRf), compiler, context);
            Assert.assertEquals(401L, expectedSpliceRightBuild.lines().count());
            assertRowsBothParallelism(spliceRightBuildOuterRf, stripRfHint(spliceRightBuildOuterRf), compiler, context);
            final String spliceRightBuildExplain = explain("EXPLAIN " + spliceRightBuildOuterRf, QueryEngine.BATCH, compiler, context);
            TestUtils.assertContains(spliceRightBuildExplain, "Splice Join");
            TestUtils.assertContains(spliceRightBuildExplain, "Splice Build");
            TestUtils.assertContains(spliceRightBuildExplain, "Dynamic Filter");

            // 3c. Inner RF producer on BOTH leftBuild and rightBuild sides of SpliceInput.
            final String spliceLeftInnerRf = """
                    SELECT l.k, l.val, r.rval
                    FROM (
                        SELECT /*+ leading(f d) runtime_filter */ f.ts, f.k, f.val, f.lpad
                        FROM rf_ts_l f JOIN rf_ts_dim d ON f.k = d.k
                    ) l
                    SPLICE JOIN (SELECT ts, k, rval + 1 AS rval FROM rf_ts_r) r ON (k)
                    """;
            final String expectedSpliceLeftInner = batchRows(stripRfHint(spliceLeftInnerRf), compiler, context);
            assertRowsBothParallelism(spliceLeftInnerRf, stripRfHint(spliceLeftInnerRf), compiler, context);
            final String spliceLeftInnerExplain = explain("EXPLAIN " + spliceLeftInnerRf, QueryEngine.BATCH, compiler, context);
            TestUtils.assertContains(spliceLeftInnerExplain, "Splice Join");
            TestUtils.assertContains(spliceLeftInnerExplain, "Splice Build");
            TestUtils.assertContains(spliceLeftInnerExplain, "dynamic filter");

            final String spliceRightInnerRf = """
                    SELECT l.k, l.val, r.rval
                    FROM (SELECT ts, k, val + 1 AS val FROM rf_ts_l) l
                    SPLICE JOIN (
                        SELECT /*+ leading(f d) runtime_filter */ f.ts, f.k, f.rval, f.rpad
                        FROM rf_ts_r f JOIN rf_ts_dim d ON f.k = d.k
                    ) r ON (k)
                    """;
            final String expectedSpliceRightInner = batchRows(stripRfHint(spliceRightInnerRf), compiler, context);
            assertRowsBothParallelism(spliceRightInnerRf, stripRfHint(spliceRightInnerRf), compiler, context);
            final String spliceRightInnerExplain = explain("EXPLAIN " + spliceRightInnerRf, QueryEngine.BATCH, compiler, context);
            TestUtils.assertContains(spliceRightInnerExplain, "Splice Join");
            TestUtils.assertContains(spliceRightInnerExplain, "Splice Build");
            TestUtils.assertContains(spliceRightInnerExplain, "dynamic filter");

            // 3d. SpliceInput SingleDriverStream streaming fallback (isStreamingFallback == true) under tight
            //     MemoryTracker limit with BOTH outer RF (leftBuild & rightBuild) and inner RF (leftBuild & rightBuild)!
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 768L << 10);
            final MemoryTracker spliceTightTracker = engine.getMemoryTrackerProvider().acquire(
                    context.getSecurityContext(), 202L, MemoryTrackerWorkload.QUERY
            );
            Assert.assertEquals(768L << 10, spliceTightTracker.getLimit());
            try {
                final SqlExecutionContextImpl limitedCtx = new SqlExecutionContextImpl(engine, 4);
                limitedCtx.with(context.getSecurityContext(), null, null, -1, null);
                limitedCtx.setMemoryTracker(spliceTightTracker);

                assertBatchMatchesWithToTop(spliceLeftBuildOuterRf, expectedSpliceLeftBuild, compiler, limitedCtx);
                final String leftFallbackAnalyze = explain("EXPLAIN ANALYZE " + spliceLeftBuildOuterRf, QueryEngine.BATCH, compiler, limitedCtx);
                TestUtils.assertContains(leftFallbackAnalyze, "streamed on one driver within the memory limit");
                TestUtils.assertContains(leftFallbackAnalyze, "Dynamic Filter");

                assertBatchMatchesWithToTop(spliceRightBuildOuterRf, expectedSpliceRightBuild, compiler, limitedCtx);
                final String rightFallbackAnalyze = explain("EXPLAIN ANALYZE " + spliceRightBuildOuterRf, QueryEngine.BATCH, compiler, limitedCtx);
                TestUtils.assertContains(rightFallbackAnalyze, "streamed on one driver within the memory limit");
                TestUtils.assertContains(rightFallbackAnalyze, "Dynamic Filter");

                assertBatchMatchesWithToTop(spliceLeftInnerRf, expectedSpliceLeftInner, compiler, limitedCtx);
                final String innerLeftFallbackAnalyze = explain("EXPLAIN ANALYZE " + spliceLeftInnerRf, QueryEngine.BATCH, compiler, limitedCtx);
                TestUtils.assertContains(innerLeftFallbackAnalyze, "streamed on one driver within the memory limit");
                TestUtils.assertContains(innerLeftFallbackAnalyze, "dynamic filter");

                assertBatchMatchesWithToTop(spliceRightInnerRf, expectedSpliceRightInner, compiler, limitedCtx);
                final String innerRightFallbackAnalyze = explain("EXPLAIN ANALYZE " + spliceRightInnerRf, QueryEngine.BATCH, compiler, limitedCtx);
                TestUtils.assertContains(innerRightFallbackAnalyze, "streamed on one driver within the memory limit");
                TestUtils.assertContains(innerRightFallbackAnalyze, "dynamic filter");

                limitedCtx.setMemoryTracker(null);
            } finally {
                spliceTightTracker.close();
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }

            // 4a. Ordered UNION ALL where RF pushes down into branches -> resolveBranch declines ParallelMergeInput.
            final String unionPushdownRf = """
                    SELECT /*+ leading(u d) runtime_filter */ u.id, u.k, d.tag
                    FROM (
                        (SELECT id, k, ts FROM rf_ts_l WHERE id > 0
                         UNION ALL
                         SELECT rid AS id, k, ts FROM rf_ts_r WHERE rid > 0)
                        ORDER BY ts
                    ) u
                    JOIN rf_ts_dim d ON u.k = d.k
                    """;
            assertRowsBothParallelism(unionPushdownRf, stripRfHint(unionPushdownRf), compiler, context);
            final String unionPushdownExplain = explain("EXPLAIN " + unionPushdownRf, QueryEngine.BATCH, compiler, context);
            TestUtils.assertContains(unionPushdownExplain, "dynamic filter");
            TestUtils.assertNotContains(unionPushdownExplain, "merges time ranges in parallel");

            // 4b. Ordered UNION ALL where SetOperationPlan itself is the pushdown barrier (k::DOUBLE vs k::INT cast)
            //     -> hits BatchSetPlanner.tryParallelMerge Level-4 attachLevel4RuntimeFilters directly on ParallelMergeInput!
            final String unionBarrierLevel4Rf = """
                    SELECT /*+ leading(u d) runtime_filter */ u.id, u.k, d.tag
                    FROM (
                        (SELECT id, k::DOUBLE AS k, ts FROM rf_ts_l
                         UNION ALL
                         SELECT rid AS id, k, ts FROM rf_ts_r)
                        ORDER BY ts
                    ) u
                    JOIN rf_ts_dim_dbl d ON u.k = d.k
                    """;
            assertRowsBothParallelism(unionBarrierLevel4Rf, stripRfHint(unionBarrierLevel4Rf), compiler, context);
            final String unionBarrierExplain = explain("EXPLAIN " + unionBarrierLevel4Rf, QueryEngine.BATCH, compiler, context);
            TestUtils.assertContains(unionBarrierExplain, "merges time ranges in parallel");
            TestUtils.assertContains(unionBarrierExplain, "dynamic filter");

            // 4c. 3-way nested ordered UNION ALL (outer ORDER BY ts so operation.isMerged() == true) where inner
            //     cast-barrier UNION ALL receives RF target, exercising tryParallelMerge -> collectMergeBranches ->
            //     canFlattenChild's RF guard (!state.runtimeFilters.hasTargets(set))!
            final String union3WayFlattenGuardRf = """
                    SELECT /*+ leading(u d) runtime_filter */ u.id, u.k, d.tag
                    FROM (
                        (
                            (
                                (SELECT id, k::DOUBLE AS k, ts FROM rf_ts_l
                                 UNION ALL
                                 SELECT rid AS id, k, ts FROM rf_ts_r)
                                ORDER BY ts
                            )
                            UNION ALL
                            SELECT id + 10_000 AS id, k::DOUBLE AS k, ts FROM rf_ts_l
                        )
                        ORDER BY ts
                    ) u
                    JOIN rf_ts_dim_dbl d ON u.k = d.k
                    """;
            assertRowsBothParallelism(union3WayFlattenGuardRf, stripRfHint(union3WayFlattenGuardRf), compiler, context);
            final String union3WayExplain = explain("EXPLAIN " + union3WayFlattenGuardRf, QueryEngine.BATCH, compiler, context);
            TestUtils.assertContains(union3WayExplain, "dynamic filter");
            TestUtils.assertContains(union3WayExplain, "Dynamic Filter");
            TestUtils.assertContains(union3WayExplain, "merges time ranges in parallel");
            // Outer Merge Union All (serial, declined flattening via canFlattenChild RF guard) wraps inner parallel Merge Union All.
            final int firstMerge = union3WayExplain.indexOf("Merge Union All");
            final int lastMerge = union3WayExplain.lastIndexOf("Merge Union All");
            Assert.assertTrue("expected two unflattened Merge Union All nodes:\n" + union3WayExplain,
                    firstMerge >= 0 && lastMerge > firstMerge);

            // 5. WindowInput & AdaptiveWindowInput + runtime_filter (Fix #2 preDynamicFilterReportedSize() symmetry):
            //    verify both partitioned WindowInput and unpartitioned AdaptiveWindowInput execute cleanly with
            //    runtime_filter across parallel & parallel(1).
            engine.execute(
                    """
                            CREATE TABLE rf_ts_dim_5k AS (
                                SELECT (x % 40)::INT k, ('d5k_' || x)::VARCHAR tag,
                                       timestamp_sequence('2024-07-01', 1_000_000L) ts
                                FROM long_sequence(5_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """,
                    context
            );
            final String windowPartitionedRf = """
                    SELECT /*+ runtime_filter */ count() cnt, sum(w.rn) sum_rn
                    FROM rf_ts_dim_5k d
                    JOIN (
                        SELECT id, k, row_number() OVER (PARTITION BY k ORDER BY ts) rn
                        FROM rf_ts_l
                    ) w ON d.k = w.k
                    WHERE d.ts >= '2024-07-01T00:00:00'
                    """;
            assertRowsBothParallelism(windowPartitionedRf, stripRfHint(windowPartitionedRf), compiler, context);
            // 40 partitions x 125 dim rows/key x 100 rows/partition = 500_000 rows; sum(rn) = 5_000 * (100*101/2) = 25_250_000.
            TestUtils.assertEquals("cnt\tsum_rn\n500000\t25250000", batchRows(windowPartitionedRf, compiler, context));
            final String windowPartAnalyze = explain("EXPLAIN ANALYZE " + windowPartitionedRf, QueryEngine.BATCH, compiler, context);
            TestUtils.assertContains(windowPartAnalyze, "Window");
            TestUtils.assertContains(windowPartAnalyze, "dynamic filter stats:");

            final String windowAdaptiveRf = """
                    SELECT /*+ runtime_filter */ count() cnt, sum(w.rn) sum_rn
                    FROM rf_ts_dim_5k d
                    JOIN (
                        SELECT id, k, row_number() OVER (ORDER BY ts) rn
                        FROM rf_ts_l
                    ) w ON d.k = w.k
                    WHERE d.ts >= '2024-07-01T00:00:00'
                    """;
            assertRowsBothParallelism(windowAdaptiveRf, stripRfHint(windowAdaptiveRf), compiler, context);
            // 4_000 rows x 125 matching dim rows = 500_000; sum(rn) = 125 * (4_000*4_001/2) = 1_000_250_000.
            TestUtils.assertEquals("cnt\tsum_rn\n500000\t1000250000", batchRows(windowAdaptiveRf, compiler, context));
            final String windowAdaptiveAnalyze = explain("EXPLAIN ANALYZE " + windowAdaptiveRf, QueryEngine.BATCH, compiler, context);
            TestUtils.assertContains(windowAdaptiveAnalyze, "Window");
            TestUtils.assertContains(windowAdaptiveAnalyze, "dynamic filter stats:");
        });
    }

    @Test
    public void testParquetBooleanByteShortColumnTopAndAbsentPartitionRuntimeFilter() throws Exception {
        assertOnWorkers((engine, compiler, context, runtime) -> {
            // Partition 1 ('2024-01-01'): converted to Parquet BEFORE ALTER TABLE ADD COLUMN ->
            // b, by, sh are completely ABSENT from the Parquet file (`FilterChunk::Null`)!
            // Partition 2 ('2024-01-02'): rows inserted BEFORE ALTER TABLE ADD COLUMN, then more rows
            // inserted AFTER, then converted to Parquet with RLE_DICTIONARY -> def-level-0 column top!
            // Partition 3 ('2024-01-03'): native partition.
            engine.execute(
                    """
                            CREATE TABLE rf_m9c1_fact AS (
                                SELECT x id, ('2024-01-01'::TIMESTAMP + (x * 1_000_000L))::TIMESTAMP ts
                                FROM long_sequence(1_500)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute(
                    """
                            INSERT INTO rf_m9c1_fact
                            SELECT 1_500 + x, ('2024-01-02'::TIMESTAMP + (x * 1_000_000L))::TIMESTAMP
                            FROM long_sequence(1_500)""",
                    context
            );
            engine.execute("ALTER TABLE rf_m9c1_fact CONVERT PARTITION TO PARQUET LIST '2024-01-01'", context);

            engine.execute("ALTER TABLE rf_m9c1_fact ADD COLUMN b BOOLEAN", context);
            engine.execute("ALTER TABLE rf_m9c1_fact ADD COLUMN by BYTE", context);
            engine.execute("ALTER TABLE rf_m9c1_fact ADD COLUMN sh SHORT", context);
            engine.execute("ALTER TABLE rf_m9c1_fact ALTER COLUMN by SET PARQUET(RLE_DICTIONARY)", context);
            engine.execute("ALTER TABLE rf_m9c1_fact ALTER COLUMN sh SET PARQUET(RLE_DICTIONARY)", context);

            engine.execute(
                    """
                            INSERT INTO rf_m9c1_fact
                            SELECT
                                3_000 + x,
                                ('2024-01-02T01:00:00.000000Z'::TIMESTAMP + (x * 1_000_000L))::TIMESTAMP,
                                (x % 2 = 0),
                                ((x % 10) + 1)::BYTE,
                                ((x % 20) + 1)::SHORT
                            FROM long_sequence(1_500)""",
                    context
            );
            engine.execute("INSERT INTO rf_m9c1_fact VALUES (9_999, '2024-01-03T00:00:00.000000Z', true, 5::BYTE, 7::SHORT)", context);
            engine.execute("ALTER TABLE rf_m9c1_fact CONVERT PARTITION TO PARQUET LIST '2024-01-02'", context);

            // Dimension WITH 0/false: MUST keep absent-partition (2024-01-01) and column-top (2024-01-02) rows!
            engine.execute(
                    "CREATE TABLE rf_m9c1_dim_with0 AS (SELECT 1::INT did, false b, 0::BYTE by, 0::SHORT sh FROM long_sequence(1))",
                    context
            );
            for (String col : new String[]{"b", "by", "sh"}) {
                final String sql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did"
                        + " FROM rf_m9c1_fact f JOIN rf_m9c1_dim_with0 d ON f." + col + " = d." + col;
                final String baseline = batchRows(stripRfHint(sql), compiler, context);
                // Absent partition (1_500) + column top (1_500) + (for b: 750 false rows) + header.
                final long expectedLines = "b".equals(col) ? 3_751L : 3_001L;
                Assert.assertEquals(col + " with0 exact row count", expectedLines, baseline.lines().count());
                assertRowsBothParallelism(sql, stripRfHint(sql), compiler, context);
            }

            // Dimension WITHOUT 0/false (including >64-key SHORT ExactBitset with a hole at 0!):
            // MUST drop absent-partition and column-top rows cleanly and match baseline!
            engine.execute(
                    """
                            CREATE TABLE rf_m9c1_dim_no0 AS (
                                SELECT
                                    x::INT did,
                                    true b,
                                    ((x % 5) + 1)::BYTE by,
                                    (CASE WHEN x <= 50 THEN -x ELSE x - 50 END)::SHORT sh
                                FROM long_sequence(100)
                            )""",
                    context
            );
            for (String col : new String[]{"b", "by", "sh"}) {
                final String sql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did"
                        + " FROM rf_m9c1_fact f JOIN rf_m9c1_dim_no0 d ON f." + col + " = d." + col;
                assertRowsBothParallelism(sql, stripRfHint(sql), compiler, context);
                final long expectedLines = switch (col) {
                    case "b" -> 75_101L;
                    case "by" -> 15_021L;
                    default -> 1_502L;
                };
                Assert.assertEquals(col + " no0 exact row count", expectedLines, batchRows(sql, compiler, context).lines().count());
            }
        });
    }

    @Test
    public void testSubMicrosecondTimestampNanoJoinRuntimeFilter() throws Exception {
        assertOnWorkers((engine, compiler, context, runtime) -> {
            engine.execute(
                    """
                            CREATE TABLE rf_m9h2_fact AS (
                                SELECT
                                    x id,
                                    CASE
                                        WHEN x % 5 = 0 THEN NULL::TIMESTAMP
                                        ELSE ('2024-05-01'::TIMESTAMP + ((x % 100) * 1_000_000L))::TIMESTAMP
                                    END k
                                FROM long_sequence(1_000)
                            )""",
                    context
            );
            // All-sub-microsecond build side -> RF publishes Empty (0 matches, never poisons NULL!).
            engine.execute(
                    """
                            CREATE TABLE rf_m9h2_dim_sub AS (
                                SELECT x did, (('2024-05-01'::TIMESTAMP + (x * 1_000_000L))::TIMESTAMP_NS + 500L)::TIMESTAMP_NS k
                                FROM long_sequence(20)
                            )""",
                    context
            );
            final String allSubSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did"
                    + " FROM rf_m9h2_fact f JOIN rf_m9h2_dim_sub d ON f.k = d.k";
            assertRowsBothParallelism(allSubSql, stripRfHint(allSubSql), compiler, context);
            TestUtils.assertEquals("id\tdid\n", batchRows(allSubSql, compiler, context));

            // Mixed sub-microsecond + exact-microsecond build side -> exact parity with baseline!
            engine.execute(
                    """
                            CREATE TABLE rf_m9h2_dim_mix AS (
                                SELECT
                                    x did,
                                    (('2024-05-01'::TIMESTAMP + (x * 1_000_000L))::TIMESTAMP_NS + (CASE WHEN x % 2 = 0 THEN 0L ELSE 500L END))::TIMESTAMP_NS k
                                FROM long_sequence(20)
                            )""",
                    context
            );
            final String mixSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did"
                    + " FROM rf_m9h2_fact f JOIN rf_m9h2_dim_mix d ON f.k = d.k";
            assertRowsBothParallelism(mixSql, stripRfHint(mixSql), compiler, context);
            Assert.assertEquals(81L, batchRows(mixSql, compiler, context).lines().count());

            // Null-matching INTERSECT with sub-microsecond TIMESTAMP_NS vs TIMESTAMP with NULLs!
            final String intersectSubSql = "SELECT /*+ runtime_filter */ k FROM rf_m9h2_fact INTERSECT SELECT k FROM rf_m9h2_dim_sub";
            assertRowsBothParallelism(intersectSubSql, stripRfHint(intersectSubSql), compiler, context);
            TestUtils.assertEquals("k\n", batchRows(intersectSubSql, compiler, context));
            final String intersectMixSql = "SELECT /*+ runtime_filter */ k FROM rf_m9h2_fact INTERSECT SELECT k FROM rf_m9h2_dim_mix";
            assertRowsBothParallelism(intersectMixSql, stripRfHint(intersectMixSql), compiler, context);
            Assert.assertEquals(9L, batchRows(intersectMixSql, compiler, context).lines().count());
        });
    }

    @Test
    public void testUuidMinMaxPushdownAndReadParquetDictionaryRuntimeFilter() throws Exception {
        assertOnWorkers((engine, compiler, context, runtime) -> {
            // 1. UUID > 64 distinct keys (overflows ExactValues -> exercises MINMAX_KIND_UNSIGNED128 Level 2A
            //    row-group pruning!): 8 row groups (2,000 rows each), RG 0..3 have positive signed hi (with NULLs
            //    in RG 0), RG 4..7 have high-bit negative signed hi (`hi < 0`, unsigned greater than RG 0..3!).
            engine.execute(
                    """
                            CREATE TABLE rf_m9m3_uuid_fact AS (
                                SELECT
                                    x id,
                                    CASE
                                        WHEN x <= 20 THEN NULL::UUID
                                        WHEN (x - 1) / 2_000 < 4 THEN to_uuid(x, (x - 1) / 2_000)
                                        ELSE to_uuid(x, -10L + ((x - 1) / 2_000))
                                    END u,
                                    ('2024-06-01'::TIMESTAMP + (x * 1_000_000L))::TIMESTAMP ts
                                FROM long_sequence(16_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute("INSERT INTO rf_m9m3_uuid_fact VALUES (99_999, to_uuid(99_999, -1L), '2024-06-02T00:00:00.000000Z')", context);
            engine.execute("ALTER TABLE rf_m9m3_uuid_fact CONVERT PARTITION TO PARQUET LIST '2024-06-01'", context);
            // Dim selects 80 distinct high-bit UUIDs strictly inside RG 6 (`hi = -4`, i.e., `0xFFFF_FFFF_FFFF_FFFC`).
            engine.execute(
                    """
                            CREATE TABLE rf_m9m3_uuid_dim AS (
                                SELECT x did, to_uuid(12_000 + x, -4L) u
                                FROM long_sequence(80)
                            )""",
                    context
            );
            final String uuidSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did"
                    + " FROM rf_m9m3_uuid_fact f JOIN rf_m9m3_uuid_dim d ON f.u = d.u";
            assertRowsBothParallelism(uuidSql, stripRfHint(uuidSql), compiler, context);
            Assert.assertEquals(81L, batchRows(uuidSql, compiler, context).lines().count());
            final String uuidAnalyze = explain("EXPLAIN ANALYZE " + uuidSql, QueryEngine.BATCH, compiler, context);
            assertPrunedRatioPositive(PRUNED_ROW_GROUPS_PATTERN, uuidAnalyze, "UUID MINMAX_KIND_UNSIGNED128 row-group pruning");

            // Null-matching INTERSECT (`IS NOT DISTINCT FROM`) with NULL + 80 high-bit UUIDs from RG 6:
            // RG 0 (contains NULL UUIDs) and RG 6 MUST survive while non-null out-of-range RGs ARE pruned!
            engine.execute(
                    """
                            CREATE TABLE rf_m9m3_uuid_dim_null AS (
                                SELECT CASE WHEN x = 1 THEN NULL::UUID ELSE to_uuid(12_000 + x, -4L) END u
                                FROM long_sequence(81)
                            )""",
                    context
            );
            final String uuidNullSql = "SELECT /*+ runtime_filter */ u FROM rf_m9m3_uuid_fact"
                    + " INTERSECT SELECT u FROM rf_m9m3_uuid_dim_null";
            assertRowsBothParallelism(uuidNullSql, stripRfHint(uuidNullSql), compiler, context);
            Assert.assertEquals(82L, batchRows(uuidNullSql, compiler, context).lines().count());
            final String uuidNullAnalyze = explain("EXPLAIN ANALYZE " + uuidNullSql, QueryEngine.BATCH, compiler, context);
            assertPrunedRatioPositive(PRUNED_ROW_GROUPS_PATTERN, uuidNullAnalyze, "UUID NULL-matching row-group pruning");

            // 2. read_parquet() Level 2B RLE-dictionary RF filtering via ParquetFileDecoder.filterByDictionariesRf!
            engine.execute(
                    """
                            CREATE TABLE rf_m9m3_rp_src (
                                id LONG,
                                tag VARCHAR PARQUET(RLE_DICTIONARY),
                                pad VARCHAR
                            )""",
                    context
            );
            engine.execute(
                    """
                            INSERT INTO rf_m9m3_rp_src
                            SELECT x, ('tag_' || (x % 32))::VARCHAR, rpad('p_' || x, 64, '.')
                            FROM long_sequence(12_000)""",
                    context
            );
            engine.execute(
                    "CREATE TABLE rf_m9m3_rp_dim AS (SELECT 1::INT did, 'tag_7'::VARCHAR tag FROM long_sequence(1))",
                    context
            );
            final String pqName = "rf_m9m3_dict_" + readMode + "_" + isDirect + ".parquet";
            final String root = engine.getConfiguration().getSqlCopyInputRoot().toString();
            Assert.assertTrue(new java.io.File(root).isDirectory() || new java.io.File(root).mkdirs());
            try (
                    Path outPath = new Path().of(root).concat(pqName);
                    TableReader reader = engine.getReader("rf_m9m3_rp_src");
                    PartitionDescriptor desc = new PartitionDescriptor()
            ) {
                PartitionEncoder.populateFromTableReader(reader, desc, 0);
                PartitionEncoder.encodeWithOptions(desc, outPath, 0, true, false, 2_000, 4_096, 1, 0.0);
                Assert.assertTrue(Files.exists(outPath.$()));
            }
            final String rpDictSql = "SELECT /*+ leading(p d) runtime_filter */ p.id, p.pad, d.did"
                    + " FROM read_parquet('" + pqName + "') p"
                    + " JOIN rf_m9m3_rp_dim d ON p.tag = d.tag";
            assertRowsBothParallelism(rpDictSql, stripRfHint(rpDictSql), compiler, context);
            // 12_000 / 32 = 375 rows matching x % 32 == 7 + header = 376 lines.
            Assert.assertEquals(376L, batchRows(rpDictSql, compiler, context).lines().count());
            final PlanAnalysis rpEv = runWithEvidence(rpDictSql, compiler, context);
            final long dropped = rpEv.getMetric(PlanAnalysis.Metric.DICTIONARY_DROPPED_ROWS);
            Assert.assertTrue(
                    "read_parquet() Level 2B RF dictionary filter must drop rows, got " + dropped,
                    dropped > 0
            );
        });
    }

    private static void assertBatchMatchesWithToTop(String sql, String expected, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            try (RecordCursor cursor = factory.getCursor(context)) {
                TestUtils.assertEquals(sql + " (pass 1)", expected, sortedRows(cursor, factory));
                cursor.toTop();
                TestUtils.assertEquals(sql + " (toTop pass 2)", expected, sortedRows(cursor, factory));
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static void assertLevel1Queries(String factTbl, String dimTbl, String emptyTbl, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        // Forward scan on designated ts -> 9+ of 11 daily partitions pruned!
        final String fwdSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, f.payload, d.did"
                + " FROM " + factTbl + " f JOIN " + dimTbl + " d ON f.ts = d.ts";
        assertRowsBothParallelism(fwdSql, stripRfHint(fwdSql), compiler, context);
        final StringBuilder fwdExp = new StringBuilder("id\tpayload\tdid");
        for (int d = 1; d <= 10; d++) {
            final int id = 960 + d;
            fwdExp.append('\n').append(id).append("\tp_").append(id).append('\t').append(d);
        }
        TestUtils.assertEquals(fwdExp.toString(), batchRows(fwdSql, compiler, context));
        final String fwdAnalyze = explain("EXPLAIN ANALYZE " + fwdSql, QueryEngine.BATCH, compiler, context);
        assertPrunedRatioPositive(PRUNED_PARTITIONS_PATTERN, fwdAnalyze, "forward partition pruning");

        // Backward scan (ORDER BY ts DESC) on designated ts -> partitions pruned in reverse too!
        final String bwdSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did"
                + " FROM (SELECT id, ts FROM " + factTbl + " ORDER BY ts DESC) f"
                + " JOIN " + dimTbl + " d ON f.ts = d.ts";
        assertRowsBothParallelism(bwdSql, stripRfHint(bwdSql), compiler, context);
        TestUtils.assertEquals(expectedLevel1IdDid(), batchRows(bwdSql, compiler, context));
        final String bwdAnalyze = explain("EXPLAIN ANALYZE " + bwdSql, QueryEngine.BATCH, compiler, context);
        assertPrunedRatioPositive(PRUNED_PARTITIONS_PATTERN, bwdAnalyze, "backward partition pruning");

        // Empty build short-circuit on multi-partition table -> 0 rows and pruned all partitions / empty short-circuit
        final String emptySql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did"
                + " FROM " + factTbl + " f JOIN " + emptyTbl + " d ON f.ts = d.ts";
        assertRowsBothParallelism(emptySql, stripRfHint(emptySql), compiler, context);
        TestUtils.assertEquals("id\tdid\n", batchRows(emptySql, compiler, context));
        final String emptyAnalyze = explain("EXPLAIN ANALYZE " + emptySql, QueryEngine.BATCH, compiler, context);
        TestUtils.assertContains(emptyAnalyze, "empty");
    }

    private void assertOnWorkers(WorkerTest test) throws Exception {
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
            final TestWorkerPool pool = new TestWorkerPool("rf-prune", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(
                    pool,
                    (engine, compiler, context) -> {
                        engine.getBatchTestHooks().setSmallDataShared(true);
                        test.run(engine, compiler, context, pool.getFiberRuntime());
                    },
                    isolatedConfig,
                    LOG
            );
        });
    }

    private static void assertPrunedRatioPositive(Pattern pattern, String analyzeOutput, String label) {
        final Matcher matcher = pattern.matcher(analyzeOutput);
        Assert.assertTrue(label + ": pattern " + pattern + " not found in:\n" + analyzeOutput, matcher.find());
        final long pruned = Long.parseLong(matcher.group(1));
        final long total = Long.parseLong(matcher.group(2));
        Assert.assertTrue(label + ": expected pruned > 0 and total > 0, got " + pruned + "/" + total + "\n" + analyzeOutput,
                pruned > 0 && total > 0 && pruned <= total);
    }

    private static void assertRowsBothParallelism(String sql, String reference, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final String expected = batchRows(reference, compiler, context);
        assertBatchMatchesWithToTop(sql, expected, compiler, context);
        final String serial = sql.contains("/*+ ")
                ? sql.replace("/*+ ", "/*+ parallel(1) ")
                : sql.replaceFirst("SELECT ", "SELECT /*+ parallel(1) */ ");
        assertBatchMatchesWithToTop(serial, expected, compiler, context);
    }

    private static void assertStrictlyAscii(String text) {
        for (int i = 0, n = text.length(); i < n; i++) {
            final char c = text.charAt(i);
            // Allow box-drawing characters in EXPLAIN tree structure, disallow non-ASCII in detail/metric lines
            if (c > 0x7F && c != '\u2502' && c != '\u251c' && c != '\u2514' && c != '\u2500') {
                Assert.fail("unexpected non-ASCII char 0x" + Integer.toHexString(c) + " at " + i + " in:\n" + text);
            }
        }
    }

    private static void assertValidJsonBrackets(String json) {
        String trimmed = json.trim();
        if (trimmed.startsWith("QUERY PLAN\n")) {
            trimmed = trimmed.substring("QUERY PLAN\n".length()).trim();
        }
        Assert.assertTrue("JSON must start with '[':\n" + trimmed, trimmed.startsWith("["));
        Assert.assertTrue("JSON must end with ']':\n" + trimmed, trimmed.endsWith("]"));
        int braces = 0;
        int brackets = 0;
        boolean inString = false;
        boolean escaped = false;
        for (int i = 0, n = trimmed.length(); i < n; i++) {
            final char c = trimmed.charAt(i);
            if (inString) {
                if (escaped) {
                    escaped = false;
                } else if (c == '\\') {
                    escaped = true;
                } else if (c == '"') {
                    inString = false;
                }
                continue;
            }
            switch (c) {
                case '"' -> inString = true;
                case '{' -> braces++;
                case '}' -> braces--;
                case '[' -> brackets++;
                case ']' -> brackets--;
                default -> {
                }
            }
            Assert.assertTrue("unbalanced braces in JSON", braces >= 0);
            Assert.assertTrue("unbalanced brackets in JSON", brackets >= 0);
        }
        Assert.assertFalse("unterminated JSON string", inString);
        Assert.assertEquals("unclosed JSON braces", 0, braces);
        Assert.assertEquals("unclosed JSON brackets", 0, brackets);
    }

    private static String printCursor(RecordCursorFactory factory, SqlExecutionContext context) throws Exception {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        }
        return sink.toString();
    }

    private static String explain(String sql, QueryEngine engine, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(engine);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final StringSink sink = new StringSink();
            try (RecordCursor cursor = factory.getCursor(context)) {
                CursorPrinter.println(cursor, factory.getMetadata(), sink);
            }
            return sink.toString();
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static String batchRows(String sql, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            try (RecordCursor cursor = factory.getCursor(context)) {
                return sortedRows(cursor, factory);
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static String expectedLevel1IdDid() {
        final StringBuilder sb = new StringBuilder("id\tdid");
        for (int d = 1; d <= 10; d++) {
            sb.append('\n').append(960 + d).append('\t').append(d);
        }
        return sb.toString();
    }

    private static String expectedMod200Join(int keyVal, int did) {
        if (keyVal < 0 || keyVal >= 200) {
            return "id\tdid\n";
        }
        final java.util.List<String> lines = new java.util.ArrayList<>(12);
        for (int id = 1; id <= 2_400; id++) {
            if (id % 200 == keyVal) {
                lines.add(id + "\t" + did);
            }
        }
        return "id\tdid\n" + lines.stream().sorted().collect(Collectors.joining("\n"));
    }

    private static PlanAnalysis runWithEvidence(String sql, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (
                BatchMetrics metrics = BatchMetrics.open();
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()
        ) {
            try (RecordCursor cursor = factory.getCursor(context)) {
                final StringSink sink = new StringSink();
                CursorPrinter.println(cursor, factory.getMetadata(), sink);
            }
            return metrics.metrics();
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static String sortedRows(RecordCursor cursor, RecordCursorFactory factory) {
        final StringSink sink = new StringSink();
        CursorPrinter.println(cursor, factory.getMetadata(), sink);
        final String[] lines = sink.toString().split("\n", 2);
        return lines[0] + "\n" + (lines.length > 1 ? lines[1].lines().sorted().collect(Collectors.joining("\n")) : "");
    }

    private static String stripRfHint(String sql) {
        return sql.replace("/*+ runtime_filter */ ", "")
                .replace("/*+ runtime_filter */", "")
                .replace(" runtime_filter", "")
                .replace("runtime_filter ", "");
    }

    @FunctionalInterface
    private interface WorkerTest {
        void run(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context, FiberRuntime runtime) throws Exception;
    }
}
