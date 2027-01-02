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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchExecution;
import io.questdb.griffin.batch.BatchRecord;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.engine.table.parquet.ParquetDecodeProgress;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.CustomisableRunnable;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Stream;

import static io.questdb.cairo.TableUtils.PARQUET_PARTITION_NAME;

/**
 * End-to-end integration tests for P4 Parquet dictionary-code direct execution ({@code LAYOUT_DICT = 9})
 * across {@code mmap}, {@code io}, and {@code direct_io}.
 */
@RunWith(Parameterized.class)
public class ParquetDictDirectExecTest extends AbstractCairoTest {
    private static final Comparator<String> NULLS_FIRST_STR = Comparator.nullsFirst(Comparator.naturalOrder());
    private final boolean isDirect;
    private final String readMode;

    public ParquetDictDirectExecTest(String readMode, boolean isDirect) {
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
        // Use modest row groups and small data pages so multi-window same-RG and multi-RG paths both run.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 6_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 4_096);
        engine.getBatchTestHooks().setSmallDataShared(true);
        inputRoot = root;
    }

    @Override
    @After
    public void tearDown() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 1_048_576);
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
        super.tearDown();
    }

    @Test
    public void testDropPartitionMidCursorAndTightMemoryRecovery() throws Exception {
        runParallel((engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE dict_drop (
                                v VARCHAR PARQUET(RLE_DICTIONARY, UNCOMPRESSED),
                                v2 VARCHAR PARQUET(RLE_DICTIONARY, SNAPPY),
                                k LONG,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""",
                    context
            );
            for (int day = 1; day <= 3; day++) {
                engine.execute(
                        "INSERT INTO dict_drop "
                                + "SELECT "
                                + "  CASE WHEN x % 17 = 0 THEN NULL WHEN x % 19 = 0 THEN '' "
                                + "       WHEN x % 23 = 0 THEN 'café_' || (x % 5) "
                                + "       ELSE 'grp_' || (x % 29) END, "
                                + "  CASE WHEN x % 13 = 0 THEN NULL ELSE 'sub_' || (x % 37) END, "
                                + "  x + " + (day * 100_000L) + ", "
                                + "  ('2024-06-0" + day + "'::TIMESTAMP + x * 1000L) "
                                + "FROM long_sequence(8_000)",
                        context
                );
            }
            engine.execute("INSERT INTO dict_drop VALUES ('tail', 'sub_tail', 1, '2024-06-04T00:00:00.000000Z')", context);
            for (int day = 1; day <= 3; day++) {
                engine.execute("ALTER TABLE dict_drop CONVERT PARTITION TO PARQUET LIST '2024-06-0" + day + "'", context);
            }

            // 1. DROP PARTITION mid-cursor on streaming SELECT DISTINCT v over uncompressed RLE_DICTIONARY Parquet.
            final TreeSet<String> expectedDistinctV = new TreeSet<>(NULLS_FIRST_STR);
            final Map<String, Long> postDropCount = new TreeMap<>(NULLS_FIRST_STR);
            final Map<String, Set<String>> postDropDistinctV2 = new HashMap<>();
            for (int day = 1; day <= 3; day++) {
                for (int x = 1; x <= 8_000; x++) {
                    final String v = x % 17 == 0 ? null
                            : x % 19 == 0 ? ""
                              : x % 23 == 0 ? "café_" + (x % 5)
                                : "grp_" + (x % 29);
                    final String v2 = x % 13 == 0 ? null : "sub_" + (x % 37);
                    expectedDistinctV.add(v);
                    if (day >= 2) {
                        postDropCount.merge(v, 1L, Long::sum);
                        final Set<String> set = postDropDistinctV2.computeIfAbsent(v, _ -> new HashSet<>());
                        if (v2 != null) {
                            set.add(v2);
                        }
                    }
                }
            }
            expectedDistinctV.add("tail");
            postDropCount.merge("tail", 1L, Long::sum);
            postDropDistinctV2.computeIfAbsent("tail", _ -> new HashSet<>()).add("sub_tail");

            final StringSink expected = new StringSink();
            expected.put("v\n");
            for (String s : expectedDistinctV) {
                if (s != null) {
                    expected.put(s);
                }
                expected.put('\n');
            }
            final StringSink expectedPostDropGroup = new StringSink();
            expectedPostDropGroup.put("v\tcount\tcount_distinct\n");
            for (Map.Entry<String, Long> e : postDropCount.entrySet()) {
                if (e.getKey() != null) {
                    expectedPostDropGroup.put(e.getKey());
                }
                expectedPostDropGroup.put('\t').put(e.getValue()).put('\t')
                        .put(postDropDistinctV2.get(e.getKey()).size()).put('\n');
            }

            final String distinctSql = "SELECT DISTINCT v FROM dict_drop";
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (
                    BatchMetrics metrics = BatchMetrics.open();
                    RecordCursorFactory factory = compiler.compile(distinctSql, context).getRecordCursorFactory();
                    RecordCursor cursor = factory.getCursor(context)
            ) {
                final List<String> rows = new ArrayList<>();
                Assert.assertTrue(cursor.hasNext());
                final Utf8Sequence firstVal = cursor.getRecord().getVarcharA(0);
                rows.add(firstVal != null ? firstVal.toString() : null);
                // Drop partition 2024-06-01 mid-cursor while SnapshotPages / ChunkStorage back LAYOUT_DICT.
                try (SqlExecutionContextImpl dropCtx = new SqlExecutionContextImpl(engine, 1)) {
                    dropCtx.with(context.getSecurityContext(), null, null, -1, null);
                    engine.execute("ALTER TABLE dict_drop DROP PARTITION LIST '2024-06-01'", dropCtx);
                }
                while (cursor.hasNext()) {
                    final Utf8Sequence val = cursor.getRecord().getVarcharA(0);
                    rows.add(val != null ? val.toString() : null);
                }
                rows.sort(NULLS_FIRST_STR);
                final StringSink actual = new StringSink();
                actual.put("v\n");
                for (int i = 0, n = rows.size(); i < n; i++) {
                    final String s = rows.get(i);
                    if (s != null) {
                        actual.put(s);
                    }
                    actual.put('\n');
                }
                TestUtils.assertEquals(expected, actual);
                Assert.assertTrue("LAYOUT_DICT must activate on SELECT DISTINCT v",
                        metrics.get(PlanAnalysis.Metric.DICT_ENCODED_COLUMNS) > 0);
            } finally {
                context.setQueryEngine(previousEngine);
            }

            // 2. Tight memory tracker budget: either succeeds cleanly or throws non-critical OOM with zero leak.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128 * 1024);
            try {
                final String groupSql = "SELECT v, count(), count(DISTINCT v2) FROM dict_drop GROUP BY v ORDER BY v";
                try {
                    assertBatchWithDict(compiler, context, groupSql, expectedPostDropGroup, true);
                } catch (CairoException e) {
                    Assert.assertTrue("expected OOM under tight memory limit, got: " + e.getMessage(), e.isOutOfMemory());
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }

            // Recovery check: subsequent query runs cleanly and matches independent expected output.
            assertBatchWithDict(
                    compiler,
                    context,
                    "SELECT v, count(), count(DISTINCT v2) FROM dict_drop GROUP BY v ORDER BY v",
                    expectedPostDropGroup,
                    true
            );
        });
    }

    @Test
    public void testGroupByDistinctAndCountDistinctAcrossParallelismAndToTop() throws Exception {
        runParallel((engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE dict_exec (
                                v VARCHAR PARQUET(RLE_DICTIONARY, UNCOMPRESSED),
                                v2 VARCHAR PARQUET(RLE_DICTIONARY, SNAPPY),
                                v3 VARCHAR PARQUET(RLE_DICTIONARY, ZSTD),
                                k LONG,
                                d DOUBLE,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""",
                    context
            );
            // 2 days * 12,000 rows => multiple 6,000-row groups and multiple 4KB pages per RG!
            for (int day = 1; day <= 2; day++) {
                engine.execute(
                        "INSERT INTO dict_exec "
                                + "SELECT "
                                + "  CASE WHEN x % 25 = 0 THEN NULL "
                                + "       WHEN x % 31 = 0 THEN '' "
                                + "       WHEN x % 37 = 0 THEN 'café_' || (x % 7) "
                                + "       WHEN x % 41 = 0 THEN '🚀rocket_' || (x % 5) "
                                + "       ELSE 'grp_' || (x % 64) END, "
                                + "  CASE WHEN x % 19 = 0 THEN NULL "
                                + "       WHEN x % 29 = 0 THEN 'long_dict_entry_value_beyond_inline_limit_' || (x % 48) "
                                + "       ELSE 'k_' || (x % 40) END, "
                                + "  CASE WHEN x % 11 = 0 THEN NULL ELSE 'z_' || (x % 16) END, "
                                + "  x + " + ((day - 1) * 12_000L) + ", "
                                + "  (x % 100) * 0.25, "
                                + "  ('2024-01-0" + day + "'::TIMESTAMP + x * 1000L) "
                                + "FROM long_sequence(12_000)",
                        context
                );
            }
            engine.execute("INSERT INTO dict_exec VALUES ('tail', 'k_tail', 'z_tail', 999999, 1.0, '2024-01-03T00:00:00.000000Z')", context);
            // Native (non-Parquet) shadow copy with identical data: never activates LAYOUT_DICT.
            engine.execute("CREATE TABLE dict_exec_native AS (SELECT * FROM dict_exec) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("ALTER TABLE dict_exec CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'", context);

            // Independent Java spot-checks on dict_exec totals so no shared bug across native and Parquet can hide.
            final Map<String, long[]> javaDictExecByV = new TreeMap<>(NULLS_FIRST_STR);
            final Set<String> javaDistinctV = new HashSet<>();
            final Set<String> javaDistinctV2 = new HashSet<>();
            final Set<String> javaDistinctV3 = new HashSet<>();
            for (int day = 1; day <= 2; day++) {
                for (long x = 1; x <= 12_000; x++) {
                    final String v = x % 25 == 0 ? null
                            : x % 31 == 0 ? ""
                              : x % 37 == 0 ? "café_" + (x % 7)
                                : x % 41 == 0 ? "🚀rocket_" + (x % 5)
                                  : "grp_" + (x % 64);
                    final String v2 = x % 19 == 0 ? null
                            : x % 29 == 0 ? "long_dict_entry_value_beyond_inline_limit_" + (x % 48)
                              : "k_" + (x % 40);
                    final String v3 = x % 11 == 0 ? null : "z_" + (x % 16);
                    final long k = x + (day - 1) * 12_000L;
                    final long[] st = javaDictExecByV.computeIfAbsent(v, _ -> new long[2]);
                    st[0]++;
                    st[1] += k;
                    if (v != null) {
                        javaDistinctV.add(v);
                    }
                    if (v2 != null) {
                        javaDistinctV2.add(v2);
                    }
                    if (v3 != null) {
                        javaDistinctV3.add(v3);
                    }
                }
            }
            final long[] tailSt = javaDictExecByV.computeIfAbsent("tail", _ -> new long[2]);
            tailSt[0]++;
            tailSt[1] += 999_999L;
            javaDistinctV.add("tail");
            javaDistinctV2.add("k_tail");
            javaDistinctV3.add("z_tail");
            final StringSink expectedGroupByV = new StringSink();
            expectedGroupByV.put("v\tcount\tsum\n");
            for (Map.Entry<String, long[]> e : javaDictExecByV.entrySet()) {
                if (e.getKey() != null) {
                    expectedGroupByV.put(e.getKey());
                }
                expectedGroupByV.put('\t').put(e.getValue()[0]).put('\t').put(e.getValue()[1]).put('\n');
            }
            final String expectedDistinctCounts = "count_distinct\tcount_distinct1\tcount_distinct2\n"
                    + javaDistinctV.size() + "\t" + javaDistinctV2.size() + "\t" + javaDistinctV3.size() + "\n";

            final String[] queries = {
                    // Single-key GROUP BY
                    "SELECT v, count(), sum(k) FROM dict_exec GROUP BY v ORDER BY v",
                    "SELECT v2, count(), sum(d) FROM dict_exec GROUP BY v2 ORDER BY v2",
                    "SELECT v3, count() FROM dict_exec GROUP BY v3 ORDER BY v3",
                    // Multi-key GROUP BY (dict VARCHAR + fixed, dict VARCHAR + dict VARCHAR)
                    "SELECT v, k % 7 AS g, count(), sum(k) FROM dict_exec GROUP BY v, k % 7 ORDER BY v, g",
                    "SELECT v, v2, count() FROM dict_exec GROUP BY v, v2 ORDER BY v, v2",
                    // SELECT DISTINCT (single-key and multi-key)
                    "SELECT DISTINCT v FROM dict_exec ORDER BY v",
                    "SELECT DISTINCT v2 FROM dict_exec ORDER BY v2",
                    "SELECT DISTINCT v, v3 FROM dict_exec ORDER BY v, v3",
                    // COUNT(DISTINCT col) ungrouped and grouped
                    "SELECT count(DISTINCT v), count(DISTINCT v2), count(DISTINCT v3) FROM dict_exec",
                    "SELECT k % 11 AS g, count(DISTINCT v), count(DISTINCT v2) FROM dict_exec GROUP BY k % 11 ORDER BY g",
                    "SELECT v, count(DISTINCT v2), count(DISTINCT v3) FROM dict_exec GROUP BY v ORDER BY v",
                    // WHERE filter + late materialization + dict GROUP BY / COUNT(DISTINCT)
                    "SELECT v, count(), count(DISTINCT v2) FROM dict_exec WHERE k > 3_000 AND k < 21_000 GROUP BY v ORDER BY v",
                    "SELECT v, count() FROM dict_exec WHERE v != 'grp_3' AND d > 5.0 GROUP BY v ORDER BY v",
                    "SELECT v, count() FROM dict_exec WHERE v LIKE 'grp_%' GROUP BY v ORDER BY v",
                    // Pass-through ProjectPlan + FilterPlan before GROUP BY / DISTINCT
                    "SELECT a, count() FROM (SELECT v AS a, k FROM dict_exec WHERE k % 3 != 0) GROUP BY a ORDER BY a",
                    "SELECT DISTINCT a FROM (SELECT v2 AS a FROM dict_exec WHERE k % 5 != 0) ORDER BY a",
                    // SAMPLE BY + LAYOUT_DICT (BatchSegmentPlanner SampleByPlan path)
                    "SELECT ts, v, count(), count(DISTINCT v2) FROM dict_exec SAMPLE BY 10s ORDER BY ts, v",
                    "SELECT ts, v, count() FROM dict_exec SAMPLE BY 1h ORDER BY ts, v",
                    // GROUP BY / COUNT(DISTINCT) combined with non-dict string aggregates & expressions
                    "SELECT v, count(), min(v2), max(v2), first(v2), last(v2), string_agg(v3, ',') FROM dict_exec GROUP BY v ORDER BY v",
                    "SELECT v, count(DISTINCT v2), length(v), upper(v), min(v3), max(v3) FROM dict_exec GROUP BY v ORDER BY v",
                    "SELECT v, count() FROM dict_exec WHERE length(v) > 3 AND upper(v) != 'GRP_3' GROUP BY v ORDER BY v",
                    // Selective filters with v in predicate (non-late-mat) forcing LAYOUT_DICT through WindowCopier!
                    "SELECT v, count() FROM dict_exec WHERE k % 17 = 0 AND (v IS NULL OR length(v) >= 0) GROUP BY v ORDER BY v",
                    "SELECT v, v2, count() FROM dict_exec WHERE k % 13 = 0 AND (v IS NULL OR length(v) >= 0) AND (v2 IS NULL OR length(v2) >= 0) GROUP BY v, v2 ORDER BY v, v2",
                    // Quarter-window selective filter (single indivisible disjunct touching k, v, v2 so it stays
                    // non-late-mat even with Parquet late-filter splitting) forcing WindowCopier to copy LAYOUT_DICT batches!
                    "SELECT v, v2, count() FROM dict_exec WHERE ((k % 500 = 0 OR k % 500 = 1) OR (v IS NULL AND v2 IS NULL AND k < 0)) GROUP BY v, v2 ORDER BY v, v2",
                    // CTE self-join driving LAYOUT_DICT through BatchCopier / StoredRows
                    "WITH d AS (SELECT DISTINCT v FROM dict_exec) SELECT a.v, b.v AS b_v FROM d a JOIN d b ON a.v = b.v ORDER BY a.v",
                    "WITH g AS (SELECT v, count() c FROM dict_exec GROUP BY v) SELECT a.v, a.c + b.c AS total FROM g a JOIN g b ON a.v = b.v ORDER BY a.v",
                    // PARALLEL(1) and PARALLEL(4) explicit hints
                    "SELECT /*+ PARALLEL(1) */ v, count(), count(DISTINCT v2) FROM dict_exec GROUP BY v ORDER BY v",
                    "SELECT /*+ PARALLEL(4) */ v, count(), count(DISTINCT v2) FROM dict_exec GROUP BY v ORDER BY v",
                    "SELECT /*+ PARALLEL(1) */ DISTINCT v FROM dict_exec ORDER BY v",
                    "SELECT /*+ PARALLEL(4) */ DISTINCT v FROM dict_exec ORDER BY v",
            };

            for (int i = 0; i < queries.length; i++) {
                final String sql = queries[i];
                final String baselineSql = sql.replace("dict_exec", "dict_exec_native");
                final String baselineOut = printBatchNativeBaseline(compiler, context, baselineSql);
                if (i == 0) {
                    TestUtils.assertEquals("Java reference for GROUP BY v", expectedGroupByV, baselineOut);
                } else if (i == 8) {
                    TestUtils.assertEquals("Java reference for count(DISTINCT)", expectedDistinctCounts, baselineOut);
                }
                assertBatchWithDict(compiler, context, sql, baselineOut, true);
            }

            // Downstream SlotValue / NativeCursorReader.Texts consumer over DISTINCT LAYOUT_DICT subquery
            final String inSubquery1 = "SELECT k, v FROM dict_exec WHERE v::SYMBOL IN (SELECT DISTINCT v FROM dict_exec WHERE k < 5_000) AND k < 500 ORDER BY k";
            assertBatchWithDict(compiler, context, inSubquery1,
                    printBatchNativeBaseline(compiler, context, inSubquery1.replace("dict_exec", "dict_exec_native")), false);
            final String inSubquery2 = "SELECT count() FROM dict_exec WHERE v::SYMBOL IN (SELECT DISTINCT v FROM dict_exec)";
            assertBatchWithDict(compiler, context, inSubquery2, "count\n24001\n", false);

            // Sparse late-materialization and sparse dictionary-filtered queries copy VARCHAR rows
            // to avoid pinning large pages on sparse windows; verify exact parity against native table.
            for (String sparseSql : new String[]{
                    "SELECT v, count() FROM dict_exec WHERE k % 17 = 0 GROUP BY v ORDER BY v",
                    "SELECT v, v2, count() FROM dict_exec WHERE (k % 500 = 0 OR k % 500 = 1) AND (v IS NULL OR length(v) >= 0) AND (v2 IS NULL OR length(v2) >= 0) GROUP BY v, v2 ORDER BY v, v2",
                    "SELECT v, count() FROM dict_exec WHERE v LIKE 'grp_1%' GROUP BY v ORDER BY v",
            }) {
                assertBatchWithDict(compiler, context, sparseSql,
                        printBatchNativeBaseline(compiler, context, sparseSql.replace("dict_exec", "dict_exec_native")), false);
            }

            // Also verify non-dict-eligible plain SELECT (no GROUP BY / DISTINCT / COUNT(DISTINCT))
            // does NOT activate LAYOUT_DICT and matches native table.
            final String plainSql = "SELECT v, v2, k FROM dict_exec WHERE k <= 200 ORDER BY k";
            final PlanAnalysis plainMetrics = assertBatchWithDict(
                    compiler,
                    context,
                    plainSql,
                    printBatchNativeBaseline(compiler, context, plainSql.replace("dict_exec", "dict_exec_native")),
                    false
            );
            Assert.assertEquals("Plain SELECT must not request LAYOUT_DICT", 0L,
                    plainMetrics.getMetric(PlanAnalysis.Metric.DICT_ENCODED_COLUMNS));
        });
    }

    @Test
    public void testMixedNativeParquetWalAlterAddColumnAndMixedDictPlainFallback() throws Exception {
        for (boolean isWal : new boolean[]{false, true}) {
            final String walClause = isWal ? "WAL" : "BYPASS WAL";
            final String tbl = isWal ? "dict_mix_wal" : "dict_mix_nowal";
            assertMemoryLeak(() -> {
                execute(
                        "CREATE TABLE " + tbl + " ("
                                + "v VARCHAR PARQUET(RLE_DICTIONARY, SNAPPY), "
                                + "v_plain VARCHAR PARQUET(DELTA_LENGTH_BYTE_ARRAY, UNCOMPRESSED), "
                                + "k LONG, "
                                + "ts TIMESTAMP"
                                + ") TIMESTAMP(ts) PARTITION BY DAY " + walClause
                );
                // Day 1: will be converted to Parquet with RLE_DICTIONARY on `v` and DELTA_LENGTH_BYTE_ARRAY on `v_plain`.
                execute(
                        "INSERT INTO " + tbl + " "
                                + "SELECT "
                                + "  CASE WHEN x % 10 = 0 THEN NULL ELSE 'd1_' || (x % 20) END, "
                                + "  CASE WHEN x % 9 = 0 THEN NULL ELSE 'p1_' || (x % 15) END, "
                                + "  x, "
                                + "  ('2024-02-01'::TIMESTAMP + x * 1000L) "
                                + "FROM long_sequence(3_000)"
                );
                // Seed Day 2 so Day 1 is no longer the active partition and can convert to Parquet,
                // and also gives Day 2 a non-zero column_top when `v_added` is added below.
                execute(
                        "INSERT INTO " + tbl + " "
                                + "SELECT "
                                + "  CASE WHEN x % 12 = 0 THEN NULL ELSE 'd1_' || (x % 20) END, "
                                + "  'p2_' || (x % 15), "
                                + "  x + 5_000, "
                                + "  ('2024-02-02'::TIMESTAMP + x * 1000L) "
                                + "FROM long_sequence(500)"
                );
                if (isWal) {
                    drainWalQueue();
                }
                execute("ALTER TABLE " + tbl + " CONVERT PARTITION TO PARQUET LIST '2024-02-01'");
                if (isWal) {
                    drainWalQueue();
                }

                // Add a new VARCHAR column after Day 1 is already Parquet (absent in Day 1, col_top=500 in Day 2).
                execute("ALTER TABLE " + tbl + " ADD COLUMN v_added VARCHAR");
                execute("ALTER TABLE " + tbl + " ALTER COLUMN v_added SET PARQUET(RLE_DICTIONARY, UNCOMPRESSED)");

                // Day 2: convert to Parquet with DELTA_LENGTH_BYTE_ARRAY encoding on `v` (mixed dict Day 1 + non-dict Day 2).
                execute("ALTER TABLE " + tbl + " ALTER COLUMN v SET PARQUET(DELTA_LENGTH_BYTE_ARRAY, SNAPPY)");
                execute(
                        "INSERT INTO " + tbl + " "
                                + "SELECT "
                                + "  CASE WHEN x % 12 = 0 THEN NULL ELSE 'd1_' || (x % 20) END, "
                                + "  'p2_' || (x % 15), "
                                + "  x + 10_000, "
                                + "  ('2024-02-02'::TIMESTAMP + (x + 1_000) * 1000L), "
                                + "  CASE WHEN x % 7 = 0 THEN NULL ELSE 'add_' || (x % 12) END "
                                + "FROM long_sequence(2_500)"
                );
                // Day 3: stays NATIVE (mixed Parquet + native partitions, and makes Day 2 non-active so Day 2 converts!).
                execute(
                        "INSERT INTO " + tbl + " "
                                + "SELECT "
                                + "  CASE WHEN x % 8 = 0 THEN NULL ELSE 'd1_' || (x % 20) END, "
                                + "  'p3_' || (x % 15), "
                                + "  x + 20_000, "
                                + "  ('2024-02-03'::TIMESTAMP + x * 1000L), "
                                + "  CASE WHEN x % 5 = 0 THEN NULL ELSE 'add_' || (x % 12) END "
                                + "FROM long_sequence(1_500)"
                );
                if (isWal) {
                    drainWalQueue();
                }
                execute("ALTER TABLE " + tbl + " CONVERT PARTITION TO PARQUET LIST '2024-02-02'");
                if (isWal) {
                    drainWalQueue();
                }

                // Independent Java oracle for all 4 batches of tbl (Day 1, Day 2a, Day 2b, Day 3).
                final Map<String, long[]> byV = new TreeMap<>(NULLS_FIRST_STR);
                final Map<String, Long> byVPlain = new TreeMap<>(NULLS_FIRST_STR);
                final Map<String, Long> byVAddedCount = new TreeMap<>(NULLS_FIRST_STR);
                final Map<String, Set<String>> byVAddedDistinctV = new HashMap<>();
                final Set<String> distinctNonNullV = new HashSet<>();
                for (long x = 1; x <= 3_000; x++) {
                    final String v = x % 10 == 0 ? null : "d1_" + (x % 20);
                    final String vp = x % 9 == 0 ? null : "p1_" + (x % 15);
                    accumulateMixedRow(v, vp, x, null, byV, byVPlain, byVAddedCount, byVAddedDistinctV, distinctNonNullV);
                }
                for (long x = 1; x <= 500; x++) {
                    final String v = x % 12 == 0 ? null : "d1_" + (x % 20);
                    final String vp = "p2_" + (x % 15);
                    accumulateMixedRow(v, vp, x + 5_000, null, byV, byVPlain, byVAddedCount, byVAddedDistinctV, distinctNonNullV);
                }
                for (long x = 1; x <= 2_500; x++) {
                    final String v = x % 12 == 0 ? null : "d1_" + (x % 20);
                    final String vp = "p2_" + (x % 15);
                    final String va = x % 7 == 0 ? null : "add_" + (x % 12);
                    accumulateMixedRow(v, vp, x + 10_000, va, byV, byVPlain, byVAddedCount, byVAddedDistinctV, distinctNonNullV);
                }
                for (long x = 1; x <= 1_500; x++) {
                    final String v = x % 8 == 0 ? null : "d1_" + (x % 20);
                    final String vp = "p3_" + (x % 15);
                    final String va = x % 5 == 0 ? null : "add_" + (x % 12);
                    accumulateMixedRow(v, vp, x + 20_000, va, byV, byVPlain, byVAddedCount, byVAddedDistinctV, distinctNonNullV);
                }
                final StringSink expByV = new StringSink();
                expByV.put("v\tcount\tsum\n");
                final StringSink expDistV = new StringSink();
                expDistV.put("v\n");
                for (Map.Entry<String, long[]> e : byV.entrySet()) {
                    if (e.getKey() != null) {
                        expByV.put(e.getKey());
                        expDistV.put(e.getKey());
                    }
                    expByV.put('\t').put(e.getValue()[0]).put('\t').put(e.getValue()[1]).put('\n');
                    expDistV.put('\n');
                }
                final String expCountDistV = "count_distinct\n" + distinctNonNullV.size() + "\n";
                final StringSink expByVPlain = new StringSink();
                expByVPlain.put("v_plain\tcount\n");
                for (Map.Entry<String, Long> e : byVPlain.entrySet()) {
                    if (e.getKey() != null) {
                        expByVPlain.put(e.getKey());
                    }
                    expByVPlain.put('\t').put(e.getValue()).put('\n');
                }
                final StringSink expByVAdded = new StringSink();
                expByVAdded.put("v_added\tcount\tcount_distinct\n");
                final StringSink expDistVAdded = new StringSink();
                expDistVAdded.put("v_added\n");
                for (Map.Entry<String, Long> e : byVAddedCount.entrySet()) {
                    if (e.getKey() != null) {
                        expByVAdded.put(e.getKey());
                        expDistVAdded.put(e.getKey());
                    }
                    expByVAdded.put('\t').put(e.getValue()).put('\t')
                            .put(byVAddedDistinctV.get(e.getKey()).size()).put('\n');
                    expDistVAdded.put('\n');
                }

                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    // `v`: dict on Day 1, PLAIN fallback on Day 2, native on Day 3 -> exact parity + dict activated on Day 1!
                    assertBatchWithDict(compiler, sqlExecutionContext,
                            "SELECT v, count(), sum(k) FROM " + tbl + " GROUP BY v ORDER BY v", expByV, true);
                    assertBatchWithDict(compiler, sqlExecutionContext,
                            "SELECT DISTINCT v FROM " + tbl + " ORDER BY v", expDistV, true);
                    assertBatchWithDict(compiler, sqlExecutionContext,
                            "SELECT count(DISTINCT v) FROM " + tbl, expCountDistV, true);

                    // `v_plain`: PLAIN on all Parquet partitions -> seamless fallback (dictEncodedColumns == 0) + exact parity!
                    final PlanAnalysis plainEv = assertBatchWithDict(compiler, sqlExecutionContext,
                            "SELECT v_plain, count() FROM " + tbl + " GROUP BY v_plain ORDER BY v_plain", expByVPlain, false);
                    Assert.assertEquals("PLAIN-only VARCHAR column must fall back to VARCHAR_SLICE", 0L,
                            plainEv.getMetric(PlanAnalysis.Metric.DICT_ENCODED_COLUMNS));

                    // `v_added`: absent in Day 1, RLE_DICTIONARY in Day 2, native in Day 3 -> exact parity + dict activated on Day 2!
                    assertBatchWithDict(compiler, sqlExecutionContext,
                            "SELECT v_added, count(), count(DISTINCT v) FROM " + tbl + " GROUP BY v_added ORDER BY v_added", expByVAdded, true);
                    assertBatchWithDict(compiler, sqlExecutionContext,
                            "SELECT DISTINCT v_added FROM " + tbl + " ORDER BY v_added", expDistVAdded, true);
                }
            });
        }
    }

    @Test
    public void testAllNullAndSingleEntryDictColumns() throws Exception {
        runParallel((engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE dict_edge (
                                v_all_null VARCHAR PARQUET(RLE_DICTIONARY, SNAPPY),
                                v_single_null VARCHAR PARQUET(RLE_DICTIONARY, UNCOMPRESSED),
                                v_single_req VARCHAR PARQUET(RLE_DICTIONARY, SNAPPY),
                                k LONG,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""",
                    context
            );
            engine.execute(
                    """
                            INSERT INTO dict_edge
                            SELECT
                                NULL::VARCHAR,
                                CASE WHEN x % 7 = 0 THEN NULL ELSE 'only_entry' END,
                                'only_required_entry',
                                x,
                                '2024-04-01'::TIMESTAMP + x * 1000L
                            FROM long_sequence(8_000)""",
                    context
            );
            // Day 2 tail row so Day 1 is non-active and converts cleanly to Parquet.
            engine.execute(
                    "INSERT INTO dict_edge VALUES (NULL, 'only_entry', 'only_required_entry', 9_000, '2024-04-02T00:00:00.000000Z')",
                    context
            );
            engine.execute("ALTER TABLE dict_edge CONVERT PARTITION TO PARQUET LIST '2024-04-01'", context);

            // Closed-form totals: sum(1..8000) + 9000 = 32_013_000; multiples of 7 in 1..8000 are 1142 with sum 4_568_571.
            // All-NULL dictionary column: exact parity across GROUP BY, DISTINCT, and COUNT(DISTINCT).
            assertBatchWithDict(compiler, context, "SELECT v_all_null, count(), sum(k) FROM dict_edge GROUP BY v_all_null",
                    "v_all_null\tcount\tsum\n\t8001\t32013000\n", false);
            assertBatchWithDict(compiler, context, "SELECT DISTINCT v_all_null FROM dict_edge",
                    "v_all_null\n\n", false);
            assertBatchWithDict(compiler, context, "SELECT count(DISTINCT v_all_null) FROM dict_edge",
                    "count_distinct\n0\n", false);

            // Single-entry (bit_width == 0) nullable and required dictionary columns MUST activate LAYOUT_DICT.
            assertBatchWithDict(compiler, context, "SELECT v_single_null, count(), sum(k) FROM dict_edge GROUP BY v_single_null ORDER BY v_single_null",
                    "v_single_null\tcount\tsum\n\t1142\t4568571\nonly_entry\t6859\t27444429\n", true);
            assertBatchWithDict(compiler, context, "SELECT DISTINCT v_single_null FROM dict_edge ORDER BY v_single_null",
                    "v_single_null\n\nonly_entry\n", true);
            assertBatchWithDict(compiler, context, "SELECT count(DISTINCT v_single_null) FROM dict_edge",
                    "count_distinct\n1\n", true);
            assertBatchWithDict(compiler, context, "SELECT v_single_req, count(), sum(k) FROM dict_edge GROUP BY v_single_req ORDER BY v_single_req",
                    "v_single_req\tcount\tsum\nonly_required_entry\t8001\t32013000\n", true);
            assertBatchWithDict(compiler, context, "SELECT DISTINCT v_single_req FROM dict_edge ORDER BY v_single_req",
                    "v_single_req\nonly_required_entry\n", true);
            assertBatchWithDict(compiler, context, "SELECT count(DISTINCT v_single_req) FROM dict_edge",
                    "count_distinct\n1\n", true);
        });
    }

    @Test
    public void testExternalReadParquetDictUncompressedAndCompressedAndBatchRecord() throws Exception {
        if (!"mmap".equals(readMode)) {
            return;
        }
        runParallel((engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE rp_dict_src (
                                v_uncomp VARCHAR PARQUET(RLE_DICTIONARY, UNCOMPRESSED),
                                v_comp VARCHAR PARQUET(RLE_DICTIONARY, SNAPPY),
                                k LONG,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""",
                    context
            );
            engine.execute(
                    """
                            INSERT INTO rp_dict_src
                            SELECT
                                CASE WHEN x % 11 = 0 THEN NULL
                                     WHEN x % 13 = 0 THEN ''
                                     WHEN x % 17 = 0 THEN 'café_' || (x % 5)
                                     ELSE 'u_' || (x % 24) END,
                                CASE WHEN x % 9 = 0 THEN NULL ELSE 'c_' || (x % 32) END,
                                x,
                                '2024-05-01'::TIMESTAMP + x * 1000L
                            FROM long_sequence(8_000)""",
                    context
            );
            engine.execute("INSERT INTO rp_dict_src VALUES ('tail_u', 'tail_c', 99_999, '2024-05-02T00:00:00.000000Z')", context);
            engine.execute("ALTER TABLE rp_dict_src CONVERT PARTITION TO PARQUET LIST '2024-05-01'", context);

            // 1. Direct JNI check: !allowBorrowedData (read_parquet contract) MUST copy uncompressed dict
            //    so isMmapReferenced() == false while dict_id != 0; allowBorrowedData == true borrows it.
            //    Also verify BatchRecord.getVarcharSize() and getVarcharA()/B() on LAYOUT_DICT including NULL (-1).
            final QueryEngine prevEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            context.setPageFrameRead(true);
            try (RecordCursorFactory pfFactory = compiler.compile("SELECT * FROM rp_dict_src WHERE ts IN '2024-05-01'", context).getRecordCursorFactory();
                 BatchExecution.Frames frames = ((BatchRecordCursorFactory) pfFactory.getBaseFactory()).openFrames(context);
                 DirectIntList cols = new DirectIntList(4, MemoryTag.NATIVE_DEFAULT);
                 DirectLongList dictWords = new DirectLongList(1, MemoryTag.NATIVE_DEFAULT);
                 RowGroupBuffers ownedBufs = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                 RowGroupBuffers borrowBufs = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                 ParquetDecodeProgress ownedProgress = new ParquetDecodeProgress();
                 ParquetDecodeProgress borrowProgress = new ParquetDecodeProgress();
                 BatchView batchView = new BatchView(1);
                 BatchRecord batchRecord = new BatchRecord()) {
                final PageFrameCursor pfc = frames.getPageFrameCursor();
                final PageFrame frame = pfc.next();
                Assert.assertNotNull(frame);
                final ParquetPartitionDecoder decoder = (ParquetPartitionDecoder) frame.getParquetDecoder();
                Assert.assertNotNull(decoder);
                cols.add(0);
                cols.add(ColumnType.VARCHAR_SLICE);
                cols.add(1);
                cols.add(ColumnType.VARCHAR_SLICE);
                dictWords.add(0b11L);

                decoder.setDictColumns(dictWords);
                try {
                    ownedProgress.begin(false);
                    decoder.decodeRowGroup(ownedBufs, cols, 0, 0, 200, ownedProgress, false);
                    Assert.assertTrue("v_uncomp must decode as LAYOUT_DICT with !allowBorrowedData", ownedBufs.getChunkDictId(0) != 0);
                    Assert.assertTrue("v_comp must decode as LAYOUT_DICT with !allowBorrowedData", ownedBufs.getChunkDictId(1) != 0);
                    Assert.assertFalse("!allowBorrowedData must copy uncompressed dict and leave isMmapReferenced() == false", ownedBufs.isMmapReferenced());

                    borrowProgress.begin(false);
                    decoder.decodeRowGroup(borrowBufs, cols, 0, 0, 200, borrowProgress, true);
                    Assert.assertTrue("v_uncomp must decode as LAYOUT_DICT with allowBorrowedData", borrowBufs.getChunkDictId(0) != 0);
                    Assert.assertTrue("allowBorrowedData == true must borrow uncompressed dict zero-copy", borrowBufs.isMmapReferenced());
                } finally {
                    decoder.setDictColumns(null);
                }

                // Verify BatchRecord.getVarcharSize / getVarcharA / getVarcharB over LAYOUT_DICT (incl. NULL code -1 -> TableUtils.NULL_LEN).
                final ColumnView dictCol = batchView.getColumn(0);
                dictCol.ofDict(
                        ownedBufs.getChunkDataPtr(0),
                        ownedBufs.getChunkDataSize(0),
                        ownedBufs.getChunkAuxPtr(0),
                        ownedBufs.getChunkAuxSize(0),
                        ownedBufs.getChunkDictId(0)
                );
                dictCol.mapIdentity(0);
                batchView.setRowCount(200);
                batchRecord.of(batchView);
                int nullCount = 0;
                int emptyCount = 0;
                int utf8Count = 0;
                for (int r = 0; r < 200; r++) {
                    batchRecord.setRow(r);
                    final int code = Unsafe.getInt(ownedBufs.getChunkDataPtr(0) + ((long) r << 2));
                    final int sz = batchRecord.getVarcharSize(0);
                    final Utf8Sequence a = batchRecord.getVarcharA(0);
                    final Utf8Sequence b = batchRecord.getVarcharB(0);
                    if (code < 0) {
                        Assert.assertEquals("NULL dict code must report TableUtils.NULL_LEN", TableUtils.NULL_LEN, sz);
                        Assert.assertNull(a);
                        Assert.assertNull(b);
                        nullCount++;
                    } else {
                        Assert.assertNotNull(a);
                        Assert.assertNotNull(b);
                        Assert.assertEquals("getVarcharSize must match UTF-8 byte length", a.size(), sz);
                        Assert.assertEquals(a.toString(), b.toString());
                        if (sz == 0) {
                            emptyCount++;
                        }
                        if (a.toString().startsWith("café_")) {
                            Assert.assertEquals("café_X must be 7 UTF-8 bytes", 7, sz);
                            utf8Count++;
                        }
                    }
                }
                Assert.assertTrue("expected NULL rows in dict sample", nullCount > 0);
                Assert.assertTrue("expected empty string rows in dict sample", emptyCount > 0);
                Assert.assertTrue("expected multi-byte UTF-8 rows in dict sample", utf8Count > 0);
            } finally {
                context.setPageFrameRead(false);
                context.setQueryEngine(prevEngine);
            }

            // 2. End-to-end external read_parquet() with both uncompressed and compressed dict columns.
            final Map<String, Long> uncompCount = new TreeMap<>(NULLS_FIRST_STR);
            final Map<String, Set<String>> uncompDistComp = new HashMap<>();
            final Map<String, long[]> compAgg = new TreeMap<>(NULLS_FIRST_STR);
            for (long x = 1; x <= 8_000; x++) {
                final String vu = x % 11 == 0 ? null
                        : x % 13 == 0 ? ""
                          : x % 17 == 0 ? "café_" + (x % 5)
                            : "u_" + (x % 24);
                final String vc = x % 9 == 0 ? null : "c_" + (x % 32);
                uncompCount.merge(vu, 1L, Long::sum);
                final Set<String> set = uncompDistComp.computeIfAbsent(vu, _ -> new HashSet<>());
                if (vc != null) {
                    set.add(vc);
                }
                final long[] st = compAgg.computeIfAbsent(vc, _ -> new long[2]);
                st[0]++;
                st[1] += x;
            }
            final StringSink expUncompGroup = new StringSink();
            expUncompGroup.put("v_uncomp\tcount\tcount_distinct\n");
            final StringSink expUncompDist = new StringSink();
            expUncompDist.put("v_uncomp\n");
            for (Map.Entry<String, Long> e : uncompCount.entrySet()) {
                if (e.getKey() != null) {
                    expUncompGroup.put(e.getKey());
                    expUncompDist.put(e.getKey());
                }
                expUncompGroup.put('\t').put(e.getValue()).put('\t').put(uncompDistComp.get(e.getKey()).size()).put('\n');
                expUncompDist.put('\n');
            }
            final StringSink expCompGroup = new StringSink();
            expCompGroup.put("v_comp\tcount\tsum\n");
            final StringSink expCompDist = new StringSink();
            expCompDist.put("v_comp\n");
            for (Map.Entry<String, long[]> e : compAgg.entrySet()) {
                if (e.getKey() != null) {
                    expCompGroup.put(e.getKey());
                    expCompDist.put(e.getKey());
                }
                expCompGroup.put('\t').put(e.getValue()[0]).put('\t').put(e.getValue()[1]).put('\n');
                expCompDist.put('\n');
            }

            final String dirName = engine.verifyTableName("rp_dict_src").getDirName();
            engine.releaseInactive();
            final Path pqPath;
            try (Stream<Path> files = Files.walk(Path.of(root, dirName))) {
                pqPath = files.filter(p -> p.getFileName().toString().equals(PARQUET_PARTITION_NAME)
                        && p.getParent().getFileName().toString().startsWith("2024-05-01")).findFirst().orElseThrow();
            }
            final String relPath = Path.of(root).relativize(pqPath).toString().replace('\\', '/');
            final String rp = "read_parquet('" + relPath + "')";

            assertBatchWithDict(compiler, context,
                    "SELECT v_uncomp, count(), count(DISTINCT v_comp) FROM " + rp + " GROUP BY v_uncomp ORDER BY v_uncomp", expUncompGroup, true);
            assertBatchWithDict(compiler, context,
                    "SELECT v_comp, count(), sum(k) FROM " + rp + " GROUP BY v_comp ORDER BY v_comp", expCompGroup, true);
            assertBatchWithDict(compiler, context,
                    "SELECT DISTINCT v_uncomp FROM " + rp + " ORDER BY v_uncomp", expUncompDist, true);
            assertBatchWithDict(compiler, context,
                    "SELECT DISTINCT v_comp FROM " + rp + " ORDER BY v_comp", expCompDist, true);
        });
    }

    @Test
    public void testParquetVarcharHashJoinDictProbeCacheParity() throws Exception {
        runParallel((engine, compiler, context) -> {
            // Large multi-row-group Parquet probe table with NULLs, empty strings, UTF-8, and non-key VARCHAR payload.
            engine.execute(
                    """
                            CREATE TABLE jq_probe (
                                k VARCHAR PARQUET(RLE_DICTIONARY, SNAPPY),
                                payload VARCHAR PARQUET(RLE_DICTIONARY, SNAPPY),
                                id LONG,
                                val DOUBLE,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""",
                    context
            );
            for (int day = 1; day <= 2; day++) {
                engine.execute(
                        "INSERT INTO jq_probe "
                                + "SELECT "
                                + "  CASE WHEN x % 19 = 0 THEN NULL "
                                + "       WHEN x % 23 = 0 THEN '' "
                                + "       WHEN x % 29 = 0 THEN 'café_' || (x % 5) "
                                + "       WHEN x % 31 = 0 THEN 'miss_' || (x % 7) "
                                + "       ELSE 'key_' || (x % 40) END, "
                                + "  CASE WHEN x % 17 = 0 THEN NULL ELSE 'pay_' || (x % 13) END, "
                                + "  x + " + (day * 100_000L) + ", "
                                + "  (x % 100)::DOUBLE, "
                                + "  ('2024-07-0" + day + "'::TIMESTAMP + x * 1000L) "
                                + "FROM long_sequence(10_000)",
                        context
                );
            }
            // Add a native partition so mixed Parquet + native partitions are exercised together.
            engine.execute(
                    "INSERT INTO jq_probe VALUES ('key_1', 'pay_native', 999_001, 42.0, '2024-07-03T00:00:00.000000Z'),"
                            + " (NULL, NULL, 999_002, 1.0, '2024-07-03T00:00:01.000000Z'),"
                            + " ('', 'pay_empty', 999_003, 2.0, '2024-07-03T00:00:02.000000Z')",
                    context
            );
            engine.execute("CREATE TABLE jq_probe_native AS (SELECT * FROM jq_probe) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("ALTER TABLE jq_probe CONVERT PARTITION TO PARQUET LIST '2024-07-01', '2024-07-02'", context);

            // Dimension table with matching keys, duplicate keys (multi-match), unmatched build-only keys, NULL, '', UTF-8.
            engine.execute(
                    """
                            CREATE TABLE jq_dim (
                                k VARCHAR PARQUET(RLE_DICTIONARY, SNAPPY),
                                tag VARCHAR,
                                weight LONG,
                                threshold DOUBLE,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""",
                    context
            );
            engine.execute(
                    """
                            INSERT INTO jq_dim
                            SELECT
                                CASE WHEN x = 1 THEN NULL
                                     WHEN x = 2 THEN ''
                                     WHEN x <= 7 THEN 'café_' || ((x - 3) % 5)
                                     WHEN x <= 12 THEN 'build_only_' || x
                                     ELSE 'key_' || ((x - 13) % 30) END,
                                'tag_' || x,
                                x,
                                (x % 50)::DOUBLE,
                                '2024-07-01'::TIMESTAMP + x * 1000L
                            FROM long_sequence(65)""",
                    context
            );
            engine.execute("CREATE TABLE jq_dim_native AS (SELECT * FROM jq_dim) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("ALTER TABLE jq_dim CONVERT PARTITION TO PARQUET LIST '2024-07-01'", context);

            // Independent Java reference for INNER JOIN (with QuestDB null-safe '=' semantics) so no bug in both
            // native and Parquet hash joins can hide.
            final Map<String, long[]> probeStats = new HashMap<>(); // [count, sumVal, nonNullPayloadCount]
            for (int day = 1; day <= 2; day++) {
                for (long x = 1; x <= 10_000; x++) {
                    final String k = x % 19 == 0 ? null
                            : x % 23 == 0 ? ""
                              : x % 29 == 0 ? "café_" + (x % 5)
                                : x % 31 == 0 ? "miss_" + (x % 7)
                                  : "key_" + (x % 40);
                    final long[] st = probeStats.computeIfAbsent(k, _ -> new long[3]);
                    st[0]++;
                    st[1] += (x % 100);
                    if (x % 17 != 0) {
                        st[2]++;
                    }
                }
            }
            for (Object[] extra : new Object[][]{{"key_1", 42L, 1L}, {null, 1L, 0L}, {"", 2L, 1L}}) {
                final long[] st = probeStats.computeIfAbsent((String) extra[0], _ -> new long[3]);
                st[0]++;
                st[1] += (Long) extra[1];
                st[2] += (Long) extra[2];
            }
            final Map<String, long[]> dimStats = new HashMap<>(); // [count, sumWeight]
            for (long x = 1; x <= 65; x++) {
                final String k = x == 1 ? null
                        : x == 2 ? ""
                          : x <= 7 ? "café_" + ((x - 3) % 5)
                            : x <= 12 ? "build_only_" + x
                              : "key_" + ((x - 13) % 30);
                final long[] st = dimStats.computeIfAbsent(k, _ -> new long[2]);
                st[0]++;
                st[1] += x;
            }
            final Map<String, String> javaInnerRows = new TreeMap<>(NULLS_FIRST_STR);
            for (Map.Entry<String, long[]> pe : probeStats.entrySet()) {
                final long[] ds = dimStats.get(pe.getKey());
                if (ds != null) {
                    final long[] ps = pe.getValue();
                    final long joinCnt = ps[0] * ds[0];
                    final double sumVal = (double) (ps[1] * ds[0]);
                    final long sumWeight = ps[0] * ds[1];
                    final long payCnt = ps[2] * ds[0];
                    final StringSink row = new StringSink();
                    row.put(joinCnt).put('\t').put(sumVal).put('\t').put(sumWeight).put('\t').put(payCnt);
                    javaInnerRows.put(pe.getKey(), row.toString());
                }
            }
            final StringSink expectedInner = new StringSink();
            expectedInner.put("k\tcount\tsum\tsum1\tcount1\n");
            for (Map.Entry<String, String> e : javaInnerRows.entrySet()) {
                if (e.getKey() != null) {
                    expectedInner.put(e.getKey());
                }
                expectedInner.put('\t').put(e.getValue()).put('\n');
            }

            // INNER JOIN (aggregating to keep result compact while checking every joined row & payload).
            final String innerSql = "SELECT p.k, count(), sum(p.val), sum(d.weight), count(p.payload) "
                    + "FROM jq_probe p INNER JOIN jq_dim d ON p.k = d.k "
                    + "GROUP BY p.k ORDER BY p.k";
            final String innerNativeOut = printBatchNativeBaseline(compiler, context, toNativeJoinTables(innerSql));
            TestUtils.assertEquals("Java reference for INNER JOIN", expectedInner, innerNativeOut);
            assertBatchWithDict(compiler, context, innerSql, innerNativeOut, true);

            // LEFT JOIN (NULL-extended unmatched rows, including NULL and '' keys).
            final String leftSql = "SELECT p.k, count(), count(d.tag), sum(d.weight) "
                    + "FROM jq_probe p LEFT JOIN jq_dim d ON p.k = d.k "
                    + "GROUP BY p.k ORDER BY p.k";
            assertBatchWithDict(compiler, context, leftSql,
                    printBatchNativeBaseline(compiler, context, toNativeJoinTables(leftSql)), true);

            // RIGHT JOIN (build-only unmatched keys preserved).
            final String rightSql = "SELECT d.k, count(), count(p.id), sum(p.val) "
                    + "FROM jq_probe p RIGHT JOIN jq_dim d ON p.k = d.k "
                    + "GROUP BY d.k ORDER BY d.k";
            assertBatchWithDict(compiler, context, rightSql,
                    printBatchNativeBaseline(compiler, context, toNativeJoinTables(rightSql)), true);

            // FULL OUTER JOIN (both probe-only and build-only unmatched rows preserved).
            final String fullSql = "SELECT coalesce(p.k, d.k) AS ck, count(), count(p.id), count(d.weight) "
                    + "FROM jq_probe p FULL OUTER JOIN jq_dim d ON p.k = d.k "
                    + "GROUP BY ck ORDER BY ck";
            assertBatchWithDict(compiler, context, fullSql,
                    printBatchNativeBaseline(compiler, context, toNativeJoinTables(fullSql)), true);

            // SEMI JOIN (WHERE EXISTS ...; compare Batch Parquet Hash Semi Join against equivalent native distinct INNER JOIN).
            assertBatchWithDict(
                    compiler,
                    context,
                    "SELECT p.k, count(), sum(p.val) FROM jq_probe p "
                            + "WHERE EXISTS (SELECT 1 FROM jq_dim d WHERE d.k = p.k AND d.weight > 10) "
                            + "GROUP BY p.k ORDER BY p.k",
                    printBatchNativeBaseline(
                            compiler,
                            context,
                            "SELECT p.k, count(), sum(p.val) FROM jq_probe_native p "
                                    + "INNER JOIN (SELECT DISTINCT k FROM jq_dim_native WHERE weight > 10) d ON p.k = d.k "
                                    + "GROUP BY p.k ORDER BY p.k"
                    ),
                    true
            );
            // ANTI JOIN (WHERE NOT EXISTS ...; includes NULL key matching QuestDB's null-safe =).
            assertBatchWithDict(
                    compiler,
                    context,
                    "SELECT p.k, count(), sum(p.val) FROM jq_probe p "
                            + "WHERE NOT EXISTS (SELECT 1 FROM jq_dim d WHERE d.k = p.k AND d.weight <= 30) "
                            + "GROUP BY p.k ORDER BY p.k",
                    printBatchNativeBaseline(
                            compiler,
                            context,
                            "SELECT p.k, count(), sum(p.val) FROM jq_probe_native p "
                                    + "LEFT JOIN (SELECT DISTINCT k, 1 AS matched FROM jq_dim_native WHERE weight <= 30) d ON p.k = d.k "
                                    + "WHERE d.matched IS NULL "
                                    + "GROUP BY p.k ORDER BY p.k"
                    ),
                    true
            );
            // ANTI JOIN excluding NULL from build side (verifies NULL probe rows survive ANTI JOIN cleanly under LAYOUT_DICT).
            assertBatchWithDict(
                    compiler,
                    context,
                    "SELECT p.k, count(), sum(p.val) FROM jq_probe p "
                            + "WHERE NOT EXISTS (SELECT 1 FROM jq_dim d WHERE d.k = p.k AND d.k IS NOT NULL AND d.weight <= 30) "
                            + "GROUP BY p.k ORDER BY p.k",
                    printBatchNativeBaseline(
                            compiler,
                            context,
                            "SELECT p.k, count(), sum(p.val) FROM jq_probe_native p "
                                    + "LEFT JOIN (SELECT DISTINCT k, 1 AS matched FROM jq_dim_native WHERE k IS NOT NULL AND weight <= 30) d ON p.k = d.k "
                                    + "WHERE d.matched IS NULL "
                                    + "GROUP BY p.k ORDER BY p.k"
                    ),
                    true
            );
            // Non-equi residual predicate + pass-through FilterPlan and ProjectPlan on probe side.
            final String residualSql = "SELECT sub.k, count(), sum(sub.val), sum(d.weight) "
                    + "FROM (SELECT k, payload, val FROM jq_probe WHERE val >= 10) sub "
                    + "LEFT JOIN jq_dim d ON sub.k = d.k AND sub.val > d.threshold "
                    + "GROUP BY sub.k ORDER BY sub.k";
            assertBatchWithDict(compiler, context, residualSql,
                    printBatchNativeBaseline(compiler, context, toNativeJoinTables(residualSql)), true);

            // Non-key VARCHAR payload returned directly without GROUP BY (verify LAYOUT_DICT + payload materialization).
            final String payloadSql = "SELECT p.id, p.k, p.payload, d.tag "
                    + "FROM jq_probe p INNER JOIN jq_dim d ON p.k = d.k "
                    + "ORDER BY p.id, d.tag LIMIT 40";
            assertBatchWithDict(compiler, context, payloadSql,
                    printBatchNativeBaseline(compiler, context, toNativeJoinTables(payloadSql)), true);

            // Highly selective late-materialization filter on probe side (decodes filtered rows cleanly).
            final String selectiveSql = "SELECT p.id, p.k, p.payload, d.tag "
                    + "FROM jq_probe p INNER JOIN jq_dim d ON p.k = d.k "
                    + "WHERE p.id IN (100001, 100019, 100023, 100029, 200001, 999001, 999002, 999003) "
                    + "ORDER BY p.id, d.tag";
            assertBatchWithDict(compiler, context, selectiveSql,
                    printBatchNativeBaseline(compiler, context, toNativeJoinTables(selectiveSql)), false);

            // Single-threaded execution via /*+ parallel(1) */ hint.
            final String p1Sql = "SELECT /*+ parallel(1) */ p.k, count(), sum(d.weight) "
                    + "FROM jq_probe p INNER JOIN jq_dim d ON p.k = d.k "
                    + "GROUP BY p.k ORDER BY p.k";
            assertBatchWithDict(compiler, context, p1Sql,
                    printBatchNativeBaseline(compiler, context, toNativeJoinTables(p1Sql)), true);

            // Expression on key falls back cleanly (no LAYOUT_DICT required, results still exact).
            final String exprKeySql = "SELECT count(), sum(d.weight) "
                    + "FROM jq_probe p INNER JOIN jq_dim d ON lower(p.k) = lower(d.k)";
            assertBatchWithDict(compiler, context, exprKeySql,
                    printBatchNativeBaseline(compiler, context, toNativeJoinTables(exprKeySql)), false);

            // Cross-type VARCHAR probe joined to STRING build (VARCHAR stays LAYOUT_DICT, STRING cast to VARCHAR on build).
            engine.execute("CREATE TABLE jq_dim_str AS (SELECT k::STRING AS k, weight FROM jq_dim_native)", context);
            final String crossTypeSql = "SELECT p.k, count(), sum(s.weight) "
                    + "FROM jq_probe p INNER JOIN jq_dim_str s ON p.k = s.k "
                    + "GROUP BY p.k ORDER BY p.k";
            assertBatchWithDict(compiler, context, crossTypeSql,
                    printBatchNativeBaseline(compiler, context, toNativeJoinTables(crossTypeSql)), true);

            // BuildSide.SMALLER runtime swap: small Parquet table on LEFT, large Parquet table on RIGHT (probed via LAYOUT_DICT).
            final String swappedSql = "SELECT d.k, count(), sum(p.val), sum(d.weight) "
                    + "FROM jq_dim d INNER JOIN jq_probe p ON d.k = p.k "
                    + "GROUP BY d.k ORDER BY d.k";
            assertBatchWithDict(compiler, context, swappedSql,
                    printBatchNativeBaseline(compiler, context, toNativeJoinTables(swappedSql)), true);

            // Residual predicate referencing the LAYOUT_DICT join key itself (ON p.k = d.k AND length(p.k) > 4).
            final String residualKeySql = "SELECT p.k, count(), sum(d.weight) "
                    + "FROM jq_probe p INNER JOIN jq_dim d ON p.k = d.k AND length(p.k) > 4 "
                    + "GROUP BY p.k ORDER BY p.k";
            assertBatchWithDict(compiler, context, residualKeySql,
                    printBatchNativeBaseline(compiler, context, toNativeJoinTables(residualKeySql)), true);

            // Direct ORDER BY p.k on the LAYOUT_DICT join key without GROUP BY.
            final String directOrderSql = "SELECT p.id, p.k, d.tag "
                    + "FROM jq_probe p INNER JOIN jq_dim d ON p.k = d.k "
                    + "ORDER BY p.k, p.id, d.tag LIMIT 50";
            assertBatchWithDict(compiler, context, directOrderSql,
                    printBatchNativeBaseline(compiler, context, toNativeJoinTables(directOrderSql)), true);

            // Multi-way join where the LAYOUT_DICT key passes through two join steps.
            engine.execute(
                    """
                            CREATE TABLE jq_dim2 (
                                k VARCHAR PARQUET(RLE_DICTIONARY, SNAPPY),
                                w2 LONG,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""",
                    context
            );
            engine.execute(
                    """
                            INSERT INTO jq_dim2
                            SELECT
                                CASE WHEN x = 1 THEN NULL
                                     WHEN x = 2 THEN ''
                                     WHEN x <= 7 THEN 'café_' || ((x - 3) % 5)
                                     ELSE 'key_' || ((x - 8) % 25) END,
                                x * 10L,
                                '2024-07-01'::TIMESTAMP + x * 1000L
                            FROM long_sequence(40)""",
                    context
            );
            engine.execute("CREATE TABLE jq_dim2_native AS (SELECT * FROM jq_dim2) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("ALTER TABLE jq_dim2 CONVERT PARTITION TO PARQUET LIST '2024-07-01'", context);
            final String multiWaySql = "SELECT p.k, count(), sum(d1.weight), sum(d2.w2) "
                    + "FROM jq_probe p "
                    + "INNER JOIN jq_dim d1 ON p.k = d1.k "
                    + "INNER JOIN jq_dim2 d2 ON p.k = d2.k "
                    + "GROUP BY p.k ORDER BY p.k";
            assertBatchWithDict(compiler, context, multiWaySql,
                    printBatchNativeBaseline(compiler, context, toNativeJoinTables(multiWaySql)), true);
        });
    }

    private static void accumulateMixedRow(
            String v,
            String vp,
            long k,
            String va,
            Map<String, long[]> byV,
            Map<String, Long> byVPlain,
            Map<String, Long> byVAddedCount,
            Map<String, Set<String>> byVAddedDistinctV,
            Set<String> distinctNonNullV
    ) {
        final long[] st = byV.computeIfAbsent(v, _ -> new long[2]);
        st[0]++;
        st[1] += k;
        if (v != null) {
            distinctNonNullV.add(v);
        }
        byVPlain.merge(vp, 1L, Long::sum);
        byVAddedCount.merge(va, 1L, Long::sum);
        final Set<String> set = byVAddedDistinctV.computeIfAbsent(va, _ -> new HashSet<>());
        if (v != null) {
            set.add(v);
        }
    }

    private static PlanAnalysis assertBatchWithDict(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            CharSequence expected,
            boolean isDictExpected
    ) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (
                BatchMetrics metrics = BatchMetrics.open();
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            final StringSink pass1 = new StringSink();
            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, pass1);

            if (isDictExpected) {
                Assert.assertTrue(
                        "Expected LAYOUT_DICT activation for query: " + sql + " (got dictEncodedColumns=0)",
                        metrics.get(PlanAnalysis.Metric.DICT_ENCODED_COLUMNS) > 0
                );
            }

            // Verify toTop() re-read produces identical output!
            cursor.toTop();
            final StringSink pass2 = new StringSink();
            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, pass2);
            return metrics.metrics();
        } catch (AssertionError e) {
            throw new AssertionError(sql, e);
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static String printBatchNativeBaseline(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (BatchMetrics metrics = BatchMetrics.open()) {
            final StringSink out = new StringSink();
            TestUtils.printSql(compiler, context, sql, out);
            Assert.assertEquals("native baseline must not use LAYOUT_DICT: " + sql,
                    0L, metrics.get(PlanAnalysis.Metric.DICT_ENCODED_COLUMNS));
            return out.toString();
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static String toNativeJoinTables(String sql) {
        return sql.replace("jq_probe ", "jq_probe_native ")
                .replace("jq_dim2 ", "jq_dim2_native ")
                .replace("jq_dim ", "jq_dim_native ");
    }

    private static TestWorkerPool newPool() {
        return new TestWorkerPool("dict-direct", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
    }

    private void runParallel(CustomisableRunnable runnable) throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(newPool(), runnable, configuration, LOG));
    }
}
