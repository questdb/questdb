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
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchRecord;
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
import java.util.List;
import java.util.stream.Stream;

import static io.questdb.cairo.TableUtils.PARQUET_PARTITION_NAME;

/**
 * End-to-end integration tests for P4 Parquet dictionary-code direct execution ({@code LAYOUT_DICT = 9})
 * across {@code mmap}, {@code io}, and {@code direct_io}.
 */
@RunWith(Parameterized.class)
public class ParquetDictDirectExecTest extends AbstractCairoTest {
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
            final String distinctSql = "SELECT DISTINCT v FROM dict_drop";
            final StringSink expected = new StringSink();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.LEGACY);
            TestUtils.printSql(compiler, context, "SELECT DISTINCT v FROM dict_drop ORDER BY v", expected);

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
                rows.sort(Comparator.nullsFirst(Comparator.naturalOrder()));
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
                    assertMatchesLegacyWithDict(compiler, context, groupSql, true);
                } catch (CairoException e) {
                    Assert.assertTrue("expected OOM under tight memory limit, got: " + e.getMessage(), e.isOutOfMemory());
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }

            // Recovery check: subsequent query runs cleanly and matches LEGACY.
            assertMatchesLegacyWithDict(
                    compiler,
                    context,
                    "SELECT v, count(), count(DISTINCT v2) FROM dict_drop GROUP BY v ORDER BY v",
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
            engine.execute("ALTER TABLE dict_exec CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'", context);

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

            for (String sql : queries) {
                assertMatchesLegacyWithDict(compiler, context, sql, true);
            }

            // Downstream SlotValue / NativeCursorReader.Texts consumer over DISTINCT LAYOUT_DICT subquery
            assertMatchesLegacyWithDict(
                    compiler,
                    context,
                    "SELECT k, v FROM dict_exec WHERE v::SYMBOL IN (SELECT DISTINCT v FROM dict_exec WHERE k < 5_000) AND k < 500 ORDER BY k",
                    false
            );
            assertMatchesLegacyWithDict(
                    compiler,
                    context,
                    "SELECT count() FROM dict_exec WHERE v::SYMBOL IN (SELECT DISTINCT v FROM dict_exec)",
                    false
            );

            // Sparse late-materialization and sparse dictionary-filtered queries copy VARCHAR rows
            // to avoid pinning large pages on sparse windows; verify exact LEGACY parity on both.
            assertMatchesLegacyWithDict(
                    compiler,
                    context,
                    "SELECT v, count() FROM dict_exec WHERE k % 17 = 0 GROUP BY v ORDER BY v",
                    false
            );
            assertMatchesLegacyWithDict(
                    compiler,
                    context,
                    "SELECT v, v2, count() FROM dict_exec WHERE (k % 500 = 0 OR k % 500 = 1) AND (v IS NULL OR length(v) >= 0) AND (v2 IS NULL OR length(v2) >= 0) GROUP BY v, v2 ORDER BY v, v2",
                    false
            );
            assertMatchesLegacyWithDict(
                    compiler,
                    context,
                    "SELECT v, count() FROM dict_exec WHERE v LIKE 'grp_1%' GROUP BY v ORDER BY v",
                    false
            );

            // Also verify non-dict-eligible plain SELECT (no GROUP BY / DISTINCT / COUNT(DISTINCT))
            // does NOT activate LAYOUT_DICT and still matches LEGACY.
            final PlanAnalysis plainMetrics = assertMatchesLegacyWithDict(
                    compiler,
                    context,
                    "SELECT v, v2, k FROM dict_exec WHERE k <= 200 ORDER BY k",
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

                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    // `v`: dict on Day 1, PLAIN fallback on Day 2, native on Day 3 -> exact parity + dict activated on Day 1!
                    assertMatchesLegacyWithDict(compiler, sqlExecutionContext,
                            "SELECT v, count(), sum(k) FROM " + tbl + " GROUP BY v ORDER BY v", true);
                    assertMatchesLegacyWithDict(compiler, sqlExecutionContext,
                            "SELECT DISTINCT v FROM " + tbl + " ORDER BY v", true);
                    assertMatchesLegacyWithDict(compiler, sqlExecutionContext,
                            "SELECT count(DISTINCT v) FROM " + tbl, true);

                    // `v_plain`: PLAIN on all Parquet partitions -> seamless fallback (dictEncodedColumns == 0) + exact parity!
                    final PlanAnalysis plainEv = assertMatchesLegacyWithDict(compiler, sqlExecutionContext,
                            "SELECT v_plain, count() FROM " + tbl + " GROUP BY v_plain ORDER BY v_plain", false);
                    Assert.assertEquals("PLAIN-only VARCHAR column must fall back to VARCHAR_SLICE", 0L,
                            plainEv.getMetric(PlanAnalysis.Metric.DICT_ENCODED_COLUMNS));

                    // `v_added`: absent in Day 1, RLE_DICTIONARY in Day 2, native in Day 3 -> exact parity + dict activated on Day 2!
                    assertMatchesLegacyWithDict(compiler, sqlExecutionContext,
                            "SELECT v_added, count(), count(DISTINCT v) FROM " + tbl + " GROUP BY v_added ORDER BY v_added", true);
                    assertMatchesLegacyWithDict(compiler, sqlExecutionContext,
                            "SELECT DISTINCT v_added FROM " + tbl + " ORDER BY v_added", true);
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

            // All-NULL dictionary column: exact parity across GROUP BY, DISTINCT, and COUNT(DISTINCT).
            assertMatchesLegacyWithDict(compiler, context, "SELECT v_all_null, count(), sum(k) FROM dict_edge GROUP BY v_all_null", false);
            assertMatchesLegacyWithDict(compiler, context, "SELECT DISTINCT v_all_null FROM dict_edge", false);
            assertMatchesLegacyWithDict(compiler, context, "SELECT count(DISTINCT v_all_null) FROM dict_edge", false);

            // Single-entry (bit_width == 0) nullable and required dictionary columns MUST activate LAYOUT_DICT.
            assertMatchesLegacyWithDict(compiler, context, "SELECT v_single_null, count(), sum(k) FROM dict_edge GROUP BY v_single_null ORDER BY v_single_null", true);
            assertMatchesLegacyWithDict(compiler, context, "SELECT DISTINCT v_single_null FROM dict_edge ORDER BY v_single_null", true);
            assertMatchesLegacyWithDict(compiler, context, "SELECT count(DISTINCT v_single_null) FROM dict_edge", true);
            assertMatchesLegacyWithDict(compiler, context, "SELECT v_single_req, count(), sum(k) FROM dict_edge GROUP BY v_single_req ORDER BY v_single_req", true);
            assertMatchesLegacyWithDict(compiler, context, "SELECT DISTINCT v_single_req FROM dict_edge ORDER BY v_single_req", true);
            assertMatchesLegacyWithDict(compiler, context, "SELECT count(DISTINCT v_single_req) FROM dict_edge", true);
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
            context.setQueryEngine(QueryEngine.LEGACY);
            try (RecordCursorFactory pfFactory = compiler.compile("SELECT * FROM rp_dict_src WHERE ts IN '2024-05-01'", context).getRecordCursorFactory();
                 PageFrameCursor pfc = pfFactory.getPageFrameCursor(context, PartitionFrameCursorFactory.ORDER_ASC);
                 DirectIntList cols = new DirectIntList(4, MemoryTag.NATIVE_DEFAULT);
                 DirectLongList dictWords = new DirectLongList(1, MemoryTag.NATIVE_DEFAULT);
                 RowGroupBuffers ownedBufs = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                 RowGroupBuffers borrowBufs = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                 ParquetDecodeProgress ownedProgress = new ParquetDecodeProgress();
                 ParquetDecodeProgress borrowProgress = new ParquetDecodeProgress();
                 BatchView batchView = new BatchView(1);
                 BatchRecord batchRecord = new BatchRecord()) {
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
            }

            // 2. End-to-end external read_parquet() with both uncompressed and compressed dict columns.
            final String dirName = engine.verifyTableName("rp_dict_src").getDirName();
            engine.releaseInactive();
            final Path pqPath;
            try (Stream<Path> files = Files.walk(Path.of(root, dirName))) {
                pqPath = files.filter(p -> p.getFileName().toString().equals(PARQUET_PARTITION_NAME)
                        && p.getParent().getFileName().toString().startsWith("2024-05-01")).findFirst().orElseThrow();
            }
            final String relPath = Path.of(root).relativize(pqPath).toString().replace('\\', '/');
            final String rp = "read_parquet('" + relPath + "')";

            assertMatchesLegacyWithDict(compiler, context,
                    "SELECT v_uncomp, count(), count(DISTINCT v_comp) FROM " + rp + " GROUP BY v_uncomp ORDER BY v_uncomp", true);
            assertMatchesLegacyWithDict(compiler, context,
                    "SELECT v_comp, count(), sum(k) FROM " + rp + " GROUP BY v_comp ORDER BY v_comp", true);
            assertMatchesLegacyWithDict(compiler, context,
                    "SELECT DISTINCT v_uncomp FROM " + rp + " ORDER BY v_uncomp", true);
            assertMatchesLegacyWithDict(compiler, context,
                    "SELECT DISTINCT v_comp FROM " + rp + " ORDER BY v_comp", true);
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
            engine.execute("ALTER TABLE jq_dim CONVERT PARTITION TO PARQUET LIST '2024-07-01'", context);

            // INNER JOIN (aggregating to keep result compact while checking every joined row & payload).
            assertMatchesLegacyWithDict(
                    compiler,
                    context,
                    "SELECT p.k, count(), sum(p.val), sum(d.weight), count(p.payload) "
                            + "FROM jq_probe p INNER JOIN jq_dim d ON p.k = d.k "
                            + "GROUP BY p.k ORDER BY p.k",
                    true
            );
            // LEFT JOIN (NULL-extended unmatched rows, including NULL and '' keys).
            assertMatchesLegacyWithDict(
                    compiler,
                    context,
                    "SELECT p.k, count(), count(d.tag), sum(d.weight) "
                            + "FROM jq_probe p LEFT JOIN jq_dim d ON p.k = d.k "
                            + "GROUP BY p.k ORDER BY p.k",
                    true
            );
            // RIGHT JOIN (build-only unmatched keys preserved).
            assertMatchesLegacyWithDict(
                    compiler,
                    context,
                    "SELECT d.k, count(), count(p.id), sum(p.val) "
                            + "FROM jq_probe p RIGHT JOIN jq_dim d ON p.k = d.k "
                            + "GROUP BY d.k ORDER BY d.k",
                    true
            );
            // FULL OUTER JOIN (both probe-only and build-only unmatched rows preserved).
            assertMatchesLegacyWithDict(
                    compiler,
                    context,
                    "SELECT coalesce(p.k, d.k) AS ck, count(), count(p.id), count(d.weight) "
                            + "FROM jq_probe p FULL OUTER JOIN jq_dim d ON p.k = d.k "
                            + "GROUP BY ck ORDER BY ck",
                    true
            );
            // SEMI JOIN (WHERE EXISTS ...; compare Batch Hash Semi Join against equivalent Legacy distinct INNER JOIN).
            assertMatchesLegacyWithDict(
                    compiler,
                    context,
                    "SELECT p.k, count(), sum(p.val) FROM jq_probe p "
                            + "WHERE EXISTS (SELECT 1 FROM jq_dim d WHERE d.k = p.k AND d.weight > 10) "
                            + "GROUP BY p.k ORDER BY p.k",
                    "SELECT p.k, count(), sum(p.val) FROM jq_probe p "
                            + "INNER JOIN (SELECT DISTINCT k FROM jq_dim WHERE weight > 10) d ON p.k = d.k "
                            + "GROUP BY p.k ORDER BY p.k",
                    true
            );
            // ANTI JOIN (WHERE NOT EXISTS ...; includes NULL key matching QuestDB's null-safe =).
            assertMatchesLegacyWithDict(
                    compiler,
                    context,
                    "SELECT p.k, count(), sum(p.val) FROM jq_probe p "
                            + "WHERE NOT EXISTS (SELECT 1 FROM jq_dim d WHERE d.k = p.k AND d.weight <= 30) "
                            + "GROUP BY p.k ORDER BY p.k",
                    "SELECT p.k, count(), sum(p.val) FROM jq_probe p "
                            + "LEFT JOIN (SELECT DISTINCT k, 1 AS matched FROM jq_dim WHERE weight <= 30) d ON p.k = d.k "
                            + "WHERE d.matched IS NULL "
                            + "GROUP BY p.k ORDER BY p.k",
                    true
            );
            // ANTI JOIN excluding NULL from build side (verifies NULL probe rows survive ANTI JOIN cleanly under LAYOUT_DICT).
            assertMatchesLegacyWithDict(
                    compiler,
                    context,
                    "SELECT p.k, count(), sum(p.val) FROM jq_probe p "
                            + "WHERE NOT EXISTS (SELECT 1 FROM jq_dim d WHERE d.k = p.k AND d.k IS NOT NULL AND d.weight <= 30) "
                            + "GROUP BY p.k ORDER BY p.k",
                    "SELECT p.k, count(), sum(p.val) FROM jq_probe p "
                            + "LEFT JOIN (SELECT DISTINCT k, 1 AS matched FROM jq_dim WHERE k IS NOT NULL AND weight <= 30) d ON p.k = d.k "
                            + "WHERE d.matched IS NULL "
                            + "GROUP BY p.k ORDER BY p.k",
                    true
            );
            // Non-equi residual predicate + pass-through FilterPlan and ProjectPlan on probe side.
            assertMatchesLegacyWithDict(
                    compiler,
                    context,
                    "SELECT sub.k, count(), sum(sub.val), sum(d.weight) "
                            + "FROM (SELECT k, payload, val FROM jq_probe WHERE val >= 10) sub "
                            + "LEFT JOIN jq_dim d ON sub.k = d.k AND sub.val > d.threshold "
                            + "GROUP BY sub.k ORDER BY sub.k",
                    true
            );
            // Non-key VARCHAR payload returned directly without GROUP BY (verify LAYOUT_DICT + payload materialization).
            assertMatchesLegacyWithDict(
                    compiler,
                    context,
                    "SELECT p.id, p.k, p.payload, d.tag "
                            + "FROM jq_probe p INNER JOIN jq_dim d ON p.k = d.k "
                            + "ORDER BY p.id, d.tag LIMIT 40",
                    true
            );
            // Highly selective late-materialization filter on probe side (decodes filtered rows cleanly).
            assertMatchesLegacyWithDict(
                    compiler,
                    context,
                    "SELECT p.id, p.k, p.payload, d.tag "
                            + "FROM jq_probe p INNER JOIN jq_dim d ON p.k = d.k "
                            + "WHERE p.id IN (100001, 100019, 100023, 100029, 200001, 999001, 999002, 999003) "
                            + "ORDER BY p.id, d.tag",
                    false
            );
            // Single-threaded execution via /*+ parallel(1) */ hint.
            assertMatchesLegacyWithDict(
                    compiler,
                    context,
                    "SELECT /*+ parallel(1) */ p.k, count(), sum(d.weight) "
                            + "FROM jq_probe p INNER JOIN jq_dim d ON p.k = d.k "
                            + "GROUP BY p.k ORDER BY p.k",
                    true
            );
            // Expression on key falls back cleanly (no LAYOUT_DICT required, results still exact).
            assertMatchesLegacyWithDict(
                    compiler,
                    context,
                    "SELECT count(), sum(d.weight) "
                            + "FROM jq_probe p INNER JOIN jq_dim d ON lower(p.k) = lower(d.k)",
                    false
            );
            // Cross-type VARCHAR probe joined to STRING build (VARCHAR stays LAYOUT_DICT, STRING cast to VARCHAR on build).
            engine.execute("CREATE TABLE jq_dim_str AS (SELECT k::STRING AS k, weight FROM jq_dim)", context);
            assertMatchesLegacyWithDict(
                    compiler,
                    context,
                    "SELECT p.k, count(), sum(s.weight) "
                            + "FROM jq_probe p INNER JOIN jq_dim_str s ON p.k = s.k "
                            + "GROUP BY p.k ORDER BY p.k",
                    true
            );
            // BuildSide.SMALLER runtime swap: small Parquet table on LEFT, large Parquet table on RIGHT (probed via LAYOUT_DICT).
            assertMatchesLegacyWithDict(
                    compiler,
                    context,
                    "SELECT d.k, count(), sum(p.val), sum(d.weight) "
                            + "FROM jq_dim d INNER JOIN jq_probe p ON d.k = p.k "
                            + "GROUP BY d.k ORDER BY d.k",
                    true
            );
            // Residual predicate referencing the LAYOUT_DICT join key itself (ON p.k = d.k AND length(p.k) > 4).
            assertMatchesLegacyWithDict(
                    compiler,
                    context,
                    "SELECT p.k, count(), sum(d.weight) "
                            + "FROM jq_probe p INNER JOIN jq_dim d ON p.k = d.k AND length(p.k) > 4 "
                            + "GROUP BY p.k ORDER BY p.k",
                    true
            );
            // Direct ORDER BY p.k on the LAYOUT_DICT join key without GROUP BY.
            assertMatchesLegacyWithDict(
                    compiler,
                    context,
                    "SELECT p.id, p.k, d.tag "
                            + "FROM jq_probe p INNER JOIN jq_dim d ON p.k = d.k "
                            + "ORDER BY p.k, p.id, d.tag LIMIT 50",
                    true
            );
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
            engine.execute("ALTER TABLE jq_dim2 CONVERT PARTITION TO PARQUET LIST '2024-07-01'", context);
            assertMatchesLegacyWithDict(
                    compiler,
                    context,
                    "SELECT p.k, count(), sum(d1.weight), sum(d2.w2) "
                            + "FROM jq_probe p "
                            + "INNER JOIN jq_dim d1 ON p.k = d1.k "
                            + "INNER JOIN jq_dim2 d2 ON p.k = d2.k "
                            + "GROUP BY p.k ORDER BY p.k",
                    true
            );
        });
    }

    private static PlanAnalysis assertMatchesLegacyWithDict(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            boolean isDictExpected
    ) throws Exception {
        return assertMatchesLegacyWithDict(compiler, context, sql, sql, isDictExpected);
    }

    private static PlanAnalysis assertMatchesLegacyWithDict(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String batchSql,
            String legacySql,
            boolean isDictExpected
    ) throws Exception {
        final StringSink expected = new StringSink();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.LEGACY);
        TestUtils.printSql(compiler, context, legacySql, expected);

        context.setQueryEngine(QueryEngine.BATCH);
        try (
                BatchMetrics metrics = BatchMetrics.open();
                RecordCursorFactory factory = compiler.compile(batchSql, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            final StringSink pass1 = new StringSink();
            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, pass1);

            if (isDictExpected) {
                Assert.assertTrue(
                        "Expected LAYOUT_DICT activation for query: " + batchSql + " (got dictEncodedColumns=0)",
                        metrics.get(PlanAnalysis.Metric.DICT_ENCODED_COLUMNS) > 0
                );
            }

            // Verify toTop() re-read produces identical output!
            cursor.toTop();
            final StringSink pass2 = new StringSink();
            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, pass2);
            return metrics.metrics();
        } catch (AssertionError e) {
            throw new AssertionError(batchSql, e);
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static TestWorkerPool newPool() {
        return new TestWorkerPool("dict-direct", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
    }

    private void runParallel(CustomisableRunnable runnable) throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(newPool(), runnable, configuration, LOG));
    }
}
