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

package io.questdb.test.griffin;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.QueryProgress;
import io.questdb.griffin.engine.StaleViewCheckFactory;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.join.HashJoinPayloadSource;
import io.questdb.griffin.engine.table.AsyncFilterContext;
import io.questdb.griffin.engine.table.AsyncHashJoinGroupByRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncHashJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.ExtraNullColumnCursorFactory;
import io.questdb.griffin.engine.table.HashJoinBuildFrames;
import io.questdb.griffin.engine.table.HashJoinBuildStage;
import io.questdb.griffin.engine.table.HashJoinInput;
import io.questdb.griffin.engine.table.RuntimeConstGateRecordCursorFactory;
import io.questdb.griffin.engine.table.SelectedRecordCursorFactory;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Files;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicBoolean;

import static io.questdb.test.griffin.ParallelHashJoinTestUtils.*;

/**
 * Joins whose probe tasks would read a STRING, VARCHAR, BINARY or ARRAY payload column of a build
 * that reads Parquet frames, a table with Parquet partitions or {@code read_parquet()}, keep the
 * ordinary plan: a probe slot's reader decodes such a payload through its share of the Parquet
 * decode budget, which the payload outgrows, and the payload copy holds fixed-size columns alone. A
 * later join of a stack wraps the operator of the joins before it as an ordinary join. The tasks
 * read such columns for an ON residual or a post-join WHERE over them, and, once an execution swaps
 * the first join's inputs, for a later join's keys and filters over the left input's columns, which
 * the first stage then holds. The same shapes over native builds, over fixed-size Parquet payload
 * columns, or reading the left input's columns from the probe scan, run the operator. Every result
 * equals the ordinary plan's, in order.
 */
public class AsyncHashJoinParquetVarSizeTest extends AbstractCairoTest {
    // A predicate over each var-size payload type of d and a column of t, so that no conjunct reads
    // the build alone, and one over a fixed-size column.
    private static final String[] FIXED_SIZE_PREDICATES = {"d.w > t.v", "d.dts > t.ts"};
    private static final String[] VAR_SIZE_PREDICATES = {
            "length(d.str) > t.v % 4",
            "d.vc <> t.note",
            "length(d.bin) <> t.v % 3",
            "d.arr[1] <> t.v % 5",
    };

    @Override
    @Before
    public void setUp() {
        super.setUp();
        // read_parquet() reads files under the input root.
        inputRoot = root;
        sqlExecutionContext.setParallelHashJoinEnabled(true);
    }

    @After
    public void restorePageFrameSizes() {
        sqlExecutionContext.restoreToDefaultPageFrameSizes();
        sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
        TestLatchedCounterFunctionFactory.reset(null);
    }

    @Test
    public void testFiltersOverVarSizeParquetPayloads() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            sqlExecutionContext.changePageFrameSizes(5, 5);
            for (String build : new String[]{"dn", "dp", "read_parquet('d.parquet')"}) {
                final boolean isParquet = !build.equals("dn");
                for (String predicate : VAR_SIZE_PREDICATES) {
                    for (String sql : new String[]{
                            "SELECT t.v, d.w FROM t LEFT JOIN " + build + " d ON t.k = d.k AND " + predicate,
                            "SELECT t.v, d.w, d.vc FROM t LEFT JOIN " + build + " d ON t.k = d.k WHERE " + predicate,
                    }) {
                        if (isParquet) {
                            assertOrdinaryPlan(sql, sqlExecutionContext);
                        } else {
                            assertParallelHashJoin(sql, sqlExecutionContext);
                        }
                    }
                }
                // The consumer alone reads the var-size payload, and the filters read fixed-size columns.
                for (String predicate : FIXED_SIZE_PREDICATES) {
                    assertParallelHashJoin("SELECT t.v, d.w, d.str, d.vc, d.bin, d.arr FROM t LEFT JOIN " + build + " d ON t.k = d.k AND " + predicate, sqlExecutionContext);
                    assertParallelHashJoin("SELECT t.v, d.str, d.vc FROM t LEFT JOIN " + build + " d ON t.k = d.k WHERE " + predicate, sqlExecutionContext);
                }
                // A filter over the probe's own var-size column reads the probe scan.
                assertParallelHashJoin("SELECT t.v, d.vc FROM t LEFT JOIN " + build + " d ON t.k = d.k AND length(t.note) > d.w % 5", sqlExecutionContext);
            }
            // An INNER join's post-join WHERE.
            assertOrdinaryPlan("SELECT t.v, d.w FROM t JOIN dp d ON t.k = d.k WHERE d.vc <> t.note", sqlExecutionContext);
            assertParallelHashJoin("SELECT t.v, d.w FROM t JOIN dn d ON t.k = d.k WHERE d.vc <> t.note", sqlExecutionContext);
            assertParallelHashJoin("SELECT t.v, d.vc FROM t JOIN dp d ON t.k = d.k WHERE d.w <> t.v", sqlExecutionContext);
        });
    }

    @Test
    public void testLaterJoinOverEarlierParquetPayload() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            sqlExecutionContext.changePageFrameSizes(5, 5);
            for (String build : new String[]{"dn", "dp", "read_parquet('d.parquet')"}) {
                final int stageCount = build.equals("dn") ? 2 : 1;
                // The later join's residual and post-join WHERE read the first join's var-size payload.
                assertLaterJoin("SELECT t.v, d.w, e.w ew FROM t LEFT JOIN " + build + " d ON t.k = d.k "
                        + "LEFT JOIN dn e ON t.lk = e.k AND length(d.vc) < e.w + t.v", stageCount);
                assertLaterJoin("SELECT t.v, d.w, e.w ew FROM t LEFT JOIN " + build + " d ON t.k = d.k "
                        + "LEFT JOIN dn e ON t.lk = e.k WHERE length(d.str) > e.w % 7", stageCount);
                assertLaterJoin("SELECT t.v, d.w, e.w ew FROM t LEFT JOIN " + build + " d ON t.k = d.k "
                        + "JOIN dn e ON t.lk = e.k WHERE d.arr[1] <> e.w % 3", stageCount);
                // Over the first join's fixed-size payload, every join runs in the operator.
                assertLaterJoin("SELECT t.v, d.w, d.vc, e.w ew FROM t LEFT JOIN " + build + " d ON t.k = d.k "
                        + "LEFT JOIN dn e ON t.lk = e.k AND d.w < e.w + t.v", 2);
            }
            // The later join's own var-size Parquet payload keeps it out of the operator, and the first
            // join's runs in it.
            assertLaterJoin("SELECT t.v, d.w, e.w ew FROM t LEFT JOIN dn d ON t.k = d.k "
                    + "LEFT JOIN dp e ON t.lk = e.k AND length(e.bin) <> t.v % 3", 1);
        });
    }

    @Test
    public void testLiveViewBuild() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE base (ts TIMESTAMP, k INT, vc VARCHAR, y DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS SELECT ts, k, vc, y, " +
                    "sum(y) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 10 PRECEDING AND CURRENT ROW) sy FROM base");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base VALUES ('2024-01-01T00:00:00.000000Z', 1, 'n1', 1.0), ('2024-01-01T00:00:30.000000Z', 2, 'n2', 2.0), " +
                        "('2024-01-01T00:01:00.000000Z', 1, NULL, 3.0), ('2024-01-01T00:01:30.000000Z', 3, '', 4.0)");
                drainWalQueue();
                //noinspection StatementWithEmptyBody
                for (int i = 0; i < 64 && job.run(); i++) {
                }
                drainWalQueue();
            }
            // A live view's scan reads no Parquet frame, so the probe tasks read its VARCHAR where it
            // lives.
            assertParallelHashJoin("SELECT t.v, lv.y FROM t LEFT JOIN lv ON t.k = lv.k AND lv.vc <> t.note", sqlExecutionContext);
            assertParallelHashJoin("SELECT t.v, lv.y FROM t LEFT JOIN lv ON t.k = lv.k WHERE lv.vc = t.note", sqlExecutionContext);
        });
    }

    @Test
    public void testWrappedLiveViewBuild() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE base (ts TIMESTAMP, k INT, vc VARCHAR, y DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS SELECT ts, k, vc, y, " +
                    "sum(y) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 10 PRECEDING AND CURRENT ROW) sy FROM base");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base VALUES ('2024-01-01T00:00:00.000000Z', 1, 'n1', 1.0), ('2024-01-01T00:00:30.000000Z', 2, 'n2', 2.0), " +
                        "('2024-01-01T00:01:00.000000Z', 1, NULL, 3.0), ('2024-01-01T00:01:30.000000Z', 3, '', 4.0)");
                drainWalQueue();
                //noinspection StatementWithEmptyBody
                for (int i = 0; i < 64 && job.run(); i++) {
                }
                drainWalQueue();
            }
            // Wrapped LiveView (Selected over LiveView): getBaseFactory() walk reaches LiveView
            // (null tableToken, null base) and returns false, keeping Async Hash Join.
            assertParallelHashJoinWithWrapper(
                    "SELECT t.v, v.y FROM t LEFT JOIN (SELECT k AS dk, vc, y FROM lv) v ON t.k = v.dk AND v.vc <> t.note",
                    "SelectedRecord",
                    SelectedRecordCursorFactory.class
            );
            assertParallelHashJoinWithWrapper(
                    "SELECT t.v, v.y FROM t LEFT JOIN (SELECT k AS dk, vc, y FROM lv) v ON t.k = v.dk WHERE v.vc = t.note",
                    "SelectedRecord",
                    SelectedRecordCursorFactory.class
            );
        });
    }

    @Test
    public void testWrappedParquetBuildFallbacks() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            sqlExecutionContext.changePageFrameSizes(5, 5);

            // Baseline: an unwrapped scan has no SelectedRecord beneath the outer SELECT projection.
            try (RecordCursorFactory unwrapped = select("SELECT t.v, d.w FROM t LEFT JOIN dp d ON t.k = d.k AND d.vc <> t.note")) {
                final RecordCursorFactory inner = unwrapOuterProjection(unwrapped);
                final String innerPlan = plan(inner, sqlExecutionContext);
                Assert.assertFalse("unwrapped scan unexpectedly had SelectedRecord:\n" + innerPlan, innerPlan.contains("SelectedRecord"));
                Assert.assertEquals(0, findAll(inner, sqlExecutionContext, SelectedRecordCursorFactory.class).size());
            }

            // 1. Column-aliasing subquery over dn, dp, read_parquet('d.parquet'): all 4 var-size
            // types fall back to the ordinary plan for Parquet builds, while fixed-size predicates
            // and probe-only var-size predicates keep Async Hash Join.
            for (String build : new String[]{"dn", "dp", "read_parquet('d.parquet')"}) {
                final boolean isParquet = !build.equals("dn");
                final String aliased = "(SELECT k AS dk, w, str, vc, bin, arr, dts FROM " + build + ") d";
                for (String predicate : VAR_SIZE_PREDICATES) {
                    for (String sql : new String[]{
                            "SELECT t.v, d.w FROM t LEFT JOIN " + aliased + " ON t.k = d.dk AND " + predicate,
                            "SELECT t.v, d.w, d.vc FROM t LEFT JOIN " + aliased + " ON t.k = d.dk WHERE " + predicate,
                    }) {
                        if (isParquet) {
                            assertOrdinaryPlanWithWrapper(sql, "SelectedRecord", SelectedRecordCursorFactory.class);
                        } else {
                            assertParallelHashJoinWithWrapper(sql, "SelectedRecord", SelectedRecordCursorFactory.class);
                        }
                    }
                }
                for (String predicate : FIXED_SIZE_PREDICATES) {
                    assertParallelHashJoinWithWrapper(
                            "SELECT t.v, d.w, d.str, d.vc, d.bin, d.arr FROM t LEFT JOIN " + aliased + " ON t.k = d.dk AND " + predicate,
                            "SelectedRecord",
                            SelectedRecordCursorFactory.class
                    );
                    assertParallelHashJoinWithWrapper(
                            "SELECT t.v, d.str, d.vc FROM t LEFT JOIN " + aliased + " ON t.k = d.dk WHERE " + predicate,
                            "SelectedRecord",
                            SelectedRecordCursorFactory.class
                    );
                }
                assertParallelHashJoinWithWrapper(
                        "SELECT t.v, d.vc FROM t LEFT JOIN " + aliased + " ON t.k = d.dk AND length(t.note) > d.w % 5",
                        "SelectedRecord",
                        SelectedRecordCursorFactory.class
                );

                // 2. Column-duplicating subquery: equality, IS NULL, and INNER JOIN cross-table WHERE.
                final String duplicated = "(SELECT k, k AS k2, w, vc FROM " + build + ") d";
                for (String sql : new String[]{
                        "SELECT t.v, d.k2, d.vc FROM t LEFT JOIN " + duplicated + " ON t.k = d.k WHERE d.vc = 'n1'",
                        "SELECT t.v, d.k2, d.vc FROM t LEFT JOIN " + duplicated + " ON t.k = d.k WHERE d.vc IS NULL",
                        "SELECT t.v, d.k2, d.vc FROM t JOIN " + duplicated + " ON t.k = d.k WHERE d.vc <> t.note",
                }) {
                    if (isParquet) {
                        assertOrdinaryPlanWithWrapper(sql, "SelectedRecord", SelectedRecordCursorFactory.class);
                    } else {
                        assertParallelHashJoinWithWrapper(sql, "SelectedRecord", SelectedRecordCursorFactory.class);
                    }
                }
                assertParallelHashJoinWithWrapper(
                        "SELECT t.v, d.k2, d.vc FROM t LEFT JOIN " + duplicated + " ON t.k = d.k AND d.w > t.v",
                        "SelectedRecord",
                        SelectedRecordCursorFactory.class
                );

                // 3. Single and chained CTEs (nested SelectedRecordCursorFactory).
                final String singleCte = "WITH v AS (SELECT k AS dk, w, vc FROM " + build + ") "
                        + "SELECT t.v, v.vc FROM t LEFT JOIN v ON t.k = v.dk WHERE v.vc <> t.note";
                final String chainedCte = "WITH v1 AS (SELECT k AS dk1, w, vc FROM " + build + "), "
                        + "v2 AS (SELECT dk1 AS dk, w, vc FROM v1) "
                        + "SELECT t.v, v2.vc FROM t LEFT JOIN v2 ON t.k = v2.dk AND v2.vc <> t.note";
                final String chainedCteFixed = "WITH v1 AS (SELECT k AS dk1, w, vc FROM " + build + "), "
                        + "v2 AS (SELECT dk1 AS dk, w, vc FROM v1) "
                        + "SELECT t.v, v2.vc FROM t LEFT JOIN v2 ON t.k = v2.dk AND v2.w > t.v";
                if (isParquet) {
                    assertOrdinaryPlanWithWrapper(singleCte, "SelectedRecord", SelectedRecordCursorFactory.class);
                    assertOrdinaryPlanWithWrapper(chainedCte, "SelectedRecord", SelectedRecordCursorFactory.class, 2);
                } else {
                    assertParallelHashJoinWithWrapper(singleCte, "SelectedRecord", SelectedRecordCursorFactory.class);
                    assertParallelHashJoinWithWrapper(chainedCte, "SelectedRecord", SelectedRecordCursorFactory.class, 2);
                }
                assertParallelHashJoinWithWrapper(chainedCteFixed, "SelectedRecord", SelectedRecordCursorFactory.class, 2);

                // 4. Stolen filter over wrapped build: predicate references both the spliced NULL
                // column sw and w, so SqlOptimiser cannot push it below ExtraNullColumnRecord and
                // AsyncFiltered sits directly above SelectedRecord(ExtraNullColumn).
                // Note: WINDOW JOIN requires a designated timestamp, so this covers dn and dp.
                if (!build.startsWith("read_parquet")) {
                    final String filteredWrapped = "SELECT t.v, d.vc, d.sw FROM t LEFT JOIN "
                            + "(SELECT * FROM (SELECT s.k AS dk, s.w, s.vc, sum(e.w) sw FROM " + build
                            + " s WINDOW JOIN dn e ON false RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW) WHERE coalesce(sw, w) > 5) d "
                            + "ON t.k = d.dk AND d.vc <> t.note";
                    final String filteredWrappedFixed = "SELECT t.v, d.vc, d.sw FROM t LEFT JOIN "
                            + "(SELECT * FROM (SELECT s.k AS dk, s.w, s.vc, sum(e.w) sw FROM " + build
                            + " s WINDOW JOIN dn e ON false RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW) WHERE coalesce(sw, w) > 5) d "
                            + "ON t.k = d.dk AND d.w > t.v";
                    if (isParquet) {
                        assertOrdinaryPlanWithWrapper(filteredWrapped, "ExtraNullColumnRecord", ExtraNullColumnCursorFactory.class);
                        assertWrapperPresent(filteredWrapped, "SelectedRecord", SelectedRecordCursorFactory.class);
                    } else {
                        final String plan = assertParallelHashJoinWithWrapper(filteredWrapped, "ExtraNullColumnRecord", ExtraNullColumnCursorFactory.class);
                        Assert.assertTrue(filteredWrapped + "\nmissing buildFilter in:\n" + plan, plan.contains("buildFilter:"));
                        assertWrapperPresent(filteredWrapped, "SelectedRecord", SelectedRecordCursorFactory.class);
                    }
                    final String fixedPlan = assertParallelHashJoinWithWrapper(filteredWrappedFixed, "ExtraNullColumnRecord", ExtraNullColumnCursorFactory.class);
                    Assert.assertTrue(filteredWrappedFixed + "\nmissing buildFilter in:\n" + fixedPlan, fixedPlan.contains("buildFilter:"));
                    assertWrapperPresent(filteredWrappedFixed, "SelectedRecord", SelectedRecordCursorFactory.class);
                }
            }

            // 5. CREATE VIEW over dp (Parquet) and dn (native).
            execute("CREATE VIEW vp AS SELECT k AS dk, w, str, vc, bin, arr FROM dp");
            execute("CREATE VIEW vn AS SELECT k AS dk, w, str, vc, bin, arr FROM dn");
            for (String view : new String[]{"vn", "vp"}) {
                final boolean isParquet = view.equals("vp");
                for (String sql : new String[]{
                        "SELECT t.v, v.vc FROM t LEFT JOIN " + view + " v ON t.k = v.dk WHERE v.vc = 'n1'",
                        "SELECT t.v, v.vc FROM t LEFT JOIN " + view + " v ON t.k = v.dk WHERE v.vc IS NULL",
                        "SELECT t.v, v.vc FROM t LEFT JOIN " + view + " v ON t.k = v.dk AND v.vc <> t.note",
                        "SELECT t.v, v.vc FROM t JOIN " + view + " v ON t.k = v.dk WHERE v.vc <> t.note",
                }) {
                    if (isParquet) {
                        assertOrdinaryPlanWithWrapper(sql, "SelectedRecord", SelectedRecordCursorFactory.class);
                    } else {
                        assertParallelHashJoinWithWrapper(sql, "SelectedRecord", SelectedRecordCursorFactory.class);
                    }
                }
                assertParallelHashJoinWithWrapper(
                        "SELECT t.v, v.vc FROM t LEFT JOIN " + view + " v ON t.k = v.dk AND v.w > t.v",
                        "SelectedRecord",
                        SelectedRecordCursorFactory.class
                );
            }

            // 6. RuntimeConstGateRecordCursorFactory over read_parquet(), Selected(read_parquet()),
            // Selected(dp), and Selected(dn).
            final String gatedReadParquet = "(SELECT * FROM read_parquet('d.parquet') WHERE (SELECT true)) d";
            assertOrdinaryPlanWithWrapper(
                    "SELECT t.v, d.vc FROM t LEFT JOIN " + gatedReadParquet + " ON t.k = d.k AND d.vc <> t.note",
                    "Filter",
                    RuntimeConstGateRecordCursorFactory.class
            );
            assertOrdinaryPlanWithWrapper(
                    "SELECT t.v, d.vc FROM t LEFT JOIN " + gatedReadParquet + " ON t.k = d.k WHERE d.vc = 'n1'",
                    "Filter",
                    RuntimeConstGateRecordCursorFactory.class
            );
            assertParallelHashJoinWithWrapper(
                    "SELECT t.v, d.vc FROM t LEFT JOIN " + gatedReadParquet + " ON t.k = d.k AND d.w > t.v",
                    "Filter",
                    RuntimeConstGateRecordCursorFactory.class
            );

            for (String source : new String[]{"dn", "dp", "read_parquet('d.parquet')"}) {
                final boolean isParquet = !source.equals("dn");
                final String gatedSelected = "(SELECT * FROM (SELECT k AS dk, w, vc FROM " + source + ") WHERE (SELECT true)) d";
                final String varSql = "SELECT t.v, d.vc FROM t LEFT JOIN " + gatedSelected + " ON t.k = d.dk AND d.vc <> t.note";
                final String fixedSql = "SELECT t.v, d.vc FROM t LEFT JOIN " + gatedSelected + " ON t.k = d.dk AND d.w > t.v";
                if (isParquet) {
                    assertOrdinaryPlanWithWrapper(varSql, "Filter", RuntimeConstGateRecordCursorFactory.class);
                    assertWrapperPresent(varSql, "SelectedRecord", SelectedRecordCursorFactory.class);
                } else {
                    assertParallelHashJoinWithWrapper(varSql, "Filter", RuntimeConstGateRecordCursorFactory.class);
                    assertWrapperPresent(varSql, "SelectedRecord", SelectedRecordCursorFactory.class);
                }
                assertParallelHashJoinWithWrapper(fixedSql, "Filter", RuntimeConstGateRecordCursorFactory.class);
                assertWrapperPresent(fixedSql, "SelectedRecord", SelectedRecordCursorFactory.class);
            }

            // 7. ExtraNullColumnCursorFactory via collapsed WINDOW JOIN over dp (Parquet) and dn (native).
            for (String table : new String[]{"dn", "dp"}) {
                final boolean isParquet = table.equals("dp");
                final String extraNull = "(SELECT s.k, s.w, s.vc, sum(e.w) sw FROM " + table
                        + " s WINDOW JOIN dn e ON false RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW) d";
                final String varSql = "SELECT t.v, d.vc, d.sw FROM t LEFT JOIN " + extraNull + " ON t.k = d.k AND d.vc <> t.note";
                final String fixedSql = "SELECT t.v, d.vc, d.sw FROM t LEFT JOIN " + extraNull + " ON t.k = d.k AND d.w > t.v";
                if (isParquet) {
                    assertOrdinaryPlanWithWrapper(varSql, "ExtraNullColumnRecord", ExtraNullColumnCursorFactory.class);
                } else {
                    assertParallelHashJoinWithWrapper(varSql, "ExtraNullColumnRecord", ExtraNullColumnCursorFactory.class);
                }
                assertParallelHashJoinWithWrapper(fixedSql, "ExtraNullColumnRecord", ExtraNullColumnCursorFactory.class);
            }
        });
    }

    @Test
    public void testWrappedParquetLaterJoinAndSwappedStack() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            sqlExecutionContext.changePageFrameSizes(5, 5);

            // 1. 3-table later join reading earlier wrapped Parquet build's var-size column.
            for (String build : new String[]{"dn", "dp", "read_parquet('d.parquet')"}) {
                final int stageCount = build.equals("dn") ? 2 : 1;
                final String cte = "WITH v AS (SELECT k AS dk, w, str, vc, arr FROM " + build + ") ";
                assertLaterJoinWithWrapper(
                        cte + "SELECT t.v, v.w, e.w ew FROM t LEFT JOIN v ON t.k = v.dk "
                                + "LEFT JOIN dn e ON t.lk = e.k AND length(v.vc) < e.w + t.v",
                        stageCount, false, "SelectedRecord", SelectedRecordCursorFactory.class
                );
                assertLaterJoinWithWrapper(
                        cte + "SELECT t.v, v.w, e.w ew FROM t LEFT JOIN v ON t.k = v.dk "
                                + "LEFT JOIN dn e ON t.lk = e.k WHERE length(v.str) > e.w % 7",
                        stageCount, false, "SelectedRecord", SelectedRecordCursorFactory.class
                );
                assertLaterJoinWithWrapper(
                        cte + "SELECT t.v, v.w, e.w ew FROM t LEFT JOIN v ON t.k = v.dk "
                                + "JOIN dn e ON t.lk = e.k WHERE v.arr[1] <> e.w % 3",
                        stageCount, false, "SelectedRecord", SelectedRecordCursorFactory.class
                );
                assertLaterJoinWithWrapper(
                        cte + "SELECT t.v, v.w, v.vc, e.w ew FROM t LEFT JOIN v ON t.k = v.dk "
                                + "LEFT JOIN dn e ON t.lk = e.k AND v.w < e.w + t.v",
                        2, false, "SelectedRecord", SelectedRecordCursorFactory.class
                );
            }
            // Later join's own wrapped Parquet build keeps it out of the operator.
            assertLaterJoinWithWrapper(
                    "SELECT t.v, d.w, e.w ew FROM t LEFT JOIN dn d ON t.k = d.k "
                            + "LEFT JOIN (SELECT k AS dk, w, bin FROM dp) e ON t.lk = e.dk AND length(e.bin) <> t.v % 3",
                    1, false, "SelectedRecord", SelectedRecordCursorFactory.class
            );

            // 2. Swapped 2-table and 3-table star join over aliased Parquet view and CTE.
            for (String l : new String[]{"ln", "lp"}) {
                execute("CREATE TABLE " + l + " AS (" +
                        "SELECT (x % 4)::INT k, (x % 3)::LONG lk, 'str' || (x % 3) str, ('vc' || (x % 4))::VARCHAR vc, x v, " +
                        "timestamp_sequence('2024-01-01', 900_000_000) ts FROM long_sequence(12)) TIMESTAMP(ts) PARTITION BY HOUR");
            }
            execute("ALTER TABLE lp CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T02'");
            execute("CREATE VIEW vln AS SELECT k AS dk, lk AS dlk, str, vc, v FROM ln");
            execute("CREATE VIEW vlp AS SELECT k AS dk, lk AS dlk, str, vc, v FROM lp");
            execute("CREATE TABLE r AS (SELECT (x % 5)::INT k, x w FROM long_sequence(40))");
            execute("CREATE TABLE e AS (SELECT ('vc' || (x % 3))::VARCHAR vc, 'str' || (x % 2) str, x::LONG lk, x * 100 ew FROM long_sequence(4))");

            for (String view : new String[]{"vln", "vlp"}) {
                final boolean isParquet = view.equals("vlp");
                final String first = "SELECT l.v, r.w, e.ew FROM " + view + " l JOIN r ON l.dk = r.k ";
                assertLaterJoinWithWrapper(first + "JOIN e ON l.vc = e.vc", isParquet ? 1 : 2, true, "SelectedRecord", SelectedRecordCursorFactory.class);
                assertLaterJoinWithWrapper(first + "LEFT JOIN e ON l.str = e.str", isParquet ? 1 : 2, true, "SelectedRecord", SelectedRecordCursorFactory.class);
                assertLaterJoinWithWrapper(first + "LEFT JOIN e ON l.dlk = e.lk AND e.vc <> l.vc", isParquet ? 1 : 2, true, "SelectedRecord", SelectedRecordCursorFactory.class);
                assertLaterJoinWithWrapper(first + "JOIN e ON l.dlk = e.lk WHERE length(l.str) > e.ew % 7", isParquet ? 1 : 2, true, "SelectedRecord", SelectedRecordCursorFactory.class);
                assertLaterJoinWithWrapper(first + "JOIN e ON l.dlk = e.lk", 2, true, "SelectedRecord", SelectedRecordCursorFactory.class);
                assertLaterJoinWithWrapper(first + "LEFT JOIN e ON l.dlk = e.lk AND e.ew > l.v", 2, true, "SelectedRecord", SelectedRecordCursorFactory.class);

                final String postFiltered = "SELECT l.v, r.w FROM " + view + " l JOIN r ON l.dk = r.k WHERE length(l.vc) > r.w % 4";
                if (isParquet) {
                    assertOrdinaryPlanWithWrapper(postFiltered, "SelectedRecord", SelectedRecordCursorFactory.class);
                } else {
                    assertParallelHashJoinWithWrapper(postFiltered, "SelectedRecord", SelectedRecordCursorFactory.class);
                    assertSwapped(postFiltered, 1);
                }
            }

            // CTE over lp in swapped 3-table star join.
            assertLaterJoinWithWrapper(
                    "WITH l AS (SELECT k AS dk, lk AS dlk, str, vc, v FROM lp) "
                            + "SELECT l.v, r.w, e.ew FROM l JOIN r ON l.dk = r.k JOIN e ON l.vc = e.vc",
                    1, true, "SelectedRecord", SelectedRecordCursorFactory.class
            );
        });
    }

    @Test
    public void testWrappedParquetViewRedefinitionAndAlterToNative() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            sqlExecutionContext.changePageFrameSizes(5, 5);
            execute("CREATE VIEW vp AS SELECT k AS dk, w, vc FROM dp");

            final String viewSql = "SELECT t.v, v.vc FROM t LEFT JOIN vp v ON t.k = v.dk WHERE v.vc = 'n1'";
            final String cteSql = "WITH v AS (SELECT k AS dk, w, vc FROM dp) "
                    + "SELECT t.v, v.vc FROM t LEFT JOIN v ON t.k = v.dk AND v.vc <> t.note";

            // Parquet partitions present -> ordinary plan.
            assertOrdinaryPlanWithWrapper(viewSql, "SelectedRecord", SelectedRecordCursorFactory.class);
            assertOrdinaryPlanWithWrapper(cteSql, "SelectedRecord", SelectedRecordCursorFactory.class);

            // Convert all Parquet partitions to native -> recompiled queries now run Async Hash Join.
            execute("ALTER TABLE dp CONVERT PARTITION TO NATIVE WHERE dts < '2024-01-03'");
            assertParallelHashJoinWithWrapper(viewSql, "SelectedRecord", SelectedRecordCursorFactory.class);
            assertParallelHashJoinWithWrapper(cteSql, "SelectedRecord", SelectedRecordCursorFactory.class);

            // Convert back to Parquet -> recompiled queries fall back to ordinary plan again.
            execute("ALTER TABLE dp CONVERT PARTITION TO PARQUET WHERE dts < '2024-01-03'");
            assertOrdinaryPlanWithWrapper(viewSql, "SelectedRecord", SelectedRecordCursorFactory.class);
            assertOrdinaryPlanWithWrapper(cteSql, "SelectedRecord", SelectedRecordCursorFactory.class);

            // RuntimeConstGate evaluating false over read_parquet() (empty gated build) still falls
            // back to ordinary plan and returns exact rows with no leak.
            assertOrdinaryPlanWithWrapper(
                    "SELECT t.v, d.vc FROM t LEFT JOIN (SELECT * FROM read_parquet('d.parquet') WHERE (SELECT false)) d "
                            + "ON t.k = d.k AND d.vc <> t.note",
                    "Filter",
                    RuntimeConstGateRecordCursorFactory.class
            );
        });
    }

    @Test
    public void testSwappedStackOverParquetLeftInput() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // l, smaller than r, which a first join over both hashes, swapping the inputs.
            for (String l : new String[]{"ln", "lp"}) {
                execute("CREATE TABLE " + l + " AS (" +
                        "SELECT (x % 4)::INT k, (x % 3)::LONG lk, 'str' || (x % 3) str, ('vc' || (x % 4))::VARCHAR vc, x v, " +
                        "timestamp_sequence('2024-01-01', 900_000_000) ts FROM long_sequence(12)) TIMESTAMP(ts) PARTITION BY HOUR");
            }
            execute("ALTER TABLE lp CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T02'");
            execute("CREATE TABLE r AS (SELECT (x % 5)::INT k, x w FROM long_sequence(40))");
            execute("CREATE TABLE e AS (SELECT ('vc' || (x % 3))::VARCHAR vc, 'str' || (x % 2) str, x::LONG lk, x * 100 ew FROM long_sequence(4))");
            for (String l : new String[]{"ln", "lp"}) {
                final boolean isParquet = l.equals("lp");
                final String first = "SELECT l.v, r.w, e.ew FROM " + l + " l JOIN r ON l.k = r.k ";
                // The later join's key reads a var-size column of l, which the swapped first stage holds.
                assertLaterJoin(first + "JOIN e ON l.vc = e.vc", isParquet ? 1 : 2, true);
                assertLaterJoin(first + "LEFT JOIN e ON l.str = e.str", isParquet ? 1 : 2, true);
                // ... or its residual or post-join WHERE.
                assertLaterJoin(first + "LEFT JOIN e ON l.lk = e.lk AND e.vc <> l.vc", isParquet ? 1 : 2, true);
                assertLaterJoin(first + "JOIN e ON l.lk = e.lk WHERE length(l.str) > e.ew % 7", isParquet ? 1 : 2, true);
                // A fixed-size key, and filters over fixed-size columns, run in the operator.
                assertLaterJoin(first + "JOIN e ON l.lk = e.lk", 2, true);
                assertLaterJoin(first + "LEFT JOIN e ON l.lk = e.lk AND e.ew > l.v", 2, true);
                // The first join's own post-join WHERE over l's var-size column.
                final String postFiltered = "SELECT l.v, r.w FROM " + l + " l JOIN r ON l.k = r.k WHERE length(l.vc) > r.w % 4";
                if (isParquet) {
                    assertOrdinaryPlan(postFiltered, sqlExecutionContext);
                } else {
                    assertSwapped(postFiltered, 1);
                }
                // A filtered left input never swaps, so its frames are the probe's, whatever they hold.
                assertParallelHashJoin("SELECT l.v, r.w FROM (SELECT * FROM " + l + " WHERE v > 1) l JOIN r ON l.k = r.k WHERE length(l.vc) > r.w % 4", sqlExecutionContext);
                assertParallelHashJoin("SELECT l.v, r.w, e.ew FROM (SELECT * FROM " + l + " WHERE v > 1) l JOIN r ON l.k = r.k JOIN e ON l.vc = e.vc", sqlExecutionContext);
            }
        });
    }

    @Test
    public void testProbeReadersExcludeUnreferencedVarSizeColumns() throws Exception {
        // 8 Parquet row groups of 50 rows each = 400 Parquet build rows across 2 non-active daily
        // partitions (plus 1 trailing active-partition row so both days convert to Parquet).
        // b.v is 1000-byte VARCHAR (~400 KiB total across 8 row groups, ~50 KiB per row group).
        // b.x / b.lk / b.z are INT (4 bytes/row = 1.6 KiB across all 8 row groups).
        // Budget 512 KiB -> output reader gets 512 KiB (holds all 8 row groups),
        // probe reader gets max(512/readerCount, 512/4) = 128 KiB.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 50);
        setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 512 * 1024);
        assertMemoryLeak(() -> {
            createWideParquetTables();

            // Normal stage 0: INNER JOIN + post-join WHERE
            assertProbeDecodeBounds(
                    "SELECT * FROM a JOIN b ON a.k = b.k WHERE a.y > b.x",
                    false, 8, 32 * 1024, 350 * 1024, false, "x"
            );
            // Normal stage 0: LEFT JOIN + ON residual
            assertProbeDecodeBounds(
                    "SELECT a.id, b.v FROM a LEFT JOIN b ON a.k = b.k AND a.y > b.x",
                    false, 8, 32 * 1024, 350 * 1024, false, "x"
            );
            // Normal stage 0: LEFT JOIN + post-join WHERE (IS NULL)
            assertProbeDecodeBounds(
                    "SELECT a.id, b.v FROM a LEFT JOIN b ON a.k = b.k WHERE b.x IS NULL OR a.y > b.x",
                    false, 8, 32 * 1024, 350 * 1024, false, "x"
            );
            // Swapped 3-table star join: stage 1 later key reads swapStage fixed-size b.lk
            assertProbeDecodeBounds(
                    "SELECT b.v, a.id, c.ew FROM b JOIN a ON b.k = a.k JOIN c ON b.lk = c.lk",
                    true, 8, 32 * 1024, 350 * 1024, false, "lk"
            );
            // 3-table multi-stage join: stage 1 ON residual reads stage 0 Parquet fixed-size b.x
            assertProbeDecodeBounds(
                    "SELECT a.id, b.v, c.ew FROM a LEFT JOIN b ON a.k = b.k LEFT JOIN c ON a.lk = c.lk AND b.x > c.ew",
                    false, 8, 32 * 1024, 350 * 1024, false, "x"
            );
            // Swapped 2-table join: stage 0 postFilter reads swapped left input b.x
            assertProbeDecodeBounds(
                    "SELECT b.v, a.id FROM b JOIN a ON b.k = a.k WHERE b.x > a.y",
                    true, 8, 32 * 1024, 350 * 1024, false, "x"
            );
            // Swapped 3-table join: stage 1 ON residual reads swapped left input b.x + later key b.lk
            assertProbeDecodeBounds(
                    "SELECT b.v, a.id, c.ew FROM b JOIN a ON b.k = a.k LEFT JOIN c ON b.lk = c.lk AND b.x > c.ew",
                    true, 8, 32 * 1024, 350 * 1024, false, "lk", "x"
            );
            // Swapped 3-table join: stage 1 postFilter reads swapped left input b.x + later key b.lk
            assertProbeDecodeBounds(
                    "SELECT b.v, a.id, c.ew FROM b JOIN a ON b.k = a.k JOIN c ON b.lk = c.lk WHERE b.x > c.ew",
                    true, 8, 32 * 1024, 350 * 1024, false, "lk", "x"
            );
            // Subquery projection (reordered and duplicated columns) on normal build
            assertProbeDecodeBounds(
                    "SELECT a.id, s.v, s.x, s.x2 FROM a LEFT JOIN (SELECT v, x, k, x AS x2, lk FROM b) s ON a.k = s.k AND a.y > s.x2",
                    false, 8, 32 * 1024, 350 * 1024, false, "x2"
            );
            // Subquery projection (reordered and duplicated columns) on swapped left input
            assertProbeDecodeBounds(
                    "SELECT s.v, a.id, c.ew, s.lk FROM (SELECT v, lk, x, k, lk AS lk2 FROM b) s JOIN a ON s.k = a.k JOIN c ON s.lk2 = c.lk WHERE s.x > a.y",
                    true, 8, 32 * 1024, 350 * 1024, false, "lk2", "x"
            );
            // Backward probe scan (ORDER BY a.ts DESC)
            assertProbeDecodeBounds(
                    "SELECT a.id, b.v FROM a LEFT JOIN b ON a.k = b.k AND a.y > b.x ORDER BY a.ts DESC",
                    false, 8, 32 * 1024, 350 * 1024, false, "x"
            );
            // No probe filter reading stage 0: probe projection is empty, zero probe decodes
            assertProbeDecodeBounds(
                    "SELECT a.id, b.v FROM a LEFT JOIN b ON a.k = b.k",
                    false, 0, 1, 350 * 1024, false
            );
            // Count-only query: probe decodes only b.x, outputReader decodes nothing
            assertProbeDecodeBounds(
                    "SELECT count(*) FROM a JOIN b ON a.k = b.k WHERE a.y > b.x",
                    false, 8, 32 * 1024, 0, true, "x"
            );
        });
    }

    @Test
    public void testLaterStageParquetBuildProbeProjection() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 50);
        setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 512 * 1024);
        assertMemoryLeak(() -> {
            createWideParquetTables();
            // Normal 3-table join: stage 1 Parquet build b has unreferenced 1000-byte VARCHAR b.v
            // and ON residual referencing fixed-size b.x.
            assertProbeDecodeBounds(
                    "SELECT a.id, c.ew, b.v FROM a LEFT JOIN c ON a.lk = c.lk LEFT JOIN b ON a.k = b.k AND a.y > b.x",
                    1, false, 8, 32 * 1024, 350 * 1024, false, "x"
            );

            // Swapped 3-table join: stage 0 swaps (d 400 rows < a 800 rows) and stage 1 hashes
            // Parquet build b with unreferenced 1000-byte VARCHAR b.v and ON residual reading b.x.
            execute("CREATE TABLE d AS (SELECT x::INT k, (x % 5)::INT ew FROM long_sequence(400))");
            assertProbeDecodeBounds(
                    "SELECT a.id, d.ew, b.v FROM d JOIN a ON d.k = a.k LEFT JOIN b ON d.k = b.k AND a.y > b.x",
                    1, true, 8, 32 * 1024, 350 * 1024, false, "x"
            );
        });
    }

    @Test
    public void testSwappedCompositeLaterKeyProbeProjection() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 50);
        setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 512 * 1024);
        assertMemoryLeak(() -> {
            createWideParquetTables();
            // Swapped 3-table Parquet join whose stage 1 join key is composite (b.lk = c.lk AND b.x = c.ew):
            // swapStage probe readers must project both {b.lk, b.x} while excluding 1000-byte VARCHAR b.v.
            assertProbeDecodeBounds(
                    "SELECT b.v, a.id, c.ew FROM b JOIN a ON b.k = a.k JOIN c ON b.lk = c.lk AND b.x = c.ew",
                    0, true, 8, 32 * 1024, 350 * 1024, false, "lk", "x"
            );
        });
    }

    @Test
    public void testSwappedRightRowFilterKeyTypes() throws Exception {
        // o, smaller than a, hashes in an execution of o JOIN a, which swaps the inputs; its first two
        // partitions are Parquet, in row groups of 4 rows, and its key holds NULL and five values. The
        // conjunct a.k2 != o.k moves onto a's key when the two keys have one type whose equal values
        // are the same, and a swapped execution checks it once per row of a; o.id + a.id > 0 stays
        // and reads o.id over each pair, which the stage then walks. The readers of o's payload then
        // decode o.id alone. FLOAT and DOUBLE keys match by their bits, so the comparison stays with
        // the pairs and reads o.k there; a VARCHAR or STRING key, which the comparison reads as
        // written, keeps the ordinary plan over a Parquet build.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        assertMemoryLeak(() -> {
            for (String[] type : AsyncHashJoinTest.KEY_TYPES) {
                final String keyType = type[0];
                execute("CREATE TABLE o AS (SELECT x::INT id, " + keyValue(type, "x % 6") + " k, " +
                        "timestamp_sequence('2024-01-01', 7_200_000_000) ts FROM long_sequence(30)) TIMESTAMP(ts) PARTITION BY DAY");
                execute("ALTER TABLE o CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'");
                execute("CREATE TABLE a AS (SELECT x::INT id, " + keyValue(type, "x % 6") + " k, " + keyValue(type, "(x / 6) % 6") + " k2 " +
                        "FROM long_sequence(90))");
                final String sql = "SELECT o.id, a.id FROM o JOIN a ON o.k = a.k WHERE a.k2 != o.k AND o.id + a.id > 0";
                if (keyType.equals("VARCHAR") || keyType.equals("STRING")) {
                    assertOrdinaryPlan(sql, sqlExecutionContext);
                } else {
                    final boolean isMoved = !keyType.equals("FLOAT") && !keyType.equals("DOUBLE");
                    final String plan = assertParallelHashJoin(sql, sqlExecutionContext);
                    Assert.assertEquals(keyType + '\n' + plan, isMoved, plan.contains("rightRowFilter: "));
                    TestUtils.assertContains(plan, "postJoinFilter: ");
                    if (isMoved) {
                        assertProbeProjection(sql, 0, true, "id");
                    } else {
                        assertProbeProjection(sql, 0, true, "id", "k");
                    }
                }
                execute("DROP TABLE o");
                execute("DROP TABLE a");
            }
        });
    }

    @Test
    public void testSwappedRightRowFilterProbeProjection() throws Exception {
        // b, smaller than a, hashes in an execution of b JOIN a, which swaps the inputs, and the probe
        // readers of its build decode the columns of b that the workers read. A WHERE conjunct that
        // reads a and b's key moves into the first stage, rewritten onto a's key, and a swapped
        // execution checks it once per row of a, before it reads any match: the readers decode b.k
        // only when another filter or a later join reads it. b's 8 Parquet row groups of 50 rows fit
        // a reader's share of the decode budget, so a reader decodes each of them once at most, 200
        // bytes for an INT column.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 50);
        setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 512 * 1024);
        assertMemoryLeak(() -> {
            createWideParquetTables();
            // The moved conjunct alone leaves the stage no match to walk: its readers decode nothing.
            final String moved = "SELECT b.v, a.id FROM b JOIN a ON b.k = a.k WHERE a.y > b.k % 10";
            assertQuery(moved).noLeakCheck().assertsPlanContaining("rightRowFilter: a.k%10<a.y");
            assertProbeDecodeBounds(moved, true, 0, 1, 350 * 1024, false);
            // A conjunct that stays reads b.x over each pair, which the stage walks: the readers decode
            // b.x alone, in every context of the query.
            final String walked = moved + " AND b.x + a.y > 3";
            assertQuery(walked).noLeakCheck().assertsPlanContaining("rightRowFilter: a.k%10<a.y", "postJoinFilter: 3<b.x+a.y");
            assertProbeDecodeBounds(walked, true, 8, 8 * 200 + 1, 350 * 1024, false, "x");
            assertProbeDecodeBounds(walked + " LIMIT 10", true, 8, 8 * 200 + 1, 0, false, "x");
            assertProbeDecodeBounds(
                    "SELECT count(*) FROM b JOIN a ON b.k = a.k WHERE a.y > b.k % 10 AND b.x + a.y > 3",
                    true, 8, 8 * 200 + 1, 0, true, "x"
            );
            assertProbeDecodeBounds(
                    "SELECT s.v, a.id FROM (SELECT v, x, k, lk FROM b) s JOIN a ON s.k = a.k WHERE a.y > s.k % 10 AND s.x + a.y > 3",
                    true, 8, 8 * 200 + 1, 350 * 1024, false, "x"
            );
            assertProbeDecodeBounds(
                    "WITH s AS (SELECT v, k AS k2, x, k FROM b) SELECT s.v, a.id FROM s JOIN a ON s.k = a.k WHERE a.y > s.k % 10 AND s.x + a.y > 3",
                    true, 8, 8 * 200 + 1, 350 * 1024, false, "x"
            );
            sqlExecutionContext.getBindVariableService().clear();
            sqlExecutionContext.getBindVariableService().setInt(0, 10);
            try {
                assertProbeDecodeBounds(
                        "SELECT b.v, a.id FROM b JOIN a ON b.k = a.k WHERE a.y > b.k % $1 AND b.x + a.y > 3",
                        true, 8, 8 * 200 + 1, 350 * 1024, false, "x"
                );
            } finally {
                sqlExecutionContext.getBindVariableService().clear();
            }
            // A later join's key reads b.lk off the first stage's payload, and its post-join filter b.x.
            final String stacked = "SELECT b.v, a.id, c.ew FROM b JOIN a ON b.k = a.k JOIN c ON b.lk = c.lk WHERE a.y > b.k % 10";
            assertProbeDecodeBounds(stacked, true, 8, 8 * 200 + 1, 350 * 1024, false, "lk");
            final String stackedWalked = stacked + " AND b.x > c.ew";
            assertProbeDecodeBounds(stackedWalked, true, 8, 2 * 8 * 200 + 1, 350 * 1024, false, "lk", "x");
            assertProbeProjection(stackedWalked, 1, true, "ew");

            // The readers keep b.k when a filter that stays reads it, or a later join's key or filter.
            assertProbeDecodeBounds(
                    "SELECT b.v, a.id FROM b JOIN a ON b.k = a.k WHERE a.y > b.k % 10 AND b.k + b.x > a.y",
                    true, 8, 2 * 8 * 200 + 1, 350 * 1024, false, "k", "x"
            );
            assertProbeDecodeBounds(
                    "SELECT b.v, a.id, c.ew FROM b JOIN a ON b.k = a.k JOIN c ON b.k = c.lk WHERE a.y > b.k % 10",
                    true, 8, 8 * 200 + 1, 0, false, "k"
            );
            final String laterFilter = "SELECT b.v, a.id, c.ew FROM b JOIN a ON b.k = a.k JOIN c ON b.lk = c.lk WHERE a.y > b.k % 10 AND b.k > c.ew";
            assertProbeDecodeBounds(laterFilter, true, 8, 2 * 8 * 200 + 1, 350 * 1024, false, "k", "lk");
            assertProbeProjection(laterFilter, 1, true, "ew");
            // An execution that keeps the inputs' roles runs the conjunct as written over each pair:
            // it reads b.z off the build's payload and a's key off the probe row, where the rewritten
            // form reads b.k.
            assertProbeDecodeBounds(
                    "SELECT a.id, b.v FROM a JOIN b ON a.k = b.k WHERE b.z > a.k % 10",
                    false, 8, 8 * 200 + 1, 350 * 1024, false, "z"
            );
            assertProbeDecodeBounds(
                    "SELECT a.id, b.v FROM a JOIN b ON a.k = b.k WHERE b.z > a.k % 10 AND b.x + a.y > 3",
                    false, 8, 2 * 8 * 200 + 1, 350 * 1024, false, "x", "z"
            );

            // A composite key, over tables whose rows match on both keys: l, smaller than r and over
            // the same Parquet row groups as b, and r, whose key k holds each of l's keys twice.
            execute("CREATE TABLE l AS (" +
                    "SELECT x::INT k, (x % 7)::INT k2, (x % 10)::INT x, rpad('v' || x, 1000, 'x')::VARCHAR v, " +
                    "timestamp_sequence('2024-01-01', 432_000_000) lts FROM long_sequence(401)) TIMESTAMP(lts) PARTITION BY DAY");
            execute("ALTER TABLE l CONVERT PARTITION TO PARQUET WHERE lts < '2024-01-03'");
            execute("CREATE TABLE r AS (" +
                    "SELECT x id, ((x * 53) % 400 + 1)::INT k, (((x * 53) % 400 + 1) % 7)::INT k2, (x % 10)::INT y, " +
                    "timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(800)) TIMESTAMP(ts) PARTITION BY DAY");
            assertProbeDecodeBounds(
                    "SELECT l.v, r.id FROM l JOIN r ON l.k = r.k AND l.k2 = r.k2 WHERE r.y > (l.k + l.k2) % 10 AND l.x + r.y > 3",
                    true, 8, 8 * 200 + 1, 350 * 1024, false, "x"
            );

            // Native frames: bn, a native copy of b.
            execute("CREATE TABLE bn AS (SELECT * FROM b) TIMESTAMP(bts) PARTITION BY DAY");
            assertProbeProjection("SELECT bn.v, a.id FROM bn JOIN a ON bn.k = a.k WHERE a.y > bn.k % 10 AND bn.x + a.y > 3", 0, true, "x");

            // A key column that bt adds after its first partition became Parquet, which reads NULL
            // there and joins no row of a; the rows of the partition after, which turns Parquet once
            // they hold the column's values, join.
            execute("CREATE TABLE bt AS (" +
                    "SELECT x::INT k, (x % 10)::INT x, rpad('v' || x, 1000, 'x')::VARCHAR v, " +
                    "timestamp_sequence('2024-01-01', 432_000_000) bts FROM long_sequence(201)) TIMESTAMP(bts) PARTITION BY DAY");
            execute("ALTER TABLE bt CONVERT PARTITION TO PARQUET WHERE bts < '2024-01-02'");
            execute("ALTER TABLE bt ADD COLUMN tk INT");
            execute("INSERT INTO bt SELECT (200 + x)::INT, (x % 10)::INT, rpad('w' || x, 1000, 'x')::VARCHAR, " +
                    "timestamp_sequence('2024-01-02', 432_000_000), x::INT FROM long_sequence(201)");
            execute("ALTER TABLE bt CONVERT PARTITION TO PARQUET WHERE bts >= '2024-01-02' AND bts < '2024-01-03'");
            assertProbeDecodeBounds(
                    "SELECT bt.v, a.id FROM bt JOIN a ON bt.tk = a.k WHERE a.y > bt.tk % 10 AND bt.x + a.y > 3",
                    true, 9, 9 * 200 + 1, 0, false, "x"
            );

            // Query memory limits from a few bytes up fail the walking query at each allocation in
            // turn, each failure leaving no slot and no reader behind, and the first limit that admits
            // the query reads its rows, with the same readers.
            final String expectedWalked = ordinary(walked, sqlExecutionContext);
            try (RecordCursorFactory factory = select(walked)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(walked, join);
                try {
                    final int failures = assertMemoryLimitSweep(
                            expectedWalked,
                            limit -> setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit),
                            () -> result(factory, sqlExecutionContext),
                            null,
                            () -> {
                                Assert.assertEquals(0, join.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                                Assert.assertEquals(0, engine.getBusyReaderCount());
                            }
                    );
                    Assert.assertTrue(failures > 0);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
                assertCursorResultAndCheck(factory, sqlExecutionContext, expectedWalked, walked, false, () -> {
                    Assert.assertTrue(walked, join.getAtom().isSwapped());
                    assertStageDecodeBounds(walked, join, sqlExecutionContext.getSharedQueryWorkerCount(), 8, 8 * 200 + 1, 350 * 1024, false, "x");
                });
            }
        });
    }

    @Test
    public void testAllVarSizeTypesAndFixedSizePredicates() throws Exception {
        // 8 row groups of 50 rows each across 2 non-active daily partitions (plus 1 row in day 3);
        // 4 unreferenced ~1000-byte var-size columns (VARCHAR, STRING, BINARY, DOUBLE[]) plus a
        // column-top VARCHAR added after day 1, and fixed-size columns covering every supported
        // type plus referenced and unreferenced SYMBOL.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 50);
        setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 2_560 * 1024);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a_t AS (" +
                    "SELECT x id, ((x * 53) % 400 + 1)::INT k, (x % 10)::INT y, " +
                    "(x % 10)::LONG yl, (x % 10)::DOUBLE yd, ('sr' || (x % 5))::SYMBOL ys, " +
                    "('10.0.0.' || (x % 10 + 1))::IPV4 yip, (x % 10)::DECIMAL(18,2) ydec, " +
                    "timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(800)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE b_t (" +
                    "k INT, i INT, l LONG, d DOUBLE, s_ref SYMBOL, s_unused SYMBOL, " +
                    "u UUID, ip IPV4, dec DECIMAL(18,2), l256 LONG256, geo GEOHASH(6c), " +
                    "vc VARCHAR, str STRING, bin BINARY, arr DOUBLE[], bts TIMESTAMP" +
                    ") TIMESTAMP(bts) PARTITION BY DAY");
            execute("""
                    INSERT INTO b_t
                    SELECT x::INT k,
                        CASE WHEN x % 17 = 0 THEN NULL WHEN x % 17 = 1 THEN 0 WHEN x % 17 = 2 THEN -2_147_483_647
                             WHEN x % 17 = 3 THEN 2_147_483_647 ELSE (x % 10)::INT END i,
                        CASE WHEN x % 19 = 0 THEN NULL WHEN x % 19 = 1 THEN -9_223_372_036_854_775_807L
                             WHEN x % 19 = 2 THEN 9_223_372_036_854_775_807L ELSE (x % 10)::LONG END l,
                        CASE WHEN x % 13 = 0 THEN NULL WHEN x % 13 = 1 THEN -0.0 ELSE (x % 10)::DOUBLE END d,
                        CASE WHEN x % 11 = 0 THEN NULL ELSE ('sr' || (x % 5))::SYMBOL END s_ref,
                        CASE WHEN x % 7 = 0 THEN NULL ELSE ('su' || (x % 6))::SYMBOL END s_unused,
                        CASE WHEN x % 9 = 0 THEN NULL ELSE rnd_uuid4() END u,
                        CASE WHEN x % 8 = 0 THEN NULL ELSE ('10.0.0.' || (x % 10 + 1))::IPV4 END ip,
                        CASE WHEN x % 12 = 0 THEN NULL ELSE (x % 10)::DECIMAL(18,2) END dec,
                        CASE WHEN x % 15 = 0 THEN NULL ELSE rnd_long256() END l256,
                        CASE WHEN x % 14 = 0 THEN NULL ELSE rnd_geohash(30) END geo,
                        CASE WHEN x % 23 = 0 THEN NULL WHEN x % 23 = 1 THEN '' WHEN x % 23 = 2 THEN '\uD83D\uDE00' || rpad('v' || x, 996, 'v')
                             ELSE rpad('v' || x, 1000, 'v') END::VARCHAR vc,
                        CASE WHEN x % 23 = 0 THEN NULL WHEN x % 23 = 1 THEN '' WHEN x % 23 = 2 THEN '\uD83D\uDE00' || rpad('s' || x, 996, 's')
                             ELSE rpad('s' || x, 1000, 's') END::STRING str,
                        CASE WHEN x % 23 = 0 THEN NULL WHEN x % 23 = 1 THEN from_base64('')
                             ELSE rnd_bin(1000, 1000, 0) END bin,
                        CASE WHEN x % 23 = 0 THEN NULL::DOUBLE[] WHEN x % 23 = 1 THEN ARRAY[]::DOUBLE[]
                             ELSE array_build(1, 128, x::DOUBLE) END arr,
                        timestamp_sequence('2024-01-01', 432_000_000) bts
                    FROM long_sequence(200)
                    """);
            execute("ALTER TABLE b_t ADD COLUMN top_vc VARCHAR");
            execute("""
                    INSERT INTO b_t
                    SELECT (200 + x)::INT k,
                        (x % 10)::INT i,
                        (x % 10)::LONG l,
                        (x % 10)::DOUBLE d,
                        ('sr' || (x % 5))::SYMBOL s_ref,
                        ('su' || (x % 6))::SYMBOL s_unused,
                        rnd_uuid4() u,
                        ('10.0.0.' || (x % 10 + 1))::IPV4 ip,
                        (x % 10)::DECIMAL(18,2) dec,
                        rnd_long256() l256,
                        rnd_geohash(30) geo,
                        rpad('v' || (200 + x), 1000, 'v')::VARCHAR vc,
                        rpad('s' || (200 + x), 1000, 's')::STRING str,
                        rnd_bin(1000, 1000, 0) bin,
                        array_build(1, 128, (200 + x)::DOUBLE) arr,
                        timestamp_sequence('2024-01-02', 432_000_000) bts,
                        rpad('top' || x, 1000, 't')::VARCHAR top_vc
                    FROM long_sequence(201)
                    """);
            execute("ALTER TABLE b_t CONVERT PARTITION TO PARQUET WHERE bts < '2024-01-03'");

            final String selectList = "SELECT a_t.id, b_t.s_unused, b_t.vc, b_t.str, b_t.bin, b_t.arr, b_t.top_vc "
                    + "FROM a_t LEFT JOIN b_t ON a_t.k = b_t.k AND ";
            final String[][] predicates = {
                    {"a_t.y > b_t.i", "i"},
                    {"a_t.yl > b_t.l", "l"},
                    {"a_t.yd > b_t.d", "d"},
                    {"a_t.ts < b_t.bts", "bts"},
                    {"a_t.ys <> b_t.s_ref", "s_ref"},
                    {"a_t.y > 0 AND b_t.u IS NOT NULL", "u"},
                    {"a_t.yip <> b_t.ip", "ip"},
                    {"a_t.ydec > b_t.dec", "dec"},
                    {"a_t.y > 0 AND b_t.l256 IS NOT NULL", "l256"},
                    {"a_t.y > 0 AND b_t.geo IS NOT NULL", "geo"},
            };
            for (String[] entry : predicates) {
                // Only the referenced fixed-size column decodes on probe slots (< 32 KiB, <= 8 decodes/slot),
                // while outputReader decodes all 4 var-size columns + column-top (> 1.5 MiB).
                assertProbeDecodeBounds(selectList + entry[0], false, 8, 32 * 1024, 1_500_000, false, entry[1]);
            }
        });
    }

    @Test
    public void testSwappedStarJoinWithSymbolLaterKey() throws Exception {
        // Swapped 3-table star join over Parquet left input b whose later-stage join key is SYMBOL
        // in both SYMBOL=SYMBOL (INT layout) and SYMBOL=VARCHAR (staged isSymbolAsString calling
        // swapStage Reader.getSymA), while b also has unreferenced SYMBOL s_unused and VARCHAR v.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 50);
        setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 512 * 1024);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a AS (" +
                    "SELECT x id, ((x * 53) % 400 + 1)::INT k, " +
                    "timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(800)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE b AS (" +
                    "SELECT x::INT k, " +
                    "CASE WHEN x % 17 = 0 THEN NULL ELSE 'sym' || (x % 5) END::SYMBOL s, " +
                    "('unused' || (x % 7))::SYMBOL s_unused, " +
                    "rpad('v' || x, 1000, 'x')::VARCHAR v, " +
                    "timestamp_sequence('2024-01-01', 432_000_000) bts FROM long_sequence(401)) TIMESTAMP(bts) PARTITION BY DAY");
            execute("ALTER TABLE b CONVERT PARTITION TO PARQUET WHERE bts < '2024-01-03'");
            execute("CREATE TABLE c AS (" +
                    "SELECT ('sym' || (x % 5))::SYMBOL s, ('sym' || (x % 5))::VARCHAR vc, (x * 10)::INT ew FROM long_sequence(6))");

            // SYMBOL = SYMBOL (INT key layout): swapStage probe projects only b.s, excluding b.s_unused and b.v
            assertProbeDecodeBounds(
                    "SELECT b.v, b.s_unused, a.id, c.ew FROM b JOIN a ON b.k = a.k JOIN c ON b.s = c.s",
                    true, 8, 32 * 1024, 350 * 1024, false, "s"
            );
            // SYMBOL = VARCHAR (staged isSymbolAsString calling swapStage Reader.getSymA)
            assertProbeDecodeBounds(
                    "SELECT b.v, b.s_unused, a.id, c.ew FROM b JOIN a ON b.k = a.k JOIN c ON b.s = c.vc",
                    true, 8, 32 * 1024, 350 * 1024, false, "s"
            );
        });
    }

    @Test
    public void testAbandonedBuildOnFilterRetainsProbeColumns() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 50);
        setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 512 * 1024);
        assertMemoryLeak(() -> {
            createWideParquetTables();
            final String sql = "SELECT a.id, b.v FROM a LEFT JOIN b ON a.k = b.k AND test_latched_counter() AND b.x > 0 AND a.y > b.z";
            final AtomicBoolean isFailing = new AtomicBoolean(false);
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean onGet(Record rec, int count) {
                    if (isFailing.get() && isOnStack("applyAbandonableBuildOnFilter")) {
                        throw CairoException.nonCritical().put("test abandon buildOnFilter");
                    }
                    return true;
                }
            });
            final String expected = ordinary(sql, sqlExecutionContext);
            try (RecordCursorFactory factory = select(sql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(sql, join);
                final int workerCount = sqlExecutionContext.getSharedQueryWorkerCount();
                for (boolean abandon : new boolean[]{false, true}) {
                    isFailing.set(abandon);
                    final String label = sql + " abandon=" + abandon;
                    assertCursorResultAndCheck(factory, sqlExecutionContext, expected, label, false, () -> {
                        final HashJoinBuildStage stage = join.getAtom().getStage(0);
                        Assert.assertEquals(label, !abandon, stage.isBuildOnFilterApplied());
                        assertStageDecodeBounds(label, join, workerCount, 8, 32 * 1024, 350 * 1024, false, "x", "z");
                    });
                }
            }
        });
    }

    @Test
    public void testFrameContinuationOwnerSlotProjection() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 50);
        setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 512 * 1024);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TASK_OUTPUT_MAX_ROWS, 1);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a AS (" +
                    "SELECT x id, ((x * 17) % 40 + 1)::INT k, (x % 10)::INT y, " +
                    "timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(800)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE b AS (" +
                    "SELECT (x % 40 + 1)::INT k, (x % 10)::INT x, rpad('v' || x, 1000, 'x')::VARCHAR v, " +
                    "timestamp_sequence('2024-01-01', 432_000_000) bts FROM long_sequence(401)) TIMESTAMP(bts) PARTITION BY DAY");
            execute("ALTER TABLE b CONVERT PARTITION TO PARQUET WHERE bts < '2024-01-03'");

            final String sql = "SELECT a.id, b.v FROM a JOIN b ON a.k = b.k WHERE a.y > b.x";
            final String expected = ordinary(sql, sqlExecutionContext);
            try (RecordCursorFactory factory = select(sql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(sql, join);
                assertCursorResultAndCheck(factory, sqlExecutionContext, expected, sql, false, () -> {
                    Assert.assertTrue(sql + " expected continuations", join.getAtom().getContinuationCount() > 0);
                    final HashJoinBuildStage stage = join.getAtom().getStage(0);
                    final HashJoinPayloadSource.Reader ownerReader = stage.getPayloadReader(-1);
                    Assert.assertNotNull(sql + " owner reader", ownerReader);
                    final int xCol = join.getSpec().getStage(0).getBuildInput().getFactory().getMetadata().getColumnIndex("x");
                    assertIntSetEquals(sql + " owner projection", new int[]{xCol}, HashJoinBuildFrames.getReaderProjection(ownerReader));
                    Assert.assertTrue(
                            sql + " owner cachedBytes=" + HashJoinBuildFrames.getReaderCachedBytes(ownerReader),
                            HashJoinBuildFrames.getReaderCachedBytes(ownerReader) < 32 * 1024
                    );
                    Assert.assertTrue(
                            sql + " owner decodes=" + HashJoinBuildFrames.getReaderFrameDecodeCount(ownerReader),
                            HashJoinBuildFrames.getReaderFrameDecodeCount(ownerReader) <= 8
                    );
                    assertStageDecodeBounds(sql, join, sqlExecutionContext.getSharedQueryWorkerCount(), 8, 32 * 1024, 350 * 1024, false, "x");
                });
            }
        });
    }

    @Test
    public void testExecutionModesAndDataShapes() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 50);
        setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 512 * 1024);
        assertMemoryLeak(() -> {
            createWideParquetTables();

            // 1. read_parquet() over an 8-row-group Parquet file
            execute("CREATE TABLE b_single AS (" +
                    "SELECT x::INT k, (x % 10)::INT x, rpad('v' || x, 1000, 'x')::VARCHAR v, " +
                    "timestamp_sequence('2024-01-01', 60_000_000) bts FROM long_sequence(400)) TIMESTAMP(bts) PARTITION BY DAY");
            encodeTablePartitionToParquet("b_single", "b_wide.parquet", 50);
            assertProbeDecodeBounds(
                    "SELECT a.id, bp.v FROM a LEFT JOIN read_parquet('b_wide.parquet') bp ON a.k = bp.k AND a.y > bp.x",
                    false, 8, 32 * 1024, 350 * 1024, false, "x"
            );

            // 2. Mixed Parquet + native partitions
            execute("CREATE TABLE b_mixed AS (" +
                    "SELECT x::INT k, (x % 10)::INT x, rpad('v' || x, 1000, 'x')::VARCHAR v, " +
                    "timestamp_sequence('2024-01-01', 432_000_000) bts FROM long_sequence(800)) TIMESTAMP(bts) PARTITION BY DAY");
            execute("ALTER TABLE b_mixed CONVERT PARTITION TO PARQUET WHERE bts < '2024-01-03'");
            assertProbeDecodeBounds(
                    "SELECT a.id, b_mixed.v FROM a LEFT JOIN b_mixed ON a.k = b_mixed.k AND a.y > b_mixed.x",
                    false, 8, 32 * 1024, 350 * 1024, false, "x"
            );

            // 3. Cached factory compiled while native, then converted to Parquet before re-execution
            execute("CREATE TABLE b_conv AS (" +
                    "SELECT x::INT k, (x % 10)::INT x, rpad('v' || x, 1000, 'x')::VARCHAR v, " +
                    "timestamp_sequence('2024-01-01', 432_000_000) bts FROM long_sequence(401)) TIMESTAMP(bts) PARTITION BY DAY");
            final String convSql = "SELECT a.id, b_conv.v FROM a LEFT JOIN b_conv ON a.k = b_conv.k AND a.y > b_conv.x";
            final String convExpected = ordinary(convSql, sqlExecutionContext);
            try (RecordCursorFactory factory = select(convSql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(convSql, join);
                Assert.assertEquals(convExpected, result(factory, sqlExecutionContext));
                execute("ALTER TABLE b_conv CONVERT PARTITION TO PARQUET WHERE bts < '2024-01-03'");
                assertCursorResultAndCheck(factory, sqlExecutionContext, convExpected, convSql, false, () ->
                        assertStageDecodeBounds(convSql, join, sqlExecutionContext.getSharedQueryWorkerCount(), 8, 32 * 1024, 350 * 1024, false, "x")
                );
            }

            // 4. Edge data shapes: empty build, single row Parquet, all-NULL var-size column
            execute("CREATE TABLE b_empty (k INT, x INT, v VARCHAR, bts TIMESTAMP) TIMESTAMP(bts) PARTITION BY DAY");
            assertParallelHashJoin("SELECT a.id, b_empty.v FROM a LEFT JOIN b_empty ON a.k = b_empty.k AND a.y > b_empty.x", sqlExecutionContext);

            execute("CREATE TABLE b_one AS (" +
                    "SELECT 1::INT k, -1::INT x, rpad('one', 1000, 'x')::VARCHAR v, " +
                    "'2024-01-01T00:00:00.000000Z'::TIMESTAMP bts FROM long_sequence(1)) TIMESTAMP(bts) PARTITION BY DAY");
            encodeTablePartitionToParquet("b_one", "b_one.parquet", 50);
            assertProbeDecodeBounds(
                    "SELECT a.id, bp.v FROM a LEFT JOIN read_parquet('b_one.parquet') bp ON a.k = bp.k AND a.y > bp.x",
                    false, 1, 32 * 1024, 1_000, false, "x"
            );

            execute("CREATE TABLE b_nulls AS (" +
                    "SELECT x::INT k, (x % 10)::INT x, NULL::VARCHAR v, " +
                    "timestamp_sequence('2024-01-01', 432_000_000) bts FROM long_sequence(401)) TIMESTAMP(bts) PARTITION BY DAY");
            execute("ALTER TABLE b_nulls CONVERT PARTITION TO PARQUET WHERE bts < '2024-01-03'");
            assertProbeDecodeBounds(
                    "SELECT a.id, b_nulls.v FROM a LEFT JOIN b_nulls ON a.k = b_nulls.k AND a.y > b_nulls.x",
                    false, 8, 32 * 1024, 0, false, "x"
            );
        });
    }

    @Test
    public void testMultiWorkerMemoryLimitAndOomRecovery() throws Exception {
        // 8 row groups of 50 rows each = 400 Parquet rows; 2000-byte VARCHAR (~800 KiB decoded total).
        // Parquet cache budget = 1 MiB -> outputReader gets 1 MiB (~800 KiB), each of 5 probe slots
        // (4 workers + owner) gets 256 KiB. Without probeColumnSet, 5 * ~256 KiB + ~800 KiB > 2 MiB;
        // with probeColumnSet, probe slots decode only b.x (~1.6 KiB each), so a tight 1_400 KiB
        // limit passes cleanly with 0 leak, while a tighter limit fails with OOM and 0 leak.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 50);
        setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 1024 * 1024);
        for (WorkerPoolMode mode : new WorkerPoolMode[]{WorkerPoolMode.FIBER_HOST, WorkerPoolMode.LEGACY}) {
            assertMemoryLeak(() -> executeOnWorkers(mode, 4, null, configuration, LOG, (db, context) -> {
                context.setParallelHashJoinEnabled(true);
                context.changePageFrameSizes(50, 50);
                db.execute("DROP TABLE IF EXISTS a", context);
                db.execute("DROP TABLE IF EXISTS b", context);
                db.execute("CREATE TABLE a AS (" +
                        "SELECT x id, ((x * 53) % 400 + 1)::INT k, (x % 10)::INT y, " +
                        "timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(800)) TIMESTAMP(ts) PARTITION BY DAY", context);
                db.execute("CREATE TABLE b AS (" +
                        "SELECT x::INT k, (x % 10)::INT x, rpad('v' || x, 2000, 'x')::VARCHAR v, " +
                        "timestamp_sequence('2024-01-01', 432_000_000) bts FROM long_sequence(401)) TIMESTAMP(bts) PARTITION BY DAY", context);
                db.execute("ALTER TABLE b CONVERT PARTITION TO PARQUET WHERE bts < '2024-01-03'", context);

                final String sql = "SELECT a.id, b.v FROM a LEFT JOIN b ON a.k = b.k AND a.y > b.x";
                final String expected = ordinary(sql, context);
                try (RecordCursorFactory factory = db.select(sql, context)) {
                    final AsyncHashJoinRecordCursorFactory join = find(factory);
                    Assert.assertNotNull(mode + ": " + sql, join);

                    // Tight per-query memory limit: holds build + 1 outputReader (~800 KiB) + 5 small
                    // worker b.x caches (~8 KiB), far below (W + 1) * buildSize.
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_400 * 1024);
                    final MemoryTracker[] observedTracker = new MemoryTracker[1];
                    assertCursorResultAndCheck(factory, context, expected, mode + ": " + sql, false, () -> {
                        observedTracker[0] = context.getMemoryTracker();
                        Assert.assertNotNull(mode + ": expected query memory tracker", observedTracker[0]);
                        assertStageDecodeBounds(mode + ": " + sql, join, 4, 8, 32 * 1024, 700 * 1024, false, "x");
                    });
                    Assert.assertEquals(mode + ": leaked memory", 0, observedTracker[0].getUsed());

                    // Even tighter limit triggers per-query OOM cleanly with zero leak, then recovery succeeds.
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256 * 1024);
                    MemoryTracker oomTracker = null;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        oomTracker = context.getMemoryTracker();
                        while (cursor.hasNext()) {
                            cursor.getRecord().getVarcharA(1);
                        }
                        Assert.fail(mode + ": expected OOM under 256 KiB limit");
                    } catch (CairoException e) {
                        Assert.assertTrue(mode + ": " + e.getMessage(), e.isOutOfMemory());
                        TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                    }
                    if (oomTracker != null) {
                        Assert.assertEquals(mode + ": leaked memory after OOM", 0, oomTracker.getUsed());
                    }

                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_400 * 1024);
                    assertCursorResultAndCheck(factory, context, expected, mode + ": recovery", false, () ->
                            observedTracker[0] = context.getMemoryTracker()
                    );
                    Assert.assertEquals(mode + ": leaked memory after recovery", 0, observedTracker[0].getUsed());
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            }));
        }
    }

    @Test
    public void testProbeReaderDecodeMaskFastPathAndNarrowedPath() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 50);
        setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 512 * 1024);
        assertMemoryLeak(() -> {
            createWideParquetTables();

            // 1. Full-payload ON residual: subquery s has payload [k, x] and probeColumnSet is {k, x}.
            // Both probe readers and output reader must take the zero-mask fast path (hasReaderDecodeMask == false).
            assertProbeDecodeMask(
                    "SELECT a.id, s.x FROM a LEFT JOIN (SELECT k, x FROM b) s ON a.k = s.k AND a.y > s.x + s.k",
                    false
            );

            // 2. Narrowed ON residual: b's payload is [x, v] and probeColumnSet is {x}.
            // Probe readers use a decode mask (true); output reader takes the zero-mask fast path (false).
            assertProbeDecodeMask(
                    "SELECT a.id, b.v FROM a LEFT JOIN b ON a.k = b.k AND a.y > b.x",
                    true
            );

            // 3. Empty probe projection: b's payload is [v] and probeColumnSet is {}.
            // Probe readers use a decode mask (true); output reader takes the zero-mask fast path (false).
            assertProbeDecodeMask(
                    "SELECT a.id, b.v FROM a LEFT JOIN b ON a.k = b.k",
                    true
            );
        });
    }

    @Test
    public void testBuildPhaseParquetProjection() throws Exception {
        // Build-phase Parquet pools decode only key columns, build WHERE filter columns, and active
        // build-only ON filter columns, leaving selected payload columns undecoded during build.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 50);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_PARALLEL_MIN_ROWS, 100);
        assertMemoryLeak(() -> {
            createWideParquetTables();
            execute("CREATE TABLE b_src AS (" +
                    "SELECT x::INT k, (x % 4)::INT lk, (x % 10)::INT x, ((x + 3) % 10)::INT z, " +
                    "rpad('v' || x, 1000, 'x')::VARCHAR v, " +
                    "timestamp_sequence('2024-01-01', 432_000_000) bts FROM long_sequence(200)) TIMESTAMP(bts) PARTITION BY DAY");
            encodeTablePartitionToParquet("b_src", "b_build_proj.parquet", 50);

            // 1. Unfiltered wide Parquet build (INT key): projects only k.
            assertBuildPhaseProjection(
                    "SELECT a.id, b.v, b.x, b.z FROM a JOIN b ON a.k = b.k",
                    false, false, "k"
            );

            // 2. Unfiltered wide Parquet build (composite staged key): projects only k, lk.
            assertBuildPhaseProjection(
                    "SELECT a.id, b.v, b.x, b.z FROM a JOIN b ON a.k = b.k AND a.lk = b.lk",
                    false, false, "k", "lk"
            );

            // 3. Filtered build with JIT WHERE filter (0% selectivity and partial selectivity), JIT on and off.
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                sqlExecutionContext.setJitMode(jitMode);
                assertBuildPhaseProjection(
                        "SELECT a.id, b.v, b.z FROM a JOIN b ON a.k = b.k WHERE b.x = 99",
                        false, jitMode == SqlJitMode.JIT_MODE_ENABLED, "k", "x"
                );
                assertBuildPhaseProjection(
                        "SELECT a.id, b.v, b.z FROM a JOIN b ON a.k = b.k WHERE b.x < 3",
                        false, jitMode == SqlJitMode.JIT_MODE_ENABLED, "k", "x"
                );
            }
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);

            // 4. Filtered build with interpreted WHERE filter (LIKE).
            assertBuildPhaseProjection(
                    "SELECT a.id, b.v, b.z FROM a JOIN b ON a.k = b.k WHERE b.v LIKE 'v1%'",
                    false, false, "k", "v"
            );

            // 5. LEFT JOIN with unsized build-only ON filter: projects k, x.
            assertBuildPhaseProjection(
                    "SELECT a.id, b.v, b.z FROM a LEFT JOIN b ON a.k = b.k AND b.x > 5",
                    false, false, "k", "x"
            );

            // 6. LEFT JOIN with both WHERE filter and build-only ON filter: projects k, x, z.
            assertBuildPhaseProjection(
                    "SELECT a.id, s.v FROM a LEFT JOIN (SELECT * FROM b WHERE z > 4) s ON a.k = s.k AND s.x > 5",
                    false, true, "k", "x", "z"
            );

            // 7. LEFT JOIN with sized build-only ON filter over native build (Parquet rejects
            //    var-size ON residuals because fallback to pair evaluation would read var-size Parquet):
            //    - build (401 rows) <= probe a (800 rows): buildOnFilter active -> projects k, v.
            //    - build (401 rows) > probe a_small (50 rows): buildOnFilter inactive -> projects only k.
            execute("CREATE TABLE b_nat AS (" +
                    "SELECT x::INT k, (x % 10)::INT x, ((x + 3) % 10)::INT z, " +
                    "rpad('v' || x, 64, 'x')::VARCHAR v, " +
                    "timestamp_sequence('2024-01-01', 432_000_000) bts FROM long_sequence(401)) TIMESTAMP(bts) PARTITION BY DAY");
            execute("CREATE TABLE a_small AS (" +
                    "SELECT x id, (x % 20 + 1)::INT k, (x % 10)::INT y, " +
                    "timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(50)) TIMESTAMP(ts) PARTITION BY DAY");
            assertBuildPhaseProjection(
                    "SELECT a.id, b_nat.x, b_nat.z FROM a LEFT JOIN b_nat ON a.k = b_nat.k AND b_nat.v ~ 'v1'",
                    false, false, "k", "v"
            );
            assertBuildPhaseProjection(
                    "SELECT a_small.id, b_nat.x, b_nat.z FROM a_small LEFT JOIN b_nat ON a_small.k = b_nat.k AND b_nat.v ~ 'v1'",
                    false, false, "k"
            );

            // 8. Swapped INNER join where left input b (401 rows) < right input a (800 rows):
            //    swapStage hashes b and projects only k.
            assertBuildPhaseProjection(
                    "SELECT b.v, b.z, a.id FROM b JOIN a ON b.k = a.k",
                    true, false, "k"
            );

            // 9. read_parquet() build (unfiltered LEFT JOIN and JIT-filtered INNER JOIN).
            assertBuildPhaseProjection(
                    "SELECT a.id, bp.v, bp.z FROM a LEFT JOIN read_parquet('b_build_proj.parquet') bp ON a.k = bp.k",
                    false, false, "k"
            );
            assertBuildPhaseProjection(
                    "SELECT a.id, bp.v, bp.z FROM a JOIN read_parquet('b_build_proj.parquet') bp ON a.k = bp.k WHERE bp.x < 3",
                    false, true, "k", "x"
            );

            // 10. Narrow build where key + filter cover every build column: full-projection fast path (null).
            execute("CREATE TABLE b_narrow AS (" +
                    "SELECT x::INT k, (x % 10)::INT x, " +
                    "timestamp_sequence('2024-01-01', 432_000_000) bts FROM long_sequence(101)) TIMESTAMP(bts) PARTITION BY DAY");
            execute("ALTER TABLE b_narrow CONVERT PARTITION TO PARQUET WHERE bts < '2024-01-02'");
            assertBuildPhaseProjection(
                    "SELECT a.id, b_narrow.x FROM a JOIN b_narrow ON a.k = b_narrow.k WHERE b_narrow.x < 3 AND (b_narrow.bts > '2020-01-01' OR b_narrow.x = 0)",
                    false, true, (String[]) null
            );

            // 11. Column top on filter column (falls back from JIT to interpreted) and on unprojected
            //     payload column (keeps JIT active and reads NULL payload), plus lazy Parquet type cast.
            execute("CREATE TABLE b_top AS (" +
                    "SELECT x::INT k, (x % 10)::INT x, rpad('v' || x, 1000, 'x')::VARCHAR v, " +
                    "timestamp_sequence('2024-01-01', 432_000_000) bts FROM long_sequence(201)) TIMESTAMP(bts) PARTITION BY DAY");
            execute("ALTER TABLE b_top CONVERT PARTITION TO PARQUET WHERE bts < '2024-01-02'");
            execute("ALTER TABLE b_top ADD COLUMN added_filter INT");
            execute("ALTER TABLE b_top ADD COLUMN added_payload VARCHAR");
            assertBuildPhaseProjection(
                    "SELECT a.id, b_top.v, b_top.added_payload FROM a JOIN b_top ON a.k = b_top.k WHERE b_top.x < 3",
                    false, true, "k", "x"
            );
            assertBuildPhaseProjection(
                    "SELECT a.id, b_top.v FROM a JOIN b_top ON a.k = b_top.k WHERE b_top.added_filter IS NULL",
                    false, true, "k", "added_filter"
            );
            // Short-string VARCHAR filter column (data address 0, aux address non-zero) with JIT filter.
            execute("CREATE TABLE b_short_vc AS (" +
                    "SELECT x::INT k, ('s' || (x % 5))::VARCHAR sv, rpad('v' || x, 1000, 'x')::VARCHAR v, " +
                    "timestamp_sequence('2024-01-01', 432_000_000) bts FROM long_sequence(201)) TIMESTAMP(bts) PARTITION BY DAY");
            execute("ALTER TABLE b_short_vc CONVERT PARTITION TO PARQUET WHERE bts < '2024-01-02'");
            assertBuildPhaseProjection(
                    "SELECT a.id, b_short_vc.v FROM a JOIN b_short_vc ON a.k = b_short_vc.k WHERE b_short_vc.sv IS NOT NULL",
                    false, true, "k", "sv"
            );

            // 12. Fused AsyncHashJoinGroupBy also projects build-phase Parquet pools.
            for (String[] gbCase : new String[][]{
                    {"SELECT count(*), sum(a.y), sum(b.z) FROM a JOIN b ON a.k = b.k WHERE b.x < 3", "k", "x"},
                    {"SELECT count(*), sum(a.y), sum(b.z) FROM a LEFT JOIN b ON a.k = b.k AND b.x > 5", "k", "x"},
            }) {
                final String gbSql = gbCase[0];
                final String gbExpected = ordinary(gbSql, sqlExecutionContext);
                try (RecordCursorFactory factory = select(gbSql)) {
                    final RecordCursorFactory inner = unwrapOuterProjection(factory);
                    Assert.assertTrue(gbSql + "\n" + plan(factory, sqlExecutionContext), inner instanceof AsyncHashJoinGroupByRecordCursorFactory);
                    final AsyncHashJoinGroupByRecordCursorFactory fused = (AsyncHashJoinGroupByRecordCursorFactory) inner;
                    final ObjList<RecordCursorFactory> children = findAll(fused, sqlExecutionContext, RecordCursorFactory.class);
                    final RecordMetadata buildMeta = children.getLast().getMetadata();
                    Assert.assertTrue(gbSql, buildMeta.getColumnIndexQuiet("z") >= 0);
                    assertCursorResultAndCheck(factory, sqlExecutionContext, gbExpected, gbSql, false, () -> {
                        final HashJoinBuildStage stage = fused.getAtom().getBuildingStage();
                        assertBuildPoolProjection(gbSql, stage.getBuildFilterContext(), buildMeta, gbCase[1], gbCase[2]);
                    });
                }
            }
        });
    }

    @Test
    public void testBuildPhaseParquetProjectionMemoryLimit() throws Exception {
        // 4 row groups of 100 rows = 400 Parquet rows with 10 wide VARCHAR payload columns (~1000 B each).
        // Full unprojected decode of 4 row groups across 4 workers exceeds ~4 MiB; with build-phase
        // projection to {k, flag} (or {k}), build pools decode only ~800 B/row-group and fit comfortably
        // within a 768 KiB per-query memory limit on both FIBER_HOST and LEGACY pools.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_PARALLEL_MIN_ROWS, 100);
        for (WorkerPoolMode mode : new WorkerPoolMode[]{WorkerPoolMode.FIBER_HOST, WorkerPoolMode.LEGACY}) {
            assertMemoryLeak(() -> executeOnWorkers(mode, 4, null, configuration, LOG, (db, context) -> {
                context.setParallelHashJoinEnabled(true);
                context.changePageFrameSizes(100, 100);
                db.execute("DROP TABLE IF EXISTS f_mem", context);
                db.execute("DROP TABLE IF EXISTS d_mem", context);
                db.execute("CREATE TABLE f_mem AS (" +
                        "SELECT x id, (x % 400 + 1)::INT k, " +
                        "timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(800)) TIMESTAMP(ts) PARTITION BY DAY", context);
                db.execute("CREATE TABLE d_mem AS (" +
                        "SELECT x::INT k, (CASE WHEN x % 2 = 0 THEN 0 ELSE 2 END)::INT flag, " +
                        "rpad('0_' || x, 1000, 'a')::VARCHAR v0, rpad('1_' || x, 1000, 'b')::VARCHAR v1, " +
                        "rpad('2_' || x, 1000, 'c')::VARCHAR v2, rpad('3_' || x, 1000, 'd')::VARCHAR v3, " +
                        "rpad('4_' || x, 1000, 'e')::VARCHAR v4, rpad('5_' || x, 1000, 'f')::VARCHAR v5, " +
                        "rpad('6_' || x, 1000, 'g')::VARCHAR v6, rpad('7_' || x, 1000, 'h')::VARCHAR v7, " +
                        "rpad('8_' || x, 1000, 'i')::VARCHAR v8, rpad('9_' || x, 1000, 'j')::VARCHAR v9, " +
                        "timestamp_sequence('2024-01-01', 216_000_000) dts FROM long_sequence(401)) TIMESTAMP(dts) PARTITION BY DAY", context);
                db.execute("ALTER TABLE d_mem CONVERT PARTITION TO PARQUET WHERE dts < '2024-01-02'", context);

                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 768 * 1024);
                try {
                    // 0% selectivity JIT-filtered wide Parquet build: succeeds well under 768 KiB.
                    final String zeroSelSql = "SELECT f_mem.id, d_mem.v0, d_mem.v1, d_mem.v2, d_mem.v3, d_mem.v4, " +
                            "d_mem.v5, d_mem.v6, d_mem.v7, d_mem.v8, d_mem.v9 " +
                            "FROM f_mem JOIN d_mem ON f_mem.k = d_mem.k WHERE d_mem.flag = 1";
                    final String expectedZero = ordinary(zeroSelSql, context);
                    try (RecordCursorFactory factory = db.select(zeroSelSql, context)) {
                        final AsyncHashJoinRecordCursorFactory join = find(factory);
                        Assert.assertNotNull(mode + ": " + zeroSelSql, join);
                        final MemoryTracker[] tracker = new MemoryTracker[1];
                        assertCursorResultAndCheck(factory, context, expectedZero, mode + ": " + zeroSelSql, false, () -> {
                            tracker[0] = context.getMemoryTracker();
                            Assert.assertTrue(mode + ": expected parallel build", join.getAtom().getStage(0).isBuiltInRounds());
                        });
                        Assert.assertNotNull(tracker[0]);
                        Assert.assertEquals(mode + ": leaked memory", 0, tracker[0].getUsed());
                    }

                    // Fused AsyncHashJoinGroupBy over 0% selectivity wide Parquet build under 768 KiB.
                    final String gbZeroSql = "SELECT count(*) FROM f_mem JOIN d_mem ON f_mem.k = d_mem.k WHERE d_mem.flag = 1";
                    final String expectedGbZero = ordinary(gbZeroSql, context);
                    try (RecordCursorFactory factory = db.select(gbZeroSql, context)) {
                        final MemoryTracker[] tracker = new MemoryTracker[1];
                        assertCursorResultAndCheck(factory, context, expectedGbZero, mode + ": " + gbZeroSql, false, () ->
                                tracker[0] = context.getMemoryTracker()
                        );
                        Assert.assertNotNull(tracker[0]);
                        Assert.assertEquals(mode + ": leaked memory", 0, tracker[0].getUsed());
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            }));
        }
    }

    private static void assertBuildPhaseProjection(
            String sql,
            boolean isSwapped,
            boolean expectCompiledFilter,
            @Nullable String... expectedBuildColumns
    ) throws SqlException {
        final String expected = ordinary(sql, sqlExecutionContext);
        try (RecordCursorFactory factory = select(sql)) {
            final AsyncHashJoinRecordCursorFactory join = find(factory);
            Assert.assertNotNull(sql, join);
            assertCursorResultAndCheck(factory, sqlExecutionContext, expected, sql, true, () -> {
                Assert.assertEquals(sql, isSwapped, join.getAtom().isSwapped());
                final HashJoinBuildStage stage = join.getAtom().getStage(0);
                final AsyncFilterContext buildFilterContext = stage.getBuildFilterContext();
                Assert.assertEquals(sql + " compiledFilter", expectCompiledFilter, buildFilterContext.getCompiledFilter() != null);
                final HashJoinInput buildInput = isSwapped
                        ? join.getSpec().getLeftInput()
                        : join.getSpec().getStage(0).getBuildInput();
                assertBuildPoolProjection(sql, buildFilterContext, buildInput.getFactory().getMetadata(), expectedBuildColumns);
            });
        }
    }

    private static void assertBuildPoolProjection(
            String label,
            AsyncFilterContext buildFilterContext,
            RecordMetadata buildMeta,
            @Nullable String... expectedBuildColumns
    ) {
        final int[] expectedCols;
        if (expectedBuildColumns == null) {
            expectedCols = null;
        } else {
            expectedCols = new int[expectedBuildColumns.length];
            for (int i = 0; i < expectedBuildColumns.length; i++) {
                expectedCols[i] = buildMeta.getColumnIndex(expectedBuildColumns[i]);
            }
        }
        assertPoolProjection(label + " owner", expectedCols, buildFilterContext.getOwnerMemoryPool());
        final ObjList<PageFrameMemoryPool> workerPools = buildFilterContext.getPerWorkerMemoryPools();
        for (int i = 0, n = workerPools.size(); i < n; i++) {
            assertPoolProjection(label + " worker=" + i, expectedCols, workerPools.getQuick(i));
        }
    }

    private static void assertPoolProjection(String label, @Nullable int[] expectedCols, PageFrameMemoryPool pool) {
        final IntHashSet actual = pool.getProjection();
        if (expectedCols == null) {
            Assert.assertNull(label + " expected null (full) projection, got " + actual, actual);
        } else {
            Assert.assertNotNull(label + " expected non-null projection", actual);
            assertIntSetEquals(label, expectedCols, actual);
        }
    }

    private static void assertProbeDecodeMask(String sql, boolean expectedProbeMask) throws SqlException {
        final String expected = ordinary(sql, sqlExecutionContext);
        try (RecordCursorFactory factory = select(sql)) {
            final AsyncHashJoinRecordCursorFactory join = find(factory);
            Assert.assertNotNull(sql, join);
            final int workerCount = sqlExecutionContext.getSharedQueryWorkerCount();
            assertCursorResultAndCheck(factory, sqlExecutionContext, expected, sql, true, () -> {
                final HashJoinBuildStage stage = join.getAtom().getStage(0);
                int probeReaderCount = 0;
                for (int slot = -1; slot < workerCount; slot++) {
                    final HashJoinPayloadSource.Reader reader = stage.getPayloadReader(slot);
                    if (reader != null) {
                        probeReaderCount++;
                        Assert.assertEquals(sql + " slot=" + slot, expectedProbeMask, HashJoinBuildFrames.hasReaderDecodeMask(reader));
                    }
                }
                Assert.assertTrue(sql + " expected non-null probe readers", probeReaderCount > 0);
                final HashJoinPayloadSource.Reader output = stage.getPayloadReader(workerCount);
                Assert.assertNotNull(sql + " expected non-null output reader", output);
                Assert.assertFalse(sql + " output reader must not use decode mask", HashJoinBuildFrames.hasReaderDecodeMask(output));
            });
        }
    }

    private static void assertIntSetEquals(String label, int[] expected, IntHashSet actual) {
        Assert.assertEquals(label + " size: " + actual, expected.length, actual.size());
        for (int col : expected) {
            Assert.assertTrue(label + " missing col " + col + " in " + actual, actual.contains(col));
        }
    }

    private static void assertCursorResultAndCheck(
            RecordCursorFactory factory,
            SqlExecutionContext context,
            String expected,
            String label,
            boolean checkToTop,
            Runnable checkWhileOpen
    ) throws SqlException {
        final RecordMetadata metadata = factory.getMetadata();
        final ObjList<SymbolTable> freshTables = new ObjList<>();
        try (RecordCursor cursor = factory.getCursor(context)) {
            final int columnCount = metadata.getColumnCount();
            final ObjList<SymbolTable> sharedTables = new ObjList<>();
            for (int c = 0; c < columnCount; c++) {
                if (ColumnType.isSymbol(metadata.getColumnType(c))) {
                    sharedTables.extendAndSet(c, cursor.getSymbolTable(c));
                    freshTables.extendAndSet(c, cursor.newSymbolTable(c));
                }
            }
            Assert.assertEquals(label, expected, drainCursor(cursor, metadata, sharedTables, freshTables));
            checkWhileOpen.run();
            if (checkToTop) {
                cursor.toTop();
                Assert.assertEquals(label + " (toTop)", expected, drainCursor(cursor, metadata, sharedTables, freshTables));
                checkWhileOpen.run();
            }
        } finally {
            Misc.freeObjListIfCloseable(freshTables);
        }
    }

    private static String drainCursor(
            RecordCursor cursor,
            RecordMetadata metadata,
            ObjList<SymbolTable> sharedTables,
            ObjList<SymbolTable> freshTables
    ) {
        final StringSink sink = new StringSink();
        sink.put("timestamp: ").put(metadata.getTimestampIndex()).put('\n');
        CursorPrinter.println(metadata, sink);
        final int columnCount = metadata.getColumnCount();
        final Record record = cursor.getRecord();
        while (cursor.hasNext()) {
            CursorPrinter.println(record, metadata, sink, true);
            for (int c = 0; c < columnCount; c++) {
                final int type = metadata.getColumnType(c);
                if (ColumnType.isSymbol(type)) {
                    final CharSequence value = record.getSymA(c);
                    sink.put(" sym ").put(c).put(':');
                    if (value != null) {
                        final int key = record.getInt(c);
                        sink.put(sharedTables.getQuick(c).valueOf(key)).put('/').put(freshTables.getQuick(c).valueOf(key));
                    }
                    sink.put('/').put(record.getSymB(c));
                } else if (ColumnType.isString(type)) {
                    sink.put(" strB ").put(c).put(':').put(record.getStrB(c)).put('/').put(record.getStrA(c));
                } else if (ColumnType.isVarchar(type)) {
                    sink.put(" varcharB ").put(c).put(':').put(record.getVarcharB(c)).put('/').put(record.getVarcharA(c));
                }
            }
            sink.put('\n');
        }
        return sink.toString();
    }

    private static void assertProbeDecodeBounds(
            String sql,
            boolean isSwapped,
            long maxDecodesPerSlot,
            long maxProbeCachedBytes,
            long minOutputCachedBytes,
            boolean isCountOnly,
            String... expectedProbeColumns
    ) throws SqlException {
        assertProbeDecodeBounds(sql, 0, isSwapped, maxDecodesPerSlot, maxProbeCachedBytes, minOutputCachedBytes, isCountOnly, expectedProbeColumns);
    }

    private static void assertProbeDecodeBounds(
            String sql,
            int stageIndex,
            boolean isSwapped,
            long maxDecodesPerSlot,
            long maxProbeCachedBytes,
            long minOutputCachedBytes,
            boolean isCountOnly,
            String... expectedProbeColumns
    ) throws SqlException {
        final String expected = ordinary(sql, sqlExecutionContext);
        try (RecordCursorFactory factory = select(sql)) {
            final AsyncHashJoinRecordCursorFactory join = find(factory);
            Assert.assertNotNull(sql, join);
            Assert.assertTrue(sql + " expected stageCount > " + stageIndex, join.getSpec().getStageCount() > stageIndex);
            final int workerCount = sqlExecutionContext.getSharedQueryWorkerCount();
            // First execution + toTop() reuse + second execution must match ordinary() in order.
            assertCursorResultAndCheck(factory, sqlExecutionContext, expected, sql, true, () -> {
                Assert.assertEquals(sql, isSwapped, join.getAtom().isSwapped());
                assertStageDecodeBounds(sql, join, stageIndex, workerCount, maxDecodesPerSlot, maxProbeCachedBytes, minOutputCachedBytes, isCountOnly, expectedProbeColumns);
            });
            assertCursorResultAndCheck(factory, sqlExecutionContext, expected, sql + " (re-exec)", false, () -> {
                Assert.assertEquals(sql + " (re-exec)", isSwapped, join.getAtom().isSwapped());
                assertStageDecodeBounds(sql + " (re-exec)", join, stageIndex, workerCount, maxDecodesPerSlot, maxProbeCachedBytes, minOutputCachedBytes, isCountOnly, expectedProbeColumns);
            });
        }
    }

    private static void assertStageDecodeBounds(
            String label,
            AsyncHashJoinRecordCursorFactory join,
            int workerCount,
            long maxDecodesPerSlot,
            long maxProbeCachedBytes,
            long minOutputCachedBytes,
            boolean isCountOnly,
            String... expectedProbeColumns
    ) {
        assertStageDecodeBounds(label, join, 0, workerCount, maxDecodesPerSlot, maxProbeCachedBytes, minOutputCachedBytes, isCountOnly, expectedProbeColumns);
    }

    private static void assertStageDecodeBounds(
            String label,
            AsyncHashJoinRecordCursorFactory join,
            int stageIndex,
            int workerCount,
            long maxDecodesPerSlot,
            long maxProbeCachedBytes,
            long minOutputCachedBytes,
            boolean isCountOnly,
            String... expectedProbeColumns
    ) {
        final HashJoinBuildStage stage = join.getAtom().getStage(stageIndex);
        final HashJoinInput buildInput = stageIndex == 0 && join.getAtom().isSwapped()
                ? join.getSpec().getLeftInput()
                : join.getSpec().getStage(stageIndex).getBuildInput();
        final RecordMetadata buildMeta = buildInput.getFactory().getMetadata();
        final int[] expectedProbeProjection = new int[expectedProbeColumns.length];
        for (int i = 0; i < expectedProbeColumns.length; i++) {
            expectedProbeProjection[i] = buildMeta.getColumnIndex(expectedProbeColumns[i]);
        }
        final IntList colMap = buildInput.getColumnMap();
        final IntHashSet expectedOutputSet = new IntHashSet();
        for (int i = 0, n = colMap.size(); i < n; i++) {
            expectedOutputSet.add(colMap.getQuick(i));
        }
        final int[] expectedOutputProjection = new int[expectedOutputSet.size()];
        for (int i = 0, n = expectedOutputSet.size(); i < n; i++) {
            expectedOutputProjection[i] = expectedOutputSet.get(i);
        }
        int probeReaderCount = 0;
        long totalProbeDecodes = 0;
        for (int slot = -1; slot < workerCount; slot++) {
            final HashJoinPayloadSource.Reader reader = stage.getPayloadReader(slot);
            if (reader == null) {
                continue;
            }
            probeReaderCount++;
            assertIntSetEquals(label + " slot=" + slot + " projection", expectedProbeProjection, HashJoinBuildFrames.getReaderProjection(reader));
            final long cached = HashJoinBuildFrames.getReaderCachedBytes(reader);
            final long decodes = HashJoinBuildFrames.getReaderFrameDecodeCount(reader);
            totalProbeDecodes += decodes;
            Assert.assertTrue(
                    label + " slot=" + slot + " cachedBytes=" + cached + " limit=" + maxProbeCachedBytes,
                    cached < maxProbeCachedBytes
            );
            Assert.assertTrue(
                    label + " slot=" + slot + " decodes=" + decodes + " limit=" + maxDecodesPerSlot,
                    decodes <= maxDecodesPerSlot
            );
        }
        Assert.assertTrue(label + " expected non-null probe readers", probeReaderCount > 0);
        if (isCountOnly) {
            Assert.assertTrue(label + " expected payload copy for fixed-size count-only build", stage.getPayloadCopySize() > 0);
        } else if (expectedProbeColumns.length > 0) {
            Assert.assertTrue(label + " expected total probe decodes > 0", totalProbeDecodes > 0);
        }
        final HashJoinPayloadSource.Reader output = stage.getPayloadReader(workerCount);
        Assert.assertNotNull(label + " expected non-null output reader", output);
        assertIntSetEquals(label + " output projection", expectedOutputProjection, HashJoinBuildFrames.getReaderProjection(output));
        final long outputCached = HashJoinBuildFrames.getReaderCachedBytes(output);
        final long outputDecodes = HashJoinBuildFrames.getReaderFrameDecodeCount(output);
        if (isCountOnly) {
            Assert.assertEquals(label + " count-only output cachedBytes", 0, outputCached);
            Assert.assertEquals(label + " count-only output decodes", 0, outputDecodes);
        } else if (minOutputCachedBytes > 0) {
            Assert.assertTrue(
                    label + " output cachedBytes=" + outputCached + " expected>=" + minOutputCachedBytes,
                    outputCached >= minOutputCachedBytes
            );
        }
    }

    // Asserts that the query runs the operator in the given orientation, with the ordinary plan's rows
    // in order, read twice through one cursor and once through another, and that the probe readers of
    // the given stage, every slot's, decode the named columns of the stage's build input and no
    // other, whether its frames are native or Parquet.
    private static void assertProbeProjection(String sql, int stageIndex, boolean isSwapped, String... expectedProbeColumns) throws SqlException {
        final String expected = ordinary(sql, sqlExecutionContext);
        try (RecordCursorFactory factory = select(sql)) {
            final AsyncHashJoinRecordCursorFactory join = find(factory);
            Assert.assertNotNull(sql, join);
            Assert.assertTrue(sql + " expected stageCount > " + stageIndex, join.getSpec().getStageCount() > stageIndex);
            final Runnable check = () -> {
                Assert.assertEquals(sql, isSwapped, join.getAtom().isSwapped());
                final HashJoinInput buildInput = stageIndex == 0 && isSwapped
                        ? join.getSpec().getLeftInput()
                        : join.getSpec().getStage(stageIndex).getBuildInput();
                final RecordMetadata buildMeta = buildInput.getFactory().getMetadata();
                final int[] expectedProjection = new int[expectedProbeColumns.length];
                for (int i = 0; i < expectedProbeColumns.length; i++) {
                    expectedProjection[i] = buildMeta.getColumnIndex(expectedProbeColumns[i]);
                }
                final HashJoinBuildStage stage = join.getAtom().getStage(stageIndex);
                int probeReaderCount = 0;
                for (int slot = -1, n = sqlExecutionContext.getSharedQueryWorkerCount(); slot < n; slot++) {
                    final HashJoinPayloadSource.Reader reader = stage.getPayloadReader(slot);
                    if (reader != null) {
                        probeReaderCount++;
                        assertIntSetEquals(sql + " slot=" + slot + " projection", expectedProjection, HashJoinBuildFrames.getReaderProjection(reader));
                    }
                }
                Assert.assertTrue(sql + " expected non-null probe readers", probeReaderCount > 0);
            };
            assertCursorResultAndCheck(factory, sqlExecutionContext, expected, sql, true, check);
            assertCursorResultAndCheck(factory, sqlExecutionContext, expected, sql + " (re-exec)", false, check);
        }
    }

    private static void createWideParquetTables() throws Exception {
        execute("CREATE TABLE a AS (" +
                "SELECT x id, ((x * 53) % 400 + 1)::INT k, (x % 4)::INT lk, (x % 10)::INT y, " +
                "timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(800)) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE b AS (" +
                "SELECT x::INT k, (x % 4)::INT lk, (x % 10)::INT x, ((x + 3) % 10)::INT z, " +
                "rpad('v' || x, 1000, 'x')::VARCHAR v, " +
                "timestamp_sequence('2024-01-01', 432_000_000) bts FROM long_sequence(401)) TIMESTAMP(bts) PARTITION BY DAY");
        execute("ALTER TABLE b CONVERT PARTITION TO PARQUET WHERE bts < '2024-01-03'");
        execute("CREATE TABLE c AS (SELECT (x % 4)::INT lk, (x % 5)::INT ew FROM long_sequence(8))");
    }

    private static void encodeTablePartitionToParquet(String tableName, String fileName, long rowGroupSize) {
        try (
                Path path = new Path();
                PartitionDescriptor descriptor = new PartitionDescriptor();
                TableReader reader = engine.getReader(tableName)
        ) {
            path.of(root).concat(fileName);
            engine.getConfiguration().getFilesFacade().remove(path.$());
            PartitionEncoder.populateFromTableReader(reader, descriptor, 0);
            PartitionEncoder.encodeWithOptions(
                    descriptor, path, ParquetCompression.COMPRESSION_SNAPPY,
                    true, false, rowGroupSize, 0, ParquetVersion.PARQUET_VERSION_V1, 0.0
            );
            Assert.assertTrue(Files.exists(path.$()));
        }
    }

    // A value of the key type for each remainder of x: NULL for 0, and the type's values for the rest.
    private static String keyValue(String[] type, String remainder) {
        final StringBuilder sb = new StringBuilder("CAST(CASE ").append(remainder).append(" WHEN 0 THEN NULL");
        for (int i = 1; i < type.length; i++) {
            sb.append(" WHEN ").append(i).append(" THEN ").append(type[i]);
        }
        return sb.append(" END AS ").append(type[0]).append(')').toString();
    }

    private static boolean isOnStack(String methodName) {
        for (StackTraceElement frame : Thread.currentThread().getStackTrace()) {
            if (frame.getMethodName().equals(methodName)) {
                return true;
            }
        }
        return false;
    }

    private static <T extends RecordCursorFactory> void assertLaterJoinWithWrapper(
            String sql,
            int stageCount,
            boolean isSwapped,
            String wrapperNode,
            Class<T> wrapperClass
    ) throws SqlException {
        assertLaterJoin(sql, stageCount, isSwapped);
        assertWrapperPresent(sql, wrapperNode, wrapperClass);
    }

    private static <T extends RecordCursorFactory> void assertOrdinaryPlanWithWrapper(
            String sql,
            String wrapperNode,
            Class<T> wrapperClass
    ) throws SqlException {
        assertOrdinaryPlanWithWrapper(sql, wrapperNode, wrapperClass, 1);
    }

    private static <T extends RecordCursorFactory> void assertOrdinaryPlanWithWrapper(
            String sql,
            String wrapperNode,
            Class<T> wrapperClass,
            int minChainDepth
    ) throws SqlException {
        assertWrapperPresent(sql, wrapperNode, wrapperClass, minChainDepth);
        assertOrdinaryPlan(sql, sqlExecutionContext);
    }

    private static <T extends RecordCursorFactory> String assertParallelHashJoinWithWrapper(
            String sql,
            String wrapperNode,
            Class<T> wrapperClass
    ) throws SqlException {
        return assertParallelHashJoinWithWrapper(sql, wrapperNode, wrapperClass, 1);
    }

    private static <T extends RecordCursorFactory> String assertParallelHashJoinWithWrapper(
            String sql,
            String wrapperNode,
            Class<T> wrapperClass,
            int minChainDepth
    ) throws SqlException {
        final String plan = assertParallelHashJoin(sql, sqlExecutionContext);
        assertWrapperPresent(sql, wrapperNode, wrapperClass, minChainDepth);
        return plan;
    }

    private static <T extends RecordCursorFactory> void assertWrapperPresent(
            String sql,
            String wrapperNode,
            Class<T> wrapperClass
    ) throws SqlException {
        assertWrapperPresent(sql, wrapperNode, wrapperClass, 1);
    }

    private static RecordCursorFactory unwrapOuterProjection(RecordCursorFactory factory) {
        RecordCursorFactory inner = factory;
        if (inner instanceof QueryProgress) {
            inner = inner.getBaseFactory();
        }
        if (inner instanceof StaleViewCheckFactory && inner.getBaseFactory() != null) {
            inner = inner.getBaseFactory();
        } else if (inner instanceof SelectedRecordCursorFactory) {
            inner = inner.getBaseFactory();
        }
        return inner;
    }

    private static <T extends RecordCursorFactory> void assertWrapperPresent(
            String sql,
            String wrapperNode,
            Class<T> wrapperClass,
            int minChainDepth
    ) throws SqlException {
        try (RecordCursorFactory factory = select(sql)) {
            final RecordCursorFactory inner = unwrapOuterProjection(factory);
            Assert.assertNotNull(sql + "\nouter projection had null base factory", inner);
            final String plan = plan(inner, sqlExecutionContext);
            Assert.assertTrue(sql + "\nmissing " + wrapperNode + " beneath outer projection in:\n" + plan, plan.contains(wrapperNode));
            final ObjList<T> found = findAll(inner, sqlExecutionContext, wrapperClass);
            int maxChainDepth = 0;
            for (int i = 0, n = found.size(); i < n; i++) {
                final T wrapper = found.getQuick(i);
                if (!wrapper.supportsPageFrameCursor()) {
                    continue;
                }
                int depth = 0;
                for (RecordCursorFactory f = wrapper; wrapperClass.isInstance(f) && f.supportsPageFrameCursor(); f = f.getBaseFactory()) {
                    depth++;
                }
                if (depth > maxChainDepth) {
                    maxChainDepth = depth;
                }
            }
            Assert.assertTrue(
                    sql + "\nexpected page-frame " + wrapperClass.getSimpleName() + " chain depth >= " + minChainDepth
                            + " beneath outer projection, got " + maxChainDepth + " in:\n" + plan,
                    maxChainDepth >= minChainDepth
            );
        }
    }

    // Asserts that the query runs the operator with the given stages, under an ordinary join for each
    // join past them, and returns the ordinary plan's rows, in order.
    private static void assertLaterJoin(String sql, int stageCount) throws SqlException {
        assertLaterJoin(sql, stageCount, false);
    }

    // As assertLaterJoin(String, int), for a first join that may swap its inputs, as the plan says,
    // and, when the operator runs every join, does in an execution, as given.
    private static void assertLaterJoin(String sql, int stageCount, boolean isSwapped) throws SqlException {
        final String plan = assertParallelHashJoin(sql, sqlExecutionContext);
        final int joinCount = countMatches(sql, " JOIN ");
        Assert.assertEquals(sql + '\n' + plan, stageCount, getStageCount(plan));
        Assert.assertEquals(sql + '\n' + plan, joinCount - stageCount, countMatches(plan, "Hash Join Light") + countMatches(plan, "Hash Left Outer Join"));
        Assert.assertEquals(sql + '\n' + plan, isSwapped, plan.contains("inputSwap: when the left input is smaller"));
        // An ordinary join hides its master from the operator's lookup.
        if (stageCount == joinCount) {
            assertSwapped(sql, stageCount, isSwapped);
        }
    }

    private static void assertSwapped(String sql, int stageCount) throws SqlException {
        assertParallelHashJoin(sql, sqlExecutionContext);
        assertSwapped(sql, stageCount, true);
    }

    private static void assertSwapped(String sql, int stageCount, boolean isSwapped) throws SqlException {
        try (RecordCursorFactory factory = select(sql)) {
            final AsyncHashJoinRecordCursorFactory join = find(factory);
            Assert.assertNotNull(sql, join);
            Assert.assertEquals(sql, stageCount, join.getSpec().getStageCount());
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                Assert.assertTrue(sql, cursor.hasNext());
                Assert.assertEquals(sql, isSwapped, join.getAtom().isSwapped());
            }
        }
    }

    // The stages that the operator's plan names.
    private static int getStageCount(String plan) {
        final int start = plan.indexOf("stages: ") + "stages: ".length();
        int end = start;
        while (end < plan.length() && Character.isDigit(plan.charAt(end))) {
            end++;
        }
        return Integer.parseInt(plan.substring(start, end));
    }

    private static int countMatches(String text, String sub) {
        int count = 0;
        for (int i = text.indexOf(sub); i > -1; i = text.indexOf(sub, i + sub.length())) {
            count++;
        }
        return count;
    }

    // t, the probe, with a VARCHAR of its own; dn and dp, dimensions with a payload of every var-size
    // type, NULL and empty values and 4-byte UTF-8 among them, dp over Parquet partitions, and
    // d.parquet, dn's first partition, for read_parquet().
    private static void createTables() throws Exception {
        execute("CREATE TABLE t AS (" +
                "SELECT CASE WHEN x % 13 = 0 THEN NULL ELSE (x % 9)::INT END k, (x % 6)::INT lk, x v, " +
                "CASE WHEN x % 4 = 0 THEN NULL ELSE ('n' || (x % 7))::VARCHAR END note, " +
                "timestamp_sequence('2024-01-01', 1_800_000_000) ts FROM long_sequence(96)) TIMESTAMP(ts) PARTITION BY DAY");
        for (String d : new String[]{"dn", "dp"}) {
            execute("CREATE TABLE " + d + " AS (" +
                    "SELECT CASE WHEN x % 11 = 0 THEN NULL ELSE (x % 7)::INT END k, x w, " +
                    "CASE WHEN x % 5 = 0 THEN NULL WHEN x % 5 = 1 THEN '' WHEN x % 5 = 2 THEN '\uD83D\uDE00' || x " +
                    "     ELSE 'a longer string, row ' || x END::STRING str, " +
                    "CASE WHEN x % 6 = 0 THEN NULL WHEN x % 6 = 1 THEN '' ELSE ('n' || (x % 8))::VARCHAR END vc, " +
                    "CASE WHEN x % 4 = 0 THEN NULL WHEN x % 4 = 1 THEN from_base64('') ELSE rnd_bin(1, 40, 0) END bin, " +
                    "CASE WHEN x % 7 = 0 THEN NULL::DOUBLE[] WHEN x % 7 = 1 THEN ARRAY[]::DOUBLE[] " +
                    "     ELSE ARRAY[(x % 9)::DOUBLE, -x::DOUBLE] END arr, " +
                    "timestamp_sequence('2024-01-01', 4_320_000_000) dts FROM long_sequence(60)) TIMESTAMP(dts) PARTITION BY DAY");
        }
        execute("ALTER TABLE dp CONVERT PARTITION TO PARQUET WHERE dts < '2024-01-03'");
        try (
                Path path = new Path();
                PartitionDescriptor descriptor = new PartitionDescriptor();
                TableReader reader = engine.getReader("dn")
        ) {
            path.of(root).concat("d.parquet");
            engine.getConfiguration().getFilesFacade().remove(path.$());
            PartitionEncoder.populateFromTableReader(reader, descriptor, 0);
            PartitionEncoder.encode(descriptor, path);
            Assert.assertTrue(Files.exists(path.$()));
        }
    }
}
