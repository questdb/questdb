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
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.MemoryTracker;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * Tests single-stage radix-partitioned GROUP BY + COUNT(DISTINCT) execution (ClickBench Q09/Q10 shapes),
 * including hot-group skew, dense and sparse group keys, high group-count spread merge, NULL semantics,
 * sibling aggregates, FILTER clauses, multi-key grouping, Parquet partitions, and bind reuse.
 */
public class BatchSingleStageDistinctTest extends AbstractCairoTest {

    @Test
    public void testClickBenchQ09AndQ10ShapesWithSkewAndHighCardinality() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 4_096);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                // 260K rows: 50% on hot RegionID = 229, NULL RegionIDs, all-NULL UserID group (RegionID = 999),
                // and > 100K unique (RegionID, UserID) pairs to force partitioned distinct activation (> 256 KiB heap).
                engine.execute("""
                        CREATE TABLE hits AS (
                            SELECT
                                CASE
                                    WHEN x % 2 = 0 THEN 229::INT
                                    WHEN x % 503 = 0 THEN NULL::INT
                                    WHEN x % 509 = 0 THEN 999::INT
                                    ELSE ((x * 37) % 1_000)::INT
                                END AS RegionID,
                                CASE
                                    WHEN x % 509 = 0 THEN NULL::LONG
                                    WHEN x % 31 = 0 THEN NULL::LONG
                                    ELSE 5_000_000_000L + abs((x * 2_654_435_761L + 12_345L) % 90_001L)
                                END AS UserID,
                                (x % 7)::SHORT AS AdvEngineID,
                                (800 + (x % 1_200))::SHORT AS ResolutionWidth,
                                timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000L) AS EventTime
                            FROM long_sequence(260_000)
                        ) TIMESTAMP(EventTime) PARTITION BY DAY
                        """, context);

                final String q09 = """
                        SELECT RegionID, COUNT(DISTINCT UserID) AS u
                        FROM hits
                        GROUP BY RegionID
                        ORDER BY u DESC, RegionID ASC
                        LIMIT 15
                        """;
                final String q10 = """
                        SELECT RegionID, SUM(AdvEngineID) AS sa, COUNT(*) AS c, AVG(ResolutionWidth) AS aw, COUNT(DISTINCT UserID) AS u
                        FROM hits
                        GROUP BY RegionID
                        ORDER BY c DESC, RegionID ASC
                        LIMIT 15
                        """;

                // Verify single-stage plan (no 2-stage distinct_arg rewrite) and fused Top-N for both Q09 and Q10.
                final String q09Plan = explainBatch(compiler, context, q09);
                TestUtils.assertContains(q09Plan, "fuses partition merge into top-N");
                Assert.assertFalse(q09Plan, q09Plan.contains("distinct_arg"));

                final String q10Plan = explainBatch(compiler, context, q10);
                TestUtils.assertContains(q10Plan, "fuses partition merge into top-N");
                Assert.assertFalse(q10Plan, q10Plan.contains("distinct_arg"));

                final String unlimPlan = explainBatch(compiler, context, "SELECT RegionID, COUNT(DISTINCT UserID) AS u FROM hits GROUP BY RegionID");
                TestUtils.assertContains(unlimPlan, "count_distinct(UserID)");
                Assert.assertFalse(unlimPlan, unlimPlan.contains("distinct_arg"));

                assertBatchMatchesLegacy(compiler, context, q09);
                assertBatchToTopMatchesLegacy(compiler, context, q09);
                assertBatchMatchesLegacy(compiler, context, q10);
                assertBatchToTopMatchesLegacy(compiler, context, q10);

                // Verify NULL group key (RegionID IS NULL) and all-NULL distinct group (RegionID = 999)
                // emit COUNT(DISTINCT UserID) = 0 while sibling COUNT(*)/SUM/AVG still count all rows.
                assertBatchMatchesLegacy(compiler, context, """
                        SELECT RegionID, SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth), COUNT(DISTINCT UserID)
                        FROM hits
                        WHERE RegionID IS NULL OR RegionID IN (229, 999, 0, 1)
                        GROUP BY RegionID
                        ORDER BY RegionID
                        """);

                // Verify HAVING over distinct count and CTE/subquery wrapping.
                assertBatchMatchesLegacy(compiler, context, """
                        WITH agg AS (
                            SELECT RegionID, COUNT(*) AS c, COUNT(DISTINCT UserID) AS u
                            FROM hits
                            GROUP BY RegionID
                        )
                        SELECT RegionID, c, u FROM agg WHERE u = 0 OR u > 50_000 ORDER BY RegionID
                        """);

                // Verify FILTER (WHERE ...) on COUNT(DISTINCT) and sibling aggregates.
                assertBatchMatchesLegacy(compiler, context, """
                        SELECT
                            RegionID,
                            COUNT(*) FILTER (WHERE AdvEngineID > 2) AS fc,
                            COUNT(DISTINCT UserID) FILTER (WHERE AdvEngineID < 4) AS fu
                        FROM hits
                        GROUP BY RegionID
                        ORDER BY fu DESC, RegionID ASC
                        LIMIT 20
                        """);
            } finally {
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testAllFixedTypesSparseKeysAndHighGroupCountSpreadPath() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 4_096);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                // Exercises:
                // 1) Sparse LONG keys (KeyToGroup::Hash fallback on bits == 0)
                // 2) High group cardinality (80K groups -> bits > 0 -> MergeDistinctToSpread -> Set::of_counted)
                // 3) All fixed-width distinct types: INT, LONG, SHORT, IPv4, DATE, TIMESTAMP, static SYMBOL
                // 4) Composite <= 8B keys (INT, INT) -> Word64 single-stage, and > 8B keys (INT, INT, INT) -> 2-stage fallback
                engine.execute("""
                        CREATE TABLE multi AS (
                            SELECT
                                CASE
                                    WHEN x <= 140_000 THEN (x % 32)::INT
                                    WHEN x % 997 = 0 THEN NULL::INT
                                    ELSE (x % 80_000)::INT
                                END AS k_high,
                                CASE WHEN x % 991 = 0 THEN NULL::LONG ELSE ((x % 256)::LONG * 1_000_000_007L) END AS k_sparse,
                                (x % 16)::INT AS k1,
                                (x % 32)::INT AS k2,
                                (x % 8)::INT AS k3,
                                CASE WHEN x % 23 = 0 THEN NULL::INT ELSE ((x * 13) % 70_000)::INT END AS d_int,
                                CASE WHEN x % 29 = 0 THEN NULL::LONG ELSE 5_000_000_000L + ((x * 17) % 120_000)::LONG END AS d_long,
                                ((x * 7) % 20_000 - 10_000)::SHORT AS d_short,
                                CASE WHEN x % 19 = 0 THEN NULL::IPv4 ELSE ((x % 60_000) + 1)::INT::IPv4 END AS d_ip,
                                CASE WHEN x % 31 = 0 THEN NULL::DATE ELSE ((x % 60_000) * 1_000L)::DATE END AS d_date,
                                CASE WHEN x % 37 = 0 THEN NULL::TIMESTAMP ELSE ((x % 60_000) * 1_000L)::TIMESTAMP END AS d_ts,
                                CASE WHEN x % 41 = 0 THEN NULL::SYMBOL ELSE concat('sym_', x % 5_000)::SYMBOL END AS d_sym,
                                CASE WHEN x % 43 = 0 THEN NULL::VARCHAR ELSE concat('vc_', x % 2_000)::VARCHAR END AS d_vc,
                                (x % 100)::LONG AS v,
                                timestamp_sequence('2024-02-01T00:00:00.000000Z', 1_000L) AS ts
                            FROM long_sequence(260_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """, context);

                // Composite 8B key stays single-stage; 12B key and VARCHAR distinct arg fall back to 2-stage.
                final String comp8Plan = explainBatch(compiler, context, "SELECT k1, k2, COUNT(DISTINCT d_long) FROM multi GROUP BY k1, k2");
                TestUtils.assertContains(comp8Plan, "count_distinct(d_long)");
                Assert.assertFalse(comp8Plan, comp8Plan.contains("distinct_arg"));

                final String comp12Plan = explainBatch(compiler, context, "SELECT k1, k2, k3, COUNT(DISTINCT d_long) FROM multi GROUP BY k1, k2, k3");
                TestUtils.assertContains(comp12Plan, "distinct_arg");

                final String vcPlan = explainBatch(compiler, context, "SELECT k1, COUNT(DISTINCT d_vc) FROM multi GROUP BY k1");
                TestUtils.assertContains(vcPlan, "distinct_arg");

                final String[] queries = {
                        // High group-count (80K groups) -> bits > 0 MergeDistinctToSpread path (Q09 & Q10 shapes)
                        "SELECT k_high, COUNT(DISTINCT d_long) AS u FROM multi GROUP BY k_high ORDER BY u DESC, k_high ASC LIMIT 25",
                        "SELECT k_high, SUM(v), COUNT(*), COUNT(DISTINCT d_int) AS u FROM multi GROUP BY k_high ORDER BY u DESC, k_high ASC LIMIT 25",
                        // Sparse LONG keys -> KeyToGroup::Hash path
                        "SELECT k_sparse, COUNT(DISTINCT d_long) AS u, SUM(v) FROM multi GROUP BY k_sparse ORDER BY k_sparse LIMIT 30",
                        // All fixed-width distinct value kinds
                        "SELECT k1, COUNT(DISTINCT d_int) AS u FROM multi GROUP BY k1 ORDER BY k1",
                        "SELECT k1, COUNT(DISTINCT d_long) AS u FROM multi GROUP BY k1 ORDER BY k1",
                        "SELECT k1, COUNT(DISTINCT d_short) AS u FROM multi GROUP BY k1 ORDER BY k1",
                        "SELECT k1, COUNT(DISTINCT d_ip) AS u FROM multi GROUP BY k1 ORDER BY k1",
                        "SELECT k1, COUNT(DISTINCT d_date) AS u FROM multi GROUP BY k1 ORDER BY k1",
                        "SELECT k1, COUNT(DISTINCT d_ts) AS u FROM multi GROUP BY k1 ORDER BY k1",
                        "SELECT k1, COUNT(DISTINCT d_sym) AS u FROM multi GROUP BY k1 ORDER BY k1",
                        // Composite <= 8B key (Word64) with sibling aggregates
                        "SELECT k1, k2, COUNT(*) AS c, SUM(v) AS sv, COUNT(DISTINCT d_long) AS u FROM multi GROUP BY k1, k2 ORDER BY k1, k2 LIMIT 30",
                        // > 8B key fallback and VARCHAR fallback
                        "SELECT k1, k2, k3, COUNT(DISTINCT d_long) AS u FROM multi GROUP BY k1, k2, k3 ORDER BY k1, k2, k3 LIMIT 20",
                        "SELECT k1, COUNT(DISTINCT d_vc) AS u FROM multi GROUP BY k1 ORDER BY k1"
                };
                for (String sql : queries) {
                    assertBatchMatchesLegacy(compiler, context, sql);
                }
            } finally {
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testEmptySingleRowBindReuseAndParquet() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                engine.execute("CREATE TABLE empty_t (k INT, d LONG, v INT)", context);
                engine.execute("CREATE TABLE one_t (k INT, d LONG, v INT)", context);
                engine.execute("INSERT INTO one_t VALUES (42, NULL, 10)", context);
                engine.execute("CREATE TABLE one_nonnull (k INT, d LONG, v INT)", context);
                engine.execute("INSERT INTO one_nonnull VALUES (NULL, 7, 10)", context);

                assertBatchMatchesLegacy(compiler, context, "SELECT k, COUNT(DISTINCT d) FROM empty_t GROUP BY k");
                assertBatchMatchesLegacy(compiler, context, "SELECT COUNT(DISTINCT d) FROM empty_t");
                assertBatchMatchesLegacy(compiler, context, "SELECT k, COUNT(*), SUM(v), COUNT(DISTINCT d) FROM one_t GROUP BY k");
                assertBatchMatchesLegacy(compiler, context, "SELECT k, COUNT(*), SUM(v), COUNT(DISTINCT d) FROM one_nonnull GROUP BY k");

                // Parquet table + bind-variable reuse across executions
                engine.execute("""
                        CREATE TABLE pq AS (
                            SELECT
                                CASE WHEN x % 3 = 0 THEN 229::INT ELSE (x % 300)::INT END AS k,
                                CASE WHEN x % 17 = 0 THEN NULL::LONG ELSE ((x * 29) % 55_000)::LONG END AS d,
                                (x % 10)::INT AS v,
                                timestamp_sequence('2024-03-01T00:00:00.000000Z', 1_000_000L) AS ts
                            FROM long_sequence(120_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """, context);
                engine.execute("ALTER TABLE pq CONVERT PARTITION TO PARQUET WHERE ts >= '2024-03-01'", context);

                assertBatchMatchesLegacy(compiler, context, """
                        SELECT k, COUNT(*) AS c, SUM(v) AS sv, COUNT(DISTINCT d) AS u
                        FROM pq
                        GROUP BY k
                        ORDER BY u DESC, k ASC
                        LIMIT 15
                        """);

                // Reuse compiled factory with changing bind variables
                final BindVariableServiceImpl bindService = new BindVariableServiceImpl(configuration);
                final SqlExecutionContextImpl bindCtx = new SqlExecutionContextImpl(engine, 4)
                        .with(context.getSecurityContext(), bindService, null, -1, null);
                final String bindSql = """
                        SELECT k, COUNT(*) AS c, COUNT(DISTINCT d) AS u
                        FROM pq
                        WHERE v >= $1
                        GROUP BY k
                        ORDER BY u DESC, k ASC
                        LIMIT 10
                        """;
                bindService.setInt(0, 0);
                final String expected0 = runSql(compiler, bindCtx, QueryEngine.LEGACY, bindSql);
                bindService.setInt(0, 5);
                final String expected5 = runSql(compiler, bindCtx, QueryEngine.LEGACY, bindSql);

                bindCtx.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(bindSql, bindCtx).getRecordCursorFactory()) {
                    bindService.setInt(0, 0);
                    Assert.assertEquals(expected0, printFactory(factory, bindCtx));
                    assertZeroTrackedMemory(bindCtx);
                    bindService.setInt(0, 5);
                    Assert.assertEquals(expected5, printFactory(factory, bindCtx));
                    assertZeroTrackedMemory(bindCtx);
                }
            } finally {
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testSameRowCellErrorTieBreakingNonStaticSymbolAndTimestampNano() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 4_096);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                // Non-static computed SYMBOL stays single-stage (executed via shared per-execution Dictionary),
                // and TIMESTAMP_NS runs single-stage on the fixed-width partitioned distinct kernel.
                engine.execute("""
                        CREATE TABLE ns_sym AS (
                            SELECT
                                (x % 32)::INT AS k,
                                concat('v_', x % 500)::VARCHAR AS vc,
                                CASE WHEN x % 17 = 0 THEN NULL::TIMESTAMP_NS ELSE (x * 1_000_000L)::TIMESTAMP_NS END AS ts_ns,
                                timestamp_sequence('2024-04-01T00:00:00.000000Z', 1_000L) AS ts
                            FROM long_sequence(80_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """, context);

                final String nonStaticSymPlan = explainBatch(compiler, context, "SELECT k, COUNT(DISTINCT vc::SYMBOL) FROM ns_sym GROUP BY k");
                Assert.assertFalse(nonStaticSymPlan, nonStaticSymPlan.contains("distinct_arg"));
                assertBatchMatchesLegacy(compiler, context, "SELECT k, COUNT(DISTINCT vc::SYMBOL) FROM ns_sym GROUP BY k ORDER BY k");

                final String tsNanoPlan = explainBatch(compiler, context, "SELECT k, COUNT(DISTINCT ts_ns) FROM ns_sym GROUP BY k");
                TestUtils.assertContains(tsNanoPlan, "count_distinct(ts_ns)");
                Assert.assertFalse(tsNanoPlan, tsNanoPlan.contains("distinct_arg"));
                assertBatchMatchesLegacy(compiler, context, "SELECT k, COUNT(DISTINCT ts_ns) FROM ns_sym GROUP BY k ORDER BY k");

                // Same-row CellError tie-breaking and empty-FILTER short-circuiting after crossing the
                // 256 KiB partitioned-distinct switch threshold (serial 1 worker for deterministic order).
                // Rows 1..75_000 carry unique LONG values across 32 keys (> 256 KiB distinct heap), while
                // row 80_000 fails CHAR -> INT conversion with 'x' in ca and 'y' in cb.
                engine.execute("""
                        CREATE TABLE ce_t AS (
                            SELECT
                                x AS id,
                                (x % 32)::INT AS k,
                                CASE WHEN x = 80_000 THEN 'x' ELSE '1' END AS ca,
                                CASE WHEN x = 80_000 THEN 'y' ELSE '1' END AS cb,
                                x + 5_000_000_000L AS d,
                                (x % 10)::LONG AS v,
                                timestamp_sequence('2024-05-01T00:00:00.000000Z', 1_000L) AS ts
                            FROM long_sequence(85_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """, context);

                try (SqlExecutionContextImpl serialCtx = new SqlExecutionContextImpl(engine, 0)
                        .with(context.getSecurityContext())) {
                    // Rows 1..75_000 activate part_distinct; the later 4_096-row batch holding id = 80_000
                    // has an empty FILTER selection and skips load_input without throwing on cb::INT.
                    assertBatchMatchesLegacy(compiler, serialCtx, """
                            SELECT k, SUM(v), COUNT(DISTINCT d + (cb::INT)) FILTER (WHERE id <= 75_000)
                            FROM ce_t
                            GROUP BY k
                            ORDER BY k
                            """);

                    // Same row (id = 80_000) fails in both SUM and COUNT(DISTINCT): earlier aggregate wins.
                    final String sumFirstSql = "SELECT k, SUM(d + (ca::INT)), COUNT(DISTINCT d + (cb::INT)) FROM ce_t GROUP BY k";
                    final String distFirstSql = "SELECT k, COUNT(DISTINCT d + (cb::INT)), SUM(d + (ca::INT)) FROM ce_t GROUP BY k";

                    final String expectedSumFirst = runExpectingError(compiler, serialCtx, QueryEngine.LEGACY, sumFirstSql);
                    final String actualSumFirst = runExpectingError(compiler, serialCtx, QueryEngine.BATCH, sumFirstSql);
                    TestUtils.assertContains(expectedSumFirst, "inconvertible value: x [CHAR -> INT]");
                    Assert.assertEquals(sumFirstSql, expectedSumFirst, actualSumFirst);
                    assertZeroTrackedMemory(serialCtx);

                    final String expectedDistFirst = runExpectingError(compiler, serialCtx, QueryEngine.LEGACY, distFirstSql);
                    final String actualDistFirst = runExpectingError(compiler, serialCtx, QueryEngine.BATCH, distFirstSql);
                    TestUtils.assertContains(expectedDistFirst, "inconvertible value: y [CHAR -> INT]");
                    Assert.assertEquals(distFirstSql, expectedDistFirst, actualDistFirst);
                    Assert.assertNotEquals(actualSumFirst, actualDistFirst);
                    assertZeroTrackedMemory(serialCtx);
                }
            } finally {
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    private static String runExpectingError(
            SqlCompiler compiler,
            SqlExecutionContext context,
            QueryEngine engine,
            String sql
    ) {
        context.setQueryEngine(engine);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            try (RecordCursor cursor = factory.getCursor(context)) {
                while (cursor.hasNext()) {
                    // drain until error
                }
            }
        } catch (Exception e) {
            return e.getMessage();
        }
        Assert.fail("expected error for: " + sql);
        return "";
    }

    private static void assertZeroTrackedMemory(SqlExecutionContext context) {
        final MemoryTracker tracker = context.getMemoryTracker();
        if (tracker != null) {
            Assert.assertEquals(0, tracker.getUsed());
        }
    }

    private static String explainBatch(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        return runSql(compiler, context, QueryEngine.BATCH, "EXPLAIN " + sql);
    }

    private static String printCursor(RecordCursor cursor, RecordMetadata metadata) {
        final StringSink out = new StringSink();
        CursorPrinter.println(metadata, out);
        final Record record = cursor.getRecord();
        while (cursor.hasNext()) {
            TestUtils.println(record, metadata, out);
        }
        return out.toString();
    }

    private static String printFactory(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(context)) {
            return printCursor(cursor, factory.getMetadata());
        }
    }

    private static String runSql(SqlCompiler compiler, SqlExecutionContext context, QueryEngine engine, String sql) throws SqlException {
        context.setQueryEngine(engine);
        final StringSink out = new StringSink();
        TestUtils.printSql(compiler, context, sql, out);
        return out.toString();
    }

    private void assertBatchMatchesLegacy(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws SqlException {
        final String legacy = runSql(compiler, context, QueryEngine.LEGACY, sql);
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            for (int run = 0; run < 2; run++) {
                final String actual = printFactory(factory, context);
                Assert.assertEquals(sql + " (run " + run + ")", legacy, actual);
                assertZeroTrackedMemory(context);
            }
        }
    }

    private void assertBatchToTopMatchesLegacy(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws SqlException {
        final String legacy = runSql(compiler, context, QueryEngine.LEGACY, sql);
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            try (RecordCursor cursor = factory.getCursor(context)) {
                final RecordMetadata metadata = factory.getMetadata();
                Assert.assertEquals(sql + " (pass 1)", legacy, printCursor(cursor, metadata));
                cursor.toTop();
                Assert.assertEquals(sql + " (after toTop)", legacy, printCursor(cursor, metadata));
            }
            assertZeroTrackedMemory(context);
        }
    }
}
