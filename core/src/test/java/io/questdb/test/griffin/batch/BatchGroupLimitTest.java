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
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.read.ScanReadMode;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.MemoryTracker;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.HashMap;
import java.util.HashSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * End-to-end integration tests for Wave 5E probe-only admission capping on aggregated
 * unordered {@code GROUP BY ... LIMIT N} queries (ClickBench Q17 family).
 */
public class BatchGroupLimitTest extends AbstractCairoTest {

    @Test
    public void testBindVariablesAcrossCachedPlanReexecutions() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                engine.getBatchTestHooks().setSmallDataShared(true);
                createHitsTable(engine, context, 40_000, 6_000);
                final HashMap<String, String> ref = buildFullGroupOracle(
                        compiler,
                        context,
                        "SELECT UserID, SearchPhrase, count(*) c, sum(v) s FROM hits GROUP BY UserID, SearchPhrase",
                        2
                );
                Assert.assertEquals(6_000, ref.size());
                // Independently verify sample group g=1 (x = 1, 6001, ..., 36001 -> 7 rows)
                long g1Sum = 0;
                for (int x = 1; x <= 40_000; x += 6_000) {
                    g1Sum += x % 1_000;
                }
                Assert.assertEquals("7\t" + g1Sum, ref.get((1_000_003L - 50_000L) + "\ts1"));

                final String singleBindSql = "SELECT UserID, SearchPhrase, count(*) c, sum(v) s "
                        + "FROM hits GROUP BY UserID, SearchPhrase LIMIT $1";
                context.setQueryEngine(QueryEngine.BATCH);
                final BindVariableService bvs = context.getBindVariableService();
                bvs.clear();
                bvs.setLong(0, 10L);
                try (RecordCursorFactory factory = compiler.compile(singleBindSql, context).getRecordCursorFactory()) {
                    final long[] limits = {10L, 5_000L, 0L, -5L, 1L, 10L, 200L, 10L};
                    for (long lim : limits) {
                        bvs.setLong(0, lim);
                        final int expectedRows = lim == 0 ? 0 : (int) Math.min(Math.abs(lim), ref.size());
                        assertCursorMatchesOracle(factory, context, 2, expectedRows, ref, "LIMIT $1=" + lim);
                        assertZeroTrackedMemory(context);
                    }
                }

                // Verify that LIMIT $1 = 10 actually caps native peak memory (proving bind variables stay capped).
                // Clear smallDataShared so Phase-1 single-driver admission lead runs as in production.
                final long savedLimit = configuration.getQueryMemoryLimitBytes();
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L << 20);
                engine.getBatchTestHooks().setSmallDataShared(false);
                try {
                    final BindVariableServiceImpl memBvs = new BindVariableServiceImpl(configuration);
                    final SqlExecutionContextImpl memCtx = new SqlExecutionContextImpl(engine, 4);
                    memCtx.with(context.getSecurityContext(), memBvs, null, -1, null);
                    memCtx.setQueryEngine(QueryEngine.BATCH);
                    final long uncappedPeak = measurePeakTrackedMemory(
                            compiler,
                            memCtx,
                            "SELECT UserID, SearchPhrase, count(*) c, sum(v) s FROM hits GROUP BY UserID, SearchPhrase"
                    );
                    memBvs.clear();
                    memBvs.setLong(0, 10L);
                    final long cappedBindPeak = measurePeakTrackedMemory(compiler, memCtx, singleBindSql);
                    Assert.assertTrue(
                            "expected LIMIT $1=10 peak memory (" + cappedBindPeak + ") < uncapped (" + uncappedPeak + ")",
                            cappedBindPeak < uncappedPeak / 2
                    );
                } finally {
                    engine.getBatchTestHooks().setSmallDataShared(true);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, savedLimit);
                }

                final String rangeBindSql = "SELECT UserID, SearchPhrase, count(*) c, sum(v) s "
                        + "FROM hits GROUP BY UserID, SearchPhrase LIMIT $1, $2";
                bvs.clear();
                bvs.setLong(0, 5L);
                bvs.setLong(1, 10L);
                try (RecordCursorFactory factory = compiler.compile(rangeBindSql, context).getRecordCursorFactory()) {
                    final long[][] ranges = {
                            {5L, 10L},
                            {5L, 5L},
                            {0L, 10L},
                            {10L, 5L},
                            {-5L, -1L},
                            {100L, 120L},
                            {0L, 0L},
                    };
                    for (long[] r : ranges) {
                        bvs.setLong(0, r[0]);
                        bvs.setLong(1, r[1]);
                        final long lo = Math.min(Math.abs(r[0]), Math.abs(r[1]));
                        final long hi = Math.max(Math.abs(r[0]), Math.abs(r[1]));
                        final int expectedRows = (int) Math.max(0L, Math.min(hi, ref.size()) - lo);
                        assertCursorMatchesOracle(factory, context, 2, expectedRows, ref, "LIMIT " + r[0] + ", " + r[1]);
                        assertZeroTrackedMemory(context);
                    }
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testExclusionsAndContextsOrderByHavingRollupFusedOuterAgg() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                engine.getBatchTestHooks().setSmallDataShared(true);
                createHitsTable(engine, context, 32_000, 1_500);

                // 1. ORDER BY must NOT cap: verify exact top 10 against Java-computed expected output.
                final StringSink expectedOrderByTop10 = new StringSink();
                expectedOrderByTop10.put("UserID\tSearchPhrase\tc\ts\n");
                for (int g = 1; g <= 10; g++) {
                    long sumV = 0;
                    int cnt = 0;
                    for (int x = g; x <= 32_000; x += 1_500) {
                        sumV += x % 1_000;
                        cnt++;
                    }
                    final long userId = g * 1_000_003L - 50_000L;
                    expectedOrderByTop10.put(userId).put('\t');
                    switch (g % 5) {
                        case 0 -> { /* NULL prints empty */ }
                        case 1 -> expectedOrderByTop10.put("s").put(g);
                        case 2 -> expectedOrderByTop10.put("longer_search_phrase_payload_").put(g);
                        case 3 -> expectedOrderByTop10.put("utf8_🚀_🎉_").put(g);
                        default -> { /* empty string */ }
                    }
                    expectedOrderByTop10.put('\t').put(cnt).put('\t').put(sumV).put('\n');
                }
                assertExactBatchResult(
                        compiler,
                        context,
                        "SELECT UserID, SearchPhrase, count(*) c, sum(v) s "
                                + "FROM hits GROUP BY UserID, SearchPhrase "
                                + "ORDER BY c DESC, UserID ASC NULLS FIRST, SearchPhrase ASC NULLS FIRST LIMIT 10",
                        expectedOrderByTop10.toString()
                );

                // 2. HAVING must NOT cap: every returned row satisfies HAVING and matches full oracle.
                final HashMap<String, String> havingRef = buildFullGroupOracle(
                        compiler,
                        context,
                        "SELECT UserID, SearchPhrase, count(*) c FROM hits GROUP BY UserID, SearchPhrase HAVING count(*) > 20",
                        2
                );
                Assert.assertTrue("expected >10 groups satisfying HAVING", havingRef.size() > 10);
                assertUnorderedMatchesOracle(
                        compiler,
                        context,
                        "SELECT UserID, SearchPhrase, count(*) c FROM hits GROUP BY UserID, SearchPhrase HAVING count(*) > 20 LIMIT 5",
                        2,
                        5,
                        havingRef
                );

                // 3. FusedOuterAgg: LIMIT 1 on outer count(*) must return full distinct UserID count (1500), NOT 1!
                assertExactBatchResult(
                        compiler,
                        context,
                        "SELECT count(*) FROM (SELECT UserID, sum(v) s FROM hits GROUP BY UserID) LIMIT 1",
                        "count\n1500\n"
                );
                // Inner LIMIT 5 capped inside subquery, outer count(*) must return 5.
                assertExactBatchResult(
                        compiler,
                        context,
                        "SELECT count(*) FROM (SELECT UserID, sum(v) s FROM hits GROUP BY UserID LIMIT 5)",
                        "count\n5\n"
                );

                // 4. ROLLUP / GROUPING SETS must NOT cap wrongly: every returned row matches full ROLLUP oracle.
                final HashMap<String, String> rollupRef = buildFullGroupOracle(
                        compiler,
                        context,
                        "SELECT UserID, SearchPhrase, grouping_id(UserID, SearchPhrase) g, count(*) c FROM hits GROUP BY ROLLUP(UserID, SearchPhrase)",
                        3
                );
                assertUnorderedMatchesOracle(
                        compiler,
                        context,
                        "SELECT UserID, SearchPhrase, grouping_id(UserID, SearchPhrase) g, count(*) c FROM hits GROUP BY ROLLUP(UserID, SearchPhrase) LIMIT 10",
                        3,
                        10,
                        rollupRef
                );

                // 5. Rich aggregate mix: FILTER, first, last, first_not_null, last_not_null, avg, min, max, sum, count_distinct.
                final String richBase = "SELECT UserID, SearchPhrase, "
                        + "count(*) c, "
                        + "sum(v) sv, "
                        + "sum(v) FILTER (WHERE flag) sf, "
                        + "avg(d) av, "
                        + "min(v) mnv, "
                        + "max(v) mxv, "
                        + "first(v) fv, "
                        + "last(v) lv, "
                        + "first_not_null(nv) fnn, "
                        + "last_not_null(nv) lnn, "
                        + "count_distinct(tag) cd "
                        + "FROM hits GROUP BY UserID, SearchPhrase";
                final HashMap<String, String> richRef = buildFullGroupOracle(compiler, context, richBase, 2);
                assertUnorderedMatchesOracle(compiler, context, richBase + " LIMIT 10", 2, 10, richRef);
                assertUnorderedMatchesOracle(compiler, context, richBase + " LIMIT 32", 2, 32, richRef);

                // 6. Aggregates that fall back cleanly (approx_median, string_agg).
                final String fallbackBase = "SELECT UserID, approx_median(v) am, string_agg(tag_s, ',') sa FROM hits GROUP BY UserID";
                final HashMap<String, String> fallbackRef = buildFullGroupOracle(compiler, context, fallbackBase, 1);
                assertUnorderedMatchesOracle(compiler, context, fallbackBase + " LIMIT 10", 1, 10, fallbackRef);

                // 7. Projection above GROUP BY under LIMIT.
                final String projBase = "SELECT UserID, SearchPhrase, c * 2 doubled "
                        + "FROM (SELECT UserID, SearchPhrase, count(*) c FROM hits GROUP BY UserID, SearchPhrase)";
                final HashMap<String, String> projRef = buildFullGroupOracle(compiler, context, projBase, 2);
                assertUnorderedMatchesOracle(compiler, context, projBase + " LIMIT 10", 2, 10, projRef);

                // 8. Runtime-constant LIMIT expression (now()-derived): must return exact count matching the expression
                // and every returned group must match the full oracle.
                final HashMap<String, String> userRef = buildFullGroupOracle(
                        compiler,
                        context,
                        "SELECT UserID, count(*) c FROM hits GROUP BY UserID",
                        1
                );
                context.setQueryEngine(QueryEngine.BATCH);
                try (
                        RecordCursorFactory factory = compiler.compile(
                                "SELECT UserID, count(*) c FROM hits GROUP BY UserID LIMIT (now()::LONG % 5) + 3",
                                context
                        ).getRecordCursorFactory();
                        RecordCursor cursor = factory.getCursor(context)
                ) {
                    int count = 0;
                    final RecordMetadata md = factory.getMetadata();
                    final Record rec = cursor.getRecord();
                    final StringSink keySink = new StringSink();
                    final StringSink valSink = new StringSink();
                    while (cursor.hasNext()) {
                        formatColumns(rec, md, 0, 1, keySink);
                        formatColumns(rec, md, 1, md.getColumnCount(), valSink);
                        final String key = keySink.toString();
                        Assert.assertEquals("runtime-constant LIMIT row mismatch for key " + key, userRef.get(key), valSink.toString());
                        count++;
                    }
                    Assert.assertTrue("runtime-constant LIMIT emitted out-of-range rows: " + count, count >= 3 && count <= 7);
                }

                // 9. CTE context containing capped GROUP BY LIMIT.
                final HashMap<String, String> q17Ref = buildFullGroupOracle(
                        compiler,
                        context,
                        "SELECT UserID, SearchPhrase, count(*) c FROM hits GROUP BY UserID, SearchPhrase",
                        2
                );
                final String cteSql = "WITH g AS (SELECT UserID, SearchPhrase, count(*) c FROM hits GROUP BY UserID, SearchPhrase LIMIT 10) "
                        + "SELECT UserID, SearchPhrase, c FROM g";
                assertUnorderedMatchesOracle(compiler, context, cteSql, 2, 10, q17Ref);
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testKeyShapesEmptyLowCardinalityAllNullsParquetAndReadModes() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                engine.getBatchTestHooks().setSmallDataShared(true);
                // 1. Empty table.
                engine.execute("CREATE TABLE empty_t (k LONG, s VARCHAR, v LONG)", context);
                assertExactBatchResult(compiler, context, "SELECT k, s, count(*) FROM empty_t GROUP BY k, s LIMIT 10", "k\ts\tcount\n");

                // 2. All-NULL keys.
                engine.execute(
                        "CREATE TABLE all_null_t AS ("
                                + "SELECT NULL::LONG k, NULL::VARCHAR s, x v FROM long_sequence(10_000)"
                                + ")",
                        context
                );
                assertExactBatchResult(
                        compiler,
                        context,
                        "SELECT k, s, count(*), sum(v) FROM all_null_t GROUP BY k, s LIMIT 10",
                        "k\ts\tcount\tsum\nnull\t\t10000\t50005000\n"
                );

                // 3. Low-cardinality fallback (> ADMISSION_SCAN_ROWS = 65_536 rows, only 5 distinct keys < LIMIT 10).
                engine.execute(
                        "CREATE TABLE low_card_t AS ("
                                + "SELECT (x % 5) k, ('p_' || (x % 5))::VARCHAR s, x v FROM long_sequence(80_000)"
                                + ")",
                        context
                );
                final HashMap<String, String> lowCardRef = new HashMap<>();
                for (int r = 0; r < 5; r++) {
                    long sum = 0;
                    for (int x = (r == 0 ? 5 : r); x <= 80_000; x += 5) {
                        sum += x;
                    }
                    lowCardRef.put(r + "\tp_" + r, "16000\t" + sum);
                }
                assertUnorderedMatchesOracle(
                        compiler,
                        context,
                        "SELECT k, s, count(*), sum(v) FROM low_card_t GROUP BY k, s LIMIT 10",
                        2,
                        5,
                        lowCardRef
                );
                // Selective filter fallback (< cap keys until far into scan).
                final HashMap<String, String> selRef = buildFullGroupOracle(
                        compiler,
                        context,
                        "SELECT k, s, count(*) FROM low_card_t WHERE v % 2_000 = 0 GROUP BY k, s",
                        2
                );
                assertUnorderedMatchesOracle(
                        compiler,
                        context,
                        "SELECT k, s, count(*) FROM low_card_t WHERE v % 2_000 = 0 GROUP BY k, s LIMIT 10",
                        2,
                        selRef.size(),
                        selRef
                );

                // 4. Diverse key shapes: (VARCHAR, VARCHAR), (SYMBOL, INT), (SHORT, BYTE), (DOUBLE, FLOAT).
                engine.execute("""
                        CREATE TABLE shapes_t AS (
                            SELECT
                                CASE WHEN x % 19 = 0 THEN NULL::VARCHAR
                                     WHEN x % 3 = 0 THEN ('a' || (x % 500))::VARCHAR
                                     WHEN x % 3 = 1 THEN ('long_varchar_key_value_' || (x % 500))::VARCHAR
                                     ELSE ('utf8_🚀_' || (x % 500))::VARCHAR END v1,
                                CASE WHEN x % 23 = 0 THEN NULL::VARCHAR ELSE ('b_payload_' || (x % 500))::VARCHAR END v2,
                                CASE WHEN x % 17 = 0 THEN NULL::SYMBOL ELSE ('sym_' || (x % 200))::SYMBOL END sym,
                                (x % 300)::INT ik,
                                ((x % 200) - 100)::SHORT sk,
                                ((x % 100) - 50)::BYTE bk,
                                CASE WHEN x % 29 = 0 THEN NULL::DOUBLE
                                     WHEN x % 29 = 1 THEN -0.0
                                     WHEN x % 29 = 2 THEN 0.0
                                     WHEN x % 29 = 3 THEN 1.0 / 0.0
                                     WHEN x % 29 = 4 THEN -1.0 / 0.0
                                     ELSE (x % 250) * 0.5 END dk,
                                (x % 100)::LONG val,
                                timestamp_sequence(0, 1_000_000) ts
                            FROM long_sequence(30_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """, context);

                final String[][] shapeQueries = {
                        {"SELECT v1, v2, count(*), sum(val) FROM shapes_t GROUP BY v1, v2", "2"},
                        {"SELECT sym, ik, count(*), sum(val) FROM shapes_t GROUP BY sym, ik", "2"},
                        {"SELECT sk, bk, count(*), sum(val) FROM shapes_t GROUP BY sk, bk", "2"},
                        {"SELECT dk, count(*), sum(val) FROM shapes_t GROUP BY dk", "1"},
                };

                // Test native partitions across MMAP, IO, DIRECT_IO + EXPLAIN ANALYZE (deferred-peers task path!).
                for (ScanReadMode mode : new ScanReadMode[]{ScanReadMode.MMAP, ScanReadMode.IO, ScanReadMode.DIRECT_IO}) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode.getName());
                    for (String[] q : shapeQueries) {
                        final int keyCols = Integer.parseInt(q[1]);
                        final HashMap<String, String> ref = buildFullGroupOracle(compiler, context, q[0], keyCols);
                        assertUnorderedMatchesOracle(compiler, context, q[0] + " LIMIT 10", keyCols, 10, ref);
                        assertUnorderedMatchesOracle(compiler, context, q[0] + " LIMIT 25", keyCols, 25, ref);
                    }
                    // Exercise EXPLAIN ANALYZE (non-task-free path with deferred peer launch).
                    assertExplainAnalyzeRunsCleanly(
                            compiler,
                            context,
                            "EXPLAIN ANALYZE SELECT sym, ik, count(*), sum(val) FROM shapes_t GROUP BY sym, ik LIMIT 10"
                    );
                }

                // Convert partitions to Parquet and re-verify!
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, ScanReadMode.MMAP.getName());
                engine.execute("ALTER TABLE shapes_t CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                for (String[] q : shapeQueries) {
                    final int keyCols = Integer.parseInt(q[1]);
                    final HashMap<String, String> ref = buildFullGroupOracle(compiler, context, q[0], keyCols);
                    assertUnorderedMatchesOracle(compiler, context, q[0] + " LIMIT 10", keyCols, 10, ref);
                    assertUnorderedMatchesOracle(compiler, context, q[0] + " LIMIT 32", keyCols, 32, ref);
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testQ17CompositeLongVarcharMultiWorkerAndSingleWorker() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                engine.getBatchTestHooks().setSmallDataShared(true);
                createHitsTable(engine, context, 50_000, 6_500);
                final String baseSql = "SELECT UserID, SearchPhrase, count(*) c FROM hits GROUP BY UserID, SearchPhrase";
                final HashMap<String, String> ref = buildFullGroupOracle(compiler, context, baseSql, 2);
                Assert.assertTrue("expected >5000 distinct groups", ref.size() > 5_000);

                final SqlExecutionContext serialCtx = TestUtils.createSqlExecutionCtx(engine, 1);
                final Object[][] cases = {
                        {"LIMIT 0", 0},
                        {"LIMIT 1", 1},
                        {"LIMIT 10", 10},
                        {"LIMIT 16", 16},
                        {"LIMIT 17", 17},
                        {"LIMIT 64", 64},
                        {"LIMIT 5, 10", 5},
                        {"LIMIT 10, 5", 5},
                        {"LIMIT 5, 5", 0},
                        {"LIMIT -5", 5},
                        {"LIMIT 10000", ref.size()},
                };
                for (SqlExecutionContext ctx : new SqlExecutionContext[]{context, serialCtx}) {
                    for (Object[] c : cases) {
                        final String clause = (String) c[0];
                        final int expectedRows = (Integer) c[1];
                        assertUnorderedMatchesOracle(compiler, ctx, baseSql + " " + clause, 2, expectedRows, ref);
                    }
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testTightMemoryLimitOomAndCancellationMidScan() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                engine.getBatchTestHooks().setSmallDataShared(true);
                createHitsTable(engine, context, 40_000, 5_000);
                final String baseSql = "SELECT UserID, SearchPhrase, count(*) c FROM hits GROUP BY UserID, SearchPhrase";
                final String limSql = baseSql + " LIMIT 10";
                final HashMap<String, String> ref = buildFullGroupOracle(compiler, context, baseSql, 2);

                // 1. Tight memory tracker limits: must either return exact matches or throw OOM cleanly with 0 leaks.
                final long savedLimit = configuration.getQueryMemoryLimitBytes();
                try {
                    for (long limitBytes : new long[]{16 * 1024L, 64 * 1024L, 256 * 1024L, 1024 * 1024L}) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limitBytes);
                        final SqlExecutionContext oomCtx = TestUtils.createSqlExecutionCtx(engine, 4);
                        oomCtx.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = compiler.compile(limSql, oomCtx).getRecordCursorFactory()) {
                            assertCursorMatchesOracle(factory, oomCtx, 2, 10, ref, "limitBytes=" + limitBytes);
                        } catch (CairoException e) {
                            Assert.assertTrue("expected memory limit error, got: " + e.getMessage(), e.isOutOfMemory() || e.getMessage().contains("memory"));
                        }
                        assertZeroTrackedMemory(oomCtx);
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, savedLimit);
                }

                // 2. Mid-scan cancellation on both normal Mode.LEADING and EXPLAIN ANALYZE deferred-peers paths.
                final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
                final SqlExecutionContextImpl cancelCtx = new SqlExecutionContextImpl(engine, 4);
                cancelCtx.with(context.getSecurityContext(), null, null, -1, breaker);
                cancelCtx.setQueryEngine(QueryEngine.BATCH);
                final AtomicInteger steps = new AtomicInteger();
                for (String query : new String[]{limSql, "EXPLAIN ANALYZE " + limSql}) {
                    breaker.reset();
                    steps.set(0);
                    engine.getBatchTestHooks().setNativeStepObserver(() -> {
                        if (steps.incrementAndGet() >= 2) {
                            breaker.cancel();
                        }
                    });
                    try (
                            RecordCursorFactory factory = compiler.compile(query, cancelCtx).getRecordCursorFactory();
                            RecordCursor cursor = factory.getCursor(cancelCtx)
                    ) {
                        while (cursor.hasNext()) {
                            // drain until cancelled or completed
                        }
                    } catch (CairoException e) {
                        Assert.assertTrue("expected cancel exception, got: " + e.getMessage(), e.isInterruption());
                    } finally {
                        engine.getBatchTestHooks().setNativeStepObserver(null);
                    }
                    assertZeroTrackedMemory(cancelCtx);
                }

                // 3. Deterministic memory-cap property: LIMIT 10 uses far less peak native memory than uncapped GROUP BY.
                // Clear smallDataShared so Phase-1 single-driver admission lead runs as in production.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L << 20);
                engine.getBatchTestHooks().setSmallDataShared(false);
                try {
                    final SqlExecutionContext memCtx = TestUtils.createSqlExecutionCtx(engine, 4);
                    memCtx.setQueryEngine(QueryEngine.BATCH);
                    final long uncappedPeak = measurePeakTrackedMemory(compiler, memCtx, baseSql);
                    final long cappedPeak = measurePeakTrackedMemory(compiler, memCtx, limSql);
                    Assert.assertTrue(
                            "expected capped LIMIT 10 peak memory (" + cappedPeak + ") < uncapped (" + uncappedPeak + ")",
                            cappedPeak < uncappedPeak / 2
                    );
                } finally {
                    engine.getBatchTestHooks().setSmallDataShared(true);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, savedLimit);
                }

                // Engine and table remain healthy after OOM and cancellation.
                assertUnorderedMatchesOracle(compiler, context, limSql, 2, 10, ref);
            } finally {
                engine.getBatchTestHooks().setNativeStepObserver(null);
                engine.getBatchTestHooks().setSmallDataShared(false);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testAllKeyTypesAndAdditionalSqlContexts() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                engine.getBatchTestHooks().setSmallDataShared(true);
                engine.execute(
                        "CREATE TABLE all_keys AS ("
                                + "SELECT "
                                + "  CASE WHEN x % 60 = 0 THEN NULL::STRING "
                                + "       WHEN x % 4 = 1 THEN ('s' || (x % 60))::STRING "
                                + "       WHEN x % 4 = 2 THEN ('utf16_long_string_payload_' || (x % 60))::STRING "
                                + "       WHEN x % 4 = 3 THEN ('emoji_🚀_' || (x % 60))::STRING "
                                + "       ELSE ''::STRING END k_str, "
                                + "  CASE WHEN x % 60 = 0 THEN NULL::UUID "
                                + "       ELSE ('00000000-0000-0000-0000-' || lpad((x % 60)::STRING, 12, '0'))::UUID END k_uuid, "
                                + "  CASE WHEN x % 60 = 0 THEN NULL::LONG256 "
                                + "       ELSE ('0x' || lpad((x % 60)::STRING, 16, '0'))::LONG256 END k_l256, "
                                + "  CASE WHEN x % 60 = 0 THEN NULL::DECIMAL(2, 1) ELSE ((x % 9) + 0.5)::DECIMAL(2, 1) END k_dec8, "
                                + "  CASE WHEN x % 60 = 0 THEN NULL::DECIMAL(4, 2) ELSE ((x % 40) + 0.25)::DECIMAL(4, 2) END k_dec16, "
                                + "  CASE WHEN x % 60 = 0 THEN NULL::DECIMAL(9, 2) ELSE ((x % 60) * 100 + 0.75)::DECIMAL(9, 2) END k_dec32, "
                                + "  CASE WHEN x % 60 = 0 THEN NULL::DECIMAL(18, 4) ELSE ((x % 60) * 100000 + 0.1234)::DECIMAL(18, 4) END k_dec64, "
                                + "  CASE WHEN x % 60 = 0 THEN NULL::DECIMAL(30, 4) ELSE ((x % 60) * 100000 + 0.5678)::DECIMAL(30, 4) END k_dec128, "
                                + "  CASE WHEN x % 60 = 0 THEN NULL::DECIMAL(50, 6) ELSE ((x % 60) * 100000 + 0.654321)::DECIMAL(50, 6) END k_dec256, "
                                + "  CASE WHEN x % 60 = 0 THEN NULL::IPV4 ELSE ('10.0.0.' || (x % 60))::IPV4 END k_ipv4, "
                                + "  CASE WHEN x % 60 = 0 THEN NULL::CHAR ELSE substring('ABCDEFGHIJKLMNOPQRSTUVWXYZ', ((x % 26) + 1)::INT, 1)::CHAR END k_char, "
                                + "  CASE WHEN x % 60 = 0 THEN NULL::GEOHASH(6c) "
                                + "       ELSE cast(CASE (x % 6) "
                                + "         WHEN 0 THEN 'sp052w' WHEN 1 THEN 'u4pruy' WHEN 2 THEN 'ezs42e' "
                                + "         WHEN 3 THEN 'gcpvj0' WHEN 4 THEN 'dr5reg' ELSE '9q8yyk' END AS GEOHASH(6c)) END k_geo, "
                                + "  CASE WHEN x % 60 = 0 THEN NULL::FLOAT "
                                + "       WHEN x % 60 = 1 THEN (-0.0)::FLOAT "
                                + "       WHEN x % 60 = 2 THEN (0.0)::FLOAT "
                                + "       ELSE ((x % 60) * 1.5)::FLOAT END k_flt, "
                                + "  (x % 100)::LONG v, "
                                + "  timestamp_sequence(0, 10_000_000L) ts "
                                + "FROM long_sequence(12_000)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );

                // Every exotic key type: STRING, UUID, LONG256, DECIMAL8/16/32/64/128/256, IPV4, CHAR, GEOHASH, FLOAT.
                final String[] keyCols = {
                        "k_str", "k_uuid", "k_l256",
                        "k_dec8", "k_dec16", "k_dec32", "k_dec64", "k_dec128", "k_dec256",
                        "k_ipv4", "k_char", "k_geo", "k_flt"
                };
                for (String col : keyCols) {
                    final String base = "SELECT " + col + ", count(*) c, sum(v) s FROM all_keys GROUP BY " + col;
                    final HashMap<String, String> ref = buildFullGroupOracle(compiler, context, base, 1);
                    final int cap = Math.min(5, ref.size());
                    assertUnorderedMatchesOracle(compiler, context, base + " LIMIT " + cap, 1, cap, ref);
                }

                // Composite STRING + DECIMAL + FLOAT key.
                final String compBase = "SELECT k_str, k_dec64, k_flt, count(*) c, sum(v) s FROM all_keys GROUP BY k_str, k_dec64, k_flt";
                final HashMap<String, String> compRef = buildFullGroupOracle(compiler, context, compBase, 3);
                assertUnorderedMatchesOracle(compiler, context, compBase + " LIMIT 10", 3, Math.min(10, compRef.size()), compRef);

                // Additional SQL contexts:
                // 1. DISTINCT ... LIMIT 10
                final HashMap<String, String> distinctRef = buildFullGroupOracle(
                        compiler,
                        context,
                        "SELECT DISTINCT k_str, k_ipv4 FROM all_keys",
                        2
                );
                assertUnorderedMatchesOracle(
                        compiler,
                        context,
                        "SELECT DISTINCT k_str, k_ipv4 FROM all_keys LIMIT 10",
                        2,
                        Math.min(10, distinctRef.size()),
                        distinctRef
                );

                // 2. SAMPLE BY ... LIMIT 10 (exact Java-computed 1-minute buckets)
                final StringSink expectedSampleBy = new StringSink();
                expectedSampleBy.put("ts\tc\ts\n");
                for (int b = 0; b < 10; b++) {
                    long bucketSum = 0;
                    for (int j = 1; j <= 6; j++) {
                        bucketSum += (6 * b + j) % 100;
                    }
                    MicrosTimestampDriver.INSTANCE.append(expectedSampleBy, b * 60_000_000L);
                    expectedSampleBy.put("\t6\t").put(bucketSum).put('\n');
                }
                assertExactBatchResult(
                        compiler,
                        context,
                        "SELECT ts, count(*) c, sum(v) s FROM all_keys SAMPLE BY 1m LIMIT 10",
                        expectedSampleBy.toString()
                );

                // 3. 0-key unkeyed global aggregate under LIMIT 1
                assertExactBatchResult(
                        compiler,
                        context,
                        "SELECT count(*) c, sum(v) s FROM all_keys LIMIT 1",
                        "c\ts\n12000\t594000\n"
                );

                // 4. UNION ALL, EXCEPT, and INTERSECT containing capped GROUP BY LIMIT subqueries
                final HashMap<String, String> ipv4Ref = buildFullGroupOracle(
                        compiler,
                        context,
                        "SELECT k_ipv4, count(*) c FROM all_keys GROUP BY k_ipv4",
                        1
                );
                context.setQueryEngine(QueryEngine.BATCH);
                for (String setSql : new String[]{
                        "(SELECT k_ipv4, count(*) c FROM all_keys GROUP BY k_ipv4 LIMIT 8) "
                                + "UNION ALL "
                                + "(SELECT k_ipv4, count(*) c FROM all_keys GROUP BY k_ipv4 LIMIT 8)",
                        "(SELECT k_ipv4, count(*) c FROM all_keys GROUP BY k_ipv4 LIMIT 12) "
                                + "EXCEPT "
                                + "(SELECT k_ipv4, count(*) c FROM all_keys GROUP BY k_ipv4 LIMIT 4)",
                        "(SELECT k_ipv4, count(*) c FROM all_keys GROUP BY k_ipv4 LIMIT 12) "
                                + "INTERSECT "
                                + "(SELECT k_ipv4, count(*) c FROM all_keys GROUP BY k_ipv4 LIMIT 60)"
                }) {
                    try (
                            RecordCursorFactory factory = compiler.compile(setSql, context).getRecordCursorFactory();
                            RecordCursor cursor = factory.getCursor(context)
                    ) {
                        final RecordMetadata md = factory.getMetadata();
                        final Record rec = cursor.getRecord();
                        final StringSink kSink = new StringSink();
                        final StringSink vSink = new StringSink();
                        int rows = 0;
                        while (cursor.hasNext()) {
                            formatColumns(rec, md, 0, 1, kSink);
                            formatColumns(rec, md, 1, md.getColumnCount(), vSink);
                            final String key = kSink.toString();
                            Assert.assertEquals(setSql + " mismatch for key " + key, ipv4Ref.get(key), vSink.toString());
                            rows++;
                        }
                        if (setSql.contains("UNION ALL")) {
                            Assert.assertEquals(16, rows);
                        } else if (setSql.contains("INTERSECT")) {
                            Assert.assertEquals(12, rows);
                        } else {
                            Assert.assertTrue("EXCEPT should emit between 8 and 12 rows, got " + rows, rows >= 8 && rows <= 12);
                        }
                    }
                    assertZeroTrackedMemory(context);
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testExplicitIoFrozenPrefilterSkipsPayloadReadBytes() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 16_384);
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                // 160_000 rows across 8 daily partitions with a wide SearchPhrase VARCHAR (~110B/row)
                // and high-cardinality UserID (8B/row).
                engine.execute(
                        "CREATE TABLE hits_io AS ("
                                + "SELECT "
                                + "  ((x * 6364136223846793005L + 1442695040888963407L) % 80_000) UserID, "
                                + "  ('very_long_clickbench_search_phrase_payload_for_explicit_io_read_bytes_verification_' || (x % 40_000))::VARCHAR SearchPhrase, "
                                + "  (x % 1_000)::LONG v, "
                                + "  ('2024-01-01'::TIMESTAMP + ((x - 1) / 20_000) * 86_400_000_000L + ((x - 1) % 20_000) * 1_000L)::TIMESTAMP ts "
                                + "FROM long_sequence(160_000)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                        context
                );
                final String baseSql = "SELECT UserID, SearchPhrase, count(*) c FROM hits_io GROUP BY UserID, SearchPhrase";
                final String sumSql = "SELECT UserID, SearchPhrase, count(*) c, sum(v) s FROM hits_io GROUP BY UserID, SearchPhrase";
                final HashMap<String, String> baseRef = buildFullGroupOracle(compiler, context, baseSql, 2);
                final HashMap<String, String> sumRef = buildFullGroupOracle(compiler, context, sumSql, 2);

                final SqlExecutionContext serialCtx = TestUtils.createSqlExecutionCtx(engine, 1);
                for (ScanReadMode mode : new ScanReadMode[]{ScanReadMode.IO, ScanReadMode.DIRECT_IO}) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode.getName());

                    // Uncapped full scan reads UserID + SearchPhrase.i + SearchPhrase.d (~20 MB).
                    final long uncappedReadBytes = measureExplicitReadBytes(compiler, context, baseSql, 2, baseRef.size(), baseRef);
                    // Capped LIMIT 10 pushes frozen prefilter into IoTableScan/IoMorselSource and skips SearchPhrase!
                    final long cappedReadBytes = measureExplicitReadBytes(compiler, context, baseSql + " LIMIT 10", 2, 10, baseRef);
                    Assert.assertTrue(
                            "mode=" + mode + " expected LIMIT 10 READ_BYTES (" + cappedReadBytes
                                    + ") < uncapped/3 (" + (uncappedReadBytes / 3) + ")",
                            cappedReadBytes > 0 && cappedReadBytes < uncappedReadBytes / 3
                    );

                    // Verify single-worker (Mode.ALONE), multi-worker (Mode.LEADING), Bloom (LIMIT 32), and sum(v).
                    for (SqlExecutionContext ctx : new SqlExecutionContext[]{context, serialCtx}) {
                        assertUnorderedMatchesOracle(compiler, ctx, baseSql + " LIMIT 1", 2, 1, baseRef);
                        assertUnorderedMatchesOracle(compiler, ctx, baseSql + " LIMIT 10", 2, 10, baseRef);
                        assertUnorderedMatchesOracle(compiler, ctx, baseSql + " LIMIT 16", 2, 16, baseRef);
                        assertUnorderedMatchesOracle(compiler, ctx, baseSql + " LIMIT 17", 2, 17, baseRef);
                        assertUnorderedMatchesOracle(compiler, ctx, baseSql + " LIMIT 64", 2, 64, baseRef);
                        assertUnorderedMatchesOracle(compiler, ctx, sumSql + " LIMIT 10", 2, 10, sumRef);
                    }
                    assertExplainAnalyzeRunsCleanly(compiler, context, "EXPLAIN ANALYZE " + baseSql + " LIMIT 10");
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, ScanReadMode.MMAP.getName());
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testExplicitIoFrozenPrefilterAbsentSkewedLowCardAndFaults() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 8_192);
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
        final AtomicBoolean failNextPayloadRead = new AtomicBoolean();
        final ConcurrentHashMap<Long, Boolean> openColumnFds = new ConcurrentHashMap<>();
        final TestFilesFacadeImpl faultFf = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                openColumnFds.remove(fd);
                return super.close(fd);
            }

            @Override
            public long openRODirect(LPSZ name) {
                final long fd = super.openRODirect(name);
                if (fd >= 0 && (Utf8s.endsWithAscii(name, ".d") || Utf8s.endsWithAscii(name, ".i"))) {
                    openColumnFds.put(fd, Utf8s.containsAscii(name, "SearchPhrase"));
                }
                return fd;
            }

            @Override
            public long openRONoCache(LPSZ name) {
                final long fd = super.openRONoCache(name);
                if (fd >= 0 && (Utf8s.endsWithAscii(name, ".d") || Utf8s.endsWithAscii(name, ".i"))) {
                    openColumnFds.put(fd, Utf8s.containsAscii(name, "SearchPhrase"));
                }
                return fd;
            }

            @Override
            public long read(long fd, long buf, long len, long offset) {
                if (Boolean.TRUE.equals(openColumnFds.get(fd)) && failNextPayloadRead.compareAndSet(true, false)) {
                    return -1;
                }
                return super.read(fd, buf, len, offset);
            }
        };

        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(faultFf, () -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                // 1. Table with ALTER TABLE ADD COLUMN: earlier partitions have absent key column (NULL)!
                engine.execute(
                        "CREATE TABLE absent_io AS ("
                                + "SELECT ('payload_' || (x % 500))::VARCHAR SearchPhrase, "
                                + "  (x % 100)::LONG v, "
                                + "  ('2024-01-01'::TIMESTAMP + ((x - 1) / 10_000) * 86_400_000_000L + ((x - 1) % 10_000) * 1_000L)::TIMESTAMP ts "
                                + "FROM long_sequence(20_000)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                        context
                );
                engine.execute("ALTER TABLE absent_io ADD COLUMN UserID LONG", context);
                // Append partition 3 with populated UserID (both NULL and non-NULL) so frozen keys can contain NULL or not.
                engine.execute(
                        "INSERT INTO absent_io "
                                + "SELECT ('payload_p3_' || (x % 500))::VARCHAR, (x % 100)::LONG, "
                                + "  ('2024-01-03'::TIMESTAMP + (x - 1) * 1_000L)::TIMESTAMP, "
                                + "  CASE WHEN x % 50 = 0 THEN NULL::LONG ELSE x % 5_000 END "
                                + "FROM long_sequence(20_000)",
                        context
                );
                final String absentSql = "SELECT UserID, SearchPhrase, count(*) c, sum(v) s FROM absent_io GROUP BY UserID, SearchPhrase";
                final HashMap<String, String> absentRef = buildFullGroupOracle(compiler, context, absentSql, 2);

                // 2. Skewed high-hit-rate table (UserID always 7 -> triggers adaptive dense fallback!).
                engine.execute(
                        "CREATE TABLE skewed_io AS ("
                                + "SELECT 7L UserID, ('skew_phrase_' || (x % 500))::VARCHAR SearchPhrase, "
                                + "  x::LONG v, "
                                + "  ('2024-01-01'::TIMESTAMP + ((x - 1) / 10_000) * 86_400_000_000L + ((x - 1) % 10_000) * 1_000L)::TIMESTAMP ts "
                                + "FROM long_sequence(40_000)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                        context
                );
                final String skewedSql = "SELECT UserID, SearchPhrase, count(*) c, sum(v) s FROM skewed_io GROUP BY UserID, SearchPhrase";
                final HashMap<String, String> skewedRef = buildFullGroupOracle(compiler, context, skewedSql, 2);

                // 3. Low-cardinality table (< cap distinct groups across > ADMISSION_SCAN_ROWS -> STATE_DISABLED fallback).
                engine.execute(
                        "CREATE TABLE lowcard_io AS ("
                                + "SELECT (x % 4)::LONG UserID, ('low_' || (x % 4))::VARCHAR SearchPhrase, "
                                + "  ('2024-01-01'::TIMESTAMP + ((x - 1) / 25_000) * 86_400_000_000L + ((x - 1) % 25_000) * 1_000L)::TIMESTAMP ts "
                                + "FROM long_sequence(75_000)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                        context
                );
                final String lowCardSql = "SELECT UserID, SearchPhrase, count(*) c FROM lowcard_io GROUP BY UserID, SearchPhrase";
                final HashMap<String, String> lowCardRef = buildFullGroupOracle(compiler, context, lowCardSql, 2);

                // 4. Mixed native + Parquet partitions table.
                engine.execute(
                        "CREATE TABLE mix_q17 AS ("
                                + "SELECT (x % 3_000)::LONG UserID, ('mix_phrase_long_value_' || (x % 1_500))::VARCHAR SearchPhrase, "
                                + "  ('2024-01-01'::TIMESTAMP + ((x - 1) / 10_000) * 86_400_000_000L + ((x - 1) % 10_000) * 1_000L)::TIMESTAMP ts "
                                + "FROM long_sequence(40_000)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                        context
                );
                engine.execute("ALTER TABLE mix_q17 CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'", context);
                final String mixSql = "SELECT UserID, SearchPhrase, count(*) c FROM mix_q17 GROUP BY UserID, SearchPhrase";
                final HashMap<String, String> mixRef = buildFullGroupOracle(compiler, context, mixSql, 2);

                // 5. Sparse multi-partition native table for sparse-payload OOM, fault injection, and backward-scan coverage.
                engine.execute(
                        "CREATE TABLE sparse_io AS ("
                                + "SELECT ((x * 6364136223846793005L + 1442695040888963407L) % 20_000) UserID, "
                                + "  ('sparse_search_phrase_payload_for_fault_and_oom_tests_' || (x % 10_000))::VARCHAR SearchPhrase, "
                                + "  ('2024-01-01'::TIMESTAMP + ((x - 1) / 10_000) * 86_400_000_000L + ((x - 1) % 10_000) * 1_000L)::TIMESTAMP ts "
                                + "FROM long_sequence(60_000)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                        context
                );
                final String sparseSql = "SELECT UserID, SearchPhrase, count(*) c FROM sparse_io GROUP BY UserID, SearchPhrase";
                final HashMap<String, String> sparseRef = buildFullGroupOracle(compiler, context, sparseSql, 2);

                for (ScanReadMode mode : new ScanReadMode[]{ScanReadMode.IO, ScanReadMode.DIRECT_IO}) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode.getName());
                    assertUnorderedMatchesOracle(compiler, context, absentSql + " LIMIT 10", 2, 10, absentRef);
                    assertUnorderedMatchesOracle(compiler, context, skewedSql + " LIMIT 10", 2, 10, skewedRef);
                    assertUnorderedMatchesOracle(compiler, context, lowCardSql + " LIMIT 10", 2, 4, lowCardRef);
                    assertUnorderedMatchesOracle(compiler, context, mixSql + " LIMIT 10", 2, 10, mixRef);
                    assertUnorderedMatchesOracle(compiler, context, sparseSql + " LIMIT 10", 2, 10, sparseRef);

                    // Tight MemoryTracker OOM under explicit IO on BOTH sparse prefilter and skewed dense fallback: 0 leaked memory, 0 leaked FDs!
                    final long savedLimit = configuration.getQueryMemoryLimitBytes();
                    try {
                        for (String oomSql : new String[]{sparseSql + " LIMIT 10", skewedSql + " LIMIT 10"}) {
                            final HashMap<String, String> targetRef = oomSql.startsWith("SELECT UserID, SearchPhrase, count(*) c FROM sparse_io") ? sparseRef : skewedRef;
                            for (long limitBytes : new long[]{32 * 1024L, 128 * 1024L, 512 * 1024L}) {
                                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limitBytes);
                                final SqlExecutionContext oomCtx = TestUtils.createSqlExecutionCtx(engine, 4);
                                oomCtx.setQueryEngine(QueryEngine.BATCH);
                                try (RecordCursorFactory factory = compiler.compile(oomSql, oomCtx).getRecordCursorFactory()) {
                                    assertCursorMatchesOracle(factory, oomCtx, 2, 10, targetRef, mode + " limit=" + limitBytes);
                                } catch (CairoException e) {
                                    Assert.assertTrue("expected OOM, got: " + e.getMessage(), e.isOutOfMemory() || e.getMessage().contains("memory"));
                                }
                                assertZeroTrackedMemory(oomCtx);
                                Assert.assertTrue(engine.getFileReadPool().awaitIdle(10_000));
                                Assert.assertTrue("leaked FDs after OOM: " + openColumnFds, openColumnFds.isEmpty());
                            }
                        }
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, savedLimit);
                    }

                    // Injected payload read failure under explicit IO on BOTH sparse prefilter and skewed dense fallback: 0 FDs & 0 memory leaked!
                    for (String faultSql : new String[]{sparseSql + " LIMIT 10", skewedSql + " LIMIT 10"}) {
                        failNextPayloadRead.set(true);
                        context.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = compiler.compile(faultSql, context).getRecordCursorFactory()) {
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                while (cursor.hasNext()) {
                                    // drain until read fault fires
                                }
                            }
                            Assert.fail("expected injected read failure on " + mode + " sql=" + faultSql);
                        } catch (CairoException e) {
                            Assert.assertTrue(e.getMessage().contains("could not read column file"));
                        } finally {
                            failNextPayloadRead.set(false);
                        }
                        assertZeroTrackedMemory(context);
                        Assert.assertTrue(engine.getFileReadPool().awaitIdle(10_000));
                        Assert.assertTrue("leaked FDs after read fault: " + openColumnFds, openColumnFds.isEmpty());
                    }

                    // Mid-scan cancellation under explicit-IO prefilter: 0 FDs & 0 memory leaked!
                    final AtomicInteger cancelReadBudget = new AtomicInteger(3);
                    final AtomicBoolean cancelTripped = new AtomicBoolean();
                    final io.questdb.cairo.sql.SqlExecutionCircuitBreaker cancelBreaker = new AtomicBooleanCircuitBreaker(engine) {
                        @Override
                        public boolean checkIfTripped() {
                            return cancelTripped.get() || super.checkIfTripped();
                        }

                        @Override
                        public int getState() {
                            return cancelTripped.get() ? STATE_CANCELLED : super.getState();
                        }

                        @Override
                        public void statefulThrowExceptionIfTrippedNoThrottle() {
                            if (cancelTripped.get() || cancelReadBudget.decrementAndGet() <= 0) {
                                cancelTripped.set(true);
                                throw CairoException.queryCancelled(-1);
                            }
                            super.statefulThrowExceptionIfTrippedNoThrottle();
                        }
                    };
                    final SqlExecutionContextImpl cancelCtx = new SqlExecutionContextImpl(engine, 4);
                    cancelCtx.with(context.getSecurityContext(), null, null, -1, cancelBreaker);
                    cancelCtx.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sparseSql + " LIMIT 10", cancelCtx).getRecordCursorFactory()) {
                        try (RecordCursor cursor = factory.getCursor(cancelCtx)) {
                            while (cursor.hasNext()) {
                                // drain until cancelled
                            }
                        }
                        Assert.fail("expected cancellation on " + mode);
                    } catch (CairoException e) {
                        Assert.assertTrue("expected interruption, got: " + e.getMessage(), e.isInterruption());
                    }
                    assertZeroTrackedMemory(cancelCtx);
                    Assert.assertTrue(engine.getFileReadPool().awaitIdle(10_000));
                    Assert.assertTrue("leaked FDs after cancel: " + openColumnFds, openColumnFds.isEmpty());

                    // Tables remain healthy after fault injection and cancellation.
                    assertUnorderedMatchesOracle(compiler, context, sparseSql + " LIMIT 10", 2, 10, sparseRef);
                    assertUnorderedMatchesOracle(compiler, context, skewedSql + " LIMIT 10", 2, 10, skewedRef);
                }
            } finally {
                failNextPayloadRead.set(false);
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, ScanReadMode.MMAP.getName());
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testExplicitIoBytePrefilterWidePayloadUnderTightMemoryLimit() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 32_768);
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                // 1. Sparse 1-byte BYTE prefilter key + wide (~320B) VARCHAR payload across 4 partitions.
                engine.execute(
                        "CREATE TABLE byte_sparse AS ("
                                + "SELECT ((x * 37) % 120)::BYTE b, "
                                + "  rpad(('sparse_b_' || (x % 500))::VARCHAR, 320, 'p')::VARCHAR SearchPhrase, "
                                + "  ('2024-01-01'::TIMESTAMP + ((x - 1) / 20_000) * 86_400_000_000L + ((x - 1) % 20_000) * 1_000L)::TIMESTAMP ts "
                                + "FROM long_sequence(80_000)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                        context
                );
                // 2. Skewed dense 1-byte BYTE key (always 7) -> triggers chunked emitPrefilterFullBatch + dense fallback.
                engine.execute(
                        "CREATE TABLE byte_dense AS ("
                                + "SELECT 7::BYTE b, "
                                + "  rpad(('dense_b_' || (x % 400))::VARCHAR, 320, 'd')::VARCHAR SearchPhrase, "
                                + "  ('2024-01-01'::TIMESTAMP + ((x - 1) / 20_000) * 86_400_000_000L + ((x - 1) % 20_000) * 1_000L)::TIMESTAMP ts "
                                + "FROM long_sequence(80_000)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                        context
                );
                // 3. Absent BYTE key (ALTER TABLE ADD COLUMN -> canonical 0 on earlier partitions) -> MATCH_ALL chunked emit.
                engine.execute(
                        "CREATE TABLE byte_absent AS ("
                                + "SELECT rpad(('abs_b_' || (x % 300))::VARCHAR, 320, 'a')::VARCHAR SearchPhrase, "
                                + "  ('2024-01-01'::TIMESTAMP + ((x - 1) / 20_000) * 86_400_000_000L + ((x - 1) % 20_000) * 1_000L)::TIMESTAMP ts "
                                + "FROM long_sequence(40_000)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                        context
                );
                engine.execute("ALTER TABLE byte_absent ADD COLUMN b BYTE", context);
                engine.execute(
                        "INSERT INTO byte_absent "
                                + "SELECT rpad(('abs_p3_' || (x % 300))::VARCHAR, 320, 'z')::VARCHAR, "
                                + "  ('2024-01-03'::TIMESTAMP + (x - 1) * 1_000L)::TIMESTAMP, "
                                + "  (x % 60)::BYTE "
                                + "FROM long_sequence(20_000)",
                        context
                );

                final String sparseSql = "SELECT b, SearchPhrase, count(*) c FROM byte_sparse GROUP BY b, SearchPhrase";
                final String denseSql = "SELECT b, SearchPhrase, count(*) c FROM byte_dense GROUP BY b, SearchPhrase";
                final String absentSql = "SELECT b, SearchPhrase, count(*) c FROM byte_absent GROUP BY b, SearchPhrase";
                final HashMap<String, String> sparseRef = buildFullGroupOracle(compiler, context, sparseSql, 2);
                final HashMap<String, String> denseRef = buildFullGroupOracle(compiler, context, denseSql, 2);
                final HashMap<String, String> absentRef = buildFullGroupOracle(compiler, context, absentSql, 2);

                final long savedLimit = configuration.getQueryMemoryLimitBytes();
                try {
                    for (ScanReadMode mode : new ScanReadMode[]{ScanReadMode.IO, ScanReadMode.DIRECT_IO}) {
                        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode.getName());

                        // Moderate memory limit (6 MiB): chunked emitPrefilterFullBatch & prefilterRowBytes MUST succeed cleanly!
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 6L << 20);
                        final SqlExecutionContext boundedCtx = TestUtils.createSqlExecutionCtx(engine, 4);
                        boundedCtx.setQueryEngine(QueryEngine.BATCH);
                        assertUnorderedMatchesOracle(compiler, boundedCtx, sparseSql + " LIMIT 10", 2, 10, sparseRef);
                        assertUnorderedMatchesOracle(compiler, boundedCtx, sparseSql + " LIMIT 32", 2, 32, sparseRef);
                        assertUnorderedMatchesOracle(compiler, boundedCtx, denseSql + " LIMIT 10", 2, 10, denseRef);
                        assertUnorderedMatchesOracle(compiler, boundedCtx, absentSql + " LIMIT 10", 2, 10, absentRef);

                        // Tight memory limits: must either succeed with exact oracle parity or fail cleanly with OOM & 0 leaks.
                        for (long limitBytes : new long[]{64 * 1024L, 256 * 1024L, 1024 * 1024L}) {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limitBytes);
                            for (int q = 0; q < 3; q++) {
                                final String sql = q == 0 ? sparseSql + " LIMIT 10" : q == 1 ? denseSql + " LIMIT 10" : absentSql + " LIMIT 10";
                                final HashMap<String, String> ref = q == 0 ? sparseRef : q == 1 ? denseRef : absentRef;
                                final SqlExecutionContext tightCtx = TestUtils.createSqlExecutionCtx(engine, 4);
                                tightCtx.setQueryEngine(QueryEngine.BATCH);
                                try (RecordCursorFactory factory = compiler.compile(sql, tightCtx).getRecordCursorFactory()) {
                                    assertCursorMatchesOracle(factory, tightCtx, 2, 10, ref, mode + " limit=" + limitBytes);
                                } catch (CairoException e) {
                                    Assert.assertTrue("expected OOM, got: " + e.getMessage(), e.isOutOfMemory() || e.getMessage().contains("memory"));
                                }
                                assertZeroTrackedMemory(tightCtx);
                                Assert.assertTrue(engine.getFileReadPool().awaitIdle(10_000));
                            }
                        }
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, savedLimit);
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, ScanReadMode.MMAP.getName());
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    private static long measureExplicitReadBytes(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            int keyColumnCount,
            int expectedRowCount,
            HashMap<String, String> oracle
    ) throws Exception {
        context.setQueryEngine(QueryEngine.BATCH);
        try (
                BatchMetrics metrics = BatchMetrics.open();
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            verifyCursorPass(cursor, factory.getMetadata(), keyColumnCount, expectedRowCount, oracle, sql);
            return metrics.metrics().getMetric(PlanAnalysis.Metric.READ_BYTES);
        } finally {
            assertZeroTrackedMemory(context);
        }
    }

    private static void assertCursorMatchesOracle(
            RecordCursorFactory factory,
            SqlExecutionContext context,
            int keyColumnCount,
            int expectedRowCount,
            HashMap<String, String> oracle,
            String label
    ) throws SqlException {
        final RecordMetadata meta = factory.getMetadata();
        // Run twice to verify renew() reuse on cached factory; also verify cursor.toTop() on each run.
        for (int run = 0; run < 2; run++) {
            try (RecordCursor cursor = factory.getCursor(context)) {
                verifyCursorPass(cursor, meta, keyColumnCount, expectedRowCount, oracle, label + " run=" + run);
                cursor.toTop();
                verifyCursorPass(cursor, meta, keyColumnCount, expectedRowCount, oracle, label + " toTop run=" + run);
            }
            assertZeroTrackedMemory(context);
        }
    }

    private static void assertExactBatchResult(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected
    ) throws SqlException {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            for (int run = 0; run < 2; run++) {
                final StringSink batchOut = new StringSink();
                try (RecordCursor cursor = factory.getCursor(context)) {
                    printCursor(cursor, factory.getMetadata(), batchOut);
                    Assert.assertEquals(sql + " run=" + run, expected, batchOut.toString());
                    cursor.toTop();
                    final StringSink toTopOut = new StringSink();
                    printCursor(cursor, factory.getMetadata(), toTopOut);
                    Assert.assertEquals(sql + " toTop run=" + run, expected, toTopOut.toString());
                }
                assertZeroTrackedMemory(context);
            }
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static void assertExplainAnalyzeRunsCleanly(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws SqlException {
        context.setQueryEngine(QueryEngine.BATCH);
        final StringSink sink = new StringSink();
        TestUtils.printSql(compiler, context, sql, sink);
        Assert.assertTrue("expected non-empty EXPLAIN ANALYZE output", sink.length() > 0);
        assertZeroTrackedMemory(context);
    }

    private static void assertUnorderedMatchesOracle(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            int keyColumnCount,
            int expectedRowCount,
            HashMap<String, String> oracle
    ) throws SqlException {
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            assertCursorMatchesOracle(factory, context, keyColumnCount, expectedRowCount, oracle, sql);
        }
    }

    private static void assertZeroTrackedMemory(SqlExecutionContext context) {
        final MemoryTracker tracker = context.getMemoryTracker();
        if (tracker != null) {
            Assert.assertEquals("leaked query tracked memory", 0L, tracker.getUsed());
        }
    }

    private static HashMap<String, String> buildFullGroupOracle(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            int keyColumnCount
    ) throws SqlException {
        final HashMap<String, String> map = new HashMap<>();
        final String prevMode = configuration.getBatchReadMode().getName();
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, ScanReadMode.MMAP.getName());
        try (SqlExecutionContextImpl serialCtx = new SqlExecutionContextImpl(context.getCairoEngine(), 1)) {
            serialCtx.with(context.getSecurityContext(), context.getBindVariableService(), null, -1, null);
            serialCtx.setQueryEngine(QueryEngine.BATCH);
            try (
                    RecordCursorFactory factory = compiler.compile(sql, serialCtx).getRecordCursorFactory();
                    RecordCursor cursor = factory.getCursor(serialCtx)
            ) {
                final RecordMetadata meta = factory.getMetadata();
                final Record record = cursor.getRecord();
                final StringSink keySink = new StringSink();
                final StringSink valSink = new StringSink();
                while (cursor.hasNext()) {
                    formatColumns(record, meta, 0, keyColumnCount, keySink);
                    formatColumns(record, meta, keyColumnCount, meta.getColumnCount(), valSink);
                    final String prev = map.put(keySink.toString(), valSink.toString());
                    Assert.assertNull("duplicate key in oracle: " + keySink, prev);
                }
            }
        } finally {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, prevMode);
        }
        return map;
    }

    private static void createHitsTable(
            io.questdb.cairo.CairoEngine engine,
            SqlExecutionContext context,
            int rows,
            int distinctGroups
    ) throws SqlException {
        engine.execute("DROP TABLE IF EXISTS hits", context);
        engine.execute(
                "CREATE TABLE hits AS ("
                        + "SELECT "
                        + "CASE WHEN (x % " + distinctGroups + ") = 0 THEN NULL::LONG "
                        + "ELSE ((x % " + distinctGroups + ") * 1_000_003L - 50_000L) END UserID, "
                        + "CASE WHEN (x % " + distinctGroups + ") % 5 = 0 THEN NULL::VARCHAR "
                        + "WHEN (x % " + distinctGroups + ") % 5 = 1 THEN ('s' || (x % " + distinctGroups + "))::VARCHAR "
                        + "WHEN (x % " + distinctGroups + ") % 5 = 2 THEN ('longer_search_phrase_payload_' || (x % " + distinctGroups + "))::VARCHAR "
                        + "WHEN (x % " + distinctGroups + ") % 5 = 3 THEN ('utf8_🚀_🎉_' || (x % " + distinctGroups + "))::VARCHAR "
                        + "ELSE ''::VARCHAR END SearchPhrase, "
                        + "(x % 1_000)::LONG v, "
                        + "CASE WHEN x % 7 = 0 THEN NULL::LONG ELSE (x % 500)::LONG END nv, "
                        + "(x % 3 = 0) flag, "
                        + "((x % 100) * 0.25)::DOUBLE d, "
                        + "(x % 17)::INT tag, "
                        + "('t' || (x % 5))::VARCHAR tag_s, "
                        + "timestamp_sequence(0, 1_000) ts "
                        + "FROM long_sequence(" + rows + ")"
                        + ") TIMESTAMP(ts) PARTITION BY DAY",
                context
        );
    }

    private static void formatColumns(
            Record record,
            RecordMetadata meta,
            int from,
            int to,
            StringSink sink
    ) {
        sink.clear();
        for (int i = from; i < to; i++) {
            if (i > from) {
                sink.put('\t');
            }
            CursorPrinter.printColumn(record, meta, i, sink, false, false, "<NULL>");
        }
    }

    private static long measurePeakTrackedMemory(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws SqlException {
        long peak = 0;
        try (
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            final MemoryTracker tracker = context.getMemoryTracker();
            Assert.assertNotNull(tracker);
            while (cursor.hasNext()) {
                peak = Math.max(peak, tracker.getUsed());
            }
            peak = Math.max(peak, tracker.getUsed());
        }
        assertZeroTrackedMemory(context);
        return peak;
    }

    private static void printCursor(RecordCursor cursor, RecordMetadata meta, StringSink out) {
        CursorPrinter.println(meta, out);
        final Record record = cursor.getRecord();
        while (cursor.hasNext()) {
            TestUtils.println(record, meta, out);
        }
    }

    private static String verifyCursorPass(
            RecordCursor cursor,
            RecordMetadata meta,
            int keyColumnCount,
            int expectedRowCount,
            HashMap<String, String> oracle,
            String label
    ) {
        final HashSet<String> seenKeys = new HashSet<>();
        final StringSink keySink = new StringSink();
        final StringSink valSink = new StringSink();
        final StringSink transcript = new StringSink();
        final Record record = cursor.getRecord();
        int rows = 0;
        while (cursor.hasNext()) {
            formatColumns(record, meta, 0, keyColumnCount, keySink);
            formatColumns(record, meta, keyColumnCount, meta.getColumnCount(), valSink);
            final String key = keySink.toString();
            final String val = valSink.toString();
            Assert.assertTrue(label + ": duplicate group key emitted: " + key, seenKeys.add(key));
            final String expectedVal = oracle.get(key);
            Assert.assertNotNull(label + ": emitted unknown group key: " + key, expectedVal);
            Assert.assertEquals(label + ": aggregate mismatch for key=" + key, expectedVal, val);
            transcript.put(key).put('\t').put(val).put('\n');
            rows++;
        }
        Assert.assertEquals(label + ": row count mismatch", expectedRowCount, rows);
        return transcript.toString();
    }

    @Test
    public void testHighMatchLimit900Of1000AndDecimalOverflowExclusion() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                engine.getBatchTestHooks().setSmallDataShared(true);
                createHitsTable(engine, context, 40_000, 1_000);

                // P1-27: high-match GROUP BY k1000 LIMIT 900 auto-disables admission cap and matches full oracle.
                final String singleSql = "SELECT UserID, count(*) c, sum(v) s FROM hits GROUP BY UserID";
                final HashMap<String, String> singleRef = buildFullGroupOracle(compiler, context, singleSql, 1);
                Assert.assertEquals(1_000, singleRef.size());
                assertUnorderedMatchesOracle(compiler, context, singleSql + " LIMIT 900", 1, 900, singleRef);

                final String pairSql = "SELECT UserID, SearchPhrase, count(*) c, sum(v) s FROM hits GROUP BY UserID, SearchPhrase";
                final HashMap<String, String> pairRef = buildFullGroupOracle(compiler, context, pairSql, 2);
                Assert.assertEquals(1_000, pairRef.size());
                assertUnorderedMatchesOracle(compiler, context, pairSql + " LIMIT 900", 2, 900, pairRef);

                // L1: SUM/AVG over high-magnitude DECIMAL must not falsely overflow via a shared dummy slot under LIMIT.
                engine.execute(
                        "CREATE TABLE dec_lim AS ("
                                + "SELECT (x % 1_000)::LONG k, "
                                + "CASE WHEN x <= 1_000 THEN 5000000000000000000000000000000000000m ELSE 1m END::DECIMAL(38, 0) d, "
                                + "timestamp_sequence(0, 1_000) ts "
                                + "FROM long_sequence(10_000)"
                                + ") TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );
                final String decBase = "SELECT k, sum(d) sd, avg(d) ad, min(d) mnd, max(d) mxd FROM dec_lim GROUP BY k";
                final HashMap<String, String> decRef = buildFullGroupOracle(compiler, context, decBase, 1);
                Assert.assertEquals(1_000, decRef.size());
                assertUnorderedMatchesOracle(compiler, context, decBase + " LIMIT 10", 1, 10, decRef);
                assertUnorderedMatchesOracle(compiler, context, decBase + " LIMIT 900", 1, 900, decRef);
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }
}
