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
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Deterministic tests for:
 * <ul>
 *   <li>Paged bitset and parallel page merge in {@code CountDistinctSymbol} above 262,144 symbols.</li>
 *   <li>Bounded forward first-N guard on {@code groupLimit} so negative and large LIMITs over DISTINCT use parallel HashGroups.</li>
 *   <li>O(1) {@code RowCount} through {@code PhysicalWindowInput} and unbounded {@code PhysicalSortedInput}.</li>
 *   <li>Parallel {@code PhysicalSortedInput} stream-key ordering after parallel aggregates.</li>
 *   <li>Single evaluation of sort payload projections above volatile/random expressions under ORDER BY ... LIMIT.</li>
 * </ul>
 */
public class BatchCountDistinctSymbolAndSortScalingTest extends AbstractCairoTest {

    @Test
    public void testCountDistinctSymbolPagedBitsetLargeCardinalityAndParallelMerge() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 8_192);
        final TestWorkerPool pool = new TestWorkerPool(8, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, rootCtx) -> {
            try {
                final int totalRows = 360_000;
            final int largeMod = 300_000;
            final int smallMod = 40;
            final int paged2Mod = 280_000;
                engine.execute(
                        "CREATE TABLE sym_big (" +
                                "id LONG, " +
                                "s_large SYMBOL CAPACITY 524288, " +
                                "s_small SYMBOL CAPACITY 64, " +
                                "s_paged2 SYMBOL CAPACITY 524288, " +
                                "ts TIMESTAMP" +
                                ") TIMESTAMP(ts) PARTITION BY DAY",
                        rootCtx
                );
                engine.execute(
                        "INSERT INTO sym_big " +
                                "SELECT " +
                                "x AS id, " +
                                "CASE WHEN x % 11 = 0 THEN NULL ELSE concat('L', (x - 1) % " + largeMod + ") END AS s_large, " +
                                "CASE WHEN x % 7 = 0 THEN NULL ELSE concat('S', (x - 1) % " + smallMod + ") END AS s_small, " +
                                "CASE WHEN x % 13 = 0 THEN NULL ELSE concat('P', (x - 1) % " + paged2Mod + ") END AS s_paged2, " +
                                "timestamp_sequence('2024-01-01', 1_000_000L) AS ts " +
                                "FROM long_sequence(" + totalRows + ")",
                        rootCtx
                );

            // Independent plain-Java oracle for every query predicate.
            final long expFullLarge = expectedDistinct(totalRows, largeMod, 11, 1, totalRows, 1);
            final long expPartialLarge = expectedDistinct(totalRows, largeMod, 11, 1, 290_000, 1);
            final long expPartialSmall = expectedDistinct(totalRows, smallMod, 7, 1, 290_000, 1);
            final long expPartialPaged2 = expectedDistinct(totalRows, paged2Mod, 13, 1, 290_000, 1);
            final long expSparseLarge = expectedDistinct(totalRows, largeMod, 11, 1, totalRows, 100);
            final long expSinglePageLarge = expectedDistinct(totalRows, largeMod, 11, 1, 10_000, 1);
            Assert.assertTrue("expected > 262_144 distinct symbols in partial scan", expPartialLarge > 262_144);
            Assert.assertTrue("expected partial scan below full dictionary to exercise full merge", expPartialLarge < expFullLarge);

            final int[] workerCounts = {1, 4, 8};
            for (int workers : workerCounts) {
                try (SqlExecutionContextImpl ctx = newBatchContext(engine, rootCtx, workers)) {
                    // Verify direct CountDistinctSymbol plan without two-stage grouping keys.
                    final String plan = explainBatch(compiler, ctx, "SELECT count_distinct(s_large) FROM sym_big WHERE id <= 290_000");
                    TestUtils.assertContains(plan, "count_distinct(s_large)");
                    Assert.assertFalse("unexpected grouping key rewrite in:\n" + plan, plan.contains("keys: [s_large]"));

                    // Full scan (>262K symbols) + partial scan (no early-exit, forces parallel page merge on >1 workers)
                    assertBatchQueryWithToTop(compiler, ctx, "SELECT count_distinct(s_large) c FROM sym_big", "c\n" + expFullLarge + "\n");
                    assertBatchQueryWithToTop(compiler, ctx, "SELECT count_distinct(s_large) c FROM sym_big WHERE id <= 290_000", "c\n" + expPartialLarge + "\n");

                    // Mixed flat (early-exit) + paged (parallel page merge) in one query
                    assertBatchQueryWithToTop(
                            compiler,
                            ctx,
                            "SELECT count_distinct(s_small) s, count_distinct(s_large) l FROM sym_big WHERE id <= 290_000",
                            "s\tl\n" + expPartialSmall + "\t" + expPartialLarge + "\n"
                    );

                    // Two paged columns in one query
                    assertBatchQueryWithToTop(
                            compiler,
                            ctx,
                            "SELECT count_distinct(s_large) l, count_distinct(s_paged2) p FROM sym_big WHERE id <= 290_000",
                            "l\tp\n" + expPartialLarge + "\t" + expPartialPaged2 + "\n"
                    );

                    // Sparse across multiple pages, single-page subset, all-NULL subset, empty subset
                    assertBatchQueryWithToTop(compiler, ctx, "SELECT count_distinct(s_large) c FROM sym_big WHERE id % 100 = 0", "c\n" + expSparseLarge + "\n");
                    assertBatchQueryWithToTop(compiler, ctx, "SELECT count_distinct(s_large) c FROM sym_big WHERE id <= 10_000", "c\n" + expSinglePageLarge + "\n");
                    assertBatchQueryWithToTop(compiler, ctx, "SELECT count_distinct(s_large) c FROM sym_big WHERE id % 11 = 0", "c\n0\n");
                    assertBatchQueryWithToTop(compiler, ctx, "SELECT count_distinct(s_large) c FROM sym_big WHERE id < 0", "c\n0\n");

                    // Compiled factory reuse across varying cardinalities: large -> single-page -> empty -> full -> large
                    final BindVariableService bvs = ctx.getBindVariableService();
                    bvs.clear();
                    bvs.setLong(0, 290_000L);
                    final String reuseSql = "SELECT count_distinct(s_large) c FROM sym_big WHERE id <= $1";
                    try (RecordCursorFactory factory = compiler.compile(reuseSql, ctx).getRecordCursorFactory()) {
                        final long[][] runs = {
                                {290_000L, expPartialLarge},
                                {10_000L, expSinglePageLarge},
                                {0L, 0L},
                                {totalRows, expFullLarge},
                                {290_000L, expPartialLarge},
                        };
                        for (long[] run : runs) {
                            bvs.setLong(0, run[0]);
                            assertFactoryWithToTop(factory, ctx, "c\n" + run[1] + "\n");
                        }
                    }
                }
            }

            // Circuit breaker cancellation mid-execution must fail cleanly without leaking and allow reuse.
            final AtomicBooleanCircuitBreaker cb = new AtomicBooleanCircuitBreaker(engine);
            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 4)) {
                ctx.with(rootCtx.getSecurityContext(), new BindVariableServiceImpl(configuration), null, -1, cb);
                ctx.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile("SELECT count_distinct(s_large) c FROM sym_big WHERE id <= 290_000", ctx).getRecordCursorFactory()) {
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        cb.cancel();
                        while (cursor.hasNext()) {
                            // drain until tripped
                        }
                        Assert.fail("expected cancelled circuit breaker to throw");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isCancellation());
                    }
                    cb.reset();
                    assertFactoryWithToTop(factory, ctx, "c\n" + expPartialLarge + "\n");
                }
            }

            // Convert middle partitions to Parquet and verify mixed native + Parquet partitions on 1T and 4T.
            engine.execute("ALTER TABLE sym_big CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-02' AND ts < '2024-01-04'", rootCtx);
            for (int workers : new int[]{1, 4}) {
                try (SqlExecutionContextImpl ctx = newBatchContext(engine, rootCtx, workers)) {
                    assertBatchQueryWithToTop(compiler, ctx, "SELECT count_distinct(s_large) c FROM sym_big WHERE id <= 290_000", "c\n" + expPartialLarge + "\n");
                    assertBatchQueryWithToTop(compiler, ctx, "SELECT count_distinct(s_large) c FROM sym_big", "c\n" + expFullLarge + "\n");
                    assertBatchQueryWithToTop(
                            compiler,
                            ctx,
                            "SELECT count_distinct(s_small) s, count_distinct(s_large) l FROM sym_big WHERE id <= 290_000",
                            "s\tl\n" + expPartialSmall + "\t" + expPartialLarge + "\n"
                    );
                }
            }
            } finally {
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testDistinctGroupLimitBoundsAndParallelHashGroups() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_024);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, rootCtx) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                final int distinctNonNull = 20_000;
                // 40,002 rows: 20,000 non-null keys [0..19999] each appearing twice + 2 NULL rows => 20,001 distinct keys.
                engine.execute(
                        "CREATE TABLE d AS (" +
                                "SELECT CASE WHEN x > 40_000 THEN NULL::INT ELSE ((x - 1) % " + distinctNonNull + ")::INT END AS k " +
                                "FROM long_sequence(40_002))",
                        rootCtx
                );
                final int totalDistinct = distinctNonNull + 1;
                final Set<String> validKeys = new HashSet<>(totalDistinct * 2);
                validKeys.add("null");
                for (int k = 0; k < distinctNonNull; k++) {
                    validKeys.add(Integer.toString(k));
                }

                for (int workers : new int[]{1, 4}) {
                    try (SqlExecutionContextImpl ctx = newBatchContext(engine, rootCtx, workers)) {
                        // Bounded forward first-N limits <= 16,384 push limit into Group By (BatchDistinct early exit).
                        final Object[][] boundedCases = {
                                {"SELECT DISTINCT k FROM d LIMIT 0", 0},
                                {"SELECT DISTINCT k FROM d LIMIT 1", 1},
                                {"SELECT DISTINCT k FROM d LIMIT 5", 5},
                                {"SELECT DISTINCT k FROM d LIMIT 2, 7", 5},
                                {"SELECT DISTINCT k FROM d LIMIT NULL::LONG, 10", 10},
                                {"SELECT DISTINCT k FROM d LIMIT 16_384", 16_384},
                        };
                        for (Object[] tc : boundedCases) {
                            final String sql = (String) tc[0];
                            final int expectedRows = (Integer) tc[1];
                            final String plan = explainBatch(compiler, ctx, sql);
                            Assert.assertTrue("expected pushed limit on Group By for " + sql + " (workers=" + workers + "):\n" + plan,
                                    hasGroupByLimit(plan));
                            assertDistinctLimitResult(compiler, ctx, sql, expectedRows, validKeys);
                        }

                        // Negative and large (> 16,384) limits must NOT push limit into 1T BatchDistinct;
                        // on 4 workers they must execute via parallel HashGroups (Partial Group By + Group By).
                        final Object[][] parallelCases = {
                                {"SELECT DISTINCT k FROM d LIMIT -10", 10},
                                {"SELECT DISTINCT k FROM d LIMIT -1", 1},
                                {"SELECT DISTINCT k FROM d LIMIT -5, -1", 4},
                                {"SELECT DISTINCT k FROM d LIMIT 5, -10", totalDistinct - 15},
                                {"SELECT DISTINCT k FROM d LIMIT NULL::LONG", totalDistinct},
                                {"SELECT DISTINCT k FROM d LIMIT 16_385", 16_385},
                                {"SELECT DISTINCT k FROM d LIMIT 20_000", 20_000},
                                {"SELECT DISTINCT k FROM d LIMIT 200_000", totalDistinct},
                                {"SELECT DISTINCT k FROM d LIMIT 200_000, 10", totalDistinct - 10},
                                {"SELECT DISTINCT k FROM d LIMIT 200_000, 200_010", 0},
                        };
                        for (Object[] tc : parallelCases) {
                            final String sql = (String) tc[0];
                            final int expectedRows = (Integer) tc[1];
                            final String plan = explainBatch(compiler, ctx, sql);
                            Assert.assertFalse("expected no Group By limit pushdown for " + sql + " (workers=" + workers + "):\n" + plan,
                                    hasGroupByLimit(plan));
                            if (workers > 1) {
                                TestUtils.assertContains(plan, "Partial Group By");
                            }
                            assertDistinctLimitResult(compiler, ctx, sql, expectedRows, validKeys);
                        }

                        // Invalid LIMIT <negative>, <positive> still fails cleanly.
                        try {
                            try (RecordCursorFactory f = compiler.compile("SELECT DISTINCT k FROM d LIMIT -5, 10", ctx).getRecordCursorFactory();
                                 RecordCursor c = f.getCursor(ctx)) {
                                while (c.hasNext()) {
                                    // drain
                                }
                            }
                            Assert.fail("expected SqlException for LIMIT -5, 10");
                        } catch (SqlException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "LIMIT <negative>, <positive> is not allowed");
                        }

                        // Dynamic bind variable LIMIT $1 reused across small, zero, negative, and large bounds.
                        final BindVariableService bvs = ctx.getBindVariableService();
                        bvs.clear();
                        bvs.setLong(0, 5L);
                        try (RecordCursorFactory factory = compiler.compile("SELECT DISTINCT k FROM d LIMIT $1", ctx).getRecordCursorFactory()) {
                            final long[][] bindRuns = {
                                    {5L, 5L},
                                    {0L, 0L},
                                    {-10L, 10L},
                                    {20_000L, 20_000L},
                                    {10L, 10L},
                            };
                            for (long[] run : bindRuns) {
                                bvs.setLong(0, run[0]);
                                assertDistinctLimitFactory(factory, ctx, (int) run[1], validKeys, "LIMIT $1=" + run[0]);
                            }
                        }
                    }
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testOrderByLimitWithVolatileColumnProjection() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 512);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, rootCtx) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                final int n = 2_200;
                engine.execute(
                        "CREATE TABLE vt AS (" +
                                "SELECT " +
                                "x::INT AS id, " +
                                "(x % 100)::INT AS k, " +
                                "(x * 1000)::LONG AS p, " +
                                "concat('row_', x)::VARCHAR AS v " +
                                "FROM long_sequence(" + n + "))",
                        rootCtx
                );
                engine.execute(
                        "CREATE TABLE vt2 AS (" +
                                "SELECT " +
                                "(x + " + n + ")::INT AS id, " +
                                "((x + " + n + ") % 100)::INT AS k, " +
                                "((x + " + n + ") * 1000)::LONG AS p, " +
                                "concat('row_', x + " + n + ")::VARCHAR AS v " +
                                "FROM long_sequence(100))",
                        rootCtx
                );

                final String expectedTop3Id = """
                        id\tq\tz
                        1\t2\t0.0
                        2\t3\t0.0
                        3\t4\t0.0
                        """;
                final String expectedTop3PDesc = "p\tq\tz\n"
                        + (n * 1_000L) + "\t" + ((n % 100) * 10) + "\t0.0\n"
                        + ((n - 1) * 1_000L) + "\t" + (((n - 1) % 100) * 10) + "\t0.0\n"
                        + ((n - 2) * 1_000L) + "\t" + (((n - 2) % 100) * 10) + "\t0.0\n";
                final String expectedVarcharGroup = """
                        v\ts
                        row_1\t1.0
                        row_2\t1.0
                        row_3\t1.0
                        row_4\t1.0
                        row_5\t1.0
                        """;
                final String expectedSysTs = """
                        id\tq\tok
                        1\t2\ttrue
                        2\t3\ttrue
                        3\t4\ttrue
                        """;
                final String expectedUnionTop5 = """
                        id\tq\tz
                        1\t2\t0.0
                        2\t3\t0.0
                        3\t4\t0.0
                        4\t5\t0.0
                        5\t6\t0.0
                        """;

                final String qTop3 = "SELECT id, k + 1 q, r * 0 z FROM (SELECT id, k, rnd_double() r FROM vt) ORDER BY id LIMIT 3";
                final String qTop3PDesc = "SELECT p, k * 10 q, r * 0 z FROM (SELECT id, k, p, rnd_double() r FROM vt) ORDER BY p DESC LIMIT 3";
                final String qVarchar = "SELECT v, sum(q) s FROM (SELECT id, v, (r * 0) + 1 q FROM (SELECT v, id, rnd_double() r FROM vt) ORDER BY id LIMIT 5) GROUP BY v ORDER BY v";
                final String qSysTs = "SELECT id, k + 1 q, (st >= 0) ok FROM (SELECT id, k, systimestamp() st FROM vt) ORDER BY id LIMIT 3";
                final String qUnion = "SELECT id, k + 1 q, r * 0 z FROM (SELECT id, k, rnd_double() r FROM vt UNION ALL SELECT id, k, rnd_double() r FROM vt2) ORDER BY id LIMIT 5";

                for (int workers : new int[]{1, 4}) {
                    try (SqlExecutionContextImpl ctx = newBatchContext(engine, rootCtx, workers)) {
                        // Payload expression (k + 1) must be projected only once, never duplicated by lazy projection folding.
                        final String plan = explainBatch(compiler, ctx, qTop3);
                        Assert.assertEquals("expected k + 1 projected once in:\n" + plan, 1, countOccurrences(plan, "k + 1"));

                        assertBatchQueryWithToTop(compiler, ctx, qTop3, expectedTop3Id);
                        assertBatchQueryWithToTop(compiler, ctx, qTop3PDesc, expectedTop3PDesc);
                        assertBatchQueryWithToTop(compiler, ctx, qVarchar, expectedVarcharGroup);
                        assertBatchQueryWithToTop(compiler, ctx, qSysTs, expectedSysTs);
                        assertBatchQueryWithToTop(compiler, ctx, qUnion, expectedUnionTop5);

                        // Boundary LIMIT 2,048 (single-batch Top-K), LIMIT 2,049 (multi-batch Top-K), and unbounded ORDER BY.
                        for (int limit : new int[]{2_048, 2_049, n}) {
                            final String sql = limit == n
                                    ? "SELECT id, k + 1 q, r * 0 z FROM (SELECT id, k, rnd_double() r FROM vt) ORDER BY id"
                                    : "SELECT id, k + 1 q, r * 0 z FROM (SELECT id, k, rnd_double() r FROM vt) ORDER BY id LIMIT " + limit;
                            try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                                for (int reuse = 0; reuse < 2; reuse++) {
                                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                                        for (int pass = 0; pass < 2; pass++) {
                                            if (pass > 0) {
                                                cursor.toTop();
                                            }
                                            int row = 0;
                                            final Record rec = cursor.getRecord();
                                            while (cursor.hasNext()) {
                                                row++;
                                                Assert.assertEquals("id mismatch at row " + row, row, rec.getInt(0));
                                                Assert.assertEquals("q mismatch at row " + row, (row % 100) + 1, rec.getInt(1));
                                                Assert.assertEquals("z mismatch at row " + row, 0.0, rec.getDouble(2), 0.0);
                                            }
                                            Assert.assertEquals("row count for limit=" + limit, limit, row);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testParallelStreamSortAfterAggregate() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 512);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, rootCtx) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                final int rowCount = 12_000;
                // 12,000 rows spanning 5 days (120 distinct 1h buckets), 8 keys.
                engine.execute(
                        "CREATE TABLE ev AS (" +
                                "SELECT " +
                                "timestamp_sequence('2024-01-01', 36_000_000L) AS ts, " +
                                "((x - 1) % 8)::INT AS k, " +
                                "(x % 97)::LONG AS v " +
                                "FROM long_sequence(" + rowCount + ")" +
                                ") TIMESTAMP(ts) PARTITION BY DAY",
                        rootCtx
                );
                engine.execute(
                        "CREATE TABLE dim AS (" +
                                "SELECT (x - 1)::INT AS k, (x * 10)::LONG AS w FROM long_sequence(8))",
                        rootCtx
                );

                // Independent plain-Java oracle for joined hourly sums.
                final TreeMap<Long, Long> hourlySums = new TreeMap<>();
                final long baseMicros = 1_704_067_200_000_000L; // 2024-01-01T00:00:00.000000Z
                final long hourMicros = 3_600_000_000L;
                for (int x = 1; x <= rowCount; x++) {
                    final long ts = baseMicros + (long) (x - 1) * 36_000_000L;
                    final long bucket = (ts / hourMicros) * hourMicros;
                    final int k = (x - 1) % 8;
                    final long v = x % 97;
                    final long w = (long) (k + 1) * 10L;
                    hourlySums.merge(bucket, v + w, Long::sum);
                }

                final StringBuilder expectedAsc = new StringBuilder("b\ts\trunning\n");
                long running = 0;
                for (Map.Entry<Long, Long> e : hourlySums.entrySet()) {
                    running += e.getValue();
                    expectedAsc.append(formatMicros(e.getKey())).append('\t')
                            .append(e.getValue()).append('\t')
                            .append((double) running).append('\n');
                }
                final StringBuilder expectedDesc = new StringBuilder("b\ts\n");
                for (Map.Entry<Long, Long> e : hourlySums.descendingMap().entrySet()) {
                    expectedDesc.append(formatMicros(e.getKey())).append('\t')
                            .append(e.getValue()).append('\n');
                }

                // Join breaks scan order so HashGroups emits unordered buckets and BatchPlanGenerator.sorted() restores stream order.
                final String qWindowAsc = "SELECT b, s, sum(s) OVER (ORDER BY b) running " +
                        "FROM (SELECT timestamp_floor('1h', ev.ts) b, sum(ev.v + dim.w) s " +
                        "FROM ev JOIN dim ON ev.k = dim.k GROUP BY b) ORDER BY b";
                final String qDesc = "SELECT timestamp_floor('1h', ev.ts) b, sum(ev.v + dim.w) s " +
                        "FROM ev JOIN dim ON ev.k = dim.k GROUP BY b ORDER BY b DESC";

                for (int pass = 0; pass < 2; pass++) {
                    if (pass == 1) {
                        engine.execute("ALTER TABLE ev CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-02' AND ts < '2024-01-04'", rootCtx);
                    }
                    for (int workers : new int[]{1, 4}) {
                        try (SqlExecutionContextImpl ctx = newBatchContext(engine, rootCtx, workers)) {
                            assertBatchQueryWithToTop(compiler, ctx, qWindowAsc, expectedAsc.toString());
                            assertBatchQueryWithToTop(compiler, ctx, qDesc, expectedDesc.toString());

                            // EXPLAIN and EXPLAIN ANALYZE must succeed cleanly without errors.
                            final String explain = explainBatch(compiler, ctx, qWindowAsc);
                            TestUtils.assertContains(explain, "Group By");
                            final String analyze = explainAnalyzeBatch(compiler, ctx, qWindowAsc);
                            TestUtils.assertContains(analyze, "Group By");
                        }
                    }
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testRowCountOverWindowAndSortedInputs() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_024);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, rootCtx) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                final int rowCount = 12_000;
                engine.execute(
                        "CREATE TABLE w AS (" +
                                "SELECT " +
                                "x::INT AS id, " +
                                "(x % 10)::INT AS k, " +
                                "(x % 7)::INT AS k2, " +
                                "(x % 100)::LONG AS v, " +
                                "concat('t', x % 50)::VARCHAR AS txt, " +
                                "timestamp_sequence('2024-01-01', 10_000_000L) AS ts " +
                                "FROM long_sequence(" + rowCount + ")" +
                                ") TIMESTAMP(ts) PARTITION BY DAY",
                        rootCtx
                );
                engine.execute("CREATE TABLE w_empty (id INT, k INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", rootCtx);
                engine.execute("CREATE TABLE w_one AS (SELECT 1::INT id, 1::INT k, 10L v, '2024-01-01T00:00:00.000000Z'::TIMESTAMP ts) TIMESTAMP(ts) PARTITION BY DAY", rootCtx);

                long filteredCount = 0;
                for (int x = 1; x <= rowCount; x++) {
                    if (x % 10 < 3) {
                        filteredCount++;
                    }
                }
                // Post-window filter oracle: sum(v) OVER (PARTITION BY k ORDER BY ts) > 500
                final long[] partSum = new long[10];
                long postWindowGt500 = 0;
                for (int x = 1; x <= rowCount; x++) {
                    final int k = x % 10;
                    partSum[k] += x % 100;
                    if (partSum[k] > 500) {
                        postWindowGt500++;
                    }
                }

                final String[][] o1Queries = {
                        // Unbounded sort over stored partitioned window (PhysicalSortedInput over PhysicalWindowInput)
                        {"SELECT count(*) c FROM (SELECT id, sum(v) OVER (PARTITION BY k ORDER BY v DESC) s FROM w ORDER BY s DESC)", "Cached Window", "Sort"},
                        // Multi-step stored window under unbounded sort (PhysicalSortedInput over stacked PhysicalWindowInput)
                        {"SELECT count(*) c FROM (SELECT id, row_number() OVER (PARTITION BY k ORDER BY v DESC) rn, avg(v) OVER (PARTITION BY k2 ORDER BY v ASC) a FROM w ORDER BY rn, a)", "Cached Window", "Sort"},
                        // Unbounded sort directly under count(*)
                        {"SELECT count(*) c FROM (SELECT id, v FROM w ORDER BY v DESC, id ASC)", "Table Scan", null},
                        // Stored window directly under count(*)
                        {"SELECT count(*) c FROM (SELECT id, sum(v) OVER (PARTITION BY k ORDER BY v DESC) s FROM w)", "Table Scan", null},
                };

                for (int pass = 0; pass < 2; pass++) {
                    if (pass == 1) {
                        engine.execute("ALTER TABLE w CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-02'", rootCtx);
                    }
                    for (int workers : new int[]{1, 4}) {
                        try (SqlExecutionContextImpl ctx = newBatchContext(engine, rootCtx, workers)) {
                            for (String[] entry : o1Queries) {
                                final String sql = entry[0];
                                final String expectedOp1 = entry[1];
                                final String expectedOp2 = entry[2];
                                final String plan = explainBatch(compiler, ctx, sql);
                                TestUtils.assertContains(plan, expectedOp1);
                                if (expectedOp2 != null) {
                                    TestUtils.assertContains(plan, expectedOp2);
                                }
                                Assert.assertFalse("expected O(1) RowCount without Partial Group By for " + sql + " (workers=" + workers + "):\n" + plan,
                                        plan.contains("Partial Group By"));
                                assertBatchQueryWithToTop(compiler, ctx, sql, "c\n" + rowCount + "\n");

                                // EXPLAIN ANALYZE proves Table Scan read 0 rows (O(1) size bypass, window/sort skipped).
                                final String analyze = explainAnalyzeBatch(compiler, ctx, sql);
                                assertTableScanReadZeroRows(analyze, sql);
                            }

                            // Streamed window under unbounded sort must still return exact count.
                            assertBatchQueryWithToTop(compiler, ctx, "SELECT count(*) c FROM (SELECT id, sum(v) OVER (PARTITION BY k ORDER BY ts) s FROM w ORDER BY s DESC)", "c\n" + rowCount + "\n");

                            // Empty and single-row tables
                            assertBatchQueryWithToTop(compiler, ctx, "SELECT count(*) c FROM (SELECT id, sum(v) OVER (PARTITION BY k ORDER BY ts) s FROM w_empty)", "c\n0\n");
                            assertBatchQueryWithToTop(compiler, ctx, "SELECT count(*) c FROM (SELECT id, v FROM w_empty ORDER BY v DESC)", "c\n0\n");
                            assertBatchQueryWithToTop(compiler, ctx, "SELECT count(*) c FROM (SELECT id, sum(v) OVER (PARTITION BY k ORDER BY ts) s FROM w_one)", "c\n1\n");
                            assertBatchQueryWithToTop(compiler, ctx, "SELECT count(*) c FROM (SELECT id, v FROM w_one ORDER BY v DESC)", "c\n1\n");

                            // Soundness negative cases: limited sorts and filtered scans MUST NOT bypass to full table count.
                            assertBatchQueryWithToTop(compiler, ctx, "SELECT count(*) c FROM (SELECT id, v FROM w ORDER BY v DESC LIMIT 10)", "c\n10\n");
                            assertBatchQueryWithToTop(compiler, ctx, "SELECT count(*) c FROM (SELECT id, v FROM w ORDER BY v DESC LIMIT 3, 10)", "c\n7\n");
                            assertBatchQueryWithToTop(compiler, ctx, "SELECT count(*) c FROM (SELECT id, v FROM w ORDER BY v DESC LIMIT -12)", "c\n12\n");
                            assertBatchQueryWithToTop(compiler, ctx, "SELECT count(*) c FROM (SELECT id, v FROM w WHERE k < 3 ORDER BY v DESC)", "c\n" + filteredCount + "\n");
                            assertBatchQueryWithToTop(compiler, ctx, "SELECT count(*) c FROM (SELECT id, sum(v) OVER (PARTITION BY k ORDER BY ts) s FROM w WHERE k < 3)", "c\n" + filteredCount + "\n");
                            assertBatchQueryWithToTop(compiler, ctx, "SELECT count(*) c FROM (SELECT id, sum(v) OVER (PARTITION BY k ORDER BY ts) s FROM w) WHERE s > 500", "c\n" + postWindowGt500 + "\n");
                            assertBatchQueryWithToTop(compiler, ctx, "SELECT count(*) c FROM (SELECT id, first_value(v) OVER (PARTITION BY k ORDER BY v DESC) s FROM w ORDER BY s DESC LIMIT 15)", "c\n15\n");
                        }
                    }
                }

                // Compiled factory reuse after inserting additional rows must reflect the updated row count.
                try (SqlExecutionContextImpl ctx = newBatchContext(engine, rootCtx, 4);
                     RecordCursorFactory winFactory = compiler.compile("SELECT count(*) c FROM (SELECT id, sum(v) OVER (PARTITION BY k ORDER BY ts) s FROM w_one)", ctx).getRecordCursorFactory();
                     RecordCursorFactory sortFactory = compiler.compile("SELECT count(*) c FROM (SELECT id, v FROM w_one ORDER BY v DESC)", ctx).getRecordCursorFactory()) {
                    assertFactoryWithToTop(winFactory, ctx, "c\n1\n");
                    assertFactoryWithToTop(sortFactory, ctx, "c\n1\n");
                    engine.execute("INSERT INTO w_one VALUES (2, 1, 20, '2024-01-01T00:00:01.000000Z'), (3, 2, 30, '2024-01-01T00:00:02.000000Z')", rootCtx);
                    assertFactoryWithToTop(winFactory, ctx, "c\n3\n");
                    assertFactoryWithToTop(sortFactory, ctx, "c\n3\n");
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    private static void assertBatchQueryWithToTop(SqlCompiler compiler, SqlExecutionContext ctx, String sql, String expected) throws Exception {
        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
            assertFactoryWithToTop(factory, ctx, expected);
        }
    }

    private static void assertDistinctLimitFactory(
            RecordCursorFactory factory,
            SqlExecutionContext ctx,
            int expectedRows,
            Set<String> validKeys,
            String label
    ) throws Exception {
        try (RecordCursor cursor = factory.getCursor(ctx)) {
            for (int pass = 0; pass < 2; pass++) {
                if (pass > 0) {
                    cursor.toTop();
                }
                final Set<String> seen = new HashSet<>(expectedRows * 2 + 1);
                final Record rec = cursor.getRecord();
                int count = 0;
                while (cursor.hasNext()) {
                    final int k = rec.getInt(0);
                    final String val = k == Integer.MIN_VALUE ? "null" : Integer.toString(k);
                    Assert.assertTrue(label + " produced invalid key " + val, validKeys.contains(val));
                    Assert.assertTrue(label + " produced duplicate key " + val, seen.add(val));
                    count++;
                }
                Assert.assertEquals(label + " row count (pass=" + pass + ")", expectedRows, count);
            }
        }
    }

    private static void assertDistinctLimitResult(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            String sql,
            int expectedRows,
            Set<String> validKeys
    ) throws Exception {
        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
            assertDistinctLimitFactory(factory, ctx, expectedRows, validKeys, sql);
        }
    }

    private static void assertFactoryWithToTop(RecordCursorFactory factory, SqlExecutionContext ctx, String expected) throws Exception {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(ctx)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
            Assert.assertEquals(expected, sink.toString());
            cursor.toTop();
            sink.clear();
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
            Assert.assertEquals(expected, sink.toString());
        }
    }

    private static void assertTableScanReadZeroRows(String analyzePlan, String sql) {
        final String[] lines = analyzePlan.split("\n");
        int rowsColIdx = -1;
        boolean foundScan = false;
        for (String line : lines) {
            if (line.contains("|") && line.contains("Operation") && line.contains("Rows")) {
                final String[] headers = line.split("\\|");
                for (int i = 0; i < headers.length; i++) {
                    if ("Rows".equals(headers[i].trim())) {
                        rowsColIdx = i;
                        break;
                    }
                }
            } else if (line.contains("Table Scan") && line.contains("|")) {
                foundScan = true;
                Assert.assertTrue("missing Rows header in EXPLAIN ANALYZE for " + sql + ":\n" + analyzePlan, rowsColIdx > 0);
                final String[] cols = line.split("\\|");
                Assert.assertTrue("unexpected EXPLAIN ANALYZE table row format for " + sql + ":\n" + analyzePlan, cols.length > rowsColIdx);
                final String rowsCell = cols[rowsColIdx].trim();
                Assert.assertEquals("expected 0 scanned rows for O(1) RowCount on " + sql + ":\n" + analyzePlan, "0", rowsCell);
            }
        }
        Assert.assertTrue("expected Table Scan row in EXPLAIN ANALYZE for " + sql + ":\n" + analyzePlan, foundScan);
    }

    private static int countOccurrences(String haystack, String needle) {
        int count = 0;
        int idx = 0;
        while ((idx = haystack.indexOf(needle, idx)) >= 0) {
            count++;
            idx += needle.length();
        }
        return count;
    }

    private static String explainAnalyzeBatch(SqlCompiler compiler, SqlExecutionContext ctx, String sql) throws Exception {
        return printBatchQuery(compiler, ctx, "EXPLAIN ANALYZE " + sql);
    }

    private static String explainBatch(SqlCompiler compiler, SqlExecutionContext ctx, String sql) throws Exception {
        return printBatchQuery(compiler, ctx, "EXPLAIN " + sql);
    }

    private static long expectedDistinct(int totalRows, int mod, int nullPeriod, int minId, int maxId, int idStepMod) {
        final boolean[] seen = new boolean[mod];
        long count = 0;
        for (int x = minId; x <= maxId && x <= totalRows; x++) {
            if (idStepMod > 1 && x % idStepMod != 0) {
                continue;
            }
            if (x % nullPeriod == 0) {
                continue;
            }
            final int key = (x - 1) % mod;
            if (!seen[key]) {
                seen[key] = true;
                count++;
            }
        }
        return count;
    }

    private static String formatMicros(long micros) {
        final StringSink sink = new StringSink();
        MicrosFormatUtils.appendDateTimeUSec(sink, micros);
        return sink.toString();
    }

    private static boolean hasGroupByLimit(String plan) {
        // Group By node details appear as: "  <id> - keys: [k]\n      values: []\n      limit: ..."
        final String[] lines = plan.split("\n");
        boolean inGroupByDetails = false;
        for (String line : lines) {
            if (line.contains(" - keys: [")) {
                inGroupByDetails = true;
            } else if (line.matches("^\\s+\\d+\\s+-\\s+.*") || line.isBlank()) {
                inGroupByDetails = false;
            } else if (inGroupByDetails && line.trim().startsWith("limit:")) {
                return true;
            }
        }
        return false;
    }

    private static SqlExecutionContextImpl newBatchContext(CairoEngine engine, SqlExecutionContext rootCtx, int workers) {
        final SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, workers);
        ctx.with(rootCtx.getSecurityContext(), new BindVariableServiceImpl(configuration), null, -1, null);
        ctx.setQueryEngine(QueryEngine.BATCH);
        return ctx;
    }

    private static String printBatchQuery(SqlCompiler compiler, SqlExecutionContext ctx, String sql) throws Exception {
        final StringSink sink = new StringSink();
        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(ctx)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        }
        return sink.toString();
    }
}
