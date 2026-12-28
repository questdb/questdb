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
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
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
 * End-to-end Java integration tests for Wave 4A batch kernel optimizations:
 * <ul>
 *   <li>Count-only filtered pipeline step ({@code KIND_FILTER_COUNT}) across long batches,
 *       constant predicates, fallible filters, parallel/serial workers, and {@code toTop()}.</li>
 *   <li>{@code NativeGroups.setExpectedRows} wiring through {@code HashGroups.open} with known
 *       and unknown/negative row bounds plus reopen after {@code renew()}.</li>
 *   <li>Weak-filter dense evaluation rejection of variable-width intermediate expressions under
 *       tight query memory limits.</li>
 * </ul>
 */
public class BatchWave4ATest extends AbstractCairoTest {

    @Test
    public void testFilterCountStepLongBatchFallibleAndToTop() throws Exception {
        // Large page frame max rows so a single batch exceeds 4_096 and 16_384 rows.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 32_768);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                engine.execute("""
                        CREATE TABLE t_cnt AS (
                            SELECT
                                x::INT k,
                                CASE WHEN x = 12_345 THEN 'X' ELSE '7' END::CHAR ch,
                                (x % 10)::LONG v
                            FROM long_sequence(25_000)
                        )
                        """, context);

                final SqlExecutionContext serialCtx = TestUtils.createSqlExecutionCtx(engine, 1);
                context.setQueryEngine(QueryEngine.BATCH);
                serialCtx.setQueryEngine(QueryEngine.BATCH);

                // Long batch (> 16_384 rows), WHERE false, WHERE true, weak/moderate/selective filters
                // in both multi-driver parallel (4 workers) and single-driver serial (1 worker) modes.
                for (SqlExecutionContext ctx : new SqlExecutionContext[]{context, serialCtx}) {
                    assertQuery("SELECT count(*) FROM t_cnt WHERE k % 2 = 0")
                            .noLeakCheck().noRandomAccess().expectSize().withEngine(engine).withContext(ctx)
                            .returns("count\n12500\n");
                    assertQuery("SELECT count(*) FROM t_cnt WHERE k <= 24_000")
                            .noLeakCheck().noRandomAccess().expectSize().withEngine(engine).withContext(ctx)
                            .returns("count\n24000\n");
                    assertQuery("SELECT count(*) FROM t_cnt WHERE k <= 100")
                            .noLeakCheck().noRandomAccess().expectSize().withEngine(engine).withContext(ctx)
                            .returns("count\n100\n");
                    assertQuery("SELECT count(*) FROM t_cnt WHERE false")
                            .noLeakCheck().noRandomAccess().expectSize().withEngine(engine).withContext(ctx)
                            .returns("count\n0\n");
                    assertQuery("SELECT count(*) FROM t_cnt WHERE true")
                            .noLeakCheck().noRandomAccess().expectSize().withEngine(engine).withContext(ctx)
                            .returns("count\n25000\n");
                    assertQuery("SELECT count(*) FROM t_cnt WHERE k > 25_000")
                            .noLeakCheck().noRandomAccess().expectSize().withEngine(engine).withContext(ctx)
                            .returns("count\n0\n");

                    // Fallible filter fallback (CHAR -> INT fails on row 12_345 'X'): must throw
                    // cleanly, leak zero tracked memory, and leave subsequent queries working.
                    try (RecordCursorFactory factory = compileBatch(compiler, ctx,
                            "SELECT count(*) FROM t_cnt WHERE ch::INT > 0")) {
                        try {
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                while (cursor.hasNext()) {
                                    cursor.getRecord().getLong(0);
                                }
                            }
                            Assert.fail("expected ImplicitCastException on non-digit CHAR 'X'");
                        } catch (ImplicitCastException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible");
                        }
                    }
                    assertZeroTrackedMemory(ctx);

                    // Subsequent valid filtered count succeeds on the same context and table.
                    assertQuery("SELECT count(*) FROM t_cnt WHERE k < 10_000 AND ch::INT = 7")
                            .noLeakCheck().noRandomAccess().expectSize().withEngine(engine).withContext(ctx)
                            .returns("count\n9999\n");

                    // Explicit cursor toTop() re-execution across passes on the same compiled factory.
                    assertToTopMatches(compiler, ctx, "SELECT count(*) FROM t_cnt WHERE k % 5 = 0", "count\n5000\n");
                    assertToTopMatches(compiler, ctx, "SELECT count(*) FROM t_cnt WHERE false", "count\n0\n");
                }
            } finally {
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testHashGroupsExpectedRowsKnownUnknownAndRenew() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                engine.execute("""
                        CREATE TABLE t_gb AS (
                            SELECT
                                ((x * 2_654_435_761) % 80_000)::INT ik,
                                (((x * 2_654_435_761) % 80_000) * 1_000_003)::LONG lk,
                                (x % 10)::LONG v
                            FROM long_sequence(160_000)
                        )
                        """, context);

                final SqlExecutionContext serialCtx = TestUtils.createSqlExecutionCtx(engine, 1);
                for (SqlExecutionContext ctx : new SqlExecutionContext[]{context, serialCtx}) {
                    // Known rowBound() on multi-driver HashGroupBy / HashGroupsInput (INT and LONG keys)
                    // plus count-only HashGroups (`SELECT count_distinct(...)`).
                    final String[] queries = {
                            "SELECT count(*) c, sum(s) total FROM (SELECT ik, sum(v) s FROM t_gb GROUP BY ik)",
                            "SELECT count(*) c, sum(s) total FROM (SELECT lk, sum(v) s FROM t_gb GROUP BY lk)",
                            "SELECT count_distinct(ik) FROM t_gb",
                            // Filtered input + UNION ALL exercises unknown/negative rowBound clamped to 0.
                            "SELECT count(*) c, sum(s) total FROM ("
                                    + "SELECT ik, sum(v) s FROM ("
                                    + "SELECT ik, v FROM t_gb WHERE v < 5 "
                                    + "UNION ALL "
                                    + "SELECT ik, v FROM t_gb WHERE v >= 5"
                                    + ") GROUP BY ik)"
                    };

                    for (String sql : queries) {
                        final String expected = runSql(compiler, ctx, QueryEngine.LEGACY, sql);
                        ctx.setQueryEngine(QueryEngine.BATCH);
                        assertQuery(sql).noLeakCheck().noRandomAccess().expectSize().withEngine(engine).withContext(ctx).returns(expected);
                        // Reopen after renew() via explicit toTop() across passes on the same factory.
                        assertToTopMatches(compiler, ctx, sql, expected);
                        assertZeroTrackedMemory(ctx);
                    }
                }
            } finally {
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testWeakFilterDenseEvalSkipsVariableIntermediateUnderMemoryLimit() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        final TestWorkerPool pool = new TestWorkerPool(2, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            final long savedLimit = configuration.getQueryMemoryLimitBytes();
            try {
                // 80% kept rows have tiny 4-byte VARCHAR; 20% dropped rows have 32 KiB VARCHAR
                // (400 dropped * 32 KiB = 12.8 MiB if UPPER ran densely on dropped rows).
                engine.execute("""
                        CREATE TABLE t_var AS (
                            SELECT
                                (x % 5 != 0)::INT keep_row,
                                CASE WHEN x % 5 != 0 THEN 'abcd'::VARCHAR ELSE lpad('x', 32_768, 'y')::VARCHAR END vc
                            FROM long_sequence(2_000)
                        )
                        """, context);

                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L << 20);
                final SqlExecutionContextImpl tightCtx = TestUtils.createSqlExecutionCtx(engine, 2);
                tightCtx.setQueryEngine(QueryEngine.BATCH);
                assertQuery("SELECT sum(length(upper(vc))) total FROM t_var WHERE keep_row = 1")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withEngine(engine)
                        .withContext(tightCtx)
                        .returns("total\n6400\n");
                assertZeroTrackedMemory(tightCtx);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, savedLimit);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    private static void assertToTopMatches(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            String sql,
            String expected
    ) throws SqlException {
        ctx.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compileBatch(compiler, ctx, sql)) {
            final RecordMetadata metadata = factory.getMetadata();
            try (RecordCursor cursor = factory.getCursor(ctx)) {
                for (int pass = 0; pass < 3; pass++) {
                    if (pass > 0) {
                        cursor.toTop();
                    }
                    TestUtils.assertEquals("pass=" + pass + " sql=" + sql, expected, printCursor(cursor, metadata));
                }
            }
        }
    }

    private static void assertZeroTrackedMemory(SqlExecutionContext ctx) {
        final MemoryTracker tracker = ctx.getMemoryTracker();
        if (tracker != null) {
            Assert.assertEquals("leaked tracked query memory", 0L, tracker.getUsed());
        }
    }

    private static RecordCursorFactory compileBatch(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            String sql
    ) throws SqlException {
        ctx.setQueryEngine(QueryEngine.BATCH);
        return compiler.compile(sql, ctx).getRecordCursorFactory();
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

    private static String runSql(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            QueryEngine engineMode,
            String sql
    ) throws SqlException {
        ctx.setQueryEngine(engineMode);
        final StringSink out = new StringSink();
        TestUtils.printSql(compiler, ctx, sql, out);
        return out.toString();
    }
}
