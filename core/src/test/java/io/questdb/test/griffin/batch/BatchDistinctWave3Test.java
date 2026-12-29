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
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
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
 * Exhaustive tests for Wave 3 HashGroups and distinct optimizations:
 * <ul>
 *   <li>Part 3A: ColumnPruning read-column pushdown into HashGroups (skipping unread grouping keys on scan-out).</li>
 *   <li>Part 3B: Rust count-only HashGroups and single-worker S0 RowCount (2-segment S1 -> S0 plan).</li>
 *   <li>Part 3C: Two-stage grouped and ungrouped count_distinct logical rewrite in batch mode.</li>
 * </ul>
 */
public class BatchDistinctWave3Test extends AbstractCairoTest {

    @Test
    public void testPart3AColumnPruningUnreadGroupingKeys() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 512);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                engine.execute("""
                        CREATE TABLE t AS (
                            SELECT
                                (x % 500)::INT k,
                                CASE WHEN x % 17 = 0 THEN NULL ELSE concat('phrase_', x % 2_000, '_padding_payload_text')::VARCHAR END vc,
                                CASE WHEN x % 19 = 0 THEN NULL ELSE concat('str_', x % 1_500)::STRING END s,
                                (x % 100)::LONG v,
                                timestamp_sequence(0, 1_000) ts
                            FROM long_sequence(25_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """, context);
                engine.execute("""
                        CREATE TABLE d AS (
                            SELECT x::INT k, concat('dim_', x) label FROM long_sequence(500)
                        )
                        """, context);

                final String[] queries = {
                        // Unread VARCHAR and STRING grouping keys over aggregate output
                        "SELECT sum(sv) total FROM (SELECT vc, s, sum(v) sv FROM t GROUP BY vc, s)",
                        // Unread VARCHAR grouping key with read aggregate, ordered + limited (RetainedGroups)
                        "SELECT sv FROM (SELECT vc, sum(v) sv FROM t GROUP BY vc) ORDER BY sv DESC LIMIT 15",
                        // Unread VARCHAR key kept in grouping multiplicity, constant projection above
                        "SELECT count() c FROM (SELECT 1 one FROM (SELECT vc FROM t GROUP BY vc))",
                        // Unread VARCHAR key over composite key where only second key is read
                        "SELECT k, sum(sv) total FROM (SELECT vc, k, sum(v) sv FROM t GROUP BY vc, k) GROUP BY k ORDER BY k LIMIT 20",
                        // Join over grouped subquery dropping unread VARCHAR grouping key (skips retainGroupingKeys in batch)
                        "SELECT d.k, g.sv FROM d JOIN (SELECT vc, k, sum(v) sv FROM t GROUP BY vc, k) g ON d.k = g.k ORDER BY d.k, g.sv LIMIT 25",
                        // Grouping sets with unread VARCHAR grouping key
                        "SELECT sum(sv) total, count() groups FROM (SELECT vc, k, sum(v) sv FROM t GROUP BY GROUPING SETS ((vc), (k), ()))",
                        // Shared CTE read twice with different subsets of columns (vc never read by either consumer)
                        "WITH g AS (SELECT vc, k, sum(v) sv, count() cnt FROM t GROUP BY vc, k) "
                                + "SELECT a.s1, b.s2 FROM (SELECT sum(sv) s1 FROM g) a CROSS JOIN (SELECT sum(cnt) s2 FROM g) b",
                        // Decorrelation domain (readerCount > 0) must still preserve all domain columns
                        "SELECT a.k, l.mx FROM (SELECT DISTINCT k FROM d WHERE k <= 20) a "
                                + "CROSS JOIN LATERAL (SELECT max(v) mx FROM t WHERE t.k = a.k) l ORDER BY a.k",
                        // Unread key with Parquet partition as well as native
                        "SELECT min(sv), max(sv), count() FROM (SELECT vc, s, sum(v) sv FROM t GROUP BY vc, s)",
                        // Direct 0-read-columns projection over HashGroups (reads 0 columns, preserves group count)
                        "SELECT 1 FROM (SELECT vc, k FROM t GROUP BY vc, k)",
                        // Unread streamKeyIndex (ts) must stay preserved for outer streamSort ORDER BY ts
                        "SELECT sv FROM (SELECT ts, vc, sum(v) sv FROM t GROUP BY ts, vc) ORDER BY ts LIMIT 20",
                        "SELECT sv FROM (SELECT ts, vc, sum(v) sv FROM t GROUP BY ts, vc) ORDER BY ts DESC LIMIT 20"
                };

                for (String sql : queries) {
                    assertBatchMatchesLegacy(compiler, context, sql);
                }

                // Verify cursor.toTop() on unread-key paths (4 workers and 1 worker)
                final SqlExecutionContext serialCtx = TestUtils.createSqlExecutionCtx(engine, 1);
                assertBatchToTopMatchesLegacy(compiler, context, "SELECT sum(sv) total FROM (SELECT vc, s, sum(v) sv FROM t GROUP BY vc, s)");
                assertBatchToTopMatchesLegacy(compiler, serialCtx, "SELECT sv FROM (SELECT vc, sum(v) sv FROM t GROUP BY vc) ORDER BY sv DESC LIMIT 15");

                // OOM cleanup on unread-key path under tight per-query memory limit
                final long savedLimit = configuration.getQueryMemoryLimitBytes();
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128 * 1024L);
                try {
                    final SqlExecutionContextImpl oomCtx = TestUtils.createSqlExecutionCtx(engine, 4);
                    oomCtx.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(
                            "SELECT sv FROM (SELECT concat(vc, '_oom_3a_', x)::VARCHAR c, sum(v) sv FROM (SELECT vc, v, k x FROM t) GROUP BY c)", oomCtx
                    ).getRecordCursorFactory()) {
                        try (RecordCursor cursor = factory.getCursor(oomCtx)) {
                            while (cursor.hasNext()) {
                                // should hit memory limit
                            }
                            Assert.fail("expected OOM under tight memory limit");
                        } catch (CairoException e) {
                            Assert.assertTrue("unexpected error: " + e.getFlyweightMessage(), e.isOutOfMemory());
                        }
                        assertZeroTrackedMemory(oomCtx);
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, savedLimit);
                }
                assertBatchMatchesLegacy(compiler, context, queries[0]);

                // Also verify with Parquet partitions
                engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                for (String sql : queries) {
                    assertBatchMatchesLegacy(compiler, context, sql);
                }

                // Verify single-worker execution too
                for (String sql : queries) {
                    assertBatchMatchesLegacy(compiler, serialCtx, sql);
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testPart3BCountOnlyPlanAndNullSemantics() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_024);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                engine.execute("CREATE TABLE empty_t (k INT, l LONG, vc VARCHAR, s STRING)", context);
                engine.execute("""
                        CREATE TABLE one_row AS (
                            SELECT 42::INT k, NULL::INT kn, 'hello'::VARCHAR vc, NULL::VARCHAR vcn FROM long_sequence(1)
                        )
                        """, context);
                engine.execute("""
                        CREATE TABLE nulls_t (k INT, l LONG, vc VARCHAR, s STRING)
                        """, context);
                engine.execute("""
                        INSERT INTO nulls_t VALUES
                            (NULL, NULL, NULL, NULL),
                            (NULL, NULL, NULL, NULL),
                            (1, 10, 'a', 'a'),
                            (1, 10, 'a', 'a'),
                            (2, NULL, '', ''),
                            (2, 20, NULL, NULL),
                            (NULL, 30, 'utf8_😀_é', 'utf8_😀_é'),
                            (-2147483647, -9223372036854775807L, 'z', 'z'),
                            (2147483647, 9223372036854775807L, 'z', 'z')
                        """, context);
                engine.execute("""
                        CREATE TABLE all_nulls AS (
                            SELECT NULL::INT k, NULL::VARCHAR vc FROM long_sequence(500)
                        )
                        """, context);

                // Verify 2-segment plan (S0 + S1, NO S2!) for count_distinct and count() over GROUP BY / DISTINCT
                final String[] twoSegmentQueries = {
                        "SELECT count_distinct(l) FROM nulls_t",
                        "SELECT count_distinct(vc) FROM nulls_t",
                        "SELECT count() FROM (SELECT vc FROM nulls_t GROUP BY vc)",
                        "SELECT count() FROM (SELECT DISTINCT vc FROM nulls_t)",
                        "SELECT count(), count(*) FROM (SELECT k, vc FROM nulls_t GROUP BY k, vc)",
                        "SELECT count_distinct(vc) FROM nulls_t WHERE k IS NOT NULL"
                };
                for (String sql : twoSegmentQueries) {
                    final String plan = explainBatch(compiler, context, sql);
                    TestUtils.assertContains(sql + "\n" + plan, plan, "S1");
                    TestUtils.assertContains(sql + "\n" + plan, plan, "counts merged groups");
                    Assert.assertFalse("expected 2-segment plan without S2 for: " + sql + "\n" + plan, plan.contains("| S2 "));
                }

                // Exact parity against LEGACY across empty, 1-row, all-NULL, mixed NULLs, count() vs count(col)
                final String[] queries = {
                        // Empty table
                        "SELECT count_distinct(k) FROM empty_t",
                        "SELECT count_distinct(vc) FROM empty_t",
                        "SELECT count() FROM (SELECT k FROM empty_t GROUP BY k)",
                        "SELECT count() FROM (SELECT DISTINCT vc FROM empty_t)",
                        "SELECT count(k) FROM (SELECT k FROM empty_t GROUP BY k)",
                        "SELECT count() FROM (SELECT null FROM empty_t GROUP BY null)",
                        // Single row (non-null and NULL)
                        "SELECT count_distinct(k) FROM one_row",
                        "SELECT count_distinct(kn) FROM one_row",
                        "SELECT count_distinct(vc) FROM one_row",
                        "SELECT count_distinct(vcn) FROM one_row",
                        "SELECT count() FROM (SELECT kn FROM one_row GROUP BY kn)",
                        "SELECT count(kn) FROM (SELECT kn FROM one_row GROUP BY kn)",
                        // All-NULL table: count_distinct = 0, count() over GROUP BY = 1, count(col) over GROUP BY = 0!
                        "SELECT count_distinct(k) FROM all_nulls",
                        "SELECT count_distinct(vc) FROM all_nulls",
                        "SELECT count() FROM (SELECT k FROM all_nulls GROUP BY k)",
                        "SELECT count() FROM (SELECT vc FROM all_nulls GROUP BY vc)",
                        "SELECT count() FROM (SELECT DISTINCT vc FROM all_nulls)",
                        "SELECT count(k) FROM (SELECT k FROM all_nulls GROUP BY k)",
                        "SELECT count(vc) FROM (SELECT vc FROM all_nulls GROUP BY vc)",
                        // Mixed NULLs + empty string + 4-byte UTF-8 + MIN+1 / MAX bounds
                        "SELECT count_distinct(k) FROM nulls_t",
                        "SELECT count_distinct(l) FROM nulls_t",
                        "SELECT count_distinct(vc) FROM nulls_t",
                        "SELECT count_distinct(s) FROM nulls_t",
                        "SELECT count() FROM (SELECT k FROM nulls_t GROUP BY k)",
                        "SELECT count(k) FROM (SELECT k FROM nulls_t GROUP BY k)",
                        "SELECT count() FROM (SELECT vc FROM nulls_t GROUP BY vc)",
                        "SELECT count(vc) FROM (SELECT vc FROM nulls_t GROUP BY vc)",
                        "SELECT count() FROM (SELECT DISTINCT vc FROM nulls_t)",
                        "SELECT count() FROM (SELECT k, vc FROM nulls_t GROUP BY k, vc)",
                        "SELECT count(k), count(vc), count() FROM (SELECT k, vc FROM nulls_t GROUP BY k, vc)",
                        "SELECT count(), count(*) FROM (SELECT k, l, vc FROM nulls_t GROUP BY k, l, vc)",
                        "SELECT count() FROM (SELECT null FROM nulls_t GROUP BY null)",
                        // Ungrouped count_distinct with WHERE, subquery, CTE
                        "SELECT count_distinct(vc) FROM nulls_t WHERE k IS NOT NULL",
                        "SELECT count_distinct(l) FROM (SELECT l FROM nulls_t WHERE l > 0)",
                        "WITH cte AS (SELECT vc FROM nulls_t) SELECT count_distinct(vc) FROM cte",
                        // H1: uppercase COUNT() and duplicate unaliased expressions on S0 RowCount metadata
                        "SELECT COUNT() FROM (SELECT k FROM nulls_t GROUP BY k)",
                        "SELECT count(), count() FROM (SELECT k FROM nulls_t GROUP BY k)",
                        "SELECT COUNT(), COUNT() FROM (SELECT k FROM nulls_t GROUP BY k)",
                        // HAVING / outer filters > 0 and = 0 on count-only HashGroups
                        "SELECT count() c FROM (SELECT vc FROM nulls_t GROUP BY vc) HAVING count() > 0",
                        "SELECT count() c FROM (SELECT vc FROM nulls_t GROUP BY vc) HAVING count() = 0",
                        "SELECT count() c FROM (SELECT vc FROM empty_t GROUP BY vc) HAVING count() = 0",
                        "SELECT count() c FROM (SELECT vc FROM empty_t GROUP BY vc) HAVING count() > 0",
                        "SELECT c FROM (SELECT count() c FROM (SELECT vc FROM nulls_t GROUP BY vc)) WHERE c > 0",
                        "SELECT c FROM (SELECT count() c FROM (SELECT vc FROM nulls_t GROUP BY vc)) WHERE c = 0",
                        // LIMIT 0 on count-only queries
                        "SELECT count_distinct(vc) FROM nulls_t LIMIT 0",
                        "SELECT count() FROM (SELECT vc FROM nulls_t GROUP BY vc) LIMIT 0"
                };

                final SqlExecutionContext serialCtx = TestUtils.createSqlExecutionCtx(engine, 1);
                for (String sql : queries) {
                    assertBatchMatchesLegacy(compiler, context, sql);
                    assertBatchMatchesLegacy(compiler, serialCtx, sql);
                }

                // Explicit metadata assertions for H1 (uppercase COUNT() normalizes to "count" matching LEGACY, and duplicate names deduplicate)
                try (RecordCursorFactory f = compileWithEngine(compiler, context, QueryEngine.BATCH, "SELECT COUNT() FROM (SELECT k FROM nulls_t GROUP BY k)")) {
                    Assert.assertEquals("count", f.getMetadata().getColumnName(0));
                }
                try (RecordCursorFactory f = compileWithEngine(compiler, context, QueryEngine.BATCH, "SELECT count(), count() FROM (SELECT k FROM nulls_t GROUP BY k)")) {
                    Assert.assertEquals("count", f.getMetadata().getColumnName(0));
                    Assert.assertEquals("count1", f.getMetadata().getColumnName(1));
                }
                try (RecordCursorFactory f = compileWithEngine(compiler, context, QueryEngine.BATCH, "SELECT COUNT(), COUNT() FROM (SELECT k FROM nulls_t GROUP BY k)")) {
                    Assert.assertEquals("COUNT", f.getMetadata().getColumnName(0));
                    Assert.assertEquals("COUNT1", f.getMetadata().getColumnName(1));
                }

                // cursor.toTop() on S0 RowCount over count-only HashGroups (parallel and serial)
                assertBatchToTopMatchesLegacy(compiler, context, "SELECT count_distinct(vc) FROM nulls_t");
                assertBatchToTopMatchesLegacy(compiler, serialCtx, "SELECT count_distinct(vc) FROM nulls_t");
                assertBatchToTopMatchesLegacy(compiler, context, "SELECT count() FROM (SELECT vc FROM nulls_t GROUP BY vc)");
                assertBatchToTopMatchesLegacy(compiler, serialCtx, "SELECT count() FROM (SELECT vc FROM nulls_t GROUP BY vc)");
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testPart3BLargeScalePartitionedReuseCancelAndOom() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                // >100k distinct keys forcing partitioned (bits > 0) parallel merge-and-count
                engine.execute("""
                        CREATE TABLE big AS (
                            SELECT
                                x,
                                CASE WHEN x % 97 = 0 THEN NULL ELSE (x % 120_000)::LONG END u,
                                CASE WHEN x % 89 = 0 THEN NULL ELSE concat('url_key_', x % 110_000)::VARCHAR END vc,
                                timestamp_sequence(0, 1_000) ts
                            FROM long_sequence(250_000)
                        ) TIMESTAMP(ts) PARTITION BY YEAR
                        """, context);

                final String[] bigQueries = {
                        "SELECT count_distinct(u) FROM big",
                        "SELECT count_distinct(vc) FROM big",
                        "SELECT count() FROM (SELECT vc FROM big GROUP BY vc)",
                        "SELECT count() FROM (SELECT u, vc FROM big GROUP BY u, vc)",
                        // Non-lasting computed VARCHAR key forces driver text arenas + parallel cleanup
                        "SELECT count() FROM (SELECT concat(vc, '_sfx') c FROM big GROUP BY c)",
                        // Ungrouped count_distinct with WHERE over >100k keys
                        "SELECT count_distinct(vc) FROM big WHERE x > 1_000"
                };
                for (String sql : bigQueries) {
                    assertBatchMatchesLegacy(compiler, context, sql);
                }

                // Factory reuse with changing bind variable sizes: 0 -> 10 -> 250k -> 0 -> 50k
                final BindVariableServiceImpl bind = new BindVariableServiceImpl(configuration);
                final SqlExecutionContextImpl reuseCtx = TestUtils.createSqlExecutionCtx(engine, 4);
                reuseCtx.with(bind);
                reuseCtx.setQueryEngine(QueryEngine.BATCH);
                final String reuseSql = "SELECT count() FROM (SELECT vc FROM big WHERE x <= $1::LONG GROUP BY vc)";
                final long[] limits = {0, 10, 250_000, 0, 50_000};
                try (RecordCursorFactory factory = compiler.compile(reuseSql, reuseCtx).getRecordCursorFactory()) {
                    for (long limit : limits) {
                        bind.setLong(0, limit);
                        final String expected = runSql(compiler, reuseCtx, QueryEngine.LEGACY, reuseSql);
                        reuseCtx.setQueryEngine(QueryEngine.BATCH);
                        final String actual = printFactory(factory, reuseCtx);
                        Assert.assertEquals("limit=" + limit, expected, actual);
                        assertZeroTrackedMemory(reuseCtx);
                    }
                }

                // Cancellation check: tripped circuit breaker fails cleanly without leaking memory
                final SqlExecutionContextImpl cancelCtx = TestUtils.createSqlExecutionCtx(engine, 4);
                cancelCtx.setQueryEngine(QueryEngine.BATCH);
                final AtomicBooleanCircuitBreaker cancelCb = new AtomicBooleanCircuitBreaker(engine);
                cancelCtx.with(cancelCb);
                try (RecordCursorFactory factory = compiler.compile("SELECT count_distinct(vc) FROM big", cancelCtx).getRecordCursorFactory()) {
                    try (RecordCursor cursor = factory.getCursor(cancelCtx)) {
                        cancelCb.cancel();
                        while (cursor.hasNext()) {
                            // should cancel
                        }
                        Assert.fail("expected cancellation");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isCancellation());
                    }
                    assertZeroTrackedMemory(cancelCtx);
                }

                // OOM check under tight per-query memory limit: fails cleanly, leaks 0, subsequent query works
                final long savedLimit = configuration.getQueryMemoryLimitBytes();
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256 * 1024L);
                try {
                    final SqlExecutionContextImpl oomCtx = TestUtils.createSqlExecutionCtx(engine, 4);
                    oomCtx.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(
                            "SELECT count() FROM (SELECT concat(vc, '_oom_test')::VARCHAR c FROM big GROUP BY c)", oomCtx
                    ).getRecordCursorFactory()) {
                        try (RecordCursor cursor = factory.getCursor(oomCtx)) {
                            while (cursor.hasNext()) {
                                // should hit memory limit
                            }
                            Assert.fail("expected OOM under tight memory limit");
                        } catch (CairoException e) {
                            Assert.assertTrue("unexpected error: " + e.getFlyweightMessage(), e.isOutOfMemory());
                        }
                        assertZeroTrackedMemory(oomCtx);
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, savedLimit);
                }

                // Subsequent normal query still works after cancel and OOM
                assertBatchMatchesLegacy(compiler, context, "SELECT count_distinct(u) FROM big");
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testPart3CGroupedCountDistinctTwoStageRewriteAndEdgeCases() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 512);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                engine.execute("CREATE TABLE empty_g (k INT, a LONG, vc VARCHAR)", context);
                // Careful dataset covering:
                // - group k = 0: ALL rows have a IS NULL (MUST emit (0, 0), NOT disappear!)
                // - group k = NULL: mix of non-null and NULL (in t_mix) and all-NULL (in t_null_key_all_null)
                // - boundary values: INT_MIN+1, INT_MAX, LONG_MIN+1, LONG_MAX, SHORT_MIN (-32768), empty string vs NULL, 4-byte UTF-8
                engine.execute("""
                        CREATE TABLE g (
                            k INT,
                            k2 VARCHAR,
                            sh SHORT,
                            i INT,
                            l LONG,
                            ip IPV4,
                            dt DATE,
                            ts_col TIMESTAMP,
                            u UUID,
                            l256 LONG256,
                            st STRING,
                            vc VARCHAR,
                            sym SYMBOL,
                            b BOOLEAN,
                            by BYTE,
                            v LONG,
                            ts TIMESTAMP
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """, context);
                engine.execute("""
                        INSERT INTO g VALUES
                            (0, 'all_null', -32768, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, false, 0, 10, '2024-01-01T00:00:00.000000Z'),
                            (0, 'all_null', -32768, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, false, 0, 20, '2024-01-01T00:00:01.000000Z'),
                            (NULL, NULL, 1, 10, 100L, '1.2.3.4', '2024-01-01', '2024-01-01T00:00:00.000000Z', '11111111-1111-1111-1111-111111111111', 0x01, 'a', 'a', 's1', true, 1, 5, '2024-01-01T00:00:02.000000Z'),
                            (NULL, NULL, 1, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, false, 1, 7, '2024-01-01T00:00:03.000000Z'),
                            (1, 'g1', -32768, -2147483647, -9223372036854775807L, '10.0.0.1', '1960-05-05', '1965-01-01T00:00:00.000000Z', '11111111-1111-1111-1111-111111111111', 0x01, '', '', 's1', true, -128, 1, '2024-01-01T00:00:04.000000Z'),
                            (1, 'g1', 32767, 2147483647, 9223372036854775807L, '10.0.0.2', '2099-12-31', '2099-12-31T23:59:59.000000Z', '22222222-2222-2222-2222-222222222222', 0x02, '😀é', '😀é', 's2', false, 127, 2, '2024-01-01T00:00:05.000000Z'),
                            (1, 'g1', 32767, 2147483647, 9223372036854775807L, '10.0.0.2', '2099-12-31', '2099-12-31T23:59:59.000000Z', '22222222-2222-2222-2222-222222222222', 0x02, '😀é', '😀é', 's2', false, 127, 3, '2024-01-01T00:00:06.000000Z'),
                            (1, 'g1', 0, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, true, 0, 4, '2024-01-01T00:00:07.000000Z'),
                            (2, 'g2', 5, 5, 5L, '192.168.0.1', '2024-01-02', '2024-01-02T00:00:00.000000Z', '33333333-3333-3333-3333-333333333333', 0x03, 'x', 'x', 's3', true, 5, 100, '2024-01-02T00:00:00.000000Z'),
                            (2, 'g2', 5, 5, 5L, '192.168.0.1', '2024-01-02', '2024-01-02T00:00:00.000000Z', '33333333-3333-3333-3333-333333333333', 0x03, 'x', 'x', 's3', true, 5, 200, '2024-01-02T00:00:01.000000Z')
                        """, context);
                engine.execute("""
                        CREATE TABLE null_key_all_null (k INT, a INT)
                        """, context);
                engine.execute("""
                        INSERT INTO null_key_all_null VALUES (NULL, NULL), (NULL, NULL), (1, NULL), (2, 7)
                        """, context);
                engine.execute("""
                        CREATE TABLE g_big AS (
                            SELECT
                                (x % 200)::INT k,
                                CASE WHEN x % 200 = 0 THEN NULL ELSE (x % 5_000)::LONG END u,
                                CASE WHEN x % 200 = 1 THEN NULL ELSE concat('sp_', x % 3_000)::VARCHAR END sp,
                                (x % 10)::LONG v,
                                timestamp_sequence(0, 1_000) ts
                            FROM long_sequence(40_000)
                        ) TIMESTAMP(ts) PARTITION BY YEAR
                        """, context);

                // Verify EXPLAIN keeps fixed-width single-word grouped count_distinct single-stage (radix-partitioned kernel),
                // rewrites variable-width distinct arguments to two-stage, and leaves LEGACY / multi-distinct / mixed untouched
                final String singleStagePlan = explainBatch(compiler, context, "SELECT k, count_distinct(l) cd FROM g GROUP BY k");
                TestUtils.assertContains(singleStagePlan, "count_distinct(l)");
                Assert.assertFalse(singleStagePlan, singleStagePlan.contains("distinct_arg"));

                final String rewrittenPlan = explainBatch(compiler, context, "SELECT k, count_distinct(vc) cd FROM g GROUP BY k");
                TestUtils.assertContains(rewrittenPlan, "count(distinct_arg)");
                TestUtils.assertContains(rewrittenPlan, "keys: [k, vc AS distinct_arg]");

                final String multiPlan = explainBatch(compiler, context, "SELECT k, count_distinct(i), count_distinct(l) FROM g GROUP BY k");
                TestUtils.assertContains(multiPlan, "count_distinct(i)");
                TestUtils.assertContains(multiPlan, "count_distinct(l)");
                Assert.assertFalse(multiPlan, multiPlan.contains("distinct_arg"));

                final String mixedPlan = explainBatch(compiler, context, "SELECT k, count_distinct(l), sum(v) FROM g GROUP BY k");
                TestUtils.assertContains(mixedPlan, "count_distinct(l)");
                TestUtils.assertContains(mixedPlan, "sum(v)");
                Assert.assertFalse(mixedPlan, mixedPlan.contains("distinct_arg"));

                final String legacyPlan = explainLegacy(compiler, context, "SELECT k, count_distinct(l) cd FROM g GROUP BY k");
                Assert.assertFalse(legacyPlan, legacyPlan.contains("distinct_arg"));

                // Variable-width outer grouping key stays 1-stage to avoid duplicating/re-hashing wide texts
                final String varKeyPlan = explainBatch(compiler, context, "SELECT k2, count_distinct(l) cd FROM g GROUP BY k2");
                TestUtils.assertContains(varKeyPlan, "count_distinct(l)");
                Assert.assertFalse(varKeyPlan, varKeyPlan.contains("distinct_arg"));

                final String[] queries = {
                        // Empty table -> 0 rows
                        "SELECT k, count_distinct(a) FROM empty_g GROUP BY k",
                        "SELECT k, count_distinct(vc) FROM empty_g GROUP BY k",
                        // NULL key with all-NULL distinct arg MUST emit (NULL, 0) and (1, 0)
                        "SELECT k, count_distinct(a) FROM null_key_all_null GROUP BY k ORDER BY k",
                        // Every supported type (plus BOOLEAN, BYTE, computed SYMBOL)
                        "SELECT k, count_distinct(sh) FROM g GROUP BY k ORDER BY k",
                        "SELECT k, count_distinct(i) FROM g GROUP BY k ORDER BY k",
                        "SELECT k, count_distinct(l) FROM g GROUP BY k ORDER BY k",
                        "SELECT k, count_distinct(ip) FROM g GROUP BY k ORDER BY k",
                        "SELECT k, count_distinct(dt) FROM g GROUP BY k ORDER BY k",
                        "SELECT k, count_distinct(ts_col) FROM g GROUP BY k ORDER BY k",
                        "SELECT k, count_distinct(u) FROM g GROUP BY k ORDER BY k",
                        "SELECT k, count_distinct(l256) FROM g GROUP BY k ORDER BY k",
                        "SELECT k, count_distinct(st) FROM g GROUP BY k ORDER BY k",
                        "SELECT k, count_distinct(vc) FROM g GROUP BY k ORDER BY k",
                        "SELECT k, count_distinct(sym) FROM g GROUP BY k ORDER BY k",
                        "SELECT k, count_distinct(b) FROM g GROUP BY k ORDER BY k",
                        "SELECT k, count_distinct(by) FROM g GROUP BY k ORDER BY k",
                        "SELECT k, count_distinct(vc::SYMBOL) FROM g GROUP BY k ORDER BY k",
                        // Composite keys, duplicate count_distinct on same column, count_distinct on own key
                        "SELECT k, k2, count_distinct(vc) FROM g GROUP BY k, k2 ORDER BY k, k2",
                        "SELECT k, count_distinct(l) c1, count_distinct(l) c2 FROM g GROUP BY k ORDER BY k",
                        "SELECT k, count_distinct(k) FROM g GROUP BY k ORDER BY k",
                        // Expression as distinct argument
                        "SELECT k, count_distinct(l + 1) FROM g GROUP BY k ORDER BY k",
                        // Untouched patterns: multiple distinct columns, mixed aggregates, FILTER, GROUPING SETS
                        "SELECT k, count_distinct(i) ci, count_distinct(l) cl FROM g GROUP BY k ORDER BY k",
                        "SELECT k, count_distinct(l) cd, sum(v) sv, count() cnt, min(i) mi, max(i) ma FROM g GROUP BY k ORDER BY k",
                        "SELECT k, count_distinct(l) FILTER (WHERE v > 5) FROM g GROUP BY k ORDER BY k",
                        "SELECT k, k2, count_distinct(l) FROM g GROUP BY GROUPING SETS ((k), (k2), ()) ORDER BY k, k2",
                        // SQL contexts: HAVING (including = 0 for all-NULL group!), ORDER BY, LIMIT, negative LIMIT
                        "SELECT k, count_distinct(l) cd FROM g GROUP BY k HAVING count_distinct(l) = 0 ORDER BY k",
                        "SELECT k, count_distinct(l) cd FROM g GROUP BY k HAVING count_distinct(l) >= 1 ORDER BY cd DESC, k ASC LIMIT 2",
                        "SELECT k, count_distinct(l) cd FROM g GROUP BY k ORDER BY k LIMIT -2",
                        // Subquery, CTE, JOIN, UNION / EXCEPT / INTERSECT, Window, Stream-ordered ts, View
                        "SELECT * FROM (SELECT k, count_distinct(vc) cd FROM g GROUP BY k) ORDER BY k",
                        "WITH cte AS (SELECT k, count_distinct(l) cd FROM g GROUP BY k) SELECT a.k, a.cd, b.cd FROM cte a JOIN cte b ON a.k = b.k ORDER BY a.k",
                        "SELECT k, count_distinct(l) cd FROM g GROUP BY k UNION ALL SELECT k, count_distinct(i) cd FROM g GROUP BY k ORDER BY k, cd",
                        "SELECT k, cd, sum(cd) OVER (ORDER BY k) running FROM (SELECT k, count_distinct(l) cd FROM g GROUP BY k) ORDER BY k",
                        "SELECT ts, count_distinct(l) FROM g GROUP BY ts ORDER BY ts",
                        "SELECT ts, count_distinct(l) FROM g SAMPLE BY 1d ORDER BY ts",
                        "SELECT ts, count_distinct(sym) FROM g SAMPLE BY 1d ORDER BY ts",
                        // Larger parallel dataset including all-NULL groups (k=0 for u, k=1 for sp)
                        "SELECT k, count_distinct(u) cd FROM g_big GROUP BY k ORDER BY cd DESC, k ASC LIMIT 15",
                        "SELECT k, count_distinct(sp) cd FROM g_big GROUP BY k ORDER BY cd DESC, k ASC LIMIT 15",
                        "SELECT k, count_distinct(u) cd FROM g_big GROUP BY k HAVING count_distinct(u) = 0 ORDER BY k",
                        "SELECT k, count_distinct(sp) cd FROM g_big GROUP BY k HAVING count_distinct(sp) = 0 ORDER BY k",
                        // Unread grouping key on outer of 3C rewrite (3A + 3C combined!)
                        "SELECT sum(cd) FROM (SELECT sp, count_distinct(u) cd FROM g_big GROUP BY sp)"
                };

                final SqlExecutionContext serialCtx = TestUtils.createSqlExecutionCtx(engine, 1);
                for (String sql : queries) {
                    assertBatchMatchesLegacy(compiler, context, sql);
                    assertBatchMatchesLegacy(compiler, serialCtx, sql);
                }

                // Bind variable reuse check (execute twice with different bind values)
                final BindVariableServiceImpl bind = new BindVariableServiceImpl(configuration);
                final SqlExecutionContextImpl bindCtx = TestUtils.createSqlExecutionCtx(engine, 4);
                bindCtx.with(bind);
                final String bindSql = "SELECT k, count_distinct(u) cd FROM g_big WHERE v <= $1::LONG GROUP BY k ORDER BY k";
                try (RecordCursorFactory factory = compileWithEngine(compiler, bindCtx, QueryEngine.BATCH, bindSql)) {
                    for (long threshold : new long[]{0, 3, 9}) {
                        bind.setLong(0, threshold);
                        final String expected = runSql(compiler, bindCtx, QueryEngine.LEGACY, bindSql);
                        bindCtx.setQueryEngine(QueryEngine.BATCH);
                        Assert.assertEquals("threshold=" + threshold, expected, printFactory(factory, bindCtx));
                        assertZeroTrackedMemory(bindCtx);
                    }
                }

                // Extra types (TIMESTAMP_NS, DOUBLE/FLOAT special values, DECIMAL, CHAR), fallible expressions,
                // and ungrouped count_distinct with LIMIT / EXCEPT / INTERSECT
                engine.execute("""
                        CREATE TABLE g_extra (
                            k INT,
                            tns TIMESTAMP_NS,
                            d DOUBLE,
                            f FLOAT,
                            dec DECIMAL(18, 4),
                            ch CHAR,
                            v INT
                        )
                        """, context);
                engine.execute("""
                        INSERT INTO g_extra VALUES
                            (0, NULL, NULL, NULL, NULL, 'a', 0),
                            (0, NULL, NULL, NULL, NULL, 'a', 0),
                            (1, '1965-01-01T00:00:00.123456789Z', -0.0, -0.0f, -12345.6789m, 'a', 2),
                            (1, '1965-01-01T00:00:00.123456789Z', 0.0, 0.0f, 0.0000m, 'b', 5),
                            (1, '2099-12-31T23:59:59.999999999Z', 1.0 / 0.0, 1.0f / 0.0f, 12345.6789m, 'a', 2),
                            (1, NULL, -1.0 / 0.0, -1.0f / 0.0f, NULL, 'c', 0),
                            (2, '2024-06-15T12:00:00.000000001Z', 4.9e-324, 1.4e-45f, 0.0001m, 'z', 10),
                            (2, '2024-06-15T12:00:00.000000002Z', 1.0, 1.0f, 0.0001m, 'z', 10)
                        """, context);
                engine.execute("CREATE TABLE g_set1 AS (SELECT CASE WHEN x % 7 = 0 THEN NULL ELSE (x % 30)::LONG END x FROM long_sequence(200))", context);
                engine.execute("CREATE TABLE g_set2 AS (SELECT CASE WHEN x % 9 = 0 THEN NULL ELSE ((x + 15) % 30)::LONG END x FROM long_sequence(200))", context);

                final String[] extraQueries = {
                        "SELECT k, count_distinct(tns) FROM g_extra GROUP BY k ORDER BY k",
                        "SELECT tns, count_distinct(k) FROM g_extra GROUP BY tns ORDER BY tns",
                        // DOUBLE / FLOAT special values (NULL/NaN, -0.0, +0.0, +/-Infinity, smallest positive), DECIMAL, CHAR
                        "SELECT d, count_distinct(k) FROM g_extra GROUP BY d ORDER BY d",
                        "SELECT f, count_distinct(k) FROM g_extra GROUP BY f ORDER BY f",
                        "SELECT dec, count_distinct(k) FROM g_extra GROUP BY dec ORDER BY dec",
                        "SELECT ch, count_distinct(k) FROM g_extra GROUP BY ch ORDER BY ch",
                        "SELECT count_distinct(tns) FROM g_extra",
                        // Fallible expression guarded by WHERE v != 0 must not trigger divide-by-zero
                        "SELECT k, count_distinct(10 / v) FROM g_extra WHERE v != 0 GROUP BY k ORDER BY k",
                        // Ungrouped count_distinct over EXCEPT, INTERSECT, and LIMIT
                        "SELECT count_distinct(x) FROM (SELECT x FROM g_set1 EXCEPT SELECT x FROM g_set2)",
                        "SELECT count_distinct(x) FROM (SELECT x FROM g_set1 INTERSECT SELECT x FROM g_set2)",
                        "SELECT count_distinct(x) FROM (SELECT x FROM g_set1 ORDER BY x LIMIT 50)",
                        "SELECT count_distinct(x) FROM g_set1 LIMIT 0"
                };
                for (String sql : extraQueries) {
                    assertBatchMatchesLegacy(compiler, context, sql);
                    assertBatchMatchesLegacy(compiler, serialCtx, sql);
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testC1PerMorselHashGroupByVarcharOwnershipAndStringAgg() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                // 100k rows with wide VARCHAR (>16 bytes so non-inlined slice pointers are used) across multiple partitions
                engine.execute("""
                        CREATE TABLE t_c1 AS (
                            SELECT
                                concat('wide_varchar_key_payload_', x % 30_000, '_suffix_text')::VARCHAR vc,
                                (x % 30_000)::INT id,
                                (x % 17)::INT i,
                                (x % 100)::DOUBLE d,
                                timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L) ts
                            FROM long_sequence(100_000)
                        ) TIMESTAMP(ts) PARTITION BY HOUR
                        """, context);
                engine.execute("""
                        CREATE TABLE t_set_a AS (
                            SELECT
                                concat('set_op_wide_varchar_value_', x % 8_000, '_payload')::VARCHAR vc,
                                (x % 8_000)::INT id,
                                timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000L) ts
                            FROM long_sequence(10_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """, context);
                engine.execute("""
                        CREATE TABLE t_set_b AS (
                            SELECT
                                concat('set_op_wide_varchar_value_', (x + 4_000) % 8_000, '_payload')::VARCHAR vc,
                                ((x + 4_000) % 8_000)::INT id,
                                timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000L) ts
                            FROM long_sequence(10_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """, context);

                final String[] queries = {
                        // Exact C1 repro: per-morsel HashGroupBy feeding DISTINCT or GROUP BY with wide VARCHAR
                        "SELECT DISTINCT * FROM (SELECT vc, id, sum(i) c FROM t_c1 GROUP BY vc, id) ORDER BY id, vc",
                        "SELECT vc, id, max(c) mc FROM (SELECT vc, id, sum(i) c FROM t_c1 GROUP BY vc, id) GROUP BY vc, id ORDER BY id, vc",
                        // Per-morsel HashGroupBy over SAMPLE BY
                        "SELECT ts, vc, count() FROM (SELECT ts, vc, sum(d) s FROM t_c1 SAMPLE BY 1m) GROUP BY ts, vc ORDER BY ts, vc LIMIT 200",
                        // string_agg(vc) across per-morsel HashGroupBy (previously leaked / corrupted raw heap slices)
                        "SELECT id, string_agg(vc, ',') sa FROM (SELECT vc, id, sum(i) c FROM t_c1 GROUP BY vc, id) GROUP BY id ORDER BY id LIMIT 200",
                        // EXCEPT and INTERSECT below DISTINCT
                        "SELECT DISTINCT * FROM (SELECT vc, id FROM t_set_a EXCEPT SELECT vc, id FROM t_set_b) ORDER BY id, vc",
                        "SELECT DISTINCT * FROM (SELECT vc, id FROM t_set_a INTERSECT SELECT vc, id FROM t_set_b) ORDER BY id, vc"
                };

                final SqlExecutionContext parallelCtx = context;
                final SqlExecutionContext serialCtx = TestUtils.createSqlExecutionCtx(engine, 1);

                // Pass 1: native partitions (both 4 workers and 1 worker, 3 runs each)
                for (String sql : queries) {
                    assertBatchMatchesLegacyRuns(compiler, parallelCtx, sql, 3);
                    assertBatchMatchesLegacyRuns(compiler, serialCtx, sql, 3);
                }

                // Pass 2: convert partitions to Parquet and re-verify (both 4 workers and 1 worker)
                engine.execute("ALTER TABLE t_c1 CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                for (int i = 0; i < 3; i++) {
                    assertBatchMatchesLegacyRuns(compiler, parallelCtx, queries[i], 2);
                    assertBatchMatchesLegacyRuns(compiler, serialCtx, queries[i], 2);
                }

                // Pass 3: first/last/min/max of VARCHAR, plus STRING, BINARY, DOUBLE[], edge-case VARCHARs (>64KB), and toTop()
                engine.execute("""
                        CREATE TABLE t_bin_dim AS (
                            SELECT (x - 1)::INT id, CASE WHEN x % 9 = 0 THEN NULL ELSE rnd_bin(8, 32, 0) END bin
                            FROM long_sequence(4_000)
                        )
                        """, context);
                engine.execute("""
                        CREATE TABLE t_c1_types AS (
                            SELECT
                                (x % 4_000)::INT id,
                                CASE x % 11
                                    WHEN 0 THEN NULL
                                    WHEN 1 THEN ''::VARCHAR
                                    WHEN 2 THEN 'short'::VARCHAR
                                    WHEN 3 THEN concat('wide_vc_key_', x % 500, '_payload_text_over_16b')::VARCHAR
                                    ELSE concat('vc_val_', x % 2_000, '_long_payload_bytes')::VARCHAR
                                END vc,
                                CASE WHEN x % 7 = 0 THEN NULL ELSE concat('str_payload_', x % 2_000) END s,
                                d.bin,
                                CASE WHEN x % 5 = 0 THEN NULL::DOUBLE[] ELSE ARRAY[(x % 50)::DOUBLE, ((x + 1) % 50)::DOUBLE] END arr,
                                timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L) ts
                            FROM long_sequence(20_000)
                            JOIN t_bin_dim d ON d.id = (x % 4_000)::INT
                        ) TIMESTAMP(ts) PARTITION BY HOUR
                        """, context);
                engine.execute("""
                        CREATE TABLE t_c1_huge (id INT, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR
                        """, context);
                engine.execute("""
                        INSERT INTO t_c1_huge
                        SELECT
                            (x % 20)::INT,
                            CASE x % 5
                                WHEN 0 THEN NULL
                                WHEN 1 THEN ''::VARCHAR
                                WHEN 2 THEN 'tiny'::VARCHAR
                                WHEN 3 THEN concat('out_of_line_payload_', x, '_bytes_text')::VARCHAR
                                ELSE concat('h', x, '_', lpad('a'::VARCHAR, 70_000, 'x'::VARCHAR))::VARCHAR
                            END,
                            timestamp_sequence('2024-01-01T00:00:00.000000Z', 600_000_000L)
                        FROM long_sequence(60)
                        """, context);

                final String[] extraMorselQueries = {
                        // first/last/min/max of VARCHAR in per-morsel HashGroupBy
                        "SELECT DISTINCT * FROM (SELECT id, first(vc) fvc, last(vc) lvc, min(vc) mivc, max(vc) mavc FROM t_c1_types GROUP BY id) ORDER BY id LIMIT 200",
                        // STRING, BINARY, and DOUBLE[] in per-morsel HashGroupBy
                        "SELECT DISTINCT * FROM (SELECT id, s, bin, first(s) fs, last(s) ls, first(arr) fa, last(arr) la FROM t_c1_types GROUP BY id, s, bin) ORDER BY id, s LIMIT 200",
                        // Edge-case VARCHARs including NULL, empty, short, out-of-line, and >64KB multi-chunk across partitions
                        "SELECT DISTINCT * FROM (SELECT ts, id, first(vc) fvc, last(vc) lvc FROM t_c1_huge GROUP BY ts, id) ORDER BY ts, id",
                        "SELECT id, min(vc) mivc, max(vc) mavc FROM (SELECT ts, id, vc, count() c FROM t_c1_huge GROUP BY ts, id, vc) GROUP BY id ORDER BY id"
                };
                for (String sql : extraMorselQueries) {
                    assertBatchMatchesLegacyRuns(compiler, parallelCtx, sql, 2);
                    assertBatchMatchesLegacyRuns(compiler, serialCtx, sql, 2);
                }

                // cursor.toTop() on per-morsel HashGroupBy
                assertBatchToTopMatchesLegacy(compiler, parallelCtx, "SELECT DISTINCT * FROM (SELECT vc, id, sum(i) c FROM t_c1 GROUP BY vc, id) ORDER BY id, vc LIMIT 50");
                assertBatchToTopMatchesLegacy(compiler, serialCtx, "SELECT DISTINCT * FROM (SELECT id, first(vc) fvc, last(vc) lvc FROM t_c1_types GROUP BY id) ORDER BY id LIMIT 50");
            } finally {
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testC1SubplanSharingPreservesSharedSiblings() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                engine.execute("CREATE TABLE sh_left (id INT, tag VARCHAR)", context);
                engine.execute("INSERT INTO sh_left VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e')", context);
                engine.execute("CREATE TABLE sh_right (id INT, val LONG)", context);
                engine.execute("INSERT INTO sh_right VALUES (1, 100), (2, 100), (3, NULL)", context);
                engine.execute("CREATE TABLE sh_grp (k INT, a LONG)", context);
                engine.execute("INSERT INTO sh_grp VALUES (1, NULL), (1, 10), (1, 10), (2, NULL), (2, NULL), (3, 20), (NULL, NULL)", context);

                final String[] queries = {
                        // Shared LEFT JOIN: pushing null != val into joined would turn LEFT JOIN into INNER JOIN and break count()!
                        "WITH joined AS (SELECT a.id, b.val FROM sh_left a LEFT JOIN sh_right b ON a.id = b.id) "
                                + "SELECT count_distinct(val) c FROM joined UNION ALL SELECT count() c FROM joined",
                        // Shared GROUP BY: pushing null != a into g would drop NULL groups and break count()!
                        "WITH g AS (SELECT k, a FROM sh_grp GROUP BY k, a) "
                                + "SELECT count_distinct(a) c FROM g UNION ALL SELECT count() c FROM g",
                        // Shared ungrouped and grouped count_distinct CTE read twice
                        "WITH c AS (SELECT count_distinct(a) cd FROM sh_grp) SELECT cd FROM c UNION ALL SELECT cd FROM c",
                        "WITH c AS (SELECT k, count_distinct(a) cd FROM sh_grp GROUP BY k) "
                                + "SELECT k, cd FROM c UNION ALL SELECT k, cd FROM c ORDER BY k, cd"
                };

                final SqlExecutionContext serialCtx = TestUtils.createSqlExecutionCtx(engine, 1);
                for (String sql : queries) {
                    assertBatchMatchesLegacy(compiler, context, sql);
                    assertBatchMatchesLegacy(compiler, serialCtx, sql);
                }
            } finally {
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testCountDistinctSymbolEarlyExitAndEdgeCases() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                engine.execute("CREATE TABLE sym_empty (s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
                engine.execute("""
                        CREATE TABLE sym_all_null AS (
                            SELECT NULL::SYMBOL s, timestamp_sequence(0, 1_000) ts FROM long_sequence(10_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """, context);
                engine.execute("""
                        CREATE TABLE sym_small AS (
                            SELECT
                                (CASE WHEN x % 9 = 0 THEN NULL ELSE concat('s', x % 8) END)::SYMBOL s8,
                                concat('k', x % 3_000)::SYMBOL s3k,
                                (x % 100)::INT v,
                                timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L) ts
                            FROM long_sequence(200_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """, context);
                // Table whose dropped partition leaves fewer distinct symbols in data than in StaticSymbolTable
                engine.execute("""
                        CREATE TABLE sym_dropped (s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY
                        """, context);
                engine.execute("""
                        INSERT INTO sym_dropped VALUES
                            ('only_day1_a', '2024-01-01T00:00:00.000000Z'),
                            ('only_day1_b', '2024-01-01T01:00:00.000000Z'),
                            ('day2_a', '2024-01-02T00:00:00.000000Z'),
                            ('day2_b', '2024-01-02T01:00:00.000000Z'),
                            (NULL, '2024-01-02T02:00:00.000000Z')
                        """, context);
                engine.execute("ALTER TABLE sym_dropped DROP PARTITION LIST '2024-01-01'", context);
                // Table with a SYMBOL column added after data exists (LAYOUT_ABSENT in older partition)
                engine.execute("""
                        CREATE TABLE sym_added AS (
                            SELECT x::INT v, timestamp_sequence('2024-01-01T00:00:00.000000Z', 10_000_000L) ts
                            FROM long_sequence(5_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """, context);
                engine.execute("ALTER TABLE sym_added ADD COLUMN s SYMBOL", context);
                engine.execute("""
                        INSERT INTO sym_added VALUES
                            (1, '2024-01-03T00:00:00.000000Z', 'late_a'),
                            (2, '2024-01-03T00:01:00.000000Z', 'late_b')
                        """, context);
                engine.execute("CREATE TABLE sym_grow (s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
                engine.execute("""
                        INSERT INTO sym_grow
                        SELECT concat('g', x % 8)::SYMBOL, timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000L)
                        FROM long_sequence(10_000)
                        """, context);

                final String[] queries = {
                        "SELECT count_distinct(s) FROM sym_empty",
                        "SELECT count_distinct(s) FROM sym_all_null",
                        "SELECT count_distinct(s8) FROM sym_small",
                        "SELECT count_distinct(s3k) FROM sym_small",
                        "SELECT count_distinct(s8), count_distinct(s3k) FROM sym_small",
                        "SELECT count_distinct(s8) FROM sym_small WHERE v < 5",
                        "SELECT count_distinct(s8) FROM sym_small WHERE v < 0",
                        "SELECT count_distinct(s3k) FROM sym_small WHERE v = 42",
                        "SELECT count_distinct(s) FROM sym_dropped",
                        "SELECT count_distinct(s) FROM sym_added",
                        // Non-static symbol (UNION ALL / computed cast) must still return exact results
                        "SELECT count_distinct(s) FROM (SELECT s8 s FROM sym_small WHERE v = 0 UNION ALL SELECT s3k s FROM sym_small WHERE v = 1)",
                        "SELECT count_distinct(concat('c', v % 11)::SYMBOL) FROM sym_small WHERE v < 50"
                };

                final SqlExecutionContext parallelCtx = context;
                final SqlExecutionContext serialCtx = TestUtils.createSqlExecutionCtx(engine, 1);

                for (String sql : queries) {
                    assertBatchMatchesLegacy(compiler, parallelCtx, sql);
                    assertBatchMatchesLegacy(compiler, serialCtx, sql);
                }

                // Parquet partition test
                engine.execute("ALTER TABLE sym_small CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                assertBatchMatchesLegacy(compiler, parallelCtx, "SELECT count_distinct(s8) FROM sym_small");
                assertBatchMatchesLegacy(compiler, parallelCtx, "SELECT count_distinct(s3k) FROM sym_small");
                assertBatchMatchesLegacy(compiler, parallelCtx, "SELECT count_distinct(s8), count_distinct(s3k) FROM sym_small WHERE v < 10");
                assertBatchMatchesLegacy(compiler, serialCtx, "SELECT count_distinct(s8) FROM sym_small");

                // Factory reuse + cursor.toTop() + symbol dictionary growth (8 -> 12 symbols)
                final String growSql = "SELECT count_distinct(s) FROM sym_grow";
                try (RecordCursorFactory factory = compileWithEngine(compiler, parallelCtx, QueryEngine.BATCH, growSql)) {
                    parallelCtx.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursor cursor = factory.getCursor(parallelCtx)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(8L, cursor.getRecord().getLong(0));
                        Assert.assertFalse(cursor.hasNext());
                        cursor.toTop();
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(8L, cursor.getRecord().getLong(0));
                        Assert.assertFalse(cursor.hasNext());
                    }
                    assertZeroTrackedMemory(parallelCtx);

                    // Grow the symbol table and re-run the same compiled factory
                    engine.execute("""
                            INSERT INTO sym_grow VALUES
                                ('g8', '2024-01-02T00:00:00.000000Z'),
                                ('g9', '2024-01-02T00:00:01.000000Z'),
                                ('g10', '2024-01-02T00:00:02.000000Z'),
                                ('g11', '2024-01-02T00:00:03.000000Z')
                            """, context);
                    parallelCtx.setQueryEngine(QueryEngine.BATCH);
                    Assert.assertEquals("count_distinct\n12\n", printFactory(factory, parallelCtx));
                    assertZeroTrackedMemory(parallelCtx);
                }

                // EXPLAIN, LIMIT 0, and cancellation checks
                final String plan = explainBatch(compiler, parallelCtx, "SELECT count_distinct(s8) FROM sym_small");
                TestUtils.assertContains(plan, "count_distinct(s8)");
                Assert.assertFalse("expected direct CountDistinctSymbol without rewrite filter:\n" + plan, plan.contains("filter: null != s8"));
                Assert.assertFalse("expected direct CountDistinctSymbol without grouping keys:\n" + plan, plan.contains("keys: [s8]"));
                assertBatchMatchesLegacy(compiler, parallelCtx, "SELECT count_distinct(s8) FROM sym_small LIMIT 0");
                assertBatchMatchesLegacy(compiler, serialCtx, "SELECT count_distinct(s8) FROM sym_small LIMIT 0");

                final SqlExecutionContextImpl cancelCtx = TestUtils.createSqlExecutionCtx(engine, 4);
                cancelCtx.setQueryEngine(QueryEngine.BATCH);
                final AtomicBooleanCircuitBreaker cancelCb = new AtomicBooleanCircuitBreaker(engine);
                cancelCtx.with(cancelCb);
                try (RecordCursorFactory factory = compiler.compile("SELECT count_distinct(s3k) FROM sym_small", cancelCtx).getRecordCursorFactory()) {
                    try (RecordCursor cursor = factory.getCursor(cancelCtx)) {
                        cancelCb.cancel();
                        while (cursor.hasNext()) {
                            // should cancel
                        }
                        Assert.fail("expected cancellation");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isCancellation());
                    }
                    assertZeroTrackedMemory(cancelCtx);
                }
                assertBatchMatchesLegacy(compiler, parallelCtx, "SELECT count_distinct(s3k) FROM sym_small");
            } finally {
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testCountDistinctSymbolReuseFallbackAndEdgeCases() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 256);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            try {
                // C2 & H2: multi-partition table with added SYMBOL column (LAYOUT_ABSENT in early partitions)
                engine.execute("""
                        CREATE TABLE sym_reuse AS (
                            SELECT
                                1::INT grp,
                                concat('s', x % 15)::SYMBOL s,
                                timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L) ts
                            FROM long_sequence(8_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """, context);
                engine.execute("ALTER TABLE sym_reuse ADD COLUMN s_added SYMBOL", context);
                engine.execute("""
                        INSERT INTO sym_reuse
                        SELECT
                            2::INT,
                            concat('s', 15 + (x % 2))::SYMBOL,
                            timestamp_sequence('2024-01-03T00:00:00.000000Z', 1_000_000L),
                            concat('added_', x % 3)::SYMBOL
                        FROM long_sequence(20)
                        """, context);
                engine.execute("""
                        INSERT INTO sym_reuse
                        SELECT
                            3::INT,
                            concat('s', 10 + (x % 5))::SYMBOL,
                            timestamp_sequence('2024-01-04T00:00:00.000000Z', 1_000_000L),
                            concat('added_', 2 + (x % 4))::SYMBOL
                        FROM long_sequence(500)
                        """, context);
                // H2: added SYMBOL column with 0 symbols ever inserted (knownCount == 0 across LAYOUT_ABSENT & NULLs)
                engine.execute("""
                        CREATE TABLE sym_added_zero AS (
                            SELECT x::INT v, timestamp_sequence('2024-01-01T00:00:00.000000Z', 10_000_000L) ts
                            FROM long_sequence(1_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """, context);
                engine.execute("ALTER TABLE sym_added_zero ADD COLUMN s SYMBOL", context);
                engine.execute("INSERT INTO sym_added_zero VALUES (1, '2024-01-03T00:00:00.000000Z', NULL)", context);

                // C2: 4-worker cached factory reuse where Driver 0 gets 0 rows or LAYOUT_ABSENT after allocating bits
                final BindVariableServiceImpl bind = new BindVariableServiceImpl(configuration);
                final SqlExecutionContextImpl reuseCtx = TestUtils.createSqlExecutionCtx(engine, 4);
                reuseCtx.with(bind);
                final String grpSql = "SELECT count_distinct(s) FROM sym_reuse WHERE grp = $1::INT";
                try (RecordCursorFactory factory = compileWithEngine(compiler, reuseCtx, QueryEngine.BATCH, grpSql)) {
                    for (int grp : new int[]{1, 2, 999, 3, 2, 1}) {
                        bind.setInt(0, grp);
                        final String expected = runSql(compiler, reuseCtx, QueryEngine.LEGACY, grpSql);
                        reuseCtx.setQueryEngine(QueryEngine.BATCH);
                        Assert.assertEquals("grp=" + grp, expected, printFactory(factory, reuseCtx));
                        assertZeroTrackedMemory(reuseCtx);
                    }
                }
                final String addedSql = "SELECT count_distinct(s_added) FROM sym_reuse WHERE grp <= $1::INT";
                try (RecordCursorFactory factory = compileWithEngine(compiler, reuseCtx, QueryEngine.BATCH, addedSql)) {
                    for (int maxGrp : new int[]{3, 1, 2, 1, 3}) {
                        bind.setInt(0, maxGrp);
                        final String expected = runSql(compiler, reuseCtx, QueryEngine.LEGACY, addedSql);
                        reuseCtx.setQueryEngine(QueryEngine.BATCH);
                        Assert.assertEquals("maxGrp=" + maxGrp, expected, printFactory(factory, reuseCtx));
                        assertZeroTrackedMemory(reuseCtx);
                    }
                }

                // H2: 1-worker execution on LAYOUT_ABSENT first partition (both non-empty and 0-symbol added columns)
                final SqlExecutionContext serialCtx = TestUtils.createSqlExecutionCtx(engine, 1);
                assertBatchMatchesLegacy(compiler, serialCtx, "SELECT count_distinct(s_added) FROM sym_reuse");
                assertBatchMatchesLegacy(compiler, context, "SELECT count_distinct(s_added) FROM sym_reuse");
                assertBatchMatchesLegacy(compiler, serialCtx, "SELECT count_distinct(s_added) FROM sym_reuse WHERE grp >= 1");
                assertBatchMatchesLegacy(compiler, serialCtx, "SELECT count_distinct(s) FROM sym_added_zero");
                assertBatchMatchesLegacy(compiler, context, "SELECT count_distinct(s) FROM sym_added_zero");

                // Indexed vs non-indexed SYMBOL + mixed early-exit (s8 reaches all 8 in batch 0, s_rare never reaches all!)
                engine.execute("""
                        CREATE TABLE sym_mixed (
                            s_idx SYMBOL INDEX,
                            s_plain SYMBOL,
                            s_rare SYMBOL,
                            ts TIMESTAMP
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """, context);
                engine.execute("""
                        INSERT INTO sym_mixed
                        SELECT
                            concat('idx_', x % 8)::SYMBOL,
                            concat('pln_', x % 8)::SYMBOL,
                            concat('rare_day1_', x % 10)::SYMBOL,
                            timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L)
                        FROM long_sequence(1_000)
                        """, context);
                engine.execute("""
                        INSERT INTO sym_mixed
                        SELECT
                            concat('idx_', x % 8)::SYMBOL,
                            concat('pln_', x % 8)::SYMBOL,
                            concat('rare_day2_', x % 3)::SYMBOL,
                            timestamp_sequence('2024-01-02T00:00:00.000000Z', 1_000_000L)
                        FROM long_sequence(2_000)
                        """, context);
                // Drop day 1 so s_rare dictionary has 13 symbols while data only contains 3 (never early-exits)
                engine.execute("ALTER TABLE sym_mixed DROP PARTITION LIST '2024-01-01'", context);

                final String[] mixedQueries = {
                        "SELECT count_distinct(s_idx) FROM sym_mixed",
                        "SELECT count_distinct(s_plain) FROM sym_mixed",
                        "SELECT count_distinct(s_idx), count_distinct(s_rare) FROM sym_mixed",
                        "SELECT count_distinct(s_plain), count_distinct(s_rare) FROM sym_mixed"
                };
                for (String sql : mixedQueries) {
                    assertBatchMatchesLegacy(compiler, context, sql);
                    assertBatchMatchesLegacy(compiler, serialCtx, sql);
                }

                // > 262,144 distinct symbols exercising the reusable IntHashSet fallback path (4 workers & 1 worker)
                engine.execute("CREATE TABLE sym_huge (s SYMBOL CAPACITY 262144, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
                engine.execute("""
                        INSERT INTO sym_huge
                        SELECT concat('h', x)::SYMBOL, timestamp_sequence('2024-01-01T00:00:00.000000Z', 100L)
                        FROM long_sequence(265_000)
                        """, context);
                assertBatchMatchesLegacy(compiler, context, "SELECT count_distinct(s) FROM sym_huge");
                assertBatchMatchesLegacy(compiler, serialCtx, "SELECT count_distinct(s) FROM sym_huge");
                assertBatchMatchesLegacy(compiler, context, "SELECT count_distinct(s) FROM sym_huge WHERE ts < '2024-01-01T00:00:15.000000Z'");
            } finally {
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        }, configuration, LOG));
    }

    @Test
    public void testPart3CViewRoundTrip() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE g_view (k INT, l LONG)");
            execute("INSERT INTO g_view VALUES (0, NULL), (1, 10), (1, 10), (1, 20), (NULL, NULL), (NULL, 5)");
            execute("CREATE VIEW v_cd AS (SELECT k, count_distinct(l) cd FROM g_view GROUP BY k)");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                assertBatchMatchesLegacy(compiler, sqlExecutionContext, "SELECT * FROM v_cd ORDER BY k");
            }
        });
    }

    private static void assertZeroTrackedMemory(SqlExecutionContext context) {
        final MemoryTracker tracker = context.getMemoryTracker();
        if (tracker != null) {
            Assert.assertEquals(0, tracker.getUsed());
        }
    }

    private static RecordCursorFactory compileWithEngine(
            SqlCompiler compiler,
            SqlExecutionContext context,
            QueryEngine engine,
            String sql
    ) throws SqlException {
        context.setQueryEngine(engine);
        return compiler.compile(sql, context).getRecordCursorFactory();
    }

    private static String explainBatch(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        return runSql(compiler, context, QueryEngine.BATCH, "EXPLAIN " + sql);
    }

    private static String explainLegacy(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        return runSql(compiler, context, QueryEngine.LEGACY, "EXPLAIN " + sql);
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
        assertBatchMatchesLegacyRuns(compiler, context, sql, 2);
    }

    private void assertBatchMatchesLegacyRuns(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            int runs
    ) throws SqlException {
        final String legacy = runSql(compiler, context, QueryEngine.LEGACY, sql);
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            for (int run = 0; run < runs; run++) {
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
