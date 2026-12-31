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
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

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

                final String[] expected = expectedPart3A();
                for (int i = 0; i < queries.length; i++) {
                    assertBatchReturns(compiler, context, queries[i], expected[i]);
                }

                // Verify cursor.toTop() on unread-key paths (4 workers and 1 worker)
                final SqlExecutionContext serialCtx = TestUtils.createSqlExecutionCtx(engine, 1);
                assertBatchToTopReturns(compiler, context, queries[0], expected[0]);
                assertBatchToTopReturns(compiler, serialCtx, queries[1], expected[1]);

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
                assertBatchReturns(compiler, context, queries[0], expected[0]);

                // Also verify with Parquet partitions
                engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                for (int i = 0; i < queries.length; i++) {
                    assertBatchReturns(compiler, context, queries[i], expected[i]);
                }

                // Verify single-worker execution too
                for (int i = 0; i < queries.length; i++) {
                    assertBatchReturns(compiler, serialCtx, queries[i], expected[i]);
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

                // Exact expected outputs across empty, 1-row, all-NULL, mixed NULLs, count() vs count(col)
                final String[][] cases = {
                        // Empty table
                        {"SELECT count_distinct(k) FROM empty_t", "count_distinct\n0\n"},
                        {"SELECT count_distinct(vc) FROM empty_t", "count_distinct\n0\n"},
                        {"SELECT count() FROM (SELECT k FROM empty_t GROUP BY k)", "count\n0\n"},
                        {"SELECT count() FROM (SELECT DISTINCT vc FROM empty_t)", "count\n0\n"},
                        {"SELECT count(k) FROM (SELECT k FROM empty_t GROUP BY k)", "count\n0\n"},
                        {"SELECT count() FROM (SELECT null FROM empty_t GROUP BY null)", "count\n0\n"},
                        // Single row (non-null and NULL)
                        {"SELECT count_distinct(k) FROM one_row", "count_distinct\n1\n"},
                        {"SELECT count_distinct(kn) FROM one_row", "count_distinct\n0\n"},
                        {"SELECT count_distinct(vc) FROM one_row", "count_distinct\n1\n"},
                        {"SELECT count_distinct(vcn) FROM one_row", "count_distinct\n0\n"},
                        {"SELECT count() FROM (SELECT kn FROM one_row GROUP BY kn)", "count\n1\n"},
                        {"SELECT count(kn) FROM (SELECT kn FROM one_row GROUP BY kn)", "count\n0\n"},
                        // All-NULL table: count_distinct = 0, count() over GROUP BY = 1, count(col) over GROUP BY = 0!
                        {"SELECT count_distinct(k) FROM all_nulls", "count_distinct\n0\n"},
                        {"SELECT count_distinct(vc) FROM all_nulls", "count_distinct\n0\n"},
                        {"SELECT count() FROM (SELECT k FROM all_nulls GROUP BY k)", "count\n1\n"},
                        {"SELECT count() FROM (SELECT vc FROM all_nulls GROUP BY vc)", "count\n1\n"},
                        {"SELECT count() FROM (SELECT DISTINCT vc FROM all_nulls)", "count\n1\n"},
                        {"SELECT count(k) FROM (SELECT k FROM all_nulls GROUP BY k)", "count\n0\n"},
                        {"SELECT count(vc) FROM (SELECT vc FROM all_nulls GROUP BY vc)", "count\n0\n"},
                        // Mixed NULLs + empty string + 4-byte UTF-8 + MIN+1 / MAX bounds
                        {"SELECT count_distinct(k) FROM nulls_t", "count_distinct\n4\n"},
                        {"SELECT count_distinct(l) FROM nulls_t", "count_distinct\n5\n"},
                        {"SELECT count_distinct(vc) FROM nulls_t", "count_distinct\n4\n"},
                        {"SELECT count_distinct(s) FROM nulls_t", "count_distinct\n4\n"},
                        {"SELECT count() FROM (SELECT k FROM nulls_t GROUP BY k)", "count\n5\n"},
                        {"SELECT count(k) FROM (SELECT k FROM nulls_t GROUP BY k)", "count\n4\n"},
                        {"SELECT count() FROM (SELECT vc FROM nulls_t GROUP BY vc)", "count\n5\n"},
                        {"SELECT count(vc) FROM (SELECT vc FROM nulls_t GROUP BY vc)", "count\n4\n"},
                        {"SELECT count() FROM (SELECT DISTINCT vc FROM nulls_t)", "count\n5\n"},
                        {"SELECT count() FROM (SELECT k, vc FROM nulls_t GROUP BY k, vc)", "count\n7\n"},
                        {"SELECT count(k), count(vc), count() FROM (SELECT k, vc FROM nulls_t GROUP BY k, vc)", "count\tcount1\tcount2\n5\t5\t7\n"},
                        {"SELECT count(), count(*) FROM (SELECT k, l, vc FROM nulls_t GROUP BY k, l, vc)", "count\tcount1\n7\t7\n"},
                        {"SELECT count() FROM (SELECT null FROM nulls_t GROUP BY null)", "count\n1\n"},
                        // Ungrouped count_distinct with WHERE, subquery, CTE
                        {"SELECT count_distinct(vc) FROM nulls_t WHERE k IS NOT NULL", "count_distinct\n3\n"},
                        {"SELECT count_distinct(l) FROM (SELECT l FROM nulls_t WHERE l > 0)", "count_distinct\n4\n"},
                        {"WITH cte AS (SELECT vc FROM nulls_t) SELECT count_distinct(vc) FROM cte", "count_distinct\n4\n"},
                        // H1: uppercase COUNT() and duplicate unaliased expressions on S0 RowCount metadata
                        {"SELECT COUNT() FROM (SELECT k FROM nulls_t GROUP BY k)", "count\n5\n"},
                        {"SELECT count(), count() FROM (SELECT k FROM nulls_t GROUP BY k)", "count\tcount1\n5\t5\n"},
                        {"SELECT COUNT(), COUNT() FROM (SELECT k FROM nulls_t GROUP BY k)", "COUNT\tCOUNT1\n5\t5\n"},
                        // HAVING / outer filters > 0 and = 0 on count-only HashGroups
                        {"SELECT count() c FROM (SELECT vc FROM nulls_t GROUP BY vc) HAVING count() > 0", "c\n5\n"},
                        {"SELECT count() c FROM (SELECT vc FROM nulls_t GROUP BY vc) HAVING count() = 0", "c\n"},
                        {"SELECT count() c FROM (SELECT vc FROM empty_t GROUP BY vc) HAVING count() = 0", "c\n0\n"},
                        {"SELECT count() c FROM (SELECT vc FROM empty_t GROUP BY vc) HAVING count() > 0", "c\n"},
                        {"SELECT c FROM (SELECT count() c FROM (SELECT vc FROM nulls_t GROUP BY vc)) WHERE c > 0", "c\n5\n"},
                        {"SELECT c FROM (SELECT count() c FROM (SELECT vc FROM nulls_t GROUP BY vc)) WHERE c = 0", "c\n"},
                        // LIMIT 0 on count-only queries
                        {"SELECT count_distinct(vc) FROM nulls_t LIMIT 0", "count_distinct\n"},
                        {"SELECT count() FROM (SELECT vc FROM nulls_t GROUP BY vc) LIMIT 0", "count\n"}
                };

                final SqlExecutionContext serialCtx = TestUtils.createSqlExecutionCtx(engine, 1);
                for (String[] entry : cases) {
                    assertBatchReturns(compiler, context, entry[0], entry[1]);
                    assertBatchReturns(compiler, serialCtx, entry[0], entry[1]);
                }

                // Explicit metadata assertions for H1 (uppercase COUNT() normalizes to "count", and duplicate names deduplicate)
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
                assertBatchToTopReturns(compiler, context, "SELECT count_distinct(vc) FROM nulls_t", "count_distinct\n4\n");
                assertBatchToTopReturns(compiler, serialCtx, "SELECT count_distinct(vc) FROM nulls_t", "count_distinct\n4\n");
                assertBatchToTopReturns(compiler, context, "SELECT count() FROM (SELECT vc FROM nulls_t GROUP BY vc)", "count\n5\n");
                assertBatchToTopReturns(compiler, serialCtx, "SELECT count() FROM (SELECT vc FROM nulls_t GROUP BY vc)", "count\n5\n");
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

                final String[][] bigCases = expectedPart3BBig();
                for (String[] entry : bigCases) {
                    assertBatchReturns(compiler, context, entry[0], entry[1]);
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
                        final String expected = "count\n" + expectedBigVcGroupCount(limit) + '\n';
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
                assertBatchReturns(compiler, context, bigCases[0][0], bigCases[0][1]);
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
                // rewrites variable-width distinct arguments to two-stage, and leaves multi-distinct / mixed untouched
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

                // Variable-width outer grouping key stays 1-stage to avoid duplicating/re-hashing wide texts
                final String varKeyPlan = explainBatch(compiler, context, "SELECT k2, count_distinct(l) cd FROM g GROUP BY k2");
                TestUtils.assertContains(varKeyPlan, "count_distinct(l)");
                Assert.assertFalse(varKeyPlan, varKeyPlan.contains("distinct_arg"));

                final String[][] part3CCases = expectedPart3CQueries();
                final SqlExecutionContext serialCtx = TestUtils.createSqlExecutionCtx(engine, 1);
                for (String[] entry : part3CCases) {
                    if ("unordered_ties".equals(entry[2])) {
                        assertBatchMatchesMultiset(compiler, context, entry[0], entry[1]);
                        assertBatchMatchesMultiset(compiler, serialCtx, entry[0], entry[1]);
                    } else {
                        assertBatchReturns(compiler, context, entry[0], entry[1]);
                        assertBatchReturns(compiler, serialCtx, entry[0], entry[1]);
                    }
                }

                // Bind variable reuse check (execute twice with different bind values)
                final BindVariableServiceImpl bind = new BindVariableServiceImpl(configuration);
                final SqlExecutionContextImpl bindCtx = TestUtils.createSqlExecutionCtx(engine, 4);
                bindCtx.with(bind);
                final String bindSql = "SELECT k, count_distinct(u) cd FROM g_big WHERE v <= $1::LONG GROUP BY k ORDER BY k";
                try (RecordCursorFactory factory = compileWithEngine(compiler, bindCtx, QueryEngine.BATCH, bindSql)) {
                    for (long threshold : new long[]{0, 3, 9}) {
                        bind.setLong(0, threshold);
                        final String expected = expectedGBigBindThreshold(threshold);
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

                final String[][] extraCases = expectedPart3CExtraQueries();
                for (String[] entry : extraCases) {
                    if ("unordered_ties".equals(entry[2])) {
                        assertBatchMatchesMultiset(compiler, context, entry[0], entry[1]);
                        assertBatchMatchesMultiset(compiler, serialCtx, entry[0], entry[1]);
                    } else {
                        assertBatchReturns(compiler, context, entry[0], entry[1]);
                        assertBatchReturns(compiler, serialCtx, entry[0], entry[1]);
                    }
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

                final String[] expectedC1 = expectedC1Queries();
                final SqlExecutionContext parallelCtx = context;
                final SqlExecutionContext serialCtx = TestUtils.createSqlExecutionCtx(engine, 1);

                // Pass 1: native partitions (both 4 workers and 1 worker, 3 runs each)
                for (int i = 0; i < queries.length; i++) {
                    assertBatchReturnsRuns(compiler, parallelCtx, queries[i], expectedC1[i], 3);
                    assertBatchReturnsRuns(compiler, serialCtx, queries[i], expectedC1[i], 3);
                }

                // Pass 2: convert partitions to Parquet and re-verify (both 4 workers and 1 worker)
                engine.execute("ALTER TABLE t_c1 CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                for (int i = 0; i < 3; i++) {
                    assertBatchReturnsRuns(compiler, parallelCtx, queries[i], expectedC1[i], 2);
                    assertBatchReturnsRuns(compiler, serialCtx, queries[i], expectedC1[i], 2);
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
                final String[] binById = readBinDim(compiler, parallelCtx);
                final String[] expectedExtra = expectedC1ExtraQueries(binById);
                for (int i = 0; i < extraMorselQueries.length; i++) {
                    assertBatchReturnsRuns(compiler, parallelCtx, extraMorselQueries[i], expectedExtra[i], 2);
                    assertBatchReturnsRuns(compiler, serialCtx, extraMorselQueries[i], expectedExtra[i], 2);
                }

                // cursor.toTop() on per-morsel HashGroupBy
                assertBatchToTopReturns(compiler, parallelCtx, "SELECT DISTINCT * FROM (SELECT vc, id, sum(i) c FROM t_c1 GROUP BY vc, id) ORDER BY id, vc LIMIT 50",
                        firstNLines(expectedC1[0], 50));
                assertBatchToTopReturns(compiler, serialCtx, "SELECT DISTINCT * FROM (SELECT id, first(vc) fvc, last(vc) lvc FROM t_c1_types GROUP BY id) ORDER BY id LIMIT 50",
                        expectedC1TypesFirstLast50());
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

                final String[][] cases = {
                        // Shared LEFT JOIN: pushing null != val into joined would turn LEFT JOIN into INNER JOIN and break count()!
                        {
                                "WITH joined AS (SELECT a.id, b.val FROM sh_left a LEFT JOIN sh_right b ON a.id = b.id) "
                                        + "SELECT count_distinct(val) c FROM joined UNION ALL SELECT count() c FROM joined",
                                "c\n1\n5\n"
                        },
                        // Shared GROUP BY: pushing null != a into g would drop NULL groups and break count()!
                        {
                                "WITH g AS (SELECT k, a FROM sh_grp GROUP BY k, a) "
                                        + "SELECT count_distinct(a) c FROM g UNION ALL SELECT count() c FROM g",
                                "c\n2\n5\n"
                        },
                        // Shared ungrouped and grouped count_distinct CTE read twice
                        {
                                "WITH c AS (SELECT count_distinct(a) cd FROM sh_grp) SELECT cd FROM c UNION ALL SELECT cd FROM c",
                                "cd\n2\n2\n"
                        },
                        {
                                "WITH c AS (SELECT k, count_distinct(a) cd FROM sh_grp GROUP BY k) "
                                        + "SELECT k, cd FROM c UNION ALL SELECT k, cd FROM c ORDER BY k, cd",
                                "k\tcd\nnull\t0\nnull\t0\n1\t1\n1\t1\n2\t0\n2\t0\n3\t1\n3\t1\n"
                        }
                };

                final SqlExecutionContext serialCtx = TestUtils.createSqlExecutionCtx(engine, 1);
                for (String[] entry : cases) {
                    assertBatchReturns(compiler, context, entry[0], entry[1]);
                    assertBatchReturns(compiler, serialCtx, entry[0], entry[1]);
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

                final String[][] cases = {
                        {"SELECT count_distinct(s) FROM sym_empty", "count_distinct\n0\n"},
                        {"SELECT count_distinct(s) FROM sym_all_null", "count_distinct\n0\n"},
                        {"SELECT count_distinct(s8) FROM sym_small", "count_distinct\n8\n"},
                        {"SELECT count_distinct(s3k) FROM sym_small", "count_distinct\n3000\n"},
                        {"SELECT count_distinct(s8), count_distinct(s3k) FROM sym_small", "count_distinct\tcount_distinct1\n8\t3000\n"},
                        {"SELECT count_distinct(s8) FROM sym_small WHERE v < 5", "count_distinct\n8\n"},
                        {"SELECT count_distinct(s8) FROM sym_small WHERE v < 0", "count_distinct\n0\n"},
                        {"SELECT count_distinct(s3k) FROM sym_small WHERE v = 42", "count_distinct\n30\n"},
                        {"SELECT count_distinct(s) FROM sym_dropped", "count_distinct\n2\n"},
                        {"SELECT count_distinct(s) FROM sym_added", "count_distinct\n2\n"},
                        // Non-static symbol (UNION ALL / computed cast) must still return exact results
                        // v=0 -> s8 covers all 8 values {s0..s7} (since 100 % 8 = 4 -> 0,4; wait: x%100==0 => x%4==0 => x%8 in {0,4} -> 2 values!),
                        // v=1 -> s3k covers {k1, k101, ..., k2901} (30 values), disjoint from {s0, s4} -> 32 total!
                        {"SELECT count_distinct(s) FROM (SELECT s8 s FROM sym_small WHERE v = 0 UNION ALL SELECT s3k s FROM sym_small WHERE v = 1)", "count_distinct\n32\n"},
                        {"SELECT count_distinct(concat('c', v % 11)::SYMBOL) FROM sym_small WHERE v < 50", "count_distinct\n11\n"}
                };

                final SqlExecutionContext parallelCtx = context;
                final SqlExecutionContext serialCtx = TestUtils.createSqlExecutionCtx(engine, 1);

                for (String[] entry : cases) {
                    assertBatchReturns(compiler, parallelCtx, entry[0], entry[1]);
                    assertBatchReturns(compiler, serialCtx, entry[0], entry[1]);
                }

                // Parquet partition test
                engine.execute("ALTER TABLE sym_small CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                assertBatchReturns(compiler, parallelCtx, "SELECT count_distinct(s8) FROM sym_small", "count_distinct\n8\n");
                assertBatchReturns(compiler, parallelCtx, "SELECT count_distinct(s3k) FROM sym_small", "count_distinct\n3000\n");
                assertBatchReturns(compiler, parallelCtx, "SELECT count_distinct(s8), count_distinct(s3k) FROM sym_small WHERE v < 10", "count_distinct\tcount_distinct1\n8\t300\n");
                assertBatchReturns(compiler, serialCtx, "SELECT count_distinct(s8) FROM sym_small", "count_distinct\n8\n");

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
                assertBatchReturns(compiler, parallelCtx, "SELECT count_distinct(s8) FROM sym_small LIMIT 0", "count_distinct\n");
                assertBatchReturns(compiler, serialCtx, "SELECT count_distinct(s8) FROM sym_small LIMIT 0", "count_distinct\n");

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
                assertBatchReturns(compiler, parallelCtx, "SELECT count_distinct(s3k) FROM sym_small", "count_distinct\n3000\n");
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
                final int[][] grpCases = {{1, 15}, {2, 2}, {999, 0}, {3, 5}, {2, 2}, {1, 15}};
                try (RecordCursorFactory factory = compileWithEngine(compiler, reuseCtx, QueryEngine.BATCH, grpSql)) {
                    for (int[] c : grpCases) {
                        final int grp = c[0];
                        bind.setInt(0, grp);
                        final String expected = "count_distinct\n" + c[1] + '\n';
                        reuseCtx.setQueryEngine(QueryEngine.BATCH);
                        Assert.assertEquals("grp=" + grp, expected, printFactory(factory, reuseCtx));
                        assertZeroTrackedMemory(reuseCtx);
                    }
                }
                final String addedSql = "SELECT count_distinct(s_added) FROM sym_reuse WHERE grp <= $1::INT";
                final int[][] addedCases = {{3, 6}, {1, 0}, {2, 3}, {1, 0}, {3, 6}};
                try (RecordCursorFactory factory = compileWithEngine(compiler, reuseCtx, QueryEngine.BATCH, addedSql)) {
                    for (int[] c : addedCases) {
                        final int maxGrp = c[0];
                        bind.setInt(0, maxGrp);
                        final String expected = "count_distinct\n" + c[1] + '\n';
                        reuseCtx.setQueryEngine(QueryEngine.BATCH);
                        Assert.assertEquals("maxGrp=" + maxGrp, expected, printFactory(factory, reuseCtx));
                        assertZeroTrackedMemory(reuseCtx);
                    }
                }

                // H2: 1-worker execution on LAYOUT_ABSENT first partition (both non-empty and 0-symbol added columns)
                final SqlExecutionContext serialCtx = TestUtils.createSqlExecutionCtx(engine, 1);
                assertBatchReturns(compiler, serialCtx, "SELECT count_distinct(s_added) FROM sym_reuse", "count_distinct\n6\n");
                assertBatchReturns(compiler, context, "SELECT count_distinct(s_added) FROM sym_reuse", "count_distinct\n6\n");
                assertBatchReturns(compiler, serialCtx, "SELECT count_distinct(s_added) FROM sym_reuse WHERE grp >= 1", "count_distinct\n6\n");
                assertBatchReturns(compiler, serialCtx, "SELECT count_distinct(s) FROM sym_added_zero", "count_distinct\n0\n");
                assertBatchReturns(compiler, context, "SELECT count_distinct(s) FROM sym_added_zero", "count_distinct\n0\n");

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

                final String[][] mixedCases = {
                        {"SELECT count_distinct(s_idx) FROM sym_mixed", "count_distinct\n8\n"},
                        {"SELECT count_distinct(s_plain) FROM sym_mixed", "count_distinct\n8\n"},
                        {"SELECT count_distinct(s_idx), count_distinct(s_rare) FROM sym_mixed", "count_distinct\tcount_distinct1\n8\t3\n"},
                        {"SELECT count_distinct(s_plain), count_distinct(s_rare) FROM sym_mixed", "count_distinct\tcount_distinct1\n8\t3\n"}
                };
                for (String[] entry : mixedCases) {
                    assertBatchReturns(compiler, context, entry[0], entry[1]);
                    assertBatchReturns(compiler, serialCtx, entry[0], entry[1]);
                }

                // > 262,144 distinct symbols exercising the reusable IntHashSet fallback path (4 workers & 1 worker)
                engine.execute("CREATE TABLE sym_huge (s SYMBOL CAPACITY 262144, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
                engine.execute("""
                        INSERT INTO sym_huge
                        SELECT concat('h', x)::SYMBOL, timestamp_sequence('2024-01-01T00:00:00.000000Z', 100L)
                        FROM long_sequence(265_000)
                        """, context);
                assertBatchReturns(compiler, context, "SELECT count_distinct(s) FROM sym_huge", "count_distinct\n265000\n");
                assertBatchReturns(compiler, serialCtx, "SELECT count_distinct(s) FROM sym_huge", "count_distinct\n265000\n");
                assertBatchReturns(compiler, context, "SELECT count_distinct(s) FROM sym_huge WHERE ts < '2024-01-01T00:00:15.000000Z'", "count_distinct\n150000\n");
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
                assertBatchReturns(compiler, sqlExecutionContext, "SELECT * FROM v_cd ORDER BY k", """
                        k\tcd
                        null\t1
                        0\t0
                        1\t2
                        """);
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

    private static String expectedBigVcGroupCount(long limit) {
        final HashSet<String> set = new HashSet<>();
        for (long x = 1; x <= limit; x++) {
            set.add(x % 89 == 0 ? null : "url_key_" + (x % 110_000));
        }
        return Integer.toString(set.size());
    }

    private static String[] expectedC1ExtraQueries(String[] binById) throws Exception {
        final String[] out = new String[4];
        final String[] firstVc = new String[4_000];
        final String[] lastVc = new String[4_000];
        final boolean[] hasVc = new boolean[4_000];
        final String[] minVc = new String[4_000];
        final String[] maxVc = new String[4_000];
        final Map<Integer, TreeMap<String, String>> byIdS = new TreeMap<>();

        for (int x = 1; x <= 20_000; x++) {
            final int id = x % 4_000;
            final String vc = switch (x % 11) {
                case 0 -> null;
                case 1 -> "";
                case 2 -> "short";
                case 3 -> "wide_vc_key_" + (x % 500) + "_payload_text_over_16b";
                default -> "vc_val_" + (x % 2_000) + "_long_payload_bytes";
            };
            if (!hasVc[id]) {
                firstVc[id] = vc;
                hasVc[id] = true;
            }
            lastVc[id] = vc;
            if (vc != null) {
                if (minVc[id] == null || vc.compareTo(minVc[id]) < 0) {
                    minVc[id] = vc;
                }
                if (maxVc[id] == null || vc.compareTo(maxVc[id]) > 0) {
                    maxVc[id] = vc;
                }
            }
            if (id < 200) {
                final String s = x % 7 == 0 ? null : "str_payload_" + (x % 2_000);
                final String arr = x % 5 == 0 ? "null" : "[" + (double) (x % 50) + "," + (double) ((x + 1) % 50) + "]";
                final String sKey = s == null ? "" : s;
                final String row = id + "\t" + sKey + "\t" + binById[id] + "\t" + sKey + "\t" + sKey + "\t" + arr + "\t" + arr + "\n";
                byIdS.computeIfAbsent(id, _ -> new TreeMap<>()).put(sKey, row);
            }
        }

        // 0: first/last/min/max of vc LIMIT 200
        final StringBuilder sb0 = new StringBuilder("id\tfvc\tlvc\tmivc\tmavc\n");
        for (int id = 0; id < 200; id++) {
            sb0.append(id).append('\t')
                    .append(firstVc[id] == null ? "" : firstVc[id]).append('\t')
                    .append(lastVc[id] == null ? "" : lastVc[id]).append('\t')
                    .append(minVc[id] == null ? "" : minVc[id]).append('\t')
                    .append(maxVc[id] == null ? "" : maxVc[id]).append('\n');
        }
        out[0] = sb0.toString();

        // 1: GROUP BY id, s, bin ORDER BY id, s LIMIT 200
        final StringBuilder sb1 = new StringBuilder("id\ts\tbin\tfs\tls\tfa\tla\n");
        int emitted = 0;
        for (TreeMap<String, String> inner : byIdS.values()) {
            for (String row : inner.values()) {
                if (emitted++ >= 200) {
                    break;
                }
                sb1.append(row);
            }
            if (emitted >= 200) {
                break;
            }
        }
        out[1] = sb1.toString();

        // 2 & 3: t_c1_huge (60 rows, unique ts per row)
        final long baseTs = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
        final StringSink sb2 = new StringSink();
        sb2.put("ts\tid\tfvc\tlvc\n");
        final String[] hugeMin = new String[20];
        final String[] hugeMax = new String[20];
        final String pad70k = "x".repeat(69_999) + "a";
        for (int x = 1; x <= 60; x++) {
            final int id = x % 20;
            final String vc = switch (x % 5) {
                case 0 -> null;
                case 1 -> "";
                case 2 -> "tiny";
                case 3 -> "out_of_line_payload_" + x + "_bytes_text";
                default -> "h" + x + "_" + pad70k;
            };
            MicrosTimestampDriver.INSTANCE.append(sb2, baseTs + (x - 1) * 600_000_000L);
            final String vcStr = vc == null ? "" : vc;
            sb2.put('\t').put(id).put('\t').put(vcStr).put('\t').put(vcStr).put('\n');
            if (vc != null) {
                if (hugeMin[id] == null || vc.compareTo(hugeMin[id]) < 0) {
                    hugeMin[id] = vc;
                }
                if (hugeMax[id] == null || vc.compareTo(hugeMax[id]) > 0) {
                    hugeMax[id] = vc;
                }
            }
        }
        out[2] = sb2.toString();

        final StringBuilder sb3 = new StringBuilder("id\tmivc\tmavc\n");
        for (int id = 0; id < 20; id++) {
            sb3.append(id).append('\t')
                    .append(hugeMin[id] == null ? "" : hugeMin[id]).append('\t')
                    .append(hugeMax[id] == null ? "" : hugeMax[id]).append('\n');
        }
        out[3] = sb3.toString();
        return out;
    }

    private static String[] expectedC1Queries() throws Exception {
        final long[] sumI = new long[30_000];
        for (int x = 1; x <= 100_000; x++) {
            sumI[x % 30_000] += x % 17;
        }
        final StringBuilder sb0 = new StringBuilder("vc\tid\tc\n");
        final StringBuilder sb1 = new StringBuilder("vc\tid\tmc\n");
        for (int id = 0; id < 30_000; id++) {
            final String vc = "wide_varchar_key_payload_" + id + "_suffix_text";
            sb0.append(vc).append('\t').append(id).append('\t').append(sumI[id]).append('\n');
            sb1.append(vc).append('\t').append(id).append('\t').append(sumI[id]).append('\n');
        }

        // 2: SAMPLE BY 1m, GROUP BY ts, vc ORDER BY ts, vc LIMIT 200
        final long baseTs = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
        final StringSink sb2 = new StringSink();
        sb2.put("ts\tvc\tcount\n");
        int emitted = 0;
        for (int minute = 0; emitted < 200; minute++) {
            final long bucketTs = baseTs + minute * 60_000_000L;
            final List<String> vcs = new ArrayList<>(60);
            for (int sec = 0; sec < 60; sec++) {
                final int x = minute * 60 + sec + 1;
                vcs.add("wide_varchar_key_payload_" + (x % 30_000) + "_suffix_text");
            }
            vcs.sort(Comparator.naturalOrder());
            for (String vc : vcs) {
                if (emitted++ >= 200) {
                    break;
                }
                MicrosTimestampDriver.INSTANCE.append(sb2, bucketTs);
                sb2.put('\t').put(vc).put("\t1\n");
            }
        }

        // 3: string_agg(vc, ',') ORDER BY id LIMIT 200
        final StringBuilder sb3 = new StringBuilder("id\tsa\n");
        for (int id = 0; id < 200; id++) {
            sb3.append(id).append("\twide_varchar_key_payload_").append(id).append("_suffix_text\n");
        }

        // 4: t_set_a EXCEPT t_set_b (both cover all 0..7999 -> empty!)
        final String sb4 = "vc\tid\n";

        // 5: t_set_a INTERSECT t_set_b (all 0..7999)
        final StringBuilder sb5 = new StringBuilder("vc\tid\n");
        for (int id = 0; id < 8_000; id++) {
            sb5.append("set_op_wide_varchar_value_").append(id).append("_payload\t").append(id).append('\n');
        }

        return new String[]{sb0.toString(), sb1.toString(), sb2.toString(), sb3.toString(), sb4, sb5.toString()};
    }

    private static String expectedC1TypesFirstLast50() {
        final String[] firstVc = new String[50];
        final String[] lastVc = new String[50];
        final boolean[] hasVc = new boolean[50];
        for (int x = 1; x <= 20_000; x++) {
            final int id = x % 4_000;
            if (id < 50) {
                final String vc = switch (x % 11) {
                    case 0 -> null;
                    case 1 -> "";
                    case 2 -> "short";
                    case 3 -> "wide_vc_key_" + (x % 500) + "_payload_text_over_16b";
                    default -> "vc_val_" + (x % 2_000) + "_long_payload_bytes";
                };
                if (!hasVc[id]) {
                    firstVc[id] = vc;
                    hasVc[id] = true;
                }
                lastVc[id] = vc;
            }
        }
        final StringBuilder sb = new StringBuilder("id\tfvc\tlvc\n");
        for (int id = 0; id < 50; id++) {
            sb.append(id).append('\t')
                    .append(firstVc[id] == null ? "" : firstVc[id]).append('\t')
                    .append(lastVc[id] == null ? "" : lastVc[id]).append('\n');
        }
        return sb.toString();
    }

    private static String expectedGBigBindThreshold(long threshold) {
        final Map<Integer, HashSet<Long>> byK = new TreeMap<>();
        for (int x = 1; x <= 40_000; x++) {
            final long v = x % 10;
            if (v <= threshold) {
                final int k = x % 200;
                final HashSet<Long> set = byK.computeIfAbsent(k, _ -> new HashSet<>());
                if (x % 200 != 0) {
                    set.add((long) (x % 5_000));
                }
            }
        }
        final StringBuilder sb = new StringBuilder("k\tcd\n");
        for (Map.Entry<Integer, HashSet<Long>> e : byK.entrySet()) {
            sb.append(e.getKey()).append('\t').append(e.getValue().size()).append('\n');
        }
        return sb.toString();
    }

    private static String[] expectedPart3A() {
        final Map<String, Long> vcSum = new HashMap<>();
        final Map<String, Long> vcSSum = new HashMap<>();
        final Map<String, Long> vcKSum = new HashMap<>();
        final long[] kSum = new long[500];
        final long[] kMaxV = new long[500];
        Arrays.fill(kMaxV, Long.MIN_VALUE);
        long totalV = 0;
        for (int x = 1; x <= 25_000; x++) {
            final int k = x % 500;
            final String vc = x % 17 == 0 ? null : "phrase_" + (x % 2_000) + "_padding_payload_text";
            final String s = x % 19 == 0 ? null : "str_" + (x % 1_500);
            final long v = x % 100;
            totalV += v;
            kSum[k] += v;
            if (v > kMaxV[k]) {
                kMaxV[k] = v;
            }
            vcSum.merge(vc, v, Long::sum);
            vcSSum.merge((vc == null ? "\0" : vc) + '\1' + (s == null ? "\0" : s), v, Long::sum);
            vcKSum.merge((vc == null ? "\0" : vc) + '\1' + k, v, Long::sum);
        }

        final String[] out = new String[12];
        // 0
        out[0] = "total\n" + totalV + '\n';
        // 1: top 15 sv DESC
        final List<Long> vcSums = new ArrayList<>(vcSum.values());
        vcSums.sort(Comparator.reverseOrder());
        final StringBuilder sb1 = new StringBuilder("sv\n");
        for (int i = 0; i < 15; i++) {
            sb1.append(vcSums.get(i)).append('\n');
        }
        out[1] = sb1.toString();
        // 2: distinct vc count (including null)
        out[2] = "c\n" + vcSum.size() + '\n';
        // 3: k=0..19 sum(v)
        final StringBuilder sb3 = new StringBuilder("k\ttotal\n");
        for (int k = 0; k < 20; k++) {
            sb3.append(k).append('\t').append(kSum[k]).append('\n');
        }
        out[3] = sb3.toString();
        // 4: d JOIN (vc, k) ORDER BY d.k, g.sv LIMIT 25
        final List<long[]> joined = new ArrayList<>();
        for (Map.Entry<String, Long> e : vcKSum.entrySet()) {
            final int sep = e.getKey().indexOf('\1');
            final int k = Integer.parseInt(e.getKey().substring(sep + 1));
            if (k >= 1 && k <= 500) {
                joined.add(new long[]{k, e.getValue()});
            }
        }
        joined.sort(Comparator.comparingLong((long[] a) -> a[0]).thenComparingLong(a -> a[1]));
        final StringBuilder sb4 = new StringBuilder("k\tsv\n");
        for (int i = 0; i < 25; i++) {
            sb4.append(joined.get(i)[0]).append('\t').append(joined.get(i)[1]).append('\n');
        }
        out[4] = sb4.toString();
        // 5: GROUPING SETS ((vc), (k), ())
        out[5] = "total\tgroups\n" + (3 * totalV) + '\t' + (vcSum.size() + 500 + 1) + '\n';
        // 6: shared CTE
        out[6] = "s1\ts2\n" + totalV + "\t25000\n";
        // 7: LATERAL max(v) for k=1..20
        final StringBuilder sb7 = new StringBuilder("k\tmx\n");
        for (int k = 1; k <= 20; k++) {
            sb7.append(k).append('\t').append(kMaxV[k]).append('\n');
        }
        out[7] = sb7.toString();
        // 8: min(sv), max(sv), count() over (vc, s)
        long minSv = Long.MAX_VALUE;
        long maxSv = Long.MIN_VALUE;
        for (long sv : vcSSum.values()) {
            if (sv < minSv) {
                minSv = sv;
            }
            if (sv > maxSv) {
                maxSv = sv;
            }
        }
        out[8] = "min\tmax\tcount\n" + minSv + '\t' + maxSv + '\t' + vcSSum.size() + '\n';
        // 9: SELECT 1 FROM (SELECT vc, k FROM t GROUP BY vc, k)
        out[9] = "1\n" + "1\n".repeat(vcKSum.size());
        // 10: ORDER BY ts LIMIT 20
        final StringBuilder sb10 = new StringBuilder("sv\n");
        for (int x = 1; x <= 20; x++) {
            sb10.append(x % 100).append('\n');
        }
        out[10] = sb10.toString();
        // 11: ORDER BY ts DESC LIMIT 20
        final StringBuilder sb11 = new StringBuilder("sv\n");
        for (int x = 25_000; x > 24_980; x--) {
            sb11.append(x % 100).append('\n');
        }
        out[11] = sb11.toString();
        return out;
    }

    private static String[][] expectedPart3BBig() {
        final HashSet<Long> uNonNull = new HashSet<>();
        final HashSet<String> vcNonNull = new HashSet<>();
        final HashSet<String> vcAll = new HashSet<>();
        final HashSet<String> uVcAll = new HashSet<>();
        final HashSet<String> vcGt1k = new HashSet<>();
        for (int x = 1; x <= 250_000; x++) {
            final Long u = x % 97 == 0 ? null : (long) (x % 120_000);
            final String vc = x % 89 == 0 ? null : "url_key_" + (x % 110_000);
            if (u != null) {
                uNonNull.add(u);
            }
            if (vc != null) {
                vcNonNull.add(vc);
                if (x > 1_000) {
                    vcGt1k.add(vc);
                }
            }
            vcAll.add(vc);
            uVcAll.add((u == null ? "N" : u) + "|" + (vc == null ? "N" : vc));
        }
        return new String[][]{
                {"SELECT count_distinct(u) FROM big", "count_distinct\n" + uNonNull.size() + '\n'},
                {"SELECT count_distinct(vc) FROM big", "count_distinct\n" + vcNonNull.size() + '\n'},
                {"SELECT count() FROM (SELECT vc FROM big GROUP BY vc)", "count\n" + vcAll.size() + '\n'},
                {"SELECT count() FROM (SELECT u, vc FROM big GROUP BY u, vc)", "count\n" + uVcAll.size() + '\n'},
                // concat(NULL, '_sfx') -> '_sfx' (non-null, distinct from 'url_key_*_sfx') so distinct count equals vcAll.size()
                {"SELECT count() FROM (SELECT concat(vc, '_sfx') c FROM big GROUP BY c)", "count\n" + vcAll.size() + '\n'},
                {"SELECT count_distinct(vc) FROM big WHERE x > 1_000", "count_distinct\n" + vcGt1k.size() + '\n'}
        };
    }

    private static String[][] expectedPart3CExtraQueries() {
        final HashSet<Long> set1 = new HashSet<>();
        final HashSet<Long> set2 = new HashSet<>();
        final List<Long> s1Sorted = new ArrayList<>(200);
        for (int x = 1; x <= 200; x++) {
            final Long v1 = x % 7 == 0 ? null : (long) (x % 30);
            final Long v2 = x % 9 == 0 ? null : (long) ((x + 15) % 30);
            if (v1 != null) {
                set1.add(v1);
            }
            if (v2 != null) {
                set2.add(v2);
            }
            s1Sorted.add(v1);
        }
        final HashSet<Long> except = new HashSet<>(set1);
        except.removeAll(set2);
        final HashSet<Long> intersect = new HashSet<>(set1);
        intersect.retainAll(set2);
        s1Sorted.sort(Comparator.nullsFirst(Comparator.naturalOrder()));
        final HashSet<Long> first50 = new HashSet<>();
        for (int i = 0; i < 50; i++) {
            if (s1Sorted.get(i) != null) {
                first50.add(s1Sorted.get(i));
            }
        }
        return new String[][]{
                {
                        "SELECT k, count_distinct(tns) FROM g_extra GROUP BY k ORDER BY k",
                        "k\tcount_distinct\n0\t0\n1\t2\n2\t2\n",
                        "exact"
                },
                {
                        "SELECT tns, count_distinct(k) FROM g_extra GROUP BY tns ORDER BY tns",
                        """
                        tns\tcount_distinct
                        \t2
                        1965-01-01T00:00:00.123456789Z\t1
                        2024-06-15T12:00:00.000000001Z\t1
                        2024-06-15T12:00:00.000000002Z\t1
                        2099-12-31T23:59:59.999999999Z\t1
                        """,
                        "exact"
                },
                {
                        "SELECT d, count_distinct(k) FROM g_extra GROUP BY d ORDER BY d",
                        "d\tcount_distinct\nnull\t2\n-0.0\t1\n0.0\t1\n5.0E-324\t1\n1.0\t1\n",
                        "unordered_ties"
                },
                {
                        "SELECT f, count_distinct(k) FROM g_extra GROUP BY f ORDER BY f",
                        "f\tcount_distinct\nnull\t2\n-0.0\t1\n0.0\t1\n1.4E-45\t1\n1.0\t1\n",
                        "unordered_ties"
                },
                {
                        "SELECT dec, count_distinct(k) FROM g_extra GROUP BY dec ORDER BY dec",
                        """
                        dec\tcount_distinct
                        \t2
                        -12345.6789\t1
                        0.0000\t1
                        0.0001\t1
                        12345.6789\t1
                        """,
                        "exact"
                },
                {
                        "SELECT ch, count_distinct(k) FROM g_extra GROUP BY ch ORDER BY ch",
                        "ch\tcount_distinct\na\t2\nb\t1\nc\t1\nz\t1\n",
                        "exact"
                },
                {
                        "SELECT count_distinct(tns) FROM g_extra",
                        "count_distinct\n4\n",
                        "exact"
                },
                {
                        "SELECT k, count_distinct(10 / v) FROM g_extra WHERE v != 0 GROUP BY k ORDER BY k",
                        "k\tcount_distinct\n1\t2\n2\t1\n",
                        "exact"
                },
                {
                        "SELECT count_distinct(x) FROM (SELECT x FROM g_set1 EXCEPT SELECT x FROM g_set2)",
                        "count_distinct\n" + except.size() + '\n',
                        "exact"
                },
                {
                        "SELECT count_distinct(x) FROM (SELECT x FROM g_set1 INTERSECT SELECT x FROM g_set2)",
                        "count_distinct\n" + intersect.size() + '\n',
                        "exact"
                },
                {
                        "SELECT count_distinct(x) FROM (SELECT x FROM g_set1 ORDER BY x LIMIT 50)",
                        "count_distinct\n" + first50.size() + '\n',
                        "exact"
                },
                {
                        "SELECT count_distinct(x) FROM g_set1 LIMIT 0",
                        "count_distinct\n",
                        "exact"
                }
        };
    }

    private static String[][] expectedPart3CQueries() {
        // Compute g_big expectations directly from x = 1..40_000
        final Map<Integer, HashSet<Long>> bigUByK = new HashMap<>();
        final Map<Integer, HashSet<String>> bigSpByK = new HashMap<>();
        final Map<String, HashSet<Long>> bigUBySp = new HashMap<>();
        for (int x = 1; x <= 40_000; x++) {
            final int k = x % 200;
            final Long u = x % 200 == 0 ? null : (long) (x % 5_000);
            final String sp = x % 200 == 1 ? null : "sp_" + (x % 3_000);
            final HashSet<Long> uSet = bigUByK.computeIfAbsent(k, _ -> new HashSet<>());
            if (u != null) {
                uSet.add(u);
            }
            final HashSet<String> spSet = bigSpByK.computeIfAbsent(k, _ -> new HashSet<>());
            if (sp != null) {
                spSet.add(sp);
            }
            final HashSet<Long> uBySpSet = bigUBySp.computeIfAbsent(sp, _ -> new HashSet<>());
            if (u != null) {
                uBySpSet.add(u);
            }
        }
        final List<int[]> bigUList = new ArrayList<>(200);
        final List<int[]> bigSpList = new ArrayList<>(200);
        for (int k = 0; k < 200; k++) {
            bigUList.add(new int[]{k, bigUByK.get(k).size()});
            bigSpList.add(new int[]{k, bigSpByK.get(k).size()});
        }
        final Comparator<int[]> byCdDescKAsc = Comparator.comparingInt((int[] a) -> a[1]).reversed().thenComparingInt(a -> a[0]);
        bigUList.sort(byCdDescKAsc);
        bigSpList.sort(byCdDescKAsc);
        final StringBuilder bigUTop15 = new StringBuilder("k\tcd\n");
        final StringBuilder bigSpTop15 = new StringBuilder("k\tcd\n");
        for (int i = 0; i < 15; i++) {
            bigUTop15.append(bigUList.get(i)[0]).append('\t').append(bigUList.get(i)[1]).append('\n');
            bigSpTop15.append(bigSpList.get(i)[0]).append('\t').append(bigSpList.get(i)[1]).append('\n');
        }
        long sumCdBySp = 0;
        for (HashSet<Long> s : bigUBySp.values()) {
            sumCdBySp += s.size();
        }

        final String gStandard = "k\tcount_distinct\nnull\t1\n0\t0\n1\t2\n2\t1\n";
        return new String[][]{
                {"SELECT k, count_distinct(a) FROM empty_g GROUP BY k", "k\tcount_distinct\n", "exact"},
                {"SELECT k, count_distinct(vc) FROM empty_g GROUP BY k", "k\tcount_distinct\n", "exact"},
                {"SELECT k, count_distinct(a) FROM null_key_all_null GROUP BY k ORDER BY k", "k\tcount_distinct\nnull\t0\n1\t0\n2\t1\n", "exact"},
                {"SELECT k, count_distinct(sh) FROM g GROUP BY k ORDER BY k", "k\tcount_distinct\nnull\t1\n0\t1\n1\t3\n2\t1\n", "exact"},
                {"SELECT k, count_distinct(i) FROM g GROUP BY k ORDER BY k", gStandard, "exact"},
                {"SELECT k, count_distinct(l) FROM g GROUP BY k ORDER BY k", gStandard, "exact"},
                {"SELECT k, count_distinct(ip) FROM g GROUP BY k ORDER BY k", gStandard, "exact"},
                {"SELECT k, count_distinct(dt) FROM g GROUP BY k ORDER BY k", gStandard, "exact"},
                {"SELECT k, count_distinct(ts_col) FROM g GROUP BY k ORDER BY k", gStandard, "exact"},
                {"SELECT k, count_distinct(u) FROM g GROUP BY k ORDER BY k", gStandard, "exact"},
                {"SELECT k, count_distinct(l256) FROM g GROUP BY k ORDER BY k", gStandard, "exact"},
                {"SELECT k, count_distinct(st) FROM g GROUP BY k ORDER BY k", gStandard, "exact"},
                {"SELECT k, count_distinct(vc) FROM g GROUP BY k ORDER BY k", gStandard, "exact"},
                {"SELECT k, count_distinct(sym) FROM g GROUP BY k ORDER BY k", gStandard, "exact"},
                {"SELECT k, count_distinct(b) FROM g GROUP BY k ORDER BY k", "k\tcount_distinct\nnull\t2\n0\t1\n1\t2\n2\t1\n", "exact"},
                {"SELECT k, count_distinct(by) FROM g GROUP BY k ORDER BY k", "k\tcount_distinct\nnull\t1\n0\t1\n1\t3\n2\t1\n", "exact"},
                {"SELECT k, count_distinct(vc::SYMBOL) FROM g GROUP BY k ORDER BY k", gStandard, "exact"},
                {"SELECT k, k2, count_distinct(vc) FROM g GROUP BY k, k2 ORDER BY k, k2", "k\tk2\tcount_distinct\nnull\t\t1\n0\tall_null\t0\n1\tg1\t2\n2\tg2\t1\n", "exact"},
                {"SELECT k, count_distinct(l) c1, count_distinct(l) c2 FROM g GROUP BY k ORDER BY k", "k\tc1\tc2\nnull\t1\t1\n0\t0\t0\n1\t2\t2\n2\t1\t1\n", "exact"},
                {"SELECT k, count_distinct(k) FROM g GROUP BY k ORDER BY k", "k\tcount_distinct\nnull\t0\n0\t1\n1\t1\n2\t1\n", "exact"},
                // For k = 1, Long.MAX_VALUE + 1L wraps to Long.MIN_VALUE (Numbers.LONG_NULL), leaving only -9223372036854775806L.
                {"SELECT k, count_distinct(l + 1) FROM g GROUP BY k ORDER BY k", "k\tcount_distinct\nnull\t1\n0\t0\n1\t1\n2\t1\n", "exact"},
                {"SELECT k, count_distinct(i) ci, count_distinct(l) cl FROM g GROUP BY k ORDER BY k", "k\tci\tcl\nnull\t1\t1\n0\t0\t0\n1\t2\t2\n2\t1\t1\n", "exact"},
                {
                        "SELECT k, count_distinct(l) cd, sum(v) sv, count() cnt, min(i) mi, max(i) ma FROM g GROUP BY k ORDER BY k",
                        """
                        k\tcd\tsv\tcnt\tmi\tma
                        null\t1\t12\t2\t10\t10
                        0\t0\t30\t2\tnull\tnull
                        1\t2\t10\t4\t-2147483647\t2147483647
                        2\t1\t300\t2\t5\t5
                        """,
                        "exact"
                },
                {"SELECT k, count_distinct(l) FILTER (WHERE v > 5) FROM g GROUP BY k ORDER BY k", "k\tcount_distinct\nnull\t0\n0\t0\n1\t0\n2\t1\n", "exact"},
                {
                        "SELECT k, k2, count_distinct(l) FROM g GROUP BY GROUPING SETS ((k), (k2), ()) ORDER BY k, k2",
                        """
                        k\tk2\tcount_distinct
                        null\t\t1
                        null\t\t1
                        null\t\t4
                        null\tall_null\t0
                        null\tg1\t2
                        null\tg2\t1
                        0\t\t0
                        1\t\t2
                        2\t\t1
                        """,
                        "unordered_ties"
                },
                {"SELECT k, count_distinct(l) cd FROM g GROUP BY k HAVING count_distinct(l) = 0 ORDER BY k", "k\tcd\n0\t0\n", "exact"},
                {"SELECT k, count_distinct(l) cd FROM g GROUP BY k HAVING count_distinct(l) >= 1 ORDER BY cd DESC, k ASC LIMIT 2", "k\tcd\n1\t2\nnull\t1\n", "exact"},
                {"SELECT k, count_distinct(l) cd FROM g GROUP BY k ORDER BY k LIMIT -2", "k\tcd\n1\t2\n2\t1\n", "exact"},
                {"SELECT * FROM (SELECT k, count_distinct(vc) cd FROM g GROUP BY k) ORDER BY k", "k\tcd\nnull\t1\n0\t0\n1\t2\n2\t1\n", "exact"},
                {"WITH cte AS (SELECT k, count_distinct(l) cd FROM g GROUP BY k) SELECT a.k, a.cd, b.cd FROM cte a JOIN cte b ON a.k = b.k ORDER BY a.k", "k\tcd\tcd1\nnull\t1\t1\n0\t0\t0\n1\t2\t2\n2\t1\t1\n", "exact"},
                {
                        "SELECT k, count_distinct(l) cd FROM g GROUP BY k UNION ALL SELECT k, count_distinct(i) cd FROM g GROUP BY k ORDER BY k, cd",
                        "k\tcd\nnull\t1\nnull\t1\n0\t0\n0\t0\n1\t2\n1\t2\n2\t1\n2\t1\n",
                        "exact"
                },
                {
                        "SELECT k, cd, sum(cd) OVER (ORDER BY k) running FROM (SELECT k, count_distinct(l) cd FROM g GROUP BY k) ORDER BY k",
                        "k\tcd\trunning\nnull\t1\t1.0\n0\t0\t1.0\n1\t2\t3.0\n2\t1\t4.0\n",
                        "exact"
                },
                {
                        "SELECT ts, count_distinct(l) FROM g GROUP BY ts ORDER BY ts",
                        """
                        ts\tcount_distinct
                        2024-01-01T00:00:00.000000Z\t0
                        2024-01-01T00:00:01.000000Z\t0
                        2024-01-01T00:00:02.000000Z\t1
                        2024-01-01T00:00:03.000000Z\t0
                        2024-01-01T00:00:04.000000Z\t1
                        2024-01-01T00:00:05.000000Z\t1
                        2024-01-01T00:00:06.000000Z\t1
                        2024-01-01T00:00:07.000000Z\t0
                        2024-01-02T00:00:00.000000Z\t1
                        2024-01-02T00:00:01.000000Z\t1
                        """,
                        "exact"
                },
                {
                        "SELECT ts, count_distinct(l) FROM g SAMPLE BY 1d ORDER BY ts",
                        "ts\tcount_distinct\n2024-01-01T00:00:00.000000Z\t3\n2024-01-02T00:00:00.000000Z\t1\n",
                        "exact"
                },
                {
                        "SELECT ts, count_distinct(sym) FROM g SAMPLE BY 1d ORDER BY ts",
                        "ts\tcount_distinct\n2024-01-01T00:00:00.000000Z\t2\n2024-01-02T00:00:00.000000Z\t1\n",
                        "exact"
                },
                {"SELECT k, count_distinct(u) cd FROM g_big GROUP BY k ORDER BY cd DESC, k ASC LIMIT 15", bigUTop15.toString(), "exact"},
                {"SELECT k, count_distinct(sp) cd FROM g_big GROUP BY k ORDER BY cd DESC, k ASC LIMIT 15", bigSpTop15.toString(), "exact"},
                {"SELECT k, count_distinct(u) cd FROM g_big GROUP BY k HAVING count_distinct(u) = 0 ORDER BY k", "k\tcd\n0\t0\n", "exact"},
                {"SELECT k, count_distinct(sp) cd FROM g_big GROUP BY k HAVING count_distinct(sp) = 0 ORDER BY k", "k\tcd\n1\t0\n", "exact"},
                {"SELECT sum(cd) FROM (SELECT sp, count_distinct(u) cd FROM g_big GROUP BY sp)", "sum\n" + sumCdBySp + '\n', "exact"}
        };
    }

    private static String firstNLines(String full, int dataLines) {
        final String[] lines = full.split("\n", -1);
        final StringBuilder sb = new StringBuilder();
        for (int i = 0; i <= dataLines && i < lines.length; i++) {
            sb.append(lines[i]).append('\n');
        }
        return sb.toString();
    }

    private static String[] readBinDim(SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        final String[] bins = new String[4_000];
        final StringSink colSink = new StringSink();
        context.setQueryEngine(QueryEngine.BATCH);
        try (
                RecordCursorFactory factory = compiler.compile("SELECT id, bin FROM t_bin_dim", context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            final RecordMetadata meta = factory.getMetadata();
            final Record rec = cursor.getRecord();
            while (cursor.hasNext()) {
                final int id = rec.getInt(0);
                colSink.clear();
                CursorPrinter.printColumn(rec, meta, 1, colSink);
                bins[id] = colSink.toString();
            }
        }
        return bins;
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

    private static String sortBodyLines(String tableText) {
        final int nl = tableText.indexOf('\n');
        if (nl < 0) {
            return tableText;
        }
        final String header = tableText.substring(0, nl + 1);
        final String body = tableText.substring(nl + 1);
        if (body.isEmpty()) {
            return header;
        }
        final String[] rows = body.split("\n");
        Arrays.sort(rows);
        return header + String.join("\n", rows) + '\n';
    }

    private void assertBatchMatchesMultiset(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected
    ) throws SqlException {
        final String expectedSorted = sortBodyLines(expected);
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            for (int run = 0; run < 2; run++) {
                final String actual = printFactory(factory, context);
                Assert.assertEquals(sql + " (run " + run + ")", expectedSorted, sortBodyLines(actual));
                assertZeroTrackedMemory(context);
            }
        }
    }

    private void assertBatchReturns(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected
    ) throws SqlException {
        assertBatchReturnsRuns(compiler, context, sql, expected, 2);
    }

    private void assertBatchReturnsRuns(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected,
            int runs
    ) throws SqlException {
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            for (int run = 0; run < runs; run++) {
                final String actual = printFactory(factory, context);
                Assert.assertEquals(sql + " (run " + run + ")", expected, actual);
                assertZeroTrackedMemory(context);
            }
        }
    }

    private void assertBatchToTopReturns(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected
    ) throws SqlException {
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            try (RecordCursor cursor = factory.getCursor(context)) {
                final RecordMetadata metadata = factory.getMetadata();
                Assert.assertEquals(sql + " (pass 1)", expected, printCursor(cursor, metadata));
                cursor.toTop();
                Assert.assertEquals(sql + " (after toTop)", expected, printCursor(cursor, metadata));
            }
            assertZeroTrackedMemory(context);
        }
    }
}
