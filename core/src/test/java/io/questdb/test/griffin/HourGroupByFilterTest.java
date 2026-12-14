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

import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.QueryModel;
import io.questdb.mp.WorkerPool;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.BindVarTuple;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * Tests GROUP BY hour(ts) with filtered table scans, sub-queries, and deep nested
 * backup/restore of sub-query WHERE clauses across single- and multi-worker execution.
 */
public class HourGroupByFilterTest extends AbstractCairoTest {

    @Test
    public void testDeclinedDirectTimestampBoundPreservesSubQueryWhere() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:00:00.000000Z', 1),
                    ('2024-01-02T00:00:00.000000Z', 2),
                    ('2024-01-03T00:00:00.000000Z', 3)
                    """);
            execute("CREATE TABLE filt (s STRING, keep BOOLEAN)");
            execute("""
                    INSERT INTO filt VALUES
                    ('2024-01-01T00:00:00.000000Z', false),
                    ('2024-01-02T00:00:00.000000Z', true)
                    """);

            // Scalar sub-query returns STRING (not TIMESTAMP), so analyzeEquals /
            // analyzeTimestampGreater / analyzeTimestampLess compile the sub-query and decline
            // timestamp pruning. The residual filter must still keep WHERE keep.
            assertQuery("SELECT k FROM t WHERE ts = (SELECT s FROM filt WHERE keep LIMIT 1)")
                    .noLeakCheck()
                    .returns("k\n2\n");
            assertQuery("SELECT k FROM t WHERE ts >= (SELECT s FROM filt WHERE keep LIMIT 1)")
                    .noLeakCheck()
                    .returns("k\n2\n3\n");
            assertQuery("SELECT k FROM t WHERE ts <= (SELECT s FROM filt WHERE keep LIMIT 1)")
                    .noLeakCheck()
                    .returns("k\n1\n2\n");
        });
    }

    @Test
    public void testHourGroupByBindVariablesAndContexts() throws Exception {
        assertMemoryLeak(() -> {
            createTables();

            // Bind variable inside IN sub-query WHERE and outer residual filter
            bindVariableService.clear();
            bindVariableService.setBoolean(0, true);
            ObjList<BindVarTuple> cases = new ObjList<>();
            cases.add(BindVarTuple.ok("keep=true", "hour\tsum\n1\t10.0\n2\t30.0\n", s -> s.setBoolean(0, true)));
            cases.add(BindVarTuple.ok("keep=false", "hour\tsum\n1\t20.0\n2\t40.0\n", s -> s.setBoolean(0, false)));
            assertQuery("SELECT hour(ts), sum(v) FROM t WHERE s IN (SELECT s FROM filt WHERE keep = $1) ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .assertBinds(cases);

            // CTE and view contexts
            assertQuery("""
                    WITH filtered AS (
                        SELECT hour(ts) h, sum(v) total
                        FROM t
                        WHERE ts >= '2024-01-01T02:00:00Z' AND k = 1
                        GROUP BY hour(ts)
                    )
                    SELECT h, total FROM filtered ORDER BY h
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("h\ttotal\n2\t30.0\n");

            execute("""
                    CREATE VIEW v_hour AS (
                        SELECT hour(ts) h, count() c
                        FROM t
                        WHERE s IN (SELECT s FROM filt WHERE keep)
                    )
                    """);
            assertQuery("SELECT h, c FROM v_hour ORDER BY h")
                    .noLeakCheck()
                    .expectSize()
                    .returns("h\tc\n1\t1\n2\t1\n");

            // Empty table and single-row table
            execute("CREATE TABLE t_empty (ts TIMESTAMP, k INT, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            assertQuery("SELECT hour(ts), count() FROM t_empty WHERE s IN (SELECT s FROM filt WHERE keep) ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("hour\tcount\n");

            execute("CREATE TABLE t_one (ts TIMESTAMP, k INT, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t_one VALUES ('2024-01-01T05:00:00.000000Z', 1, 'a')");
            assertQuery("SELECT hour(ts), count() FROM t_one WHERE ts >= '2024-01-01T04:00:00Z' AND k = 1 ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("hour\tcount\n5\t1\n");
            assertQuery("SELECT hour(ts), count() FROM t_one WHERE ts >= '2024-01-01T06:00:00Z' AND k = 1 ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("hour\tcount\n");

            // Nanosecond timestamp column
            execute("CREATE TABLE t_ns (ts TIMESTAMP_NS, k INT, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_ns VALUES
                    ('2024-01-01T01:00:00.000000000Z', 1, 'a'),
                    ('2024-01-01T02:00:00.000000000Z', 1, 'a'),
                    ('2024-01-01T02:30:00.000000000Z', 2, 'b')
                    """);
            assertQuery("SELECT hour(ts), count() FROM t_ns WHERE ts >= '2024-01-01T02:00:00Z' AND k = 1 ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("hour\tcount\n2\t1\n");
            assertQuery("SELECT hour(ts), count() FROM t_ns WHERE s IN (SELECT s FROM filt WHERE keep) ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("hour\tcount\n1\t1\n2\t1\n");
        });
    }

    @Test
    public void testHourGroupByExecutionModes() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final int savedJit = sqlExecutionContext.getJitMode();
            try {
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    for (boolean parallel : new boolean[]{false, true}) {
                        sqlExecutionContext.setJitMode(jitMode);
                        sqlExecutionContext.setParallelFilterEnabled(parallel);
                        sqlExecutionContext.setParallelGroupByEnabled(parallel);

                        assertQuery("SELECT hour(ts), count() FROM t WHERE s IN (SELECT s FROM filt WHERE keep) ORDER BY 1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("hour\tcount\n1\t1\n2\t1\n");
                        assertQuery("SELECT hour(ts), sum(v) FROM t WHERE k = (SELECT k FROM filt WHERE NOT keep LIMIT 1) ORDER BY 1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("hour\tsum\n1\t20.0\n2\t40.0\n");
                        assertQuery("SELECT hour(ts), count() FROM t WHERE ts >= '2024-01-01T02:00:00Z' AND k = 1 ORDER BY 1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("hour\tcount\n2\t1\n");
                        assertQuery("SELECT hour(ts), count_distinct(s) FROM t WHERE ts >= (SELECT ts FROM filt WHERE NOT keep LIMIT 1) ORDER BY 1")
                                .noLeakCheck()
                                .expectSize()
                                .returns("hour\tcount_distinct\n2\t2\n");
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(savedJit);
                sqlExecutionContext.setParallelFilterEnabled(configuration.isSqlParallelFilterEnabled());
                sqlExecutionContext.setParallelGroupByEnabled(configuration.isSqlParallelGroupByEnabled());
            }

            // Parquet partitions (non-WAL and WAL with a type-converted column, where Rosti backs off)
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            assertQuery("SELECT hour(ts), count() FROM t WHERE ts >= '2024-01-01T02:00:00Z' AND k = 1 ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("hour\tcount\n2\t1\n");
            assertQuery("SELECT hour(ts), count() FROM t WHERE s IN (SELECT s FROM filt WHERE keep) ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("hour\tcount\n1\t1\n2\t1\n");

            execute("CREATE TABLE t_wal (ts TIMESTAMP, k INT, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO t_wal VALUES
                    ('2024-01-01T01:00:00.000000Z', 1, 'a'),
                    ('2024-01-01T02:00:00.000000Z', 2, 'b'),
                    ('2024-01-02T01:00:00.000000Z', 3, 'a')
                    """);
            drainWalQueue();
            execute("ALTER TABLE t_wal CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();
            execute("ALTER TABLE t_wal ALTER COLUMN k TYPE LONG");
            drainWalQueue();
            assertQuery("SELECT hour(ts), sum(k) FROM t_wal ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("hour\tsum\n1\t4\n2\t2\n");
            assertQuery("SELECT hour(ts), sum(k) FROM t_wal WHERE s IN (SELECT s FROM filt WHERE keep) ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("hour\tsum\n1\t4\n");
        });
    }

    @Test
    public void testHourGroupByPreservesTimestampIndexAndSubQueryFilters() throws Exception {
        assertMemoryLeak(() -> {
            createTables();

            // 1. IN sub-query WHERE (implicit and explicit GROUP BY, SYMBOL / STRING / VARCHAR)
            assertQuery("SELECT hour(ts), count() FROM t WHERE s IN (SELECT s FROM filt WHERE keep) ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("hour\tcount\n1\t1\n2\t1\n");
            assertQuery("SELECT hour(ts), count() FROM t WHERE s IN (SELECT s FROM filt WHERE keep) GROUP BY hour(ts) ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("hour\tcount\n1\t1\n2\t1\n");
            assertQuery("SELECT hour(ts), sum(v) FROM t WHERE s IN (SELECT s FROM filt WHERE keep) ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("hour\tsum\n1\t10.0\n2\t30.0\n");
            assertQuery("SELECT hour(ts), count_distinct(s) FROM t WHERE s IN (SELECT s FROM filt WHERE keep) ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("hour\tcount_distinct\n1\t1\n2\t1\n");
            assertQuery("SELECT hour(ts), count() FROM t WHERE s_plain IN (SELECT s FROM filt WHERE keep) ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("hour\tcount\n1\t1\n2\t1\n");
            assertQuery("SELECT hour(ts), count() FROM t WHERE str = 'a' AND s_plain IN (SELECT s FROM filt WHERE keep) ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("hour\tcount\n1\t1\n2\t1\n");
            assertQuery("SELECT hour(ts), count() FROM t WHERE vc = 'a' AND s IN (SELECT s FROM filt WHERE keep) ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("hour\tcount\n1\t1\n2\t1\n");

            // 2. IN sub-query over designated-timestamp table with interval filter
            execute("CREATE TABLE tfilt (ts TIMESTAMP, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO tfilt VALUES ('2024-01-01T01:00:00Z', 'a'), ('2024-01-02T01:00:00Z', 'b')");
            assertQuery("SELECT hour(ts), sum(v) FROM t WHERE s IN (SELECT s FROM tfilt WHERE ts >= '2024-01-02') ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("hour\tsum\n1\t20.0\n2\t40.0\n");

            // 3. Scalar sub-query in WHERE (selects k=2 when WHERE NOT keep, k=1 if WHERE is dropped)
            assertQuery("SELECT hour(ts), sum(v) FROM t WHERE k = (SELECT k FROM filt WHERE NOT keep LIMIT 1) ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("hour\tsum\n1\t20.0\n2\t40.0\n");

            // 4. Scalar timestamp bound with non-vectorized aggregate (previously hit second fallback at line 14691)
            assertQuery("SELECT hour(ts), count_distinct(s) FROM t WHERE ts >= (SELECT ts FROM filt WHERE NOT keep LIMIT 1) ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Interval forward scan on: t")
                    .returns("hour\tcount_distinct\n2\t2\n");

            // 5. Designated timestamp interval + residual filter (previously dropped interval scan!)
            assertQuery("SELECT hour(ts), count() FROM t WHERE ts >= '2024-01-01T02:00:00Z' AND k = 1 ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Interval forward scan on: t")
                    .returns("hour\tcount\n2\t1\n");

            // 6. Indexed symbol predicate + residual filter (previously dropped index scan!)
            assertQuery("SELECT hour(ts), sum(v) FROM t WHERE s = 'a' AND k > 0 ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Index forward scan on: s")
                    .returns("hour\tsum\n1\t10.0\n2\t30.0\n");

            // 7. Vectorized Rosti happy path must remain vectorized (no regression)
            assertQuery("SELECT hour(ts), count() FROM t ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("GroupBy vectorized: true")
                    .returns("hour\tcount\n1\t2\n2\t2\n");
            assertQuery("SELECT hour(ts), sum(v) FROM t WHERE ts >= '2024-01-01T02:00:00Z' ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("GroupBy vectorized: true", "Interval forward scan on: t")
                    .returns("hour\tsum\n2\t70.0\n");

            // 8. GROUPING SETS with filtered sub-query (direct and over hour(ts) subquery)
            assertQuery("SELECT k, count() FROM t WHERE s IN (SELECT s FROM filt WHERE keep) GROUP BY GROUPING SETS ((k), ()) ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("k\tcount\nnull\t2\n1\t2\n");
            assertQuery("SELECT h, count() FROM (SELECT hour(ts) h FROM t WHERE s IN (SELECT s FROM filt WHERE keep)) GROUP BY GROUPING SETS ((h), ()) ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("h\tcount\nnull\t2\n1\t1\n2\t1\n");

            // 9. Second non-timestamp hour() argument must not clobber timestampType or crash
            assertQuery("SELECT hour(ts), hour(k), count() FROM t ORDER BY 1, 2")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            hour\thour1\tcount
                            1\t0\t2
                            2\t0\t2
                            """);

            // 10. Qualified hour(t.ts) and non-function column break paths in hour() scan
            assertQuery("SELECT hour(t.ts), count() FROM t ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("GroupBy vectorized: true")
                    .returns("hour\tcount\n1\t2\n2\t2\n");
            assertQuery("SELECT k, hour(ts), count() FROM t ORDER BY 1, 2")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\thour\tcount
                            1\t1\t1
                            1\t2\t1
                            2\t1\t1
                            2\t2\t1
                            """);
            assertQuery("SELECT hour(dateadd('h', 1, ts)), count() FROM t ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("hour\tcount\n2\t2\n3\t2\n");
            assertExceptionNoLeakCheck(
                    "SELECT hour(ts, 1), count() FROM t",
                    7,
                    "wrong number of arguments for function `hour`; expected: 1, provided: 2"
            );

            // 11. PreparedSymbolPatternFilter worker-clone path (covering POSTING index + non-thread-safe residual)
            //     and unfiltered non-vectorized parallel GROUP BY (filter == null in compileWorkerFiltersConditionally).
            execute("CREATE TABLE t_cov (sym SYMBOL INDEX TYPE POSTING INCLUDE (txt), txt STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_cov VALUES
                    ('aa', 'ok1', '2024-01-01T00:00:00.000000Z'),
                    ('ab', 'no1', '2024-01-01T00:01:00.000000Z'),
                    ('ba', 'ok2', '2024-01-01T00:02:00.000000Z')
                    """);
            assertQuery("SELECT count() FROM t_cov WHERE sym LIKE 'a%' AND txt ~ 'ok'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n1\n");
            assertQuery("SELECT hour(ts), count_distinct(s) FROM t ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("hour\tcount_distinct\n1\t2\n2\t2\n");
        });
    }

    @Test
    public void testNestedSubQueryInParallelFilterWorkers() throws Exception {
        WorkerPool pool = new TestWorkerPool(4);
        TestUtils.execute(
                pool,
                (engine, compiler, ctx) -> {
                    engine.execute("CREATE TABLE filt2 (ts TIMESTAMP, k INT, s SYMBOL, keep BOOLEAN) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                    engine.execute("""
                            INSERT INTO filt2 VALUES
                            ('2024-01-01T00:00:00.000000Z', 1, 'b', false),
                            ('2024-01-02T00:00:00.000000Z', 2, 'a', true),
                            ('2024-01-03T00:00:00.000000Z', 3, 'c', true)
                            """, ctx);
                    engine.execute("CREATE TABLE filt (k INT, s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                    engine.execute("""
                            INSERT INTO filt VALUES
                            (1, 'b', '2024-01-01T00:00:00.000000Z'),
                            (2, 'a', '2024-01-02T00:00:00.000000Z'),
                            (3, 'c', '2024-01-03T00:00:00.000000Z')
                            """, ctx);
                    engine.execute("CREATE TABLE big (ts TIMESTAMP, s SYMBOL, k INT) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                    engine.execute("""
                            INSERT INTO big
                            SELECT timestamp_sequence('2024-01-01', 86_400_000_000L / 200),
                                   CASE WHEN x % 2 = 0 THEN 'a' ELSE 'b' END::symbol,
                                   x::int
                            FROM long_sequence(10_000)
                            """, ctx);

                    // 1. 2-level nested sub-query inside non-thread-safe parallel filters:
                    //    s ~ '...' is not thread-safe, so compileWorkerFiltersConditionally
                    //    re-compiles the filter once per worker via restoreWhereClause.
                    //    filt2 WHERE keep returns '2024-01-02'; filt WHERE ts >= '2024-01-02' returns {'a', 'c'}.
                    assertQuery("SELECT count() FROM big WHERE s ~ 'b' AND s IN (SELECT s FROM filt WHERE ts >= (SELECT ts FROM filt2 WHERE keep LIMIT 1))")
                            .withEngine(engine)
                            .withContext(ctx)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n0\n");

                    assertQuery("SELECT count() FROM big WHERE s ~ '.*' AND s IN (SELECT s FROM filt WHERE ts >= (SELECT ts FROM filt2 WHERE keep LIMIT 1))")
                            .withEngine(engine)
                            .withContext(ctx)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n5000\n");

                    // 2. Inner sub-query has BOTH a designated-timestamp interval AND a residual
                    //    filter (tests generateFilter0 backupWhereClause non-clobber guard).
                    //    filt2 WHERE ts >= '2024-01-03' AND keep returns '2024-01-03'; filt returns {'c'}.
                    assertQuery("SELECT count() FROM big WHERE s ~ '.*' AND s IN (SELECT s FROM filt WHERE ts >= (SELECT ts FROM filt2 WHERE ts >= '2024-01-03' AND keep LIMIT 1))")
                            .withEngine(engine)
                            .withContext(ctx)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n0\n");

                    // 3. Same with ts = (SELECT ...) and ts < (SELECT ...)
                    assertQuery("SELECT count() FROM big WHERE s ~ '.*' AND s IN (SELECT s FROM filt WHERE ts = (SELECT ts FROM filt2 WHERE keep LIMIT 1))")
                            .withEngine(engine)
                            .withContext(ctx)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n5000\n");

                    assertQuery("SELECT count() FROM big WHERE s ~ '.*' AND s IN (SELECT s FROM filt WHERE ts < (SELECT ts FROM filt2 WHERE keep LIMIT 1))")
                            .withEngine(engine)
                            .withContext(ctx)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n5000\n");

                    // 4. Nested IN-in-IN and scalar-k-in-IN (not handled by parseScalarSubQueryBound,
                    //    so workers rely solely on IQueryModel.backupWhereClause / restoreWhereClause).
                    assertQuery("SELECT count() FROM big WHERE s ~ 'b' AND s IN (SELECT s FROM filt WHERE s IN (SELECT s FROM filt2 WHERE keep))")
                            .withEngine(engine)
                            .withContext(ctx)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n0\n");

                    assertQuery("SELECT count() FROM big WHERE s ~ '.*' AND s IN (SELECT s FROM filt WHERE s IN (SELECT s FROM filt2 WHERE keep))")
                            .withEngine(engine)
                            .withContext(ctx)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n5000\n");

                    assertQuery("SELECT count() FROM big WHERE s ~ 'b' AND s IN (SELECT s FROM filt WHERE k = (SELECT k FROM filt2 WHERE keep LIMIT 1))")
                            .withEngine(engine)
                            .withContext(ctx)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n0\n");

                    // 5. Shared CTE inside nested parallel filter (QueryModelWrapper.isOptimisable() == false)
                    assertQuery("""
                            WITH f2 AS (SELECT ts, keep FROM filt2 WHERE keep)
                            SELECT count() FROM big
                            WHERE s ~ '.*' AND s IN (
                                SELECT s FROM filt
                                WHERE ts >= (SELECT ts FROM f2 LIMIT 1)
                                  AND ts <= (SELECT max(ts) FROM f2)
                            )
                            """)
                            .withEngine(engine)
                            .withContext(ctx)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n5000\n");

                    // 6. Multi-worker hour(ts) GROUP BY with IN sub-query and timestamp+residual filter:
                    //    big2 has 2 rows per hour (x even -> 'a', x odd -> 'b') for 100 days = 4_800 rows.
                    //    From 2024-01-11 onward is 90 days -> exactly 90 'a' rows in every hour 0..23.
                    engine.execute("CREATE TABLE big2 (ts TIMESTAMP, s SYMBOL, k INT) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                    engine.execute("""
                            INSERT INTO big2
                            SELECT timestamp_sequence('2024-01-01', 1_800_000_000L),
                                   CASE WHEN x % 2 = 0 THEN 'a' ELSE 'b' END::symbol,
                                   x::int
                            FROM long_sequence(4_800)
                            """, ctx);
                    assertQuery("SELECT hour(ts), count() FROM big2 WHERE s IN (SELECT s FROM filt WHERE ts >= '2024-01-02' AND s = 'a') AND ts >= '2024-01-11' GROUP BY hour(ts) ORDER BY 1 LIMIT 3")
                            .withEngine(engine)
                            .withContext(ctx)
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    hour\tcount
                                    0\t90
                                    1\t90
                                    2\t90
                                    """);

                    // 7. Deeply nested non-thread-safe sub-queries must compile in bounded time
                    //    without dropping nested WHERE clauses on workers.
                    StringBuilder deepSql = new StringBuilder("SELECT count() FROM big WHERE s ~ '.*' AND s IN ");
                    StringBuilder deepTail = new StringBuilder();
                    for (int d = 0; d < 10; d++) {
                        deepSql.append("(SELECT s FROM filt WHERE s ~ '.*' AND s IN ");
                        deepTail.append(')');
                    }
                    deepSql.append("(SELECT s FROM filt2 WHERE keep)").append(deepTail);
                    assertQuery(deepSql.toString())
                            .withEngine(engine)
                            .withContext(ctx)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n5000\n");

                    // 8. Zero shared workers with parallel filter enabled (compileWorkerFiltersConditionally short-circuits)
                    try (SqlExecutionContextImpl zeroWorkerCtx = new SqlExecutionContextImpl(engine, 0).with(AllowAllSecurityContext.INSTANCE)) {
                        zeroWorkerCtx.setParallelFilterEnabled(true);
                        assertQuery("SELECT count() FROM big WHERE s ~ '.*' AND s IN (SELECT s FROM filt WHERE ts >= (SELECT ts FROM filt2 WHERE keep LIMIT 1))")
                                .withEngine(engine)
                                .withContext(zeroWorkerCtx)
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns("count\n5000\n");
                    }
                },
                configuration,
                LOG
        );
    }

    private static void createTables() throws Exception {
        execute("CREATE TABLE t (ts TIMESTAMP, k INT, s SYMBOL INDEX, s_plain SYMBOL, str STRING, vc VARCHAR, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO t VALUES
                ('2024-01-01T01:00:00.000000Z', 1, 'a', 'a', 'a', 'a', 10.0),
                ('2024-01-01T01:30:00.000000Z', 2, 'b', 'b', 'b', 'b', 20.0),
                ('2024-01-01T02:00:00.000000Z', 1, 'a', 'a', 'a', 'a', 30.0),
                ('2024-01-01T02:30:00.000000Z', 2, 'b', 'b', 'b', 'b', 40.0)
                """);
        execute("CREATE TABLE filt (k INT, s SYMBOL, str STRING, vc VARCHAR, keep BOOLEAN, ts TIMESTAMP)");
        execute("""
                INSERT INTO filt VALUES
                (1, 'a', 'a', 'a', true,  '2024-01-01T01:00:00.000000Z'),
                (2, 'b', 'b', 'b', false, '2024-01-01T02:00:00.000000Z')
                """);
    }


    @Test
    public void testBackupAndRestoreDeepPredicateWithSubQuery() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, k INT, s SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T01:00:00.000000Z', 1, 'a', 10.0),
                    ('2024-01-01T01:30:00.000000Z', 2, 'b', 20.0),
                    ('2024-01-01T02:00:00.000000Z', 1, 'a', 30.0),
                    ('2024-01-01T02:30:00.000000Z', 2, 'b', 40.0)
                    """);
            execute("CREATE TABLE filt (s SYMBOL, keep BOOLEAN)");
            execute("INSERT INTO filt VALUES ('a', true), ('b', false)");

            // Build a predicate deeper than ExpressionNode.ITERATIVE_TRAVERSAL_DEPTH (64)
            // with an IN sub-query and a 3-arg coalesce() leaf.
            StringBuilder where = new StringBuilder();
            for (int i = 0; i < 80; i++) {
                where.append("k > 0 AND ");
            }
            where.append("s IN (SELECT s FROM filt WHERE keep) AND coalesce(s, 'z', 'y') = 'a'");

            assertQuery("SELECT hour(ts), sum(v) FROM t WHERE " + where + " ORDER BY 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            hour\tsum
                            1\t10.0
                            2\t30.0
                            """);

            // Also verify IQueryModel.backupWhereClause / restoreWhereClause directly on both
            // shallow (< 64) and deep (> 64) expression trees with lhs, rhs, and 3+ args sub-queries.
            ObjectPool<ExpressionNode> pool = new ObjectPool<>(ExpressionNode.FACTORY, 256);
            QueryModel innerDeep = QueryModel.FACTORY.newInstance();
            innerDeep.setWhereClause(pool.next().of(ExpressionNode.LITERAL, "keep_deep", 0, 0));
            ExpressionNode subQueryDeep = pool.next().of(ExpressionNode.QUERY, null, 0, 0);
            subQueryDeep.queryModel = innerDeep;

            QueryModel innerShallow = QueryModel.FACTORY.newInstance();
            innerShallow.setWhereClause(pool.next().of(ExpressionNode.LITERAL, "keep_shallow", 0, 0));
            ExpressionNode subQueryShallow = pool.next().of(ExpressionNode.QUERY, null, 0, 0);
            subQueryShallow.queryModel = innerShallow;

            ExpressionNode deepFn3 = pool.next().of(ExpressionNode.FUNCTION, "coalesce", 0, 0);
            deepFn3.paramCount = 3;
            deepFn3.args.add(pool.next().of(ExpressionNode.CONSTANT, "1", 0, 0));
            deepFn3.args.add(pool.next().of(ExpressionNode.CONSTANT, "2", 0, 0));
            deepFn3.args.add(subQueryDeep);

            ExpressionNode root = deepFn3;
            for (int i = 0; i < 80; i++) {
                ExpressionNode andNode = pool.next().of(ExpressionNode.OPERATION, "and", 0, 0);
                andNode.paramCount = 2;
                andNode.lhs = pool.next().of(ExpressionNode.LITERAL, "k", 0, 0);
                andNode.rhs = root;
                root = andNode;
            }

            ExpressionNode shallowFn3 = pool.next().of(ExpressionNode.FUNCTION, "coalesce", 0, 0);
            shallowFn3.paramCount = 3;
            shallowFn3.args.add(pool.next().of(ExpressionNode.CONSTANT, "1", 0, 0));
            shallowFn3.args.add(pool.next().of(ExpressionNode.CONSTANT, "2", 0, 0));
            shallowFn3.args.add(subQueryShallow);

            ExpressionNode top = pool.next().of(ExpressionNode.OPERATION, "and", 0, 0);
            top.paramCount = 2;
            top.lhs = shallowFn3;
            top.rhs = root;

            QueryModel outer = QueryModel.FACTORY.newInstance();
            outer.setWhereClause(top);

// [pr7674-only]             IQueryModel.backupWhereClause(pool, outer);
// [pr7674-only]             Assert.assertNotNull(innerDeep.getBackupWhereClause());
// [pr7674-only]             Assert.assertEquals("keep_deep", innerDeep.getBackupWhereClause().token);
// [pr7674-only]             Assert.assertNotNull(innerShallow.getBackupWhereClause());
// [pr7674-only]             Assert.assertEquals("keep_shallow", innerShallow.getBackupWhereClause().token);

            // Repeated backup calls must be idempotent: zero additional clones and existing
            // pre-extraction backups must not be overwritten by narrowed residuals or null.
            final int poolPosAfterBackup = pool.getPos();
// [pr7674-only]             IQueryModel.backupWhereClause(pool, outer);
            Assert.assertEquals(poolPosAfterBackup, pool.getPos());

            // Simulate codegen narrowing outer and consuming both inner WHERE clauses.
            outer.setWhereClause(pool.next().of(ExpressionNode.LITERAL, "narrowed_outer", 0, 0));
            innerDeep.setWhereClause(null);
            innerShallow.setWhereClause(null);
            final int poolPosAfterNarrow = pool.getPos();
// [pr7674-only]             IQueryModel.backupWhereClause(pool, outer);
            Assert.assertEquals(poolPosAfterNarrow, pool.getPos());
// [pr7674-only]             Assert.assertEquals("keep_deep", innerDeep.getBackupWhereClause().token);
// [pr7674-only]             Assert.assertEquals("keep_shallow", innerShallow.getBackupWhereClause().token);

            outer.setWhereClause(null);

// [pr7674-only]             IQueryModel.restoreWhereClause(pool, outer);
            Assert.assertNotNull(outer.getWhereClause());
            Assert.assertEquals("and", outer.getWhereClause().token);
            Assert.assertNotNull(innerDeep.getWhereClause());
            Assert.assertEquals("keep_deep", innerDeep.getWhereClause().token);
            Assert.assertNotNull(innerShallow.getWhereClause());
            Assert.assertEquals("keep_shallow", innerShallow.getWhereClause().token);
        });
    }
}
