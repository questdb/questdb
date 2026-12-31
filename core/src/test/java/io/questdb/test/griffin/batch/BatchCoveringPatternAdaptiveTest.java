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
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Test;

/**
 * Deterministic tests for Gap 6: adaptive covering {@code SYMBOL_PATTERN} fallback for
 * high-fanout and high-selectivity patterns, narrow vs wide projection thresholds,
 * Native vs Parquet crossover, {@code FORCE_USE_COVERING} hint override, brief LIMIT
 * retention, pattern operators with NULLs, and bind-variable transitions.
 */
public class BatchCoveringPatternAdaptiveTest extends AbstractCairoTest {

    @Test
    public void testCoveringPatternHighFanoutFallbackAndForceOverride() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("covering-pat-fanout", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.LEGACY);
            db.execute("""
                    CREATE TABLE t_fan_plain (
                        sym SYMBOL,
                        val DOUBLE,
                        vc VARCHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);
            db.execute("""
                    CREATE TABLE t_fan_cov (
                        sym SYMBOL INDEX TYPE POSTING INCLUDE (val, vc, ts),
                        val DOUBLE,
                        vc VARCHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);

            for (String tbl : new String[]{"t_fan_plain", "t_fan_cov"}) {
                db.execute("INSERT INTO " + tbl + " " + """
                        SELECT
                            CASE WHEN x % 500 = 0 THEN NULL ELSE ('s' || (x % 250))::SYMBOL END,
                            (x * 0.5)::DOUBLE,
                            ('payload_' || (x % 100))::VARCHAR,
                            timestamp_sequence('2024-01-01', 20_000_000L)
                        FROM long_sequence(10_000)""", ctx);
            }

            // 250 distinct matching keys ('s0'..'s249') exceeds default symbolPatternIndexThreshold (100) -> adaptive fallback
            final String adaptiveSql = "SELECT sym, val, vc, ts FROM t_fan_cov WHERE sym LIKE 's%'";
            final String forcedSql = "SELECT /*+ force_use_covering */ sym, val, vc, ts FROM t_fan_cov WHERE sym LIKE 's%'";
            final String legacySql = "SELECT sym, val, vc, ts FROM t_fan_plain WHERE sym LIKE 's%'";

            ctx.setQueryEngine(QueryEngine.BATCH);
            final StringSink adaptivePlan = new StringSink();
            TestUtils.printSql(compiler, ctx, "EXPLAIN " + adaptiveSql, adaptivePlan);
            TestUtils.assertContains(adaptivePlan, "exceed the index estimate limit");

            final StringSink forcedPlan = new StringSink();
            TestUtils.printSql(compiler, ctx, "EXPLAIN " + forcedSql, forcedPlan);
            TestUtils.assertContains(forcedPlan, "covering index");
            TestUtils.assertNotContains(forcedPlan, "exceed the index estimate limit");
            TestUtils.assertNotContains(forcedPlan, "sampled rows");

            assertMatchesLegacy(compiler, ctx, adaptiveSql, legacySql);
            assertMatchesLegacy(compiler, ctx, forcedSql, legacySql);
        }, configuration, LOG));
    }

    @Test
    public void testCoveringPatternOperatorsBindVarsAndBriefLimit() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("covering-pat-ops", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.LEGACY);
            db.execute("""
                    CREATE TABLE t_ops_plain (
                        sym SYMBOL,
                        c1 DOUBLE,
                        c2 INT,
                        c3 VARCHAR,
                        c4 LONG,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);
            db.execute("""
                    CREATE TABLE t_ops_cov (
                        sym SYMBOL INDEX TYPE POSTING INCLUDE (c1, c2, c3, c4, ts),
                        c1 DOUBLE,
                        c2 INT,
                        c3 VARCHAR,
                        c4 LONG,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);

            // Distribution per 1_000 rows:
            //   x % 100 == 0 (1%): NULL
            //   x % 100 == 1..2 (2%): RARE0, RARE1
            //   x % 100 == 3..82 (80%): HOT0..HOT4 (5 keys -> <= 100 keys, high selectivity)
            //   x % 100 == 83..99 (17%): OTHER0..OTHER16
            for (int day = 1; day <= 3; day++) {
                final String dayStr = String.format("2024-02-%02d", day);
                final String select = "SELECT "
                        + "CASE "
                        + "WHEN x % 100 = 0 THEN NULL "
                        + "WHEN x % 100 <= 2 THEN ('RARE' || (x % 2))::SYMBOL "
                        + "WHEN x % 100 <= 82 THEN ('HOT' || (x % 5))::SYMBOL "
                        + "ELSE ('other' || (x % 17))::SYMBOL "
                        + "END sym, "
                        + "(x * 1.5)::DOUBLE c1, "
                        + "x::INT c2, "
                        + "('txt_' || (x % 37))::VARCHAR c3, "
                        + "(x * 3)::LONG c4, "
                        + "timestamp_sequence('" + dayStr + "', 20_000_000L) ts "
                        + "FROM long_sequence(4_000)";
                for (String tbl : new String[]{"t_ops_plain", "t_ops_cov"}) {
                    db.execute("INSERT INTO " + tbl + " " + select, ctx);
                }
            }

            // Operators: ILIKE, ~, NOT LIKE, !~ (NULL rows excluded identically to Legacy)
            final String[] opTemplates = {
                    "SELECT sym, c1, c3, ts FROM TBL WHERE sym ILIKE 'rare%'",
                    "SELECT sym, c1, c3, ts FROM TBL WHERE sym ILIKE 'HOT%'",
                    "SELECT sym, c1, c3, ts FROM TBL WHERE sym ~ '^RARE[01]$'",
                    "SELECT sym, c1, c3, ts FROM TBL WHERE sym ~ '^HOT[0-4]$'",
                    "SELECT sym, c1, c3, ts FROM TBL WHERE sym NOT LIKE 'HOT%'",
                    "SELECT sym, c1, c3, ts FROM TBL WHERE sym !~ '^HOT'",
                    "SELECT sym, c1, c3, ts FROM TBL WHERE sym LIKE 'NONE%'",
                    // Brief LIMIT 10 and LIMIT -10 on HOT% (5 keys <= 100) keep covering index and match Legacy
                    "SELECT sym, c1, c3, ts FROM TBL WHERE sym LIKE 'HOT%' LIMIT 10",
                    "SELECT sym, c1, c3, ts FROM TBL WHERE sym LIKE 'HOT%' LIMIT -10"
            };
            for (String template : opTemplates) {
                assertMatchesLegacy(compiler, ctx, template.replace("TBL", "t_ops_cov"), template.replace("TBL", "t_ops_plain"));
            }

            // Verify brief LIMIT 10 and LIMIT -10 keep covering index on HOT% (5 keys)
            ctx.setQueryEngine(QueryEngine.BATCH);
            for (String briefSql : new String[]{
                    "SELECT sym, c1 FROM t_ops_cov WHERE sym LIKE 'HOT%' LIMIT 10",
                    "SELECT sym, c1 FROM t_ops_cov WHERE sym LIKE 'HOT%' LIMIT -10"
            }) {
                final StringSink plan = new StringSink();
                TestUtils.printSql(compiler, ctx, "EXPLAIN " + briefSql, plan);
                TestUtils.assertContains(plan, "covering index");
                TestUtils.assertNotContains(plan, "sampled rows");
                TestUtils.assertNotContains(plan, "exceed the index estimate limit");
            }

            // Bind variable transitions on one compiled factory: covering -> fallback -> fallback -> covering -> empty
            final BindVariableService bvs = ctx.getBindVariableService();
            final String bindBatchSql = "SELECT sym, c1, c3, ts FROM t_ops_cov WHERE sym LIKE $1";
            final String bindLegacySql = "SELECT sym, c1, c3, ts FROM t_ops_plain WHERE sym LIKE $1";
            bvs.clear();
            bvs.setStr(0, "RARE%");
            ctx.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(bindBatchSql, ctx).getRecordCursorFactory()) {
                for (String pattern : new String[]{"RARE%", "%", "HOT%", "RARE%", "NONE%", "other%"}) {
                    bvs.setStr(0, pattern);
                    final StringSink expected = new StringSink();
                    ctx.setQueryEngine(QueryEngine.LEGACY);
                    TestUtils.printSql(compiler, ctx, bindLegacySql, expected);

                    ctx.setQueryEngine(QueryEngine.BATCH);
                    for (int run = 0; run < 2; run++) {
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
                        }
                    }
                }
            }
        }, configuration, LOG));
    }

    @Test
    public void testCoveringPatternSelectivityRetentionAndCrossover() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("covering-pat-selectivity", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.LEGACY);
            // 6-column table so projecting 2 cols (<= 6/2=3) is narrow and projecting 5-6 cols (> 3) is wide.
            db.execute("""
                    CREATE TABLE t_skew_plain (
                        sym SYMBOL,
                        c1 DOUBLE,
                        c2 INT,
                        c3 VARCHAR,
                        c4 LONG,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);
            db.execute("""
                    CREATE TABLE t_skew_cov (
                        sym SYMBOL INDEX TYPE POSTING INCLUDE (c1, c2, c3, c4, ts),
                        c1 DOUBLE,
                        c2 INT,
                        c3 VARCHAR,
                        c4 LONG,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);

            // Skewed distribution per 1_000 rows:
            //   1..5     (0.5%): RARE0, RARE1 (2 keys)
            //   6..405   (40%):  DOM (single key: < 1/2 narrow, >= 1/3 wide!)
            //   406..555 (15%):  MID0, MID1, MID2 (3 keys: >= 1/10 native, < 1/5 Parquet!)
            //   556..955 (40%):  P40_0, P40_1, P40_2 (3 keys: >= 1/5 Parquet too!)
            //   956..1000(4.5%): TAIL0..TAIL8
            for (int day = 1; day <= 3; day++) {
                final String dayStr = String.format("2024-03-%02d", day);
                final String select = "SELECT "
                        + "CASE "
                        + "WHEN (x % 1_000) >= 1 AND (x % 1_000) <= 5 THEN ('RARE' || (x % 2))::SYMBOL "
                        + "WHEN (x % 1_000) >= 6 AND (x % 1_000) <= 405 THEN 'DOM'::SYMBOL "
                        + "WHEN (x % 1_000) >= 406 AND (x % 1_000) <= 555 THEN ('MID' || (x % 3))::SYMBOL "
                        + "WHEN (x % 1_000) >= 556 AND (x % 1_000) <= 955 THEN ('P40_' || (x % 3))::SYMBOL "
                        + "ELSE ('TAIL' || (x % 9))::SYMBOL "
                        + "END sym, "
                        + "x::DOUBLE c1, "
                        + "x::INT c2, "
                        + "('s_' || (x % 29))::VARCHAR c3, "
                        + "(x * 7)::LONG c4, "
                        + "timestamp_sequence('" + dayStr + "', 20_000_000L) ts "
                        + "FROM long_sequence(4_000)";
                for (String tbl : new String[]{"t_skew_plain", "t_skew_cov"}) {
                    db.execute("INSERT INTO " + tbl + " " + select, ctx);
                }
            }

            // 1. RARE% (~0.5%) stays covering on both narrow and wide projections
            assertPlanStaysCovering(compiler, ctx, "SELECT sym, c1 FROM t_skew_cov WHERE sym LIKE 'RARE%'");
            assertPlanStaysCovering(compiler, ctx, "SELECT sym, c1, c2, c3, c4, ts FROM t_skew_cov WHERE sym LIKE 'RARE%'");
            assertMatchesLegacy(compiler, ctx, "SELECT sym, c1, c2, c3, c4, ts FROM t_skew_cov WHERE sym LIKE 'RARE%'",
                    "SELECT sym, c1, c2, c3, c4, ts FROM t_skew_plain WHERE sym LIKE 'RARE%'");

            // 2. Single-key DOM (~40%): narrow (threshold 1/2) stays covering; wide (threshold 1/3) falls back!
            assertPlanStaysCovering(compiler, ctx, "SELECT sym, c1 FROM t_skew_cov WHERE sym LIKE 'DOM%'");
            assertPlanFallsBackWithSample(compiler, ctx, "SELECT sym, c1, c2, c3, c4, ts FROM t_skew_cov WHERE sym LIKE 'DOM%'", "threshold 1/3");
            assertPlanStaysCovering(compiler, ctx, "SELECT /*+ force_use_covering */ sym, c1, c2, c3, c4, ts FROM t_skew_cov WHERE sym LIKE 'DOM%'");
            assertMatchesLegacy(compiler, ctx, "SELECT sym, c1 FROM t_skew_cov WHERE sym LIKE 'DOM%'",
                    "SELECT sym, c1 FROM t_skew_plain WHERE sym LIKE 'DOM%'");
            assertMatchesLegacy(compiler, ctx, "SELECT sym, c1, c2, c3, c4, ts FROM t_skew_cov WHERE sym LIKE 'DOM%'",
                    "SELECT sym, c1, c2, c3, c4, ts FROM t_skew_plain WHERE sym LIKE 'DOM%'");
            assertMatchesLegacy(compiler, ctx, "SELECT /*+ force_use_covering */ sym, c1, c2, c3, c4, ts FROM t_skew_cov WHERE sym LIKE 'DOM%'",
                    "SELECT sym, c1, c2, c3, c4, ts FROM t_skew_plain WHERE sym LIKE 'DOM%'");

            // 3. Multi-key MID% (~15%): falls back on Native narrow (threshold 1/10)
            assertPlanFallsBackWithSample(compiler, ctx, "SELECT sym, c1 FROM t_skew_cov WHERE sym LIKE 'MID%'", "threshold 1/10");
            assertMatchesLegacy(compiler, ctx, "SELECT sym, c1 FROM t_skew_cov WHERE sym LIKE 'MID%'",
                    "SELECT sym, c1 FROM t_skew_plain WHERE sym LIKE 'MID%'");

            // 4. Convert all 3 historical partitions to Parquet (add a 4th active partition so 03-01..03-03 all convert),
            // then query the Parquet range: MID% (~15% < 1/5) stays covering while P40_% (~40% >= 1/5) falls back!
            for (String tbl : new String[]{"t_skew_plain", "t_skew_cov"}) {
                db.execute("INSERT INTO " + tbl + " VALUES ('TAIL0', 0.0, 0, 's_0', 0, '2024-03-04T00:00:00.000000Z')", ctx);
            }
            db.execute("ALTER TABLE t_skew_cov CONVERT PARTITION TO PARQUET LIST '2024-03-01', '2024-03-02', '2024-03-03'", ctx);
            assertPlanStaysCovering(compiler, ctx, "SELECT sym, c1 FROM t_skew_cov WHERE sym LIKE 'MID%' AND ts < '2024-03-04'");
            assertPlanFallsBackWithSample(compiler, ctx, "SELECT sym, c1 FROM t_skew_cov WHERE sym LIKE 'P40_%' AND ts < '2024-03-04'", "threshold 1/5");
            assertPlanStaysCovering(compiler, ctx, "SELECT /*+ force_use_covering */ sym, c1 FROM t_skew_cov WHERE sym LIKE 'P40_%' AND ts < '2024-03-04'");
            assertMatchesLegacy(compiler, ctx, "SELECT sym, c1 FROM t_skew_cov WHERE sym LIKE 'MID%' AND ts < '2024-03-04'",
                    "SELECT sym, c1 FROM t_skew_plain WHERE sym LIKE 'MID%' AND ts < '2024-03-04'");
            assertMatchesLegacy(compiler, ctx, "SELECT sym, c1 FROM t_skew_cov WHERE sym LIKE 'P40_%' AND ts < '2024-03-04'",
                    "SELECT sym, c1 FROM t_skew_plain WHERE sym LIKE 'P40_%' AND ts < '2024-03-04'");
            assertMatchesLegacy(compiler, ctx, "SELECT /*+ force_use_covering */ sym, c1 FROM t_skew_cov WHERE sym LIKE 'P40_%' AND ts < '2024-03-04'",
                    "SELECT sym, c1 FROM t_skew_plain WHERE sym LIKE 'P40_%' AND ts < '2024-03-04'");
        }, configuration, LOG));
    }

    private static void assertMatchesLegacy(SqlCompiler compiler, SqlExecutionContext ctx, String batchSql, String legacySql) throws SqlException {
        final QueryEngine previous = ctx.getQueryEngine();
        try {
            ctx.setQueryEngine(QueryEngine.LEGACY);
            final StringSink expected = new StringSink();
            TestUtils.printSql(compiler, ctx, legacySql, expected);

            ctx.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(batchSql, ctx).getRecordCursorFactory()) {
                for (int run = 0; run < 2; run++) {
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
                    }
                }
            }
        } finally {
            ctx.setQueryEngine(previous);
        }
    }

    private static void assertPlanFallsBackWithSample(SqlCompiler compiler, SqlExecutionContext ctx, String sql, String expectedThreshold) throws SqlException {
        final QueryEngine previous = ctx.getQueryEngine();
        try {
            ctx.setQueryEngine(QueryEngine.BATCH);
            final StringSink plan = new StringSink();
            TestUtils.printSql(compiler, ctx, "EXPLAIN " + sql, plan);
            TestUtils.assertContains(plan, "sampled rows, " + expectedThreshold);
        } finally {
            ctx.setQueryEngine(previous);
        }
    }

    private static void assertPlanStaysCovering(SqlCompiler compiler, SqlExecutionContext ctx, String sql) throws SqlException {
        final QueryEngine previous = ctx.getQueryEngine();
        try {
            ctx.setQueryEngine(QueryEngine.BATCH);
            final StringSink plan = new StringSink();
            TestUtils.printSql(compiler, ctx, "EXPLAIN " + sql, plan);
            TestUtils.assertContains(plan, "covering index");
            TestUtils.assertNotContains(plan, "sampled rows");
            TestUtils.assertNotContains(plan, "exceed the index estimate limit");
        } finally {
            ctx.setQueryEngine(previous);
        }
    }
}
