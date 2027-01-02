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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Deterministic tests for Gap 1: O(genCount) metadata-only {@code COUNT(*)} on Batch
 * posting and covering indexes across single-key, multi-key, excluded, pattern, NULL,
 * column-top, interval, composite O3, Parquet, WAL, bind-variable reuse, bitmap guard,
 * and circuit-breaker cancellation paths.
 */
public class BatchPostingIndexCountTest extends AbstractCairoTest {

    @Test
    public void testCountCompositeNativeParquetAndWalO3() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("posting-count-formats", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.LEGACY);
            db.execute("""
                    CREATE TABLE t_plain (
                        sym SYMBOL,
                        val DOUBLE,
                        vc VARCHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);
            db.execute("""
                    CREATE TABLE t_cov (
                        sym SYMBOL INDEX TYPE POSTING INCLUDE (val, vc, ts),
                        val DOUBLE,
                        vc VARCHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);
            db.execute("""
                    CREATE TABLE t_noncov (
                        sym SYMBOL INDEX TYPE POSTING,
                        val DOUBLE,
                        vc VARCHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);

            // Insert out-of-order hourly slices into day 1 and day 2 to build O3 composite native partitions,
            // plus in-order partitions on day 3 and day 4.
            final String[] inserts = {
                    """
                    SELECT
                        CASE WHEN x % 17 = 0 THEN NULL ELSE ('k' || (x % 9))::SYMBOL END sym,
                        (x * 1.25)::DOUBLE val,
                        ('v_' || (x % 31))::VARCHAR vc,
                        timestamp_sequence('2024-01-01T12:00:00.000000Z', 1_000_000L) ts
                    FROM long_sequence(1_200)""",
                    """
                    SELECT
                        CASE WHEN x % 19 = 0 THEN NULL ELSE ('k' || (x % 9))::SYMBOL END sym,
                        (x * 2.5)::DOUBLE val,
                        ('o3_' || (x % 23))::VARCHAR vc,
                        timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L) ts
                    FROM long_sequence(900)""",
                    """
                    SELECT
                        CASE WHEN x % 13 = 0 THEN NULL ELSE ('k' || (x % 9))::SYMBOL END sym,
                        (x * 3.0)::DOUBLE val,
                        ('mid_' || (x % 19))::VARCHAR vc,
                        timestamp_sequence('2024-01-01T06:00:00.000000Z', 1_000_000L) ts
                    FROM long_sequence(800)""",
                    """
                    SELECT
                        CASE WHEN x % 11 = 0 THEN NULL ELSE ('k' || (x % 9))::SYMBOL END sym,
                        (x * 0.5)::DOUBLE val,
                        ('d2_' || (x % 17))::VARCHAR vc,
                        timestamp_sequence('2024-01-02T14:00:00.000000Z', 1_000_000L) ts
                    FROM long_sequence(1_000)""",
                    """
                    SELECT
                        CASE WHEN x % 23 = 0 THEN NULL ELSE ('k' || (x % 9))::SYMBOL END sym,
                        (x * 0.75)::DOUBLE val,
                        ('d2o3_' || (x % 13))::VARCHAR vc,
                        timestamp_sequence('2024-01-02T02:00:00.000000Z', 1_000_000L) ts
                    FROM long_sequence(700)""",
                    """
                    SELECT
                        CASE WHEN x % 29 = 0 THEN NULL ELSE ('k' || (x % 9))::SYMBOL END sym,
                        (x * 1.5)::DOUBLE val,
                        ('d3_' || (x % 29))::VARCHAR vc,
                        timestamp_sequence('2024-01-03T00:00:00.000000Z', 2_000_000L) ts
                    FROM long_sequence(1_500)""",
                    """
                    SELECT
                        CASE WHEN x % 31 = 0 THEN NULL ELSE ('k' || (x % 9))::SYMBOL END sym,
                        (x * 4.0)::DOUBLE val,
                        ('d4_' || (x % 7))::VARCHAR vc,
                        timestamp_sequence('2024-01-04T00:00:00.000000Z', 2_000_000L) ts
                    FROM long_sequence(1_100)"""
            };
            for (String select : inserts) {
                for (String table : new String[]{"t_plain", "t_cov", "t_noncov"}) {
                    db.execute("INSERT INTO " + table + " " + select, ctx);
                }
            }

            // Convert day 1 and day 3 to Parquet on indexed tables to exercise mixed Native + Parquet counting.
            db.execute("ALTER TABLE t_cov CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-03'", ctx);
            db.execute("ALTER TABLE t_noncov CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-03'", ctx);

            final String[] queries = {
                    "SELECT count() FROM TBL WHERE sym = 'k1'",
                    "SELECT count() FROM TBL WHERE sym = 'absent'",
                    "SELECT count() FROM TBL WHERE sym IS NULL",
                    "SELECT count() FROM TBL WHERE sym IN ('k0', 'k3', 'k7', 'absent')",
                    "SELECT count() FROM TBL WHERE sym IN ('k2', NULL)",
                    "SELECT count() FROM TBL WHERE sym != 'k1'",
                    "SELECT count() FROM TBL WHERE sym NOT IN ('k1', 'k4', 'k8')",
                    "SELECT count() FROM TBL WHERE sym LIKE 'k1%'",
                    "SELECT count() FROM TBL WHERE sym LIKE 'k[12]'",
                    "SELECT count() FROM TBL WHERE sym ~ '^k[0246]$'",
                    "SELECT count() FROM TBL WHERE sym = 'k1' AND ts IN '2024-01-01'",
                    "SELECT count() FROM TBL WHERE sym = 'k1' AND ts >= '2024-01-01T05:00:00.000000Z' AND ts < '2024-01-03T00:25:00.000000Z'",
                    "SELECT count() FROM TBL WHERE sym != 'k1' AND ts >= '2024-01-01T06:05:00.000000Z' AND ts < '2024-01-02T14:05:00.000000Z'",
                    "SELECT count() FROM TBL WHERE sym IS NULL AND ts >= '2024-01-01T00:02:00.000000Z' AND ts < '2024-01-04T00:10:00.000000Z'"
            };
            for (String template : queries) {
                for (String tbl : new String[]{"t_cov", "t_noncov"}) {
                    assertMatchesLegacy(compiler, ctx, template.replace("TBL", tbl), template.replace("TBL", "t_plain"));
                }
            }
        }, configuration, LOG));

        // WAL table with out-of-order commits
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t_wal_plain (
                        sym SYMBOL,
                        val DOUBLE,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL""");
            execute("""
                    CREATE TABLE t_wal_cov (
                        sym SYMBOL INDEX TYPE POSTING INCLUDE (val, ts),
                        val DOUBLE,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL""");
            execute("""
                    CREATE TABLE t_wal_noncov (
                        sym SYMBOL INDEX TYPE POSTING,
                        val DOUBLE,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL""");
            for (String tbl : new String[]{"t_wal_plain", "t_wal_cov", "t_wal_noncov"}) {
                execute("INSERT INTO " + tbl + " " + """
                        SELECT
                            CASE WHEN x % 15 = 0 THEN NULL ELSE ('w' || (x % 7))::SYMBOL END,
                            x::DOUBLE,
                            timestamp_sequence('2024-02-01T10:00:00.000000Z', 1_000_000L)
                        FROM long_sequence(800)""");
                execute("INSERT INTO " + tbl + " " + """
                        SELECT
                            CASE WHEN x % 12 = 0 THEN NULL ELSE ('w' || (x % 7))::SYMBOL END,
                            (x * 2)::DOUBLE,
                            timestamp_sequence('2024-02-01T02:00:00.000000Z', 1_000_000L)
                        FROM long_sequence(600)""");
                execute("INSERT INTO " + tbl + " " + """
                        SELECT
                            CASE WHEN x % 10 = 0 THEN NULL ELSE ('w' || (x % 7))::SYMBOL END,
                            (x * 3)::DOUBLE,
                            timestamp_sequence('2024-02-02T00:00:00.000000Z', 1_000_000L)
                        FROM long_sequence(900)""");
            }
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String where : new String[]{
                        "sym = 'w1'",
                        "sym IS NULL",
                        "sym IN ('w0', 'w3', 'w6')",
                        "sym != 'w2'",
                        "sym NOT IN ('w1', 'w4')",
                        "sym = 'w1' AND ts >= '2024-02-01T02:05:00.000000Z' AND ts < '2024-02-02T00:05:00.000000Z'"
                }) {
                    for (String tbl : new String[]{"t_wal_cov", "t_wal_noncov"}) {
                        assertMatchesLegacy(
                                compiler,
                                sqlExecutionContext,
                                "SELECT count() FROM " + tbl + " WHERE " + where,
                                "SELECT count() FROM t_wal_plain WHERE " + where
                        );
                    }
                }
            }
        });
    }

    @Test
    public void testCountReuseAfterDmlBindVarsBitmapAndCancellation() throws Exception {
        // 1. Bind variable reuse + INSERT + ALTER TABLE ADD COLUMN + TRUNCATE
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t_reuse (
                        sym SYMBOL INDEX TYPE POSTING INCLUDE (val, ts),
                        val LONG,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("""
                    INSERT INTO t_reuse
                    SELECT
                        CASE WHEN x % 10 = 0 THEN NULL ELSE ('k' || (x % 5))::SYMBOL END,
                        x,
                        timestamp_sequence('2024-03-01', 10_000_000L)
                    FROM long_sequence(1_000)""");

            final String bindSql = "SELECT count() FROM t_reuse WHERE sym = $1";
            withQueryEngine(QueryEngine.BATCH, () -> {
                bindVariableService.clear();
                bindVariableService.setStr(0, "k1");
                try (RecordCursorFactory factory = select(bindSql)) {
                    // Initial counts: 1..1000 -> x%10==0 are 100 NULLs; k1 is x%5==1 -> 200 rows;
                    // k2 is x%5==2 -> 200 rows; k0 is x%5==0 and x%10!=0 -> 100 rows.
                    assertBindCount(factory, "k1", 200);
                    assertBindCount(factory, "k2", 200);
                    assertBindCount(factory, "k0", 100);
                    assertBindCount(factory, null, 100);
                    assertBindCount(factory, "absent", 0);

                    // Append more rows and reuse the same compiled factory
                    execute("""
                            INSERT INTO t_reuse
                            SELECT
                                CASE WHEN x % 5 = 0 THEN NULL ELSE 'k1'::SYMBOL END,
                                x,
                                timestamp_sequence('2024-03-02', 10_000_000L)
                            FROM long_sequence(250)""");
                    assertBindCount(factory, "k1", 400);
                    assertBindCount(factory, null, 150);
                    assertBindCount(factory, "k2", 200);

                    // ALTER TABLE ADD COLUMN
                    execute("ALTER TABLE t_reuse ADD COLUMN extra LONG");
                    try {
                        assertBindCount(factory, "k1", 400);
                    } catch (TableReferenceOutOfDateException expected) {
                        try (RecordCursorFactory recompiled = select(bindSql)) {
                            assertBindCount(recompiled, "k1", 400);
                            assertBindCount(recompiled, null, 150);
                        }
                    }

                    // TRUNCATE TABLE
                    execute("TRUNCATE TABLE t_reuse");
                    try (RecordCursorFactory postTruncate = select(bindSql)) {
                        assertBindCount(postTruncate, "k1", 0);
                        assertBindCount(postTruncate, null, 0);
                    }
                }
            });
        });

        // 2. BITMAP index (non-posting) must NOT enter direct metadata count path; stays parallel and exact
        final TestWorkerPool pool = new TestWorkerPool("bitmap-count-guard", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.LEGACY);
            db.execute("""
                    CREATE TABLE t_bmp (
                        sym SYMBOL INDEX,
                        val LONG,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);
            db.execute("""
                    INSERT INTO t_bmp
                    SELECT ('b' || (x % 8))::SYMBOL, x, timestamp_sequence('2024-04-01', 10_000_000L)
                    FROM long_sequence(4_000)""", ctx);

            final String sql = "SELECT count() FROM t_bmp WHERE sym = 'b1'";
            final StringSink plan = new StringSink();
            ctx.setQueryEngine(QueryEngine.BATCH);
            TestUtils.printSql(compiler, ctx, "EXPLAIN " + sql, plan);
            TestUtils.assertNotContains(plan, "counts the rows the scan reports");
            assertMatchesLegacy(compiler, ctx, sql, sql);
        }, configuration, LOG));

        // 3. Circuit breaker cancellation inside calculateSize() across partitions with zero leaks
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t_cancel (
                        sym SYMBOL INDEX TYPE POSTING,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            for (int day = 1; day <= 12; day++) {
                final String dayStr = String.format("2024-05-%02d", day);
                execute("INSERT INTO t_cancel SELECT ('c' || (x % 5))::SYMBOL, timestamp_sequence('" + dayStr + "', 1_000_000L) FROM long_sequence(100)");
            }

            final AtomicInteger checks = new AtomicInteger();
            final AtomicInteger cancelAt = new AtomicInteger();
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine) {
                @Override
                public void statefulThrowExceptionIfTripped() {
                    if (checks.incrementAndGet() == cancelAt.get()) {
                        cancel();
                    }
                    super.statefulThrowExceptionIfTripped();
                }

                @Override
                public void statefulThrowExceptionIfTrippedNoThrottle() {
                    if (checks.incrementAndGet() == cancelAt.get()) {
                        cancel();
                    }
                    super.statefulThrowExceptionIfTrippedNoThrottle();
                }
            };
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT count() FROM t_cancel WHERE sym = 'c1'")) {
                int cancellations = 0;
                for (int at = 1; ; at++) {
                    checks.set(0);
                    cancelAt.set(at);
                    breaker.clear();
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        TestUtils.assertCursor("count\n240\n", cursor, factory.getMetadata(), true, new StringSink());
                        if (checks.get() < at) {
                            break;
                        }
                    } catch (CairoException e) {
                        Assert.assertTrue(e.getFlyweightMessage().toString(), e.isInterruption());
                        cancellations++;
                    }
                }
                Assert.assertTrue("expected at least one cancellation, got 0", cancellations > 0);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
        });
    }

    @Test
    public void testCountSingleMultiExcludedPatternAndNullOnCoveringAndNonCovering() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t_plain (
                        sym SYMBOL,
                        val DOUBLE,
                        vc VARCHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("""
                    CREATE TABLE t_cov (
                        sym SYMBOL INDEX TYPE POSTING INCLUDE (val, vc, ts),
                        val DOUBLE,
                        vc VARCHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("""
                    CREATE TABLE t_noncov (
                        sym SYMBOL INDEX TYPE POSTING,
                        val DOUBLE,
                        vc VARCHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

            // Day 1: mixed keys + explicit NULLs
            for (String tbl : new String[]{"t_plain", "t_cov", "t_noncov"}) {
                execute("INSERT INTO " + tbl + " " + """
                        SELECT
                            CASE WHEN x % 11 = 0 THEN NULL ELSE ('k' || (x % 6))::SYMBOL END,
                            (x % 100)::DOUBLE,
                            CASE WHEN x % 7 = 0 THEN NULL ELSE ('vc_' || (x % 19))::VARCHAR END,
                            timestamp_sequence('2024-01-01', 10_000_000L)
                        FROM long_sequence(1_500)""");
                // Day 2: all-NULL sym partition
                execute("INSERT INTO " + tbl + " " + """
                        SELECT
                            NULL::SYMBOL,
                            (x % 50)::DOUBLE,
                            ('null_day_' || x)::VARCHAR,
                            timestamp_sequence('2024-01-02', 10_000_000L)
                        FROM long_sequence(400)""");
                // Day 3: mixed keys + explicit NULLs
                execute("INSERT INTO " + tbl + " " + """
                        SELECT
                            CASE WHEN x % 13 = 0 THEN NULL ELSE ('k' || (x % 6))::SYMBOL END,
                            (x % 100)::DOUBLE,
                            ('d3_' || (x % 23))::VARCHAR,
                            timestamp_sequence('2024-01-03', 10_000_000L)
                        FROM long_sequence(1_200)""");
            }

            // Table with containsNullValue() == false (exercises complement != / NOT IN without NULL key)
            execute("CREATE TABLE t_nonull_plain (sym SYMBOL, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE t_nonull_post (sym SYMBOL INDEX TYPE POSTING, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            for (String tbl : new String[]{"t_nonull_plain", "t_nonull_post"}) {
                execute("INSERT INTO " + tbl + " " + """
                        SELECT ('n' || (x % 8))::SYMBOL, x::DOUBLE, timestamp_sequence('2024-01-01', 30_000_000L)
                        FROM long_sequence(2_000)""");
            }

            // Table with columnTop > 0 on posting-indexed symbol column
            execute("CREATE TABLE t_top_plain (id LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE t_top_post (id LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            for (String tbl : new String[]{"t_top_plain", "t_top_post"}) {
                execute("INSERT INTO " + tbl + " SELECT x, timestamp_sequence('2024-01-01', 60_000_000L) FROM long_sequence(500)");
                execute("ALTER TABLE " + tbl + " ADD COLUMN sym_late SYMBOL");
            }
            execute("ALTER TABLE t_top_post ALTER COLUMN sym_late ADD INDEX TYPE POSTING");
            for (String tbl : new String[]{"t_top_plain", "t_top_post"}) {
                // Append more rows into partition 1 (creates mid-partition columnTop = 500) and into partition 2
                execute("INSERT INTO " + tbl + " " + """
                        SELECT x, timestamp_sequence('2024-01-01T12:00:00.000000Z', 60_000_000L),
                               CASE WHEN x % 9 = 0 THEN NULL ELSE ('x' || (x % 4))::SYMBOL END
                        FROM long_sequence(400)""");
                execute("INSERT INTO " + tbl + " " + """
                        SELECT x, timestamp_sequence('2024-01-02T00:00:00.000000Z', 60_000_000L),
                               CASE WHEN x % 7 = 0 THEN NULL ELSE ('x' || (x % 4))::SYMBOL END
                        FROM long_sequence(600)""");
            }

            // Table where partition 0 completely lacks the posting-indexed symbol column (IndexFwdNullReader)
            execute("CREATE TABLE t_abs_plain (id LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE t_abs_cov (id LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            for (String tbl : new String[]{"t_abs_plain", "t_abs_cov"}) {
                execute("INSERT INTO " + tbl + " SELECT x, timestamp_sequence('2024-01-01', 60_000_000L) FROM long_sequence(450)");
                execute("ALTER TABLE " + tbl + " ADD COLUMN sym_abs SYMBOL");
            }
            execute("ALTER TABLE t_abs_cov ALTER COLUMN sym_abs ADD INDEX TYPE POSTING INCLUDE (id, ts)");
            for (String tbl : new String[]{"t_abs_plain", "t_abs_cov"}) {
                execute("INSERT INTO " + tbl + " " + """
                        SELECT x, timestamp_sequence('2024-01-02T00:00:00.000000Z', 60_000_000L),
                               CASE WHEN x % 8 = 0 THEN NULL ELSE ('a' || (x % 4))::SYMBOL END
                        FROM long_sequence(500)""");
                execute("INSERT INTO " + tbl + " " + """
                        SELECT x, timestamp_sequence('2024-01-03T00:00:00.000000Z', 60_000_000L),
                               CASE WHEN x % 6 = 0 THEN NULL ELSE ('a' || (x % 4))::SYMBOL END
                        FROM long_sequence(400)""");
            }

            // Empty table & subquery key table
            execute("CREATE TABLE t_empty (sym SYMBOL INDEX TYPE POSTING INCLUDE (ts), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE filter_keys (k SYMBOL)");
            execute("INSERT INTO filter_keys VALUES ('k1'), ('k4'), ('k1'), ('absent'), (NULL)");

            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final String[] mainQueries = {
                        "SELECT count() FROM TBL WHERE sym = 'k1'",
                        "SELECT count(*) FROM TBL WHERE sym = 'absent'",
                        "SELECT count() FROM TBL WHERE sym IS NULL",
                        "SELECT count() FROM TBL WHERE sym IN ('k0', 'k2', 'k2', 'absent')",
                        "SELECT count() FROM TBL WHERE sym IN ('k3', NULL)",
                        "SELECT count() FROM TBL WHERE sym IN (SELECT k FROM filter_keys)",
                        "SELECT count() FROM TBL WHERE sym != 'k1'",
                        "SELECT count() FROM TBL WHERE sym NOT IN ('k1', 'k3', 'absent')",
                        "SELECT count() FROM TBL WHERE sym LIKE 'k%'",
                        "SELECT count() FROM TBL WHERE sym ILIKE 'K%'",
                        "SELECT count() FROM TBL WHERE sym ~ '^k[12]$'",
                        "SELECT count() FROM TBL WHERE sym LIKE '%'",
                        "SELECT count() FROM TBL WHERE sym NOT LIKE '%'",
                        "SELECT count() FROM TBL WHERE sym = 'k1' AND ts IN '2024-01-01'",
                        "SELECT count() FROM TBL WHERE sym = 'k1' AND ts >= '2024-01-01T01:00:00.000000Z' AND ts < '2024-01-03T02:00:00.000000Z'",
                        "SELECT count() FROM TBL WHERE sym = 'k2' AND (ts IN '2024-01-01' OR ts IN '2024-01-03')",
                        "SELECT count() FROM TBL WHERE sym IS NULL AND ts >= '2024-01-01T02:00:00.000000Z' AND ts < '2024-01-03T01:00:00.000000Z'",
                        "SELECT count() FROM TBL WHERE sym != 'k0' AND ts >= '2024-01-01T01:00:00.000000Z' AND ts < '2024-01-03T01:00:00.000000Z'",
                        // Non-countable guards: residual filter, LATEST ON, extra aggregate
                        "SELECT count() FROM TBL WHERE sym = 'k1' AND val > 50",
                        "SELECT count() FROM (SELECT sym, ts FROM TBL WHERE sym IN ('k1', 'k2', 'k3') LATEST ON ts PARTITION BY sym)",
                        "SELECT count(), max(val) FROM TBL WHERE sym = 'k1'"
                };
                for (String template : mainQueries) {
                    for (String tbl : new String[]{"t_cov", "t_noncov"}) {
                        assertMatchesLegacy(compiler, sqlExecutionContext, template.replace("TBL", tbl), template.replace("TBL", "t_plain"));
                    }
                }

                // Non-null symbol table
                for (String where : new String[]{"sym != 'n1'", "sym NOT IN ('n0', 'n2', 'n4')", "sym IS NULL", "sym = 'n3'"}) {
                    assertMatchesLegacy(
                            compiler,
                            sqlExecutionContext,
                            "SELECT count() FROM t_nonull_post WHERE " + where,
                            "SELECT count() FROM t_nonull_plain WHERE " + where
                    );
                }

                // Column-top table
                for (String where : new String[]{
                        "sym_late IS NULL",
                        "sym_late = 'x1'",
                        "sym_late IN ('x1', NULL)",
                        "sym_late != 'x1'",
                        "sym_late NOT IN ('x1', 'x2')",
                        "sym_late IS NULL AND ts >= '2024-01-01T04:00:00.000000Z' AND ts < '2024-01-02T03:00:00.000000Z'"
                }) {
                    assertMatchesLegacy(
                            compiler,
                            sqlExecutionContext,
                            "SELECT count() FROM t_top_post WHERE " + where,
                            "SELECT count() FROM t_top_plain WHERE " + where
                    );
                }

                // Absent-column partition table (partition 0 has sym_abs 100% absent)
                for (String where : new String[]{
                        "sym_abs IS NULL",
                        "sym_abs = 'a1'",
                        "sym_abs IN ('a1', NULL)",
                        "sym_abs != 'a1'",
                        "sym_abs NOT IN ('a1', 'a2')",
                        "sym_abs IS NULL AND ts >= '2024-01-01T02:00:00.000000Z' AND ts < '2024-01-02T03:00:00.000000Z'"
                }) {
                    assertMatchesLegacy(
                            compiler,
                            sqlExecutionContext,
                            "SELECT count() FROM t_abs_cov WHERE " + where,
                            "SELECT count() FROM t_abs_plain WHERE " + where
                    );
                }

                // Empty table
                for (String sql : new String[]{
                        "SELECT count() FROM t_empty WHERE sym = 'k1'",
                        "SELECT count() FROM t_empty WHERE sym IS NULL",
                        "SELECT count() FROM t_empty WHERE sym != 'k1'"
                }) {
                    assertMatchesLegacy(compiler, sqlExecutionContext, sql, sql);
                }
            }
        });
    }

    @Test
    public void testCountZeroBaseFileOpensAndDirectPlan() throws Exception {
        final AtomicInteger nonTsBaseOpens = new AtomicInteger();
        final AtomicInteger tsBaseOpens = new AtomicInteger();
        final FilesFacade trackingFf = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (Utf8s.containsAscii(name, "t_zcount_")) {
                    if (Utf8s.endsWithAscii(name, Files.SEPARATOR + "ts.d")) {
                        tsBaseOpens.incrementAndGet();
                    } else if (Utf8s.endsWithAscii(name, Files.SEPARATOR + "sym.d")
                            || Utf8s.endsWithAscii(name, Files.SEPARATOR + "val.d")
                            || Utf8s.endsWithAscii(name, Files.SEPARATOR + "vc.d")
                            || Utf8s.endsWithAscii(name, Files.SEPARATOR + "vc.i")) {
                        nonTsBaseOpens.incrementAndGet();
                    }
                }
                return super.openRO(name);
            }
        };
        final TestWorkerPool pool = new TestWorkerPool("posting-count-zero-io", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(trackingFf, () -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.LEGACY);
            db.execute("""
                    CREATE TABLE t_zcount_cov (
                        sym SYMBOL INDEX TYPE POSTING INCLUDE (val, vc, ts),
                        val DOUBLE,
                        vc VARCHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);
            db.execute("""
                    CREATE TABLE t_zcount_noncov (
                        sym SYMBOL INDEX TYPE POSTING,
                        val DOUBLE,
                        vc VARCHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);
            for (int day = 1; day <= 5; day++) {
                final String dayStr = String.format("2024-06-%02d", day);
                for (String tbl : new String[]{"t_zcount_cov", "t_zcount_noncov"}) {
                    db.execute("INSERT INTO " + tbl + " "
                            + "SELECT CASE WHEN x % 10 = 0 THEN NULL ELSE ('k' || (x % 6))::SYMBOL END, "
                            + "x::DOUBLE, ('vc_' || x)::VARCHAR, "
                            + "timestamp_sequence('" + dayStr + "', 60_000_000L) "
                            + "FROM long_sequence(1_000)", ctx);
                }
            }

            ctx.setQueryEngine(QueryEngine.BATCH);
            for (String tbl : new String[]{"t_zcount_cov", "t_zcount_noncov"}) {
                final StringSink plan = new StringSink();
                TestUtils.printSql(compiler, ctx, "EXPLAIN SELECT count() FROM " + tbl + " WHERE sym = 'k1'", plan);
                TestUtils.assertContains(plan, "counts the rows the scan reports");
            }

            final String[] fullCountQueries = {
                    "SELECT count() FROM t_zcount_cov WHERE sym = 'k1'",
                    "SELECT count() FROM t_zcount_noncov WHERE sym = 'k1'",
                    "SELECT count() FROM t_zcount_noncov WHERE sym IN ('k1', 'k3', 'k5')",
                    "SELECT count() FROM t_zcount_noncov WHERE sym != 'k1'",
                    "SELECT count() FROM t_zcount_cov WHERE sym IS NULL"
            };
            for (String sql : fullCountQueries) {
                final StringSink expected = new StringSink();
                ctx.setQueryEngine(QueryEngine.LEGACY);
                TestUtils.printSql(compiler, ctx, sql.replace("SELECT ", "SELECT /*+ no_index */ "), expected);

                db.releaseInactive();
                nonTsBaseOpens.set(0);
                tsBaseOpens.set(0);
                final StringSink actual = new StringSink();
                ctx.setQueryEngine(QueryEngine.BATCH);
                TestUtils.printSql(compiler, ctx, sql, actual);

                TestUtils.assertEquals(sql, expected, actual);
                Assert.assertEquals("expected 0 non-ts base opens for " + sql, 0, nonTsBaseOpens.get());
                Assert.assertEquals("expected 0 ts.d opens for full count " + sql, 0, tsBaseOpens.get());
            }

            // Interval count: only ts.d may open for binary search; non-ts base columns remain 0
            final String intervalSql = "SELECT count() FROM t_zcount_noncov WHERE sym = 'k1' AND ts >= '2024-06-02T04:00:00.000000Z' AND ts < '2024-06-04T10:00:00.000000Z'";
            final StringSink expectedInterval = new StringSink();
            ctx.setQueryEngine(QueryEngine.LEGACY);
            TestUtils.printSql(compiler, ctx, intervalSql.replace("SELECT ", "SELECT /*+ no_index */ "), expectedInterval);

            db.releaseInactive();
            nonTsBaseOpens.set(0);
            tsBaseOpens.set(0);
            final StringSink actualInterval = new StringSink();
            ctx.setQueryEngine(QueryEngine.BATCH);
            TestUtils.printSql(compiler, ctx, intervalSql, actualInterval);

            TestUtils.assertEquals(intervalSql, expectedInterval, actualInterval);
            Assert.assertEquals("expected 0 non-ts base opens for interval count", 0, nonTsBaseOpens.get());
        }, configuration, LOG));
    }

    private static void assertBindCount(RecordCursorFactory factory, String symValue, long expectedCount) throws SqlException {
        bindVariableService.setStr(0, symValue);
        for (int run = 0; run < 2; run++) {
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                TestUtils.assertCursor("count\n" + expectedCount + "\n", cursor, factory.getMetadata(), true, new StringSink());
            }
        }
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
}
